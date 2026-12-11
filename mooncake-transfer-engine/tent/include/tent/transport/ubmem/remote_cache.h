// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#ifndef TENT_TRANSPORT_UBMEM_REMOTE_CACHE_H_
#define TENT_TRANSPORT_UBMEM_REMOTE_CACHE_H_

#include <array>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "tent/common/status.h"
#include "tent/common/types.h"
#include "tent/runtime/control_plane.h"
#include "tent/runtime/segment.h"
#include "tent/transport/ubmem/obmm_adapter.h"
#include "tent/transport/ubmem/params.h"

namespace mooncake::tent::ubmem {

struct PhysicalImportKey {
    uint64_t import_addr = 0;
    uint64_t mapped_length = 0;
    std::array<uint8_t, 16> seid{};
    uint32_t scna = 0;
    std::array<uint8_t, 16> deid{};
    uint32_t dcna = 0;

    bool operator==(const PhysicalImportKey& other) const noexcept {
        return import_addr == other.import_addr &&
               mapped_length == other.mapped_length && scna == other.scna &&
               dcna == other.dcna && seid == other.seid && deid == other.deid;
    }
};

enum class ImportCleanupPhase {
    kLive,          // Mapping is live (cached or pinned by an active task)
    kCleaning,      // Native munmap / obmm_unimport is actively executing
    kRetryPending,  // Native munmap or obmm_unimport failed retryably
    kFailed,        // Non-retryable, non-ENOENT backend failure to report
};

struct ImportedMapping;

// Authoritative record for every successful native obmm_import() created by
// this cache instance. Keyed by a monotonic `record_id` (NEVER bare kernel
// `mem_id`, which the kernel IDR can recycle immediately after unimport).
// Records remain in ImportRecordRegistry until native munmap + obmm_unimport
// have both succeeded or ENOENT confirms absence. A terminal backend error
// quarantines the PA even if the kernel has already recycled the mem_id.
struct ImportRecord {
    uint64_t record_id = 0;
    uint64_t mem_id = kObmmInvalidMemId;
    uint64_t import_addr = 0;
    uint64_t mapped_length = 0;
    void* mapped_addr = nullptr;
    bool unmapped = true;
    ImportCleanupPhase phase = ImportCleanupPhase::kLive;
    Status last_error = Status::OK();
    std::weak_ptr<ImportedMapping> mapping;
    // An attached handle remains present at zero until releasePeer detaches it.
    std::unordered_map<SegmentID, size_t> owner_pins;
};

struct ImportRecordRegistry {
    std::mutex mu;
    std::condition_variable cv;
    uint64_t next_record_id{1};
    // Keyed by unique monotonic record_id (NOT kernel mem_id).
    std::unordered_map<uint64_t, ImportRecord> records;
    std::shared_ptr<ObmmAdapter> adapter;
    // The process registry owns this node until destruction and native cleanup
    // both complete. Live caches share only terminal PA errors across engines.
    bool detached = false;
    bool has_terminal_error = false;
    // Protected by the process registry mutex.
    std::shared_ptr<ImportRecordRegistry> next_abandoned;
};

// Owns one physical obmm_import + mmap lifetime. Because teardown executes in
// ~ImportedMapping() only after std::shared_ptr's strong refcount atomically
// drops to zero, concurrent weak_ptr::lock() calls can never resurrect a dying
// mapping, and unmapDevice/unimportMemory never run while any task pin is live.
struct ImportedMapping {
    std::shared_ptr<ObmmAdapter> adapter;
    std::shared_ptr<ImportRecordRegistry> registry;
    uint64_t record_id = 0;
    PhysicalImportKey phys_key{};
    void* mapped_addr = nullptr;
    uint64_t mapped_length = 0;
    uint64_t mem_id = kObmmInvalidMemId;

    ImportedMapping() = default;
    ~ImportedMapping();

    ImportedMapping(const ImportedMapping&) = delete;
    ImportedMapping& operator=(const ImportedMapping&) = delete;
};

struct ImportedEntry {
    std::shared_ptr<ImportedMapping> mapping;
    uint64_t mapping_offset = 0;
    uint64_t buffer_base = 0;
    uint64_t buffer_length = 0;
    uint64_t generation = 0;
    Permission permission = kGlobalReadWrite;
    std::string raw_attr;

    [[nodiscard]] void* mappedAddr() const noexcept {
        return mapping ? mapping->mapped_addr : nullptr;
    }
    [[nodiscard]] uint64_t mappedLength() const noexcept {
        return mapping ? mapping->mapped_length : 0;
    }
    [[nodiscard]] uint64_t memId() const noexcept {
        return mapping ? mapping->mem_id : kObmmInvalidMemId;
    }
};

struct ResolvedTarget {
    void* remote_va = nullptr;
    std::shared_ptr<ImportedEntry> pin;
};

// Manages lazy obmm_import + mmap for remote peer buffers within one engine
// (v1 single consumer-host PA import owner per engine).
// - An epoch-tagged thread_local weak_ptr avoids the cache lookup lock. Task
//   pins still account for their handle under the import registry lock.
// - Multiple subranges / buffers backed by the same physical OBMM export share
//   one ImportedMapping to avoid OBMM's non-overlapping import EEXIST error.
// - Replaced or evicted entries are released outside locks and unmapped only
//   when the last strong pin drops to zero.
class UbMemRemoteCache {
   public:
    UbMemRemoteCache(std::shared_ptr<ObmmAdapter> adapter,
                     const UbMemParams& params,
                     std::shared_ptr<ControlService> metadata = nullptr);
    ~UbMemRemoteCache();

    UbMemRemoteCache(const UbMemRemoteCache&) = delete;
    UbMemRemoteCache& operator=(const UbMemRemoteCache&) = delete;

    Status resolve(SegmentID target_id, uint64_t target_offset, uint64_t length,
                   Request::OpCode opcode, ResolvedTarget& out);

    Status resolveBuffer(SegmentID target_id, const BufferDesc& buffer,
                         uint64_t target_offset, uint64_t length,
                         Request::OpCode opcode, ResolvedTarget& out,
                         const std::string& peer_segment_name = {});

    // Marks `target_id` as closing (rejecting any new resolve/import for
    // `target_id`), waits for any already-admitted resolve on `target_id` to
    // exit, drops cached entries for `target_id`, waits for any in-flight
    // ~ImportedMapping() cleanup, and retries pending cleanups for `target_id`.
    // Returns Status::OK() ONLY when every unshared OBMM import for `target_id`
    // has completed munmap + obmm_unimport; returns Status::TooManyRequests if
    // active pins or retryable cleanups remain (keeping `target_id` closed
    // across retries).
    Status releasePeer(SegmentID target_id);

    // Called by TransferEngineImpl::closeSegment() after
    // SegmentManager::closeRemote(target_id) completes to release the closed
    // peer tombstone.
    void finishReleasePeer(SegmentID target_id);

    // Prunes expired watchers and retries any pending unmap/unimport cleanups.
    Status sweepRetired();

    // Drops all active cache entries outside lock, bumps relocate_epoch_, waits
    // for in-progress cleanups, and retries any pending cleanups. Returns OK
    // only when every native import record has been cleaned up.
    Status clear();

    [[nodiscard]] bool hasPendingCleanup() const;
    [[nodiscard]] size_t activeCount() const;
    [[nodiscard]] size_t activePhysicalMappingCount() const;
    [[nodiscard]] size_t retiredCount() const;
    [[nodiscard]] size_t peerRetiredWatcherCount() const;
    [[nodiscard]] size_t failedUnimportCount() const;

   private:
    struct PhysicalImportKeyHash {
        size_t operator()(const PhysicalImportKey& k) const noexcept;
    };

    class PeerResolveGuard {
       public:
        PeerResolveGuard(UbMemRemoteCache& cache, SegmentID target_id) noexcept
            : cache_(cache), target_id_(target_id), active_(true) {}
        ~PeerResolveGuard();
        PeerResolveGuard(const PeerResolveGuard&) = delete;
        PeerResolveGuard& operator=(const PeerResolveGuard&) = delete;

       private:
        UbMemRemoteCache& cache_;
        SegmentID target_id_;
        bool active_;
    };

    static bool permissionAllows(Permission perm, Request::OpCode opcode);
    static void* computeRemoteVa(const ImportedEntry& entry,
                                 uint64_t target_offset);
    static bool canReusePhysicalMapping(
        const PhysicalImportKey& existing,
        const PhysicalImportKey& requested) noexcept;

    Status enterPeerResolve(SegmentID target_id);
    void exitPeerResolve(SegmentID target_id);
    std::shared_ptr<ImportedEntry> makePeerPinnedEntry(
        std::shared_ptr<ImportedEntry> entry, SegmentID target_id);
    Status resolveConsumerController(ObmmControllerInfo& out) const;
    Status resolveBufferImpl(SegmentID target_id, const BufferDesc& buffer,
                             uint64_t target_offset, uint64_t length,
                             Request::OpCode opcode, ResolvedTarget& out,
                             const std::string& peer_segment_name);
    void pruneWatchersLocked();
    void waitForOverlappingCleanups(uint64_t import_addr,
                                    uint64_t mapped_length);
    Status retryPendingCleanups(
        std::optional<SegmentID> filter_peer = std::nullopt);

    std::shared_ptr<ObmmAdapter> adapter_;
    UbMemParams params_;
    std::shared_ptr<ControlService> metadata_;
    uint64_t instance_id_{0};

    std::atomic<uint64_t> relocate_epoch_{1};

    // Protects closed_peers_ and in_flight_peer_resolves_. Acquired only for
    // O(1) admission/exit bookkeeping (never held across I/O or lock_).
    mutable std::mutex peer_state_mu_;
    std::condition_variable peer_resolve_cv_;
    std::unordered_set<SegmentID> closed_peers_;
    std::unordered_map<SegmentID, size_t> in_flight_peer_resolves_;

    // Lock order (never reversed): lock_ -> import_registry_->mu.
    mutable std::shared_mutex lock_;
    // target_id -> (buffer_base -> ImportedEntry)
    std::unordered_map<
        SegmentID, std::unordered_map<uint64_t, std::shared_ptr<ImportedEntry>>>
        entries_;
    // target_id -> FIFO list of buffer_base keys for bounded eviction
    std::unordered_map<SegmentID, std::deque<uint64_t>> fifo_order_;
    // Physical OBMM import key -> weak reference to shared ImportedMapping
    std::unordered_map<PhysicalImportKey, std::weak_ptr<ImportedMapping>,
                       PhysicalImportKeyHash>
        physical_mappings_;
    // Authoritative native obmm_import lifecycle registry (keyed by monotonic
    // record_id, also tracks per-peer active task pins).
    std::shared_ptr<ImportRecordRegistry> import_registry_;
};

}  // namespace mooncake::tent::ubmem

#endif  // TENT_TRANSPORT_UBMEM_REMOTE_CACHE_H_
