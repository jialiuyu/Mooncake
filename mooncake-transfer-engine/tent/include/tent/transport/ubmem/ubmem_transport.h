// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#ifndef TENT_TRANSPORT_UBMEM_UBMEM_TRANSPORT_H_
#define TENT_TRANSPORT_UBMEM_UBMEM_TRANSPORT_H_

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <map>
#include <list>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "tent/common/config.h"
#include "tent/common/status.h"
#include "tent/common/types.h"
#include "tent/runtime/control_plane.h"
#include "tent/runtime/segment.h"
#include "tent/runtime/topology.h"
#include "tent/runtime/transport.h"
#include "tent/transport/ubmem/copy_workers.h"
#include "tent/transport/ubmem/obmm_adapter.h"
#include "tent/transport/ubmem/params.h"
#include "tent/transport/ubmem/remote_cache.h"

namespace mooncake {
namespace tent {

struct UbMemSubBatch : public Transport::SubBatch {
    mutable std::mutex submit_mutex;
    mutable std::mutex mutex;
    std::vector<std::shared_ptr<ubmem::UbMemTask>> task_list;
    size_t max_size{0};
    // Shared liveness token captured by async completion callbacks so a late
    // progress wake never dereferences a SubBatch already freed by freeSubBatch.
    std::shared_ptr<std::atomic<bool>> alive =
        std::make_shared<std::atomic<bool>>(true);

    size_t size() const override {
        std::lock_guard<std::mutex> lock(mutex);
        return task_list.size();
    }
};

class UbMemTransport final : public Transport {
   public:
    explicit UbMemTransport(
        std::shared_ptr<ubmem::ObmmAdapter> adapter = nullptr);
    ~UbMemTransport() override;

    UbMemTransport(const UbMemTransport&) = delete;
    UbMemTransport& operator=(const UbMemTransport&) = delete;

    Status install(std::string& local_segment_name,
                   std::shared_ptr<ControlService> metadata,
                   std::shared_ptr<Topology> local_topology,
                   std::shared_ptr<Config> conf = nullptr) override;

    Status uninstall() override;

    Status quiesce() override;

    Status allocateSubBatch(SubBatchRef& batch, size_t max_size) override;

    Status freeSubBatch(SubBatchRef& batch) override;

    Status submitTransferTasks(
        SubBatchRef batch, const std::vector<Request>& request_list) override;

    Status getTransferStatus(SubBatchRef batch, int task_id,
                             TransferStatus& status) override;

    bool supportsCancellation() const override { return true; }

    Status cancelTransferTask(SubBatchRef batch, int task_id) override;

    Status allocateLocalMemory(void** addr, size_t size,
                               MemoryOptions& options) override;

    Status freeLocalMemory(void* addr, size_t size) override;

    Status addMemoryBuffer(BufferDesc& desc,
                           const MemoryOptions& options) override;

    Status addMemoryBuffer(std::vector<BufferDesc>& desc_list,
                           const MemoryOptions& options) override;

    Status removeMemoryBuffer(BufferDesc& desc) override;

    // Releases all OBMM remote imports held for `handle` when a remote segment
    // is closed, rejecting any concurrent resolve/import for `handle` until
    // finishCloseRemoteSegment() completes after SegmentManager::closeRemote().
    // Returns Status::OK() only when every unshared import for `handle` has
    // finished munmap + obmm_unimport.
    Status closeRemoteSegment(SegmentID handle);
    void finishCloseRemoteSegment(SegmentID handle);

    // Returns true when external obmm_export_useraddr registration is enabled.
    [[nodiscard]] bool userAddrExportEnabled() const noexcept {
        return params_.enable_useraddr_export;
    }

    // Returns true if `[addr, addr + length)` overlaps an active or pending-
    // rollback external obmm_export_useraddr range anywhere in this process.
    [[nodiscard]] bool overlapsUserAddrExport(uint64_t addr,
                                              uint64_t length) const;

    // Returns true if `[addr, addr + length)` is contained within an active
    // OBMM-managed pool allocation (`obmm_export`).
    [[nodiscard]] bool isManagedPoolRange(uint64_t addr, uint64_t length) const;

    // consumed describes this particular allocation even if a different
    // allocation reuses its address before the engine updates its bookkeeping.
    Status freeManagedMemory(void* addr, bool& consumed);

    // Returns true if any stranded export/unexport cleanup remains pending.
    [[nodiscard]] bool hasPendingCleanup() const;

    const char* getName() const override { return "ubmem"; }

    bool supportNotification() const override { return false; }

    bool supportsParallelBatchSubmit() const override { return true; }

   private:
    struct BufferKey {
        uint64_t addr = 0;
        uint64_t length = 0;

        bool operator==(const BufferKey& other) const noexcept {
            return addr == other.addr && length == other.length;
        }
    };

    struct BufferKeyHash {
        size_t operator()(const BufferKey& key) const noexcept {
            const size_t h1 = std::hash<uint64_t>{}(key.addr);
            const size_t h2 = std::hash<uint64_t>{}(key.length);
            return h1 ^ (h2 + 0x9e3779b97f4a7c15ULL + (h1 << 6) + (h1 >> 2));
        }
    };

    enum class LocalAllocState {
        kMapped,
        kUnmapping,
        kAwaitingUnexport,
        kAwaitingVaRelease,
        kReleased,
    };

    struct LocalManagedAlloc {
        void* mapped_addr = nullptr;
        void* reservation = nullptr;
        size_t requested_size = 0;
        size_t mapped_length = 0;
        uint64_t mem_id = ubmem::kObmmInvalidMemId;
        ubmem::ObmmMemDesc desc{};
        int numa_node = 0;
        size_t published_count = 0;
        LocalAllocState state = LocalAllocState::kMapped;
        bool freeing = false;
        uint64_t nc_token = 0;

        bool ownsPublicAddress() const noexcept {
            return mapped_addr && (state == LocalAllocState::kMapped ||
                                   state == LocalAllocState::kUnmapping ||
                                   reservation == mapped_addr);
        }
        Status release(ubmem::ObmmAdapter& adapter);
    };

    using ManagedAllocs = std::map<uint64_t, LocalManagedAlloc>;
    using DetachedAllocs = std::multimap<uint64_t, LocalManagedAlloc>;
    struct AbandonedManagedGroup {
        std::shared_ptr<ubmem::ObmmAdapter> adapter;
        ManagedAllocs owned;
        DetachedAllocs detached;
    };
    struct AbandonedManagedAllocs {
        std::mutex mutex;
        std::list<AbandonedManagedGroup> groups;
        static AbandonedManagedAllocs& instance();
        void drain();
    };

    struct ManagedPublication {
        uint64_t alloc_base = 0;
        size_t ref_count = 0;
    };

    struct UserAddrExport {
        uint64_t addr = 0;
        size_t length = 0;
        uint64_t mem_id = ubmem::kObmmInvalidMemId;
        ubmem::ObmmMemDesc desc{};
        size_t ref_count = 0;
        bool unexporting = false;
        uint64_t guard_token = 0;
    };

    // Tracks useraddr exports whose rollback unexportMemory() returned EBUSY
    // (metadata encode failure, duplicate race, or batch rollback) so their
    // ProcessUserAddrGuard interval stays active until obmm_unexport completes.
    struct StrandedUserAddrExport {
        uint64_t addr = 0;
        size_t length = 0;
        uint64_t mem_id = ubmem::kObmmInvalidMemId;
        uint64_t guard_token = 0;
    };

    static bool isHostLocation(const std::string& location);
    static Status resolveControllerWithParams(
        const ubmem::UbMemParams& params,
        const std::shared_ptr<ubmem::ObmmAdapter>& adapter, int numa_node,
        ubmem::ObmmControllerInfo& out);
    int resolveNumaNode(const std::string& location) const;
    Status resolveProviderController(int numa_node,
                                     ubmem::ObmmControllerInfo& out) const;
    [[nodiscard]] bool isLocalAddrNonCacheable(uint64_t addr,
                                               uint64_t length) const;
    [[nodiscard]] bool hasPendingLocalCleanupLocked() const noexcept;
    static void addTransportTag(BufferDesc& desc);
    static void removeTransportTag(BufferDesc& desc);
    Status retryFailedUnexports(bool include_local_allocs = false);

    std::mutex lifecycle_mutex_;
    // Shared lock held by active data/control methods; exclusive lock taken in
    // uninstall() after quiesce() drains copy_workers_ so teardown cannot race
    // with concurrent operations.
    mutable std::shared_mutex ops_mutex_;
    std::atomic<bool> installed_{false};
    std::atomic<bool> quiescing_{false};
    std::atomic<uint64_t> next_generation_{1};
    uint64_t guard_owner_id_{0};

    std::string local_segment_name_;
    std::shared_ptr<ControlService> metadata_;
    std::shared_ptr<Topology> local_topology_;
    std::shared_ptr<Config> conf_;
    ubmem::UbMemParams params_;

    std::shared_ptr<ubmem::ObmmAdapter> adapter_;
    bool adapter_injected_{false};
    std::unique_ptr<ubmem::UbMemRemoteCache> remote_cache_;
    std::unique_ptr<ubmem::UbMemCopyWorkers> copy_workers_;

    // Serializes managed map/publication and guard release/retirement. Other
    // memory registration and transfer operations only need mem_mutex_.
    std::mutex managed_mutex_;
    mutable std::mutex mem_mutex_;
    ManagedAllocs local_allocs_;
    std::unordered_map<BufferKey, ManagedPublication, BufferKeyHash>
        managed_pubs_;
    std::unordered_map<BufferKey, UserAddrExport, BufferKeyHash>
        useraddr_exports_;
    std::list<StrandedUserAddrExport> stranded_useraddr_unexports_;
    DetachedAllocs detached_allocs_;
    // Preallocated before the engine can own native resources.
    std::list<AbandonedManagedGroup> abandoned_slot_{1};
};

}  // namespace tent
}  // namespace mooncake

#endif  // TENT_TRANSPORT_UBMEM_UBMEM_TRANSPORT_H_
