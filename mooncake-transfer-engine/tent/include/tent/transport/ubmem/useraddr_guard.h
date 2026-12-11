// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#ifndef TENT_TRANSPORT_UBMEM_USERADDR_GUARD_H_
#define TENT_TRANSPORT_UBMEM_USERADDR_GUARD_H_

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>

#include "tent/common/status.h"

namespace mooncake::tent::ubmem {

class ObmmAdapter;

enum class UserAddrIntervalState {
    // Active exporting / exported useraddr interval owned by a live transport.
    kActive,
    // Owning transport was destroyed while obmm_unexport was still retryably
    // busy (EBUSY/EAGAIN/EINTR). ProcessUserAddrGuard retains adapter + mem_id
    // and keeps the interval isolated until drainAbandonedUserAddrExports()
    // completes native obmm_unexport.
    kAbandonedBusy,
    // Native obmm_unexport returned a non-retryable, non-ENOENT backend failure
    // (on openEuler kernel eb444c5d, UMMU teardown failure skips user PTE
    // recovery even while removing the region). Keep the interval permanently
    // isolated for the lifetime of the process.
    kPoisonedBackend,
};

// Process-wide mutual-exclusion coordinator for external obmm_export_useraddr
// ranges. Because openEuler obmm_export_useraddr invalidates kernel linear-map
// PTEs across the entire process's physical pages until obmm_unexport finishes,
// every TransferEngine instance in the same process shares one immortal
// interval table covering:
//   1. Active transport warmupMemory() calls (e.g., temporary RDMA ibv_reg_mr)
//   2. Active non-UBMEM buffer registrations (including local-only HP_TCP /
//      FABRIC / MNNVL registrations that do not publish transport tags)
//   3. In-flight non-UBMEM transfer I/Os (e.g. io_uring, TCP, HP_TCP, RDMA,
//      GDS) held from pre-submit until completion, cancel drain, or submit
//      error
//   4. Active, rollback-busy, abandoned-busy, and backend-poisoned
//      obmm_export_useraddr intervals
//
// Address-space boundary: intervals are tracked by in-process virtual address
// `[addr, addr + length)`. Callers must not alias the same hugetlb physical
// backing at multiple distinct virtual addresses for concurrent useraddr export and
// non-UBMEM I/O.
//
// Lifetime: instance() is intentionally immortal (heap-allocated once, never
// destroyed at process exit) so static-storage-duration TransferEngine
// destructors can safely access it in any destruction order.
//
// Lock discipline: ProcessUserAddrGuard::mu_ is strictly a leaf lock (never
// calls into adapters, transports, or SegmentTracker while held).
class ProcessUserAddrGuard {
   public:
    static ProcessUserAddrGuard& instance();
    static uint64_t nextOwnerId() noexcept;

    ProcessUserAddrGuard(const ProcessUserAddrGuard&) = delete;
    ProcessUserAddrGuard& operator=(const ProcessUserAddrGuard&) = delete;

    // Atomically checks that [addr, addr + length) does not overlap any
    // process-wide useraddr interval and reserves a warmup token blocking
    // overlapping obmm_export_useraddr until endWarmup(token) is called.
    // Returns 0 if an overlapping useraddr interval exists.
    uint64_t tryBeginWarmup(uint64_t addr, uint64_t length);
    void endWarmup(uint64_t token);

    // Atomically checks that [addr, addr + length) does not overlap any
    // process-wide useraddr interval and registers a non-UBMEM interval owned
    // by `owner_id`. Returns 0 if blocked by an active/exporting/abandoned/
    // poisoned useraddr interval.
    uint64_t tryAcquireNonUbmem(uint64_t owner_id, uint64_t addr,
                                uint64_t length);
    void releaseNonUbmem(uint64_t token);

    // Atomically checks that [addr, addr + length) does not overlap any
    // process-wide useraddr interval and acquires an in-flight non-UBMEM I/O
    // token held until completion, cancel drain, or synchronous submit failure.
    // Returns 0 if blocked by an overlapping useraddr interval.
    uint64_t tryAcquireNonUbmemIo(uint64_t owner_id, uint64_t addr,
                                  uint64_t length);
    void releaseNonUbmemIo(uint64_t token);

    // Waits for any overlapping active warmupMemory() to finish, verifies no
    // process-wide non-UBMEM registration or in-flight I/O overlaps
    // [addr, addr + length), and reserves a useraddr interval BEFORE
    // adapter_->exportUserAddr() executes. Returns 0 if blocked.
    uint64_t tryBeginUserAddrExport(uint64_t owner_id, uint64_t addr,
                                    uint64_t length);
    // Releases an active useraddr interval after confirmed obmm_unexport
    // success (or direct ENOENT without prior backend failure). Has no effect
    // on kPoisonedBackend intervals.
    void releaseUserAddrExport(uint64_t token);

    // Marks an existing useraddr interval as permanently poisoned after a
    // non-retryable, non-ENOENT backend teardown failure where kernel user PTE
    // restoration is not guaranteed.
    void poisonUserAddrExport(uint64_t token, uint64_t mem_id,
                              std::string_view reason);

    // Transfers ownership of a still-busy useraddr export whose owning
    // UbMemTransport is being destroyed so the interval stays isolated across
    // all engines in the process and can be retried via
    // drainAbandonedUserAddrExports().
    void adoptAbandonedUserAddrExport(uint64_t token,
                                      std::shared_ptr<ObmmAdapter> adapter,
                                      uint64_t mem_id,
                                      std::string_view last_error);

    // Retries native obmm_unexport() for all kAbandonedBusy useraddr intervals
    // (outside mu_). Releases intervals on confirmed success, retains on
    // retryable EBUSY, and transitions to kPoisonedBackend on non-retryable
    // backend failure.
    Status drainAbandonedUserAddrExports();

    uint64_t trackManagedNc(uint64_t addr, uint64_t length);
    void releaseManagedNc(uint64_t token);
    [[nodiscard]] bool overlapsManagedNc(uint64_t addr, uint64_t length) const;
    [[nodiscard]] bool overlapsUserAddr(uint64_t addr, uint64_t length);
    [[nodiscard]] bool overlapsNonUbmem(uint64_t addr, uint64_t length) const;
    [[nodiscard]] bool overlapsActiveNonUbmemIo(uint64_t addr,
                                                uint64_t length) const;
    [[nodiscard]] bool isPoisonedUserAddr(uint64_t addr, uint64_t length) const;
    [[nodiscard]] size_t abandonedUserAddrCount() const;

   private:
    struct Interval {
        uint64_t owner_id = 0;
        uint64_t addr = 0;
        uint64_t length = 0;
    };

    struct UserAddrInterval {
        uint64_t owner_id = 0;
        uint64_t addr = 0;
        uint64_t length = 0;
        UserAddrIntervalState state = UserAddrIntervalState::kActive;
        std::shared_ptr<ObmmAdapter> adapter;
        uint64_t mem_id = 0;
        bool cleaning = false;
    };

    ProcessUserAddrGuard() = default;

    static bool intervalsOverlap(uint64_t a_addr, uint64_t a_len,
                                 uint64_t b_addr, uint64_t b_len) noexcept;
    template <typename MapT>
    static bool overlapsMapLocked(const MapT& map, uint64_t addr,
                                  uint64_t length) noexcept {
        if (length == 0) return false;
        for (const auto& [token, iv] : map) {
            (void)token;
            if (intervalsOverlap(iv.addr, iv.length, addr, length)) {
                return true;
            }
        }
        return false;
    }

    Status retryAbandoned(uint64_t addr, uint64_t length);
    std::atomic<size_t> abandoned_count_{0};
    std::unordered_map<uint64_t, Interval> managed_nc_;
    mutable std::mutex mu_;
    std::condition_variable warmup_cv_;
    uint64_t next_token_{1};
    std::unordered_map<uint64_t, Interval> active_warmups_;
    std::unordered_map<uint64_t, Interval> non_ubmem_regs_;
    std::unordered_map<uint64_t, Interval> active_non_ubmem_ios_;
    std::map<uint64_t, UserAddrInterval> useraddr_exports_;
};

}  // namespace mooncake::tent::ubmem

#endif  // TENT_TRANSPORT_UBMEM_USERADDR_GUARD_H_
