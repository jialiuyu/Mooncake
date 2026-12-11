// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "tent/transport/ubmem/useraddr_guard.h"

#include <glog/logging.h>

#include <atomic>
#include <limits>
#include <utility>

#include "tent/transport/ubmem/obmm_adapter.h"

namespace mooncake::tent::ubmem {

ProcessUserAddrGuard& ProcessUserAddrGuard::instance() {
    // Intentionally immortal so static-storage-duration TransferEngine
    // destructors can safely coordinate with ProcessUserAddrGuard regardless
    // of static initialization/destruction order.
    static auto* g_guard = new ProcessUserAddrGuard();
    return *g_guard;
}

uint64_t ProcessUserAddrGuard::nextOwnerId() noexcept {
    static std::atomic<uint64_t> g_next_owner{1};
    return g_next_owner.fetch_add(1, std::memory_order_relaxed);
}

bool ProcessUserAddrGuard::intervalsOverlap(uint64_t a_addr, uint64_t a_len,
                                            uint64_t b_addr,
                                            uint64_t b_len) noexcept {
    if (a_len == 0 || b_len == 0) return false;
    if (a_len > std::numeric_limits<uint64_t>::max() - a_addr ||
        b_len > std::numeric_limits<uint64_t>::max() - b_addr) {
        return true;
    }
    return a_addr < b_addr + b_len && b_addr < a_addr + a_len;
}

uint64_t ProcessUserAddrGuard::tryBeginWarmup(uint64_t addr, uint64_t length) {
    if (length == 0) return 0;
    retryAbandoned(addr, length);
    std::lock_guard<std::mutex> lk(mu_);
    if (overlapsMapLocked(useraddr_exports_, addr, length)) {
        return 0;
    }
    const uint64_t token = next_token_++;
    active_warmups_.emplace(token, Interval{0, addr, length});
    return token;
}

void ProcessUserAddrGuard::endWarmup(uint64_t token) {
    if (token == 0) return;
    {
        std::lock_guard<std::mutex> lk(mu_);
        active_warmups_.erase(token);
    }
    warmup_cv_.notify_all();
}

uint64_t ProcessUserAddrGuard::tryAcquireNonUbmem(uint64_t owner_id,
                                                  uint64_t addr,
                                                  uint64_t length) {
    if (length == 0) return 0;
    retryAbandoned(addr, length);
    std::lock_guard<std::mutex> lk(mu_);
    if (overlapsMapLocked(useraddr_exports_, addr, length)) {
        return 0;
    }
    const uint64_t token = next_token_++;
    non_ubmem_regs_.emplace(token, Interval{owner_id, addr, length});
    return token;
}

void ProcessUserAddrGuard::releaseNonUbmem(uint64_t token) {
    if (token == 0) return;
    std::lock_guard<std::mutex> lk(mu_);
    non_ubmem_regs_.erase(token);
}

uint64_t ProcessUserAddrGuard::tryAcquireNonUbmemIo(uint64_t owner_id,
                                                    uint64_t addr,
                                                    uint64_t length) {
    if (length == 0) return 0;
    retryAbandoned(addr, length);
    std::lock_guard<std::mutex> lk(mu_);
    if (overlapsMapLocked(useraddr_exports_, addr, length)) {
        return 0;
    }
    const uint64_t token = next_token_++;
    active_non_ubmem_ios_.emplace(token, Interval{owner_id, addr, length});
    return token;
}

void ProcessUserAddrGuard::releaseNonUbmemIo(uint64_t token) {
    if (token == 0) return;
    std::lock_guard<std::mutex> lk(mu_);
    active_non_ubmem_ios_.erase(token);
}

uint64_t ProcessUserAddrGuard::tryBeginUserAddrExport(uint64_t owner_id,
                                                      uint64_t addr,
                                                      uint64_t length) {
    if (length == 0) return 0;
    retryAbandoned(addr, length);
    std::unique_lock<std::mutex> lk(mu_);
    // Wait for any overlapping warmupMemory() across all engines to finish
    // before exporting so kernel MR pinning never overlaps OBMM PTE switching.
    warmup_cv_.wait(
        lk, [&] { return !overlapsMapLocked(active_warmups_, addr, length); });
    if (overlapsMapLocked(non_ubmem_regs_, addr, length) ||
        overlapsMapLocked(active_non_ubmem_ios_, addr, length) ||
        overlapsMapLocked(useraddr_exports_, addr, length)) {
        return 0;
    }
    const uint64_t token = next_token_++;
    UserAddrInterval iv{};
    iv.owner_id = owner_id;
    iv.addr = addr;
    iv.length = length;
    iv.state = UserAddrIntervalState::kActive;
    useraddr_exports_.emplace(token, std::move(iv));
    return token;
}

void ProcessUserAddrGuard::releaseUserAddrExport(uint64_t token) {
    if (token == 0) return;
    std::lock_guard<std::mutex> lk(mu_);
    auto it = useraddr_exports_.find(token);
    if (it == useraddr_exports_.end()) return;
    if (it->second.state != UserAddrIntervalState::kActive) {
        LOG(WARNING)
            << "Refusing to release quarantined UB.MEM useraddr interval "
               "["
            << reinterpret_cast<void*>(it->second.addr) << ", +"
            << it->second.length << ")";
        return;
    }
    useraddr_exports_.erase(it);
}

void ProcessUserAddrGuard::poisonUserAddrExport(uint64_t token, uint64_t mem_id,
                                                std::string_view reason) {
    if (token == 0) return;
    std::lock_guard<std::mutex> lk(mu_);
    auto it = useraddr_exports_.find(token);
    if (it == useraddr_exports_.end()) return;
    if (it->second.state != UserAddrIntervalState::kActive) return;
    it->second.state = UserAddrIntervalState::kPoisonedBackend;
    it->second.adapter.reset();
    it->second.mem_id = mem_id;
    it->second.cleaning = false;

    LOG(ERROR) << "Poisoning UB.MEM useraddr interval ["
               << reinterpret_cast<void*>(it->second.addr) << ", +"
               << it->second.length << "] (mem_id=" << mem_id
               << ") after unresolved native failure: " << reason;
}

void ProcessUserAddrGuard::adoptAbandonedUserAddrExport(
    uint64_t token, std::shared_ptr<ObmmAdapter> adapter, uint64_t mem_id,
    std::string_view last_error) {
    if (token == 0) return;
    std::lock_guard<std::mutex> lk(mu_);
    auto it = useraddr_exports_.find(token);
    if (it == useraddr_exports_.end()) return;
    if (it->second.state != UserAddrIntervalState::kActive) return;
    ++abandoned_count_;
    it->second.state = UserAddrIntervalState::kAbandonedBusy;
    it->second.adapter = std::move(adapter);
    it->second.mem_id = mem_id;
    it->second.cleaning = false;

    LOG(WARNING) << "Adopted abandoned UB.MEM useraddr export ["
                 << reinterpret_cast<void*>(it->second.addr) << ", +"
                 << it->second.length << "] (mem_id=" << mem_id
                 << ") into process-wide guard: " << last_error;
}

Status ProcessUserAddrGuard::drainAbandonedUserAddrExports() {
    return retryAbandoned(0, 0);
}

Status ProcessUserAddrGuard::retryAbandoned(uint64_t addr, uint64_t length) {
    if (abandoned_count_.load(std::memory_order_relaxed) == 0) {
        return Status::OK();
    }
    uint64_t cursor = 0;
    std::unique_lock<std::mutex> lock(mu_);
    const auto last = next_token_ - 1;
    Status first_error;
    while (true) {
        auto it = useraddr_exports_.upper_bound(cursor);
        while (it != useraddr_exports_.end() && it->first <= last) {
            const auto& interval = it->second;
            if (interval.state == UserAddrIntervalState::kAbandonedBusy &&
                !interval.cleaning &&
                (!length || intervalsOverlap(addr, length, interval.addr,
                                             interval.length))) {
                break;
            }
            ++it;
        }
        if (it == useraddr_exports_.end() || it->first > last) break;
        cursor = it->first;
        auto& interval = it->second;
        interval.cleaning = true;
        auto adapter = interval.adapter;
        const uint64_t mem_id = interval.mem_id;
        lock.unlock();
        Status status;
        try {
            status = adapter->unexportMemory(mem_id, 0);
        } catch (...) {
            // The native id might already have been recycled.
            status = Status::InternalError({});
        }
        lock.lock();
        // An adopted interval is owned exclusively by this recovery path.
        if (status.ok() || status.IsInvalidEntry()) {
            --abandoned_count_;
            useraddr_exports_.erase(it);
        } else {
            interval.cleaning = false;
            if (!isRetryableObmmCleanupStatus(status)) {
                --abandoned_count_;
                interval.state = UserAddrIntervalState::kPoisonedBackend;
                interval.adapter.reset();
                LOG(ERROR) << "Quarantined abandoned UB.MEM export id "
                           << mem_id << ": " << status.message();
            }
            if (first_error.ok()) first_error = std::move(status);
        }
        // The last adapter reference may run a destructor.
        lock.unlock();
        adapter.reset();
        lock.lock();
    }
    return first_error;
}

bool ProcessUserAddrGuard::overlapsUserAddr(uint64_t addr, uint64_t length) {
    if (length == 0) return false;
    retryAbandoned(addr, length);
    std::lock_guard<std::mutex> lk(mu_);
    return overlapsMapLocked(useraddr_exports_, addr, length);
}

uint64_t ProcessUserAddrGuard::trackManagedNc(uint64_t addr, uint64_t length) {
    std::lock_guard<std::mutex> lk(mu_);
    const uint64_t token = next_token_++;
    managed_nc_.emplace(token, Interval{0, addr, length});
    return token;
}

void ProcessUserAddrGuard::releaseManagedNc(uint64_t token) {
    if (!token) return;
    std::lock_guard<std::mutex> lk(mu_);
    managed_nc_.erase(token);
}

bool ProcessUserAddrGuard::overlapsManagedNc(uint64_t addr,
                                             uint64_t length) const {
    std::lock_guard<std::mutex> lk(mu_);
    return overlapsMapLocked(managed_nc_, addr, length);
}

bool ProcessUserAddrGuard::overlapsNonUbmem(uint64_t addr,
                                            uint64_t length) const {
    if (length == 0) return false;
    std::lock_guard<std::mutex> lk(mu_);
    return overlapsMapLocked(non_ubmem_regs_, addr, length) ||
           overlapsMapLocked(active_non_ubmem_ios_, addr, length);
}

bool ProcessUserAddrGuard::overlapsActiveNonUbmemIo(uint64_t addr,
                                                    uint64_t length) const {
    if (length == 0) return false;
    std::lock_guard<std::mutex> lk(mu_);
    return overlapsMapLocked(active_non_ubmem_ios_, addr, length);
}

bool ProcessUserAddrGuard::isPoisonedUserAddr(uint64_t addr,
                                              uint64_t length) const {
    if (length == 0) return false;
    std::lock_guard<std::mutex> lk(mu_);
    for (const auto& [token, iv] : useraddr_exports_) {
        (void)token;
        if (iv.state == UserAddrIntervalState::kPoisonedBackend &&
            intervalsOverlap(iv.addr, iv.length, addr, length)) {
            return true;
        }
    }
    return false;
}

size_t ProcessUserAddrGuard::abandonedUserAddrCount() const {
    std::lock_guard<std::mutex> lk(mu_);
    size_t count = 0;
    for (const auto& [token, iv] : useraddr_exports_) {
        (void)token;
        if (iv.state == UserAddrIntervalState::kAbandonedBusy) {
            ++count;
        }
    }
    return count;
}

}  // namespace mooncake::tent::ubmem
