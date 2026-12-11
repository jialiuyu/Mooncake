// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "tent/transport/ubmem/copy_workers.h"

#include <glog/logging.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <exception>
#include <utility>

#include "tent/transport/ubmem/obmm_abi.h"

namespace mooncake::tent::ubmem {

UbMemCopyWorkers::UbMemCopyWorkers(std::shared_ptr<ObmmAdapter> adapter,
                                   const UbMemParams& params)
    : adapter_(std::move(adapter)), params_(params) {}

UbMemCopyWorkers::~UbMemCopyWorkers() { stop(); }

void UbMemCopyWorkers::writeMemoryBarrier() noexcept {
#if defined(__aarch64__)
    asm volatile("dsb st" ::: "memory");
#else
    std::atomic_thread_fence(std::memory_order_seq_cst);
#endif
}

size_t UbMemCopyWorkers::clampPriority(int priority) noexcept {
    if (priority <= PRIO_HIGH) return 0;
    if (priority == PRIO_MEDIUM) return 1;
    return 2;
}

bool UbMemCopyWorkers::shouldRunAsync(size_t length) const noexcept {
    return params_.worker_count > 0 && length > 0 &&
           length >= params_.async_threshold_bytes;
}

Status UbMemCopyWorkers::start() {
    std::vector<std::thread> spawned;
    {
        std::lock_guard<std::mutex> lock(mu_);
        if (started_) return Status::OK();
        stopping_ = false;
        shutdown_ = false;
        started_ = true;
    }

    try {
        spawned.reserve(params_.worker_count);
        for (size_t i = 0; i < params_.worker_count; ++i) {
            auto entry = [this]() { workerLoop(); };
            if (thread_factory_) {
                spawned.push_back(thread_factory_(std::move(entry)));
            } else {
                spawned.emplace_back(std::move(entry));
            }
        }
    } catch (const std::exception& e) {
        {
            std::lock_guard<std::mutex> lock(mu_);
            stopping_ = true;
            shutdown_ = true;
        }
        queue_cv_.notify_all();
        for (auto& t : spawned) {
            if (t.joinable()) t.join();
        }
        {
            std::lock_guard<std::mutex> lock(mu_);
            started_ = false;
            stopping_ = false;
            shutdown_ = false;
        }
        return Status::InternalError(
            std::string("Failed to spawn UB.MEM copy worker thread: ") +
            e.what() + LOC_MARK);
    }

    {
        std::lock_guard<std::mutex> lock(mu_);
        threads_ = std::move(spawned);
    }
    return Status::OK();
}

Status UbMemCopyWorkers::quiesce() {
    std::unique_lock<std::mutex> lock(mu_);
    stopping_ = true;
    quiesce_cv_.wait(lock, [this] {
        return inflight_slices_ == 0 && pending_async_tasks_ == 0 &&
               inflight_sync_tasks_ == 0;
    });
    return Status::OK();
}

void UbMemCopyWorkers::stop() {
    std::vector<std::thread> to_join;
    {
        std::unique_lock<std::mutex> lock(mu_);
        stopping_ = true;
        quiesce_cv_.wait(lock, [this] {
            return inflight_slices_ == 0 && pending_async_tasks_ == 0 &&
                   inflight_sync_tasks_ == 0;
        });
        shutdown_ = true;
        to_join.swap(threads_);
        started_ = false;
    }
    queue_cv_.notify_all();
    for (auto& t : to_join) {
        if (t.joinable()) t.join();
    }
}

unsigned int UbMemCopyWorkers::effectiveAccelFlags(
    const UbMemTask& task) const noexcept {
    if (task.has_explicit_accel_flags) {
        return task.accel_flags;
    }
    if (task.request.target_id == LOCAL_SEGMENT_ID ||
        params_.remote_cacheable) {
        return 0u;
    }
    return task.request.opcode == Request::WRITE ? kObmmAccelNcDst
                                                 : kObmmAccelNcSrc;
}

bool UbMemCopyWorkers::copyChunk(void* dst, const void* src, size_t length,
                                 bool is_write,
                                 unsigned int accel_flags) const {
    if (length == 0) return true;
    bool copied = false;
    if (accel_flags != 0 && adapter_ && adapter_->hasAccelCopy()) {
        Status s =
            adapter_->accelMemcpy(dst, src, length, /*threads=*/1, accel_flags);
        if (s.ok()) {
            copied = true;
        } else if (s.IsNotImplemented()) {
            // Hardware lacks FEAT_LS64 for NC destination copies or accel
            // path is unsupported; fall back cleanly to standard memcpy.
            LOG_FIRST_N(WARNING, 1)
                << "UbMem accelMemcpy unsupported for flags=" << accel_flags
                << " (" << s.ToString() << "); falling back to std::memcpy";
        } else {
            LOG(ERROR) << "UbMem accelMemcpy failed: " << s.ToString();
            return false;
        }
    }
    if (!copied) {
        std::memcpy(dst, src, length);
    }
    if (is_write || (accel_flags & kObmmAccelNcDst) != 0) {
        writeMemoryBarrier();
    }
    return true;
}

void UbMemCopyWorkers::executeSync(const std::shared_ptr<UbMemTask>& task) {
    if (task->canceled.load(std::memory_order_acquire)) {
        task->target.pin.reset();
        task->status.store(TransferStatusEnum::CANCELED,
                           std::memory_order_release);
        auto cb = std::move(task->notify_progress);
        if (cb) cb();
        return;
    }

    const bool is_write = (task->request.opcode == Request::WRITE);
    void* dst = is_write ? task->target.remote_va : task->request.source;
    const void* src = is_write ? task->request.source : task->target.remote_va;
    const unsigned int accel_flags = effectiveAccelFlags(*task);

    const bool ok =
        copyChunk(dst, src, task->request.length, is_write, accel_flags);
    task->target.pin.reset();
    if (ok) {
        task->transferred_bytes.store(task->request.length,
                                      std::memory_order_release);
        task->status.store(TransferStatusEnum::COMPLETED,
                           std::memory_order_release);
    } else {
        task->status.store(TransferStatusEnum::FAILED,
                           std::memory_order_release);
    }
    auto cb = std::move(task->notify_progress);
    if (cb) cb();
}

Status UbMemCopyWorkers::submitTasks(
    const std::vector<std::shared_ptr<UbMemTask>>& tasks) {
    if (tasks.empty()) return Status::OK();

    size_t async_tasks = 0;
    size_t sync_tasks = 0;
    for (const auto& task : tasks) {
        if (!task) {
            return Status::InvalidArgument("Null UbMemTask in submitTasks"
                                           LOC_MARK);
        }
        if (shouldRunAsync(task->request.length)) {
            ++async_tasks;
        } else {
            ++sync_tasks;
        }
    }

    // Admission first: check lifecycle and async quota, and reserve the async
    // task count BEFORE expanding any slices, so an over-quota or stopping
    // submission never allocates O(length / slice_size) slice entries.
    {
        std::lock_guard<std::mutex> lock(mu_);
        if (stopping_ || shutdown_) {
            return Status::InvalidArgument(
                "UbMemCopyWorkers is stopping or stopped" LOC_MARK);
        }
        if (async_tasks > 0 && !started_) {
            return Status::InvalidArgument(
                "UbMemCopyWorkers has not been started" LOC_MARK);
        }
        // Async capacity checks ONLY async tasks; concurrent inline sync copies
        // do not starve idle workers of async capacity.
        if (async_tasks > 0 &&
            (async_tasks > params_.max_pending_tasks ||
             pending_async_tasks_ > params_.max_pending_tasks - async_tasks)) {
            return Status::TooManyRequests(
                "UbMem async queue capacity exceeded" LOC_MARK);
        }
        pending_async_tasks_ += async_tasks;
        inflight_sync_tasks_ += sync_tasks;
    }
    // Rolls back the admission reservation on any failure below.
    auto rollbackReservation = [&] {
        std::lock_guard<std::mutex> lock(mu_);
        pending_async_tasks_ -= async_tasks;
        inflight_sync_tasks_ -= sync_tasks;
        if (inflight_slices_ == 0 && pending_async_tasks_ == 0 &&
            inflight_sync_tasks_ == 0) {
            quiesce_cv_.notify_all();
        }
    };

    // Pre-build staged slice lists before mutating any shared queue so
    // allocation errors cannot leave partial queues behind.
    std::array<std::vector<SliceWork>, kNumPriorities> staged;
    std::vector<std::pair<std::shared_ptr<UbMemTask>, size_t>> task_slice_counts;
    size_t newly_queued_slices = 0;
    if (async_tasks > 0) {
        try {
            task_slice_counts.reserve(async_tasks);
            const size_t slice_size = params_.slice_size_bytes;
            size_t slice_index = 0;
            for (const auto& task : tasks) {
                if (!shouldRunAsync(task->request.length)) continue;
                const size_t total_len = task->request.length;
                // Overflow-free ceiling division (total_len > 0, slice_size >=
                // 4096).
                const size_t num_slices = (total_len - 1) / slice_size + 1;
                const size_t prio = clampPriority(task->request.priority);
                auto& dst_vec = staged[prio];
                size_t offset = 0;
                while (offset < total_len) {
                    if (slice_alloc_hook_) {
                        slice_alloc_hook_(slice_index);
                    }
                    const size_t chunk =
                        std::min(slice_size, total_len - offset);
                    dst_vec.push_back(SliceWork{task, offset, chunk});
                    offset += chunk;
                    ++slice_index;
                }
                task_slice_counts.emplace_back(task, num_slices);
                newly_queued_slices += num_slices;
            }
        } catch (const std::exception& e) {
            rollbackReservation();
            return Status::InternalError(
                std::string("Failed to allocate UB.MEM async slices: ") +
                e.what() + LOC_MARK);
        }
    }

    if (async_tasks > 0) {
        std::unique_lock<std::mutex> lock(mu_);
        if (stopping_ || shutdown_) {
            lock.unlock();
            rollbackReservation();
            return Status::InvalidArgument(
                "UbMemCopyWorkers is stopping or stopped" LOC_MARK);
        }
        std::array<size_t, kNumPriorities> pushed{};
        try {
            for (size_t prio = 0; prio < kNumPriorities; ++prio) {
                auto& q = queues_[prio];
                for (auto& sw : staged[prio]) {
                    q.push_back(std::move(sw));
                    ++pushed[prio];
                }
            }
        } catch (const std::exception& e) {
            for (size_t prio = 0; prio < kNumPriorities; ++prio) {
                auto& q = queues_[prio];
                for (size_t n = 0; n < pushed[prio]; ++n) {
                    q.pop_back();
                }
            }
            lock.unlock();
            rollbackReservation();
            return Status::InternalError(
                std::string("Failed to enqueue UB.MEM async slices: ") +
                e.what() + LOC_MARK);
        }
        for (const auto& [task, num_slices] : task_slice_counts) {
            task->remaining_slices.store(num_slices, std::memory_order_relaxed);
        }
        queued_slices_ += newly_queued_slices;
        inflight_slices_ += newly_queued_slices;
    }

    if (newly_queued_slices == 1) {
        queue_cv_.notify_one();
    } else if (newly_queued_slices > 1) {
        queue_cv_.notify_all();
    }

    if (sync_tasks > 0) {
        for (const auto& task : tasks) {
            if (!shouldRunAsync(task->request.length)) {
                executeSync(task);
            }
        }
        std::lock_guard<std::mutex> lock(mu_);
        inflight_sync_tasks_ -= sync_tasks;
        if (inflight_slices_ == 0 && pending_async_tasks_ == 0 &&
            inflight_sync_tasks_ == 0) {
            quiesce_cv_.notify_all();
        }
    }

    return Status::OK();
}

void UbMemCopyWorkers::workerLoop() {
    while (true) {
        SliceWork work;
        {
            std::unique_lock<std::mutex> lock(mu_);
            queue_cv_.wait(lock, [this] {
                return queued_slices_ > 0 || shutdown_;
            });
            if (queued_slices_ == 0 && shutdown_) {
                return;
            }
            for (size_t prio = 0; prio < kNumPriorities; ++prio) {
                if (!queues_[prio].empty()) {
                    work = std::move(queues_[prio].front());
                    queues_[prio].pop_front();
                    --queued_slices_;
                    break;
                }
            }
        }

        auto& task = work.task;
        if (task->canceled.load(std::memory_order_acquire)) {
            task->canceled_slices.fetch_add(1, std::memory_order_relaxed);
        } else {
            const bool is_write = (task->request.opcode == Request::WRITE);
            auto* local_ptr =
                static_cast<uint8_t*>(task->request.source) + work.offset;
            auto* remote_ptr =
                static_cast<uint8_t*>(task->target.remote_va) + work.offset;
            void* dst = is_write ? remote_ptr : local_ptr;
            const void* src = is_write ? local_ptr : remote_ptr;
            const unsigned int accel_flags = effectiveAccelFlags(*task);
            if (copyChunk(dst, src, work.length, is_write, accel_flags)) {
                task->transferred_bytes.fetch_add(work.length,
                                                  std::memory_order_relaxed);
            } else {
                task->failed.store(true, std::memory_order_release);
            }
        }

        const size_t prev_remaining =
            task->remaining_slices.fetch_sub(1, std::memory_order_acq_rel);
        const bool is_last_slice = (prev_remaining == 1);
        if (is_last_slice) {
            // Strict ordering: drop pin -> publish status -> notify_progress ->
            // decrement pending/inflight & wake quiesce().
            task->target.pin.reset();
            TransferStatusEnum final_status = TransferStatusEnum::COMPLETED;
            if (task->failed.load(std::memory_order_acquire)) {
                final_status = TransferStatusEnum::FAILED;
            } else if (task->canceled_slices.load(std::memory_order_acquire) >
                       0) {
                final_status = TransferStatusEnum::CANCELED;
            }
            task->status.store(final_status, std::memory_order_release);
            auto cb = std::move(task->notify_progress);
            if (cb) cb();
        }

        {
            std::lock_guard<std::mutex> lock(mu_);
            --inflight_slices_;
            if (is_last_slice) {
                --pending_async_tasks_;
            }
            if (inflight_slices_ == 0 && pending_async_tasks_ == 0 &&
                inflight_sync_tasks_ == 0) {
                quiesce_cv_.notify_all();
            }
        }
    }
}

}  // namespace mooncake::tent::ubmem
