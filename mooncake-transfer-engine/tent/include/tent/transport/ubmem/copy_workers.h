// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#ifndef TENT_TRANSPORT_UBMEM_COPY_WORKERS_H_
#define TENT_TRANSPORT_UBMEM_COPY_WORKERS_H_

#include <array>
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include "tent/common/status.h"
#include "tent/common/types.h"
#include "tent/transport/ubmem/obmm_adapter.h"
#include "tent/transport/ubmem/params.h"
#include "tent/transport/ubmem/remote_cache.h"

namespace mooncake::tent::ubmem {

struct UbMemTask {
    Request request{};
    ResolvedTarget target{};
    // Explicit two-sided NC mapping flags (kObmmAccelNcSrc / kObmmAccelNcDst)
    // populated by UbMemTransport from actual local/remote mmap attributes.
    bool has_explicit_accel_flags = false;
    unsigned int accel_flags = 0;
    std::atomic<TransferStatusEnum> status{TransferStatusEnum::PENDING};
    std::atomic<size_t> transferred_bytes{0};
    std::atomic<size_t> remaining_slices{0};
    std::atomic<size_t> canceled_slices{0};
    std::atomic<bool> canceled{false};
    std::atomic<bool> failed{false};
    std::function<void()> notify_progress;
};

// Hybrid sync/async copy executor:
// - Tasks with length < async_threshold_bytes or worker_count == 0 execute
//   synchronously on the submitting thread for minimal latency without
//   consuming async worker capacity (max_pending_tasks).
// - Larger tasks are sliced by slice_size_bytes and scheduled across a bounded
//   priority-ordered worker pool with exception-safe all-or-nothing enqueue.
// - Every WRITE issues a post-write memory barrier before reporting COMPLETED.
class UbMemCopyWorkers {
   public:
    using ThreadFactory = std::function<std::thread(std::function<void()>)>;
    using SliceAllocHook = std::function<void(size_t slice_index)>;

    UbMemCopyWorkers(std::shared_ptr<ObmmAdapter> adapter,
                     const UbMemParams& params);
    ~UbMemCopyWorkers();

    UbMemCopyWorkers(const UbMemCopyWorkers&) = delete;
    UbMemCopyWorkers& operator=(const UbMemCopyWorkers&) = delete;

    // Spawns worker threads; on partial thread-creation failure joins already
    // spawned threads, resets state cleanly, and returns Status::InternalError
    // instead of propagating std::system_error.
    Status start();

    // Rejects subsequent submissions and blocks until all in-flight slices,
    // inline sync executions, and completion callbacks finish.
    Status quiesce();

    // Quiesces and joins all worker threads.
    void stop();

    [[nodiscard]] bool shouldRunAsync(size_t length) const noexcept;

    // All-or-nothing batch submission: checks stopping state and
    // max_pending_tasks async capacity before queuing or executing any task.
    Status submitTasks(const std::vector<std::shared_ptr<UbMemTask>>& tasks);

    void setThreadFactoryForTest(ThreadFactory factory) {
        thread_factory_ = std::move(factory);
    }
    void setSliceAllocHookForTest(SliceAllocHook hook) {
        slice_alloc_hook_ = std::move(hook);
    }

    static void writeMemoryBarrier() noexcept;

   private:
    struct SliceWork {
        std::shared_ptr<UbMemTask> task;
        size_t offset = 0;
        size_t length = 0;
    };

    static constexpr size_t kNumPriorities = 3;

    static size_t clampPriority(int priority) noexcept;
    [[nodiscard]] unsigned int effectiveAccelFlags(
        const UbMemTask& task) const noexcept;
    bool copyChunk(void* dst, const void* src, size_t length, bool is_write,
                   unsigned int accel_flags) const;
    void executeSync(const std::shared_ptr<UbMemTask>& task);
    void workerLoop();

    std::shared_ptr<ObmmAdapter> adapter_;
    UbMemParams params_;
    ThreadFactory thread_factory_;
    SliceAllocHook slice_alloc_hook_;

    std::mutex mu_;
    std::condition_variable queue_cv_;
    std::condition_variable quiesce_cv_;
    std::array<std::deque<SliceWork>, kNumPriorities> queues_;
    size_t queued_slices_{0};
    size_t inflight_slices_{0};
    size_t pending_async_tasks_{0};
    size_t inflight_sync_tasks_{0};
    bool started_{false};
    bool stopping_{false};
    bool shutdown_{false};

    std::vector<std::thread> threads_;
};

}  // namespace mooncake::tent::ubmem

#endif  // TENT_TRANSPORT_UBMEM_COPY_WORKERS_H_
