// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "tent/transport/ubmem/ubmem_transport.h"

#include <glog/logging.h>
#include <sched.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstring>
#include <limits>
#include <utility>

#include "tent/transport/ubmem/metadata.h"
#include "tent/transport/ubmem/useraddr_guard.h"

namespace mooncake {
namespace tent {
namespace {

uint64_t initialGenerationSeed() {
    const uint64_t wall = static_cast<uint64_t>(
        std::chrono::system_clock::now().time_since_epoch().count());
    const uint64_t steady = static_cast<uint64_t>(
        std::chrono::steady_clock::now().time_since_epoch().count());
    return (wall ^ steady) | 1ULL;
}

bool rangeWithin(uint64_t base, uint64_t length, uint64_t addr,
                 uint64_t req_len) {
    if (addr < base) return false;
    const uint64_t offset = addr - base;
    if (offset > length) return false;
    return req_len <= length - offset;
}

}  // namespace

UbMemTransport::UbMemTransport(std::shared_ptr<ubmem::ObmmAdapter> adapter)
    : next_generation_(initialGenerationSeed()),
      guard_owner_id_(ubmem::ProcessUserAddrGuard::nextOwnerId()),
      adapter_(std::move(adapter)),
      adapter_injected_(adapter_ != nullptr) {
    (void)AbandonedManagedAllocs::instance();
}

UbMemTransport::~UbMemTransport() {
    auto status = uninstall();
    if (!status.ok()) {
        LOG(WARNING) << "UbMemTransport destructor cleanup incomplete: "
                     << status.code() << " " << status.message();
    }
    if (adapter_) {
        auto& abandoned_managed = AbandonedManagedAllocs::instance();
        std::scoped_lock lock(mem_mutex_, abandoned_managed.mutex);
        if (!local_allocs_.empty() || !detached_allocs_.empty()) {
            auto& group = abandoned_slot_.front();
            group.adapter = adapter_;
            group.owned.swap(local_allocs_);
            group.detached.swap(detached_allocs_);
            abandoned_managed.groups.splice(abandoned_managed.groups.end(),
                                            abandoned_slot_);
        }
    }
    // NEVER release ProcessUserAddrGuard tokens for useraddr exports whose
    // native obmm_unexport did not finish! Transfer them (along with adapter_
    // and mem_id) to the immortal process-wide ProcessUserAddrGuard so the
    // memory stays isolated across all engines in this process until
    // drainAbandonedUserAddrExports() completes native obmm_unexport.
    auto& guard = ubmem::ProcessUserAddrGuard::instance();
    std::lock_guard<std::mutex> lock(mem_mutex_);
    for (const auto& [key, exp] : useraddr_exports_) {
        guard.adoptAbandonedUserAddrExport(exp.guard_token, adapter_,
                                           exp.mem_id, status.message());
    }
    for (const auto& exp : stranded_useraddr_unexports_) {
        guard.adoptAbandonedUserAddrExport(exp.guard_token, adapter_,
                                           exp.mem_id, status.message());
    }
}

bool UbMemTransport::isHostLocation(const std::string& location) {
    if (location.empty() || location == kWildcardLocation) return true;
    return LocationParser(location).type() == "cpu";
}

int UbMemTransport::resolveNumaNode(const std::string& location) const {
    if (!location.empty() && location != kWildcardLocation) {
        LocationParser parser(location);
        if (parser.type() == "cpu" && parser.index() >= 0) {
            return parser.index();
        }
    }
    if (params_.default_numa_node >= 0) {
        return params_.default_numa_node;
    }
#ifdef __linux__
    unsigned cpu = 0;
    unsigned node = 0;
    if (::getcpu(&cpu, &node) == 0 &&
        node < ubmem::kObmmMaxLocalNumaNodes) {
        return static_cast<int>(node);
    }
#endif
    return 0;
}

Status UbMemTransport::resolveControllerWithParams(
    const ubmem::UbMemParams& params,
    const std::shared_ptr<ubmem::ObmmAdapter>& adapter, int numa_node,
    ubmem::ObmmControllerInfo& out) {
    if (params.lookupConfiguredController(numa_node, out)) {
        if (!out.has_cna && adapter) {
            ubmem::ObmmControllerInfo discovered{};
            CHECK_STATUS(
                adapter->resolveLocalControllerByEid(out.eid, discovered));
            out.cna = discovered.cna;
            out.has_cna = discovered.has_cna;
        }
        if (!out.hasNonZeroEid()) {
            return Status::InvalidArgument(
                "Configured UB.MEM provider controller has all-zero EID"
                LOC_MARK);
        }
        return Status::OK();
    }
    if (numa_node >= 0 && !params.has_local_eid &&
        !params.numa_controllers.empty()) {
        return Status::DeviceNotFound(
            "No configured transports/ubmem/numa_controllers entry matches "
            "NUMA node " +
            std::to_string(numa_node) +
            "; refusing cross-socket UBC fallback" LOC_MARK);
    }
    if (!adapter) {
        return Status::DeviceNotFound(
            "OBMM adapter unavailable while resolving local UB controller"
            LOC_MARK);
    }
    CHECK_STATUS(adapter->resolveLocalController(numa_node, out));
    if (!out.hasNonZeroEid()) {
        return Status::InvalidArgument(
            "Resolved UB.MEM provider controller has all-zero EID" LOC_MARK);
    }
    return Status::OK();
}

Status UbMemTransport::resolveProviderController(
    int numa_node, ubmem::ObmmControllerInfo& out) const {
    return resolveControllerWithParams(params_, adapter_, numa_node, out);
}

bool UbMemTransport::overlapsUserAddrExport(uint64_t addr,
                                            uint64_t length) const {
    if (length == 0) return false;
    return ubmem::ProcessUserAddrGuard::instance().overlapsUserAddr(addr,
                                                                    length);
}

bool UbMemTransport::isManagedPoolRange(uint64_t addr, uint64_t length) const {
    if (length == 0) return false;
    std::lock_guard<std::mutex> lock(mem_mutex_);
    auto it = local_allocs_.upper_bound(addr);
    if (it == local_allocs_.begin()) return false;
    --it;
    return it->second.state == LocalAllocState::kMapped && !it->second.freeing &&
           rangeWithin(it->first, it->second.mapped_length, addr, length);
}

bool UbMemTransport::hasPendingLocalCleanupLocked() const noexcept {
    return !local_allocs_.empty() || !useraddr_exports_.empty() ||
           !stranded_useraddr_unexports_.empty() || !detached_allocs_.empty();
}

bool UbMemTransport::hasPendingCleanup() const {
    {
        std::lock_guard<std::mutex> lock(mem_mutex_);
        if (hasPendingLocalCleanupLocked()) return true;
    }
    std::shared_lock<std::shared_mutex> ops_guard(ops_mutex_);
    return remote_cache_ && remote_cache_->hasPendingCleanup();
}

bool UbMemTransport::isLocalAddrNonCacheable(uint64_t addr,
                                             uint64_t length) const {
    auto& guard = ubmem::ProcessUserAddrGuard::instance();
    return guard.overlapsManagedNc(addr, length) ||
           guard.overlapsUserAddr(addr, length);
}

Status UbMemTransport::closeRemoteSegment(SegmentID handle) {
    if (handle == LOCAL_SEGMENT_ID) return Status::OK();
    std::shared_lock<std::shared_mutex> ops_guard(ops_mutex_);
    if (!remote_cache_) return Status::OK();
    return remote_cache_->releasePeer(handle);
}

void UbMemTransport::finishCloseRemoteSegment(SegmentID handle) {
    if (handle == LOCAL_SEGMENT_ID) return;
    std::shared_lock<std::shared_mutex> ops_guard(ops_mutex_);
    if (!remote_cache_) return;
    remote_cache_->finishReleasePeer(handle);
}

void UbMemTransport::addTransportTag(BufferDesc& desc) {
    if (std::find(desc.transports.begin(), desc.transports.end(),
                  TransportType::UBMEM) == desc.transports.end()) {
        desc.transports.push_back(TransportType::UBMEM);
    }
}

void UbMemTransport::removeTransportTag(BufferDesc& desc) {
    desc.transport_attrs.erase(TransportType::UBMEM);
    desc.transports.erase(
        std::remove(desc.transports.begin(), desc.transports.end(),
                    TransportType::UBMEM),
        desc.transports.end());
}

Status UbMemTransport::LocalManagedAlloc::release(
    ubmem::ObmmAdapter& adapter) try {
    if (state == LocalAllocState::kMapped ||
        state == LocalAllocState::kUnmapping) {
        state = LocalAllocState::kUnmapping;
        CHECK_STATUS(adapter.unmapDeviceReserveVa(mapped_addr, mapped_length,
                                                  reservation));
        if (nc_token != 0) {
            ubmem::ProcessUserAddrGuard::instance().releaseManagedNc(nc_token);
            nc_token = 0;
        }
        state = LocalAllocState::kAwaitingUnexport;
    }

    Status native_status = Status::OK();
    if (state == LocalAllocState::kAwaitingUnexport) {
        native_status = adapter.unexportMemory(mem_id, 0);
        if (ubmem::isRetryableObmmCleanupStatus(native_status)) {
            return native_status;
        }
        if (native_status.IsInvalidEntry()) native_status = Status::OK();
        state = LocalAllocState::kAwaitingVaRelease;
    }
    if (reservation) {
        auto s = adapter.releaseReservedVa(reservation, mapped_length);
        if (!s.ok()) {
            if (native_status.ok()) return s;
            return native_status;
        }
        reservation = nullptr;
    }
    state = LocalAllocState::kReleased;
    return native_status;
} catch (const std::bad_alloc&) {
    // The native adapter preserves its errno classification. If constructing
    // another diagnostic fails, keep the current release phase for retry.
    return Status::InternalError({});
}

UbMemTransport::AbandonedManagedAllocs&
UbMemTransport::AbandonedManagedAllocs::instance() {
    static auto* abandoned = new AbandonedManagedAllocs;
    return *abandoned;
}

void UbMemTransport::AbandonedManagedAllocs::drain() {
    std::list<AbandonedManagedGroup> work;
    {
        std::lock_guard<std::mutex> lock(mutex);
        work.splice(work.end(), groups);
    }
    for (auto it = work.begin(); it != work.end();) {
        auto current = it++;
        auto drain_records = [&](auto& records) {
            for (auto ri = records.begin(); ri != records.end();) {
                auto& alloc = ri->second;
                auto status = alloc.release(*current->adapter);
                if (!status.ok()) {
                    LOG(WARNING) << "Deferred managed OBMM cleanup, mem_id="
                                 << alloc.mem_id << ": " << status.code() << " "
                                 << status.message();
                }
                if (alloc.state == LocalAllocState::kReleased) {
                    ri = records.erase(ri);
                } else {
                    ++ri;
                }
            }
        };
        drain_records(current->owned);
        drain_records(current->detached);
        if (!current->owned.empty() || !current->detached.empty()) {
            std::lock_guard<std::mutex> lock(mutex);
            groups.splice(groups.end(), work, current);
        }
    }
}

Status UbMemTransport::retryFailedUnexports(bool include_local_allocs) {
    std::lock_guard<std::mutex> managed_lock(managed_mutex_);
    std::list<StrandedUserAddrExport> stranded_useraddr;
    {
        std::lock_guard<std::mutex> lock(mem_mutex_);
        if (!hasPendingLocalCleanupLocked()) return Status::OK();
        if (!adapter_) {
            return Status::DeviceNotFound(
                "No OBMM adapter for native cleanup" LOC_MARK);
        }
        stranded_useraddr.swap(stranded_useraddr_unexports_);
    }
    Status first_err = Status::OK();
    auto release_pending = [&](auto& records, bool addresses_tracked) {
        std::unique_lock<std::mutex> lock(mem_mutex_);
        for (auto it = records.begin(); it != records.end();) {
            auto current = it++;
            if (current->second.state == LocalAllocState::kMapped) continue;
            current->second.freeing = true;
            auto alloc = current->second;
            lock.unlock();
            auto status = alloc.release(*adapter_);
            lock.lock();
            if (alloc.state == LocalAllocState::kReleased) {
                records.erase(current);
            } else {
                alloc.freeing = false;
                current->second = alloc;
                if (addresses_tracked && !alloc.ownsPublicAddress()) {
                    auto node = records.extract(current);
                    node.key() = alloc.mem_id;
                    detached_allocs_.insert(std::move(node));
                }
            }
            if (!status.ok() && first_err.ok()) first_err = std::move(status);
        }
    };
    release_pending(detached_allocs_, false);
    if (include_local_allocs) release_pending(local_allocs_, true);

    for (auto it = stranded_useraddr.begin(); it != stranded_useraddr.end();) {
        auto current = it++;
        const auto& item = *current;
        Status status;
        try {
            status = adapter_->unexportMemory(item.mem_id, 0);
        } catch (...) {
            status = Status::InternalError({});
        }
        auto& guard = ubmem::ProcessUserAddrGuard::instance();
        if (status.ok() || status.IsInvalidEntry()) {
            guard.releaseUserAddrExport(item.guard_token);
            continue;
        }
        if (ubmem::isRetryableObmmCleanupStatus(status)) {
            std::lock_guard<std::mutex> lock(mem_mutex_);
            stranded_useraddr_unexports_.splice(
                stranded_useraddr_unexports_.end(), stranded_useraddr, current);
        } else {
            guard.poisonUserAddrExport(item.guard_token, item.mem_id,
                                       status.message());
        }
        if (first_err.ok()) first_err = std::move(status);
    }

    return first_err;
}

Status UbMemTransport::install(std::string& local_segment_name,
                               std::shared_ptr<ControlService> metadata,
                               std::shared_ptr<Topology> local_topology,
                               std::shared_ptr<Config> conf) {
    AbandonedManagedAllocs::instance().drain();
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (installed_.load(std::memory_order_acquire)) {
        return Status::InvalidArgument(
            "UB.MEM transport has already been installed" LOC_MARK);
    }
    bool pending_prev_cleanup = false;
    {
        std::lock_guard<std::mutex> mem_lock(mem_mutex_);
        pending_prev_cleanup = hasPendingLocalCleanupLocked();
    }
    if (!pending_prev_cleanup && remote_cache_ &&
        remote_cache_->hasPendingCleanup()) {
        pending_prev_cleanup = true;
    }
    if (pending_prev_cleanup) {
        return Status::TooManyRequests(
            "UB.MEM transport still has pending native OBMM cleanups from a "
            "previous lifecycle; retry uninstall() before re-installing"
            LOC_MARK);
    }
    if (local_segment_name.empty()) {
        return Status::InvalidArgument(
            "UB.MEM transport requires non-empty local segment name" LOC_MARK);
    }
    if (!metadata) {
        return Status::InvalidArgument(
            "UB.MEM transport requires non-null ControlService" LOC_MARK);
    }

    auto effective_conf = conf ? conf : std::make_shared<Config>();
    ubmem::UbMemParams parsed;
    CHECK_STATUS(ubmem::UbMemParams::FromConfig(*effective_conf, parsed));
    if (!parsed.enable) {
        return Status::InvalidArgument(
            "UB.MEM transport is disabled in configuration" LOC_MARK);
    }

    if (!adapter_) {
        adapter_ = ubmem::createDefaultObmmAdapter();
    }
    if (!adapter_ || !adapter_->available()) {
        if (!adapter_injected_) adapter_.reset();
        return Status::DeviceNotFound(
            "OBMM runtime is unavailable for UB.MEM transport" LOC_MARK);
    }

    auto init_status = adapter_->initialize(parsed);
    if (!init_status.ok()) {
        if (!adapter_injected_) adapter_.reset();
        return init_status;
    }

    // Verify usable local UB controller resolution before installing UBMEM;
    // otherwise let TransferEngineImpl skip UBMEM and fall back cleanly.
    Status probe_status = Status::OK();
    if (parsed.default_numa_node >= 0) {
        ubmem::ObmmControllerInfo probe_ctrl{};
        probe_status = resolveControllerWithParams(
            parsed, adapter_, parsed.default_numa_node, probe_ctrl);
    } else if (!parsed.numa_controllers.empty()) {
        for (const auto& [numa_id, info] : parsed.numa_controllers) {
            (void)info;
            ubmem::ObmmControllerInfo probe_ctrl{};
            probe_status = resolveControllerWithParams(parsed, adapter_,
                                                       numa_id, probe_ctrl);
            if (!probe_status.ok()) break;
        }
    } else {
        ubmem::ObmmControllerInfo probe_ctrl{};
        probe_status =
            resolveControllerWithParams(parsed, adapter_, -1, probe_ctrl);
    }
    if (!probe_status.ok()) {
        (void)adapter_->shutdown();
        if (!adapter_injected_) adapter_.reset();
        return probe_status;
    }

    auto worker_pool =
        std::make_unique<ubmem::UbMemCopyWorkers>(adapter_, parsed);
    auto start_status = worker_pool->start();
    if (!start_status.ok()) {
        (void)adapter_->shutdown();
        if (!adapter_injected_) adapter_.reset();
        return start_status;
    }

    ubmem::UbMemSegmentMetadata seg_meta;
    seg_meta.local_cacheable = parsed.local_cacheable;
    seg_meta.remote_cacheable = parsed.remote_cacheable;
    std::string encoded_seg;
    auto seg_status = ubmem::encodeSegmentMetadata(seg_meta, encoded_seg);
    if (seg_status.ok()) {
        seg_status = metadata->segmentManager().updateLocal(
            [&](SegmentDesc& seg) -> Status {
                if (seg.type != SegmentType::Memory) {
                    return Status::InvalidArgument(
                        "UB.MEM transport requires a Memory local segment"
                        LOC_MARK);
                }
                std::get<MemorySegmentDesc>(seg.detail)
                    .getTransportAttrs(
                        static_cast<int>(TransportType::UBMEM)) = encoded_seg;
                return Status::OK();
            });
    }
    if (!seg_status.ok()) {
        worker_pool->stop();
        (void)adapter_->shutdown();
        if (!adapter_injected_) adapter_.reset();
        return seg_status;
    }

    local_segment_name_ = local_segment_name;
    metadata_ = std::move(metadata);
    local_topology_ = std::move(local_topology);
    conf_ = std::move(effective_conf);
    params_ = parsed;
    next_generation_.store(initialGenerationSeed(), std::memory_order_relaxed);

    remote_cache_ =
        std::make_unique<ubmem::UbMemRemoteCache>(adapter_, params_, metadata_);
    copy_workers_ = std::move(worker_pool);

    caps = Capabilities{};
    caps.dram_to_dram = true;

    quiescing_.store(false, std::memory_order_release);
    installed_.store(true, std::memory_order_release);
    return Status::OK();
}

Status UbMemTransport::quiesce() {
    AbandonedManagedAllocs::instance().drain();
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    quiescing_.store(true, std::memory_order_release);

    Status first_err = Status::OK();
    auto recordErr = [&](Status&& s) {
        if (first_err.ok() && !s.ok()) first_err = std::move(s);
    };

    if (copy_workers_) {
        recordErr(copy_workers_->quiesce());
    }
    if (remote_cache_) {
        recordErr(remote_cache_->sweepRetired());
    }
    recordErr(retryFailedUnexports(/*include_local_allocs=*/true));
    return first_err;
}

Status UbMemTransport::uninstall() {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    {
        std::lock_guard<std::mutex> mem_lock(mem_mutex_);
        if (!installed_.load(std::memory_order_acquire) && !copy_workers_ &&
            !remote_cache_ && !hasPendingLocalCleanupLocked()) {
            return Status::OK();
        }
    }

    installed_.store(false, std::memory_order_release);
    quiescing_.store(true, std::memory_order_release);

    Status first_err = Status::OK();
    auto recordErr = [&](Status&& s) {
        if (first_err.ok() && !s.ok()) first_err = std::move(s);
    };

    if (copy_workers_) {
        recordErr(copy_workers_->quiesce());
    }

    // Fence out any concurrent allocate/free/add/remove/submit operations
    // before tearing down internal worker, cache, and adapter state.
    std::unique_lock<std::shared_mutex> ops_guard(ops_mutex_);

    if (copy_workers_) {
        copy_workers_->stop();
        copy_workers_.reset();
    }

    if (remote_cache_) {
        recordErr(remote_cache_->clear());
    }

    recordErr(retryFailedUnexports(/*include_local_allocs=*/false));

    ManagedAllocs remaining_allocs;
    {
        std::lock_guard<std::mutex> mem_lock(mem_mutex_);
        managed_pubs_.clear();
        local_allocs_.swap(remaining_allocs);
    }

    if (adapter_) {
        // ops_guard excludes registration and removal. Leave busy records in
        // their original nodes so retaining them cannot require an allocation.
        std::unique_lock<std::mutex> mem_lock(mem_mutex_);
        for (auto it = useraddr_exports_.begin();
             it != useraddr_exports_.end();) {
            auto& exp = it->second;
            mem_lock.unlock();
            Status status;
            try {
                status = adapter_->unexportMemory(exp.mem_id, 0);
            } catch (...) {
                status = Status::InternalError({});
            }
            auto& guard = ubmem::ProcessUserAddrGuard::instance();
            if (status.ok() || status.IsInvalidEntry()) {
                guard.releaseUserAddrExport(exp.guard_token);
                status = Status::OK();
            } else if (!ubmem::isRetryableObmmCleanupStatus(status)) {
                guard.poisonUserAddrExport(exp.guard_token, exp.mem_id,
                                           status.message());
            }
            mem_lock.lock();
            if (ubmem::isRetryableObmmCleanupStatus(status)) {
                exp.unexporting = false;
                ++it;
            } else {
                it = useraddr_exports_.erase(it);
            }
            recordErr(std::move(status));
        }
        mem_lock.unlock();
        while (!remaining_allocs.empty()) {
            auto node = remaining_allocs.extract(remaining_allocs.begin());
            auto& alloc = node.mapped();
            auto status = alloc.release(*adapter_);
            if (alloc.state != LocalAllocState::kReleased) {
                std::lock_guard<std::mutex> lock(mem_mutex_);
                alloc.freeing = false;
                if (alloc.ownsPublicAddress()) {
                    local_allocs_.insert(std::move(node));
                } else {
                    node.key() = alloc.mem_id;
                    detached_allocs_.insert(std::move(node));
                }
            }
            recordErr(std::move(status));
        }
    }

    bool still_pending = false;
    {
        std::lock_guard<std::mutex> mem_lock(mem_mutex_);
        still_pending = hasPendingLocalCleanupLocked();
    }
    if (remote_cache_ && remote_cache_->hasPendingCleanup()) {
        still_pending = true;
    }

    if (metadata_) {
        (void)metadata_->segmentManager().updateLocal(
            [](SegmentDesc& seg) -> Status {
                if (seg.type == SegmentType::Memory) {
                    std::get<MemorySegmentDesc>(seg.detail)
                        .transport_attrs.erase(
                            static_cast<int>(TransportType::UBMEM));
                }
                return Status::OK();
            });
    }

    if (still_pending) {
        // Keep remote_cache_ and adapter_ alive so a subsequent uninstall() or
        // quiesce() call can retry remaining unmap/unimport/unexport operations
        // instead of returning OK prematurely.
        if (!first_err.ok()) return first_err;
        return Status::TooManyRequests(
            "UB.MEM uninstall has pending native OBMM cleanups; retry uninstall"
            LOC_MARK);
    }

    remote_cache_.reset();

    if (adapter_) {
        recordErr(adapter_->shutdown());
        if (!adapter_injected_) {
            adapter_.reset();
        }
    }

    metadata_.reset();
    local_topology_.reset();
    conf_.reset();
    local_segment_name_.clear();
    caps = Capabilities{};
    return first_err;
}

Status UbMemTransport::allocateSubBatch(SubBatchRef& batch, size_t max_size) {
    auto* ubmem_batch = new UbMemSubBatch();
    ubmem_batch->max_size = max_size;
    ubmem_batch->task_list.reserve(std::min<size_t>(max_size, 1024));
    batch = ubmem_batch;
    return Status::OK();
}

Status UbMemTransport::freeSubBatch(SubBatchRef& batch) {
    auto* ubmem_batch = dynamic_cast<UbMemSubBatch*>(batch);
    if (!ubmem_batch) {
        return Status::InvalidArgument("Invalid UB.MEM sub-batch" LOC_MARK);
    }
    ubmem_batch->alive->store(false, std::memory_order_release);
    delete ubmem_batch;
    batch = nullptr;
    return Status::OK();
}

Status UbMemTransport::submitTransferTasks(
    SubBatchRef batch, const std::vector<Request>& request_list) {
    std::shared_lock<std::shared_mutex> ops_guard(ops_mutex_);
    if (!installed_.load(std::memory_order_acquire) ||
        quiescing_.load(std::memory_order_acquire)) {
        return Status::InvalidArgument(
            "UB.MEM transport is not accepting transfers" LOC_MARK);
    }
    auto* ubmem_batch = dynamic_cast<UbMemSubBatch*>(batch);
    if (!ubmem_batch) {
        return Status::InvalidArgument("Invalid UB.MEM sub-batch" LOC_MARK);
    }
    if (request_list.empty()) return Status::OK();

    std::lock_guard<std::mutex> submit_lock(ubmem_batch->submit_mutex);

    size_t current_size = 0;
    {
        std::lock_guard<std::mutex> batch_lock(ubmem_batch->mutex);
        current_size = ubmem_batch->task_list.size();
    }
    if (request_list.size() > ubmem_batch->max_size ||
        current_size > ubmem_batch->max_size - request_list.size()) {
        return Status::TooManyRequests("Exceed UB.MEM sub-batch capacity"
                                       LOC_MARK);
    }

    // Snapshot SubBatch progress notifier & shared liveness flag by value so
    // async worker threads never dereference `ubmem_batch` after freeSubBatch.
    auto batch_alive = ubmem_batch->alive;
    auto progress_cb = ubmem_batch->notify_progress;
    const BatchID progress_batch_id = ubmem_batch->progress_batch_id;

    // All-or-nothing phase 1: validate and resolve every request before
    // mutating the sub-batch or dispatching any copy work.
    std::vector<std::shared_ptr<ubmem::UbMemTask>> new_tasks;
    new_tasks.reserve(request_list.size());
    for (const auto& req : request_list) {
        if (req.opcode != Request::READ && req.opcode != Request::WRITE) {
            return Status::InvalidArgument(
                "Unsupported UB.MEM transfer opcode" LOC_MARK);
        }
        if (req.length > 0 && req.source == nullptr) {
            return Status::InvalidArgument(
                "Null local source buffer for UB.MEM transfer" LOC_MARK);
        }
        const auto src_addr = reinterpret_cast<uintptr_t>(req.source);
        if (req.length > std::numeric_limits<uint64_t>::max() - src_addr ||
            req.length >
                std::numeric_limits<uint64_t>::max() - req.target_offset) {
            return Status::InvalidArgument(
                "Address range overflow in UB.MEM transfer request" LOC_MARK);
        }

        ubmem::ResolvedTarget target;
        CHECK_STATUS(remote_cache_->resolve(req.target_id, req.target_offset,
                                            req.length, req.opcode, target));

        auto task = std::make_shared<ubmem::UbMemTask>();
        task->request = req;
        task->target = std::move(target);

        const bool local_is_nc = isLocalAddrNonCacheable(
            static_cast<uint64_t>(src_addr), req.length);
        const bool target_is_nc =
            (req.target_id == LOCAL_SEGMENT_ID)
                ? isLocalAddrNonCacheable(req.target_offset, req.length)
                : !params_.remote_cacheable;
        const bool is_write = (req.opcode == Request::WRITE);
        const bool src_is_nc = is_write ? local_is_nc : target_is_nc;
        const bool dst_is_nc = is_write ? target_is_nc : local_is_nc;
        task->has_explicit_accel_flags = true;
        task->accel_flags = (src_is_nc ? ubmem::kObmmAccelNcSrc : 0u) |
                            (dst_is_nc ? ubmem::kObmmAccelNcDst : 0u);

        if (progress_cb) {
            task->notify_progress = [batch_alive, progress_cb,
                                     progress_batch_id]() {
                if (batch_alive->load(std::memory_order_acquire)) {
                    progress_cb(progress_batch_id);
                }
            };
        }
        new_tasks.push_back(std::move(task));
    }

    // All-or-nothing phase 2: publish task slots before worker threads can
    // fire progress notifications; roll back cleanly if submitTasks rejects.
    size_t prev_size = 0;
    {
        std::lock_guard<std::mutex> batch_lock(ubmem_batch->mutex);
        if (new_tasks.size() >
            ubmem_batch->max_size - ubmem_batch->task_list.size()) {
            return Status::TooManyRequests("Exceed UB.MEM sub-batch capacity"
                                           LOC_MARK);
        }
        prev_size = ubmem_batch->task_list.size();
        ubmem_batch->task_list.insert(ubmem_batch->task_list.end(),
                                      new_tasks.begin(), new_tasks.end());
    }

    auto submit_status = copy_workers_->submitTasks(new_tasks);
    if (!submit_status.ok()) {
        std::lock_guard<std::mutex> batch_lock(ubmem_batch->mutex);
        ubmem_batch->task_list.resize(prev_size);
        return submit_status;
    }
    return Status::OK();
}

Status UbMemTransport::getTransferStatus(SubBatchRef batch, int task_id,
                                         TransferStatus& status) {
    auto* ubmem_batch = dynamic_cast<UbMemSubBatch*>(batch);
    if (!ubmem_batch) {
        return Status::InvalidArgument("Invalid UB.MEM sub-batch" LOC_MARK);
    }
    std::shared_ptr<ubmem::UbMemTask> task;
    {
        std::lock_guard<std::mutex> lock(ubmem_batch->mutex);
        if (task_id < 0 ||
            static_cast<size_t>(task_id) >= ubmem_batch->task_list.size()) {
            return Status::InvalidArgument("Invalid UB.MEM task ID" LOC_MARK);
        }
        task = ubmem_batch->task_list[static_cast<size_t>(task_id)];
    }
    status.s = task->status.load(std::memory_order_acquire);
    status.transferred_bytes =
        task->transferred_bytes.load(std::memory_order_acquire);
    return Status::OK();
}

Status UbMemTransport::cancelTransferTask(SubBatchRef batch, int task_id) {
    auto* ubmem_batch = dynamic_cast<UbMemSubBatch*>(batch);
    if (!ubmem_batch) {
        return Status::InvalidArgument("Invalid UB.MEM sub-batch" LOC_MARK);
    }
    std::shared_ptr<ubmem::UbMemTask> task;
    {
        std::lock_guard<std::mutex> lock(ubmem_batch->mutex);
        if (task_id < 0 ||
            static_cast<size_t>(task_id) >= ubmem_batch->task_list.size()) {
            return Status::InvalidArgument("Invalid UB.MEM task ID" LOC_MARK);
        }
        task = ubmem_batch->task_list[static_cast<size_t>(task_id)];
    }
    task->canceled.store(true, std::memory_order_release);
    return Status::OK();
}

Status UbMemTransport::allocateLocalMemory(void** addr, size_t size,
                                           MemoryOptions& options) {
    if (!addr) {
        return Status::InvalidArgument("Null output address pointer" LOC_MARK);
    }
    *addr = nullptr;

    std::shared_lock<std::shared_mutex> ops_guard(ops_mutex_);
    if (!installed_.load(std::memory_order_acquire) ||
        quiescing_.load(std::memory_order_acquire)) {
        return Status::InvalidArgument(
            "UB.MEM transport is not ready for allocation" LOC_MARK);
    }
    if (size == 0) {
        return Status::InvalidArgument("Allocation size must be > 0" LOC_MARK);
    }
    if (!isHostLocation(options.location)) {
        return Status::InvalidArgument(
            "UB.MEM only allocates host DRAM memory" LOC_MARK);
    }

    const int numa_node = resolveNumaNode(options.location);
    if (numa_node < 0 ||
        numa_node >= static_cast<int>(ubmem::kObmmMaxLocalNumaNodes)) {
        return Status::InvalidArgument(
            "Resolved NUMA node is out of OBMM range" LOC_MARK);
    }

    ubmem::ObmmControllerInfo provider_ctrl{};
    CHECK_STATUS(resolveProviderController(numa_node, provider_ctrl));

    const size_t align = params_.export_granularity_bytes;
    if (size > std::numeric_limits<size_t>::max() - (align - 1)) {
        return Status::InvalidArgument(
            "Allocation size overflows export granularity alignment" LOC_MARK);
    }
    const size_t aligned_size = ((size + align - 1) / align) * align;

    std::vector<size_t> numa_lengths(ubmem::kObmmMaxLocalNumaNodes, 0);
    numa_lengths[static_cast<size_t>(numa_node)] = aligned_size;

    AbandonedManagedAllocs::instance().drain();
    (void)retryFailedUnexports(/*include_local_allocs=*/false);
    // Obtain the ownership record before taking a native export. The node can
    // move between the address index and cleanup queue without allocating.
    ManagedAllocs slot;
    try {
        slot.try_emplace(0);
    } catch (const std::bad_alloc&) {
        return Status::InternalError({});
    }
    auto node = slot.extract(slot.begin());
    auto& alloc = node.mapped();
    ubmem::ObmmExportResult export_res;
    std::memcpy(export_res.desc.deid, provider_ctrl.eid.data(),
                sizeof(export_res.desc.deid));
    CHECK_STATUS(adapter_->exportPool(
        numa_lengths, params_.effectiveExportFlags(), export_res));

    // libobmm clears dcna on export output; attach the provider's controller
    // EID/CNA so consumers receive the provider identity in buffer metadata.
    std::memcpy(export_res.desc.deid, provider_ctrl.eid.data(),
                sizeof(export_res.desc.deid));
    export_res.desc.dcna = provider_ctrl.cna;

    std::lock_guard<std::mutex> managed_lock(managed_mutex_);
    alloc.mem_id = export_res.mem_id;
    alloc.state = LocalAllocState::kAwaitingUnexport;
    alloc.requested_size = size;
    alloc.mapped_length = aligned_size;
    alloc.desc = export_res.desc;
    alloc.numa_node = numa_node;

    auto rollback = [&](Status reason) {
        auto status = alloc.release(*adapter_);
        if (alloc.state != LocalAllocState::kReleased) {
            std::lock_guard<std::mutex> lock(mem_mutex_);
            node.key() = alloc.mem_id;
            detached_allocs_.insert(std::move(node));
        }
        if (!status.ok()) {
            LOG(WARNING) << "Managed OBMM allocation rollback: "
                         << status.code() << " " << status.message();
        }
        return reason;
    };

    void* mapped = nullptr;
    auto map_status = adapter_->mapDevice(alloc.mem_id, aligned_size,
                                          params_.local_cacheable, mapped);
    if (!map_status.ok()) return rollback(std::move(map_status));
    const auto base = reinterpret_cast<uint64_t>(mapped);
    {
        std::unique_lock<std::mutex> lock(mem_mutex_);
        if (local_allocs_.count(base)) {
            // A non-replacing native mmap cannot return an address we still
            // own. Preserve that mapping if an injected adapter violates this
            // contract, and retire only the newly returned native ID.
            lock.unlock();
            return rollback(
                Status::InternalError("OBMM mapDevice returned a VA owned by a "
                                      "live allocation" LOC_MARK));
        }
        alloc.mapped_addr = mapped;
        alloc.state = LocalAllocState::kMapped;
        if (!params_.local_cacheable) {
            try {
                alloc.nc_token =
                    ubmem::ProcessUserAddrGuard::instance().trackManagedNc(
                        base, aligned_size);
            } catch (const std::bad_alloc&) {
                lock.unlock();
                return rollback(Status::InternalError({}));
            }
        }
        node.key() = base;
        local_allocs_.insert(std::move(node));
    }

    *addr = mapped;
    return Status::OK();
}

Status UbMemTransport::freeLocalMemory(void* addr, size_t /*size*/) {
    bool consumed = false;
    return freeManagedMemory(addr, consumed);
}

Status UbMemTransport::freeManagedMemory(void* addr, bool& consumed) {
    consumed = false;
    if (!addr) {
        return Status::InvalidArgument(
            "Null address in freeLocalMemory" LOC_MARK);
    }

    std::shared_lock<std::shared_mutex> ops_guard(ops_mutex_);
    if (!adapter_) {
        return Status::DeviceNotFound(
            "OBMM adapter unavailable during freeLocalMemory" LOC_MARK);
    }

    std::lock_guard<std::mutex> managed_lock(managed_mutex_);
    const auto base = reinterpret_cast<uint64_t>(addr);
    LocalManagedAlloc entry{};
    {
        std::lock_guard<std::mutex> lock(mem_mutex_);
        auto it = local_allocs_.find(base);
        if (it == local_allocs_.end()) {
            consumed = true;
            return Status::InvalidArgument(
                "Address was not allocated by UB.MEM transport" LOC_MARK);
        }
        if (it->second.published_count > 0) {
            return Status::InvalidArgument(
                "Cannot free UB.MEM memory while buffers remain "
                "published" LOC_MARK);
        }
        if (it->second.freeing) {
            return Status::TooManyRequests(
                "UB.MEM freeLocalMemory already in progress for "
                "address" LOC_MARK);
        }
        it->second.freeing = true;
        entry = it->second;
    }

    auto status = entry.release(*adapter_);
    consumed = !entry.ownsPublicAddress();
    std::lock_guard<std::mutex> lock(mem_mutex_);
    if (consumed) {
        auto node = local_allocs_.extract(base);
        if (entry.state != LocalAllocState::kReleased) {
            node.key() = entry.mem_id;
            node.mapped() = entry;
            detached_allocs_.insert(std::move(node));
        }
    } else {
        entry.freeing = false;
        local_allocs_.at(base) = entry;
    }
    return status;
}

Status UbMemTransport::addMemoryBuffer(BufferDesc& desc,
                                       const MemoryOptions& options) {
    std::shared_lock<std::shared_mutex> ops_guard(ops_mutex_);
    if (!installed_.load(std::memory_order_acquire) ||
        quiescing_.load(std::memory_order_acquire)) {
        return Status::InvalidArgument(
            "UB.MEM transport is not ready for memory registration" LOC_MARK);
    }
    if (desc.addr == 0 || desc.length == 0 ||
        desc.length > std::numeric_limits<uint64_t>::max() - desc.addr) {
        return Status::InvalidArgument("Invalid buffer range for UB.MEM"
                                       LOC_MARK);
    }

    // Initiator-only local buffers do not need remote UB.MEM exposure.
    if (options.perm == kLocalReadWrite) {
        return Status::OK();
    }

    const std::string& effective_loc =
        !desc.location.empty() ? desc.location : options.location;
    if (!isHostLocation(effective_loc)) {
        if (options.type == TransportType::UBMEM) {
            return Status::InvalidArgument(
                "UB.MEM only supports host DRAM buffers" LOC_MARK);
        }
        return Status::OK();
    }

    const BufferKey key{desc.addr, desc.length};

    // Path 1: reuse an OBMM-managed pool block (full range or subrange).
    {
        std::lock_guard<std::mutex> lock(mem_mutex_);
        auto it = local_allocs_.upper_bound(desc.addr);
        if (it != local_allocs_.begin()) {
            --it;
            if (rangeWithin(it->first, it->second.mapped_length, desc.addr,
                            desc.length)) {
                if (it->second.state != LocalAllocState::kMapped ||
                    it->second.freeing) {
                    return Status::InvalidArgument(
                        "Cannot register UB.MEM pool that is being freed or "
                        "already unmapped" LOC_MARK);
                }
                ubmem::UbMemBufferMetadata meta;
                meta.generation =
                    next_generation_.fetch_add(1, std::memory_order_relaxed);
                meta.permission = options.perm;
                meta.base_addr = it->first;
                meta.mapped_length = it->second.mapped_length;
                meta.mapping_offset = desc.addr - it->first;
                meta.local_cacheable = params_.local_cacheable;
                meta.has_local_cacheable = true;
                meta.mem_desc = it->second.desc;

                std::string encoded;
                CHECK_STATUS(ubmem::encodeBufferMetadata(meta, encoded));

                auto pub_it = managed_pubs_.find(key);
                if (pub_it == managed_pubs_.end()) {
                    managed_pubs_[key] = ManagedPublication{it->first, 1};
                    it->second.published_count++;
                } else {
                    pub_it->second.ref_count++;
                }

                desc.transport_attrs[TransportType::UBMEM] = std::move(encoded);
                addTransportTag(desc);
                return Status::OK();
            }
        }
    }

    // Path 2: external host buffer via obmm_export_useraddr.
    const size_t align = params_.export_granularity_bytes;
    const bool aligned = (desc.addr % align) == 0 && (desc.length % align) == 0;
    if (!params_.enable_useraddr_export || !aligned) {
        if (options.type == TransportType::UBMEM) {
            return Status::InvalidArgument(
                "External UB.MEM buffer requires enable_useraddr_export and "
                "export_granularity_bytes alignment" LOC_MARK);
        }
        return Status::OK();
    }

    // Opportunistically drain any previously stranded rollback unexports before
    // checking process-wide guards so recovered intervals become reusable.
    (void)retryFailedUnexports();

    // Fast reuse if the exact external buffer is already exported by this
    // transport.
    {
        std::lock_guard<std::mutex> lock(mem_mutex_);
        auto it = useraddr_exports_.find(key);
        if (it != useraddr_exports_.end() && !it->second.unexporting) {
            ubmem::UbMemBufferMetadata meta;
            meta.generation =
                next_generation_.fetch_add(1, std::memory_order_relaxed);
            meta.permission = options.perm;
            meta.base_addr = desc.addr;
            meta.mapped_length = desc.length;
            meta.mapping_offset = 0;
            // openEuler obmm_export_useraddr switches PTEs to NC until unexport.
            meta.local_cacheable = false;
            meta.has_local_cacheable = true;
            meta.mem_desc = it->second.desc;

            std::string encoded;
            CHECK_STATUS(ubmem::encodeBufferMetadata(meta, encoded));

            it->second.ref_count++;
            desc.transport_attrs[TransportType::UBMEM] = std::move(encoded);
            addTransportTag(desc);
            return Status::OK();
        }
    }

    const int numa_node = resolveNumaNode(effective_loc);
    ubmem::ObmmControllerInfo provider_ctrl{};
    auto ctrl_status = resolveProviderController(numa_node, provider_ctrl);
    if (!ctrl_status.ok()) {
        return ctrl_status;
    }

    // Reserve the interval in ProcessUserAddrGuard BEFORE calling
    // obmm_export_useraddr(): waits for overlapping warmupMemory() across all
    // engines in the process and rejects ranges already registered on any
    // non-UBMEM transport (including HP_TCP/RDMA kLocalReadWrite and MNNVL).
    auto& guard = ubmem::ProcessUserAddrGuard::instance();
    // Prepare a retry node before changing any native page attributes.
    std::list<StrandedUserAddrExport> rollback_node(1);
    const uint64_t guard_token =
        guard.tryBeginUserAddrExport(guard_owner_id_, desc.addr, desc.length);
    if (guard_token == 0) {
        if (options.type == TransportType::UBMEM) {
            return Status::InvalidArgument(
                "Cannot obmm_export_useraddr a range already registered on "
                "non-UBMEM transports in this process" LOC_MARK);
        }
        return Status::OK();
    }

    // Per openEuler obmm_export.md and kernel obmm_export_from_user.c:
    // - pid = 0 targets `current` (safe inside PID namespaces/containers),
    // - flags MUST be 0 (any non-zero export flag returns EINVAL),
    // - desc.deid MUST carry the provider UB controller EID.
    ubmem::ObmmExportResult export_res;
    std::memcpy(export_res.desc.deid, provider_ctrl.eid.data(),
                sizeof(export_res.desc.deid));
    auto publish = [&]() -> Status {
        auto status = adapter_->exportUserAddr(
            /*pid=*/0, reinterpret_cast<void*>(desc.addr), desc.length,
            /*flags=*/0, export_res);
        if (!status.ok()) return status;
        std::memcpy(export_res.desc.deid, provider_ctrl.eid.data(),
                    sizeof(export_res.desc.deid));
        export_res.desc.dcna = provider_ctrl.cna;
        ubmem::UbMemBufferMetadata meta;
        meta.generation =
            next_generation_.fetch_add(1, std::memory_order_relaxed);
        meta.permission = options.perm;
        meta.base_addr = desc.addr;
        meta.mapped_length = desc.length;
        meta.local_cacheable = false;
        meta.has_local_cacheable = true;
        meta.mem_desc = export_res.desc;
        BufferDesc published = desc;
        status = ubmem::encodeBufferMetadata(
            meta, published.transport_attrs[TransportType::UBMEM]);
        if (!status.ok()) return status;
        addTransportTag(published);
        {
            std::lock_guard<std::mutex> lock(mem_mutex_);
            if (useraddr_exports_
                    .emplace(key,
                             UserAddrExport{desc.addr, desc.length,
                                            export_res.mem_id, export_res.desc,
                                            1, false, guard_token})
                    .second) {
                desc = std::move(published);
                return Status::OK();
            }
        }
        return Status::TooManyRequests(
            "UB.MEM buffer registration changed during export" LOC_MARK);
    };

    Status status;
    try {
        status = publish();
    } catch (const std::bad_alloc&) {
        status = Status::InternalError({});
    }
    if (status.ok()) return status;

    if (export_res.mem_id == ubmem::kObmmInvalidMemId) {
        if (export_res.user_pages_may_be_modified) {
            guard.poisonUserAddrExport(
                guard_token, export_res.mem_id,
                "Native export failed without a cleanup id");
        } else {
            guard.releaseUserAddrExport(guard_token);
        }
        if (status.IsNotImplemented() &&
            !export_res.user_pages_may_be_modified &&
            options.type == TransportType::UNSPEC)
            return Status::OK();
        return status;
    }
    Status cleanup;
    try {
        cleanup = adapter_->unexportMemory(export_res.mem_id, 0);
    } catch (const std::bad_alloc&) {
        // An adapter can fail to construct its diagnostic after native
        // teardown.
        cleanup = Status::InternalError({});
    }
    if (cleanup.ok() || cleanup.IsInvalidEntry()) {
        guard.releaseUserAddrExport(guard_token);
    } else if (ubmem::isRetryableObmmCleanupStatus(cleanup)) {
        rollback_node.front() = {desc.addr, desc.length, export_res.mem_id,
                                 guard_token};
        std::lock_guard<std::mutex> lock(mem_mutex_);
        stranded_useraddr_unexports_.splice(stranded_useraddr_unexports_.end(),
                                            rollback_node);
    } else {
        guard.poisonUserAddrExport(guard_token, export_res.mem_id,
                                   cleanup.message());
    }
    return status;
}

Status UbMemTransport::addMemoryBuffer(std::vector<BufferDesc>& desc_list,
                                       const MemoryOptions& options) {
    const std::vector<BufferDesc> originals = desc_list;
    for (size_t i = 0; i < desc_list.size(); ++i) {
        auto status = addMemoryBuffer(desc_list[i], options);
        if (!status.ok()) {
            for (size_t j = i; j > 0; --j) {
                auto& rollback_desc = desc_list[j - 1];
                auto rb = removeMemoryBuffer(rollback_desc);
                if (!rb.ok()) {
                    LOG(WARNING)
                        << "UB.MEM batch registration rollback "
                           "failed at index "
                        << (j - 1) << ": " << rb.code() << " " << rb.message();
                    // If a freshly exported useraddr item hit retryable EBUSY
                    // during batch rollback, move it to
                    // stranded_useraddr_unexports_ so its ProcessUserAddrGuard
                    // token remains active and quiesce()/uninstall() can drain
                    // it even though the caller receives the registration error.
                    if (ubmem::isRetryableObmmCleanupStatus(rb)) {
                        std::lock_guard<std::mutex> lock(mem_mutex_);
                        const BufferKey key{rollback_desc.addr,
                                            rollback_desc.length};
                        auto it = useraddr_exports_.find(key);
                        if (it != useraddr_exports_.end() &&
                            it->second.ref_count == 1 &&
                            !it->second.unexporting) {
                            stranded_useraddr_unexports_.push_back(
                                StrandedUserAddrExport{it->second.addr,
                                                       it->second.length,
                                                       it->second.mem_id,
                                                       it->second.guard_token});
                            useraddr_exports_.erase(it);
                        }
                    }
                }
            }
            desc_list = originals;
            return status;
        }
    }
    return Status::OK();
}

Status UbMemTransport::removeMemoryBuffer(BufferDesc& desc) {
    std::shared_lock<std::shared_mutex> ops_guard(ops_mutex_);
    const BufferKey key{desc.addr, desc.length};

    uint64_t useraddr_mem_id = ubmem::kObmmInvalidMemId;
    uint64_t guard_token = 0;
    {
        std::lock_guard<std::mutex> lock(mem_mutex_);
        auto managed_it = managed_pubs_.find(key);
        if (managed_it != managed_pubs_.end()) {
            if (managed_it->second.ref_count > 1) {
                managed_it->second.ref_count--;
            } else {
                auto alloc_it =
                    local_allocs_.find(managed_it->second.alloc_base);
                if (alloc_it != local_allocs_.end() &&
                    alloc_it->second.published_count > 0) {
                    alloc_it->second.published_count--;
                }
                managed_pubs_.erase(managed_it);
            }
            removeTransportTag(desc);
            return Status::OK();
        }

        auto usr_it = useraddr_exports_.find(key);
        if (usr_it == useraddr_exports_.end()) {
            removeTransportTag(desc);
            return Status::OK();
        }
        if (usr_it->second.unexporting) {
            return Status::TooManyRequests(
                "UB.MEM buffer unexport already in progress" LOC_MARK);
        }
        if (usr_it->second.ref_count > 1) {
            usr_it->second.ref_count--;
            removeTransportTag(desc);
            return Status::OK();
        }
        usr_it->second.unexporting = true;
        useraddr_mem_id = usr_it->second.mem_id;
        guard_token = usr_it->second.guard_token;
    }

    if (!adapter_) {
        std::lock_guard<std::mutex> lock(mem_mutex_);
        auto usr_it = useraddr_exports_.find(key);
        if (usr_it != useraddr_exports_.end()) {
            usr_it->second.unexporting = false;
        }
        return Status::DeviceNotFound(
            "OBMM adapter unavailable during removeMemoryBuffer" LOC_MARK);
    }

    auto status = adapter_->unexportMemory(useraddr_mem_id, 0);
    const bool already_gone = status.IsInvalidEntry();
    const bool retryable =
        !status.ok() && !already_gone &&
        ubmem::isRetryableObmmCleanupStatus(status);
    const bool backend_failed = !status.ok() && !already_gone && !retryable;
    bool release_guard = false;
    bool poison_guard = false;
    {
        std::lock_guard<std::mutex> lock(mem_mutex_);
        auto usr_it = useraddr_exports_.find(key);
        if (usr_it != useraddr_exports_.end()) {
            if (status.ok() || already_gone) {
                release_guard = true;
                useraddr_exports_.erase(usr_it);
            } else if (backend_failed) {
                // On openEuler kernel eb444c5d, UMMU teardown failure skips
                // user PTE restoration while removing the kernel region. Keep
                // the interval permanently poisoned in ProcessUserAddrGuard.
                poison_guard = true;
                useraddr_exports_.erase(usr_it);
            } else {
                usr_it->second.unexporting = false;
            }
        }
    }
    if (poison_guard && guard_token != 0) {
        ubmem::ProcessUserAddrGuard::instance().poisonUserAddrExport(
            guard_token, useraddr_mem_id, status.message());
    } else if (release_guard && guard_token != 0) {
        ubmem::ProcessUserAddrGuard::instance().releaseUserAddrExport(
            guard_token);
    }
    if (retryable) {
        // Keep transport_attrs[UBMEM] and ProcessUserAddrGuard token intact so
        // caller can retry unregisterLocalMemory on EBUSY.
        return status;
    }
    if (already_gone) {
        LOG(WARNING) << "UB.MEM useraddr export already destroyed in kernel "
                        "(mem_id="
                     << useraddr_mem_id
                     << "); treating removeMemoryBuffer as completed: "
                     << status.code() << " " << status.message();
    } else if (backend_failed) {
        LOG(ERROR) << "Non-retryable UB.MEM useraddr unexport backend failure "
                      "(mem_id="
                   << useraddr_mem_id
                   << "); interval remains poisoned: " << status.code() << " "
                   << status.message();
    }

    removeTransportTag(desc);
    return (status.ok() || already_gone) ? Status::OK() : status;
}

}  // namespace tent
}  // namespace mooncake
