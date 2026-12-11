// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstring>
#include <functional>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <string>
#include <system_error>
#include <thread>
#include <unordered_map>
#include <vector>

#include "loopback_obmm_adapter.h"
#include "tent/common/types.h"
#include "tent/runtime/segment.h"
#include "tent/transport/ubmem/copy_workers.h"
#include "tent/transport/ubmem/metadata.h"
#include "tent/transport/ubmem/obmm_adapter.h"
#include "tent/transport/ubmem/params.h"
#include "tent/transport/ubmem/remote_cache.h"
#include "tent/transport/ubmem/ubmem_transport.h"
#include "tent/transport/ubmem/useraddr_guard.h"

namespace mooncake::tent::ubmem {
namespace {

// Forwarding adapter that delegates to LoopbackObmmAdapter while letting tests
// inject transient failures and observe exact controller IDs, flags, cacheable
// bits, unmap/unimport calls, and accel memcpy arguments.
class FailOnceObmmAdapter : public ObmmAdapter {
   public:
    explicit FailOnceObmmAdapter(std::shared_ptr<ObmmAdapter> inner)
        : inner_(std::move(inner)) {}

    bool available() const noexcept override { return inner_->available(); }
    bool usesIdentityImportPa() const noexcept override {
        return !force_non_identity_pa_ && inner_->usesIdentityImportPa();
    }

    Status initialize(const UbMemParams& params) override {
        return inner_->initialize(params);
    }

    Status shutdown() override {
        shutdown_calls_.fetch_add(1, std::memory_order_relaxed);
        return inner_->shutdown();
    }

    Status resolveLocalController(int preferred_numa,
                                  ObmmControllerInfo& out) override {
        if (fail_resolve_controller_) {
            return Status::DeviceNotFound(
                "Injected missing local UB controller");
        }
        if (!custom_controllers_.empty()) {
            if (preferred_numa >= 0) {
                for (const auto& info : custom_controllers_) {
                    if (info.numa_node == preferred_numa) {
                        out = info;
                        return Status::OK();
                    }
                }
                for (const auto& info : custom_controllers_) {
                    if (info.numa_node < 0) {
                        out = info;
                        return Status::OK();
                    }
                }
                return Status::DeviceNotFound(
                    "No custom mock UB controller matches requested NUMA");
            }
            out = custom_controllers_.front();
            return Status::OK();
        }
        return inner_->resolveLocalController(preferred_numa, out);
    }

    Status resolveLocalControllerByEid(const std::array<uint8_t, 16>& eid,
                                       ObmmControllerInfo& out) override {
        if (fail_resolve_controller_) {
            return Status::DeviceNotFound(
                "Injected missing local UB controller");
        }
        if (!custom_controllers_.empty()) {
            for (const auto& info : custom_controllers_) {
                if (info.eid == eid) {
                    out = info;
                    return Status::OK();
                }
            }
            return Status::DeviceNotFound(
                "No custom mock UB controller matches requested EID");
        }
        return inner_->resolveLocalControllerByEid(eid, out);
    }

    Status exportPool(const std::vector<size_t>& numa_lengths,
                      unsigned long flags, ObmmExportResult& result) override {
        {
            std::lock_guard<std::mutex> lk(obs_mu_);
            last_export_deid_ = {};
            std::memcpy(last_export_deid_.data(), result.desc.deid, 16);
        }
        if (consumeFailure(fail_export_pool_)) {
            return Status::InternalError("Injected exportPool failure");
        }
        return inner_->exportPool(numa_lengths, flags, result);
    }

    Status exportUserAddr(pid_t pid, void* va, size_t length,
                          unsigned long flags,
                          ObmmExportResult& result) override {
        {
            std::lock_guard<std::mutex> lk(obs_mu_);
            last_useraddr_pid_ = pid;
            last_useraddr_flags_ = flags;
            std::memcpy(last_export_deid_.data(), result.desc.deid, 16);
        }
        if (consumeFailure(uncertain_export_useraddr_)) {
            result.user_pages_may_be_modified = true;
            return Status::InternalError("Export failed after page conversion");
        }
        if (consumeFailure(fail_export_useraddr_)) {
            return Status::InternalError("Injected exportUserAddr failure");
        }
        return inner_->exportUserAddr(pid, va, length, flags, result);
    }

    Status unexportMemory(uint64_t mem_id, unsigned long flags) override {
        if (consumeFailure(fail_unexport_enoent_)) {
            (void)inner_->unexportMemory(mem_id, flags);
            return Status::InvalidEntry("Injected unexportMemory ENOENT");
        }
        if (consumeFailure(fail_unexport_)) {
            return Status::TooManyRequests("Injected unexportMemory EBUSY");
        }
        auto s = inner_->unexportMemory(mem_id, flags);
        if (s.ok()) unexport_successes_.fetch_add(1, std::memory_order_relaxed);
        return s;
    }

    Status importMemory(const ObmmMemDesc& desc, unsigned long flags,
                        int base_dist, int& out_numa,
                        uint64_t& out_mem_id) override {
        std::function<void()> hook;
        {
            std::lock_guard<std::mutex> lk(obs_mu_);
            last_import_desc_ = desc;
            hook = on_import_hook_;
        }
        if (hook) {
            hook();
        }
        if (consumeFailure(fail_import_)) {
            return Status::InternalError("Injected importMemory failure");
        }
        auto s = inner_->importMemory(desc, flags, base_dist, out_numa,
                                      out_mem_id);
        if (s.ok()) import_successes_.fetch_add(1, std::memory_order_relaxed);
        return s;
    }

    Status unimportMemory(uint64_t mem_id, unsigned long flags) override {
        std::function<void(uint64_t)> hook;
        {
            std::lock_guard<std::mutex> lk(obs_mu_);
            hook = on_unimport_hook_;
        }
        if (hook) {
            hook(mem_id);
        }
        if (consumeFailure(fail_unimport_terminal_)) {
            // Model a backend error after the kernel has released the mem_id.
            (void)inner_->unimportMemory(mem_id, flags);
            return Status::InternalError("Injected incomplete backend teardown");
        }
        if (consumeFailure(fail_unimport_enoent_)) {
            (void)inner_->unimportMemory(mem_id, flags);
            return Status::InvalidEntry("Injected unimportMemory ENOENT");
        }
        if (consumeFailure(fail_unimport_)) {
            return Status::TooManyRequests("Injected unimportMemory EBUSY");
        }
        auto s = inner_->unimportMemory(mem_id, flags);
        if (s.ok()) unimport_successes_.fetch_add(1, std::memory_order_relaxed);
        return s;
    }

    Status mapDevice(uint64_t mem_id, size_t length, bool cacheable,
                     void*& out_addr) override {
        last_map_cacheable_.store(cacheable, std::memory_order_relaxed);
        if (consumeFailure(throw_map_alloc_)) throw std::bad_alloc();
        if (consumeFailure(fail_map_)) {
            return Status::InternalError("Injected mapDevice failure");
        }
        if (void* forced =
                force_next_map_addr_.exchange(nullptr, std::memory_order_acq_rel)) {
            out_addr = forced;
            map_successes_.fetch_add(1, std::memory_order_relaxed);
            return Status::OK();
        }
        auto s = inner_->mapDevice(mem_id, length, cacheable, out_addr);
        if (s.ok()) map_successes_.fetch_add(1, std::memory_order_relaxed);
        return s;
    }

    Status unmapDevice(void* addr, size_t length) override {
        if (consumeFailure(fail_unmap_terminal_)) {
            return Status::InvalidArgument("Injected terminal unmap failure");
        }
        if (consumeFailure(fail_unmap_)) {
            return Status::InternalError("Injected unmapDevice failure");
        }
        auto s = inner_->unmapDevice(addr, length);
        if (s.ok()) unmap_successes_.fetch_add(1, std::memory_order_relaxed);
        return s;
    }

    Status unmapDeviceReserveVa(void* addr, size_t length,
                                void*& reservation) override {
        reservation = nullptr;
        if (consumeFailure(fail_unmap_reserve_)) {
            return Status::InternalError("Injected managed munmap failure");
        }
        if (consumeFailure(skip_reservation_)) {
            return unmapDevice(addr, length);
        }
        auto s = inner_->unmapDeviceReserveVa(addr, length, reservation);
        if (s.ok()) {
            unmap_successes_.fetch_add(1, std::memory_order_relaxed);
            if (reservation == addr) {
                va_reserve_successes_.fetch_add(1, std::memory_order_relaxed);
            }
        }
        return s;
    }

    Status releaseReservedVa(void* addr, size_t length) override {
        if (consumeFailure(fail_va_release_)) {
            return Status::InternalError("Injected guard munmap failure");
        }
        auto s = inner_->releaseReservedVa(addr, length);
        if (s.ok()) {
            va_release_successes_.fetch_add(1, std::memory_order_relaxed);
        }
        return s;
    }

    bool hasAccelCopy() const noexcept override {
        return force_accel_ || inner_->hasAccelCopy();
    }

    Status accelMemcpy(void* dst, const void* src, size_t length,
                       size_t threads, unsigned int flags) override {
        std::function<void()> hook;
        {
            std::lock_guard<std::mutex> lk(obs_mu_);
            hook = on_accel_hook_;
        }
        if (hook) {
            hook();
        }
        if (force_accel_) {
            last_accel_flags_.store(flags, std::memory_order_relaxed);
            accel_calls_.fetch_add(1, std::memory_order_relaxed);
            if (accel_return_not_implemented_) {
                return Status::NotImplemented(
                    "Simulated EOPNOTSUPP without FEAT_LS64");
            }
            if (length > 0) std::memcpy(dst, src, length);
            return Status::OK();
        }
        return inner_->accelMemcpy(dst, src, length, threads, flags);
    }

    std::atomic<int> fail_export_pool_{0};
    std::atomic<int> fail_export_useraddr_{0};
    std::atomic<int> uncertain_export_useraddr_{0};
    std::atomic<int> fail_unexport_{0};
    std::atomic<int> fail_unexport_enoent_{0};
    std::atomic<int> fail_import_{0};
    std::atomic<int> fail_unimport_{0};
    std::atomic<int> fail_unimport_enoent_{0};
    std::atomic<int> fail_unimport_terminal_{0};
    std::atomic<int> throw_map_alloc_{0};
    std::atomic<int> fail_unmap_terminal_{0};
    std::atomic<int> fail_map_{0};
    std::atomic<int> fail_unmap_{0};
    std::atomic<int> fail_unmap_reserve_{0};
    std::atomic<int> skip_reservation_{0};
    std::atomic<int> fail_va_release_{0};
    std::atomic<void*> force_next_map_addr_{nullptr};
    bool force_accel_{false};
    bool accel_return_not_implemented_{false};
    bool force_non_identity_pa_{false};
    bool fail_resolve_controller_{false};
    std::vector<ObmmControllerInfo> custom_controllers_;

    std::atomic<bool> last_map_cacheable_{true};
    std::atomic<int> shutdown_calls_{0};
    std::atomic<int> import_successes_{0};
    std::atomic<int> unimport_successes_{0};
    std::atomic<int> unexport_successes_{0};
    std::atomic<int> map_successes_{0};
    std::atomic<int> unmap_successes_{0};
    std::atomic<int> va_reserve_successes_{0};
    std::atomic<int> va_release_successes_{0};
    std::atomic<int> accel_calls_{0};
    std::atomic<unsigned int> last_accel_flags_{0};

    std::mutex obs_mu_;
    std::function<void()> on_import_hook_;
    std::function<void(uint64_t)> on_unimport_hook_;
    std::function<void()> on_accel_hook_;
    pid_t last_useraddr_pid_{-1};
    unsigned long last_useraddr_flags_{999};
    std::array<uint8_t, 16> last_export_deid_{};
    ObmmMemDesc last_import_desc_{};

   private:
    static bool consumeFailure(std::atomic<int>& counter) {
        int expected = counter.load(std::memory_order_relaxed);
        while (expected > 0) {
            if (counter.compare_exchange_weak(expected, expected - 1,
                                              std::memory_order_acq_rel)) {
                return true;
            }
        }
        return false;
    }

    std::shared_ptr<ObmmAdapter> inner_;
};

BufferDesc encodeBufferFromExport(const ObmmExportResult& exported,
                                  uint64_t remote_base, size_t mapped_size,
                                  size_t subrange_offset,
                                  size_t subrange_length, uint64_t generation,
                                  Permission perm) {
    UbMemBufferMetadata meta;
    meta.generation = generation;
    meta.permission = perm;
    meta.base_addr = remote_base;
    meta.mapped_length = mapped_size;
    meta.mapping_offset = subrange_offset;
    meta.mem_desc = exported.desc;

    std::string encoded;
    EXPECT_TRUE(encodeBufferMetadata(meta, encoded).ok());

    BufferDesc desc{};
    desc.addr = remote_base + subrange_offset;
    desc.length = subrange_length;
    desc.location = "cpu:0";
    desc.permission = perm;
    desc.transports.push_back(TransportType::UBMEM);
    desc.transport_attrs[TransportType::UBMEM] = std::move(encoded);
    return desc;
}

BufferDesc makePublishedBuffer(ObmmAdapter& provider,
                               const UbMemParams& params, uint64_t remote_base,
                               size_t mapped_size, size_t subrange_offset,
                               size_t subrange_length, uint64_t generation,
                               Permission perm, ObmmExportResult& out_export,
                               void*& out_provider_ptr) {
    ObmmControllerInfo ctrl{};
    EXPECT_TRUE(provider.resolveLocalController(0, ctrl).ok());
    out_export = ObmmExportResult{};
    std::memcpy(out_export.desc.deid, ctrl.eid.data(), 16);

    std::vector<size_t> lengths(kObmmMaxLocalNumaNodes, 0);
    lengths[0] = mapped_size;
    EXPECT_TRUE(provider.exportPool(lengths, params.effectiveExportFlags(),
                                    out_export)
                    .ok());
    std::memcpy(out_export.desc.deid, ctrl.eid.data(), 16);
    out_export.desc.dcna = ctrl.cna;
    EXPECT_TRUE(provider.mapDevice(out_export.mem_id, mapped_size,
                                   /*cacheable=*/true, out_provider_ptr)
                    .ok());

    return encodeBufferFromExport(out_export, remote_base, mapped_size,
                                  subrange_offset, subrange_length, generation,
                                  perm);
}

TEST(UbMemRemoteCacheTest, ImportsLazilyCachesSubrangeAndEnforcesPermission) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;
    params.remote_cacheable = false;

    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer_raw = mock::createLoopbackObmmAdapter();
    auto consumer = std::make_shared<FailOnceObmmAdapter>(consumer_raw);
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());

    ObmmExportResult exported;
    void* provider_ptr = nullptr;
    const uint64_t kRemoteBase = 0x700000000000ULL;
    const size_t kMappedSize = 16384;
    const size_t kSubOffset = 4096;
    const size_t kSubLen = 8192;
    auto desc = makePublishedBuffer(*provider, params, kRemoteBase, kMappedSize,
                                    kSubOffset, kSubLen, /*generation=*/1,
                                    kGlobalReadOnly, exported, provider_ptr);

    UbMemRemoteCache cache(consumer, params);

    // WRITE to kGlobalReadOnly must be rejected.
    ResolvedTarget write_target;
    EXPECT_TRUE(cache.resolveBuffer(/*target_id=*/10, desc, desc.addr + 128,
                                    256, Request::WRITE, write_target)
                    .IsInvalidArgument());

    // READ succeeds, imports with remote_cacheable=false (NC), computes offset.
    ResolvedTarget read_target1;
    ASSERT_TRUE(cache.resolveBuffer(/*target_id=*/10, desc, desc.addr + 128,
                                    256, Request::READ, read_target1)
                    .ok());
    ASSERT_NE(read_target1.remote_va, nullptr);
    ASSERT_NE(read_target1.pin, nullptr);
    EXPECT_FALSE(consumer->last_map_cacheable_.load());
    EXPECT_EQ(consumer->import_successes_.load(), 1);
    EXPECT_EQ(consumer->map_successes_.load(), 1);

    // Verify exact subrange + offset mapping points to provider memory.
    const std::string kPattern = "subrange-visible-data";
    std::memcpy(static_cast<uint8_t*>(provider_ptr) + kSubOffset + 128,
                kPattern.data(), kPattern.size());
    EXPECT_EQ(
        std::memcmp(read_target1.remote_va, kPattern.data(), kPattern.size()),
        0);

    // Second resolve hits cache without re-importing.
    ResolvedTarget read_target2;
    ASSERT_TRUE(cache.resolveBuffer(/*target_id=*/10, desc, desc.addr + 256,
                                    128, Request::READ, read_target2)
                    .ok());
    EXPECT_EQ(consumer->import_successes_.load(), 1);
    EXPECT_EQ(consumer->map_successes_.load(), 1);

    read_target1.pin.reset();
    read_target2.pin.reset();
    ASSERT_TRUE(cache.clear().ok());
    EXPECT_EQ(consumer->unmap_successes_.load(), 1);
    EXPECT_EQ(consumer->unimport_successes_.load(), 1);

    ASSERT_TRUE(provider->unmapDevice(provider_ptr, kMappedSize).ok());
    ASSERT_TRUE(provider->unexportMemory(exported.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest, SharedPhysicalMappingAvoidsDuplicateImport) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;
    params.max_imported_mappings_per_peer = 4;

    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());

    // One 16 KiB OBMM export published as two distinct non-overlapping
    // subranges. Without physical sharing, the second import would hit EEXIST.
    ObmmExportResult exported;
    void* provider_ptr = nullptr;
    const uint64_t kPoolBase = 0x740000000000ULL;
    auto desc_a = makePublishedBuffer(*provider, params, kPoolBase, 16384, 0,
                                      4096, 1, kGlobalReadWrite, exported,
                                      provider_ptr);
    auto desc_b = encodeBufferFromExport(exported, kPoolBase, 16384, 8192, 4096,
                                         2, kGlobalReadWrite);

    UbMemRemoteCache cache(consumer, params);

    ResolvedTarget t_a, t_b;
    ASSERT_TRUE(
        cache.resolveBuffer(50, desc_a, desc_a.addr, 4096, Request::WRITE, t_a)
            .ok());
    ASSERT_TRUE(
        cache.resolveBuffer(50, desc_b, desc_b.addr, 4096, Request::WRITE, t_b)
            .ok());

    EXPECT_EQ(consumer->import_successes_.load(), 1);
    EXPECT_EQ(consumer->map_successes_.load(), 1);
    EXPECT_EQ(cache.activeCount(), 2u);
    EXPECT_EQ(cache.activePhysicalMappingCount(), 1u);

    std::memset(t_a.remote_va, 0x11, 64);
    std::memset(t_b.remote_va, 0x22, 64);
    EXPECT_EQ(static_cast<uint8_t*>(provider_ptr)[0], 0x11);
    EXPECT_EQ(static_cast<uint8_t*>(provider_ptr)[8192], 0x22);

    t_a.pin.reset();
    t_b.pin.reset();
    ASSERT_TRUE(cache.clear().ok());
    EXPECT_EQ(consumer->unmap_successes_.load(), 1);
    EXPECT_EQ(consumer->unimport_successes_.load(), 1);
    EXPECT_EQ(cache.activePhysicalMappingCount(), 0u);

    ASSERT_TRUE(provider->unmapDevice(provider_ptr, 16384).ok());
    ASSERT_TRUE(provider->unexportMemory(exported.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest, ConsumerImportDescriptorSetsSeidScnaAndPaWindow) {
    Config provider_conf;
    ASSERT_TRUE(provider_conf.load(R"json({
        "transports": {
            "ubmem": {
                "export_granularity_bytes": 4096,
                "local_eid": "0a000000000000000000000000000001",
                "local_cna": 11
            }
        }
    })json")
                    .ok());
    UbMemParams provider_params;
    ASSERT_TRUE(
        UbMemParams::FromConfig(provider_conf, provider_params).ok());

    Config consumer_conf;
    ASSERT_TRUE(consumer_conf.load(R"json({
        "transports": {
            "ubmem": {
                "export_granularity_bytes": 4096,
                "local_eid": "0b000000000000000000000000000002",
                "local_cna": 22,
                "import_pa_offset": 1048576
            }
        }
    })json")
                    .ok());
    UbMemParams consumer_params;
    ASSERT_TRUE(
        UbMemParams::FromConfig(consumer_conf, consumer_params).ok());

    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(provider_params).ok());
    ASSERT_TRUE(consumer->initialize(consumer_params).ok());

    ObmmExportResult exported;
    void* provider_ptr = nullptr;
    auto desc = makePublishedBuffer(*provider, provider_params,
                                    0x750000000000ULL, 8192, 0, 8192, 1,
                                    kGlobalReadWrite, exported, provider_ptr);

    UbMemRemoteCache cache(consumer, consumer_params);
    ResolvedTarget target;
    ASSERT_TRUE(
        cache
            .resolveBuffer(60, desc, desc.addr, 4096, Request::READ, target,
                           "provider_node")
            .ok());

    {
        std::lock_guard<std::mutex> lk(consumer->obs_mu_);
        EXPECT_EQ(consumer->last_import_desc_.seid[0], 0x0Bu);
        EXPECT_EQ(consumer->last_import_desc_.seid[15], 0x02u);
        EXPECT_EQ(consumer->last_import_desc_.scna, 22u);
        EXPECT_EQ(consumer->last_import_desc_.deid[0], 0x0Au);
        EXPECT_EQ(consumer->last_import_desc_.deid[15], 0x01u);
        EXPECT_EQ(consumer->last_import_desc_.dcna, 11u);
        EXPECT_EQ(consumer->last_import_desc_.addr,
                  exported.desc.addr + 1048576ULL);
    }

    target.pin.reset();
    ASSERT_TRUE(cache.clear().ok());
    ASSERT_TRUE(provider->unmapDevice(provider_ptr, 8192).ok());
    ASSERT_TRUE(provider->unexportMemory(exported.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest, MapFailureRollsBackImportAndAllowsRetry) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;

    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());

    ObmmExportResult exported;
    void* provider_ptr = nullptr;
    auto desc = makePublishedBuffer(*provider, params, 0x710000000000ULL, 8192,
                                    0, 8192, 1, kGlobalReadWrite, exported,
                                    provider_ptr);

    consumer->fail_map_.store(1);
    UbMemRemoteCache cache(consumer, params);

    ResolvedTarget target;
    EXPECT_FALSE(
        cache.resolveBuffer(20, desc, desc.addr, 4096, Request::WRITE, target)
            .ok());
    EXPECT_EQ(consumer->import_successes_.load(), 1);
    EXPECT_EQ(consumer->unimport_successes_.load(), 1);
    EXPECT_EQ(cache.activeCount(), 0u);

    // Retry succeeds cleanly.
    ASSERT_TRUE(
        cache.resolveBuffer(20, desc, desc.addr, 4096, Request::WRITE, target)
            .ok());
    EXPECT_EQ(cache.activeCount(), 1u);

    target.pin.reset();
    ASSERT_TRUE(cache.clear().ok());
    ASSERT_TRUE(provider->unmapDevice(provider_ptr, 8192).ok());
    ASSERT_TRUE(provider->unexportMemory(exported.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest, RotationDefersUnmapUntilActivePinReleases) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;

    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());

    ObmmExportResult exp1, exp2;
    void* ptr1 = nullptr;
    void* ptr2 = nullptr;
    const uint64_t kAddr = 0x720000000000ULL;
    auto desc1 = makePublishedBuffer(*provider, params, kAddr, 8192, 0, 8192, 1,
                                     kGlobalReadWrite, exp1, ptr1);
    auto desc2 = makePublishedBuffer(*provider, params, kAddr, 8192, 0, 8192, 2,
                                     kGlobalReadWrite, exp2, ptr2);

    UbMemRemoteCache cache(consumer, params);

    // First resolve pins mapping #1.
    ResolvedTarget pinned1;
    ASSERT_TRUE(
        cache.resolveBuffer(30, desc1, kAddr, 4096, Request::WRITE, pinned1)
            .ok());
    EXPECT_EQ(consumer->map_successes_.load(), 1);
    EXPECT_EQ(consumer->unmap_successes_.load(), 0);

    // Peer rotates same VA with new generation while pinned1 is still in use.
    ResolvedTarget pinned2;
    ASSERT_TRUE(
        cache.resolveBuffer(30, desc2, kAddr, 4096, Request::WRITE, pinned2)
            .ok());
    EXPECT_EQ(consumer->map_successes_.load(), 2);
    // Old mapping MUST NOT be unmapped while pinned1 is held!
    EXPECT_EQ(consumer->unmap_successes_.load(), 0);
    EXPECT_EQ(cache.retiredCount(), 1u);

    // Still safe to write through pinned1!
    std::memset(pinned1.remote_va, 0x33, 64);
    EXPECT_EQ(static_cast<uint8_t*>(ptr1)[0], 0x33);

    // Dropping the last pin immediately runs RAII unmap + unimport without any
    // weak_ptr resurrection window.
    pinned1.pin.reset();
    EXPECT_EQ(consumer->unmap_successes_.load(), 1);
    EXPECT_EQ(consumer->unimport_successes_.load(), 1);
    ASSERT_TRUE(cache.sweepRetired().ok());
    EXPECT_EQ(cache.retiredCount(), 0u);

    pinned2.pin.reset();
    ASSERT_TRUE(cache.clear().ok());
    EXPECT_EQ(consumer->unmap_successes_.load(), 2);
    EXPECT_EQ(consumer->unimport_successes_.load(), 2);

    ASSERT_TRUE(provider->unmapDevice(ptr1, 8192).ok());
    ASSERT_TRUE(provider->unexportMemory(exp1.mem_id, 0).ok());
    ASSERT_TRUE(provider->unmapDevice(ptr2, 8192).ok());
    ASSERT_TRUE(provider->unexportMemory(exp2.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest, ConcurrentTlsLookupAndRotationNeverUsesFreedMap) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;
    params.max_imported_mappings_per_peer = 1;

    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());

    ObmmExportResult exp1, exp2;
    void* ptr1 = nullptr;
    void* ptr2 = nullptr;
    const uint64_t kAddr = 0x760000000000ULL;
    auto desc1 = makePublishedBuffer(*provider, params, kAddr, 4096, 0, 4096, 1,
                                     kGlobalReadWrite, exp1, ptr1);
    auto desc2 = makePublishedBuffer(*provider, params, kAddr, 4096, 0, 4096, 2,
                                     kGlobalReadWrite, exp2, ptr2);
    std::memset(ptr1, 0x41, 4096);
    std::memset(ptr2, 0x42, 4096);

    UbMemRemoteCache cache(consumer, params);
    std::atomic<bool> stop{false};

    std::thread reader([&] {
        while (!stop.load(std::memory_order_acquire)) {
            ResolvedTarget t;
            if (cache
                    .resolveBuffer(70, desc1, kAddr, 64, Request::READ, t)
                    .ok()) {
                volatile uint8_t b = *static_cast<const uint8_t*>(t.remote_va);
                EXPECT_EQ(b, 0x41);
                t.pin.reset();
            }
        }
    });

    for (int i = 0; i < 60; ++i) {
        ResolvedTarget t;
        const auto& d = (i % 2 == 0) ? desc2 : desc1;
        ASSERT_TRUE(
            cache.resolveBuffer(70, d, kAddr, 64, Request::READ, t).ok());
        volatile uint8_t b = *static_cast<const uint8_t*>(t.remote_va);
        EXPECT_EQ(b, (i % 2 == 0) ? 0x42 : 0x41);
    }
    stop.store(true, std::memory_order_release);
    reader.join();

    ASSERT_TRUE(cache.clear().ok());
    EXPECT_EQ(consumer->unmap_successes_.load(),
              consumer->map_successes_.load());
    EXPECT_EQ(consumer->unimport_successes_.load(),
              consumer->import_successes_.load());

    ASSERT_TRUE(provider->unmapDevice(ptr1, 4096).ok());
    ASSERT_TRUE(provider->unexportMemory(exp1.mem_id, 0).ok());
    ASSERT_TRUE(provider->unmapDevice(ptr2, 4096).ok());
    ASSERT_TRUE(provider->unexportMemory(exp2.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest, FifoEvictionAndBusyUnimportRetry) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;
    params.max_imported_mappings_per_peer = 1;

    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());

    ObmmExportResult exp1, exp2;
    void* ptr1 = nullptr;
    void* ptr2 = nullptr;
    auto desc1 = makePublishedBuffer(*provider, params, 0x730000000000ULL, 4096,
                                     0, 4096, 1, kGlobalReadWrite, exp1, ptr1);
    auto desc2 = makePublishedBuffer(*provider, params, 0x730000010000ULL, 4096,
                                     0, 4096, 2, kGlobalReadWrite, exp2, ptr2);

    UbMemRemoteCache cache(consumer, params);
    {
        ResolvedTarget t1;
        ASSERT_TRUE(cache.resolveBuffer(40, desc1, desc1.addr, 4096,
                                        Request::READ, t1)
                        .ok());
    }

    // Fail first unimport on eviction -> should retain in failed_unimports_.
    consumer->fail_unimport_.store(1);
    {
        ResolvedTarget t2;
        ASSERT_TRUE(cache.resolveBuffer(40, desc2, desc2.addr, 4096,
                                        Request::READ, t2)
                        .ok());
    }
    EXPECT_EQ(cache.activeCount(), 1u);
    EXPECT_EQ(consumer->unmap_successes_.load(), 1);
    EXPECT_EQ(consumer->unimport_successes_.load(), 0);
    EXPECT_EQ(cache.failedUnimportCount(), 1u);

    // Retry sweep clears failed_unimports_.
    ASSERT_TRUE(cache.sweepRetired().ok());
    EXPECT_EQ(cache.failedUnimportCount(), 0u);
    EXPECT_EQ(consumer->unimport_successes_.load(), 1);

    ASSERT_TRUE(cache.clear().ok());
    EXPECT_EQ(consumer->unmap_successes_.load(), 2);
    EXPECT_EQ(consumer->unimport_successes_.load(), 2);

    ASSERT_TRUE(provider->unmapDevice(ptr1, 4096).ok());
    ASSERT_TRUE(provider->unexportMemory(exp1.mem_id, 0).ok());
    ASSERT_TRUE(provider->unmapDevice(ptr2, 4096).ok());
    ASSERT_TRUE(provider->unexportMemory(exp2.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest,
     ReleasePeerUnimportsImmediatelyAndBlocksWhilePinnedOrBusy) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;

    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());

    ObmmExportResult exp;
    void* provider_ptr = nullptr;
    auto desc = makePublishedBuffer(*provider, params, 0x740000000000ULL, 8192,
                                    0, 8192, 1, kGlobalReadWrite, exp,
                                    provider_ptr);

    UbMemRemoteCache cache(consumer, params);
    {
        ResolvedTarget active_pin;
        ASSERT_TRUE(cache
                        .resolveBuffer(70, desc, desc.addr, 4096, Request::READ,
                                       active_pin)
                        .ok());
        EXPECT_EQ(consumer->import_successes_.load(), 1);

        // releasePeer while an active pin is still held must return
        // TooManyRequests, reject concurrent resolveBuffer for the closing
        // handle, and must NOT unmap yet.
        EXPECT_TRUE(cache.releasePeer(70).IsTooManyRequests());
        EXPECT_EQ(consumer->unmap_successes_.load(), 0);
        EXPECT_EQ(consumer->unimport_successes_.load(), 0);

        ResolvedTarget rejected_while_closing;
        EXPECT_TRUE(cache
                        .resolveBuffer(70, desc, desc.addr, 4096, Request::READ,
                                       rejected_while_closing)
                        .IsInvalidArgument());
        EXPECT_EQ(consumer->import_successes_.load(), 1);

        // Inject EBUSY on unimport when the pin drops.
        consumer->fail_unimport_.store(1);
    }
    EXPECT_EQ(consumer->unmap_successes_.load(), 1);
    EXPECT_EQ(consumer->unimport_successes_.load(), 0);
    EXPECT_EQ(cache.failedUnimportCount(), 1u);

    // Retry releasePeer drains the EBUSY unimport and succeeds.
    ASSERT_TRUE(cache.releasePeer(70).ok());
    EXPECT_EQ(consumer->unimport_successes_.load(), 1);
    EXPECT_EQ(cache.failedUnimportCount(), 0u);
    EXPECT_EQ(cache.activeCount(), 0u);

    // Peer remains closed against late resolves until finishReleasePeer().
    {
        ResolvedTarget blocked_after_release;
        EXPECT_TRUE(cache
                        .resolveBuffer(70, desc, desc.addr, 4096, Request::READ,
                                       blocked_after_release)
                        .IsInvalidArgument());
        EXPECT_EQ(consumer->import_successes_.load(), 1);
    }
    cache.finishReleasePeer(70);

    // Re-importing and releasing cleanly unimports immediately in one call.
    {
        ResolvedTarget t2;
        ASSERT_TRUE(cache
                        .resolveBuffer(70, desc, desc.addr, 4096, Request::READ,
                                       t2)
                        .ok());
    }
    EXPECT_EQ(consumer->import_successes_.load(), 2);
    ASSERT_TRUE(cache.releasePeer(70).ok());
    cache.finishReleasePeer(70);
    EXPECT_EQ(consumer->unmap_successes_.load(), 2);
    EXPECT_EQ(consumer->unimport_successes_.load(), 2);

    ASSERT_TRUE(provider->unmapDevice(provider_ptr, 8192).ok());
    ASSERT_TRUE(provider->unexportMemory(exp.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest, ReleasePeerWaitsForInFlightNativeUnimportDestructor) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;

    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());

    ObmmExportResult exp;
    void* provider_ptr = nullptr;
    auto desc = makePublishedBuffer(*provider, params, 0x741000000000ULL, 8192,
                                    0, 8192, 1, kGlobalReadWrite, exp,
                                    provider_ptr);

    UbMemRemoteCache cache(consumer, params);

    // Case 1: last pin drops on another thread and blocks inside native
    // unimportMemory(). Even though weak_ptr::expired() is already true,
    // releasePeer() MUST block until unimportMemory() finishes.
    {
        ResolvedTarget pin;
        ASSERT_TRUE(
            cache.resolveBuffer(80, desc, desc.addr, 4096, Request::READ, pin)
                .ok());
        EXPECT_TRUE(cache.releasePeer(80).IsTooManyRequests());

        std::promise<void> entered;
        std::promise<void> resume;
        auto resume_fut = resume.get_future().share();
        {
            std::lock_guard<std::mutex> lk(consumer->obs_mu_);
            consumer->on_unimport_hook_ = [&](uint64_t) {
                entered.set_value();
                resume_fut.wait();
            };
        }

        std::thread dropper([&] { pin.pin.reset(); });
        entered.get_future().wait();

        std::atomic<bool> release_finished{false};
        Status release_status = Status::InternalError("unset");
        std::thread releaser([&] {
            release_status = cache.releasePeer(80);
            release_finished.store(true, std::memory_order_release);
        });

        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        EXPECT_FALSE(release_finished.load(std::memory_order_acquire));

        resume.set_value();
        dropper.join();
        releaser.join();
        {
            std::lock_guard<std::mutex> lk(consumer->obs_mu_);
            consumer->on_unimport_hook_ = nullptr;
        }
        EXPECT_TRUE(release_status.ok()) << release_status.ToString();
        EXPECT_EQ(consumer->unimport_successes_.load(), 1);
        cache.finishReleasePeer(80);
    }

    // Case 2: delayed native unimportMemory() fails with retryable EBUSY ->
    // releasePeer() must wait for the destructor, observe failed_unimports_,
    // and return TooManyRequests rather than OK.
    {
        ResolvedTarget pin;
        ASSERT_TRUE(
            cache.resolveBuffer(81, desc, desc.addr, 4096, Request::READ, pin)
                .ok());
        EXPECT_TRUE(cache.releasePeer(81).IsTooManyRequests());

        std::promise<void> entered;
        std::promise<void> resume;
        auto resume_fut = resume.get_future().share();
        {
            std::lock_guard<std::mutex> lk(consumer->obs_mu_);
            consumer->on_unimport_hook_ = [&](uint64_t) {
                entered.set_value();
                resume_fut.wait();
            };
        }
        consumer->fail_unimport_.store(1);

        std::thread dropper([&] { pin.pin.reset(); });
        entered.get_future().wait();

        std::atomic<bool> release_finished{false};
        Status release_status = Status::OK();
        std::thread releaser([&] {
            release_status = cache.releasePeer(81);
            release_finished.store(true, std::memory_order_release);
        });

        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        EXPECT_FALSE(release_finished.load(std::memory_order_acquire));

        resume.set_value();
        dropper.join();
        releaser.join();
        {
            std::lock_guard<std::mutex> lk(consumer->obs_mu_);
            consumer->on_unimport_hook_ = nullptr;
        }
        EXPECT_TRUE(release_status.IsTooManyRequests())
            << release_status.ToString();
        EXPECT_EQ(cache.failedUnimportCount(), 1u);

        ASSERT_TRUE(cache.releasePeer(81).ok());
        cache.finishReleasePeer(81);
        EXPECT_EQ(consumer->unimport_successes_.load(), 2);
        EXPECT_EQ(cache.failedUnimportCount(), 0u);
    }

    ASSERT_TRUE(provider->unmapDevice(provider_ptr, 8192).ok());
    ASSERT_TRUE(provider->unexportMemory(exp.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest, MapFailureRollbackBusyBlocksReleasePeerUntilCleared) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;

    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());

    ObmmExportResult exp;
    void* provider_ptr = nullptr;
    auto desc = makePublishedBuffer(*provider, params, 0x742000000000ULL, 8192,
                                    0, 8192, 1, kGlobalReadWrite, exp,
                                    provider_ptr);

    UbMemRemoteCache cache(consumer, params);

    // mapDevice fails AND its rollback unimportMemory returns EBUSY.
    consumer->fail_map_.store(1);
    consumer->fail_unimport_.store(1);
    ResolvedTarget target;
    EXPECT_FALSE(
        cache.resolveBuffer(82, desc, desc.addr, 4096, Request::READ, target)
            .ok());
    EXPECT_EQ(consumer->import_successes_.load(), 1);
    EXPECT_EQ(consumer->unimport_successes_.load(), 0);
    EXPECT_EQ(cache.failedUnimportCount(), 1u);

    // While the rollback unimport stays EBUSY, releasePeer(82) MUST report
    // TooManyRequests instead of returning OK early.
    consumer->fail_unimport_.store(1);
    EXPECT_TRUE(cache.releasePeer(82).IsTooManyRequests());
    EXPECT_EQ(consumer->unimport_successes_.load(), 0);

    // Next retry clears the rollback unimport and succeeds.
    ASSERT_TRUE(cache.releasePeer(82).ok());
    cache.finishReleasePeer(82);
    EXPECT_EQ(consumer->unimport_successes_.load(), 1);
    EXPECT_EQ(cache.failedUnimportCount(), 0u);
    EXPECT_EQ(cache.peerRetiredWatcherCount(), 0u);

    ASSERT_TRUE(provider->unmapDevice(provider_ptr, 8192).ok());
    ASSERT_TRUE(provider->unexportMemory(exp.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest, LongLivedHandlePrunesCompletedPeerRetiredWatchers) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;
    params.max_imported_mappings_per_peer = 1;

    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());

    constexpr size_t kNumBuffers = 12;
    std::vector<ObmmExportResult> exports(kNumBuffers);
    std::vector<void*> ptrs(kNumBuffers, nullptr);
    std::vector<BufferDesc> descs;
    descs.reserve(kNumBuffers);
    for (size_t i = 0; i < kNumBuffers; ++i) {
        descs.push_back(makePublishedBuffer(
            *provider, params, 0x743000000000ULL + i * 0x10000ULL, 4096, 0,
            4096, i + 1, kGlobalReadWrite, exports[i], ptrs[i]));
    }

    UbMemRemoteCache cache(consumer, params);
    for (size_t i = 0; i < kNumBuffers; ++i) {
        ResolvedTarget t;
        ASSERT_TRUE(cache
                        .resolveBuffer(83, descs[i], descs[i].addr, 4096,
                                       Request::READ, t)
                        .ok());
    }
    // Every earlier evicted mapping has already been pruned on subsequent
    // resolves; at most the single most recent victim (destroyed outside lock_
    // after pruneWatchersLocked) can remain until the next resolve/sweep.
    EXPECT_EQ(cache.activeCount(), 1u);
    EXPECT_LE(cache.peerRetiredWatcherCount(), 1u);
    ASSERT_TRUE(cache.sweepRetired().ok());
    EXPECT_EQ(cache.peerRetiredWatcherCount(), 0u);

    ASSERT_TRUE(cache.releasePeer(83).ok());
    cache.finishReleasePeer(83);
    EXPECT_EQ(cache.peerRetiredWatcherCount(), 0u);

    for (size_t i = 0; i < kNumBuffers; ++i) {
        ASSERT_TRUE(provider->unmapDevice(ptrs[i], 4096).ok());
        ASSERT_TRUE(provider->unexportMemory(exports[i].mem_id, 0).ok());
    }
}

TEST(UbMemRemoteCacheTest,
     OverlappingPhysicalRangeEvictsBeforeImportOrReusesSuperset) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;

    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());

    ObmmExportResult exp_large;
    void* ptr_large = nullptr;
    auto desc_large = makePublishedBuffer(
        *provider, params, 0x760000000000ULL, 16384, 0, 16384, 1,
        kGlobalReadWrite, exp_large, ptr_large);

    // Synthetic sub-window metadata inside exp_large's physical range
    // [exp_large.addr + 4096, +8192).
    ObmmExportResult sub_view = exp_large;
    sub_view.desc.addr = exp_large.desc.addr + 4096;
    sub_view.desc.length = 8192;
    auto desc_sub = encodeBufferFromExport(
        sub_view, 0x760000010000ULL, 8192, 0, 8192, 2, kGlobalReadWrite);

    UbMemRemoteCache cache(consumer, params);

    // 1. Superset reuse: [PA+4K, +8K) reuses existing [PA, +16K) mapping
    // without triggering duplicate obmm_import / EEXIST.
    {
        ResolvedTarget t_large;
        ASSERT_TRUE(cache
                        .resolveBuffer(71, desc_large, desc_large.addr, 4096,
                                       Request::WRITE, t_large)
                        .ok());
        ResolvedTarget t_sub;
        ASSERT_TRUE(cache
                        .resolveBuffer(71, desc_sub, desc_sub.addr, 4096,
                                       Request::WRITE, t_sub)
                        .ok());
        EXPECT_EQ(consumer->import_successes_.load(), 1);
        std::memset(t_sub.remote_va, 0xAB, 64);
        EXPECT_EQ(static_cast<uint8_t*>(ptr_large)[4096], 0xAB);
    }
    ASSERT_TRUE(cache.releasePeer(71).ok());

    // 2. Conflicting overlap growth: import smaller [PA+4K, +8K) first, then
    // resolve overlapping larger [PA, +16K).
    // 2a. While smaller mapping is pinned, conflicting larger import must be
    // rejected with TooManyRequests rather than colliding with EEXIST.
    {
        ResolvedTarget pinned_small;
        ASSERT_TRUE(cache
                        .resolveBuffer(72, desc_sub, desc_sub.addr, 4096,
                                       Request::READ, pinned_small)
                        .ok());
        EXPECT_EQ(consumer->import_successes_.load(), 2);

        ResolvedTarget blocked_large;
        EXPECT_TRUE(cache
                        .resolveBuffer(72, desc_large, desc_large.addr, 4096,
                                       Request::READ, blocked_large)
                        .IsTooManyRequests());
    }

    // 2b. Once the pin is gone (even if cached), resolving overlapping larger
    // range evicts + unimports the smaller range BEFORE calling obmm_import.
    {
        ResolvedTarget t_large;
        ASSERT_TRUE(cache
                        .resolveBuffer(72, desc_large, desc_large.addr, 4096,
                                       Request::WRITE, t_large)
                        .ok());
        EXPECT_EQ(consumer->import_successes_.load(), 3);
        EXPECT_EQ(consumer->unimport_successes_.load(), 2);
    }

    ASSERT_TRUE(cache.clear().ok());
    ASSERT_TRUE(provider->unmapDevice(ptr_large, 16384).ok());
    ASSERT_TRUE(provider->unexportMemory(exp_large.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest, NonRetryableUnimportEnoentDroppedFromRetryQueue) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;
    params.max_imported_mappings_per_peer = 1;

    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());

    ObmmExportResult exp1, exp2;
    void* ptr1 = nullptr;
    void* ptr2 = nullptr;
    auto desc1 = makePublishedBuffer(*provider, params, 0x770000000000ULL, 4096,
                                     0, 4096, 1, kGlobalReadWrite, exp1, ptr1);
    auto desc2 = makePublishedBuffer(*provider, params, 0x770000010000ULL, 4096,
                                     0, 4096, 2, kGlobalReadWrite, exp2, ptr2);

    UbMemRemoteCache cache(consumer, params);
    {
        ResolvedTarget t1;
        ASSERT_TRUE(cache
                        .resolveBuffer(73, desc1, desc1.addr, 4096,
                                       Request::READ, t1)
                        .ok());
    }

    // ENOENT (InvalidEntry) means kernel already destroyed the region: must NOT
    // linger forever in failed_unimports_.
    consumer->fail_unimport_enoent_.store(1);
    {
        ResolvedTarget t2;
        ASSERT_TRUE(cache
                        .resolveBuffer(73, desc2, desc2.addr, 4096,
                                       Request::READ, t2)
                        .ok());
    }
    EXPECT_EQ(cache.failedUnimportCount(), 0u);
    ASSERT_TRUE(cache.sweepRetired().ok());
    ASSERT_TRUE(cache.clear().ok());

    ASSERT_TRUE(provider->unmapDevice(ptr1, 4096).ok());
    ASSERT_TRUE(provider->unexportMemory(exp1.mem_id, 0).ok());
    ASSERT_TRUE(provider->unmapDevice(ptr2, 4096).ok());
    ASSERT_TRUE(provider->unexportMemory(exp2.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest, ConfiguredEidRequiresMatchingControllerCna) {
    auto provider = mock::createLoopbackObmmAdapter();
    UbMemParams provider_params;
    provider_params.export_granularity_bytes = 4096;
    ASSERT_TRUE(provider->initialize(provider_params).ok());

    ObmmExportResult exported;
    void* provider_ptr = nullptr;
    auto desc = makePublishedBuffer(*provider, provider_params,
                                    0x780000000000ULL, 4096, 0, 4096, 1,
                                    kGlobalReadWrite, exported, provider_ptr);

    ObmmControllerInfo ubc0{};
    ubc0.eid[0] = 0x10;
    ubc0.cna = 100;
    ubc0.has_cna = true;
    ubc0.numa_node = 0;

    ObmmControllerInfo ubc1{};
    ubc1.eid[0] = 0x20;
    ubc1.cna = 200;
    ubc1.has_cna = true;
    ubc1.numa_node = 1;

    // Consumer configures local_eid = ubc1 WITHOUT local_cna while
    // default_numa_node = 0: must auto-fill CNA 200 from ubc1, NOT CNA 100
    // from ubc0.
    {
        Config conf;
        ASSERT_TRUE(conf.load(R"json({
            "transports": {
                "ubmem": {
                    "export_granularity_bytes": 4096,
                    "default_numa_node": 0,
                    "local_eid": "20000000000000000000000000000000"
                }
            }
        })json")
                        .ok());
        UbMemParams params;
        ASSERT_TRUE(UbMemParams::FromConfig(conf, params).ok());

        auto consumer = std::make_shared<FailOnceObmmAdapter>(
            mock::createLoopbackObmmAdapter());
        consumer->custom_controllers_ = {ubc0, ubc1};
        ASSERT_TRUE(consumer->initialize(params).ok());

        UbMemRemoteCache cache(consumer, params);
        ResolvedTarget target;
        ASSERT_TRUE(cache
                        .resolveBuffer(74, desc, desc.addr, 4096, Request::READ,
                                       target)
                        .ok());
        {
            std::lock_guard<std::mutex> lk(consumer->obs_mu_);
            EXPECT_EQ(consumer->last_import_desc_.seid[0], 0x20u);
            EXPECT_EQ(consumer->last_import_desc_.scna, 200u);
        }
        target.pin.reset();
        ASSERT_TRUE(cache.clear().ok());
    }

    // Unknown local_eid without local_cna must fail DeviceNotFound instead of
    // borrowing another controller's CNA.
    {
        Config conf;
        ASSERT_TRUE(conf.load(R"json({
            "transports": {
                "ubmem": {
                    "export_granularity_bytes": 4096,
                    "local_eid": "30000000000000000000000000000000"
                }
            }
        })json")
                        .ok());
        UbMemParams params;
        ASSERT_TRUE(UbMemParams::FromConfig(conf, params).ok());

        auto consumer = std::make_shared<FailOnceObmmAdapter>(
            mock::createLoopbackObmmAdapter());
        consumer->custom_controllers_ = {ubc0, ubc1};
        ASSERT_TRUE(consumer->initialize(params).ok());

        UbMemRemoteCache cache(consumer, params);
        ResolvedTarget target;
        EXPECT_TRUE(cache
                        .resolveBuffer(75, desc, desc.addr, 4096, Request::READ,
                                       target)
                        .IsDeviceNotFound());
    }

    ASSERT_TRUE(provider->unmapDevice(provider_ptr, 4096).ok());
    ASSERT_TRUE(provider->unexportMemory(exported.mem_id, 0).ok());
}

TEST(UbMemCopyWorkersTest, SyncFastPathAndAsyncMultiSliceRoundTrip) {
    UbMemParams params;
    params.worker_count = 4;
    params.async_threshold_bytes = 64u * 1024u;
    params.slice_size_bytes = 256u * 1024u;
    params.max_pending_tasks = 16;

    auto adapter =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(adapter->initialize(params).ok());

    UbMemCopyWorkers workers(adapter, params);
    workers.start();

    // 1. Small sync WRITE + READ (< async_threshold_bytes).
    std::vector<uint8_t> src_small(16384);
    std::vector<uint8_t> dst_small(16384, 0);
    for (size_t i = 0; i < src_small.size(); ++i) {
        src_small[i] = static_cast<uint8_t>((i * 13 + 7) & 0xFF);
    }

    std::atomic<int> notify_count{0};
    auto small_task = std::make_shared<UbMemTask>();
    small_task->request.opcode = Request::WRITE;
    small_task->request.source = src_small.data();
    small_task->request.length = src_small.size();
    small_task->target.remote_va = dst_small.data();
    small_task->notify_progress = [&] { notify_count.fetch_add(1); };

    ASSERT_TRUE(workers.submitTasks({small_task}).ok());
    EXPECT_EQ(small_task->status.load(std::memory_order_acquire),
              TransferStatusEnum::COMPLETED);
    EXPECT_EQ(small_task->transferred_bytes.load(), src_small.size());
    EXPECT_EQ(notify_count.load(), 1);
    EXPECT_EQ(dst_small, src_small);

    // 2. Large async multi-slice WRITE (2 MiB / 256 KiB = 8 slices).
    const size_t kLargeSize = 2u * 1024u * 1024u;
    std::vector<uint8_t> src_large(kLargeSize);
    std::vector<uint8_t> dst_large(kLargeSize, 0);
    for (size_t i = 0; i < kLargeSize; ++i) {
        src_large[i] = static_cast<uint8_t>((i * 31 + 3) & 0xFF);
    }

    auto pin_entry = std::make_shared<ImportedEntry>();
    auto large_task = std::make_shared<UbMemTask>();
    large_task->request.opcode = Request::WRITE;
    large_task->request.source = src_large.data();
    large_task->request.length = kLargeSize;
    large_task->request.priority = PRIO_HIGH;
    large_task->target.remote_va = dst_large.data();
    large_task->target.pin = pin_entry;
    large_task->notify_progress = [&] { notify_count.fetch_add(1); };

    ASSERT_TRUE(workers.submitTasks({large_task}).ok());
    ASSERT_TRUE(workers.quiesce().ok());
    EXPECT_EQ(large_task->status.load(std::memory_order_acquire),
              TransferStatusEnum::COMPLETED);
    EXPECT_EQ(large_task->transferred_bytes.load(), kLargeSize);
    EXPECT_EQ(notify_count.load(), 2);
    // Pin must be released before quiesce() returns.
    EXPECT_EQ(pin_entry.use_count(), 1);
    EXPECT_EQ(dst_large, src_large);

    // Post-quiesce submissions are rejected cleanly.
    auto rejected = std::make_shared<UbMemTask>();
    rejected->request.opcode = Request::READ;
    rejected->request.source = src_small.data();
    rejected->request.length = 64;
    rejected->target.remote_va = dst_small.data();
    EXPECT_TRUE(workers.submitTasks({rejected}).IsInvalidArgument());

    workers.stop();
}

TEST(UbMemCopyWorkersTest, HugeSliceSizeDoesNotOverflowSliceCount) {
    UbMemParams params;
    params.worker_count = 2;
    params.async_threshold_bytes = 4096;
    params.slice_size_bytes = std::numeric_limits<size_t>::max() - 4095;
    params.max_pending_tasks = 4;

    auto adapter =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(adapter->initialize(params).ok());

    UbMemCopyWorkers workers(adapter, params);
    workers.start();

    std::vector<uint8_t> src(8192, 0x7C);
    std::vector<uint8_t> dst(8192, 0x00);
    auto task = std::make_shared<UbMemTask>();
    task->request.opcode = Request::WRITE;
    task->request.source = src.data();
    task->request.length = src.size();
    task->target.remote_va = dst.data();

    ASSERT_TRUE(workers.submitTasks({task}).ok());
    ASSERT_TRUE(workers.quiesce().ok());
    EXPECT_EQ(task->status.load(std::memory_order_acquire),
              TransferStatusEnum::COMPLETED);
    EXPECT_EQ(task->transferred_bytes.load(), src.size());
    EXPECT_EQ(dst, src);

    workers.stop();
}

TEST(UbMemCopyWorkersTest, AccelFlagsFallbackBackpressureAndCancel) {
    UbMemParams params;
    params.worker_count = 2;
    params.async_threshold_bytes = 4096;
    params.slice_size_bytes = 4096;
    params.max_pending_tasks = 4;
    params.remote_cacheable = false;

    auto adapter =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    adapter->force_accel_ = true;
    ASSERT_TRUE(adapter->initialize(params).ok());

    UbMemCopyWorkers workers(adapter, params);
    workers.start();

    std::vector<uint8_t> src(16384, 0xAB);
    std::vector<uint8_t> dst(16384, 0x00);

    // Backpressure: submitting 5 async tasks with max_pending_tasks=4 fails
    // atomically without executing any of them.
    std::vector<std::shared_ptr<UbMemTask>> over_limit;
    for (int i = 0; i < 5; ++i) {
        auto t = std::make_shared<UbMemTask>();
        t->request.opcode = Request::WRITE;
        t->request.source = src.data();
        t->request.length = src.size();
        t->target.remote_va = dst.data();
        over_limit.push_back(std::move(t));
    }
    EXPECT_TRUE(workers.submitTasks(over_limit).IsTooManyRequests());
    EXPECT_EQ(dst[0], 0x00);

    // WRITE passes OBMM_ACCEL_NC_DST; READ passes OBMM_ACCEL_NC_SRC for remote
    // NC targets (non-LOCAL_SEGMENT_ID).
    auto write_task = std::make_shared<UbMemTask>();
    write_task->request.opcode = Request::WRITE;
    write_task->request.target_id = 1;
    write_task->request.source = src.data();
    write_task->request.length = src.size();
    write_task->target.remote_va = dst.data();
    ASSERT_TRUE(workers.submitTasks({write_task}).ok());
    while (write_task->status.load(std::memory_order_acquire) ==
           TransferStatusEnum::PENDING) {
        std::this_thread::yield();
    }
    EXPECT_EQ(write_task->status.load(), TransferStatusEnum::COMPLETED);
    EXPECT_EQ(adapter->last_accel_flags_.load(), kObmmAccelNcDst);
    EXPECT_EQ(dst, src);

    std::vector<uint8_t> read_dst(16384, 0x00);
    auto read_task = std::make_shared<UbMemTask>();
    read_task->request.opcode = Request::READ;
    read_task->request.target_id = 1;
    read_task->request.source = read_dst.data();
    read_task->request.length = read_dst.size();
    read_task->target.remote_va = dst.data();
    ASSERT_TRUE(workers.submitTasks({read_task}).ok());
    while (read_task->status.load(std::memory_order_acquire) ==
           TransferStatusEnum::PENDING) {
        std::this_thread::yield();
    }
    EXPECT_EQ(read_task->status.load(), TransferStatusEnum::COMPLETED);
    EXPECT_EQ(adapter->last_accel_flags_.load(), kObmmAccelNcSrc);
    EXPECT_EQ(read_dst, src);

    // EOPNOTSUPP (NotImplemented) from accel falls back cleanly to memcpy.
    adapter->accel_return_not_implemented_ = true;
    std::vector<uint8_t> fallback_dst(16384, 0x00);
    auto fallback_task = std::make_shared<UbMemTask>();
    fallback_task->request.opcode = Request::WRITE;
    fallback_task->request.target_id = 1;
    fallback_task->request.source = src.data();
    fallback_task->request.length = src.size();
    fallback_task->target.remote_va = fallback_dst.data();
    ASSERT_TRUE(workers.submitTasks({fallback_task}).ok());

    // Best-effort cancel converges cleanly to CANCELED.
    auto cancel_task = std::make_shared<UbMemTask>();
    cancel_task->request.opcode = Request::READ;
    cancel_task->request.source = dst.data();
    cancel_task->request.length = src.size();
    cancel_task->target.remote_va = src.data();
    cancel_task->canceled.store(true, std::memory_order_release);
    ASSERT_TRUE(workers.submitTasks({cancel_task}).ok());

    ASSERT_TRUE(workers.quiesce().ok());
    EXPECT_EQ(fallback_task->status.load(), TransferStatusEnum::COMPLETED);
    EXPECT_EQ(fallback_dst, src);
    EXPECT_GT(adapter->accel_calls_.load(), 0);
    EXPECT_EQ(cancel_task->status.load(), TransferStatusEnum::CANCELED);

    workers.stop();
}

std::shared_ptr<Config> makeEnabledUbMemConfig(size_t granularity = 4096) {
    auto conf = std::make_shared<Config>();
    conf->set("transports/ubmem/enable", true);
    conf->set("transports/ubmem/export_granularity_bytes",
              static_cast<uint64_t>(granularity));
    conf->set("transports/ubmem/worker_count", static_cast<uint64_t>(2));
    conf->set("transports/ubmem/async_threshold_bytes",
              static_cast<uint64_t>(8192));
    conf->set("transports/ubmem/slice_size_bytes", static_cast<uint64_t>(4096));
    return conf;
}

TEST(UbMemTransportTest, AllocateRollbackBusyUnexportAndPublishGuard) {
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([](SegmentDesc& seg) {
                        seg.name = "ubmem_unit_seg";
                        seg.machine_id = "ubmem_unit_machine";
                        seg.type = SegmentType::Memory;
                        return Status::OK();
                    })
                    .ok());

    auto adapter =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    UbMemTransport transport(adapter);
    std::string seg_name = "ubmem_unit_seg";
    ASSERT_TRUE(
        transport
            .install(seg_name, metadata, nullptr, makeEnabledUbMemConfig(4096))
            .ok());
    EXPECT_TRUE(transport.capabilities().dram_to_dram);
    EXPECT_FALSE(transport.capabilities().gpu_to_gpu);
    EXPECT_TRUE(transport.supportsCancellation());
    EXPECT_TRUE(transport.supportsParallelBatchSubmit());

    // Segment metadata must have been published.
    {
        auto local_seg = metadata->segmentManager().getLocal();
        const auto* seg_attr =
            local_seg->getMemory().getTransportAttrs(TransportType::UBMEM);
        ASSERT_NE(seg_attr, nullptr);
        UbMemSegmentMetadata parsed_seg;
        ASSERT_TRUE(decodeSegmentMetadata(*seg_attr, parsed_seg).ok());
        EXPECT_TRUE(parsed_seg.local_cacheable);
        EXPECT_FALSE(parsed_seg.remote_cacheable);
    }

    // mapDevice failure during allocateLocalMemory rolls back exportPool.
    adapter->fail_map_.store(1);
    void* failed_addr = nullptr;
    MemoryOptions alloc_opts;
    alloc_opts.location = "cpu:0";
    EXPECT_FALSE(
        transport.allocateLocalMemory(&failed_addr, 5000, alloc_opts).ok());
    EXPECT_EQ(failed_addr, nullptr);

    // Succeeding allocate rounds 5000 up to 8192 (2 * granularity) and passes
    // non-zero provider deid.
    void* managed_addr = nullptr;
    ASSERT_TRUE(
        transport.allocateLocalMemory(&managed_addr, 5000, alloc_opts).ok());
    ASSERT_NE(managed_addr, nullptr);
    {
        std::lock_guard<std::mutex> lk(adapter->obs_mu_);
        EXPECT_FALSE(isAllZeroEid(adapter->last_export_deid_.data()));
    }

    // Publish subrange [managed_addr + 1024, +4096).
    BufferDesc sub_desc{};
    sub_desc.addr = reinterpret_cast<uint64_t>(managed_addr) + 1024;
    sub_desc.length = 4096;
    sub_desc.location = "cpu:0";
    MemoryOptions reg_opts;
    reg_opts.perm = kGlobalReadWrite;
    reg_opts.type = TransportType::UBMEM;
    ASSERT_TRUE(transport.addMemoryBuffer(sub_desc, reg_opts).ok());
    ASSERT_NE(sub_desc.transport_attrs.find(TransportType::UBMEM),
              sub_desc.transport_attrs.end());
    UbMemBufferMetadata meta;
    ASSERT_TRUE(decodeBufferMetadata(
                    sub_desc.transport_attrs.at(TransportType::UBMEM),
                    sub_desc.length, meta)
                    .ok());
    EXPECT_EQ(meta.mapping_offset, 1024u);
    EXPECT_EQ(meta.mapped_length, 8192u);
    EXPECT_FALSE(isAllZeroEid(meta.mem_desc.deid));
    EXPECT_NE(meta.mem_desc.dcna, 0u);

    // freeLocalMemory must refuse while still published.
    EXPECT_FALSE(transport.freeLocalMemory(managed_addr, 5000).ok());

    // After removeMemoryBuffer, inject busy unexport -> retry via quiesce().
    ASSERT_TRUE(transport.removeMemoryBuffer(sub_desc).ok());
    adapter->fail_unexport_.store(1);
    EXPECT_FALSE(transport.freeLocalMemory(managed_addr, 5000).ok());
    ASSERT_TRUE(transport.quiesce().ok());
    ASSERT_TRUE(transport.uninstall().ok());
}

TEST(UbMemTransportTest, AddMemoryBufferHybridAndBatchRollback) {
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([](SegmentDesc& seg) {
                        seg.name = "ubmem_reg_seg";
                        seg.machine_id = "ubmem_reg_machine";
                        seg.type = SegmentType::Memory;
                        return Status::OK();
                    })
                    .ok());

    auto adapter =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    UbMemTransport transport(adapter);
    std::string seg_name = "ubmem_reg_seg";
    auto conf = makeEnabledUbMemConfig(4096);
    conf->set("transports/ubmem/enable_useraddr_export", true);
    ASSERT_TRUE(transport.install(seg_name, metadata, nullptr, conf).ok());

    alignas(4096) uint8_t aligned_buf1[8192]{};
    alignas(4096) uint8_t aligned_buf2[8192]{};

    // 1. kLocalReadWrite skips OBMM export even for explicit UBMEM.
    {
        BufferDesc local_only{};
        local_only.addr = reinterpret_cast<uint64_t>(aligned_buf1 + 17);
        local_only.length = 100;
        local_only.location = "cpu:0";
        MemoryOptions opts;
        opts.perm = kLocalReadWrite;
        opts.type = TransportType::UBMEM;
        ASSERT_TRUE(transport.addMemoryBuffer(local_only, opts).ok());
        EXPECT_TRUE(local_only.transports.empty());
        EXPECT_TRUE(local_only.transport_attrs.empty());
    }

    // 2. Non-host location: UNSPEC skips silently, UBMEM rejects.
    {
        BufferDesc gpu_desc{};
        gpu_desc.addr = 0x100000;
        gpu_desc.length = 4096;
        gpu_desc.location = "cuda:0";
        MemoryOptions unspec;
        unspec.type = TransportType::UNSPEC;
        ASSERT_TRUE(transport.addMemoryBuffer(gpu_desc, unspec).ok());
        EXPECT_TRUE(gpu_desc.transports.empty());

        MemoryOptions explicit_ubmem;
        explicit_ubmem.type = TransportType::UBMEM;
        EXPECT_TRUE(transport.addMemoryBuffer(gpu_desc, explicit_ubmem)
                        .IsInvalidArgument());
    }

    // 3. Unaligned external host buffer: UNSPEC skips silently, UBMEM rejects.
    {
        BufferDesc unaligned{};
        unaligned.addr = reinterpret_cast<uint64_t>(aligned_buf1 + 64);
        unaligned.length = 4096;
        unaligned.location = "cpu:0";
        MemoryOptions unspec;
        unspec.type = TransportType::UNSPEC;
        ASSERT_TRUE(transport.addMemoryBuffer(unaligned, unspec).ok());
        EXPECT_TRUE(unaligned.transports.empty());

        MemoryOptions explicit_ubmem;
        explicit_ubmem.type = TransportType::UBMEM;
        EXPECT_TRUE(transport.addMemoryBuffer(unaligned, explicit_ubmem)
                        .IsInvalidArgument());
    }

    // 4. Batch transactional rollback when 2nd entry fails.
    {
        std::vector<BufferDesc> batch(2);
        batch[0].addr = reinterpret_cast<uint64_t>(aligned_buf1);
        batch[0].length = sizeof(aligned_buf1);
        batch[0].location = "cpu:0";
        batch[1].addr = reinterpret_cast<uint64_t>(aligned_buf2 + 64);
        batch[1].length = 4096;
        batch[1].location = "cpu:0";
        MemoryOptions opts;
        opts.type = TransportType::UBMEM;
        EXPECT_TRUE(transport.addMemoryBuffer(batch, opts).IsInvalidArgument());
        EXPECT_TRUE(batch[0].transport_attrs.empty());
        EXPECT_TRUE(batch[0].transports.empty());
    }

    // 5. Aligned external buffer passes pid=0, flags=0, non-zero deid, and
    // retries busy unexport on remove.
    {
        BufferDesc ext{};
        ext.addr = reinterpret_cast<uint64_t>(aligned_buf1);
        ext.length = sizeof(aligned_buf1);
        ext.location = "cpu:0";
        MemoryOptions opts;
        opts.type = TransportType::UBMEM;
        ASSERT_TRUE(transport.addMemoryBuffer(ext, opts).ok());
        EXPECT_EQ(ext.transports.size(), 1u);
        EXPECT_EQ(ext.transports[0], TransportType::UBMEM);
        {
            std::lock_guard<std::mutex> lk(adapter->obs_mu_);
            EXPECT_EQ(adapter->last_useraddr_pid_, 0);
            EXPECT_EQ(adapter->last_useraddr_flags_, 0UL);
            EXPECT_FALSE(isAllZeroEid(adapter->last_export_deid_.data()));
        }

        adapter->fail_unexport_.store(1);
        EXPECT_FALSE(transport.removeMemoryBuffer(ext).ok());
        // Attr preserved for retry on failure.
        EXPECT_NE(ext.transport_attrs.find(TransportType::UBMEM),
                  ext.transport_attrs.end());
        ASSERT_TRUE(transport.removeMemoryBuffer(ext).ok());
        EXPECT_EQ(ext.transport_attrs.find(TransportType::UBMEM),
                  ext.transport_attrs.end());
    }

    ASSERT_TRUE(transport.uninstall().ok());
}

TEST(UbMemTransportTest, SubmitTransferTasksIsAllOrNothingAndFreeSubBatchSafe) {
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([](SegmentDesc& seg) {
                        seg.name = "ubmem_atomic_seg";
                        seg.machine_id = "ubmem_atomic_machine";
                        seg.type = SegmentType::Memory;
                        return Status::OK();
                    })
                    .ok());

    auto adapter =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    UbMemTransport transport(adapter);
    std::string seg_name = "ubmem_atomic_seg";
    ASSERT_TRUE(
        transport
            .install(seg_name, metadata, nullptr, makeEnabledUbMemConfig(4096))
            .ok());

    Transport::SubBatchRef sub_batch = nullptr;
    ASSERT_TRUE(transport.allocateSubBatch(sub_batch, 8).ok());

    std::vector<uint8_t> src(256, 0xCC);
    std::vector<uint8_t> dst(256, 0x00);

    Request good_req{};
    good_req.opcode = Request::WRITE;
    good_req.source = src.data();
    good_req.target_id = LOCAL_SEGMENT_ID;
    good_req.target_offset = reinterpret_cast<uint64_t>(dst.data());
    good_req.length = src.size();

    Request bad_req{};
    bad_req.opcode = Request::WRITE;
    bad_req.source = src.data();
    bad_req.target_id = LOCAL_SEGMENT_ID;
    bad_req.target_offset = 0;  // Invalid null target address
    bad_req.length = src.size();

    EXPECT_FALSE(
        transport.submitTransferTasks(sub_batch, {good_req, bad_req}).ok());
    // Atomic rollback: 0 tasks added, 0 bytes copied to dst.
    EXPECT_EQ(sub_batch->size(), 0u);
    EXPECT_EQ(dst[0], 0x00);

    // Valid single request succeeds.
    ASSERT_TRUE(transport.submitTransferTasks(sub_batch, {good_req}).ok());
    EXPECT_EQ(sub_batch->size(), 1u);
    TransferStatus st{};
    ASSERT_TRUE(transport.getTransferStatus(sub_batch, 0, st).ok());
    EXPECT_EQ(st.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(st.transferred_bytes, src.size());
    EXPECT_EQ(dst, src);
    ASSERT_TRUE(transport.freeSubBatch(sub_batch).ok());

    // Stress async completion + immediate freeSubBatch to verify progress
    // callback never dereferences a freed SubBatch.
    std::vector<uint8_t> async_src(65536, 0x55);
    std::vector<uint8_t> async_dst(65536, 0x00);
    std::atomic<int> wakes{0};
    for (int iter = 0; iter < 40; ++iter) {
        Transport::SubBatchRef async_batch = nullptr;
        ASSERT_TRUE(transport.allocateSubBatch(async_batch, 4).ok());
        async_batch->progress_batch_id = static_cast<BatchID>(iter + 1);
        async_batch->notify_progress = [&](BatchID) {
            wakes.fetch_add(1, std::memory_order_relaxed);
        };

        Request async_req{};
        async_req.opcode = Request::WRITE;
        async_req.source = async_src.data();
        async_req.target_id = LOCAL_SEGMENT_ID;
        async_req.target_offset = reinterpret_cast<uint64_t>(async_dst.data());
        async_req.length = async_src.size();

        ASSERT_TRUE(
            transport.submitTransferTasks(async_batch, {async_req}).ok());
        TransferStatus ast{};
        do {
            ASSERT_TRUE(transport.getTransferStatus(async_batch, 0, ast).ok());
        } while (ast.s == TransferStatusEnum::PENDING);
        ASSERT_EQ(ast.s, TransferStatusEnum::COMPLETED);
        // Immediately destroy SubBatch right upon observing COMPLETED.
        ASSERT_TRUE(transport.freeSubBatch(async_batch).ok());
    }

    ASSERT_TRUE(transport.quiesce().ok());
    ASSERT_TRUE(transport.uninstall().ok());
}

TEST(UbMemTransportTest, FreeLocalMemoryRetryWithSameAddressAfterBusyUnexport) {
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([](SegmentDesc& seg) {
                        seg.name = "ubmem_free_retry_seg";
                        seg.machine_id = "ubmem_free_retry_machine";
                        seg.type = SegmentType::Memory;
                        return Status::OK();
                    })
                    .ok());

    auto adapter =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    UbMemTransport transport(adapter);
    std::string seg_name = "ubmem_free_retry_seg";
    ASSERT_TRUE(
        transport
            .install(seg_name, metadata, nullptr, makeEnabledUbMemConfig(4096))
            .ok());

    void* managed_addr = nullptr;
    MemoryOptions alloc_opts;
    alloc_opts.location = "cpu:0";
    ASSERT_TRUE(
        transport.allocateLocalMemory(&managed_addr, 4096, alloc_opts).ok());
    ASSERT_NE(managed_addr, nullptr);

    // Inject EBUSY on unexport -> freeLocalMemory unmaps once, retains address
    // in local_allocs_ with unmapped=true, and returns TooManyRequests.
    adapter->fail_unexport_.store(1);
    EXPECT_TRUE(
        transport.freeLocalMemory(managed_addr, 4096).IsTooManyRequests());
    EXPECT_EQ(adapter->unmap_successes_.load(), 1);
    EXPECT_EQ(adapter->unexport_successes_.load(), 0);

    // Re-registering the already-unmapped pool while pending retry must fail.
    BufferDesc stale_desc{};
    stale_desc.addr = reinterpret_cast<uint64_t>(managed_addr);
    stale_desc.length = 4096;
    stale_desc.location = "cpu:0";
    MemoryOptions reg_opts;
    reg_opts.type = TransportType::UBMEM;
    reg_opts.perm = kGlobalReadWrite;
    EXPECT_TRUE(
        transport.addMemoryBuffer(stale_desc, reg_opts).IsInvalidArgument());

    // Retrying freeLocalMemory with the ORIGINAL address succeeds without
    // double-unmapping.
    ASSERT_TRUE(transport.freeLocalMemory(managed_addr, 4096).ok());
    EXPECT_EQ(adapter->unmap_successes_.load(), 1);
    EXPECT_EQ(adapter->unexport_successes_.load(), 1);

    // Non-retryable ENOENT means the kernel object is already destroyed: treat
    // as idempotent OK so both UbMemTransport and upper SegmentTracker drop
    // the stale allocation cleanly.
    void* enoent_addr = nullptr;
    ASSERT_TRUE(
        transport.allocateLocalMemory(&enoent_addr, 4096, alloc_opts).ok());
    adapter->fail_unexport_enoent_.store(1);
    EXPECT_TRUE(transport.freeLocalMemory(enoent_addr, 4096).ok());
    EXPECT_TRUE(
        transport.freeLocalMemory(enoent_addr, 4096).IsInvalidArgument());
    ASSERT_TRUE(transport.quiesce().ok());
    ASSERT_TRUE(transport.uninstall().ok());
}

TEST(UbMemTransportTest, AccelFlagsMatchActualTwoSidedNcMapping) {
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([](SegmentDesc& seg) {
                        seg.name = "ubmem_accel_flags_seg";
                        seg.machine_id = "ubmem_accel_flags_machine";
                        seg.type = SegmentType::Memory;
                        return Status::OK();
                    })
                    .ok());

    auto adapter =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    adapter->force_accel_ = true;

    // local_cacheable=false (local OBMM pools are NC), remote_cacheable=false
    // (remote OBMM mappings are NC).
    auto conf = makeEnabledUbMemConfig(4096);
    conf->set("transports/ubmem/use_accel", true);
    conf->set("transports/ubmem/local_cacheable", false);
    conf->set("transports/ubmem/remote_cacheable", false);

    UbMemTransport transport(adapter);
    std::string seg_name = "ubmem_accel_flags_seg";
    ASSERT_TRUE(transport.install(seg_name, metadata, nullptr, conf).ok());

    void* nc_pool_a = nullptr;
    void* nc_pool_b = nullptr;
    MemoryOptions alloc_opts;
    alloc_opts.location = "cpu:0";
    ASSERT_TRUE(
        transport.allocateLocalMemory(&nc_pool_a, 4096, alloc_opts).ok());
    ASSERT_TRUE(
        transport.allocateLocalMemory(&nc_pool_b, 4096, alloc_opts).ok());
    std::vector<uint8_t> cc_dram(4096, 0x3C);

    Transport::SubBatchRef sub_batch = nullptr;
    ASSERT_TRUE(transport.allocateSubBatch(sub_batch, 8).ok());

    // 1. CC DRAM -> NC pool (WRITE): dst is NC -> kObmmAccelNcDst only.
    Request cc_to_nc{};
    cc_to_nc.opcode = Request::WRITE;
    cc_to_nc.source = cc_dram.data();
    cc_to_nc.target_id = LOCAL_SEGMENT_ID;
    cc_to_nc.target_offset = reinterpret_cast<uint64_t>(nc_pool_a);
    cc_to_nc.length = 4096;
    ASSERT_TRUE(transport.submitTransferTasks(sub_batch, {cc_to_nc}).ok());
    EXPECT_EQ(adapter->last_accel_flags_.load(), kObmmAccelNcDst);

    // 2. NC pool -> CC DRAM (READ): src is NC -> kObmmAccelNcSrc only.
    Request nc_to_cc = cc_to_nc;
    nc_to_cc.opcode = Request::READ;
    ASSERT_TRUE(transport.submitTransferTasks(sub_batch, {nc_to_cc}).ok());
    EXPECT_EQ(adapter->last_accel_flags_.load(), kObmmAccelNcSrc);

    // 3. NC pool -> NC pool (WRITE): both sides NC -> NC_SRC | NC_DST.
    Request nc_to_nc{};
    nc_to_nc.opcode = Request::WRITE;
    nc_to_nc.source = nc_pool_a;
    nc_to_nc.target_id = LOCAL_SEGMENT_ID;
    nc_to_nc.target_offset = reinterpret_cast<uint64_t>(nc_pool_b);
    nc_to_nc.length = 4096;
    ASSERT_TRUE(transport.submitTransferTasks(sub_batch, {nc_to_nc}).ok());
    EXPECT_EQ(adapter->last_accel_flags_.load(),
              kObmmAccelNcSrc | kObmmAccelNcDst);

    // A second engine has no local allocation record for these NC pools.
    auto other_adapter = std::make_shared<FailOnceObmmAdapter>(
        mock::createLoopbackObmmAdapter());
    other_adapter->force_accel_ = true;
    auto other_conf = makeEnabledUbMemConfig(4096);
    other_conf->set("transports/ubmem/use_accel", true);
    other_conf->set("transports/ubmem/local_cacheable", true);
    auto other_metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(other_metadata->segmentManager()
                    .updateLocal([](SegmentDesc& seg) {
                        seg.type = SegmentType::Memory;
                        return Status::OK();
                    })
                    .ok());
    UbMemTransport other(other_adapter);
    std::string other_name = "managed_nc_peer";
    ASSERT_TRUE(
        other.install(other_name, other_metadata, nullptr, other_conf).ok());
    Transport::SubBatchRef other_batch = nullptr;
    ASSERT_TRUE(other.allocateSubBatch(other_batch, 2).ok());
    ASSERT_TRUE(other.submitTransferTasks(other_batch, {nc_to_nc}).ok());
    EXPECT_EQ(other_adapter->last_accel_flags_.load(),
              kObmmAccelNcSrc | kObmmAccelNcDst);
    ASSERT_TRUE(other.freeSubBatch(other_batch).ok());

    // 4. CC DRAM -> CC DRAM: neither side NC -> accelMemcpy NOT called.
    const int calls_before_cc = adapter->accel_calls_.load();
    std::vector<uint8_t> cc_dram_b(4096, 0);
    Request cc_to_cc{};
    cc_to_cc.opcode = Request::WRITE;
    cc_to_cc.source = cc_dram.data();
    cc_to_cc.target_id = LOCAL_SEGMENT_ID;
    cc_to_cc.target_offset = reinterpret_cast<uint64_t>(cc_dram_b.data());
    cc_to_cc.length = 4096;
    ASSERT_TRUE(transport.submitTransferTasks(sub_batch, {cc_to_cc}).ok());
    EXPECT_EQ(adapter->accel_calls_.load(), calls_before_cc);
    EXPECT_EQ(cc_dram_b, cc_dram);

    ASSERT_TRUE(transport.freeSubBatch(sub_batch).ok());
    ASSERT_TRUE(transport.freeLocalMemory(nc_pool_a, 4096).ok());
    ASSERT_TRUE(transport.freeLocalMemory(nc_pool_b, 4096).ok());
    ASSERT_TRUE(transport.uninstall().ok());
}

TEST(UbMemTransportTest,
     FreeLocalMemoryReservesVaAcrossBusyRetryPreventingReuse) {
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([](SegmentDesc& seg) {
                        seg.name = "ubmem_va_reserve_seg";
                        seg.machine_id = "ubmem_va_reserve_machine";
                        seg.type = SegmentType::Memory;
                        return Status::OK();
                    })
                    .ok());

    auto adapter =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    UbMemTransport transport(adapter);
    std::string seg_name = "ubmem_va_reserve_seg";
    ASSERT_TRUE(
        transport
            .install(seg_name, metadata, nullptr, makeEnabledUbMemConfig(4096))
            .ok());

    MemoryOptions alloc_opts;
    alloc_opts.location = "cpu:0";
    void* addr1 = nullptr;
    ASSERT_TRUE(transport.allocateLocalMemory(&addr1, 4096, alloc_opts).ok());
    ASSERT_NE(addr1, nullptr);

    // Inject EBUSY on unexport -> device VMA is atomically replaced by a
    // PROT_NONE reservation so OS mmap() cannot reuse `addr1` while retry is
    // pending.
    adapter->fail_unexport_.store(1);
    EXPECT_TRUE(transport.freeLocalMemory(addr1, 4096).IsTooManyRequests());
    EXPECT_EQ(adapter->va_reserve_successes_.load(), 1);
    EXPECT_EQ(adapter->va_release_successes_.load(), 0);
    EXPECT_EQ(adapter->unexport_successes_.load(), 0);

    // Concurrent/intervening allocation MUST receive a distinct VA.
    void* addr2 = nullptr;
    ASSERT_TRUE(transport.allocateLocalMemory(&addr2, 4096, alloc_opts).ok());
    ASSERT_NE(addr2, nullptr);
    EXPECT_NE(addr2, addr1);
    std::memset(addr2, 0x5A, 4096);

    // Retrying freeLocalMemory(addr1) frees ONLY addr1's export and releases
    // addr1's reserved VA, leaving addr2 intact and usable.
    ASSERT_TRUE(transport.freeLocalMemory(addr1, 4096).ok());
    EXPECT_EQ(adapter->va_release_successes_.load(), 1);
    EXPECT_EQ(adapter->unexport_successes_.load(), 1);

    const auto* bytes2 = static_cast<const uint8_t*>(addr2);
    for (size_t i = 0; i < 4096; ++i) {
        ASSERT_EQ(bytes2[i], 0x5A);
    }

    ASSERT_TRUE(transport.freeLocalMemory(addr2, 4096).ok());
    EXPECT_EQ(adapter->unexport_successes_.load(), 2);
    EXPECT_EQ(adapter->va_release_successes_.load(), 2);
    ASSERT_TRUE(transport.uninstall().ok());
}

TEST(UbMemTransportTest, InstallFailsWhenNoControllerAvailable) {
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([](SegmentDesc& seg) {
                        seg.name = "ubmem_no_ctrl_seg";
                        seg.machine_id = "ubmem_no_ctrl_machine";
                        seg.type = SegmentType::Memory;
                        return Status::OK();
                    })
                    .ok());

    auto adapter =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    adapter->fail_resolve_controller_ = true;

    UbMemTransport transport(adapter);
    std::string seg_name = "ubmem_no_ctrl_seg";
    auto s = transport.install(seg_name, metadata, nullptr,
                               makeEnabledUbMemConfig(4096));
    EXPECT_TRUE(s.IsDeviceNotFound()) << s.ToString();

    auto local_seg = metadata->segmentManager().getLocal();
    EXPECT_EQ(local_seg->getMemory().getTransportAttrs(TransportType::UBMEM),
              nullptr);
}

TEST(UbMemRemoteCacheTest,
     ReleasePeerDrainsInFlightResolveAndBlocksConcurrentRetryWindow) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;

    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());

    ObmmExportResult exp1, exp2;
    void* ptr1 = nullptr;
    void* ptr2 = nullptr;
    auto desc1 = makePublishedBuffer(*provider, params, 0x745000000000ULL, 8192,
                                     0, 8192, 1, kGlobalReadWrite, exp1, ptr1);
    auto desc2 = makePublishedBuffer(*provider, params, 0x746000000000ULL, 8192,
                                     0, 8192, 2, kGlobalReadWrite, exp2, ptr2);

    UbMemRemoteCache cache(consumer, params);

    // 1. R1: Pause an already-admitted resolveBuffer inside importMemory while
    // releasePeer(90) starts. releasePeer must wait for the in-flight resolve,
    // reject a new concurrent resolve, and leave zero active/pending imports.
    {
        std::promise<void> import_entered;
        std::promise<void> import_resume;
        auto resume_fut = import_resume.get_future().share();
        {
            std::lock_guard<std::mutex> lk(consumer->obs_mu_);
            consumer->on_import_hook_ = [&]() {
                import_entered.set_value();
                resume_fut.wait();
            };
        }

        Status late_resolve_status = Status::OK();
        std::thread inflight_resolver([&] {
            ResolvedTarget t;
            late_resolve_status =
                cache.resolveBuffer(90, desc1, desc1.addr, 4096, Request::READ,
                                    t);
        });
        import_entered.get_future().wait();

        std::atomic<bool> release_done{false};
        Status release_status = Status::InternalError("unset");
        std::thread closer([&] {
            release_status = cache.releasePeer(90);
            release_done.store(true, std::memory_order_release);
        });

        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        EXPECT_FALSE(release_done.load(std::memory_order_acquire));

        // New resolve for closing handle 90 must be rejected immediately.
        ResolvedTarget rejected;
        EXPECT_TRUE(cache
                        .resolveBuffer(90, desc1, desc1.addr, 4096,
                                       Request::READ, rejected)
                        .IsInvalidArgument());

        import_resume.set_value();
        inflight_resolver.join();
        closer.join();
        {
            std::lock_guard<std::mutex> lk(consumer->obs_mu_);
            consumer->on_import_hook_ = nullptr;
        }
        EXPECT_TRUE(late_resolve_status.IsInvalidArgument())
            << late_resolve_status.ToString();
        EXPECT_TRUE(release_status.ok()) << release_status.ToString();
        EXPECT_EQ(consumer->import_successes_.load(),
                  consumer->unimport_successes_.load());
        EXPECT_FALSE(cache.hasPendingCleanup());
        cache.finishReleasePeer(90);
    }

    // 2. R2: Concurrent sweepRetired() retrying an EBUSY unimport must NOT
    // create a false-empty window where releasePeer(91) returns OK early.
    {
        {
            ResolvedTarget t;
            ASSERT_TRUE(cache
                            .resolveBuffer(91, desc2, desc2.addr, 4096,
                                           Request::READ, t)
                            .ok());
        }
        consumer->fail_unimport_.store(1);
        EXPECT_TRUE(cache.releasePeer(91).IsTooManyRequests());
        EXPECT_EQ(cache.failedUnimportCount(), 1u);

        std::promise<void> retry_entered;
        std::promise<void> retry_resume;
        auto resume_fut = retry_resume.get_future().share();
        {
            std::lock_guard<std::mutex> lk(consumer->obs_mu_);
            consumer->on_unimport_hook_ = [&](uint64_t) {
                retry_entered.set_value();
                resume_fut.wait();
            };
        }
        consumer->fail_unimport_.store(1);  // Retry inside sweep will still fail

        std::thread sweeper([&] { (void)cache.sweepRetired(); });
        retry_entered.get_future().wait();

        std::atomic<bool> rel_done{false};
        Status rel_status = Status::OK();
        std::thread closer([&] {
            rel_status = cache.releasePeer(91);
            rel_done.store(true, std::memory_order_release);
        });

        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        EXPECT_FALSE(rel_done.load(std::memory_order_acquire));

        retry_resume.set_value();
        sweeper.join();
        closer.join();
        {
            std::lock_guard<std::mutex> lk(consumer->obs_mu_);
            consumer->on_unimport_hook_ = nullptr;
        }
        EXPECT_TRUE(rel_status.IsTooManyRequests()) << rel_status.ToString();
        EXPECT_EQ(cache.failedUnimportCount(), 1u);

        ASSERT_TRUE(cache.releasePeer(91).ok());
        cache.finishReleasePeer(91);
        EXPECT_EQ(cache.failedUnimportCount(), 0u);
    }

    ASSERT_TRUE(provider->unmapDevice(ptr1, 8192).ok());
    ASSERT_TRUE(provider->unexportMemory(exp1.mem_id, 0).ok());
    ASSERT_TRUE(provider->unmapDevice(ptr2, 8192).ok());
    ASSERT_TRUE(provider->unexportMemory(exp2.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest,
     OverlappingPaBlockedWhileRetryPendingAndSharedHandlesDetachIndependently) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;

    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());

    ObmmExportResult exp;
    void* ptr = nullptr;
    auto desc = makePublishedBuffer(*provider, params, 0x747000000000ULL, 8192,
                                    0, 8192, 1, kGlobalReadWrite, exp, ptr);

    UbMemRemoteCache cache(consumer, params);

    // 1. Multi-handle shared physical mapping: h1=92 and h2=93 share one
    // import. Releasing h2 detaches h2 cleanly while h1 keeps it live.
    {
        ResolvedTarget pin_h1;
        ASSERT_TRUE(
            cache.resolveBuffer(92, desc, desc.addr, 4096, Request::READ,
                                pin_h1)
                .ok());
        {
            ResolvedTarget pin_h2;
            ASSERT_TRUE(cache
                            .resolveBuffer(93, desc, desc.addr, 4096,
                                           Request::READ, pin_h2)
                            .ok());
        }
        EXPECT_EQ(consumer->import_successes_.load(), 1);
        ASSERT_TRUE(cache.releasePeer(93).ok());
        cache.finishReleasePeer(93);
        EXPECT_EQ(consumer->unimport_successes_.load(), 0);

        // h1 still holds pin -> releasePeer(92) returns TooManyRequests.
        EXPECT_TRUE(cache.releasePeer(92).IsTooManyRequests());
        consumer->fail_unimport_.store(1);
    }
    // Pin dropped -> unimport failed EBUSY -> kRetryPending on PA range.
    EXPECT_EQ(cache.failedUnimportCount(), 1u);

    // 2. Overlapping PA re-import on another peer handle (94) must be blocked
    // while prior cleanup stays EBUSY / kRetryPending (prevents native EEXIST).
    {
        consumer->fail_unimport_.store(1);
        ResolvedTarget blocked;
        EXPECT_TRUE(cache
                        .resolveBuffer(94, desc, desc.addr, 4096, Request::READ,
                                       blocked)
                        .IsTooManyRequests());
        EXPECT_EQ(consumer->import_successes_.load(), 1);
    }

    // Drain retry via releasePeer(92) -> overlapping re-import on 94 succeeds.
    ASSERT_TRUE(cache.releasePeer(92).ok());
    cache.finishReleasePeer(92);
    EXPECT_EQ(consumer->unimport_successes_.load(), 1);
    {
        ResolvedTarget ok_reimport;
        ASSERT_TRUE(cache
                        .resolveBuffer(94, desc, desc.addr, 4096, Request::READ,
                                       ok_reimport)
                        .ok());
        EXPECT_EQ(consumer->import_successes_.load(), 2);
    }

    ASSERT_TRUE(cache.clear().ok());
    ASSERT_TRUE(provider->unmapDevice(ptr, 8192).ok());
    ASSERT_TRUE(provider->unexportMemory(exp.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest, LastPinIsAttributedToItsHandleAfterCacheEviction) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;
    params.max_imported_mappings_per_peer = 1;
    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer = std::make_shared<FailOnceObmmAdapter>(
        mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());
    ObmmExportResult x, y;
    void *px = nullptr, *py = nullptr;
    auto first = makePublishedBuffer(*provider, params, 0x74A000000000ULL, 4096,
                                     0, 4096, 1, kGlobalReadWrite, x, px);
    auto second =
        makePublishedBuffer(*provider, params, 0x74A000010000ULL, 4096, 0, 4096,
                            2, kGlobalReadWrite, y, py);
    UbMemRemoteCache cache(consumer, params);
    ResolvedTarget a, b, other;
    ASSERT_TRUE(
        cache.resolveBuffer(71, first, first.addr, 8, Request::READ, a).ok());
    ASSERT_TRUE(
        cache.resolveBuffer(72, first, first.addr, 8, Request::READ, b).ok());
    ASSERT_TRUE(
        cache.resolveBuffer(72, second, second.addr, 8, Request::READ, other)
            .ok());
    EXPECT_TRUE(cache.releasePeer(71).IsTooManyRequests());
    a.pin.reset();
    EXPECT_TRUE(cache.releasePeer(71).ok());
    EXPECT_EQ(consumer->unimport_successes_.load(), 0);
    EXPECT_TRUE(cache.releasePeer(72).IsTooManyRequests());
    b.pin.reset();
    other.pin.reset();
    EXPECT_TRUE(cache.releasePeer(72).ok());
    EXPECT_EQ(consumer->unimport_successes_.load(), 2);
    ASSERT_TRUE(provider->unmapDevice(px, 4096).ok());
    ASSERT_TRUE(provider->unexportMemory(x.mem_id, 0).ok());
    ASSERT_TRUE(provider->unmapDevice(py, 4096).ok());
    ASSERT_TRUE(provider->unexportMemory(y.mem_id, 0).ok());
}

// The real driver can return the same mem_id for a different PA immediately
// after successful native unimport, before the first caller sees its return.
TEST(UbMemRemoteCacheTest, OldCleanupCannotEraseRecycledMemId) {
    class RecyclingAdapter final : public FailOnceObmmAdapter {
       public:
        using FailOnceObmmAdapter::FailOnceObmmAdapter;
        Status importMemory(const ObmmMemDesc& desc, unsigned long flags,
                            int dist, int& numa, uint64_t& id) override {
            uint64_t native_id = kObmmInvalidMemId;
            CHECK_STATUS(FailOnceObmmAdapter::importMemory(desc, flags, dist,
                                                           numa, native_id));
            backing_id.store(native_id);
            id = 7;
            return Status::OK();
        }
        Status mapDevice(uint64_t, size_t size, bool cacheable,
                         void*& address) override {
            return FailOnceObmmAdapter::mapDevice(backing_id.load(), size,
                                                  cacheable, address);
        }
        Status unimportMemory(uint64_t, unsigned long flags) override {
            auto result =
                FailOnceObmmAdapter::unimportMemory(backing_id.load(), flags);
            if (result.ok() && pause_first.exchange(false)) {
                old_released.set_value();
                resume.get_future().wait();
            }
            return result;
        }
        std::atomic<uint64_t> backing_id{kObmmInvalidMemId};
        std::atomic<bool> pause_first{true};
        std::promise<void> old_released, resume;
    };

    UbMemParams params;
    params.export_granularity_bytes = 4096;
    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer =
        std::make_shared<RecyclingAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());
    ObmmExportResult x, y;
    void *px = nullptr, *py = nullptr;
    auto old = makePublishedBuffer(*provider, params, 0x74E000000000ULL, 4096,
                                   0, 4096, 1, kGlobalReadWrite, x, px);
    auto current =
        makePublishedBuffer(*provider, params, 0x74E000010000ULL, 4096, 0, 4096,
                            2, kGlobalReadWrite, y, py);
    UbMemRemoteCache cache(consumer, params);
    ResolvedTarget pin;
    ASSERT_TRUE(
        cache.resolveBuffer(81, old, old.addr, 8, Request::READ, pin).ok());
    pin.pin.reset();
    auto released = consumer->old_released.get_future();
    auto close =
        std::async(std::launch::async, [&] { return cache.releasePeer(81); });
    if (released.wait_for(std::chrono::seconds(5)) !=
        std::future_status::ready) {
        consumer->resume.set_value();
        (void)close.get();
        FAIL() << "First native cleanup did not reach the completion hook";
    }
    auto imported =
        cache.resolveBuffer(82, current, current.addr, 8, Request::READ, pin);
    consumer->resume.set_value();
    ASSERT_TRUE(close.get().ok());
    ASSERT_TRUE(imported.ok());
    EXPECT_TRUE(cache.releasePeer(82).IsTooManyRequests());
    consumer->fail_unimport_.store(2);
    pin.pin.reset();
    EXPECT_TRUE(cache.releasePeer(82).IsTooManyRequests());
    EXPECT_TRUE(cache.releasePeer(82).ok());
    EXPECT_EQ(consumer->unimport_successes_.load(), 2);
    ASSERT_TRUE(provider->unmapDevice(px, 4096).ok());
    ASSERT_TRUE(provider->unexportMemory(x.mem_id, 0).ok());
    ASSERT_TRUE(provider->unmapDevice(py, 4096).ok());
    ASSERT_TRUE(provider->unexportMemory(y.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest, FailedMapAllocationRollsBackNativeImport) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;
    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer = std::make_shared<FailOnceObmmAdapter>(
        mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());
    ObmmExportResult exp;
    void* ptr = nullptr;
    auto desc = makePublishedBuffer(*provider, params, 0x74B000000000ULL, 4096,
                                    0, 4096, 1, kGlobalReadWrite, exp, ptr);
    UbMemRemoteCache cache(consumer, params);
    ResolvedTarget out;
    consumer->throw_map_alloc_.store(1);
    EXPECT_TRUE(cache.resolveBuffer(73, desc, desc.addr, 8, Request::READ, out)
                    .IsInternalError());
    EXPECT_EQ(consumer->unimport_successes_.load(), 1);
    EXPECT_TRUE(cache.releasePeer(73).ok());
    ASSERT_TRUE(provider->unmapDevice(ptr, 4096).ok());
    ASSERT_TRUE(provider->unexportMemory(exp.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest, AbandonedImportRetriedBeforeSamePaCanBeImported) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;
    auto provider = mock::createLoopbackObmmAdapter();
    auto old = std::make_shared<FailOnceObmmAdapter>(
        mock::createLoopbackObmmAdapter());
    auto current = std::make_shared<FailOnceObmmAdapter>(
        mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(old->initialize(params).ok());
    ASSERT_TRUE(current->initialize(params).ok());
    ObmmExportResult exp;
    void* ptr = nullptr;
    auto desc = makePublishedBuffer(*provider, params, 0x74C000000000ULL, 4096,
                                    0, 4096, 1, kGlobalReadWrite, exp, ptr);
    {
        UbMemRemoteCache cache(old, params);
        ResolvedTarget out;
        ASSERT_TRUE(
            cache.resolveBuffer(74, desc, desc.addr, 8, Request::READ, out)
                .ok());
        old->fail_unimport_.store(8);
    }
    UbMemRemoteCache next(current, params);
    ResolvedTarget pin;
    EXPECT_TRUE(next.resolveBuffer(75, desc, desc.addr, 8, Request::READ, pin)
                    .IsTooManyRequests());
    EXPECT_EQ(current->import_successes_.load(), 0);
    old->fail_unimport_.store(0);
    ASSERT_TRUE(
        next.resolveBuffer(75, desc, desc.addr, 8, Request::READ, pin).ok());
    EXPECT_EQ(old->unimport_successes_.load(), 1);
    pin.pin.reset();
    ASSERT_TRUE(next.clear().ok());
    ASSERT_TRUE(provider->unmapDevice(ptr, 4096).ok());
    ASSERT_TRUE(provider->unexportMemory(exp.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest,
     TerminalUnimportErrorSurvivesCloseAndCacheDestruction) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;
    // Quarantine is intentionally process-wide. Give this fixture its own
    // consumer PA window so other tests can reuse their mock pool addresses.
    params.has_import_pa_offset = true;
    params.import_pa_offset = 1LL << 42;
    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer = std::make_shared<FailOnceObmmAdapter>(
        mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());
    ObmmExportResult exp;
    void* ptr = nullptr;
    auto desc = makePublishedBuffer(*provider, params, 0x74D000000000ULL, 4096,
                                    0, 4096, 1, kGlobalReadWrite, exp, ptr);
    ObmmExportResult other_exp;
    void* other_ptr = nullptr;
    auto other =
        makePublishedBuffer(*provider, params, 0x74D000010000ULL, 4096, 0, 4096,
                            2, kGlobalReadWrite, other_exp, other_ptr);
    UbMemRemoteCache next(consumer, params);
    {
        UbMemRemoteCache cache(consumer, params);
        ResolvedTarget out;
        ASSERT_TRUE(
            cache.resolveBuffer(76, desc, desc.addr, 8, Request::READ, out)
                .ok());
        out.pin.reset();
        consumer->fail_unimport_terminal_.store(1);
        EXPECT_TRUE(cache.releasePeer(76).IsInternalError());
        EXPECT_TRUE(cache.releasePeer(76).IsInternalError());
        EXPECT_TRUE(cache.clear().IsInternalError());
        EXPECT_TRUE(cache.hasPendingCleanup());
        EXPECT_TRUE(
            cache.resolveBuffer(76, other, other.addr, 8, Request::READ, out)
                .IsInvalidArgument());
        EXPECT_TRUE(
            cache.resolveBuffer(77, desc, desc.addr, 8, Request::READ, out)
                .IsInternalError());
        EXPECT_TRUE(
            next.resolveBuffer(78, desc, desc.addr, 8, Request::READ, out)
                .IsInternalError());
    }
    ResolvedTarget out;
    EXPECT_TRUE(next.resolveBuffer(78, desc, desc.addr, 8, Request::READ, out)
                    .IsInternalError());
    EXPECT_EQ(consumer->import_successes_.load(), 1);
    ASSERT_TRUE(
        next.resolveBuffer(77, other, other.addr, 8, Request::READ, out).ok());
    out.pin.reset();
    ASSERT_TRUE(next.releasePeer(77).ok());
    ASSERT_TRUE(provider->unmapDevice(other_ptr, 4096).ok());
    ASSERT_TRUE(provider->unexportMemory(other_exp.mem_id, 0).ok());
    ASSERT_TRUE(provider->unmapDevice(ptr, 4096).ok());
    ASSERT_TRUE(provider->unexportMemory(exp.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest, TerminalUnmapRemainsAttachedToItsClosingHandle) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;
    params.has_import_pa_offset = true;
    params.import_pa_offset = 2LL << 42;
    auto provider = mock::createLoopbackObmmAdapter();
    auto backing = mock::createLoopbackObmmAdapter();
    auto consumer = std::make_shared<FailOnceObmmAdapter>(backing);
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());
    ObmmExportResult exp;
    void* ptr = nullptr;
    auto desc = makePublishedBuffer(*provider, params, 0x74F000000000ULL, 4096,
                                    0, 4096, 1, kGlobalReadWrite, exp, ptr);
    UbMemRemoteCache cache(consumer, params);
    ResolvedTarget out;
    ASSERT_TRUE(
        cache.resolveBuffer(79, desc, desc.addr, 8, Request::READ, out).ok());
    void* native_address = out.pin->mappedAddr();
    auto native_id = out.pin->memId();
    out.pin.reset();
    consumer->fail_unmap_terminal_.store(1);
    EXPECT_TRUE(cache.releasePeer(79).IsInvalidArgument());
    EXPECT_TRUE(cache.releasePeer(79).IsInvalidArgument());
    EXPECT_TRUE(cache.sweepRetired().IsInvalidArgument());
    EXPECT_TRUE(cache.clear().IsInvalidArgument());
    EXPECT_EQ(consumer->unimport_successes_.load(), 0);

    // Dispose of the deliberately quarantined synthetic native objects.
    EXPECT_TRUE(backing->unmapDevice(native_address, 4096).ok());
    EXPECT_TRUE(backing->unimportMemory(native_id, 0).ok());
    EXPECT_TRUE(provider->unmapDevice(ptr, 4096).ok());
    EXPECT_TRUE(provider->unexportMemory(exp.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest, RemoteUnmapFailureSkipsUnimportUntilRetrySucceeds) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;

    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());

    ObmmExportResult exp;
    void* ptr = nullptr;
    auto desc = makePublishedBuffer(*provider, params, 0x748000000000ULL, 8192,
                                    0, 8192, 1, kGlobalReadWrite, exp, ptr);

    UbMemRemoteCache cache(consumer, params);
    {
        ResolvedTarget t;
        ASSERT_TRUE(
            cache.resolveBuffer(95, desc, desc.addr, 4096, Request::READ, t)
                .ok());
    }

    // Fail unmapDevice once: ~ImportedMapping MUST NOT call unimportMemory
    // while mapped, and must retain the record in kRetryPending.
    consumer->fail_unmap_.store(1);
    EXPECT_TRUE(cache.releasePeer(95).IsTooManyRequests());
    EXPECT_EQ(consumer->unmap_successes_.load(), 0);
    EXPECT_EQ(consumer->unimport_successes_.load(), 0);
    EXPECT_TRUE(cache.hasPendingCleanup());

    // Retry unmaps first and then unimports cleanly.
    ASSERT_TRUE(cache.releasePeer(95).ok());
    cache.finishReleasePeer(95);
    EXPECT_EQ(consumer->unmap_successes_.load(), 1);
    EXPECT_EQ(consumer->unimport_successes_.load(), 1);
    EXPECT_FALSE(cache.hasPendingCleanup());

    ASSERT_TRUE(provider->unmapDevice(ptr, 8192).ok());
    ASSERT_TRUE(provider->unexportMemory(exp.mem_id, 0).ok());
}

TEST(UbMemRemoteCacheTest,
     ResolveBufferRejectsContradictoryBaseAndOffsetMetadata) {
    UbMemParams params;
    params.export_granularity_bytes = 4096;

    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());

    ObmmExportResult exp;
    void* ptr = nullptr;
    auto desc = makePublishedBuffer(*provider, params, 0x749000000000ULL, 8192,
                                    4096, 4096, 1, kGlobalReadWrite, exp, ptr);
    // Corrupt desc.addr so base_addr + mapping_offset != desc.addr.
    desc.addr += 4096;

    UbMemRemoteCache cache(consumer, params);
    ResolvedTarget target;
    EXPECT_TRUE(
        cache.resolveBuffer(96, desc, desc.addr, 4096, Request::READ, target)
            .IsNeedsRefreshCache());
    EXPECT_EQ(consumer->import_successes_.load(), 0);

    ASSERT_TRUE(provider->unmapDevice(ptr, 8192).ok());
    ASSERT_TRUE(provider->unexportMemory(exp.mem_id, 0).ok());
}

TEST(UbMemCopyWorkersTest,
     SyncBypassesAsyncQuotaAndHandlesSliceAllocAndThreadFailures) {
    // 1. Sync inline execution does not consume max_pending_tasks async quota.
    {
        UbMemParams params;
        params.worker_count = 1;
        params.async_threshold_bytes = 8192;
        params.slice_size_bytes = 8192;
        params.max_pending_tasks = 1;
        params.use_accel = true;

        auto adapter = std::make_shared<FailOnceObmmAdapter>(
            mock::createLoopbackObmmAdapter());
        adapter->force_accel_ = true;
        ASSERT_TRUE(adapter->initialize(params).ok());

        UbMemCopyWorkers workers(adapter, params);
        ASSERT_TRUE(workers.start().ok());

        std::promise<void> async_entered;
        std::promise<void> async_resume;
        auto resume_fut = async_resume.get_future().share();
        std::atomic<bool> hooked{false};
        {
            std::lock_guard<std::mutex> lk(adapter->obs_mu_);
            adapter->on_accel_hook_ = [&]() {
                if (!hooked.exchange(true)) {
                    async_entered.set_value();
                    resume_fut.wait();
                }
            };
        }

        std::vector<uint8_t> big_src(8192, 0xA1);
        std::vector<uint8_t> big_dst(8192, 0x00);
        auto async_task = std::make_shared<UbMemTask>();
        async_task->request.opcode = Request::WRITE;
        async_task->request.target_id = 1;
        async_task->request.source = big_src.data();
        async_task->request.length = big_src.size();
        async_task->target.remote_va = big_dst.data();
        ASSERT_TRUE(workers.submitTasks({async_task}).ok());
        async_entered.get_future().wait();

        // Async quota (1) is now full -> a second async task is rejected.
        auto extra_async = std::make_shared<UbMemTask>();
        extra_async->request.opcode = Request::WRITE;
        extra_async->request.target_id = 1;
        extra_async->request.source = big_src.data();
        extra_async->request.length = big_src.size();
        extra_async->target.remote_va = big_dst.data();
        EXPECT_TRUE(workers.submitTasks({extra_async}).IsTooManyRequests());

        // A small sync task MUST STILL execute inline without hitting
        // TooManyRequests!
        std::vector<uint8_t> sm_src(256, 0xB2);
        std::vector<uint8_t> sm_dst(256, 0x00);
        auto sync_task = std::make_shared<UbMemTask>();
        sync_task->request.opcode = Request::WRITE;
        sync_task->request.target_id = LOCAL_SEGMENT_ID;
        sync_task->request.source = sm_src.data();
        sync_task->request.length = sm_src.size();
        sync_task->target.remote_va = sm_dst.data();
        ASSERT_TRUE(workers.submitTasks({sync_task}).ok());
        EXPECT_EQ(sync_task->status.load(std::memory_order_acquire),
                  TransferStatusEnum::COMPLETED);
        EXPECT_EQ(sm_dst, sm_src);

        async_resume.set_value();
        ASSERT_TRUE(workers.quiesce().ok());
        EXPECT_EQ(big_dst, big_src);
        workers.stop();
    }

    // 2. Mid-batch std::bad_alloc during slice enqueue rolls back cleanly and
    // leaves quiesce() unblocked.
    {
        UbMemParams params;
        params.worker_count = 2;
        params.async_threshold_bytes = 4096;
        params.slice_size_bytes = 4096;
        params.max_pending_tasks = 2;

        auto adapter = std::make_shared<FailOnceObmmAdapter>(
            mock::createLoopbackObmmAdapter());
        ASSERT_TRUE(adapter->initialize(params).ok());

        UbMemCopyWorkers workers(adapter, params);
        ASSERT_TRUE(workers.start().ok());
        workers.setSliceAllocHookForTest([](size_t slice_idx) {
            if (slice_idx == 2) throw std::bad_alloc();
        });

        std::vector<uint8_t> src(16384, 0x44);
        std::vector<uint8_t> dst(16384, 0x00);
        auto bad_task = std::make_shared<UbMemTask>();
        bad_task->request.opcode = Request::WRITE;
        bad_task->request.source = src.data();
        bad_task->request.length = src.size();
        bad_task->target.remote_va = dst.data();
        EXPECT_TRUE(workers.submitTasks({bad_task}).IsInternalError());
        EXPECT_EQ(dst[0], 0x00);

        workers.setSliceAllocHookForTest({});
        auto ok_task = std::make_shared<UbMemTask>();
        ok_task->request.opcode = Request::WRITE;
        ok_task->request.source = src.data();
        ok_task->request.length = src.size();
        ok_task->target.remote_va = dst.data();
        ASSERT_TRUE(workers.submitTasks({ok_task}).ok());
        ASSERT_TRUE(workers.quiesce().ok());
        EXPECT_EQ(dst, src);
        workers.stop();
    }

    // 3. Partial worker thread spawn failure returns InternalError and joins
    // already-created threads cleanly.
    {
        UbMemParams params;
        params.worker_count = 3;
        auto adapter = std::make_shared<FailOnceObmmAdapter>(
            mock::createLoopbackObmmAdapter());
        ASSERT_TRUE(adapter->initialize(params).ok());

        UbMemCopyWorkers workers(adapter, params);
        std::atomic<int> spawn_attempts{0};
        workers.setThreadFactoryForTest(
            [&](std::function<void()> fn) -> std::thread {
                if (spawn_attempts.fetch_add(1) == 1) {
                    throw std::system_error(
                        std::make_error_code(
                            std::errc::resource_unavailable_try_again),
                        "injected thread spawn failure");
                }
                return std::thread(std::move(fn));
            });
        EXPECT_TRUE(workers.start().IsInternalError());
        workers.stop();
    }
}

TEST(UbMemTransportTest,
     AllocateLocalMemoryRejectsMockReusedVaWithoutOverwritingBusyEntry) {
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([](SegmentDesc& seg) {
                        seg.name = "ubmem_va_collision_seg";
                        seg.machine_id = "ubmem_va_collision_machine";
                        seg.type = SegmentType::Memory;
                        return Status::OK();
                    })
                    .ok());

    auto adapter =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    UbMemTransport transport(adapter);
    std::string seg_name = "ubmem_va_collision_seg";
    ASSERT_TRUE(
        transport
            .install(seg_name, metadata, nullptr, makeEnabledUbMemConfig(4096))
            .ok());

    MemoryOptions alloc_opts;
    alloc_opts.location = "cpu:0";
    void* addr1 = nullptr;
    ASSERT_TRUE(transport.allocateLocalMemory(&addr1, 4096, alloc_opts).ok());

    // Put addr1 into EBUSY retry state.
    adapter->fail_unexport_.store(1);
    EXPECT_TRUE(transport.freeLocalMemory(addr1, 4096).IsTooManyRequests());

    // Simulate a mock/driver returning the same VA while addr1 is still tracked.
    // allocateLocalMemory MUST NOT overwrite addr1's entry and must roll back
    // the new export cleanly.
    adapter->force_next_map_addr_.store(addr1, std::memory_order_release);
    void* addr2 = nullptr;
    EXPECT_TRUE(
        transport.allocateLocalMemory(&addr2, 4096, alloc_opts).IsInternalError());
    EXPECT_EQ(addr2, nullptr);
    EXPECT_EQ(adapter->unexport_successes_.load(), 1);

    // Retrying freeLocalMemory(addr1) still unexports addr1's original mem_id.
    ASSERT_TRUE(transport.freeLocalMemory(addr1, 4096).ok());
    EXPECT_EQ(adapter->unexport_successes_.load(), 2);
    ASSERT_TRUE(transport.uninstall().ok());
}

TEST(UbMemTransportTest, UserAddrFailedExportRetainsOnlyUncertainRanges) {
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    auto adapter = std::make_shared<FailOnceObmmAdapter>(
        mock::createLoopbackObmmAdapter());
    UbMemTransport transport(adapter);
    std::string name = "useraddr_failed_publish";
    auto conf = makeEnabledUbMemConfig(4096);
    conf->set("transports/ubmem/enable_useraddr_export", true);
    ASSERT_TRUE(transport.install(name, metadata, nullptr, conf).ok());
    alignas(4096) static char pages[4096];
    BufferDesc buffer{};
    buffer.addr = reinterpret_cast<uint64_t>(pages);
    buffer.length = sizeof(pages);
    buffer.location = "cpu:0";
    MemoryOptions opts;
    opts.type = TransportType::UBMEM;
    auto& guard = ProcessUserAddrGuard::instance();

    adapter->fail_export_useraddr_ = 1;
    EXPECT_FALSE(transport.addMemoryBuffer(buffer, opts).ok());
    EXPECT_FALSE(guard.overlapsUserAddr(buffer.addr, buffer.length));
    adapter->uncertain_export_useraddr_ = 1;
    EXPECT_FALSE(transport.addMemoryBuffer(buffer, opts).ok());
    EXPECT_TRUE(guard.isPoisonedUserAddr(buffer.addr, buffer.length));
    EXPECT_EQ(guard.tryAcquireNonUbmemIo(1, buffer.addr, buffer.length), 0u);
}

TEST(UbMemTransportTest, NextWarmupReapsBusyExportAfterTransportDestruction) {
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    auto adapter = std::make_shared<FailOnceObmmAdapter>(
        mock::createLoopbackObmmAdapter());
    alignas(4096) char pages[4096];
    const auto addr = reinterpret_cast<uint64_t>(pages);
    {
        UbMemTransport transport(adapter);
        std::string name = "useraddr_abandoned";
        auto conf = makeEnabledUbMemConfig(4096);
        conf->set("transports/ubmem/enable_useraddr_export", true);
        ASSERT_TRUE(transport.install(name, metadata, nullptr, conf).ok());
        BufferDesc buffer{};
        buffer.addr = addr;
        buffer.length = sizeof(pages);
        buffer.location = "cpu:0";
        MemoryOptions opts;
        opts.type = TransportType::UBMEM;
        ASSERT_TRUE(transport.addMemoryBuffer(buffer, opts).ok());
        adapter->fail_unexport_ = 4;
    }
    auto& guard = ProcessUserAddrGuard::instance();
    EXPECT_EQ(guard.tryBeginWarmup(addr, sizeof(pages)), 0u);
    adapter->fail_unexport_ = 0;
    auto token = guard.tryBeginWarmup(addr, sizeof(pages));
    EXPECT_NE(token, 0u);
    EXPECT_EQ(adapter->unexport_successes_.load(), 1);
    guard.endWarmup(token);
}

TEST(UbMemTransportTest, UserAddrBatchRollbackBusyRetainsGuardUntilQuiesce) {
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([](SegmentDesc& seg) {
                        seg.name = "ubmem_stranded_ua_seg";
                        seg.machine_id = "ubmem_stranded_ua_machine";
                        seg.type = SegmentType::Memory;
                        return Status::OK();
                    })
                    .ok());

    auto adapter =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    UbMemTransport transport(adapter);
    std::string seg_name = "ubmem_stranded_ua_seg";
    auto conf = makeEnabledUbMemConfig(4096);
    conf->set("transports/ubmem/enable_useraddr_export", true);
    ASSERT_TRUE(transport.install(seg_name, metadata, nullptr, conf).ok());

    alignas(4096) uint8_t aligned_buf1[8192]{};
    alignas(4096) uint8_t aligned_buf2[8192]{};
    const uint64_t addr1 = reinterpret_cast<uint64_t>(aligned_buf1);

    // Entry 0 exports via obmm_export_useraddr; entry 1 is unaligned so batch
    // rolls back entry 0. Inject EBUSY on rollback unexportMemory!
    adapter->fail_unexport_.store(1);
    std::vector<BufferDesc> batch(2);
    batch[0].addr = addr1;
    batch[0].length = sizeof(aligned_buf1);
    batch[0].location = "cpu:0";
    batch[1].addr = reinterpret_cast<uint64_t>(aligned_buf2 + 64);
    batch[1].length = 4096;
    batch[1].location = "cpu:0";
    MemoryOptions opts;
    opts.type = TransportType::UBMEM;
    EXPECT_TRUE(transport.addMemoryBuffer(batch, opts).IsInvalidArgument());

    // ProcessUserAddrGuard MUST stay active until native unexport completes.
    EXPECT_TRUE(ProcessUserAddrGuard::instance().overlapsUserAddr(
        addr1, sizeof(aligned_buf1)));
    EXPECT_TRUE(transport.hasPendingCleanup());

    // quiesce() drains stranded_useraddr_unexports_ and releases the guard.
    ASSERT_TRUE(transport.quiesce().ok());
    EXPECT_FALSE(ProcessUserAddrGuard::instance().overlapsUserAddr(
        addr1, sizeof(aligned_buf1)));
    EXPECT_FALSE(transport.hasPendingCleanup());
    ASSERT_TRUE(transport.uninstall().ok());
}

TEST(UbMemTransportTest,
     UninstallRetainsStateAcrossUnmapAndUnexportBusyAndEnoentRemoveIsOk) {
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([](SegmentDesc& seg) {
                        seg.name = "ubmem_uninstall_retry_seg";
                        seg.machine_id = "ubmem_uninstall_retry_machine";
                        seg.type = SegmentType::Memory;
                        return Status::OK();
                    })
                    .ok());

    auto adapter =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    UbMemTransport transport(adapter);
    std::string seg_name = "ubmem_uninstall_retry_seg";
    auto conf = makeEnabledUbMemConfig(4096);
    conf->set("transports/ubmem/enable_useraddr_export", true);
    ASSERT_TRUE(transport.install(seg_name, metadata, nullptr, conf).ok());

    // 1. removeMemoryBuffer with ENOENT treats already-destroyed kernel object
    // as idempotent OK and removes UBMEM tag + guard token.
    alignas(4096) uint8_t ext_buf[4096]{};
    BufferDesc ext{};
    ext.addr = reinterpret_cast<uint64_t>(ext_buf);
    ext.length = sizeof(ext_buf);
    ext.location = "cpu:0";
    MemoryOptions ua_opts;
    ua_opts.type = TransportType::UBMEM;
    ASSERT_TRUE(transport.addMemoryBuffer(ext, ua_opts).ok());
    adapter->fail_unexport_enoent_.store(1);
    ASSERT_TRUE(transport.removeMemoryBuffer(ext).ok());
    EXPECT_TRUE(ext.transports.empty());
    EXPECT_TRUE(ext.transport_attrs.empty());
    EXPECT_FALSE(ProcessUserAddrGuard::instance().overlapsUserAddr(
        ext.addr, ext.length));

    // 2. Managed pool left allocated across uninstall():
    //    - 1st uninstall: unmapDeviceReserveVa fails -> must NOT call
    //      unexportMemory and must NOT shut down adapter.
    //    - 2nd uninstall: unmap succeeds, unexport returns EBUSY -> must keep
    //      adapter alive and return TooManyRequests.
    //    - 3rd uninstall: unexport succeeds -> releases VA, shuts down adapter,
    //      and returns OK.
    void* pool = nullptr;
    MemoryOptions alloc_opts;
    alloc_opts.location = "cpu:0";
    ASSERT_TRUE(transport.allocateLocalMemory(&pool, 4096, alloc_opts).ok());

    adapter->fail_unmap_reserve_.store(1);
    EXPECT_FALSE(transport.uninstall().ok());
    EXPECT_EQ(adapter->unexport_successes_.load(), 0);
    EXPECT_EQ(adapter->shutdown_calls_.load(), 0);
    EXPECT_TRUE(transport.hasPendingCleanup());

    adapter->fail_unexport_.store(1);
    EXPECT_TRUE(transport.uninstall().IsTooManyRequests());
    EXPECT_EQ(adapter->va_reserve_successes_.load(), 1);
    EXPECT_EQ(adapter->unexport_successes_.load(), 0);
    EXPECT_EQ(adapter->shutdown_calls_.load(), 0);
    EXPECT_TRUE(transport.hasPendingCleanup());

    ASSERT_TRUE(transport.uninstall().ok());
    EXPECT_EQ(adapter->unexport_successes_.load(), 1);
    EXPECT_EQ(adapter->va_release_successes_.load(), 1);
    EXPECT_EQ(adapter->shutdown_calls_.load(), 1);
    EXPECT_FALSE(transport.hasPendingCleanup());
}

TEST(UbMemTransportTest, ManagedFreeReportsOwnershipAndDrainsDetachedExports) {
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([](SegmentDesc& seg) {
                        seg.type = SegmentType::Memory;
                        return Status::OK();
                    })
                    .ok());

    auto adapter = std::make_shared<FailOnceObmmAdapter>(
        mock::createLoopbackObmmAdapter());
    UbMemTransport transport(adapter);
    std::string name = "managed_free_disposition";
    auto conf = makeEnabledUbMemConfig(4096);
    conf->set("transports/ubmem/local_cacheable", false);
    ASSERT_TRUE(transport.install(name, metadata, nullptr, conf).ok());
    MemoryOptions options;
    options.location = "cpu:0";
    void* ptr = nullptr;
    ASSERT_TRUE(transport.allocateLocalMemory(&ptr, 4096, options).ok());
    auto& guard = ProcessUserAddrGuard::instance();
    const auto base = reinterpret_cast<uint64_t>(ptr);
    EXPECT_TRUE(guard.overlapsManagedNc(base, 4096));

    bool consumed = true;
    adapter->fail_unmap_reserve_.store(1);
    EXPECT_FALSE(transport.freeManagedMemory(ptr, consumed).ok());
    EXPECT_FALSE(consumed);
    EXPECT_TRUE(guard.overlapsManagedNc(base, 4096));

    adapter->skip_reservation_.store(1);
    adapter->fail_unexport_.store(1);
    EXPECT_TRUE(transport.freeManagedMemory(ptr, consumed).IsTooManyRequests());
    EXPECT_TRUE(consumed);
    EXPECT_FALSE(guard.overlapsManagedNc(base, 4096));
    EXPECT_EQ(adapter->unexport_successes_.load(), 0);
    ASSERT_TRUE(transport.quiesce().ok());
    EXPECT_EQ(adapter->unexport_successes_.load(), 1);
    EXPECT_EQ(adapter->va_release_successes_.load(), 0);
}

TEST(UbMemTransportTest,
     AbandonedManagedVaReleaseRetriesWithoutSecondUnexport) {
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([](SegmentDesc& seg) {
                        seg.type = SegmentType::Memory;
                        return Status::OK();
                    })
                    .ok());
    auto adapter = std::make_shared<FailOnceObmmAdapter>(
        mock::createLoopbackObmmAdapter());
    auto conf = makeEnabledUbMemConfig(4096);
    std::string name = "managed_abandoned_va";
    {
        UbMemTransport transport(adapter);
        ASSERT_TRUE(transport.install(name, metadata, nullptr, conf).ok());
        MemoryOptions options;
        options.location = "cpu:0";
        void* ptr = nullptr;
        ASSERT_TRUE(transport.allocateLocalMemory(&ptr, 4096, options).ok());
        adapter->fail_va_release_.store(2);
        bool consumed = true;
        EXPECT_FALSE(transport.freeManagedMemory(ptr, consumed).ok());
        EXPECT_FALSE(consumed);
        EXPECT_EQ(adapter->unexport_successes_.load(), 1);
    }
    // The next engine takes care of the old guard, using its owning adapter.
    UbMemTransport successor(mock::createLoopbackObmmAdapter());
    ASSERT_TRUE(successor.install(name, metadata, nullptr, conf).ok());
    EXPECT_EQ(adapter->unexport_successes_.load(), 1);
    EXPECT_EQ(adapter->va_release_successes_.load(), 1);
}

TEST(UbMemTransportTest,
     CrossSocketNumaAllocationRefusesFallbackToOtherSocket) {
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([](SegmentDesc& seg) {
                        seg.name = "ubmem_numa_strict_seg";
                        seg.machine_id = "ubmem_numa_strict_machine";
                        seg.type = SegmentType::Memory;
                        return Status::OK();
                    })
                    .ok());

    auto adapter =
        std::make_shared<FailOnceObmmAdapter>(mock::createLoopbackObmmAdapter());
    ObmmControllerInfo ubc0{};
    ubc0.eid[0] = 0x44;
    ubc0.cna = 19;
    ubc0.has_cna = true;
    ubc0.numa_node = 0;
    adapter->custom_controllers_ = {ubc0};

    UbMemTransport transport(adapter);
    std::string seg_name = "ubmem_numa_strict_seg";
    ASSERT_TRUE(
        transport
            .install(seg_name, metadata, nullptr, makeEnabledUbMemConfig(4096))
            .ok());

    void* addr0 = nullptr;
    MemoryOptions numa0_opts;
    numa0_opts.location = "cpu:0";
    ASSERT_TRUE(transport.allocateLocalMemory(&addr0, 4096, numa0_opts).ok());

    void* addr1 = nullptr;
    MemoryOptions numa1_opts;
    numa1_opts.location = "cpu:1";
    EXPECT_TRUE(
        transport.allocateLocalMemory(&addr1, 4096, numa1_opts)
            .IsDeviceNotFound());
    EXPECT_EQ(addr1, nullptr);

    ASSERT_TRUE(transport.freeLocalMemory(addr0, 4096).ok());
    ASSERT_TRUE(transport.uninstall().ok());
}

}  // namespace
}  // namespace mooncake::tent::ubmem
