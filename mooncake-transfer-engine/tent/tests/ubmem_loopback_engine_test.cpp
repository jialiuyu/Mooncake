// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

// Runs two TENT engines in one process with the UB.MEM (OBMM) transport backed
// by the test-only loopback adapter (USE_UBMEM_MOCK=ON, MC_TENT_UBMEM_MOCK=1).
// Covers managed pool sync/async transfers, managed subranges, aligned external
// useraddr exports, unaligned buffer policy, kGlobalReadOnly enforcement, and
// transport_hint / TCP fallback coexistence.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <csignal>  // required before ylt headers (coro_io uses std::signal)
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <thread>
#include <vector>

#include "loopback_obmm_adapter.h"
#include "tent/common/config.h"
#include "tent/common/types.h"
#include "tent/transfer_engine.h"
#include "transfer_engine_rpc_client_io_context.h"

namespace mooncake {
namespace tent {
namespace {

constexpr size_t kGranularity = 2u * 1024u * 1024u;  // 2 MiB
constexpr size_t kManagedPoolSize = 4u * 1024u * 1024u;

std::shared_ptr<Config> makeUbMemConfig(bool enable_tcp) {
    auto config = std::make_shared<Config>();
    config->set("metadata_type", "p2p");
    config->set("metadata_servers", "P2PHANDSHAKE");
    config->set("rpc_server_threads", 1);
    config->set("transports/tcp/enable", enable_tcp);
    config->set("transports/rdma/enable", false);
    config->set("transports/shm/enable", false);
    config->set("transports/io_uring/enable", false);
    config->set("transports/ubmem/enable", true);
    config->set("transports/ubmem/export_granularity_bytes",
                static_cast<uint64_t>(kGranularity));
    config->set("transports/ubmem/worker_count", static_cast<uint64_t>(4));
    config->set("transports/ubmem/async_threshold_bytes",
                static_cast<uint64_t>(256u * 1024u));
    config->set("transports/ubmem/slice_size_bytes",
                static_cast<uint64_t>(1024u * 1024u));
    return config;
}

uint8_t makePattern(size_t index, uint8_t seed) {
    return static_cast<uint8_t>((index * 13 + seed * 53 + (index >> 10)) &
                                0xFF);
}

int waitBatch(TransferEngine& engine, BatchID batch, int timeout_ms = 20000) {
    TransferStatus status{};
    for (int i = 0; i < timeout_ms; ++i) {
        auto result = engine.getTransferStatus(batch, status);
        if (!result.ok() || status.s == TransferStatusEnum::FAILED ||
            status.s == TransferStatusEnum::CANCELED ||
            status.s == TransferStatusEnum::TIMEOUT) {
            return -1;
        }
        if (status.s == TransferStatusEnum::COMPLETED) {
            return 1;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return 0;
}

int runRequests(TransferEngine& client, const std::vector<Request>& requests,
                int timeout_ms = 20000) {
    BatchID batch = client.allocateBatch(requests.size());
    if (batch == 0) return -3;
    auto submit_s = client.submitTransfer(batch, requests);
    if (!submit_s.ok()) {
        (void)client.freeBatch(batch);
        return -2;
    }
    int rc = waitBatch(client, batch, timeout_ms);
    (void)client.freeBatch(batch);
    return rc;
}

class UbMemLoopbackEngineTest : public ::testing::Test {
   protected:
    void SetUp() override {
        if (!ubmem::mock::loopbackRequested()) {
            GTEST_SKIP() << ubmem::mock::kLoopbackEnv << " is not set";
        }
        ubmem::mock::resetLoopbackStats();
    }
};

TEST_F(UbMemLoopbackEngineTest, ManagedPoolSyncAndAsyncWriteRead) {
    {
        auto target = std::make_unique<TransferEngine>(
            makeUbMemConfig(/*enable_tcp=*/false));
        auto initiator = std::make_unique<TransferEngine>(
            makeUbMemConfig(/*enable_tcp=*/false));
        ASSERT_TRUE(target->available());
        ASSERT_TRUE(initiator->available());

        void* target_buf = nullptr;
        ASSERT_TRUE(
            target->allocateLocalMemory(&target_buf, kManagedPoolSize, "cpu:0")
                .ok());
        ASSERT_NE(target_buf, nullptr);
        std::memset(target_buf, 0, kManagedPoolSize);
        ASSERT_TRUE(
            target
                ->registerLocalMemory(target_buf, kManagedPoolSize,
                                      kGlobalReadWrite)
                .ok());

        // Plain initiator buffer with kLocalReadWrite requires zero OBMM export.
        std::vector<uint8_t> local_buf(kManagedPoolSize, 0);
        ASSERT_TRUE(
            initiator
                ->registerLocalMemory(local_buf.data(), local_buf.size(),
                                      kLocalReadWrite)
                .ok());

        auto stats = ubmem::mock::loopbackStats();
        EXPECT_EQ(stats.export_pool_calls, 1u);
        EXPECT_EQ(stats.export_useraddr_calls, 0u);

        SegmentID peer_seg = 0;
        ASSERT_TRUE(
            initiator->openSegment(peer_seg, target->getSegmentName()).ok());

        // 1. Small sync fast-path WRITE + READ (4 KiB < 256 KiB threshold).
        constexpr size_t kSmallSize = 4096;
        for (size_t i = 0; i < kSmallSize; ++i) {
            local_buf[i] = makePattern(i, 1);
        }
        Request small_write{};
        small_write.opcode = Request::WRITE;
        small_write.source = local_buf.data();
        small_write.target_id = peer_seg;
        small_write.target_offset = reinterpret_cast<uint64_t>(target_buf);
        small_write.length = kSmallSize;
        ASSERT_EQ(runRequests(*initiator, {small_write}), 1);
        ASSERT_EQ(std::memcmp(target_buf, local_buf.data(), kSmallSize), 0);

        for (size_t i = 0; i < kSmallSize; ++i) {
            static_cast<uint8_t*>(target_buf)[i] = makePattern(i, 2);
        }
        std::fill_n(local_buf.begin(), kSmallSize, 0);
        Request small_read = small_write;
        small_read.opcode = Request::READ;
        ASSERT_EQ(runRequests(*initiator, {small_read}), 1);
        for (size_t i = 0; i < kSmallSize; ++i) {
            ASSERT_EQ(local_buf[i], makePattern(i, 2)) << "offset " << i;
        }

        // 2. Large async multi-slice WRITE + READ (4 MiB / 1 MiB = 4 slices).
        for (size_t i = 0; i < kManagedPoolSize; ++i) {
            local_buf[i] = makePattern(i, 3);
        }
        Request large_write{};
        large_write.opcode = Request::WRITE;
        large_write.source = local_buf.data();
        large_write.target_id = peer_seg;
        large_write.target_offset = reinterpret_cast<uint64_t>(target_buf);
        large_write.length = kManagedPoolSize;
        ASSERT_EQ(runRequests(*initiator, {large_write}), 1);
        ASSERT_EQ(std::memcmp(target_buf, local_buf.data(), kManagedPoolSize),
                  0);

        for (size_t i = 0; i < kManagedPoolSize; ++i) {
            static_cast<uint8_t*>(target_buf)[i] = makePattern(i, 4);
        }
        std::fill(local_buf.begin(), local_buf.end(), 0);
        Request large_read = large_write;
        large_read.opcode = Request::READ;
        ASSERT_EQ(runRequests(*initiator, {large_read}), 1);
        for (size_t i = 0; i < kManagedPoolSize; ++i) {
            ASSERT_EQ(local_buf[i], makePattern(i, 4)) << "offset " << i;
        }

        // Lazy remote import must have happened exactly once and been cached.
        stats = ubmem::mock::loopbackStats();
        EXPECT_EQ(stats.import_calls, 1u);
        EXPECT_EQ(stats.map_calls, 2u);

        ASSERT_TRUE(initiator->closeSegment(peer_seg).ok());
        ASSERT_TRUE(
            initiator
                ->unregisterLocalMemory(local_buf.data(), local_buf.size())
                .ok());
        ASSERT_TRUE(
            target->unregisterLocalMemory(target_buf, kManagedPoolSize).ok());
        ASSERT_TRUE(target->freeLocalMemory(target_buf).ok());
    }

    const auto final_stats = ubmem::mock::loopbackStats();
    EXPECT_EQ(final_stats.export_pool_calls, 1u);
    EXPECT_EQ(final_stats.unexport_calls, 1u);
    EXPECT_EQ(final_stats.import_calls, 1u);
    EXPECT_EQ(final_stats.unimport_calls, 1u);
    EXPECT_EQ(final_stats.map_calls, 2u);
    EXPECT_EQ(final_stats.unmap_calls, 2u);
}

TEST_F(UbMemLoopbackEngineTest, ManagedPoolSubrangeTransfer) {
    auto target =
        std::make_unique<TransferEngine>(makeUbMemConfig(/*enable_tcp=*/false));
    auto initiator =
        std::make_unique<TransferEngine>(makeUbMemConfig(/*enable_tcp=*/false));
    ASSERT_TRUE(target->available());
    ASSERT_TRUE(initiator->available());

    void* pool_base = nullptr;
    ASSERT_TRUE(
        target->allocateLocalMemory(&pool_base, kManagedPoolSize, "cpu:0")
            .ok());
    ASSERT_NE(pool_base, nullptr);
    std::memset(pool_base, 0x5A, kManagedPoolSize);

    // Publish an unaligned subrange [base + 512 KiB, length = 1 MiB) inside the
    // 4 MiB OBMM managed pool.
    constexpr size_t kSubOffset = 512u * 1024u;
    constexpr size_t kSubLen = 1024u * 1024u;
    auto* sub_ptr = static_cast<uint8_t*>(pool_base) + kSubOffset;
    ASSERT_TRUE(
        target->registerLocalMemory(sub_ptr, kSubLen, kGlobalReadWrite).ok());
    EXPECT_EQ(ubmem::mock::loopbackStats().export_useraddr_calls, 0u);

    constexpr size_t kXferOffset = 12345;
    constexpr size_t kXferLen = 384u * 1024u;
    std::vector<uint8_t> src(kXferLen);
    std::vector<uint8_t> readback(kXferLen, 0);
    for (size_t i = 0; i < kXferLen; ++i) {
        src[i] = makePattern(i, 9);
    }
    ASSERT_TRUE(
        initiator->registerLocalMemory(src.data(), src.size(), kLocalReadWrite)
            .ok());
    ASSERT_TRUE(initiator
                    ->registerLocalMemory(readback.data(), readback.size(),
                                          kLocalReadWrite)
                    .ok());

    SegmentID peer_seg = 0;
    ASSERT_TRUE(
        initiator->openSegment(peer_seg, target->getSegmentName()).ok());

    Request write_req{};
    write_req.opcode = Request::WRITE;
    write_req.source = src.data();
    write_req.target_id = peer_seg;
    write_req.target_offset = reinterpret_cast<uint64_t>(sub_ptr) + kXferOffset;
    write_req.length = kXferLen;
    ASSERT_EQ(runRequests(*initiator, {write_req}), 1);

    // Guard bytes outside the written subrange must stay untouched.
    const auto* pool_bytes = static_cast<const uint8_t*>(pool_base);
    EXPECT_EQ(pool_bytes[0], 0x5A);
    EXPECT_EQ(pool_bytes[kSubOffset + kXferOffset - 1], 0x5A);
    EXPECT_EQ(std::memcmp(sub_ptr + kXferOffset, src.data(), kXferLen), 0);
    EXPECT_EQ(pool_bytes[kSubOffset + kXferOffset + kXferLen], 0x5A);

    Request read_req = write_req;
    read_req.opcode = Request::READ;
    read_req.source = readback.data();
    ASSERT_EQ(runRequests(*initiator, {read_req}), 1);
    EXPECT_EQ(readback, src);

    ASSERT_TRUE(initiator->closeSegment(peer_seg).ok());
    ASSERT_TRUE(initiator->unregisterLocalMemory(src.data(), src.size()).ok());
    ASSERT_TRUE(
        initiator->unregisterLocalMemory(readback.data(), readback.size())
            .ok());
    ASSERT_TRUE(target->unregisterLocalMemory(sub_ptr, kSubLen).ok());
    ASSERT_TRUE(target->freeLocalMemory(pool_base).ok());
}

TEST_F(UbMemLoopbackEngineTest, ExternalUserAddrAlignedTransfer) {
    void* ext_buf = nullptr;
    ASSERT_EQ(posix_memalign(&ext_buf, kGranularity, kManagedPoolSize), 0);
    ASSERT_NE(ext_buf, nullptr);
    std::memset(ext_buf, 0, kManagedPoolSize);

    {
        auto target_cfg = makeUbMemConfig(/*enable_tcp=*/false);
        target_cfg->set("transports/ubmem/enable_useraddr_export", true);
        auto target = std::make_unique<TransferEngine>(target_cfg);
        auto initiator = std::make_unique<TransferEngine>(
            makeUbMemConfig(/*enable_tcp=*/false));
        ASSERT_TRUE(target->available());
        ASSERT_TRUE(initiator->available());

        ASSERT_TRUE(
            target
                ->registerLocalMemory(ext_buf, kManagedPoolSize,
                                      kGlobalReadWrite)
                .ok());
        auto stats = ubmem::mock::loopbackStats();
        EXPECT_EQ(stats.export_pool_calls, 0u);
        EXPECT_EQ(stats.export_useraddr_calls, 1u);

        constexpr size_t kAsyncLen = 2u * 1024u * 1024u;
        std::vector<uint8_t> local_buf(kAsyncLen);
        for (size_t i = 0; i < kAsyncLen; ++i) {
            local_buf[i] = makePattern(i, 11);
        }
        ASSERT_TRUE(
            initiator
                ->registerLocalMemory(local_buf.data(), local_buf.size(),
                                      kLocalReadWrite)
                .ok());

        SegmentID peer_seg = 0;
        ASSERT_TRUE(
            initiator->openSegment(peer_seg, target->getSegmentName()).ok());

        Request write_req{};
        write_req.opcode = Request::WRITE;
        write_req.source = local_buf.data();
        write_req.target_id = peer_seg;
        write_req.target_offset = reinterpret_cast<uint64_t>(ext_buf);
        write_req.length = kAsyncLen;
        ASSERT_EQ(runRequests(*initiator, {write_req}), 1);
        ASSERT_EQ(std::memcmp(ext_buf, local_buf.data(), kAsyncLen), 0);

        for (size_t i = 0; i < kAsyncLen; ++i) {
            static_cast<uint8_t*>(ext_buf)[i] = makePattern(i, 12);
        }
        std::fill(local_buf.begin(), local_buf.end(), 0);
        Request read_req = write_req;
        read_req.opcode = Request::READ;
        ASSERT_EQ(runRequests(*initiator, {read_req}), 1);
        for (size_t i = 0; i < kAsyncLen; ++i) {
            ASSERT_EQ(local_buf[i], makePattern(i, 12)) << "offset " << i;
        }

        // Cross-host teardown postcondition: closeSegment() must synchronously
        // complete munmap + obmm_unimport BEFORE the initiator engine is
        // destroyed and BEFORE the provider calls unregister/unexport.
        ASSERT_TRUE(initiator->closeSegment(peer_seg).ok());
        const auto after_close_stats = ubmem::mock::loopbackStats();
        EXPECT_EQ(after_close_stats.import_calls, 1u);
        EXPECT_EQ(after_close_stats.unimport_calls, 1u);
        EXPECT_EQ(after_close_stats.unmap_calls, 1u);

        ASSERT_TRUE(
            initiator
                ->unregisterLocalMemory(local_buf.data(), local_buf.size())
                .ok());
        ASSERT_TRUE(
            target->unregisterLocalMemory(ext_buf, kManagedPoolSize).ok());
    }

    const auto final_stats = ubmem::mock::loopbackStats();
    EXPECT_EQ(final_stats.export_useraddr_calls, 1u);
    EXPECT_EQ(final_stats.unexport_calls, 1u);
    EXPECT_EQ(final_stats.import_calls, 1u);
    EXPECT_EQ(final_stats.unimport_calls, 1u);

    std::free(ext_buf);
}

TEST_F(UbMemLoopbackEngineTest, UnalignedExternalBufferBehavior) {
    auto cfg = makeUbMemConfig(/*enable_tcp=*/true);
    cfg->set("transports/ubmem/enable_useraddr_export", true);
    auto target = std::make_unique<TransferEngine>(cfg);
    ASSERT_TRUE(target->available());

    std::vector<uint8_t> raw(128u * 1024u, 0);
    void* unaligned_ptr = raw.data() + 64;
    constexpr size_t kLen = 64u * 1024u;

    // 1. UNSPEC skips UB.MEM silently and registers on TCP without error.
    MemoryOptions unspec_opts;
    unspec_opts.type = TransportType::UNSPEC;
    unspec_opts.perm = kGlobalReadWrite;
    ASSERT_TRUE(
        target->registerLocalMemory(unaligned_ptr, kLen, unspec_opts).ok());
    EXPECT_EQ(ubmem::mock::loopbackStats().export_useraddr_calls, 0u);
    ASSERT_TRUE(target->unregisterLocalMemory(unaligned_ptr, kLen).ok());

    // 2. Explicit UBMEM rejects the unaligned buffer with InvalidArgument.
    MemoryOptions ubmem_opts;
    ubmem_opts.type = TransportType::UBMEM;
    ubmem_opts.perm = kGlobalReadWrite;
    auto explicit_status =
        target->registerLocalMemory(unaligned_ptr, kLen, ubmem_opts);
    EXPECT_TRUE(explicit_status.IsInvalidArgument())
        << explicit_status.ToString();
    EXPECT_EQ(ubmem::mock::loopbackStats().export_useraddr_calls, 0u);
}

TEST_F(UbMemLoopbackEngineTest, GlobalReadOnlyRejectsWriteAllowsRead) {
    auto target =
        std::make_unique<TransferEngine>(makeUbMemConfig(/*enable_tcp=*/false));
    auto initiator =
        std::make_unique<TransferEngine>(makeUbMemConfig(/*enable_tcp=*/false));
    ASSERT_TRUE(target->available());
    ASSERT_TRUE(initiator->available());

    void* ro_buf = nullptr;
    ASSERT_TRUE(
        target->allocateLocalMemory(&ro_buf, kGranularity, "cpu:0").ok());
    ASSERT_NE(ro_buf, nullptr);
    auto* ro_bytes = static_cast<uint8_t*>(ro_buf);
    for (size_t i = 0; i < 16384; ++i) {
        ro_bytes[i] = makePattern(i, 21);
    }

    ASSERT_TRUE(
        target->registerLocalMemory(ro_buf, kGranularity, kGlobalReadOnly)
            .ok());

    std::vector<uint8_t> local_buf(16384, 0xEE);
    ASSERT_TRUE(initiator
                    ->registerLocalMemory(local_buf.data(), local_buf.size(),
                                          kLocalReadWrite)
                    .ok());

    SegmentID peer_seg = 0;
    ASSERT_TRUE(
        initiator->openSegment(peer_seg, target->getSegmentName()).ok());

    // WRITE to kGlobalReadOnly must be rejected and leave target memory intact.
    Request write_req{};
    write_req.opcode = Request::WRITE;
    write_req.source = local_buf.data();
    write_req.target_id = peer_seg;
    write_req.target_offset = reinterpret_cast<uint64_t>(ro_buf);
    write_req.length = local_buf.size();
    write_req.transport_hint = TransportType::UBMEM;
    EXPECT_NE(runRequests(*initiator, {write_req}, 5000), 1);
    for (size_t i = 0; i < local_buf.size(); ++i) {
        ASSERT_EQ(ro_bytes[i], makePattern(i, 21)) << "offset " << i;
    }

    // READ from kGlobalReadOnly succeeds and returns original contents.
    std::fill(local_buf.begin(), local_buf.end(), 0);
    Request read_req = write_req;
    read_req.opcode = Request::READ;
    ASSERT_EQ(runRequests(*initiator, {read_req}), 1);
    for (size_t i = 0; i < local_buf.size(); ++i) {
        ASSERT_EQ(local_buf[i], makePattern(i, 21)) << "offset " << i;
    }

    ASSERT_TRUE(initiator->closeSegment(peer_seg).ok());
    ASSERT_TRUE(
        initiator->unregisterLocalMemory(local_buf.data(), local_buf.size())
            .ok());
    ASSERT_TRUE(target->unregisterLocalMemory(ro_buf, kGranularity).ok());
    ASSERT_TRUE(target->freeLocalMemory(ro_buf).ok());
}

TEST_F(UbMemLoopbackEngineTest, PolicyHintAndFailoverToTcp) {
    auto target =
        std::make_unique<TransferEngine>(makeUbMemConfig(/*enable_tcp=*/true));
    auto initiator =
        std::make_unique<TransferEngine>(makeUbMemConfig(/*enable_tcp=*/true));
    ASSERT_TRUE(target->available());
    ASSERT_TRUE(initiator->available());

    // Buffer A: managed OBMM pool (registered on both UBMEM and TCP).
    void* ubmem_buf = nullptr;
    ASSERT_TRUE(
        target->allocateLocalMemory(&ubmem_buf, kGranularity, "cpu:0").ok());
    std::memset(ubmem_buf, 0, kGranularity);
    ASSERT_TRUE(
        target->registerLocalMemory(ubmem_buf, kGranularity, kGlobalReadWrite)
            .ok());

    // Buffer B: unaligned external buffer (UBMEM skips silently; TCP only).
    std::vector<uint8_t> tcp_storage(128u * 1024u, 0);
    void* tcp_only_buf = tcp_storage.data() + 64;
    constexpr size_t kTcpLen = 64u * 1024u;
    ASSERT_TRUE(
        target->registerLocalMemory(tcp_only_buf, kTcpLen, kGlobalReadWrite)
            .ok());

    std::vector<uint8_t> local_buf(kTcpLen);
    for (size_t i = 0; i < kTcpLen; ++i) {
        local_buf[i] = makePattern(i, 31);
    }
    ASSERT_TRUE(initiator
                    ->registerLocalMemory(local_buf.data(), local_buf.size(),
                                          kLocalReadWrite)
                    .ok());

    SegmentID peer_seg = 0;
    ASSERT_TRUE(
        initiator->openSegment(peer_seg, target->getSegmentName()).ok());

    // 1. Explicit transport_hint = UBMEM routes Buffer A through OBMM.
    Request ubmem_req{};
    ubmem_req.opcode = Request::WRITE;
    ubmem_req.source = local_buf.data();
    ubmem_req.target_id = peer_seg;
    ubmem_req.target_offset = reinterpret_cast<uint64_t>(ubmem_buf);
    ubmem_req.length = kTcpLen;
    ubmem_req.transport_hint = TransportType::UBMEM;
    ASSERT_EQ(runRequests(*initiator, {ubmem_req}), 1);
    EXPECT_EQ(std::memcmp(ubmem_buf, local_buf.data(), kTcpLen), 0);
    EXPECT_EQ(ubmem::mock::loopbackStats().import_calls, 1u);

    // 2. Unhinted transfer to unaligned Buffer B falls back seamlessly to TCP.
    Request tcp_req{};
    tcp_req.opcode = Request::WRITE;
    tcp_req.source = local_buf.data();
    tcp_req.target_id = peer_seg;
    tcp_req.target_offset = reinterpret_cast<uint64_t>(tcp_only_buf);
    tcp_req.length = kTcpLen;
    tcp_req.transport_hint = TransportType::UNSPEC;
    ASSERT_EQ(runRequests(*initiator, {tcp_req}), 1);
    EXPECT_EQ(std::memcmp(tcp_only_buf, local_buf.data(), kTcpLen), 0);
    // Must not trigger another OBMM import.
    EXPECT_EQ(ubmem::mock::loopbackStats().import_calls, 1u);

    // 3. Explicit transport_hint = UBMEM on TCP-only Buffer B is rejected.
    Request pinned_fail = tcp_req;
    pinned_fail.transport_hint = TransportType::UBMEM;
    EXPECT_NE(runRequests(*initiator, {pinned_fail}, 5000), 1);

    ASSERT_TRUE(initiator->closeSegment(peer_seg).ok());
    ASSERT_TRUE(
        initiator->unregisterLocalMemory(local_buf.data(), local_buf.size())
            .ok());
    ASSERT_TRUE(target->unregisterLocalMemory(tcp_only_buf, kTcpLen).ok());
    ASSERT_TRUE(target->unregisterLocalMemory(ubmem_buf, kGranularity).ok());
    ASSERT_TRUE(target->freeLocalMemory(ubmem_buf).ok());
}

TEST_F(UbMemLoopbackEngineTest, MultipleSubrangesShareSinglePhysicalImport) {
    auto target =
        std::make_unique<TransferEngine>(makeUbMemConfig(/*enable_tcp=*/false));
    auto initiator =
        std::make_unique<TransferEngine>(makeUbMemConfig(/*enable_tcp=*/false));
    ASSERT_TRUE(target->available());
    ASSERT_TRUE(initiator->available());

    void* pool_base = nullptr;
    ASSERT_TRUE(
        target->allocateLocalMemory(&pool_base, kManagedPoolSize, "cpu:0")
            .ok());
    std::memset(pool_base, 0, kManagedPoolSize);

    auto* sub_a = static_cast<uint8_t*>(pool_base);
    auto* sub_b = static_cast<uint8_t*>(pool_base) + 2u * 1024u * 1024u;
    constexpr size_t kSubLen = 1024u * 1024u;
    ASSERT_TRUE(
        target->registerLocalMemory(sub_a, kSubLen, kGlobalReadWrite).ok());
    ASSERT_TRUE(
        target->registerLocalMemory(sub_b, kSubLen, kGlobalReadWrite).ok());

    std::vector<uint8_t> src_a(65536, 0x3A);
    std::vector<uint8_t> src_b(65536, 0x7B);
    ASSERT_TRUE(
        initiator
            ->registerLocalMemory(src_a.data(), src_a.size(), kLocalReadWrite)
            .ok());
    ASSERT_TRUE(
        initiator
            ->registerLocalMemory(src_b.data(), src_b.size(), kLocalReadWrite)
            .ok());

    SegmentID peer_seg = 0;
    ASSERT_TRUE(
        initiator->openSegment(peer_seg, target->getSegmentName()).ok());

    Request req_a{};
    req_a.opcode = Request::WRITE;
    req_a.source = src_a.data();
    req_a.target_id = peer_seg;
    req_a.target_offset = reinterpret_cast<uint64_t>(sub_a);
    req_a.length = src_a.size();

    Request req_b{};
    req_b.opcode = Request::WRITE;
    req_b.source = src_b.data();
    req_b.target_id = peer_seg;
    req_b.target_offset = reinterpret_cast<uint64_t>(sub_b);
    req_b.length = src_b.size();

    ASSERT_EQ(runRequests(*initiator, {req_a, req_b}), 1);
    EXPECT_EQ(std::memcmp(sub_a, src_a.data(), src_a.size()), 0);
    EXPECT_EQ(std::memcmp(sub_b, src_b.data(), src_b.size()), 0);
    // Both subranges belong to one 4 MiB OBMM export and must share a single
    // obmm_import without triggering EEXIST.
    EXPECT_EQ(ubmem::mock::loopbackStats().import_calls, 1u);

    ASSERT_TRUE(initiator->closeSegment(peer_seg).ok());
    ASSERT_TRUE(
        initiator->unregisterLocalMemory(src_a.data(), src_a.size()).ok());
    ASSERT_TRUE(
        initiator->unregisterLocalMemory(src_b.data(), src_b.size()).ok());
    ASSERT_TRUE(target->unregisterLocalMemory(sub_a, kSubLen).ok());
    ASSERT_TRUE(target->unregisterLocalMemory(sub_b, kSubLen).ok());
    ASSERT_TRUE(target->freeLocalMemory(pool_base).ok());
}

TEST_F(UbMemLoopbackEngineTest, GlobalReadOnlyWithTcpEnabledStillRejectsWrite) {
    auto target =
        std::make_unique<TransferEngine>(makeUbMemConfig(/*enable_tcp=*/true));
    auto initiator =
        std::make_unique<TransferEngine>(makeUbMemConfig(/*enable_tcp=*/true));
    ASSERT_TRUE(target->available());
    ASSERT_TRUE(initiator->available());

    void* ro_buf = nullptr;
    ASSERT_TRUE(
        target->allocateLocalMemory(&ro_buf, kGranularity, "cpu:0").ok());
    auto* ro_bytes = static_cast<uint8_t*>(ro_buf);
    for (size_t i = 0; i < 8192; ++i) {
        ro_bytes[i] = makePattern(i, 41);
    }
    ASSERT_TRUE(
        target->registerLocalMemory(ro_buf, kGranularity, kGlobalReadOnly)
            .ok());

    std::vector<uint8_t> local_buf(8192, 0xFF);
    ASSERT_TRUE(initiator
                    ->registerLocalMemory(local_buf.data(), local_buf.size(),
                                          kLocalReadWrite)
                    .ok());

    SegmentID peer_seg = 0;
    ASSERT_TRUE(
        initiator->openSegment(peer_seg, target->getSegmentName()).ok());

    // WRITE must fail even with TCP enabled (neither UBMEM nor TCP failover may
    // mutate a kGlobalReadOnly buffer).
    Request write_req{};
    write_req.opcode = Request::WRITE;
    write_req.source = local_buf.data();
    write_req.target_id = peer_seg;
    write_req.target_offset = reinterpret_cast<uint64_t>(ro_buf);
    write_req.length = local_buf.size();
    EXPECT_NE(runRequests(*initiator, {write_req}, 5000), 1);
    for (size_t i = 0; i < local_buf.size(); ++i) {
        ASSERT_EQ(ro_bytes[i], makePattern(i, 41)) << "offset " << i;
    }

    // READ succeeds via UBMEM.
    std::fill(local_buf.begin(), local_buf.end(), 0);
    Request read_req = write_req;
    read_req.opcode = Request::READ;
    ASSERT_EQ(runRequests(*initiator, {read_req}), 1);
    for (size_t i = 0; i < local_buf.size(); ++i) {
        ASSERT_EQ(local_buf[i], makePattern(i, 41)) << "offset " << i;
    }

    ASSERT_TRUE(initiator->closeSegment(peer_seg).ok());
    ASSERT_TRUE(
        initiator->unregisterLocalMemory(local_buf.data(), local_buf.size())
            .ok());
    ASSERT_TRUE(target->unregisterLocalMemory(ro_buf, kGranularity).ok());
    ASSERT_TRUE(target->freeLocalMemory(ro_buf).ok());
}

TEST_F(UbMemLoopbackEngineTest,
       DuplicateReRegistrationAsExplicitUbmemRejectsMissingExport) {
    auto cfg = makeUbMemConfig(/*enable_tcp=*/true);
    cfg->set("transports/ubmem/enable_useraddr_export", true);
    auto target = std::make_unique<TransferEngine>(cfg);
    ASSERT_TRUE(target->available());

    void* aligned_buf = nullptr;
    ASSERT_EQ(posix_memalign(&aligned_buf, kGranularity, kGranularity), 0);
    ASSERT_NE(aligned_buf, nullptr);

    // First register as kLocalReadWrite (no UBMEM export created).
    ASSERT_TRUE(
        target->registerLocalMemory(aligned_buf, kGranularity, kLocalReadWrite)
            .ok());
    EXPECT_EQ(ubmem::mock::loopbackStats().export_useraddr_calls, 0u);

    // Re-registering the same range with explicit UBMEM + kGlobalReadWrite must
    // fail instead of silently bumping ref_count on the local-only entry.
    MemoryOptions explicit_ubmem;
    explicit_ubmem.type = TransportType::UBMEM;
    explicit_ubmem.perm = kGlobalReadWrite;
    auto dup_status = target->registerLocalMemory(aligned_buf, kGranularity,
                                                  explicit_ubmem);
    EXPECT_TRUE(dup_status.IsInvalidArgument()) << dup_status.ToString();

    ASSERT_TRUE(target->unregisterLocalMemory(aligned_buf, kGranularity).ok());
    std::free(aligned_buf);
}

TEST_F(UbMemLoopbackEngineTest,
       CrossPeerCacheableCombinationRejectedUnlessOptedIn) {
    // 1. Provider with local_cacheable=true + enable_useraddr_export=true
    // exposes BOTH a CC managed pool (buffer-level local_cacheable=true) and an
    // NC external useraddr buffer (buffer-level local_cacheable=false). A
    // default NC consumer (remote_cacheable=false) can transfer both cleanly.
    auto cc_provider_cfg = makeUbMemConfig(/*enable_tcp=*/false);
    cc_provider_cfg->set("transports/ubmem/local_cacheable", true);
    cc_provider_cfg->set("transports/ubmem/remote_cacheable", false);
    cc_provider_cfg->set("transports/ubmem/enable_useraddr_export", true);
    auto cc_provider = std::make_unique<TransferEngine>(cc_provider_cfg);
    ASSERT_TRUE(cc_provider->available());

    void* cc_pool = nullptr;
    ASSERT_TRUE(
        cc_provider->allocateLocalMemory(&cc_pool, kGranularity, "cpu:0").ok());
    std::memset(cc_pool, 0, kGranularity);
    ASSERT_TRUE(
        cc_provider->registerLocalMemory(cc_pool, kGranularity, kGlobalReadWrite)
            .ok());

    void* nc_useraddr = nullptr;
    ASSERT_EQ(posix_memalign(&nc_useraddr, kGranularity, kGranularity), 0);
    std::memset(nc_useraddr, 0, kGranularity);
    ASSERT_TRUE(cc_provider
                    ->registerLocalMemory(nc_useraddr, kGranularity,
                                          kGlobalReadWrite)
                    .ok());

    // Default NC consumer transfers both CC managed pool and NC useraddr.
    {
        auto nc_consumer = std::make_unique<TransferEngine>(
            makeUbMemConfig(/*enable_tcp=*/false));
        ASSERT_TRUE(nc_consumer->available());
        std::vector<uint8_t> src(4096, 0x3E);
        ASSERT_TRUE(
            nc_consumer
                ->registerLocalMemory(src.data(), src.size(), kLocalReadWrite)
                .ok());
        SegmentID seg = 0;
        ASSERT_TRUE(
            nc_consumer->openSegment(seg, cc_provider->getSegmentName()).ok());

        Request req_pool{};
        req_pool.opcode = Request::WRITE;
        req_pool.source = src.data();
        req_pool.target_id = seg;
        req_pool.target_offset = reinterpret_cast<uint64_t>(cc_pool);
        req_pool.length = src.size();
        ASSERT_EQ(runRequests(*nc_consumer, {req_pool}), 1);
        EXPECT_EQ(std::memcmp(cc_pool, src.data(), src.size()), 0);

        Request req_ua = req_pool;
        req_ua.target_offset = reinterpret_cast<uint64_t>(nc_useraddr);
        ASSERT_EQ(runRequests(*nc_consumer, {req_ua}), 1);
        EXPECT_EQ(std::memcmp(nc_useraddr, src.data(), src.size()), 0);

        ASSERT_TRUE(nc_consumer->closeSegment(seg).ok());
        ASSERT_TRUE(
            nc_consumer->unregisterLocalMemory(src.data(), src.size()).ok());
    }

    ASSERT_TRUE(
        cc_provider->unregisterLocalMemory(nc_useraddr, kGranularity).ok());
    ASSERT_TRUE(cc_provider->unregisterLocalMemory(cc_pool, kGranularity).ok());
    ASSERT_TRUE(cc_provider->freeLocalMemory(cc_pool).ok());
    std::free(nc_useraddr);

    // 2. NC provider (local_cacheable=false) + TWO CC consumers
    // (remote_cacheable=true): without allow_cc_cc_without_ownership=true,
    // both CC consumers must fail closed (UBMEM transport rejected at install)
    // because two CC consumers would violate OBMM multi-host ownership.
    auto nc_provider_cfg = makeUbMemConfig(/*enable_tcp=*/false);
    nc_provider_cfg->set("transports/ubmem/local_cacheable", false);
    nc_provider_cfg->set("transports/ubmem/remote_cacheable", false);
    auto nc_provider = std::make_unique<TransferEngine>(nc_provider_cfg);
    ASSERT_TRUE(nc_provider->available());

    void* nc_pool = nullptr;
    ASSERT_TRUE(
        nc_provider->allocateLocalMemory(&nc_pool, kGranularity, "cpu:0").ok());
    std::memset(nc_pool, 0, kGranularity);
    ASSERT_TRUE(
        nc_provider->registerLocalMemory(nc_pool, kGranularity, kGlobalReadWrite)
            .ok());

    std::vector<uint8_t> src1(4096, 0x5C);
    std::vector<uint8_t> src2(4096, 0x6D);

    // 2a. Strict CC consumers (allow_cc_cc_without_ownership=false) reject
    // UBMEM fail-closed during install (falling back to TCP when enabled, while
    // rejecting explicit UBMEM transfers).
    {
        auto makeStrictCcCfg = []() {
            auto cfg = makeUbMemConfig(/*enable_tcp=*/true);
            cfg->set("transports/ubmem/local_cacheable", false);
            cfg->set("transports/ubmem/remote_cacheable", true);
            cfg->set("transports/ubmem/allow_cc_cc_without_ownership", false);
            return cfg;
        };
        auto consumer1 = std::make_unique<TransferEngine>(makeStrictCcCfg());
        auto consumer2 = std::make_unique<TransferEngine>(makeStrictCcCfg());
        ASSERT_TRUE(consumer1->available());
        ASSERT_TRUE(consumer2->available());
        ASSERT_TRUE(
            consumer1
                ->registerLocalMemory(src1.data(), src1.size(), kLocalReadWrite)
                .ok());
        ASSERT_TRUE(
            consumer2
                ->registerLocalMemory(src2.data(), src2.size(), kLocalReadWrite)
                .ok());

        SegmentID seg1 = 0;
        SegmentID seg2 = 0;
        ASSERT_TRUE(
            consumer1->openSegment(seg1, nc_provider->getSegmentName()).ok());
        ASSERT_TRUE(
            consumer2->openSegment(seg2, nc_provider->getSegmentName()).ok());

        Request req1{};
        req1.opcode = Request::WRITE;
        req1.source = src1.data();
        req1.target_id = seg1;
        req1.target_offset = reinterpret_cast<uint64_t>(nc_pool);
        req1.length = src1.size();
        req1.transport_hint = TransportType::UBMEM;
        EXPECT_NE(runRequests(*consumer1, {req1}, 5000), 1);

        Request req2 = req1;
        req2.source = src2.data();
        req2.target_id = seg2;
        EXPECT_NE(runRequests(*consumer2, {req2}, 5000), 1);

        ASSERT_TRUE(consumer1->closeSegment(seg1).ok());
        ASSERT_TRUE(consumer2->closeSegment(seg2).ok());
        ASSERT_TRUE(
            consumer1->unregisterLocalMemory(src1.data(), src1.size()).ok());
        ASSERT_TRUE(
            consumer2->unregisterLocalMemory(src2.data(), src2.size()).ok());
    }

    // 2b. Explicit hardware-coherence opt-in succeeds for both CC consumers.
    {
        auto makeOptInCcCfg = []() {
            auto cfg = makeUbMemConfig(/*enable_tcp=*/false);
            cfg->set("transports/ubmem/local_cacheable", false);
            cfg->set("transports/ubmem/remote_cacheable", true);
            cfg->set("transports/ubmem/allow_cc_cc_without_ownership", true);
            return cfg;
        };
        auto consumer1 = std::make_unique<TransferEngine>(makeOptInCcCfg());
        auto consumer2 = std::make_unique<TransferEngine>(makeOptInCcCfg());
        ASSERT_TRUE(consumer1->available());
        ASSERT_TRUE(consumer2->available());
        ASSERT_TRUE(
            consumer1
                ->registerLocalMemory(src1.data(), src1.size(), kLocalReadWrite)
                .ok());
        ASSERT_TRUE(
            consumer2
                ->registerLocalMemory(src2.data(), src2.size(), kLocalReadWrite)
                .ok());

        SegmentID seg1 = 0;
        SegmentID seg2 = 0;
        ASSERT_TRUE(
            consumer1->openSegment(seg1, nc_provider->getSegmentName()).ok());
        ASSERT_TRUE(
            consumer2->openSegment(seg2, nc_provider->getSegmentName()).ok());

        Request req1{};
        req1.opcode = Request::WRITE;
        req1.source = src1.data();
        req1.target_id = seg1;
        req1.target_offset = reinterpret_cast<uint64_t>(nc_pool);
        req1.length = src1.size();
        ASSERT_EQ(runRequests(*consumer1, {req1}), 1);
        EXPECT_EQ(std::memcmp(nc_pool, src1.data(), src1.size()), 0);

        Request req2 = req1;
        req2.source = src2.data();
        req2.target_id = seg2;
        req2.target_offset = reinterpret_cast<uint64_t>(nc_pool) + 4096;
        ASSERT_EQ(runRequests(*consumer2, {req2}), 1);
        EXPECT_EQ(std::memcmp(static_cast<uint8_t*>(nc_pool) + 4096,
                              src2.data(), src2.size()),
                  0);

        ASSERT_TRUE(consumer1->closeSegment(seg1).ok());
        ASSERT_TRUE(consumer2->closeSegment(seg2).ok());
        ASSERT_TRUE(
            consumer1->unregisterLocalMemory(src1.data(), src1.size()).ok());
        ASSERT_TRUE(
            consumer2->unregisterLocalMemory(src2.data(), src2.size()).ok());
    }

    ASSERT_TRUE(nc_provider->unregisterLocalMemory(nc_pool, kGranularity).ok());
    ASSERT_TRUE(nc_provider->freeLocalMemory(nc_pool).ok());
}

TEST_F(UbMemLoopbackEngineTest,
       UserAddrExportIsolatedFromHpTcpTargetAndInitiator) {
    auto makeHpTcpUbMemCfg = []() {
        auto cfg = makeUbMemConfig(/*enable_tcp=*/false);
        cfg->set("transports/hp_tcp/enable", true);
        cfg->set("transports/ubmem/enable_useraddr_export", true);
        return cfg;
    };

    void* target_ext = nullptr;
    void* init_ext = nullptr;
    ASSERT_EQ(posix_memalign(&target_ext, kGranularity, kGranularity), 0);
    ASSERT_EQ(posix_memalign(&init_ext, kGranularity, kGranularity), 0);
    std::memset(target_ext, 0, kGranularity);
    std::memset(init_ext, 0x6D, kGranularity);

    {
        auto target = std::make_unique<TransferEngine>(makeHpTcpUbMemCfg());
        auto initiator = std::make_unique<TransferEngine>(makeHpTcpUbMemCfg());
        ASSERT_TRUE(target->available());
        ASSERT_TRUE(initiator->available());

        // 1. Aligned external buffer registered with UNSPEC is exported via
        // obmm_export_useraddr and MUST NOT be co-registered on HP_TCP.
        ASSERT_TRUE(
            target
                ->registerLocalMemory(target_ext, kGranularity,
                                      kGlobalReadWrite)
                .ok());
        EXPECT_EQ(ubmem::mock::loopbackStats().export_useraddr_calls, 1u);

        // Explicit HP_TCP registration on the already useraddr-exported range
        // must be rejected.
        MemoryOptions hp_tcp_opts;
        hp_tcp_opts.type = TransportType::HP_TCP;
        hp_tcp_opts.perm = kGlobalReadWrite;
        EXPECT_TRUE(
            target->registerLocalMemory(target_ext, kGranularity, hp_tcp_opts)
                .IsInvalidArgument());

        // 2. Unaligned external buffer on the same target skips UBMEM and
        // registers cleanly on HP_TCP.
        std::vector<uint8_t> unaligned_backing(128u * 1024u, 0);
        void* hptcp_only_buf = unaligned_backing.data() + 64;
        constexpr size_t kHpTcpLen = 32u * 1024u;
        ASSERT_TRUE(
            target
                ->registerLocalMemory(hptcp_only_buf, kHpTcpLen,
                                      kGlobalReadWrite)
                .ok());

        // 3. Initiator registers a normal DRAM buffer and an external
        // useraddr-exported buffer.
        std::vector<uint8_t> normal_src(kHpTcpLen, 0x4E);
        ASSERT_TRUE(
            initiator
                ->registerLocalMemory(normal_src.data(), normal_src.size(),
                                      kLocalReadWrite)
                .ok());
        ASSERT_TRUE(
            initiator
                ->registerLocalMemory(init_ext, kGranularity, kGlobalReadWrite)
                .ok());

        SegmentID peer_seg = 0;
        ASSERT_TRUE(
            initiator->openSegment(peer_seg, target->getSegmentName()).ok());

        // 4a. HP_TCP transfer to target_ext MUST fail (not in HP_TCP registry).
        Request hptcp_to_useraddr{};
        hptcp_to_useraddr.opcode = Request::WRITE;
        hptcp_to_useraddr.source = normal_src.data();
        hptcp_to_useraddr.target_id = peer_seg;
        hptcp_to_useraddr.target_offset = reinterpret_cast<uint64_t>(target_ext);
        hptcp_to_useraddr.length = kHpTcpLen;
        hptcp_to_useraddr.transport_hint = TransportType::HP_TCP;
        EXPECT_NE(runRequests(*initiator, {hptcp_to_useraddr}, 5000), 1);

        // 4b. UBMEM transfer to target_ext succeeds cleanly.
        Request ubmem_to_useraddr = hptcp_to_useraddr;
        ubmem_to_useraddr.transport_hint = TransportType::UBMEM;
        ASSERT_EQ(runRequests(*initiator, {ubmem_to_useraddr}), 1);
        EXPECT_EQ(std::memcmp(target_ext, normal_src.data(), kHpTcpLen), 0);

        // 4c. Normal DRAM -> hptcp_only_buf transfers over HP_TCP cleanly.
        Request normal_to_hptcp{};
        normal_to_hptcp.opcode = Request::WRITE;
        normal_to_hptcp.source = normal_src.data();
        normal_to_hptcp.target_id = peer_seg;
        normal_to_hptcp.target_offset =
            reinterpret_cast<uint64_t>(hptcp_only_buf);
        normal_to_hptcp.length = kHpTcpLen;
        normal_to_hptcp.transport_hint = TransportType::HP_TCP;
        ASSERT_EQ(runRequests(*initiator, {normal_to_hptcp}), 1);
        EXPECT_EQ(std::memcmp(hptcp_only_buf, normal_src.data(), kHpTcpLen), 0);

        // 4d. Initiator useraddr-exported buffer (init_ext) MUST NOT be
        // dispatched as request.source over HP_TCP.
        Request useraddr_src_to_hptcp = normal_to_hptcp;
        useraddr_src_to_hptcp.source = init_ext;
        EXPECT_NE(runRequests(*initiator, {useraddr_src_to_hptcp}, 5000), 1);

        // 5. closeSegment synchronously unimports before provider unexports.
        ASSERT_TRUE(initiator->closeSegment(peer_seg).ok());
        EXPECT_EQ(ubmem::mock::loopbackStats().unimport_calls,
                  ubmem::mock::loopbackStats().import_calls);

        ASSERT_TRUE(
            initiator->unregisterLocalMemory(init_ext, kGranularity).ok());
        ASSERT_TRUE(
            initiator
                ->unregisterLocalMemory(normal_src.data(), normal_src.size())
                .ok());
        ASSERT_TRUE(
            target->unregisterLocalMemory(hptcp_only_buf, kHpTcpLen).ok());
        ASSERT_TRUE(
            target->unregisterLocalMemory(target_ext, kGranularity).ok());
    }

    std::free(init_ext);
    std::free(target_ext);
}

TEST_F(UbMemLoopbackEngineTest, LocalReadWriteHpTcpBlocksUserAddrExport) {
    auto cfg = makeUbMemConfig(/*enable_tcp=*/false);
    cfg->set("transports/hp_tcp/enable", true);
    cfg->set("transports/ubmem/enable_useraddr_export", true);
    auto engine = std::make_unique<TransferEngine>(cfg);
    ASSERT_TRUE(engine->available());

    void* ext_buf = nullptr;
    ASSERT_EQ(posix_memalign(&ext_buf, kGranularity, 2 * kGranularity), 0);
    ASSERT_NE(ext_buf, nullptr);
    std::memset(ext_buf, 0, 2 * kGranularity);

    // Register [ext_buf, +4 MiB) as kLocalReadWrite: HP_TCP tracks it privately
    // in its registry without tagging BufferDesc::transports.
    ASSERT_TRUE(
        engine->registerLocalMemory(ext_buf, 2 * kGranularity, kLocalReadWrite)
            .ok());
    EXPECT_EQ(ubmem::mock::loopbackStats().export_useraddr_calls, 0u);

    // Explicit UBMEM global registration on an overlapping 2 MiB subrange MUST
    // be rejected to prevent obmm_export_useraddr from colliding with HP_TCP.
    MemoryOptions ubmem_opts;
    ubmem_opts.type = TransportType::UBMEM;
    ubmem_opts.perm = kGlobalReadWrite;
    EXPECT_TRUE(
        engine->registerLocalMemory(ext_buf, kGranularity, ubmem_opts)
            .IsInvalidArgument());
    EXPECT_EQ(ubmem::mock::loopbackStats().export_useraddr_calls, 0u);

    // UNSPEC global registration on the overlapping 2 MiB subrange MUST skip
    // obmm_export_useraddr (and fail because HP_TCP rejects overlapping
    // buffers rather than silently publishing an empty-transport entry).
    MemoryOptions unspec_opts;
    unspec_opts.type = TransportType::UNSPEC;
    unspec_opts.perm = kGlobalReadWrite;
    EXPECT_TRUE(
        engine->registerLocalMemory(ext_buf, kGranularity, unspec_opts)
            .IsInvalidArgument());
    EXPECT_EQ(ubmem::mock::loopbackStats().export_useraddr_calls, 0u);

    ASSERT_TRUE(engine->unregisterLocalMemory(ext_buf, 2 * kGranularity).ok());

    // Once all HP_TCP local/global registrations are removed, UBMEM useraddr
    // export succeeds cleanly.
    ASSERT_TRUE(
        engine->registerLocalMemory(ext_buf, kGranularity, ubmem_opts).ok());
    EXPECT_EQ(ubmem::mock::loopbackStats().export_useraddr_calls, 1u);
    ASSERT_TRUE(engine->unregisterLocalMemory(ext_buf, kGranularity).ok());
    EXPECT_EQ(ubmem::mock::loopbackStats().unexport_calls, 1u);

    std::free(ext_buf);
}

TEST_F(UbMemLoopbackEngineTest,
       DuplicateUnspecUserAddrRegistrationAndMixedBatchValidation) {
    auto cfg = makeUbMemConfig(/*enable_tcp=*/false);
    cfg->set("transports/hp_tcp/enable", true);
    cfg->set("transports/ubmem/enable_useraddr_export", true);
    auto engine = std::make_unique<TransferEngine>(cfg);
    ASSERT_TRUE(engine->available());

    void* ext_buf1 = nullptr;
    void* ext_buf2 = nullptr;
    ASSERT_EQ(posix_memalign(&ext_buf1, kGranularity, kGranularity), 0);
    ASSERT_EQ(posix_memalign(&ext_buf2, kGranularity, kGranularity), 0);
    std::memset(ext_buf1, 0, kGranularity);
    std::memset(ext_buf2, 0, kGranularity);

    std::vector<uint8_t> normal_backing(128u * 1024u, 0);
    void* normal_buf = normal_backing.data() + 64;
    constexpr size_t kNormalLen = 64u * 1024u;

    // 1. Duplicate UNSPEC registration of an already useraddr-exported buffer
    // must reuse SegmentTracker ref-counting (both standalone and in a batch).
    ASSERT_TRUE(
        engine->registerLocalMemory(ext_buf1, kGranularity, kGlobalReadWrite)
            .ok());
    EXPECT_EQ(ubmem::mock::loopbackStats().export_useraddr_calls, 1u);

    ASSERT_TRUE(
        engine->registerLocalMemory(ext_buf1, kGranularity, kGlobalReadWrite)
            .ok());
    EXPECT_EQ(ubmem::mock::loopbackStats().export_useraddr_calls, 1u);

    ASSERT_TRUE(engine
                    ->registerLocalMemory({ext_buf1, normal_buf},
                                          {kGranularity, kNormalLen},
                                          kGlobalReadWrite)
                    .ok());
    EXPECT_EQ(ubmem::mock::loopbackStats().export_useraddr_calls, 1u);

    // Ref-count is 3: first two unregisters keep the export live, 3rd removes.
    ASSERT_TRUE(engine->unregisterLocalMemory(ext_buf1, kGranularity).ok());
    EXPECT_EQ(ubmem::mock::loopbackStats().unexport_calls, 0u);
    ASSERT_TRUE(engine->unregisterLocalMemory(ext_buf1, kGranularity).ok());
    EXPECT_EQ(ubmem::mock::loopbackStats().unexport_calls, 0u);
    ASSERT_TRUE(engine->unregisterLocalMemory(ext_buf1, kGranularity).ok());
    EXPECT_EQ(ubmem::mock::loopbackStats().unexport_calls, 1u);
    ASSERT_TRUE(engine->unregisterLocalMemory(normal_buf, kNormalLen).ok());

    // 2. Mixed batch combining an aligned 2 MiB useraddr range and an
    // overlapping unaligned 64 KiB subrange leaves the subrange without any
    // usable transport: must fail and roll back cleanly in both orders.
    void* unaligned_sub = static_cast<uint8_t*>(ext_buf2) + 4096;
    const auto before_mixed = ubmem::mock::loopbackStats();
    EXPECT_TRUE(engine
                    ->registerLocalMemory({ext_buf2, unaligned_sub},
                                          {kGranularity, kNormalLen},
                                          kGlobalReadWrite)
                    .IsInvalidArgument());
    const auto after_mixed1 = ubmem::mock::loopbackStats();
    EXPECT_EQ(after_mixed1.export_useraddr_calls,
              before_mixed.export_useraddr_calls + 1u);
    EXPECT_EQ(after_mixed1.unexport_calls, before_mixed.unexport_calls + 1u);

    EXPECT_TRUE(engine
                    ->registerLocalMemory({unaligned_sub, ext_buf2},
                                          {kNormalLen, kGranularity},
                                          kGlobalReadWrite)
                    .IsInvalidArgument());
    const auto after_mixed2 = ubmem::mock::loopbackStats();
    EXPECT_EQ(after_mixed2.export_useraddr_calls,
              after_mixed1.export_useraddr_calls + 1u);
    EXPECT_EQ(after_mixed2.unexport_calls, after_mixed1.unexport_calls + 1u);

    SegmentInfo seg_info;
    ASSERT_TRUE(engine->getSegmentInfo(LOCAL_SEGMENT_ID, seg_info).ok());
    EXPECT_TRUE(seg_info.buffers.empty());

    // 3. Separate registration of an unaligned overlapping subrange after
    // ext_buf2 is exported must also be rejected instead of publishing an
    // empty-transport BufferDesc.
    ASSERT_TRUE(
        engine->registerLocalMemory(ext_buf2, kGranularity, kGlobalReadWrite)
            .ok());
    EXPECT_TRUE(
        engine->registerLocalMemory(unaligned_sub, kNormalLen, kGlobalReadWrite)
            .IsInvalidArgument());
    ASSERT_TRUE(engine->unregisterLocalMemory(ext_buf2, kGranularity).ok());

    std::free(ext_buf2);
    std::free(ext_buf1);
}

TEST_F(UbMemLoopbackEngineTest,
       ConcurrentRegistrationSerializesWarmupAndUserAddrExport) {
    auto cfg = makeUbMemConfig(/*enable_tcp=*/false);
    cfg->set("transports/hp_tcp/enable", true);
    cfg->set("transports/ubmem/enable_useraddr_export", true);
    auto engine = std::make_unique<TransferEngine>(cfg);
    ASSERT_TRUE(engine->available());

    void* ext_buf = nullptr;
    ASSERT_EQ(posix_memalign(&ext_buf, kGranularity, kGranularity), 0);
    ASSERT_NE(ext_buf, nullptr);
    std::memset(ext_buf, 0, kGranularity);

    for (int iter = 0; iter < 16; ++iter) {
        std::atomic<bool> go{false};
        Status ubmem_status = Status::InternalError("unset");
        Status hptcp_status = Status::InternalError("unset");

        std::thread t_ubmem([&] {
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            MemoryOptions opts;
            opts.type = TransportType::UBMEM;
            opts.perm = kGlobalReadWrite;
            ubmem_status =
                engine->registerLocalMemory(ext_buf, kGranularity, opts);
        });
        std::thread t_hptcp([&] {
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            MemoryOptions opts;
            opts.type = TransportType::HP_TCP;
            opts.perm = (iter % 2 == 0) ? kGlobalReadWrite : kLocalReadWrite;
            hptcp_status =
                engine->registerLocalMemory(ext_buf, kGranularity, opts);
        });

        go.store(true, std::memory_order_release);
        t_ubmem.join();
        t_hptcp.join();

        // Mutual exclusion: both transports must never hold the same external
        // range simultaneously.
        EXPECT_FALSE(ubmem_status.ok() && hptcp_status.ok()) << "iter=" << iter;
        EXPECT_TRUE(ubmem_status.ok() || hptcp_status.ok()) << "iter=" << iter;
        ASSERT_TRUE(engine->unregisterLocalMemory(ext_buf, kGranularity).ok());
    }

    const auto stats = ubmem::mock::loopbackStats();
    EXPECT_EQ(stats.export_useraddr_calls, stats.unexport_calls);
    std::free(ext_buf);
}

TEST_F(UbMemLoopbackEngineTest,
       ProcessWideUserAddrGuardIsolatesAcrossEnginesInSameProcess) {
    // engineA has UBMEM + useraddr export; engineB has ONLY HP_TCP (UBMEM off).
    auto cfg_ubmem = makeUbMemConfig(/*enable_tcp=*/false);
    cfg_ubmem->set("transports/ubmem/enable_useraddr_export", true);
    auto engine_a = std::make_unique<TransferEngine>(cfg_ubmem);

    auto cfg_hptcp = makeUbMemConfig(/*enable_tcp=*/false);
    cfg_hptcp->set("transports/ubmem/enable", false);
    cfg_hptcp->set("transports/hp_tcp/enable", true);
    auto engine_b = std::make_unique<TransferEngine>(cfg_hptcp);
    auto peer_hptcp = std::make_unique<TransferEngine>(cfg_hptcp);

    ASSERT_TRUE(engine_a->available());
    ASSERT_TRUE(engine_b->available());
    ASSERT_TRUE(peer_hptcp->available());

    void* ext_buf1 = nullptr;
    void* ext_buf2 = nullptr;
    ASSERT_EQ(posix_memalign(&ext_buf1, kGranularity, kGranularity), 0);
    ASSERT_EQ(posix_memalign(&ext_buf2, kGranularity, kGranularity), 0);
    std::memset(ext_buf1, 0x11, kGranularity);
    std::memset(ext_buf2, 0x22, kGranularity);

    std::vector<uint8_t> peer_dst(65536, 0);
    ASSERT_TRUE(
        peer_hptcp
            ->registerLocalMemory(peer_dst.data(), peer_dst.size(),
                                  kGlobalReadWrite)
            .ok());

    // Order 1: engineB registers ext_buf1 on HP_TCP (kLocalReadWrite) ->
    // engineA MUST refuse obmm_export_useraddr on ext_buf1 across engines.
    ASSERT_TRUE(
        engine_b->registerLocalMemory(ext_buf1, kGranularity, kLocalReadWrite)
            .ok());
    MemoryOptions ubmem_opts;
    ubmem_opts.type = TransportType::UBMEM;
    ubmem_opts.perm = kGlobalReadWrite;
    EXPECT_TRUE(
        engine_a->registerLocalMemory(ext_buf1, kGranularity, ubmem_opts)
            .IsInvalidArgument());
    EXPECT_EQ(ubmem::mock::loopbackStats().export_useraddr_calls, 0u);
    ASSERT_TRUE(engine_b->unregisterLocalMemory(ext_buf1, kGranularity).ok());

    // Once engineB releases ext_buf1, engineA can export it cleanly.
    ASSERT_TRUE(
        engine_a->registerLocalMemory(ext_buf1, kGranularity, ubmem_opts).ok());
    EXPECT_EQ(ubmem::mock::loopbackStats().export_useraddr_calls, 1u);
    ASSERT_TRUE(engine_a->unregisterLocalMemory(ext_buf1, kGranularity).ok());

    // Order 2: engineA exports ext_buf2 via obmm_export_useraddr ->
    // engineB (with UBMEM disabled!) MUST refuse registering ext_buf2 on
    // HP_TCP AND MUST refuse routing ext_buf2 as request.source on HP_TCP.
    ASSERT_TRUE(
        engine_a->registerLocalMemory(ext_buf2, kGranularity, ubmem_opts).ok());
    EXPECT_TRUE(
        engine_b->registerLocalMemory(ext_buf2, kGranularity, kLocalReadWrite)
            .IsInvalidArgument());
    EXPECT_TRUE(
        engine_b->registerLocalMemory(ext_buf2, kGranularity, kGlobalReadWrite)
            .IsInvalidArgument());

    SegmentID peer_seg = 0;
    ASSERT_TRUE(
        engine_b->openSegment(peer_seg, peer_hptcp->getSegmentName()).ok());
    Request hptcp_req{};
    hptcp_req.opcode = Request::WRITE;
    hptcp_req.source = ext_buf2;
    hptcp_req.target_id = peer_seg;
    hptcp_req.target_offset = reinterpret_cast<uint64_t>(peer_dst.data());
    hptcp_req.length = peer_dst.size();
    hptcp_req.transport_hint = TransportType::HP_TCP;
    EXPECT_NE(runRequests(*engine_b, {hptcp_req}, 5000), 1);

    // After engineA unexports ext_buf2, engineB can register and transfer it.
    ASSERT_TRUE(engine_a->unregisterLocalMemory(ext_buf2, kGranularity).ok());
    ASSERT_TRUE(
        engine_b->registerLocalMemory(ext_buf2, kGranularity, kLocalReadWrite)
            .ok());
    ASSERT_EQ(runRequests(*engine_b, {hptcp_req}), 1);
    EXPECT_EQ(std::memcmp(peer_dst.data(), ext_buf2, peer_dst.size()), 0);

    ASSERT_TRUE(engine_b->closeSegment(peer_seg).ok());
    ASSERT_TRUE(engine_b->unregisterLocalMemory(ext_buf2, kGranularity).ok());
    ASSERT_TRUE(
        peer_hptcp->unregisterLocalMemory(peer_dst.data(), peer_dst.size())
            .ok());
    std::free(ext_buf2);
    std::free(ext_buf1);
}

TEST_F(UbMemLoopbackEngineTest,
       SingleConsumerWritesTwoIndependentProvidersWithoutMockAliasing) {
    auto provider1 =
        std::make_unique<TransferEngine>(makeUbMemConfig(/*enable_tcp=*/false));
    auto provider2 =
        std::make_unique<TransferEngine>(makeUbMemConfig(/*enable_tcp=*/false));
    auto consumer =
        std::make_unique<TransferEngine>(makeUbMemConfig(/*enable_tcp=*/false));
    ASSERT_TRUE(provider1->available());
    ASSERT_TRUE(provider2->available());
    ASSERT_TRUE(consumer->available());

    void* pool1 = nullptr;
    void* pool2 = nullptr;
    ASSERT_TRUE(
        provider1->allocateLocalMemory(&pool1, kManagedPoolSize, "cpu:0").ok());
    ASSERT_TRUE(
        provider2->allocateLocalMemory(&pool2, kManagedPoolSize, "cpu:0").ok());
    std::memset(pool1, 0, kManagedPoolSize);
    std::memset(pool2, 0, kManagedPoolSize);

    // provider1 publishes TWO subranges from its pool (must share 1 import);
    // provider2 publishes its own first pool (must NOT alias provider1!).
    auto* p1_sub_a = static_cast<uint8_t*>(pool1);
    auto* p1_sub_b = static_cast<uint8_t*>(pool1) + 2u * 1024u * 1024u;
    constexpr size_t kSubLen = 1024u * 1024u;
    ASSERT_TRUE(
        provider1->registerLocalMemory(p1_sub_a, kSubLen, kGlobalReadWrite)
            .ok());
    ASSERT_TRUE(
        provider1->registerLocalMemory(p1_sub_b, kSubLen, kGlobalReadWrite)
            .ok());
    ASSERT_TRUE(
        provider2->registerLocalMemory(pool2, kSubLen, kGlobalReadWrite).ok());

    constexpr size_t kXferLen = 65536;
    std::vector<uint8_t> pat_a(kXferLen, 0x1A);
    std::vector<uint8_t> pat_b(kXferLen, 0x2B);
    std::vector<uint8_t> pat_c(kXferLen, 0x3C);
    std::vector<uint8_t> readback(kXferLen, 0);
    ASSERT_TRUE(
        consumer->registerLocalMemory(pat_a.data(), kXferLen, kLocalReadWrite)
            .ok());
    ASSERT_TRUE(
        consumer->registerLocalMemory(pat_b.data(), kXferLen, kLocalReadWrite)
            .ok());
    ASSERT_TRUE(
        consumer->registerLocalMemory(pat_c.data(), kXferLen, kLocalReadWrite)
            .ok());
    ASSERT_TRUE(consumer
                    ->registerLocalMemory(readback.data(), kXferLen,
                                          kLocalReadWrite)
                    .ok());

    SegmentID seg1 = 0;
    SegmentID seg2 = 0;
    ASSERT_TRUE(
        consumer->openSegment(seg1, provider1->getSegmentName()).ok());
    ASSERT_TRUE(
        consumer->openSegment(seg2, provider2->getSegmentName()).ok());

    Request req1a{};
    req1a.opcode = Request::WRITE;
    req1a.source = pat_a.data();
    req1a.target_id = seg1;
    req1a.target_offset = reinterpret_cast<uint64_t>(p1_sub_a);
    req1a.length = kXferLen;

    Request req1b{};
    req1b.opcode = Request::WRITE;
    req1b.source = pat_b.data();
    req1b.target_id = seg1;
    req1b.target_offset = reinterpret_cast<uint64_t>(p1_sub_b);
    req1b.length = kXferLen;

    Request req2{};
    req2.opcode = Request::WRITE;
    req2.source = pat_c.data();
    req2.target_id = seg2;
    req2.target_offset = reinterpret_cast<uint64_t>(pool2);
    req2.length = kXferLen;
    ASSERT_EQ(runRequests(*consumer, {req1a, req1b, req2}), 1);

    // Zero cross-talk between provider1 and provider2; exactly 2 physical
    // imports (1 shared by provider1's two subranges, 1 for provider2).
    EXPECT_EQ(std::memcmp(p1_sub_a, pat_a.data(), kXferLen), 0);
    EXPECT_EQ(std::memcmp(p1_sub_b, pat_b.data(), kXferLen), 0);
    EXPECT_EQ(std::memcmp(pool2, pat_c.data(), kXferLen), 0);
    EXPECT_EQ(ubmem::mock::loopbackStats().import_calls, 2u);

    Request read2 = req2;
    read2.opcode = Request::READ;
    read2.source = readback.data();
    ASSERT_EQ(runRequests(*consumer, {read2}), 1);
    EXPECT_EQ(readback, pat_c);

    ASSERT_TRUE(consumer->closeSegment(seg1).ok());
    ASSERT_TRUE(consumer->closeSegment(seg2).ok());
    EXPECT_EQ(ubmem::mock::loopbackStats().unimport_calls, 2u);

    // Transfers on closed handles must fail without creating new imports.
    EXPECT_NE(runRequests(*consumer, {req1a}, 2000), 1);
    EXPECT_EQ(ubmem::mock::loopbackStats().import_calls, 2u);

    ASSERT_TRUE(consumer->unregisterLocalMemory(pat_a.data(), kXferLen).ok());
    ASSERT_TRUE(consumer->unregisterLocalMemory(pat_b.data(), kXferLen).ok());
    ASSERT_TRUE(consumer->unregisterLocalMemory(pat_c.data(), kXferLen).ok());
    ASSERT_TRUE(
        consumer->unregisterLocalMemory(readback.data(), kXferLen).ok());
    ASSERT_TRUE(provider1->unregisterLocalMemory(p1_sub_a, kSubLen).ok());
    ASSERT_TRUE(provider1->unregisterLocalMemory(p1_sub_b, kSubLen).ok());
    ASSERT_TRUE(provider2->unregisterLocalMemory(pool2, kSubLen).ok());
    ASSERT_TRUE(provider1->freeLocalMemory(pool1).ok());
    ASSERT_TRUE(provider2->freeLocalMemory(pool2).ok());
}

// ylt's coro_io::create_io_context_pool() captures a strong shared_ptr to the
// pool inside a detached runner thread, so GetTransferEngineRpcClientIoContextPool
// never destructs at exit() and its epoll threads can race with libasio.so's
// posix_tss_ptr static destructor during __cxa_finalize. Stop and join the
// shared client pool cleanly once all tests finish.
class CoroIoTeardownEnv final : public ::testing::Environment {
   public:
    void TearDown() override {
        mooncake::GetTransferEngineRpcClientIoContextPool().stop(
            /*force=*/true);
    }
};

const auto* const kCoroIoTeardownEnv =
    ::testing::AddGlobalTestEnvironment(new CoroIoTeardownEnv());

}  // namespace
}  // namespace tent
}  // namespace mooncake
