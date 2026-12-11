// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>
#include <unistd.h>

#include <array>
#include <cstdint>
#include <cstring>
#include <limits>
#include <string>
#include <thread>
#include <filesystem>
#include <fstream>

#include "loopback_obmm_adapter.h"
#include "tent/common/config.h"
#include "tent/transport/ubmem/metadata.h"
#include "tent/transport/ubmem/obmm_abi.h"
#include "tent/transport/ubmem/obmm_adapter.h"
#include "tent/transport/ubmem/params.h"

namespace mooncake::tent::ubmem {
namespace {

// Mirrors official <libobmm.h> `struct obmm_mem_desc` with flexible array
// `uint8_t priv[]` to verify byte-exact offset 62 packing even when built
// without OBMM SDK headers installed.
struct OfficialLayoutMirror {
    uint64_t addr;
    uint64_t length;
    uint8_t seid[16];
    uint8_t deid[16];
    uint32_t tokenid;
    uint32_t scna;
    uint32_t dcna;
    uint16_t priv_len;
#if defined(__GNUC__) || defined(__clang__)
    __extension__ uint8_t priv[];
#else
    uint8_t priv[1];
#endif
};

static_assert(offsetof(OfficialLayoutMirror, priv) == kObmmPrivOffset,
              "kObmmPrivOffset must match flexible-array priv[] offset (62)");
static_assert(sizeof(OfficialLayoutMirror) == sizeof(RawObmmMemDescHeader),
              "RawObmmMemDescHeader sizeof must match struct obmm_mem_desc");

TEST(UbMemAbiTest, PackUnpackMatchesFlexibleArrayOffset62) {
    ObmmMemDesc src{};
    src.addr = 0x123456789000ULL;
    src.length = 4u * 1024u * 1024u;
    for (size_t i = 0; i < 16; ++i) {
        src.seid[i] = static_cast<uint8_t>(0x10 + i);
        src.deid[i] = static_cast<uint8_t>(0xA0 + i);
    }
    src.tokenid = 0xCAFEBABEu;
    src.scna = 0x11u;
    src.dcna = 0x22u;
    const char kPriv[] = "priv-at-62";
    src.priv_len = static_cast<uint16_t>(sizeof(kPriv) - 1);
    std::memcpy(src.priv, kPriv, src.priv_len);

    alignas(OfficialLayoutMirror) uint8_t raw[kObmmRawDescMaxBytes]{};
    packRawObmmMemDesc(src, raw, sizeof(raw));

    const auto* mirrored = reinterpret_cast<const OfficialLayoutMirror*>(raw);
    EXPECT_EQ(mirrored->addr, src.addr);
    EXPECT_EQ(mirrored->length, src.length);
    EXPECT_EQ(std::memcmp(mirrored->seid, src.seid, 16), 0);
    EXPECT_EQ(std::memcmp(mirrored->deid, src.deid, 16), 0);
    EXPECT_EQ(mirrored->tokenid, src.tokenid);
    EXPECT_EQ(mirrored->scna, src.scna);
    EXPECT_EQ(mirrored->dcna, src.dcna);
    EXPECT_EQ(mirrored->priv_len, src.priv_len);
    EXPECT_EQ(std::memcmp(mirrored->priv, kPriv, src.priv_len), 0);
    // Explicitly check byte 62 and 63 (inside 64-byte header tail padding).
    EXPECT_EQ(raw[62], static_cast<uint8_t>('p'));
    EXPECT_EQ(raw[63], static_cast<uint8_t>('r'));

    ObmmMemDesc dst{};
    ASSERT_TRUE(unpackRawObmmMemDesc(raw, sizeof(raw), dst).ok());
    EXPECT_EQ(dst.addr, src.addr);
    EXPECT_EQ(dst.length, src.length);
    EXPECT_EQ(dst.priv_len, src.priv_len);
    EXPECT_EQ(std::memcmp(dst.priv, kPriv, src.priv_len), 0);
}

TEST(UbMemParamsTest, DefaultsMatchDesignSpec) {
    Config conf;
    UbMemParams params;
    ASSERT_TRUE(UbMemParams::FromConfig(conf, params).ok());

    EXPECT_FALSE(params.enable);
    EXPECT_EQ(params.lib_path, "libobmm.so");
    EXPECT_EQ(params.accel_lib_path, "libobmm-accel.so");
    EXPECT_FALSE(params.use_accel);
    EXPECT_EQ(params.dev_path_prefix, "/dev/obmm_shmdev");
    EXPECT_EQ(params.ubc_sysfs_root, "/sys/devices");
    EXPECT_TRUE(params.local_cacheable);
    EXPECT_FALSE(params.remote_cacheable);
    EXPECT_FALSE(params.allow_cc_cc_without_ownership);
    EXPECT_FALSE(params.export_fast);
    EXPECT_EQ(params.export_flags_override, 0u);
    EXPECT_EQ(params.import_flags_override, 0u);
    EXPECT_EQ(params.export_granularity_bytes, 2u * 1024u * 1024u);
    EXPECT_FALSE(params.enable_useraddr_export);
    EXPECT_EQ(params.default_numa_node, -1);
    EXPECT_EQ(params.base_dist, 0);
    EXPECT_FALSE(params.has_local_eid);
    EXPECT_FALSE(params.has_local_cna);
    EXPECT_FALSE(params.has_import_pa_offset);
    EXPECT_EQ(params.import_pa_offset, 0);
    EXPECT_FALSE(params.allow_identity_import_pa);
    EXPECT_EQ(params.worker_count, 4u);
    EXPECT_EQ(params.async_threshold_bytes, 256u * 1024u);
    EXPECT_EQ(params.slice_size_bytes, 1024u * 1024u);
    EXPECT_EQ(params.max_pending_tasks, 4096u);
    EXPECT_EQ(params.max_imported_mappings_per_peer, 64u);

    EXPECT_EQ(params.effectiveExportFlags(), kObmmExportFlagAllowMmap);
    EXPECT_EQ(params.effectiveImportFlags(), kObmmImportFlagAllowMmap);
}

TEST(UbMemParamsTest, ValidOverridesControllerAndPaTranslation) {
    Config conf;
    ASSERT_TRUE(conf.load(R"json({
        "transports": {
            "ubmem": {
                "enable": true,
                "lib_path": "/opt/obmm/libobmm.so",
                "accel_lib_path": "/opt/obmm/libobmm-accel.so",
                "use_accel": true,
                "dev_path_prefix": "/dev/custom_obmm_",
                "local_cacheable": false,
                "remote_cacheable": true,
                "allow_cc_cc_without_ownership": true,
                "export_fast": true,
                "export_granularity_bytes": 4194304,
                "enable_useraddr_export": false,
                "default_numa_node": 1,
                "base_dist": 20,
                "local_eid": "010000000000000000000000000000aa",
                "local_cna": 42,
                "numa_controllers": {
                    "0": {"eid": "020000000000000000000000000000bb", "cna": 7}
                },
                "import_pa_offset": 4096,
                "peer_import_pa_map": {
                    "peer_a": {"pa_base": 1099511627776, "uba_base": 65536, "size": 1048576}
                },
                "worker_count": 0,
                "async_threshold_bytes": 65536,
                "slice_size_bytes": 524288,
                "max_pending_tasks": 128,
                "max_imported_mappings_per_peer": 16
            }
        }
    })json")
                    .ok());

    UbMemParams params;
    ASSERT_TRUE(UbMemParams::FromConfig(conf, params).ok());
    EXPECT_TRUE(params.enable);
    EXPECT_EQ(params.lib_path, "/opt/obmm/libobmm.so");
    EXPECT_EQ(params.accel_lib_path, "/opt/obmm/libobmm-accel.so");
    EXPECT_TRUE(params.use_accel);
    EXPECT_EQ(params.dev_path_prefix, "/dev/custom_obmm_");
    EXPECT_FALSE(params.local_cacheable);
    EXPECT_TRUE(params.remote_cacheable);
    EXPECT_TRUE(params.export_fast);
    EXPECT_EQ(params.export_granularity_bytes, 4u * 1024u * 1024u);
    EXPECT_FALSE(params.enable_useraddr_export);
    EXPECT_EQ(params.default_numa_node, 1);
    EXPECT_EQ(params.base_dist, 20);
    EXPECT_TRUE(params.has_local_eid);
    EXPECT_EQ(params.local_eid[0], 0x01);
    EXPECT_EQ(params.local_eid[15], 0xAA);
    EXPECT_TRUE(params.has_local_cna);
    EXPECT_EQ(params.local_cna, 42u);

    ObmmControllerInfo ctrl{};
    ASSERT_TRUE(params.lookupConfiguredController(0, ctrl));
    EXPECT_EQ(ctrl.eid[0], 0x02);
    EXPECT_EQ(ctrl.cna, 7u);
    ASSERT_TRUE(params.lookupConfiguredController(1, ctrl));
    EXPECT_EQ(ctrl.eid[0], 0x01);
    EXPECT_EQ(ctrl.cna, 42u);

    uint64_t translated = 0;
    ASSERT_TRUE(params
                    .translateImportAddress("peer_a", "", 65536 + 8192, 4096,
                                            translated)
                    .ok());
    EXPECT_EQ(translated, 1099511627776ULL + 8192ULL);
    // Out-of-window range must fail.
    EXPECT_TRUE(params
                    .translateImportAddress("peer_a", "", 65536 + 1048576, 4096,
                                            translated)
                    .IsInvalidArgument());
    // When peer_import_pa_map is configured, an unmatched peer must fail closed
    // instead of silently falling back to provider UBA (even with identity
    // fallback requested).
    EXPECT_TRUE(params
                    .translateImportAddress("other_peer", "", 10000, 4096,
                                            translated,
                                            /*allow_identity_fallback=*/true)
                    .IsInvalidArgument());

    // Without peer_import_pa_map, explicit import_pa_offset translates UBA->PA.
    {
        UbMemParams offset_params;
        offset_params.has_import_pa_offset = true;
        offset_params.import_pa_offset = 4096;
        ASSERT_TRUE(offset_params
                        .translateImportAddress("other_peer", "", 10000, 4096,
                                                translated)
                        .ok());
        EXPECT_EQ(translated, 14096ULL);
    }

    // Without any PA configuration, real OBMM translation must fail closed
    // rather than silently reusing provider UBA.
    {
        UbMemParams default_params;
        EXPECT_TRUE(default_params
                        .translateImportAddress("peer_x", "", 0x20000000ULL,
                                                4096, translated)
                        .IsInvalidArgument());
        default_params.allow_identity_import_pa = true;
        ASSERT_TRUE(default_params
                        .translateImportAddress("peer_x", "", 0x20000000ULL,
                                                4096, translated)
                        .ok());
        EXPECT_EQ(translated, 0x20000000ULL);
    }

    EXPECT_EQ(params.effectiveExportFlags(),
              kObmmExportFlagAllowMmap | kObmmExportFlagFast);

    conf.set("transports/ubmem/export_flags_override",
             static_cast<uint64_t>(kObmmExportFlagAllowMmap));
    conf.set("transports/ubmem/import_flags_override",
             static_cast<uint64_t>(kObmmImportFlagAllowMmap));
    ASSERT_TRUE(UbMemParams::FromConfig(conf, params).ok());
    EXPECT_EQ(params.effectiveExportFlags(), kObmmExportFlagAllowMmap);
    EXPECT_EQ(params.effectiveImportFlags(), kObmmImportFlagAllowMmap);
}

TEST(UbMemParamsTest, RejectsInvalidValuesAndUncheckedCcCc) {
    // Any writable remote_cacheable=true (including NC provider + CC consumer,
    // where two CC consumers could otherwise violate OBMM multi-host
    // ownership) must be rejected without explicit hardware coherency opt-in.
    for (bool local_cc : {true, false}) {
        Config conf;
        conf.set("transports/ubmem/local_cacheable", local_cc);
        conf.set("transports/ubmem/remote_cacheable", true);
        UbMemParams params;
        EXPECT_TRUE(UbMemParams::FromConfig(conf, params).IsInvalidArgument());

        conf.set("transports/ubmem/allow_cc_cc_without_ownership", true);
        ASSERT_TRUE(UbMemParams::FromConfig(conf, params).ok());
        EXPECT_TRUE(params.allow_cc_cc_without_ownership);
    }
    // Invalid export_flags_override (missing ALLOW_MMAP or unknown bits).
    for (uint64_t bad_export_flags :
         {static_cast<uint64_t>(kObmmExportFlagFast), uint64_t{0x4},
          uint64_t{0x1234}}) {
        Config conf;
        conf.set("transports/ubmem/export_flags_override", bad_export_flags);
        UbMemParams params;
        EXPECT_TRUE(UbMemParams::FromConfig(conf, params).IsInvalidArgument());
    }
    // Invalid import_flags_override (missing ALLOW_MMAP, PREIMPORT,
    // NUMA_REMOTE, or unknown bits).
    for (uint64_t bad_import_flags :
         {static_cast<uint64_t>(kObmmImportFlagPreimport),
          static_cast<uint64_t>(kObmmImportFlagAllowMmap |
                                kObmmImportFlagPreimport),
          static_cast<uint64_t>(kObmmImportFlagAllowMmap |
                                kObmmImportFlagNumaRemote),
          uint64_t{0x5678}}) {
        Config conf;
        conf.set("transports/ubmem/import_flags_override", bad_import_flags);
        UbMemParams params;
        EXPECT_TRUE(UbMemParams::FromConfig(conf, params).IsInvalidArgument());
    }
    // All-zero local_eid must be rejected.
    {
        Config conf;
        ASSERT_TRUE(
            conf.load(
                    R"({"transports":{"ubmem":{"local_eid":"00000000000000000000000000000000"}}})")
                .ok());
        UbMemParams params;
        EXPECT_TRUE(UbMemParams::FromConfig(conf, params).IsInvalidArgument());
    }
    {
        Config conf;
        ASSERT_TRUE(
            conf.load(R"({"transports":{"ubmem":{"enable":"yes"}}})").ok());
        UbMemParams params;
        EXPECT_TRUE(UbMemParams::FromConfig(conf, params).IsInvalidArgument());
    }
    {
        Config conf;
        ASSERT_TRUE(
            conf.load(
                    R"({"transports":{"ubmem":{"export_granularity_bytes":12345}}})")
                .ok());
        UbMemParams params;
        EXPECT_TRUE(UbMemParams::FromConfig(conf, params).IsInvalidArgument());
    }
    {
        Config conf;
        ASSERT_TRUE(
            conf.load(
                    R"({"transports":{"ubmem":{"export_granularity_bytes":2048}}})")
                .ok());
        UbMemParams params;
        EXPECT_TRUE(UbMemParams::FromConfig(conf, params).IsInvalidArgument());
    }
    {
        Config conf;
        ASSERT_TRUE(
            conf.load(R"({"transports":{"ubmem":{"worker_count":129}}})").ok());
        UbMemParams params;
        EXPECT_TRUE(UbMemParams::FromConfig(conf, params).IsInvalidArgument());
    }
    {
        Config conf;
        ASSERT_TRUE(
            conf.load(R"({"transports":{"ubmem":{"worker_count":-1}}})").ok());
        UbMemParams params;
        EXPECT_TRUE(UbMemParams::FromConfig(conf, params).IsInvalidArgument());
    }
    {
        Config conf;
        ASSERT_TRUE(
            conf.load(R"({"transports":{"ubmem":{"slice_size_bytes":2048}}})")
                .ok());
        UbMemParams params;
        EXPECT_TRUE(UbMemParams::FromConfig(conf, params).IsInvalidArgument());
    }
    {
        Config conf;
        ASSERT_TRUE(
            conf.load(R"({"transports":{"ubmem":{"max_pending_tasks":0}}})")
                .ok());
        UbMemParams params;
        EXPECT_TRUE(UbMemParams::FromConfig(conf, params).IsInvalidArgument());
    }
    {
        Config conf;
        ASSERT_TRUE(
            conf.load(
                    R"({"transports":{"ubmem":{"max_imported_mappings_per_peer":0}}})")
                .ok());
        UbMemParams params;
        EXPECT_TRUE(UbMemParams::FromConfig(conf, params).IsInvalidArgument());
    }
    {
        Config conf;
        ASSERT_TRUE(
            conf.load(R"({"transports":{"ubmem":{"default_numa_node":-2}}})")
                .ok());
        UbMemParams params;
        EXPECT_TRUE(UbMemParams::FromConfig(conf, params).IsInvalidArgument());
    }
    {
        Config conf;
        ASSERT_TRUE(
            conf.load(R"({"transports":{"ubmem":{"base_dist":256}}})").ok());
        UbMemParams params;
        EXPECT_TRUE(UbMemParams::FromConfig(conf, params).IsInvalidArgument());
    }
    // Per obmm_import.md, base_dist in [1, 10] is invalid (only 0 or [11, 255]).
    for (int bad_dist : {1, 5, 10}) {
        Config conf;
        conf.set("transports/ubmem/base_dist", bad_dist);
        UbMemParams params;
        EXPECT_TRUE(UbMemParams::FromConfig(conf, params).IsInvalidArgument());
    }
    {
        Config conf;
        conf.set("transports/ubmem/base_dist", 11);
        UbMemParams params;
        EXPECT_TRUE(UbMemParams::FromConfig(conf, params).ok());
    }
    // local_cna without local_eid must be rejected.
    {
        Config conf;
        ASSERT_TRUE(
            conf.load(R"({"transports":{"ubmem":{"local_cna":7}}})").ok());
        UbMemParams params;
        EXPECT_TRUE(UbMemParams::FromConfig(conf, params).IsInvalidArgument());
    }
    {
        Config conf;
        ASSERT_TRUE(
            conf.load(R"({"transports":{"ubmem":{"lib_path":""}}})").ok());
        UbMemParams params;
        EXPECT_TRUE(UbMemParams::FromConfig(conf, params).IsInvalidArgument());
    }
}

TEST(UbMemParamsTest, NoCrossSocketControllerFallbackAndPaPrecedence) {
    Config conf;
    ASSERT_TRUE(conf.load(R"json({
        "transports": {
            "ubmem": {
                "numa_controllers": {
                    "0": {"eid": "020000000000000000000000000000bb", "cna": 7}
                },
                "peer_import_pa_map": {
                    "peer_seg_a": {"pa_base": 1048576, "uba_base": 4096, "size": 65536},
                    "0a000000000000000000000000000001": {"pa_base": 2097152, "uba_base": 4096, "size": 65536}
                }
            }
        }
    })json")
                    .ok());

    UbMemParams params;
    ASSERT_TRUE(UbMemParams::FromConfig(conf, params).ok());

    // Without a global local_eid override, requesting NUMA 1 must refuse
    // cross-socket fallback to NUMA 0.
    ObmmControllerInfo ctrl{};
    EXPECT_TRUE(params.lookupConfiguredController(0, ctrl));
    EXPECT_EQ(ctrl.cna, 7u);
    EXPECT_FALSE(params.lookupConfiguredController(1, ctrl));
    // Unspecified NUMA (-1) may pick the available controller.
    EXPECT_TRUE(params.lookupConfiguredController(-1, ctrl));

    // When both peer_segment_name and provider_deid_hex match entries in
    // peer_import_pa_map, peer_segment_name takes precedence.
    uint64_t pa = 0;
    ASSERT_TRUE(params
                    .translateImportAddress(
                        "peer_seg_a", "0a000000000000000000000000000001", 8192,
                        4096, pa)
                    .ok());
    EXPECT_EQ(pa, 1048576ULL + 4096ULL);

    // Unmatched segment name falls back to provider_deid_hex.
    ASSERT_TRUE(params
                    .translateImportAddress(
                        "other_seg", "0a000000000000000000000000000001", 8192,
                        4096, pa)
                    .ok());
    EXPECT_EQ(pa, 2097152ULL + 4096ULL);
}

UbMemBufferMetadata makeValidBufferMetadata() {
    UbMemBufferMetadata meta;
    meta.schema_version = UbMemBufferMetadata::kSchemaVersion;
    meta.abi_version = UbMemBufferMetadata::kAbiVersion;
    meta.generation = 42;
    meta.permission = kGlobalReadWrite;
    meta.base_addr = 0x7f0000200000ULL;
    meta.mapped_length = 4u * 1024u * 1024u;
    meta.mapping_offset = 1024u * 1024u;
    meta.mem_desc.addr = 0x1000000000ULL;
    meta.mem_desc.length = 4u * 1024u * 1024u;
    for (size_t i = 0; i < 16; ++i) {
        meta.mem_desc.seid[i] = static_cast<uint8_t>(i);
        meta.mem_desc.deid[i] = static_cast<uint8_t>(0xF0 + i);
    }
    meta.mem_desc.tokenid = 0xACFEu;
    meta.mem_desc.scna = 3u;
    meta.mem_desc.dcna = 7u;
    const char kPriv[] = "mock-priv";
    meta.mem_desc.priv_len = static_cast<uint16_t>(sizeof(kPriv) - 1);
    std::memcpy(meta.mem_desc.priv, kPriv, meta.mem_desc.priv_len);
    return meta;
}

TEST(UbMemMetadataTest, SegmentMetadataRoundTrips) {
    UbMemSegmentMetadata src;
    src.local_cacheable = true;
    src.remote_cacheable = false;

    std::string encoded;
    ASSERT_TRUE(encodeSegmentMetadata(src, encoded).ok());

    UbMemSegmentMetadata dst;
    ASSERT_TRUE(decodeSegmentMetadata(encoded, dst).ok());
    EXPECT_EQ(dst.schema_version, UbMemSegmentMetadata::kSchemaVersion);
    EXPECT_EQ(dst.protocol, "obmm");
    EXPECT_TRUE(dst.local_cacheable);
    EXPECT_FALSE(dst.remote_cacheable);

    // Reject float schema_version and oversized payload.
    {
        auto bad = nlohmann::json::parse(encoded);
        bad["schema_version"] = 1.5;
        EXPECT_TRUE(
            decodeSegmentMetadata(bad.dump(), dst).IsInvalidMetadataType());
    }
    EXPECT_TRUE(
        decodeSegmentMetadata(std::string(5000, ' '), dst).IsMalformedJson());
}

TEST(UbMemMetadataTest, BufferMetadataRoundTripsWithSubrangeAndPriv) {
    const auto src = makeValidBufferMetadata();
    std::string encoded;
    ASSERT_TRUE(encodeBufferMetadata(src, encoded).ok());

    UbMemBufferMetadata dst;
    ASSERT_TRUE(decodeBufferMetadata(encoded, 2u * 1024u * 1024u, dst).ok());
    EXPECT_EQ(dst.schema_version, src.schema_version);
    EXPECT_EQ(dst.abi_version, src.abi_version);
    EXPECT_EQ(dst.generation, src.generation);
    EXPECT_EQ(dst.permission, src.permission);
    EXPECT_EQ(dst.base_addr, src.base_addr);
    EXPECT_EQ(dst.mapped_length, src.mapped_length);
    EXPECT_EQ(dst.mapping_offset, src.mapping_offset);
    EXPECT_EQ(dst.mem_desc.addr, src.mem_desc.addr);
    EXPECT_EQ(dst.mem_desc.length, src.mem_desc.length);
    EXPECT_EQ(std::memcmp(dst.mem_desc.seid, src.mem_desc.seid, 16), 0);
    EXPECT_EQ(std::memcmp(dst.mem_desc.deid, src.mem_desc.deid, 16), 0);
    EXPECT_EQ(dst.mem_desc.tokenid, src.mem_desc.tokenid);
    EXPECT_EQ(dst.mem_desc.scna, src.mem_desc.scna);
    EXPECT_EQ(dst.mem_desc.dcna, src.mem_desc.dcna);
    EXPECT_EQ(dst.mem_desc.priv_len, src.mem_desc.priv_len);
    EXPECT_EQ(std::memcmp(dst.mem_desc.priv, src.mem_desc.priv,
                          src.mem_desc.priv_len),
              0);
}

TEST(UbMemMetadataTest, RejectsMalformedNarrowedAndOutOfBoundsMetadata) {
    UbMemBufferMetadata dst;
    EXPECT_TRUE(
        decodeBufferMetadata("not-json", 4096, dst).IsMalformedJson());
    // Oversized JSON rejected before parse.
    EXPECT_TRUE(decodeBufferMetadata(std::string(9000, ' '), 4096, dst)
                    .IsMalformedJson());

    auto valid = makeValidBufferMetadata();
    std::string encoded;
    ASSERT_TRUE(encodeBufferMetadata(valid, encoded).ok());

    // Float values must not be silently truncated to valid integers.
    {
        auto bad = nlohmann::json::parse(encoded);
        bad["schema_version"] = 1.9;
        EXPECT_TRUE(decodeBufferMetadata(bad.dump(), 4096, dst)
                        .IsInvalidMetadataType());
    }
    {
        auto bad = nlohmann::json::parse(encoded);
        bad["permission"] = 2.0;
        EXPECT_TRUE(decodeBufferMetadata(bad.dump(), 4096, dst)
                        .IsInvalidMetadataType());
    }
    // Out-of-range uint32 and negative integers must be rejected before cast.
    {
        auto bad = nlohmann::json::parse(encoded);
        bad["schema_version"] = 4294967297ULL;  // wraps to 1 if narrowed
        EXPECT_TRUE(decodeBufferMetadata(bad.dump(), 4096, dst)
                        .IsInvalidMetadataType());
    }
    {
        auto bad = nlohmann::json::parse(encoded);
        bad["mem_desc"]["tokenid"] = -1;
        EXPECT_TRUE(decodeBufferMetadata(bad.dump(), 4096, dst)
                        .IsInvalidMetadataType());
    }
    {
        auto bad = nlohmann::json::parse(encoded);
        bad["mem_desc"]["scna"] = 4294967296ULL;
        EXPECT_TRUE(decodeBufferMetadata(bad.dump(), 4096, dst)
                        .IsInvalidMetadataType());
    }

    // Subrange exceeds mapped_length (1 MiB offset + 4 MiB > 4 MiB mapped).
    EXPECT_TRUE(decodeBufferMetadata(encoded, 4u * 1024u * 1024u, dst)
                    .IsInvalidMetadataType());

    // Overflow on mapping_offset + buffer_length.
    EXPECT_TRUE(
        decodeBufferMetadata(encoded, std::numeric_limits<uint64_t>::max(), dst)
            .IsInvalidMetadataType());

    // Unsupported schema_version.
    {
        auto bad = nlohmann::json::parse(encoded);
        bad["schema_version"] = 99;
        EXPECT_TRUE(decodeBufferMetadata(bad.dump(), 4096, dst)
                        .IsInvalidMetadataType());
    }
    // Unsupported abi_version.
    {
        auto bad = nlohmann::json::parse(encoded);
        bad["abi_version"] = 2;
        EXPECT_TRUE(decodeBufferMetadata(bad.dump(), 4096, dst)
                        .IsInvalidMetadataType());
    }
    // Zero generation.
    {
        auto bad = nlohmann::json::parse(encoded);
        bad["generation"] = 0;
        EXPECT_TRUE(decodeBufferMetadata(bad.dump(), 4096, dst)
                        .IsInvalidMetadataType());
    }
    // Wrong seid_hex length.
    {
        auto bad = nlohmann::json::parse(encoded);
        bad["mem_desc"]["seid_hex"] = "0011";
        EXPECT_TRUE(decodeBufferMetadata(bad.dump(), 4096, dst)
                        .IsInvalidMetadataType());
    }
    // Odd-length priv_hex.
    {
        auto bad = nlohmann::json::parse(encoded);
        bad["mem_desc"]["priv_hex"] = "abc";
        EXPECT_TRUE(decodeBufferMetadata(bad.dump(), 4096, dst)
                        .IsInvalidMetadataType());
    }
    // Oversized priv_hex (> kObmmMaxPrivLen bytes).
    {
        auto bad = nlohmann::json::parse(encoded);
        bad["mem_desc"]["priv_hex"] =
            std::string((kObmmMaxPrivLen + 1) * 2, 'A');
        EXPECT_TRUE(decodeBufferMetadata(bad.dump(), 4096, dst)
                        .IsInvalidMetadataType());
    }
    // Invalid permission.
    {
        auto bad = nlohmann::json::parse(encoded);
        bad["permission"] = 99;
        EXPECT_TRUE(decodeBufferMetadata(bad.dump(), 4096, dst)
                        .IsInvalidMetadataType());
    }
    // mem_desc.length != mapped_length.
    {
        auto bad = nlohmann::json::parse(encoded);
        bad["mem_desc"]["length"] = 2u * 1024u * 1024u;
        EXPECT_TRUE(decodeBufferMetadata(bad.dump(), 4096, dst)
                        .IsInvalidMetadataType());
    }
}

TEST(UbMemMetadataTest, PerBufferLocalCacheableAndAddressCrossValidation) {
    // 1. Per-buffer local_cacheable round-trip (true, false, and legacy
    // omitted field).
    for (bool cacheable : {true, false}) {
        auto src = makeValidBufferMetadata();
        src.has_local_cacheable = true;
        src.local_cacheable = cacheable;
        std::string encoded;
        ASSERT_TRUE(encodeBufferMetadata(src, encoded).ok());

        UbMemBufferMetadata dst;
        const uint64_t expected_addr = src.base_addr + src.mapping_offset;
        ASSERT_TRUE(
            decodeBufferMetadata(encoded, expected_addr, 4096, dst).ok());
        EXPECT_TRUE(dst.has_local_cacheable);
        EXPECT_EQ(dst.local_cacheable, cacheable);
    }
    {
        auto src = makeValidBufferMetadata();
        src.has_local_cacheable = false;
        std::string encoded;
        ASSERT_TRUE(encodeBufferMetadata(src, encoded).ok());
        auto parsed = nlohmann::json::parse(encoded);
        parsed.erase("local_cacheable");

        UbMemBufferMetadata dst;
        const uint64_t expected_addr = src.base_addr + src.mapping_offset;
        ASSERT_TRUE(
            decodeBufferMetadata(parsed.dump(), expected_addr, 4096, dst).ok());
        EXPECT_FALSE(dst.has_local_cacheable);

        parsed["local_cacheable"] = "yes";
        EXPECT_TRUE(
            decodeBufferMetadata(parsed.dump(), expected_addr, 4096, dst)
                .IsInvalidMetadataType());
    }

    // 2. Cross-field validation: base_addr + mapping_offset == buffer_addr
    // and overflow protection.
    {
        auto src = makeValidBufferMetadata();
        std::string encoded;
        ASSERT_TRUE(encodeBufferMetadata(src, encoded).ok());

        UbMemBufferMetadata dst;
        const uint64_t expected_addr = src.base_addr + src.mapping_offset;
        ASSERT_TRUE(
            decodeBufferMetadata(encoded, expected_addr, 4096, dst).ok());
        // Mismatched buffer_addr must fail.
        EXPECT_TRUE(
            decodeBufferMetadata(encoded, expected_addr + 4096, 4096, dst)
                .IsInvalidMetadataType());

        // Overflow on base_addr + mapping_offset must fail.
        auto overflow_meta = src;
        overflow_meta.base_addr = std::numeric_limits<uint64_t>::max() - 1024;
        overflow_meta.mapping_offset = 4096;
        EXPECT_TRUE(validateBufferMetadataAddress(overflow_meta, 3071)
                        .IsInvalidMetadataType());
        std::string overflow_encoded;
        ASSERT_TRUE(encodeBufferMetadata(overflow_meta, overflow_encoded).ok());
        EXPECT_TRUE(decodeBufferMetadata(overflow_encoded, 3071, 4096, dst)
                        .IsInvalidMetadataType());
    }
}

TEST(UbMemAdapterTest, UnavailableAdapterRejectsAllOperations) {
    auto adapter = createUnavailableObmmAdapter();
    ASSERT_NE(adapter, nullptr);
    EXPECT_FALSE(adapter->available());
    EXPECT_FALSE(adapter->hasAccelCopy());

    UbMemParams params;
    EXPECT_TRUE(adapter->initialize(params).IsDeviceNotFound());
    ObmmControllerInfo ctrl;
    EXPECT_TRUE(adapter->resolveLocalController(0, ctrl).IsDeviceNotFound());
    ObmmExportResult exported;
    EXPECT_TRUE(
        adapter->exportPool({2u * 1024u * 1024u}, 0, exported)
            .IsDeviceNotFound());
    EXPECT_TRUE(adapter->exportUserAddr(0, nullptr, 4096, 0, exported)
                    .IsDeviceNotFound());
    int numa = -1;
    uint64_t mem_id = 0;
    EXPECT_TRUE(adapter->importMemory(ObmmMemDesc{}, 0, 0, numa, mem_id)
                    .IsDeviceNotFound());
    void* addr = nullptr;
    EXPECT_TRUE(adapter->mapDevice(1, 4096, false, addr).IsDeviceNotFound());
    EXPECT_TRUE(
        adapter->accelMemcpy(nullptr, nullptr, 0, 1, 0).IsDeviceNotFound());
    EXPECT_TRUE(adapter->shutdown().ok());
}

TEST(UbMemAdapterTest, NativeUserAddrPreflightRejectsWorkerAndOrdinaryPages) {
    auto adapter = createDlopenObmmAdapter();
    UbMemParams params;
    params.lib_path = TENT_TEST_LIBOBMM;
    params.ubc_sysfs_root = "/dev/null";
    params.use_accel = false;
    params.has_local_eid = params.has_local_cna = true;
    params.local_eid[0] = 1;
    ASSERT_TRUE(adapter->initialize(params).ok());
    alignas(2 * 1024 * 1024) static char page[2 * 1024 * 1024];
    ObmmExportResult result;
    result.desc.deid[0] = 1;
    Status worker;
    std::thread thread([&] {
        worker = adapter->exportUserAddr(0, page, sizeof(page), 0, result);
    });
    thread.join();
    EXPECT_TRUE(worker.IsNotImplemented()) << worker.ToString();
    EXPECT_NE(worker.ToString().find("leader"), std::string::npos);
    EXPECT_TRUE(adapter->exportUserAddr(0, page, sizeof(page), 0, result)
                    .IsNotImplemented());
    EXPECT_EQ(result.mem_id, kObmmInvalidMemId);
    EXPECT_TRUE(adapter->shutdown().ok());
}

TEST(UbMemAdapterTest, NativeControllerWithUnknownNumaRequiresUnspecifiedNode) {
    char directory[] = "/tmp/tent-ubc-XXXXXX";
    ASSERT_NE(::mkdtemp(directory), nullptr);
    const auto node =
        std::filesystem::path(directory) / "ub_bus_controller0" / "c";
    std::filesystem::create_directories(node / "ubc");
    std::ofstream(node / "eid") << 1;
    std::ofstream(node / "primary_cna") << 2;
    auto adapter = createDlopenObmmAdapter();
    UbMemParams params;
    params.use_accel = false;
    params.lib_path = TENT_TEST_LIBOBMM;
    params.ubc_sysfs_root = directory;
    ASSERT_TRUE(adapter->initialize(params).ok());
    ObmmControllerInfo controller{};
    EXPECT_TRUE(
        adapter->resolveLocalController(0, controller).IsDeviceNotFound());
    EXPECT_TRUE(adapter->resolveLocalController(-1, controller).ok());
    EXPECT_TRUE(adapter->shutdown().ok());
    std::filesystem::remove_all(directory);
}

TEST(UbMemAdapterTest, DlopenAdapterFailsGracefullyOnMissingLibrary) {
    auto adapter = createDlopenObmmAdapter();
    ASSERT_NE(adapter, nullptr);
    EXPECT_TRUE(adapter->available());

    // Real OBMM adapter must reject export_granularity_bytes < 2 MiB before
    // dlopen.
    {
        UbMemParams small_gran;
        small_gran.export_granularity_bytes = 4096;
        small_gran.lib_path = "/nonexistent/path/libobmm_does_not_exist.so";
        EXPECT_TRUE(adapter->initialize(small_gran).IsInvalidArgument());
    }

    UbMemParams params;
    params.lib_path = "/nonexistent/path/libobmm_does_not_exist.so";
    EXPECT_TRUE(adapter->initialize(params).IsDeviceNotFound());
    EXPECT_TRUE(adapter->shutdown().ok());
}

TEST(UbMemAdapterTest,
     LoopbackInstancesHaveDisjointIdentityAndLargePoolAperture) {
    auto inst1 = mock::createLoopbackObmmAdapter();
    auto inst2 = mock::createLoopbackObmmAdapter();
    UbMemParams params;
    params.export_granularity_bytes = 2u * 1024u * 1024u;
    ASSERT_TRUE(inst1->initialize(params).ok());
    ASSERT_TRUE(inst2->initialize(params).ok());

    ObmmControllerInfo ctrl1{};
    ObmmControllerInfo ctrl2{};
    ASSERT_TRUE(inst1->resolveLocalController(0, ctrl1).ok());
    ASSERT_TRUE(inst2->resolveLocalController(0, ctrl2).ok());
    EXPECT_NE(ctrl1.eid, ctrl2.eid);
    EXPECT_NE(ctrl1.cna, ctrl2.cna);

    // Two >256 MiB pools on inst1 must receive strictly non-overlapping UBAs
    // (sparse ftruncate without touching pages uses negligible /dev/shm).
    constexpr size_t kLargePoolBytes = 300u * 1024u * 1024u;
    std::vector<size_t> large_lengths(kObmmMaxLocalNumaNodes, 0);
    large_lengths[0] = kLargePoolBytes;

    ObmmExportResult exp1a{};
    std::memcpy(exp1a.desc.deid, ctrl1.eid.data(), 16);
    ASSERT_TRUE(
        inst1->exportPool(large_lengths, params.effectiveExportFlags(), exp1a)
            .ok());

    ObmmExportResult exp1b{};
    std::memcpy(exp1b.desc.deid, ctrl1.eid.data(), 16);
    ASSERT_TRUE(
        inst1->exportPool(large_lengths, params.effectiveExportFlags(), exp1b)
            .ok());
    EXPECT_GE(exp1b.desc.addr, exp1a.desc.addr + exp1a.desc.length);

    // Independent provider inst2's first pool must NOT collide with inst1's
    // pool aperture.
    std::vector<size_t> small_lengths(kObmmMaxLocalNumaNodes, 0);
    small_lengths[0] = 2u * 1024u * 1024u;
    ObmmExportResult exp2{};
    std::memcpy(exp2.desc.deid, ctrl2.eid.data(), 16);
    ASSERT_TRUE(
        inst2->exportPool(small_lengths, params.effectiveExportFlags(), exp2)
            .ok());
    const bool disjoint =
        (exp2.desc.addr + exp2.desc.length <= exp1a.desc.addr) ||
        (exp1b.desc.addr + exp1b.desc.length <= exp2.desc.addr);
    EXPECT_TRUE(disjoint);

    ASSERT_TRUE(inst2->unexportMemory(exp2.mem_id, 0).ok());
    ASSERT_TRUE(inst1->unexportMemory(exp1b.mem_id, 0).ok());
    ASSERT_TRUE(inst1->unexportMemory(exp1a.mem_id, 0).ok());
}

TEST(UbMemAdapterTest, LoopbackAdapterEnforcesContractAndCrossMapping) {
    mock::resetLoopbackStats();
    auto provider = mock::createLoopbackObmmAdapter();
    auto consumer = mock::createLoopbackObmmAdapter();

    UbMemParams params;
    params.export_granularity_bytes = 4096;
    ASSERT_TRUE(provider->initialize(params).ok());
    ASSERT_TRUE(consumer->initialize(params).ok());

    std::vector<size_t> lengths(kObmmMaxLocalNumaNodes, 0);
    lengths[0] = 64u * 1024u;

    // Missing provider deid must be rejected.
    ObmmExportResult missing_deid;
    EXPECT_TRUE(provider
                    ->exportPool(lengths, params.effectiveExportFlags(),
                                 missing_deid)
                    .IsInvalidArgument());

    ObmmControllerInfo provider_ctrl{};
    ASSERT_TRUE(provider->resolveLocalController(0, provider_ctrl).ok());
    ASSERT_TRUE(provider_ctrl.hasNonZeroEid());

    ObmmExportResult exported;
    std::memcpy(exported.desc.deid, provider_ctrl.eid.data(), 16);
    ASSERT_TRUE(provider
                    ->exportPool(lengths, params.effectiveExportFlags(),
                                 exported)
                    .ok());
    ASSERT_NE(exported.mem_id, kObmmInvalidMemId);
    EXPECT_EQ(exported.desc.length, 64u * 1024u);

    void* local_ptr = nullptr;
    ASSERT_TRUE(provider
                    ->mapDevice(exported.mem_id, exported.desc.length,
                                /*cacheable=*/true, local_ptr)
                    .ok());
    ASSERT_NE(local_ptr, nullptr);

    // Importing without consumer seid/scna must fail.
    int numa = -1;
    uint64_t imported_id = kObmmInvalidMemId;
    EXPECT_TRUE(consumer
                    ->importMemory(exported.desc, params.effectiveImportFlags(),
                                   0, numa, imported_id)
                    .IsInvalidArgument());

    ObmmControllerInfo consumer_ctrl{};
    ASSERT_TRUE(consumer->resolveLocalController(0, consumer_ctrl).ok());
    ObmmMemDesc import_desc = exported.desc;
    std::memcpy(import_desc.seid, consumer_ctrl.eid.data(), 16);
    import_desc.scna = consumer_ctrl.cna;
    import_desc.dcna = provider_ctrl.cna;

    ASSERT_TRUE(consumer
                    ->importMemory(import_desc, params.effectiveImportFlags(),
                                   0, numa, imported_id)
                    .ok());
    ASSERT_NE(imported_id, kObmmInvalidMemId);

    // Duplicate overlapping import must fail with EEXIST.
    uint64_t dup_id = kObmmInvalidMemId;
    EXPECT_FALSE(consumer
                     ->importMemory(import_desc, params.effectiveImportFlags(),
                                    0, numa, dup_id)
                     .ok());

    void* remote_ptr = nullptr;
    ASSERT_TRUE(consumer
                    ->mapDevice(imported_id, exported.desc.length,
                                /*cacheable=*/false, remote_ptr)
                    .ok());
    ASSERT_NE(remote_ptr, nullptr);

    const std::string kPayload = "hello-obmm-shared-pool";
    std::memcpy(remote_ptr, kPayload.data(), kPayload.size());
    EXPECT_EQ(std::memcmp(local_ptr, kPayload.data(), kPayload.size()), 0);

    ASSERT_TRUE(consumer->unmapDevice(remote_ptr, exported.desc.length).ok());
    ASSERT_TRUE(consumer->unimportMemory(imported_id, 0).ok());
    ASSERT_TRUE(provider->unmapDevice(local_ptr, exported.desc.length).ok());
    ASSERT_TRUE(provider->unexportMemory(exported.mem_id, 0).ok());

    const auto stats = mock::loopbackStats();
    EXPECT_EQ(stats.export_pool_calls, 1u);
    EXPECT_EQ(stats.import_calls, 1u);
    EXPECT_EQ(stats.map_calls, 2u);
    EXPECT_EQ(stats.unmap_calls, 2u);
    EXPECT_EQ(stats.unimport_calls, 1u);
    EXPECT_EQ(stats.unexport_calls, 1u);
}

TEST(UbMemAdapterTest, MockUbaReclaimsReleasedWindowsAtApertureLimit) {
    constexpr uint64_t unit = 2ULL * 1024 * 1024;
    struct RestoreCursor {
        uint64_t original = mock::processUbaCursorForTest();
        ~RestoreCursor() { mock::setProcessUbaCursorForTest(original); }
    } restore;
    mock::setProcessUbaCursorForTest(mock::processUbaApertureForTest() -
                                     2 * unit);
    auto first = mock::createLoopbackObmmAdapter();
    auto second = mock::createLoopbackObmmAdapter();
    UbMemParams params;
    ASSERT_TRUE(first->initialize(params).ok());
    ASSERT_TRUE(second->initialize(params).ok());
    ObmmControllerInfo controller{};
    ASSERT_TRUE(first->resolveLocalController(0, controller).ok());
    ObmmExportResult a{}, b{}, c{};
    for (auto* result : {&a, &b, &c}) {
        std::memcpy(result->desc.deid, controller.eid.data(),
                    controller.eid.size());
    }
    ASSERT_TRUE(
        first->exportPool({unit}, params.effectiveExportFlags(), a).ok());
    ASSERT_TRUE(
        second->exportPool({unit}, params.effectiveExportFlags(), b).ok());
    ASSERT_NE(a.desc.addr, b.desc.addr);
    EXPECT_FALSE(
        first->exportPool({unit}, params.effectiveExportFlags(), c).ok());
    ASSERT_TRUE(first->unexportMemory(a.mem_id, 0).ok());
    ASSERT_TRUE(
        first->exportPool({unit}, params.effectiveExportFlags(), c).ok());
    EXPECT_EQ(c.desc.addr, a.desc.addr);
    EXPECT_NE(c.desc.addr, b.desc.addr);
    ASSERT_TRUE(first->shutdown().ok());
    ASSERT_TRUE(second->shutdown().ok());

    ASSERT_TRUE(first->initialize(params).ok());
    ASSERT_TRUE(
        first->exportPool({2 * unit}, params.effectiveExportFlags(), a).ok());
    EXPECT_FALSE(first
                     ->exportPool({mock::processUbaApertureForTest() + 1},
                                  params.effectiveExportFlags(), b)
                     .ok());
}

TEST(UbMemAdapterTest, LoopbackAdapterExportUserAddrContractAndRoundTrip) {
    mock::resetLoopbackStats();
    auto adapter = mock::createLoopbackObmmAdapter();
    UbMemParams params;
    params.export_granularity_bytes = 4096;
    ASSERT_TRUE(adapter->initialize(params).ok());

    ObmmControllerInfo ctrl{};
    ASSERT_TRUE(adapter->resolveLocalController(0, ctrl).ok());

    alignas(4096) uint8_t buffer[8192]{};
    // Non-zero flags must fail (obmm_export_useraddr requires flags == 0).
    {
        ObmmExportResult bad;
        std::memcpy(bad.desc.deid, ctrl.eid.data(), 16);
        EXPECT_TRUE(
            adapter
                ->exportUserAddr(/*pid=*/0, buffer, sizeof(buffer),
                                 kObmmExportFlagAllowMmap, bad)
                .IsInvalidArgument());
    }
    // Misaligned address must fail.
    {
        ObmmExportResult bad;
        std::memcpy(bad.desc.deid, ctrl.eid.data(), 16);
        EXPECT_TRUE(
            adapter->exportUserAddr(/*pid=*/0, buffer + 128, 4096, 0, bad)
                .IsInvalidArgument());
    }
    // Misaligned length must fail.
    {
        ObmmExportResult bad;
        std::memcpy(bad.desc.deid, ctrl.eid.data(), 16);
        EXPECT_TRUE(adapter->exportUserAddr(/*pid=*/0, buffer, 4097, 0, bad)
                        .IsInvalidArgument());
    }

    // Aligned export (pid=0, flags=0, non-zero deid) + consumer import.
    ObmmExportResult exported;
    std::memcpy(exported.desc.deid, ctrl.eid.data(), 16);
    ASSERT_TRUE(
        adapter->exportUserAddr(/*pid=*/0, buffer, sizeof(buffer), 0, exported)
            .ok());
    ObmmMemDesc import_desc = exported.desc;
    std::memcpy(import_desc.seid, ctrl.eid.data(), 16);
    import_desc.scna = ctrl.cna;
    import_desc.dcna = ctrl.cna;

    int numa = -1;
    uint64_t imported_id = kObmmInvalidMemId;
    ASSERT_TRUE(adapter
                    ->importMemory(import_desc, params.effectiveImportFlags(),
                                   0, numa, imported_id)
                    .ok());
    void* mapped = nullptr;
    ASSERT_TRUE(
        adapter->mapDevice(imported_id, sizeof(buffer), false, mapped).ok());
    ASSERT_EQ(mapped, static_cast<void*>(buffer));

    const uint8_t kMagic = 0x5Au;
    std::memset(mapped, kMagic, 128);
    EXPECT_EQ(buffer[0], kMagic);
    EXPECT_EQ(buffer[127], kMagic);

    ASSERT_TRUE(adapter->unmapDevice(mapped, sizeof(buffer)).ok());
    ASSERT_TRUE(adapter->unimportMemory(imported_id, 0).ok());
    ASSERT_TRUE(adapter->unexportMemory(exported.mem_id, 0).ok());

    const auto stats = mock::loopbackStats();
    EXPECT_EQ(stats.export_useraddr_calls, 1u);
    EXPECT_EQ(stats.import_calls, 1u);
}

}  // namespace
}  // namespace mooncake::tent::ubmem
