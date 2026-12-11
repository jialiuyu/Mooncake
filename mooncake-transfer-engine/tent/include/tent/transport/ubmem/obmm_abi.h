// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#ifndef TENT_TRANSPORT_UBMEM_OBMM_ABI_H_
#define TENT_TRANSPORT_UBMEM_OBMM_ABI_H_

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>

#if defined(TENT_HAS_OBMM_HEADERS) && TENT_HAS_OBMM_HEADERS
#include <libobmm.h>
#endif

namespace mooncake::tent::ubmem {

#if defined(TENT_HAS_OBMM_HEADERS) && TENT_HAS_OBMM_HEADERS

inline constexpr uint64_t kObmmInvalidMemId =
    static_cast<uint64_t>(OBMM_INVALID_MEMID);
inline constexpr size_t kObmmMaxPrivLen = static_cast<size_t>(OBMM_MAX_PRIV_LEN);
inline constexpr size_t kObmmMaxLocalNumaNodes =
    static_cast<size_t>(OBMM_MAX_LOCAL_NUMA_NODES);

inline constexpr unsigned long kObmmExportFlagAllowMmap =
    OBMM_EXPORT_FLAG_ALLOW_MMAP;
inline constexpr unsigned long kObmmExportFlagFast = OBMM_EXPORT_FLAG_FAST;
inline constexpr unsigned long kObmmExportFlagMask = OBMM_EXPORT_FLAG_MASK;
inline constexpr unsigned long kObmmImportFlagAllowMmap =
    OBMM_IMPORT_FLAG_ALLOW_MMAP;
inline constexpr unsigned long kObmmImportFlagPreimport =
    OBMM_IMPORT_FLAG_PREIMPORT;
inline constexpr unsigned long kObmmImportFlagNumaRemote =
    OBMM_IMPORT_FLAG_NUMA_REMOTE;
inline constexpr unsigned long kObmmImportFlagMask = OBMM_IMPORT_FLAG_MASK;

#else

// Fallback definitions aligned with openEuler openeuler/obmm (<libobmm.h> and
// <ub/obmm.h>). When <libobmm.h> is available via OBMM_INCLUDE_DIR, the branch
// above takes precedence and static_asserts layout parity below.
inline constexpr uint64_t kObmmInvalidMemId = 0;
inline constexpr size_t kObmmMaxPrivLen = 512;
inline constexpr size_t kObmmMaxLocalNumaNodes = 16;

inline constexpr unsigned long kObmmExportFlagAllowMmap = 1UL << 0;
inline constexpr unsigned long kObmmExportFlagFast = 1UL << 1;
inline constexpr unsigned long kObmmExportFlagMask =
    kObmmExportFlagAllowMmap | kObmmExportFlagFast;
inline constexpr unsigned long kObmmImportFlagAllowMmap = 1UL << 0;
inline constexpr unsigned long kObmmImportFlagPreimport = 1UL << 1;
inline constexpr unsigned long kObmmImportFlagNumaRemote = 1UL << 2;
inline constexpr unsigned long kObmmImportFlagMask =
    kObmmImportFlagAllowMmap | kObmmImportFlagPreimport |
    kObmmImportFlagNumaRemote;

#endif

// Minimum export granularity accepted by real kernel OBMM (2 MiB basic
// granularity / hugetlb page size). Mock tests may still use 4 KiB.
inline constexpr size_t kObmmRealMinGranularityBytes = 2ULL * 1024ULL * 1024ULL;

// NC memory flags matching <libobmm-accel.h> memcpy_nc_mt().
inline constexpr unsigned int kObmmAccelNcSrc = 1u << 0;
inline constexpr unsigned int kObmmAccelNcDst = 1u << 1;

// C-ABI header prefix matching `struct obmm_mem_desc` up to the flexible array
// member `uint8_t priv[]`. Note that `uint8_t priv[]` starts immediately after
// `uint16_t priv_len` at byte offset 62 (inside the 2-byte tail padding of
// RawObmmMemDescHeader whose sizeof is 64). Always pack/unpack `priv` at
// `kObmmPrivOffset`, NOT `sizeof(RawObmmMemDescHeader)`.
struct RawObmmMemDescHeader {
    uint64_t addr;
    uint64_t length;
    uint8_t seid[16];
    uint8_t deid[16];
    uint32_t tokenid;
    uint32_t scna;
    uint32_t dcna;
    uint16_t priv_len;
};

inline constexpr size_t kObmmPrivOffset =
    offsetof(RawObmmMemDescHeader, priv_len) + sizeof(uint16_t);
inline constexpr size_t kObmmRawDescMaxBytes =
    std::max(sizeof(RawObmmMemDescHeader), kObmmPrivOffset + kObmmMaxPrivLen);

static_assert(kObmmPrivOffset == 62,
              "Expected obmm_mem_desc::priv offset to be 62 bytes");

#if defined(TENT_HAS_OBMM_HEADERS) && TENT_HAS_OBMM_HEADERS
static_assert(offsetof(RawObmmMemDescHeader, addr) ==
                  offsetof(struct obmm_mem_desc, addr),
              "ObmmMemDesc::addr offset mismatch with <libobmm.h>");
static_assert(offsetof(RawObmmMemDescHeader, length) ==
                  offsetof(struct obmm_mem_desc, length),
              "ObmmMemDesc::length offset mismatch with <libobmm.h>");
static_assert(offsetof(RawObmmMemDescHeader, seid) ==
                  offsetof(struct obmm_mem_desc, seid),
              "ObmmMemDesc::seid offset mismatch with <libobmm.h>");
static_assert(offsetof(RawObmmMemDescHeader, deid) ==
                  offsetof(struct obmm_mem_desc, deid),
              "ObmmMemDesc::deid offset mismatch with <libobmm.h>");
static_assert(offsetof(RawObmmMemDescHeader, tokenid) ==
                  offsetof(struct obmm_mem_desc, tokenid),
              "ObmmMemDesc::tokenid offset mismatch with <libobmm.h>");
static_assert(offsetof(RawObmmMemDescHeader, scna) ==
                  offsetof(struct obmm_mem_desc, scna),
              "ObmmMemDesc::scna offset mismatch with <libobmm.h>");
static_assert(offsetof(RawObmmMemDescHeader, dcna) ==
                  offsetof(struct obmm_mem_desc, dcna),
              "ObmmMemDesc::dcna offset mismatch with <libobmm.h>");
static_assert(offsetof(RawObmmMemDescHeader, priv_len) ==
                  offsetof(struct obmm_mem_desc, priv_len),
              "ObmmMemDesc::priv_len offset mismatch with <libobmm.h>");
static_assert(kObmmPrivOffset == offsetof(struct obmm_mem_desc, priv),
              "kObmmPrivOffset mismatch with obmm_mem_desc::priv");
static_assert(sizeof(RawObmmMemDescHeader) == sizeof(struct obmm_mem_desc),
              "RawObmmMemDescHeader size mismatch with struct obmm_mem_desc");
#endif

// Value-type descriptor used throughout TENT ubmem (always fixed-capacity so it
// can be stored in metadata structs and vectors without manual heap lifetime).
struct ObmmMemDesc {
    uint64_t addr = 0;
    uint64_t length = 0;
    uint8_t seid[16]{};
    uint8_t deid[16]{};
    uint32_t tokenid = 0;
    uint32_t scna = 0;
    uint32_t dcna = 0;
    uint16_t priv_len = 0;
    uint8_t priv[kObmmMaxPrivLen]{};
};

// Local UB Bus Controller (UBC) identity required by real OBMM export/import.
struct ObmmControllerInfo {
    std::array<uint8_t, 16> eid{};
    uint32_t cna = 0;
    bool has_cna = false;
    int numa_node = -1;

    [[nodiscard]] bool hasNonZeroEid() const noexcept {
        for (uint8_t b : eid) {
            if (b != 0) return true;
        }
        return false;
    }
};

inline bool isAllZeroEid(const uint8_t eid[16]) noexcept {
    for (size_t i = 0; i < 16; ++i) {
        if (eid[i] != 0) return false;
    }
    return true;
}

}  // namespace mooncake::tent::ubmem

#endif  // TENT_TRANSPORT_UBMEM_OBMM_ABI_H_
