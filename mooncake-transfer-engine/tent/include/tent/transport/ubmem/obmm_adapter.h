// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#ifndef TENT_TRANSPORT_UBMEM_OBMM_ADAPTER_H_
#define TENT_TRANSPORT_UBMEM_OBMM_ADAPTER_H_

#include <sys/types.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "tent/common/status.h"
#include "tent/transport/ubmem/obmm_abi.h"
#include "tent/transport/ubmem/params.h"

namespace mooncake::tent::ubmem {

struct ObmmExportResult {
    uint64_t mem_id = kObmmInvalidMemId;
    ObmmMemDesc desc{};
    // An unsuccessful native useraddr export may already have changed PTEs.
    // If no id was published, the range must remain isolated.
    bool user_pages_may_be_modified = false;
};

// Only EBUSY/EAGAIN/EINTR (mapped to Status::TooManyRequests) indicate that an
// OBMM region is still alive and eligible for deferred unimport/unexport retry.
// ENOENT (InvalidEntry) and EINVAL (InvalidArgument) mean the kernel has
// already destroyed the region or the mem_id is invalid; callers must drop it.
[[nodiscard]] inline bool isRetryableObmmCleanupStatus(
    const Status& status) noexcept {
    return status.IsTooManyRequests();
}

// Pure, injectable OBMM boundary. Concrete implementations hide raw dlopen
// handles, /dev/obmm_shmdev file descriptors, and C ABI struct marshaling.
class ObmmAdapter {
   public:
    virtual ~ObmmAdapter() = default;

    [[nodiscard]] virtual bool available() const noexcept = 0;
    // True only for test loopback adapters whose synthetic UBA equals consumer
    // PA without external UB memory decoder programming. Real OBMM adapters
    // return false so missing PA configuration fails closed.
    [[nodiscard]] virtual bool usesIdentityImportPa() const noexcept {
        return false;
    }
    virtual Status initialize(const UbMemParams& params) = 0;
    virtual Status shutdown() = 0;

    // Resolves a local UB controller (EID + primary CNA) for `preferred_numa`
    // (or any valid local controller when `preferred_numa < 0`). Callers may override via UbMemParams before consulting the
    // adapter.
    virtual Status resolveLocalController(int preferred_numa,
                                          ObmmControllerInfo& out) = 0;

    // Resolves the exact local UB controller whose 16-byte EID equals `eid`
    // (returning DeviceNotFound if no matching UBC exists). Used to populate
    // `primary_cna` for an explicitly configured `local_eid` without risking
    // cross-controller EID/CNA mismatch (ENODEV in libobmm).
    virtual Status resolveLocalControllerByEid(
        const std::array<uint8_t, 16>& eid, ObmmControllerInfo& out) = 0;

    virtual Status exportPool(const std::vector<size_t>& numa_lengths,
                              unsigned long flags,
                              ObmmExportResult& result) = 0;
    virtual Status exportUserAddr(pid_t pid, void* va, size_t length,
                                  unsigned long flags,
                                  ObmmExportResult& result) = 0;
    virtual Status unexportMemory(uint64_t mem_id, unsigned long flags) = 0;

    virtual Status importMemory(const ObmmMemDesc& desc, unsigned long flags,
                                int base_dist, int& out_numa,
                                uint64_t& out_mem_id) = 0;
    virtual Status unimportMemory(uint64_t mem_id, unsigned long flags) = 0;

    virtual Status mapDevice(uint64_t mem_id, size_t length, bool cacheable,
                             void*& out_addr) = 0;
    virtual Status unmapDevice(void* addr, size_t length) = 0;

    // Failure leaves the device mapping owned. On success it is unmapped,
    // and reservation is either null or an anonymous mapping owned by the
    // caller. Only reservation == addr keeps the public address reserved.
    virtual Status unmapDeviceReserveVa(void* addr, size_t length,
                                        void*& reservation);
    virtual Status releaseReservedVa(void* addr, size_t length);

    [[nodiscard]] virtual bool hasAccelCopy() const noexcept = 0;
    virtual Status accelMemcpy(void* dst, const void* src, size_t length,
                               size_t threads, unsigned int flags) = 0;
};

// Packs/unpacks ObmmMemDesc into the exact C-ABI layout of
// `struct obmm_mem_desc` (with `priv[]` at kObmmPrivOffset == 62).
void packRawObmmMemDesc(const ObmmMemDesc& src, uint8_t* raw,
                        size_t raw_capacity);
Status unpackRawObmmMemDesc(const uint8_t* raw, size_t raw_capacity,
                            ObmmMemDesc& dst);

std::shared_ptr<ObmmAdapter> createUnavailableObmmAdapter();
std::shared_ptr<ObmmAdapter> createDlopenObmmAdapter();

// Returns LoopbackObmmAdapter when built with USE_UBMEM_MOCK=ON and
// MC_TENT_UBMEM_MOCK is enabled; otherwise returns DlopenObmmAdapter.
std::shared_ptr<ObmmAdapter> createDefaultObmmAdapter();

}  // namespace mooncake::tent::ubmem

#endif  // TENT_TRANSPORT_UBMEM_OBMM_ADAPTER_H_
