// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#ifndef TENT_TESTS_UBMEM_MOCK_LOOPBACK_OBMM_ADAPTER_H_
#define TENT_TESTS_UBMEM_MOCK_LOOPBACK_OBMM_ADAPTER_H_

#include <cstdint>
#include <memory>

#include "tent/transport/ubmem/obmm_adapter.h"

namespace mooncake::tent::ubmem::mock {

// Environment variable turning on the mock OBMM adapter in USE_UBMEM_MOCK=ON
// builds.
inline constexpr const char* kLoopbackEnv = "MC_TENT_UBMEM_MOCK";

// True when kLoopbackEnv is set to a non-empty value other than "0".
bool loopbackRequested();

// Test-only OBMM adapter for builds without Kunpeng OBMM kernel support.
// - exportPool uses POSIX shm_open objects (supporting both in-process and
//   cross-process same-container tests).
// - exportUserAddr registers aligned in-process virtual address ranges.
std::shared_ptr<ObmmAdapter> createLoopbackObmmAdapter();

struct LoopbackObmmStats {
    uint64_t export_pool_calls = 0;
    uint64_t export_useraddr_calls = 0;
    uint64_t unexport_calls = 0;
    uint64_t import_calls = 0;
    uint64_t unimport_calls = 0;
    uint64_t map_calls = 0;
    uint64_t unmap_calls = 0;
    uint64_t accel_copy_calls = 0;
};

LoopbackObmmStats loopbackStats();
void resetLoopbackStats();

// Test-only accessors for the process-wide mock pool UBA aperture (every
// adapter instance in a process allocates from one 1 TiB window keyed by the
// full PID). The setter limits the start of the allocatable window for boundary tests
// without allocating terabytes of /dev/shm.
uint64_t processUbaApertureForTest();
uint64_t processUbaCursorForTest();
void setProcessUbaCursorForTest(uint64_t offset);

}  // namespace mooncake::tent::ubmem::mock

#endif  // TENT_TESTS_UBMEM_MOCK_LOOPBACK_OBMM_ADAPTER_H_
