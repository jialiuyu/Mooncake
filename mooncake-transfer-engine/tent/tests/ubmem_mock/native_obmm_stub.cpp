// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include <cstddef>
#include <cstdint>

// Used only to initialize the real dlopen adapter without an OBMM device.
// A successful useraddr result makes accidental entry into the native ABI
// observable in the preflight tests.
extern "C" {
uint64_t obmm_export(const size_t*, unsigned long, void*) { return 1; }
uint64_t obmm_import(const void*, unsigned long, int, int*) { return 2; }
uint64_t obmm_export_useraddr(int, void*, size_t, unsigned long, void*) {
    return 3;
}
int obmm_unexport(uint64_t, unsigned long) { return 0; }
int obmm_unimport(uint64_t, unsigned long) { return 0; }
}
