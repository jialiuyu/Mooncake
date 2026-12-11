// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#ifndef TENT_TRANSPORT_UBMEM_METADATA_H_
#define TENT_TRANSPORT_UBMEM_METADATA_H_

#include <cstdint>
#include <string>
#include <string_view>

#include "tent/common/status.h"
#include "tent/common/types.h"
#include "tent/transport/ubmem/obmm_abi.h"

namespace mooncake::tent::ubmem {

struct UbMemSegmentMetadata {
    static constexpr uint32_t kSchemaVersion = 1;

    uint32_t schema_version = kSchemaVersion;
    std::string protocol = "obmm";
    bool local_cacheable = true;
    bool remote_cacheable = false;
};

struct UbMemBufferMetadata {
    static constexpr uint32_t kSchemaVersion = 1;
    static constexpr uint32_t kAbiVersion = 1;

    uint32_t schema_version = kSchemaVersion;
    uint32_t abi_version = kAbiVersion;
    uint64_t generation = 0;
    Permission permission = kGlobalReadWrite;
    uint64_t base_addr = 0;
    uint64_t mapped_length = 0;
    uint64_t mapping_offset = 0;
    bool local_cacheable = true;
    bool has_local_cacheable = false;
    ObmmMemDesc mem_desc{};
};

std::string encodeHex(const uint8_t* data, size_t length);
Status decodeHex(std::string_view hex, uint8_t* out, size_t max_len,
                 size_t& out_len);

Status encodeSegmentMetadata(const UbMemSegmentMetadata& metadata,
                             std::string& encoded);
Status decodeSegmentMetadata(std::string_view encoded,
                             UbMemSegmentMetadata& metadata);

Status encodeBufferMetadata(const UbMemBufferMetadata& metadata,
                            std::string& encoded);
Status decodeBufferMetadata(std::string_view encoded, uint64_t buffer_length,
                            UbMemBufferMetadata& metadata);
Status decodeBufferMetadata(std::string_view encoded, uint64_t buffer_addr,
                            uint64_t buffer_length,
                            UbMemBufferMetadata& metadata);
Status validateBufferMetadataAddress(const UbMemBufferMetadata& metadata,
                                     uint64_t buffer_addr);

}  // namespace mooncake::tent::ubmem

#endif  // TENT_TRANSPORT_UBMEM_METADATA_H_
