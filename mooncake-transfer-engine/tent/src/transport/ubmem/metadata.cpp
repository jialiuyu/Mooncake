// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "tent/transport/ubmem/metadata.h"

#include <cstring>
#include <limits>

#include "tent/thirdparty/nlohmann/json.h"

namespace mooncake::tent::ubmem {
namespace {

using json = nlohmann::json;

constexpr size_t kMaxSegmentMetadataBytes = 4096;
constexpr size_t kMaxBufferMetadataBytes = 8192;

bool checkedAdd(uint64_t a, uint64_t b, uint64_t& sum) {
    if (a > std::numeric_limits<uint64_t>::max() - b) return false;
    sum = a + b;
    return true;
}

int hexNibble(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return 10 + (c - 'a');
    if (c >= 'A' && c <= 'F') return 10 + (c - 'A');
    return -1;
}

Status readStrictUint64(const json& obj, const char* field, uint64_t& out) {
    if (!obj.contains(field)) {
        return Status::MalformedJson(
            std::string("Missing required UB.MEM field '") + field + "'" +
            LOC_MARK);
    }
    const auto& v = obj.at(field);
    if (!v.is_number_integer()) {
        return Status::InvalidMetadataType(
            std::string("UB.MEM field '") + field +
            "' must be a non-negative integer" + LOC_MARK);
    }
    if (v.is_number_unsigned()) {
        out = v.get<uint64_t>();
        return Status::OK();
    }
    const int64_t s = v.get<int64_t>();
    if (s < 0) {
        return Status::InvalidMetadataType(
            std::string("UB.MEM field '") + field +
            "' must be non-negative" + LOC_MARK);
    }
    out = static_cast<uint64_t>(s);
    return Status::OK();
}

Status readStrictUint32(const json& obj, const char* field, uint32_t& out) {
    uint64_t wide = 0;
    CHECK_STATUS(readStrictUint64(obj, field, wide));
    if (wide > std::numeric_limits<uint32_t>::max()) {
        return Status::InvalidMetadataType(
            std::string("UB.MEM field '") + field + "' exceeds uint32 range" +
            LOC_MARK);
    }
    out = static_cast<uint32_t>(wide);
    return Status::OK();
}

Status readStrictInt(const json& obj, const char* field, int& out) {
    if (!obj.contains(field)) {
        return Status::MalformedJson(
            std::string("Missing required UB.MEM field '") + field + "'" +
            LOC_MARK);
    }
    const auto& v = obj.at(field);
    if (!v.is_number_integer()) {
        return Status::InvalidMetadataType(
            std::string("UB.MEM field '") + field + "' must be an integer" +
            LOC_MARK);
    }
    if (v.is_number_unsigned()) {
        const uint64_t u = v.get<uint64_t>();
        if (u > static_cast<uint64_t>(std::numeric_limits<int>::max())) {
            return Status::InvalidMetadataType(
                std::string("UB.MEM field '") + field + "' exceeds int range" +
                LOC_MARK);
        }
        out = static_cast<int>(u);
        return Status::OK();
    }
    const int64_t s = v.get<int64_t>();
    if (s < std::numeric_limits<int>::min() ||
        s > std::numeric_limits<int>::max()) {
        return Status::InvalidMetadataType(
            std::string("UB.MEM field '") + field + "' is outside int range" +
            LOC_MARK);
    }
    out = static_cast<int>(s);
    return Status::OK();
}

Status readStrictBool(const json& obj, const char* field, bool& out) {
    if (!obj.contains(field)) {
        return Status::MalformedJson(
            std::string("Missing required UB.MEM field '") + field + "'" +
            LOC_MARK);
    }
    const auto& v = obj.at(field);
    if (!v.is_boolean()) {
        return Status::InvalidMetadataType(
            std::string("UB.MEM field '") + field + "' must be a boolean" +
            LOC_MARK);
    }
    out = v.get<bool>();
    return Status::OK();
}

Status readStrictString(const json& obj, const char* field, std::string& out) {
    if (!obj.contains(field)) {
        return Status::MalformedJson(
            std::string("Missing required UB.MEM field '") + field + "'" +
            LOC_MARK);
    }
    const auto& v = obj.at(field);
    if (!v.is_string()) {
        return Status::InvalidMetadataType(
            std::string("UB.MEM field '") + field + "' must be a string" +
            LOC_MARK);
    }
    out = v.get<std::string>();
    return Status::OK();
}

}  // namespace

std::string encodeHex(const uint8_t* data, size_t length) {
    static constexpr char kHex[] = "0123456789abcdef";
    std::string out;
    out.reserve(length * 2);
    for (size_t i = 0; i < length; ++i) {
        out.push_back(kHex[(data[i] >> 4) & 0x0F]);
        out.push_back(kHex[data[i] & 0x0F]);
    }
    return out;
}

Status decodeHex(std::string_view hex, uint8_t* out, size_t max_len,
                 size_t& out_len) {
    if ((hex.size() & 1u) != 0) {
        return Status::InvalidMetadataType("Hex string has odd length"
                                           LOC_MARK);
    }
    const size_t byte_len = hex.size() / 2;
    if (byte_len > max_len) {
        return Status::InvalidMetadataType("Hex payload exceeds maximum length"
                                           LOC_MARK);
    }
    for (size_t i = 0; i < byte_len; ++i) {
        const int hi = hexNibble(hex[2 * i]);
        const int lo = hexNibble(hex[2 * i + 1]);
        if (hi < 0 || lo < 0) {
            return Status::InvalidMetadataType("Invalid hex character"
                                               LOC_MARK);
        }
        out[i] = static_cast<uint8_t>((hi << 4) | lo);
    }
    out_len = byte_len;
    return Status::OK();
}

Status encodeSegmentMetadata(const UbMemSegmentMetadata& metadata,
                             std::string& encoded) {
    if (metadata.schema_version != UbMemSegmentMetadata::kSchemaVersion ||
        metadata.protocol != "obmm") {
        return Status::InvalidArgument("Invalid UB.MEM segment metadata"
                                       LOC_MARK);
    }
    encoded = json{{"schema_version", metadata.schema_version},
                   {"protocol", metadata.protocol},
                   {"local_cacheable", metadata.local_cacheable},
                   {"remote_cacheable", metadata.remote_cacheable}}
                  .dump();
    return Status::OK();
}

Status decodeSegmentMetadata(std::string_view encoded,
                             UbMemSegmentMetadata& metadata) {
    if (encoded.empty() || encoded.size() > kMaxSegmentMetadataBytes) {
        return Status::MalformedJson(
            "UB.MEM segment metadata size is empty or exceeds limit" LOC_MARK);
    }
    try {
        const auto value = json::parse(encoded);
        if (!value.is_object()) {
            return Status::MalformedJson(
                "UB.MEM segment metadata must be a JSON object" LOC_MARK);
        }
        UbMemSegmentMetadata parsed;
        CHECK_STATUS(
            readStrictUint32(value, "schema_version", parsed.schema_version));
        CHECK_STATUS(readStrictString(value, "protocol", parsed.protocol));
        CHECK_STATUS(
            readStrictBool(value, "local_cacheable", parsed.local_cacheable));
        CHECK_STATUS(
            readStrictBool(value, "remote_cacheable", parsed.remote_cacheable));
        if (parsed.schema_version != UbMemSegmentMetadata::kSchemaVersion ||
            parsed.protocol != "obmm") {
            return Status::InvalidMetadataType(
                "Unsupported UB.MEM segment metadata version or protocol"
                LOC_MARK);
        }
        metadata = std::move(parsed);
        return Status::OK();
    } catch (const json::exception& e) {
        return Status::MalformedJson(
            std::string("Failed to parse UB.MEM segment metadata: ") + e.what() +
            LOC_MARK);
    }
}

Status encodeBufferMetadata(const UbMemBufferMetadata& metadata,
                            std::string& encoded) {
    if (metadata.schema_version != UbMemBufferMetadata::kSchemaVersion ||
        metadata.abi_version != UbMemBufferMetadata::kAbiVersion ||
        metadata.generation == 0 || metadata.base_addr == 0 ||
        metadata.mapped_length == 0 || metadata.mem_desc.length == 0 ||
        metadata.mem_desc.length != metadata.mapped_length ||
        metadata.mapping_offset >= metadata.mapped_length ||
        metadata.mem_desc.priv_len > kObmmMaxPrivLen) {
        return Status::InvalidArgument("Invalid UB.MEM buffer metadata"
                                       LOC_MARK);
    }

    json payload = {
        {"schema_version", metadata.schema_version},
        {"abi_version", metadata.abi_version},
        {"generation", metadata.generation},
        {"permission", static_cast<int>(metadata.permission)},
        {"base_addr", metadata.base_addr},
        {"mapped_length", metadata.mapped_length},
        {"mapping_offset", metadata.mapping_offset},
        {"mem_desc",
         {{"addr", metadata.mem_desc.addr},
          {"length", metadata.mem_desc.length},
          {"seid_hex", encodeHex(metadata.mem_desc.seid, 16)},
          {"deid_hex", encodeHex(metadata.mem_desc.deid, 16)},
          {"tokenid", metadata.mem_desc.tokenid},
          {"scna", metadata.mem_desc.scna},
          {"dcna", metadata.mem_desc.dcna},
          {"priv_hex",
           encodeHex(metadata.mem_desc.priv, metadata.mem_desc.priv_len)}}}};
    if (metadata.has_local_cacheable) {
        payload["local_cacheable"] = metadata.local_cacheable;
    }
    encoded = payload.dump();
    return Status::OK();
}

Status validateBufferMetadataAddress(const UbMemBufferMetadata& metadata,
                                     uint64_t buffer_addr) {
    uint64_t expected_addr = 0;
    if (!checkedAdd(metadata.base_addr, metadata.mapping_offset,
                    expected_addr) ||
        expected_addr != buffer_addr) {
        return Status::InvalidMetadataType(
            "UB.MEM buffer metadata base_addr + mapping_offset does not match "
            "published BufferDesc.addr" LOC_MARK);
    }
    return Status::OK();
}

Status decodeBufferMetadata(std::string_view encoded, uint64_t buffer_addr,
                            uint64_t buffer_length,
                            UbMemBufferMetadata& metadata) {
    UbMemBufferMetadata parsed;
    CHECK_STATUS(decodeBufferMetadata(encoded, buffer_length, parsed));
    CHECK_STATUS(validateBufferMetadataAddress(parsed, buffer_addr));
    metadata = std::move(parsed);
    return Status::OK();
}

Status decodeBufferMetadata(std::string_view encoded, uint64_t buffer_length,
                            UbMemBufferMetadata& metadata) {
    if (buffer_length == 0) {
        return Status::InvalidMetadataType("Buffer length must be positive"
                                           LOC_MARK);
    }
    if (encoded.empty() || encoded.size() > kMaxBufferMetadataBytes) {
        return Status::MalformedJson(
            "UB.MEM buffer metadata size is empty or exceeds limit" LOC_MARK);
    }
    try {
        const auto value = json::parse(encoded);
        if (!value.is_object() || !value.contains("mem_desc") ||
            !value.at("mem_desc").is_object()) {
            return Status::MalformedJson(
                "Missing required UB.MEM buffer metadata object" LOC_MARK);
        }

        UbMemBufferMetadata parsed;
        CHECK_STATUS(
            readStrictUint32(value, "schema_version", parsed.schema_version));
        CHECK_STATUS(
            readStrictUint32(value, "abi_version", parsed.abi_version));
        if (parsed.schema_version != UbMemBufferMetadata::kSchemaVersion ||
            parsed.abi_version != UbMemBufferMetadata::kAbiVersion) {
            return Status::InvalidMetadataType(
                "Unsupported UB.MEM buffer metadata schema or ABI version"
                LOC_MARK);
        }

        CHECK_STATUS(readStrictUint64(value, "generation", parsed.generation));
        int perm = -1;
        CHECK_STATUS(readStrictInt(value, "permission", perm));
        if (perm < static_cast<int>(kLocalReadWrite) ||
            perm > static_cast<int>(kGlobalReadWrite)) {
            return Status::InvalidMetadataType("Invalid UB.MEM permission"
                                               LOC_MARK);
        }
        parsed.permission = static_cast<Permission>(perm);

        CHECK_STATUS(readStrictUint64(value, "base_addr", parsed.base_addr));
        CHECK_STATUS(
            readStrictUint64(value, "mapped_length", parsed.mapped_length));
        CHECK_STATUS(
            readStrictUint64(value, "mapping_offset", parsed.mapping_offset));
        if (value.contains("local_cacheable")) {
            CHECK_STATUS(readStrictBool(value, "local_cacheable",
                                        parsed.local_cacheable));
            parsed.has_local_cacheable = true;
        }

        if (parsed.generation == 0 || parsed.base_addr == 0 ||
            parsed.mapped_length == 0) {
            return Status::InvalidMetadataType(
                "Invalid UB.MEM buffer metadata header values" LOC_MARK);
        }

        uint64_t subrange_end = 0;
        if (!checkedAdd(parsed.mapping_offset, buffer_length, subrange_end) ||
            subrange_end > parsed.mapped_length) {
            return Status::InvalidMetadataType(
                "UB.MEM subrange exceeds mapped_length" LOC_MARK);
        }

        const auto& md = value.at("mem_desc");
        CHECK_STATUS(readStrictUint64(md, "addr", parsed.mem_desc.addr));
        CHECK_STATUS(readStrictUint64(md, "length", parsed.mem_desc.length));
        if (parsed.mem_desc.length == 0 ||
            parsed.mem_desc.length != parsed.mapped_length) {
            return Status::InvalidMetadataType(
                "UB.MEM mem_desc length mismatch with mapped_length" LOC_MARK);
        }
        CHECK_STATUS(readStrictUint32(md, "tokenid", parsed.mem_desc.tokenid));
        CHECK_STATUS(readStrictUint32(md, "scna", parsed.mem_desc.scna));
        CHECK_STATUS(readStrictUint32(md, "dcna", parsed.mem_desc.dcna));

        std::string seid_hex;
        std::string deid_hex;
        std::string priv_hex;
        CHECK_STATUS(readStrictString(md, "seid_hex", seid_hex));
        CHECK_STATUS(readStrictString(md, "deid_hex", deid_hex));
        CHECK_STATUS(readStrictString(md, "priv_hex", priv_hex));

        if (seid_hex.size() != 32 || deid_hex.size() != 32) {
            return Status::InvalidMetadataType(
                "UB.MEM seid_hex and deid_hex must be 32 hex chars" LOC_MARK);
        }
        size_t decoded_len = 0;
        CHECK_STATUS(decodeHex(seid_hex, parsed.mem_desc.seid, 16, decoded_len));
        if (decoded_len != 16) {
            return Status::InvalidMetadataType("Invalid UB.MEM seid" LOC_MARK);
        }
        CHECK_STATUS(decodeHex(deid_hex, parsed.mem_desc.deid, 16, decoded_len));
        if (decoded_len != 16) {
            return Status::InvalidMetadataType("Invalid UB.MEM deid" LOC_MARK);
        }
        std::memset(parsed.mem_desc.priv, 0, sizeof(parsed.mem_desc.priv));
        CHECK_STATUS(decodeHex(priv_hex, parsed.mem_desc.priv, kObmmMaxPrivLen,
                               decoded_len));
        parsed.mem_desc.priv_len = static_cast<uint16_t>(decoded_len);

        metadata = std::move(parsed);
        return Status::OK();
    } catch (const json::exception& e) {
        return Status::MalformedJson(
            std::string("Failed to parse UB.MEM buffer metadata: ") + e.what() +
            LOC_MARK);
    }
}

}  // namespace mooncake::tent::ubmem
