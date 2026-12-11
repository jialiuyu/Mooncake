// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#ifndef TENT_TRANSPORT_UBMEM_PARAMS_H_
#define TENT_TRANSPORT_UBMEM_PARAMS_H_

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <string>
#include <unordered_map>

#include "tent/common/config.h"
#include "tent/common/status.h"
#include "tent/transport/ubmem/obmm_abi.h"

namespace mooncake::tent::ubmem {

struct PeerImportPaWindow {
    uint64_t pa_base = 0;
    uint64_t uba_base = 0;
    uint64_t size = 0;  // Optional upper bound on window length (0 = unbounded)
};

struct UbMemParams {
    static constexpr size_t kMinGranularityBytes = 4096;
    static constexpr size_t kMinSliceSizeBytes = 4096;
    static constexpr size_t kMaxWorkerCount = 128;

    bool enable = false;
    std::string lib_path = "libobmm.so";
    std::string accel_lib_path = "libobmm-accel.so";
    bool use_accel = false;
    std::string dev_path_prefix = "/dev/obmm_shmdev";
    std::string ubc_sysfs_root = "/sys/devices";

    // Default one-sided NC-CC coherency model: Home/Export side stays
    // Cacheable (O_RDWR), while Remote/Import side maps Non-Cacheable
    // (O_RDWR | O_SYNC) so remote accesses bypass the remote CPU cache and
    // rely on Home-node intra-node I/O snoop without obmm_set_ownership().
    // Enabling CC on both sides simultaneously without ownership handoff is
    // rejected unless allow_cc_cc_without_ownership is explicitly set to true
    // for hardware-coherent fabrics.
    bool local_cacheable = true;
    bool remote_cacheable = false;
    bool allow_cc_cc_without_ownership = false;

    bool export_fast = false;
    uint64_t export_flags_override = 0;
    uint64_t import_flags_override = 0;

    size_t export_granularity_bytes = 2u * 1024u * 1024u;
    // Disabled by default because openEuler obmm_export_useraddr invalidates
    // kernel linear-map PTEs for the exported hugetlb range (any kernel-mode
    // access such as socket/HP_TCP/RDMA I/O panics the host until unexport).
    // Opt in explicitly only when external hugetlb buffers are UB.MEM-exclusive.
    bool enable_useraddr_export = false;
    int default_numa_node = -1;
    int base_dist = 0;

    // Optional explicit local UB controller identity (overrides sysfs
    // discovery). `local_eid` is 16 bytes in little-endian wire order (32 hex
    // chars), and `local_cna` is that controller's primary CNA.
    bool has_local_eid = false;
    std::array<uint8_t, 16> local_eid{};
    bool has_local_cna = false;
    uint32_t local_cna = 0;
    std::unordered_map<int, ObmmControllerInfo> numa_controllers;

    // Consumer-side UBA -> remote PA translation for UB memory decoders.
    // On real OBMM, obmm_import requires consumer physical address (PA), NOT
    // raw provider UBA. Either `peer_import_pa_map`, `import_pa_offset`, or
    // `allow_identity_import_pa=true` must be configured explicitly (test
    // loopback adapters may pass allow_identity_fallback=true when no peer map
    // is configured).
    bool has_import_pa_offset = false;
    int64_t import_pa_offset = 0;
    bool allow_identity_import_pa = false;
    std::unordered_map<std::string, PeerImportPaWindow> peer_import_pa_map;

    size_t worker_count = 4;
    size_t async_threshold_bytes = 256u * 1024u;
    size_t slice_size_bytes = 1024u * 1024u;
    size_t max_pending_tasks = 4096;
    size_t max_imported_mappings_per_peer = 64;

    [[nodiscard]] unsigned long effectiveExportFlags() const noexcept {
        if (export_flags_override != 0) {
            return static_cast<unsigned long>(export_flags_override);
        }
        unsigned long flags = kObmmExportFlagAllowMmap;
        if (export_fast) {
            flags |= kObmmExportFlagFast;
        }
        return flags;
    }

    [[nodiscard]] unsigned long effectiveImportFlags() const noexcept {
        if (import_flags_override != 0) {
            return static_cast<unsigned long>(import_flags_override);
        }
        return kObmmImportFlagAllowMmap;
    }

    [[nodiscard]] bool lookupConfiguredController(
        int preferred_numa, ObmmControllerInfo& out) const noexcept {
        if (preferred_numa >= 0) {
            auto it = numa_controllers.find(preferred_numa);
            if (it != numa_controllers.end()) {
                out = it->second;
                return true;
            }
            if (has_local_eid) {
                out = ObmmControllerInfo{};
                out.eid = local_eid;
                out.cna = local_cna;
                out.has_cna = has_local_cna;
                out.numa_node = preferred_numa;
                return true;
            }
            // Refuse cross-socket fallback to a different NUMA entry in
            // numa_controllers because real OBMM rejects mismatched UBC/NUMA.
            return false;
        }
        if (has_local_eid) {
            out = ObmmControllerInfo{};
            out.eid = local_eid;
            out.cna = local_cna;
            out.has_cna = has_local_cna;
            out.numa_node = preferred_numa;
            return true;
        }
        if (!numa_controllers.empty()) {
            out = numa_controllers.begin()->second;
            return true;
        }
        return false;
    }

    // Translates provider UBA into the consumer's local decoder PA.
    // Precedence when peer_import_pa_map is configured:
    //   1. Exact `peer_segment_name` entry (takes priority over `deid` when
    //      both exist in multi-UBC or per-peer configs)
    //   2. Lowercase 32-hex `provider_deid_hex` entry
    //   3. Otherwise fail-closed (never silently fall back to provider UBA).
    Status translateImportAddress(const std::string& peer_segment_name,
                                  const std::string& provider_deid_hex,
                                  uint64_t provider_uba, uint64_t length,
                                  uint64_t& out_pa,
                                  bool allow_identity_fallback = false) const {
        if (length == 0) {
            return Status::InvalidArgument(
                "UB.MEM import length must be positive" LOC_MARK);
        }

        const PeerImportPaWindow* window = nullptr;
        if (!peer_import_pa_map.empty()) {
            if (!peer_segment_name.empty()) {
                if (auto it = peer_import_pa_map.find(peer_segment_name);
                    it != peer_import_pa_map.end()) {
                    window = &it->second;
                }
            }
            if (!window && !provider_deid_hex.empty()) {
                if (auto it = peer_import_pa_map.find(provider_deid_hex);
                    it != peer_import_pa_map.end()) {
                    window = &it->second;
                }
            }
            if (!window) {
                return Status::InvalidArgument(
                    "No transports/ubmem/peer_import_pa_map entry matches peer "
                    "'" +
                    peer_segment_name + "' (deid=" + provider_deid_hex +
                    "); refusing to fall back to provider UBA" LOC_MARK);
            }
        }

        uint64_t pa = 0;
        if (window) {
            if (provider_uba < window->uba_base) {
                return Status::InvalidArgument(
                    "Provider UBA precedes configured peer uba_base" LOC_MARK);
            }
            const uint64_t delta = provider_uba - window->uba_base;
            if (window->size > 0 &&
                (delta > window->size || length > window->size - delta)) {
                return Status::InvalidArgument(
                    "Provider UBA range exceeds configured peer PA window size"
                    LOC_MARK);
            }
            if (delta > std::numeric_limits<uint64_t>::max() - window->pa_base) {
                return Status::InvalidArgument(
                    "Translated consumer import PA overflows uint64" LOC_MARK);
            }
            pa = window->pa_base + delta;
        } else if (has_import_pa_offset) {
            if (import_pa_offset > 0) {
                const uint64_t add = static_cast<uint64_t>(import_pa_offset);
                if (add > std::numeric_limits<uint64_t>::max() - provider_uba) {
                    return Status::InvalidArgument(
                        "Translated consumer import PA overflows uint64"
                        LOC_MARK);
                }
                pa = provider_uba + add;
            } else if (import_pa_offset < 0) {
                const uint64_t sub =
                    static_cast<uint64_t>(-(import_pa_offset + 1)) + 1ULL;
                if (provider_uba < sub) {
                    return Status::InvalidArgument(
                        "Translated consumer import PA underflows below 0"
                        LOC_MARK);
                }
                pa = provider_uba - sub;
            } else {
                pa = provider_uba;
            }
        } else if (allow_identity_import_pa || allow_identity_fallback) {
            pa = provider_uba;
        } else {
            return Status::InvalidArgument(
                "Missing consumer OBMM import PA translation: configure "
                "transports/ubmem/peer_import_pa_map or import_pa_offset "
                "(or set allow_identity_import_pa=true for identity decoder "
                "windows)" LOC_MARK);
        }

        if (pa == 0 || length > std::numeric_limits<uint64_t>::max() - pa) {
            return Status::InvalidArgument(
                "Translated consumer import PA is zero or overflows range"
                LOC_MARK);
        }
        out_pa = pa;
        return Status::OK();
    }

    static Status FromConfig(const Config& config, UbMemParams& output) {
        UbMemParams parsed;

        CHECK_STATUS(readBool(config, "transports/ubmem/enable", parsed.enable,
                              parsed.enable));
        CHECK_STATUS(readNonEmptyString(config, "transports/ubmem/lib_path",
                                        parsed.lib_path, parsed.lib_path));
        CHECK_STATUS(readNonEmptyString(config,
                                        "transports/ubmem/accel_lib_path",
                                        parsed.accel_lib_path,
                                        parsed.accel_lib_path));
        CHECK_STATUS(readBool(config, "transports/ubmem/use_accel",
                              parsed.use_accel, parsed.use_accel));
        CHECK_STATUS(readNonEmptyString(config,
                                        "transports/ubmem/dev_path_prefix",
                                        parsed.dev_path_prefix,
                                        parsed.dev_path_prefix));
        CHECK_STATUS(readNonEmptyString(config,
                                        "transports/ubmem/ubc_sysfs_root",
                                        parsed.ubc_sysfs_root,
                                        parsed.ubc_sysfs_root));
        CHECK_STATUS(readBool(config, "transports/ubmem/local_cacheable",
                              parsed.local_cacheable, parsed.local_cacheable));
        CHECK_STATUS(readBool(config, "transports/ubmem/remote_cacheable",
                              parsed.remote_cacheable,
                              parsed.remote_cacheable));
        CHECK_STATUS(readBool(config,
                              "transports/ubmem/allow_cc_cc_without_ownership",
                              parsed.allow_cc_cc_without_ownership,
                              parsed.allow_cc_cc_without_ownership));
        if (parsed.remote_cacheable && !parsed.allow_cc_cc_without_ownership) {
            return Status::InvalidArgument(
                "transports/ubmem: remote_cacheable=true creates writable "
                "cacheable consumer mappings that violate OBMM multi-host "
                "coherency ownership rules (either with a CC provider or "
                "between multiple CC consumers) without obmm_set_ownership(); "
                "keep remote_cacheable=false (default Home CC / Remote NC) or "
                "set allow_cc_cc_without_ownership=true on hardware-coherent "
                "fabrics" LOC_MARK);
        }

        CHECK_STATUS(readBool(config, "transports/ubmem/export_fast",
                              parsed.export_fast, parsed.export_fast));
        CHECK_STATUS(readNonNegative(config,
                                     "transports/ubmem/export_flags_override",
                                     parsed.export_flags_override,
                                     parsed.export_flags_override));
        if (parsed.export_flags_override != 0) {
            const unsigned long raw_flags =
                static_cast<unsigned long>(parsed.export_flags_override);
            if ((raw_flags & ~kObmmExportFlagMask) != 0 ||
                (raw_flags & kObmmExportFlagAllowMmap) == 0) {
                return Status::InvalidArgument(
                    "transports/ubmem/export_flags_override must include "
                    "OBMM_EXPORT_FLAG_ALLOW_MMAP and contain only valid OBMM "
                    "export flags" LOC_MARK);
            }
        }
        CHECK_STATUS(readNonNegative(config,
                                     "transports/ubmem/import_flags_override",
                                     parsed.import_flags_override,
                                     parsed.import_flags_override));
        if (parsed.import_flags_override != 0) {
            const unsigned long raw_flags =
                static_cast<unsigned long>(parsed.import_flags_override);
            if ((raw_flags & ~kObmmImportFlagMask) != 0 ||
                (raw_flags & kObmmImportFlagAllowMmap) == 0 ||
                (raw_flags & kObmmImportFlagPreimport) != 0 ||
                (raw_flags & kObmmImportFlagNumaRemote) != 0) {
                return Status::InvalidArgument(
                    "transports/ubmem/import_flags_override must include "
                    "OBMM_IMPORT_FLAG_ALLOW_MMAP and cannot set incompatible "
                    "OBMM_IMPORT_FLAG_PREIMPORT or "
                    "OBMM_IMPORT_FLAG_NUMA_REMOTE flags" LOC_MARK);
            }
        }

        uint64_t granularity = parsed.export_granularity_bytes;
        CHECK_STATUS(readPositive(config,
                                  "transports/ubmem/export_granularity_bytes",
                                  granularity, granularity));
        if (granularity < kMinGranularityBytes ||
            (granularity & (granularity - 1)) != 0 ||
            granularity > std::numeric_limits<size_t>::max()) {
            return Status::InvalidArgument(
                "transports/ubmem/export_granularity_bytes must be a power of "
                "two >= 4096" LOC_MARK);
        }
        parsed.export_granularity_bytes = static_cast<size_t>(granularity);

        CHECK_STATUS(readBool(config, "transports/ubmem/enable_useraddr_export",
                              parsed.enable_useraddr_export,
                              parsed.enable_useraddr_export));

        CHECK_STATUS(readSignedInt(config, "transports/ubmem/default_numa_node",
                                   parsed.default_numa_node,
                                   parsed.default_numa_node));
        if (parsed.default_numa_node < -1 ||
            parsed.default_numa_node >=
                static_cast<int>(kObmmMaxLocalNumaNodes)) {
            return Status::InvalidArgument(
                "transports/ubmem/default_numa_node must be -1 or in "
                "[0, OBMM_MAX_LOCAL_NUMA_NODES)" LOC_MARK);
        }

        CHECK_STATUS(readSignedInt(config, "transports/ubmem/base_dist",
                                   parsed.base_dist, parsed.base_dist));
        if (parsed.base_dist < 0 ||
            (parsed.base_dist > 0 && parsed.base_dist <= 10) ||
            parsed.base_dist > 255) {
            return Status::InvalidArgument(
                "transports/ubmem/base_dist must be 0 or in [11, 255]"
                LOC_MARK);
        }

        // Optional local UB controller identity.
        {
            const json eid_val =
                config.get<json>("transports/ubmem/local_eid", json());
            if (!eid_val.is_null()) {
                if (!eid_val.is_string()) {
                    return Status::InvalidArgument(
                        "transports/ubmem/local_eid must be a 32-char hex "
                        "string" LOC_MARK);
                }
                CHECK_STATUS(parseEidHex(eid_val.get<std::string>(),
                                         parsed.local_eid));
                parsed.has_local_eid = true;
            }
            const json cna_val =
                config.get<json>("transports/ubmem/local_cna", json());
            if (!cna_val.is_null()) {
                if (!parsed.has_local_eid) {
                    return Status::InvalidArgument(
                        "transports/ubmem/local_cna requires local_eid"
                        LOC_MARK);
                }
                uint64_t raw_cna = 0;
                CHECK_STATUS(readNonNegativeJson(
                    cna_val, "transports/ubmem/local_cna", raw_cna));
                if (raw_cna > std::numeric_limits<uint32_t>::max()) {
                    return Status::InvalidArgument(
                        "transports/ubmem/local_cna exceeds uint32" LOC_MARK);
                }
                parsed.local_cna = static_cast<uint32_t>(raw_cna);
                parsed.has_local_cna = true;
            }
            const json numa_ctls =
                config.get<json>("transports/ubmem/numa_controllers", json());
            if (!numa_ctls.is_null()) {
                if (!numa_ctls.is_object()) {
                    return Status::InvalidArgument(
                        "transports/ubmem/numa_controllers must be a JSON "
                        "object" LOC_MARK);
                }
                for (auto it = numa_ctls.begin(); it != numa_ctls.end(); ++it) {
                    int numa_id = -1;
                    try {
                        size_t pos = 0;
                        long parsed_numa = std::stol(it.key(), &pos, 10);
                        if (pos != it.key().size() || parsed_numa < 0 ||
                            parsed_numa >=
                                static_cast<long>(kObmmMaxLocalNumaNodes)) {
                            return Status::InvalidArgument(
                                "transports/ubmem/numa_controllers has invalid "
                                "NUMA key: " +
                                it.key() + LOC_MARK);
                        }
                        numa_id = static_cast<int>(parsed_numa);
                    } catch (...) {
                        return Status::InvalidArgument(
                            "transports/ubmem/numa_controllers has non-integer "
                            "NUMA key: " +
                            it.key() + LOC_MARK);
                    }
                    if (!it.value().is_object() || !it.value().contains("eid") ||
                        !it.value().at("eid").is_string()) {
                        return Status::InvalidArgument(
                            "transports/ubmem/numa_controllers entries require "
                            "string field 'eid'" LOC_MARK);
                    }
                    ObmmControllerInfo info{};
                    info.numa_node = numa_id;
                    CHECK_STATUS(parseEidHex(
                        it.value().at("eid").get<std::string>(), info.eid));
                    if (it.value().contains("cna")) {
                        uint64_t raw_cna = 0;
                        CHECK_STATUS(readNonNegativeJson(
                            it.value().at("cna"),
                            "transports/ubmem/numa_controllers.cna", raw_cna));
                        if (raw_cna > std::numeric_limits<uint32_t>::max()) {
                            return Status::InvalidArgument(
                                "transports/ubmem/numa_controllers.cna exceeds "
                                "uint32" LOC_MARK);
                        }
                        info.cna = static_cast<uint32_t>(raw_cna);
                        info.has_cna = true;
                    }
                    parsed.numa_controllers[numa_id] = info;
                }
            }
        }

        // Optional consumer remote PA translation parameters.
        {
            const json offset_val =
                config.get<json>("transports/ubmem/import_pa_offset", json());
            if (!offset_val.is_null()) {
                CHECK_STATUS(readSignedInt64(
                    config, "transports/ubmem/import_pa_offset",
                    parsed.import_pa_offset, parsed.import_pa_offset));
                parsed.has_import_pa_offset = true;
            }
        }
        CHECK_STATUS(readBool(config,
                              "transports/ubmem/allow_identity_import_pa",
                              parsed.allow_identity_import_pa,
                              parsed.allow_identity_import_pa));
        {
            const json peer_map =
                config.get<json>("transports/ubmem/peer_import_pa_map", json());
            if (!peer_map.is_null()) {
                if (!peer_map.is_object()) {
                    return Status::InvalidArgument(
                        "transports/ubmem/peer_import_pa_map must be a JSON "
                        "object" LOC_MARK);
                }
                for (auto it = peer_map.begin(); it != peer_map.end(); ++it) {
                    if (it.key().empty() || !it.value().is_object() ||
                        !it.value().contains("pa_base")) {
                        return Status::InvalidArgument(
                            "transports/ubmem/peer_import_pa_map entries "
                            "require object with 'pa_base'" LOC_MARK);
                    }
                    PeerImportPaWindow win{};
                    CHECK_STATUS(readNonNegativeJson(
                        it.value().at("pa_base"),
                        "transports/ubmem/peer_import_pa_map.pa_base",
                        win.pa_base));
                    if (win.pa_base == 0) {
                        return Status::InvalidArgument(
                            "transports/ubmem/peer_import_pa_map.pa_base must "
                            "be positive" LOC_MARK);
                    }
                    if (it.value().contains("uba_base")) {
                        CHECK_STATUS(readNonNegativeJson(
                            it.value().at("uba_base"),
                            "transports/ubmem/peer_import_pa_map.uba_base",
                            win.uba_base));
                    }
                    if (it.value().contains("size")) {
                        CHECK_STATUS(readNonNegativeJson(
                            it.value().at("size"),
                            "transports/ubmem/peer_import_pa_map.size",
                            win.size));
                        if (win.size == 0) {
                            return Status::InvalidArgument(
                                "transports/ubmem/peer_import_pa_map.size must "
                                "be positive when specified" LOC_MARK);
                        }
                    }
                    parsed.peer_import_pa_map[it.key()] = win;
                }
            }
        }

        uint64_t worker_count = parsed.worker_count;
        CHECK_STATUS(readNonNegative(config, "transports/ubmem/worker_count",
                                     worker_count, worker_count));
        if (worker_count > kMaxWorkerCount) {
            return Status::InvalidArgument(
                "transports/ubmem/worker_count must be <= 128" LOC_MARK);
        }
        parsed.worker_count = static_cast<size_t>(worker_count);

        uint64_t async_threshold = parsed.async_threshold_bytes;
        CHECK_STATUS(readNonNegative(config,
                                     "transports/ubmem/async_threshold_bytes",
                                     async_threshold, async_threshold));
        if (async_threshold > std::numeric_limits<size_t>::max()) {
            return Status::InvalidArgument(
                "transports/ubmem/async_threshold_bytes exceeds size_t"
                LOC_MARK);
        }
        parsed.async_threshold_bytes = static_cast<size_t>(async_threshold);

        uint64_t slice_size = parsed.slice_size_bytes;
        CHECK_STATUS(readPositive(config, "transports/ubmem/slice_size_bytes",
                                  slice_size, slice_size));
        if (slice_size < kMinSliceSizeBytes ||
            slice_size > std::numeric_limits<size_t>::max()) {
            return Status::InvalidArgument(
                "transports/ubmem/slice_size_bytes must be >= 4096" LOC_MARK);
        }
        parsed.slice_size_bytes = static_cast<size_t>(slice_size);

        uint64_t max_pending = parsed.max_pending_tasks;
        CHECK_STATUS(readPositive(config, "transports/ubmem/max_pending_tasks",
                                  max_pending, max_pending));
        if (max_pending > std::numeric_limits<size_t>::max()) {
            return Status::InvalidArgument(
                "transports/ubmem/max_pending_tasks exceeds size_t" LOC_MARK);
        }
        parsed.max_pending_tasks = static_cast<size_t>(max_pending);

        uint64_t max_mappings = parsed.max_imported_mappings_per_peer;
        CHECK_STATUS(readPositive(
            config, "transports/ubmem/max_imported_mappings_per_peer",
            max_mappings, max_mappings));
        if (max_mappings > std::numeric_limits<size_t>::max()) {
            return Status::InvalidArgument(
                "transports/ubmem/max_imported_mappings_per_peer exceeds "
                "size_t" LOC_MARK);
        }
        parsed.max_imported_mappings_per_peer =
            static_cast<size_t>(max_mappings);

        output = std::move(parsed);
        return Status::OK();
    }

   private:
    static int hexDigit(char c) noexcept {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return 10 + (c - 'a');
        if (c >= 'A' && c <= 'F') return 10 + (c - 'A');
        return -1;
    }

    static Status parseEidHex(const std::string& raw,
                              std::array<uint8_t, 16>& out) {
        std::string compact;
        compact.reserve(32);
        for (char c : raw) {
            if (c == ':' || c == '-') continue;
            compact.push_back(c);
        }
        if (compact.size() != 32) {
            return Status::InvalidArgument(
                "UB.MEM EID must be 32 hex characters (16 bytes)" LOC_MARK);
        }
        std::array<uint8_t, 16> bytes{};
        bool any_nonzero = false;
        for (size_t i = 0; i < 16; ++i) {
            const int hi = hexDigit(compact[2 * i]);
            const int lo = hexDigit(compact[2 * i + 1]);
            if (hi < 0 || lo < 0) {
                return Status::InvalidArgument(
                    "UB.MEM EID contains non-hex character" LOC_MARK);
            }
            bytes[i] = static_cast<uint8_t>((hi << 4) | lo);
            if (bytes[i] != 0) any_nonzero = true;
        }
        if (!any_nonzero) {
            return Status::InvalidArgument("UB.MEM EID must not be all-zero"
                                           LOC_MARK);
        }
        out = bytes;
        return Status::OK();
    }

    static Status readBool(const Config& config, const char* key,
                           bool default_value, bool& output) {
        const json value = config.get<json>(key, json());
        if (value.is_null()) {
            output = default_value;
            return Status::OK();
        }
        if (!value.is_boolean()) {
            return Status::InvalidArgument(std::string(key) +
                                           " must be a boolean");
        }
        output = value.get<bool>();
        return Status::OK();
    }

    static Status readNonEmptyString(const Config& config, const char* key,
                                     const std::string& default_value,
                                     std::string& output) {
        const json value = config.get<json>(key, json());
        if (value.is_null()) {
            output = default_value;
            return Status::OK();
        }
        if (!value.is_string()) {
            return Status::InvalidArgument(std::string(key) +
                                           " must be a string");
        }
        auto str = value.get<std::string>();
        if (str.empty()) {
            return Status::InvalidArgument(std::string(key) +
                                           " must not be empty");
        }
        output = std::move(str);
        return Status::OK();
    }

    static Status readSignedInt64(const Config& config, const char* key,
                                  int64_t default_value, int64_t& output) {
        const json value = config.get<json>(key, json());
        if (value.is_null()) {
            output = default_value;
            return Status::OK();
        }
        if (!value.is_number_integer()) {
            return Status::InvalidArgument(std::string(key) +
                                           " must be an integer");
        }
        if (value.is_number_unsigned()) {
            const uint64_t u = value.get<uint64_t>();
            if (u > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
                return Status::InvalidArgument(std::string(key) +
                                               " is outside int64 range");
            }
            output = static_cast<int64_t>(u);
            return Status::OK();
        }
        output = value.get<int64_t>();
        return Status::OK();
    }

    static Status readSignedInt(const Config& config, const char* key,
                                int default_value, int& output) {
        int64_t signed_value = default_value;
        CHECK_STATUS(readSignedInt64(config, key, default_value, signed_value));
        if (signed_value < std::numeric_limits<int>::min() ||
            signed_value > std::numeric_limits<int>::max()) {
            return Status::InvalidArgument(std::string(key) +
                                           " is outside int range");
        }
        output = static_cast<int>(signed_value);
        return Status::OK();
    }

    static Status readNonNegativeJson(const json& value, const char* key,
                                      uint64_t& output) {
        if (!value.is_number_integer()) {
            return Status::InvalidArgument(std::string(key) +
                                           " must be a non-negative integer");
        }
        if (value.is_number_unsigned()) {
            output = value.get<uint64_t>();
            return Status::OK();
        }
        const int64_t signed_value = value.get<int64_t>();
        if (signed_value < 0) {
            return Status::InvalidArgument(std::string(key) +
                                           " must be a non-negative integer");
        }
        output = static_cast<uint64_t>(signed_value);
        return Status::OK();
    }

    static Status readNonNegative(const Config& config, const char* key,
                                  uint64_t default_value, uint64_t& output) {
        const json value = config.get<json>(key, json());
        if (value.is_null()) {
            output = default_value;
            return Status::OK();
        }
        return readNonNegativeJson(value, key, output);
    }

    static Status readPositive(const Config& config, const char* key,
                               uint64_t default_value, uint64_t& output) {
        uint64_t parsed = default_value;
        CHECK_STATUS(readNonNegative(config, key, default_value, parsed));
        if (parsed == 0) {
            return Status::InvalidArgument(std::string(key) +
                                           " must be positive");
        }
        output = parsed;
        return Status::OK();
    }
};

}  // namespace mooncake::tent::ubmem

#endif  // TENT_TRANSPORT_UBMEM_PARAMS_H_
