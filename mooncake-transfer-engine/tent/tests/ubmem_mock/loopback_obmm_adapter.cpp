// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "loopback_obmm_adapter.h"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <map>
#include <mutex>
#include <string>
#include <unordered_map>

namespace mooncake::tent::ubmem::mock {
namespace {

constexpr char kTagShm[4] = {'S', 'H', 'M', '\0'};
constexpr char kTagUsr[4] = {'U', 'S', 'R', '\0'};

struct UserAddrPayload {
    char tag[4];
    int64_t pid;
    uint64_t entry_id;
};

struct GlobalCounters {
    std::atomic<uint64_t> export_pool_calls{0};
    std::atomic<uint64_t> export_useraddr_calls{0};
    std::atomic<uint64_t> unexport_calls{0};
    std::atomic<uint64_t> import_calls{0};
    std::atomic<uint64_t> unimport_calls{0};
    std::atomic<uint64_t> map_calls{0};
    std::atomic<uint64_t> unmap_calls{0};
    std::atomic<uint64_t> accel_copy_calls{0};
    std::atomic<uint64_t> next_id{1};
    std::atomic<uint64_t> next_instance_id{1};
};

// Each process owns a disjoint 1 TiB UBA aperture: bit 62 marks mock pool
// UBAs, bits [40, 62) carry the full 22-bit Linux PID (pid_max <= 2^22), and
// bits [0, 40) identify a live pool window in this process.
constexpr uint64_t kProcessUbaAperture = 1ULL << 40;

struct PoolWindows {
    std::mutex mutex;
    std::map<uint64_t, uint64_t> live;  // offset -> exclusive end
    uint64_t start = 0;
};

PoolWindows& poolWindows() {
    static auto* windows = new PoolWindows;
    return *windows;
}

struct PoolWindow {
    uint64_t offset = kProcessUbaAperture;

    ~PoolWindow() {
        if (offset == kProcessUbaAperture) return;
        auto& windows = poolWindows();
        std::lock_guard<std::mutex> lock(windows.mutex);
        windows.live.erase(offset);
    }
};

std::unique_ptr<PoolWindow> reservePoolWindow(uint64_t length, uint64_t align) {
    if (align == 0 || align > kProcessUbaAperture || length == 0 ||
        length > kProcessUbaAperture) {
        return nullptr;
    }
    auto lease = std::make_unique<PoolWindow>();
    auto& windows = poolWindows();
    std::lock_guard<std::mutex> lock(windows.mutex);
    auto alignUp = [align](uint64_t value) {
        return ((value + align - 1) / align) * align;
    };
    length = alignUp(length);
    if (length > kProcessUbaAperture) return nullptr;
    uint64_t offset = alignUp(windows.start);
    for (const auto& [start, end] : windows.live) {
        if (end <= offset) continue;
        if (start > offset && length <= start - offset) break;
        offset = alignUp(end);
    }
    if (offset > kProcessUbaAperture - length) return nullptr;
    windows.live.emplace(offset, offset + length);
    lease->offset = offset;
    return lease;
}

uint64_t processUbaBase() {
    const uint64_t pid_u64 =
        static_cast<uint64_t>(static_cast<uint32_t>(::getpid()));
    return 0x4000000000000000ULL | ((pid_u64 & 0x3FFFFFULL) << 40);
}

GlobalCounters& counters() {
    static GlobalCounters g;
    return g;
}

struct UserAddrRegistryEntry {
    pid_t pid = 0;
    void* va = nullptr;
    size_t length = 0;
};

struct SharedUserAddrRegistry {
    std::mutex mu;
    std::unordered_map<uint64_t, UserAddrRegistryEntry> entries;
};

SharedUserAddrRegistry& userAddrRegistry() {
    static SharedUserAddrRegistry reg;
    return reg;
}

struct AddrRange {
    uint64_t start = 0;
    uint64_t length = 0;
};

bool rangesOverlap(const AddrRange& a, const AddrRange& b) {
    if (a.length == 0 || b.length == 0) return false;
    const uint64_t a_end = a.start + a.length;
    const uint64_t b_end = b.start + b.length;
    return a.start < b_end && b.start < a_end;
}

class LoopbackObmmAdapter final : public ObmmAdapter {
   public:
    ~LoopbackObmmAdapter() override { (void)shutdown(); }

    bool available() const noexcept override { return true; }
    bool usesIdentityImportPa() const noexcept override { return true; }

    Status initialize(const UbMemParams& params) override {
        std::lock_guard<std::mutex> lock(mu_);
        granularity_ = params.export_granularity_bytes;
        use_accel_ = params.use_accel;
        if (instance_id_ == 0) {
            instance_id_ = counters().next_instance_id.fetch_add(
                1, std::memory_order_relaxed);
        }
        const uint64_t pid_u64 =
            static_cast<uint64_t>(static_cast<uint32_t>(::getpid()));

        default_ctrl_ = ObmmControllerInfo{};
        if (!params.lookupConfiguredController(params.default_numa_node,
                                               default_ctrl_)) {
            // Distinct default controller identity per (process, instance):
            // full 32-bit PID and full 64-bit instance id, never truncated.
            default_ctrl_.eid[0] = 0x01;
            const uint32_t pid32 = static_cast<uint32_t>(pid_u64);
            const uint64_t inst64 = instance_id_;
            const uint32_t inst32 = static_cast<uint32_t>(instance_id_);
            std::memcpy(default_ctrl_.eid.data() + 4, &pid32, sizeof(pid32));
            std::memcpy(default_ctrl_.eid.data() + 8, &inst64, sizeof(inst64));
            default_ctrl_.cna = static_cast<uint32_t>(
                1u + (((pid32 * 2654435761u) ^ (inst32 * 40503u)) & 0xFFFFu));
            default_ctrl_.has_cna = true;
            default_ctrl_.numa_node = 0;
        } else if (!default_ctrl_.has_cna) {
            default_ctrl_.cna = static_cast<uint32_t>(
                1u + (((static_cast<uint32_t>(pid_u64) * 2654435761u) ^
                       (static_cast<uint32_t>(instance_id_) * 40503u)) &
                      0xFFFFu));
            default_ctrl_.has_cna = true;
        }
        initialized_ = true;
        return Status::OK();
    }

    Status shutdown() override {
        std::lock_guard<std::mutex> lock(mu_);
        for (const auto& [id, rec] : exported_shm_) {
            ::shm_unlink(rec.shm_name.c_str());
        }
        exported_shm_.clear();
        if (!exported_usr_.empty()) {
            std::lock_guard<std::mutex> reg_lock(userAddrRegistry().mu);
            for (const auto& [id, entry_id] : exported_usr_) {
                userAddrRegistry().entries.erase(entry_id);
            }
            exported_usr_.clear();
        }
        imported_shm_.clear();
        imported_usr_.clear();
        imported_ranges_.clear();
        mapped_usr_addrs_.clear();
        initialized_ = false;
        return Status::OK();
    }

    Status resolveLocalController(int preferred_numa,
                                  ObmmControllerInfo& out) override {
        std::lock_guard<std::mutex> lock(mu_);
        if (!initialized_) {
            return Status::InvalidArgument(
                "LoopbackObmmAdapter not initialized" LOC_MARK);
        }
        out = default_ctrl_;
        if (preferred_numa >= 0) {
            out.numa_node = preferred_numa;
        }
        return Status::OK();
    }

    Status resolveLocalControllerByEid(const std::array<uint8_t, 16>& eid,
                                       ObmmControllerInfo& out) override {
        std::lock_guard<std::mutex> lock(mu_);
        if (!initialized_) {
            return Status::InvalidArgument(
                "LoopbackObmmAdapter not initialized" LOC_MARK);
        }
        if (default_ctrl_.eid == eid) {
            out = default_ctrl_;
            return Status::OK();
        }
        return Status::DeviceNotFound(
            "No mock UB controller matches requested EID" LOC_MARK);
    }

    Status exportPool(const std::vector<size_t>& numa_lengths,
                      unsigned long /*flags*/,
                      ObmmExportResult& result) override {
        std::lock_guard<std::mutex> lock(mu_);
        if (!initialized_) {
            return Status::InvalidArgument(
                "LoopbackObmmAdapter not initialized" LOC_MARK);
        }
        if (isAllZeroEid(result.desc.deid)) {
            return Status::InvalidArgument(
                "obmm_export requires non-zero provider controller deid"
                LOC_MARK);
        }
        size_t total = 0;
        for (size_t len : numa_lengths) {
            if (len > std::numeric_limits<size_t>::max() - total) {
                return Status::InvalidArgument(
                    "exportPool total length overflows" LOC_MARK);
            }
            total += len;
        }
        if (total == 0) {
            return Status::InvalidArgument(
                "exportPool total length must be > 0" LOC_MARK);
        }

        const uint64_t align =
            std::max<uint64_t>(granularity_, 2ULL * 1024ULL * 1024ULL);
        auto window = reservePoolWindow(total, align);
        if (!window) {
            return Status::InternalError(
                "Mock OBMM per-process UBA aperture exhausted" LOC_MARK);
        }
        const uint64_t uba = processUbaBase() + window->offset;

        const uint64_t id =
            counters().next_id.fetch_add(1, std::memory_order_relaxed);
        const std::string shm_name =
            "/mc_ubmem_mock_" + std::to_string(static_cast<long>(getpid())) +
            "_" + std::to_string(id);
        if (sizeof(kTagShm) + shm_name.size() > kObmmMaxPrivLen) {
            return Status::InternalError("Mock shm name exceeds priv capacity"
                                         LOC_MARK);
        }

        const int fd =
            ::shm_open(shm_name.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
        if (fd < 0) {
            return Status::InternalError(
                "Mock shm_open failed: " + std::string(std::strerror(errno)) +
                LOC_MARK);
        }
        if (::ftruncate(fd, static_cast<off_t>(total)) != 0) {
            const int err = errno;
            ::close(fd);
            ::shm_unlink(shm_name.c_str());
            return Status::InternalError(
                "Mock ftruncate failed: " + std::string(std::strerror(err)) +
                LOC_MARK);
        }
        ::close(fd);

        ObmmMemDesc desc{};
        desc.addr = uba;
        desc.length = total;
        // Preserve caller-provided provider deid and zero scna/dcna, matching
        // real libobmm obmm_export() output behavior.
        std::memcpy(desc.deid, result.desc.deid, sizeof(desc.deid));
        desc.tokenid = static_cast<uint32_t>(0x10000u + (id & 0xFFFFu));
        desc.scna = 0;
        desc.dcna = 0;
        std::memcpy(desc.priv, kTagShm, sizeof(kTagShm));
        std::memcpy(desc.priv + sizeof(kTagShm), shm_name.data(),
                    shm_name.size());
        desc.priv_len = static_cast<uint16_t>(sizeof(kTagShm) + shm_name.size());

        exported_shm_[id] = ShmRecord{shm_name, total, std::move(window)};
        result.mem_id = id;
        result.desc = desc;
        counters().export_pool_calls.fetch_add(1, std::memory_order_relaxed);
        return Status::OK();
    }

    Status exportUserAddr(pid_t pid, void* va, size_t length,
                          unsigned long flags,
                          ObmmExportResult& result) override {
        std::lock_guard<std::mutex> lock(mu_);
        if (!initialized_) {
            return Status::InvalidArgument(
                "LoopbackObmmAdapter not initialized" LOC_MARK);
        }
        if (flags != 0) {
            return Status::InvalidArgument(
                "obmm_export_useraddr requires flags == 0" LOC_MARK);
        }
        if (isAllZeroEid(result.desc.deid)) {
            return Status::InvalidArgument(
                "obmm_export_useraddr requires non-zero provider controller "
                "deid" LOC_MARK);
        }
        const auto addr_u64 = reinterpret_cast<uintptr_t>(va);
        if (!va || length == 0 || (addr_u64 % granularity_) != 0 ||
            (length % granularity_) != 0) {
            return Status::InvalidArgument(
                "exportUserAddr requires granularity-aligned address and "
                "length" LOC_MARK);
        }

        const pid_t effective_pid = (pid == 0) ? ::getpid() : pid;
        const uint64_t id =
            counters().next_id.fetch_add(1, std::memory_order_relaxed);
        {
            std::lock_guard<std::mutex> reg_lock(userAddrRegistry().mu);
            userAddrRegistry().entries[id] =
                UserAddrRegistryEntry{effective_pid, va, length};
        }

        UserAddrPayload payload{};
        std::memcpy(payload.tag, kTagUsr, sizeof(kTagUsr));
        payload.pid = static_cast<int64_t>(effective_pid);
        payload.entry_id = id;

        ObmmMemDesc desc{};
        desc.addr = static_cast<uint64_t>(addr_u64);
        desc.length = length;
        std::memcpy(desc.deid, result.desc.deid, sizeof(desc.deid));
        desc.tokenid = static_cast<uint32_t>(0x20000u + (id & 0xFFFFu));
        desc.scna = 0;
        desc.dcna = 0;
        std::memcpy(desc.priv, &payload, sizeof(payload));
        desc.priv_len = static_cast<uint16_t>(sizeof(payload));

        exported_usr_[id] = id;
        result.mem_id = id;
        result.desc = desc;
        counters().export_useraddr_calls.fetch_add(1,
                                                   std::memory_order_relaxed);
        return Status::OK();
    }

    Status unexportMemory(uint64_t mem_id, unsigned long /*flags*/) override {
        std::lock_guard<std::mutex> lock(mu_);
        if (mem_id == kObmmInvalidMemId) return Status::OK();

        if (auto it = exported_shm_.find(mem_id); it != exported_shm_.end()) {
            ::shm_unlink(it->second.shm_name.c_str());
            exported_shm_.erase(it);
            counters().unexport_calls.fetch_add(1, std::memory_order_relaxed);
            return Status::OK();
        }
        if (auto it = exported_usr_.find(mem_id); it != exported_usr_.end()) {
            {
                std::lock_guard<std::mutex> reg_lock(userAddrRegistry().mu);
                userAddrRegistry().entries.erase(it->second);
            }
            exported_usr_.erase(it);
            counters().unexport_calls.fetch_add(1, std::memory_order_relaxed);
            return Status::OK();
        }
        return Status::InvalidEntry("Unknown mock exported mem_id" LOC_MARK);
    }

    Status importMemory(const ObmmMemDesc& desc, unsigned long flags,
                        int /*base_dist*/, int& out_numa,
                        uint64_t& out_mem_id) override {
        std::lock_guard<std::mutex> lock(mu_);
        if (!initialized_) {
            return Status::InvalidArgument(
                "LoopbackObmmAdapter not initialized" LOC_MARK);
        }
        if (desc.addr == 0 || desc.length == 0 ||
            desc.length > std::numeric_limits<uint64_t>::max() - desc.addr ||
            desc.priv_len < sizeof(kTagShm) ||
            desc.priv_len > kObmmMaxPrivLen) {
            return Status::InvalidArgument("Invalid mock ObmmMemDesc" LOC_MARK);
        }
        if ((flags & kObmmImportFlagAllowMmap) == 0) {
            return Status::InvalidArgument(
                "Mock obmm_import requires OBMM_IMPORT_FLAG_ALLOW_MMAP"
                LOC_MARK);
        }
        if (isAllZeroEid(desc.seid) || desc.scna == 0) {
            return Status::InvalidArgument(
                "obmm_import requires non-zero consumer seid and scna"
                LOC_MARK);
        }

        // Mirror real OBMM non-preimport rule: overlapping physical import
        // ranges return EEXIST.
        const AddrRange requested{desc.addr, desc.length};
        for (const auto& [existing_id, existing_range] : imported_ranges_) {
            if (rangesOverlap(existing_range, requested)) {
                return Status::InvalidEntry(
                    "obmm_import failed (errno=17: File exists / overlapping "
                    "physical import range)" LOC_MARK);
            }
        }

        const uint64_t id =
            counters().next_id.fetch_add(1, std::memory_order_relaxed);
        if (std::memcmp(desc.priv, kTagShm, sizeof(kTagShm)) == 0) {
            std::string shm_name(
                reinterpret_cast<const char*>(desc.priv + sizeof(kTagShm)),
                desc.priv_len - sizeof(kTagShm));
            imported_shm_[id] = ShmRecord{std::move(shm_name), desc.length};
            imported_ranges_[id] = requested;
            out_numa = 0;
            out_mem_id = id;
            counters().import_calls.fetch_add(1, std::memory_order_relaxed);
            return Status::OK();
        }

        if (std::memcmp(desc.priv, kTagUsr, sizeof(kTagUsr)) == 0) {
            if (desc.priv_len != sizeof(UserAddrPayload)) {
                return Status::InvalidArgument(
                    "Corrupt mock useraddr payload" LOC_MARK);
            }
            UserAddrPayload payload{};
            std::memcpy(&payload, desc.priv, sizeof(payload));
            if (payload.pid != static_cast<int64_t>(getpid())) {
                return Status::NotImplemented(
                    "Mock useraddr import only supports in-process peers"
                    LOC_MARK);
            }
            UserAddrRegistryEntry entry{};
            {
                std::lock_guard<std::mutex> reg_lock(userAddrRegistry().mu);
                auto it = userAddrRegistry().entries.find(payload.entry_id);
                if (it == userAddrRegistry().entries.end()) {
                    return Status::InvalidEntry(
                        "Mock useraddr export no longer exists" LOC_MARK);
                }
                entry = it->second;
            }
            if (entry.length != desc.length) {
                return Status::InvalidArgument(
                    "Mock useraddr length mismatch" LOC_MARK);
            }
            imported_usr_[id] = entry;
            imported_ranges_[id] = requested;
            out_numa = 0;
            out_mem_id = id;
            counters().import_calls.fetch_add(1, std::memory_order_relaxed);
            return Status::OK();
        }

        return Status::InvalidArgument("Unknown mock ObmmMemDesc tag" LOC_MARK);
    }

    Status unimportMemory(uint64_t mem_id, unsigned long /*flags*/) override {
        std::lock_guard<std::mutex> lock(mu_);
        if (mem_id == kObmmInvalidMemId) return Status::OK();
        imported_ranges_.erase(mem_id);
        if (imported_shm_.erase(mem_id) > 0 ||
            imported_usr_.erase(mem_id) > 0) {
            counters().unimport_calls.fetch_add(1, std::memory_order_relaxed);
            return Status::OK();
        }
        return Status::InvalidEntry("Unknown mock imported mem_id" LOC_MARK);
    }

    Status mapDevice(uint64_t mem_id, size_t length, bool /*cacheable*/,
                     void*& out_addr) override {
        std::lock_guard<std::mutex> lock(mu_);
        if (!initialized_) {
            return Status::InvalidArgument(
                "LoopbackObmmAdapter not initialized" LOC_MARK);
        }
        auto mapShm = [&](const ShmRecord& rec) -> Status {
            if (length > rec.length) {
                return Status::InvalidArgument(
                    "mapDevice length exceeds exported size" LOC_MARK);
            }
            const int fd = ::shm_open(rec.shm_name.c_str(), O_RDWR, 0600);
            if (fd < 0) {
                return Status::InternalError(
                    "Mock shm_open failed for " + rec.shm_name + ": " +
                    std::strerror(errno) + LOC_MARK);
            }
            struct stat st {};
            if (::fstat(fd, &st) != 0 || st.st_size < 0 ||
                static_cast<size_t>(st.st_size) < length) {
                ::close(fd);
                return Status::InternalError(
                    "Mock shm backing shorter than requested length" LOC_MARK);
            }
            void* mapped = ::mmap(nullptr, length, PROT_READ | PROT_WRITE,
                                  MAP_SHARED, fd, 0);
            const int err = errno;
            ::close(fd);
            if (mapped == MAP_FAILED) {
                return Status::InternalError("Mock mmap failed: " +
                                             std::string(std::strerror(err)) +
                                             LOC_MARK);
            }
            out_addr = mapped;
            counters().map_calls.fetch_add(1, std::memory_order_relaxed);
            return Status::OK();
        };

        if (auto it = exported_shm_.find(mem_id); it != exported_shm_.end()) {
            return mapShm(it->second);
        }
        if (auto it = imported_shm_.find(mem_id); it != imported_shm_.end()) {
            return mapShm(it->second);
        }
        if (auto it = imported_usr_.find(mem_id); it != imported_usr_.end()) {
            if (length > it->second.length) {
                return Status::InvalidArgument(
                    "mapDevice length exceeds useraddr size" LOC_MARK);
            }
            out_addr = it->second.va;
            mapped_usr_addrs_[out_addr] += 1;
            counters().map_calls.fetch_add(1, std::memory_order_relaxed);
            return Status::OK();
        }
        return Status::InvalidEntry("Unknown mock mem_id in mapDevice"
                                    LOC_MARK);
    }

    Status unmapDevice(void* addr, size_t length) override {
        std::lock_guard<std::mutex> lock(mu_);
        if (!addr || length == 0) return Status::OK();
        if (auto it = mapped_usr_addrs_.find(addr);
            it != mapped_usr_addrs_.end()) {
            if (it->second <= 1) {
                mapped_usr_addrs_.erase(it);
            } else {
                it->second -= 1;
            }
            counters().unmap_calls.fetch_add(1, std::memory_order_relaxed);
            return Status::OK();
        }
        if (::munmap(addr, length) != 0) {
            return Status::InternalError("Mock munmap failed: " +
                                         std::string(std::strerror(errno)) +
                                         LOC_MARK);
        }
        counters().unmap_calls.fetch_add(1, std::memory_order_relaxed);
        return Status::OK();
    }

    bool hasAccelCopy() const noexcept override {
        return initialized_ && use_accel_;
    }

    Status accelMemcpy(void* dst, const void* src, size_t length,
                       size_t /*threads*/, unsigned int /*flags*/) override {
        if (!hasAccelCopy()) {
            return Status::NotImplemented("Mock accel copy disabled" LOC_MARK);
        }
        if (length > 0) {
            std::memcpy(dst, src, length);
        }
        counters().accel_copy_calls.fetch_add(1, std::memory_order_relaxed);
        return Status::OK();
    }

   private:
    struct ShmRecord {
        std::string shm_name;
        size_t length = 0;
        std::unique_ptr<PoolWindow> window{};  // owned only by an export
    };

    std::mutex mu_;
    bool initialized_{false};
    bool use_accel_{false};
    uint64_t instance_id_{0};
    size_t granularity_{2u * 1024u * 1024u};
    ObmmControllerInfo default_ctrl_{};
    std::unordered_map<uint64_t, ShmRecord> exported_shm_;
    std::unordered_map<uint64_t, uint64_t> exported_usr_;
    std::unordered_map<uint64_t, ShmRecord> imported_shm_;
    std::unordered_map<uint64_t, UserAddrRegistryEntry> imported_usr_;
    std::unordered_map<uint64_t, AddrRange> imported_ranges_;
    std::unordered_map<void*, size_t> mapped_usr_addrs_;
};

}  // namespace

bool loopbackRequested() {
    const char* value = std::getenv(kLoopbackEnv);
    return value != nullptr && value[0] != '\0' && std::strcmp(value, "0") != 0;
}

std::shared_ptr<ObmmAdapter> createLoopbackObmmAdapter() {
    return std::make_shared<LoopbackObmmAdapter>();
}

LoopbackObmmStats loopbackStats() {
    LoopbackObmmStats out;
    out.export_pool_calls =
        counters().export_pool_calls.load(std::memory_order_relaxed);
    out.export_useraddr_calls =
        counters().export_useraddr_calls.load(std::memory_order_relaxed);
    out.unexport_calls =
        counters().unexport_calls.load(std::memory_order_relaxed);
    out.import_calls = counters().import_calls.load(std::memory_order_relaxed);
    out.unimport_calls =
        counters().unimport_calls.load(std::memory_order_relaxed);
    out.map_calls = counters().map_calls.load(std::memory_order_relaxed);
    out.unmap_calls = counters().unmap_calls.load(std::memory_order_relaxed);
    out.accel_copy_calls =
        counters().accel_copy_calls.load(std::memory_order_relaxed);
    return out;
}

uint64_t processUbaApertureForTest() { return kProcessUbaAperture; }

uint64_t processUbaCursorForTest() {
    auto& windows = poolWindows();
    std::lock_guard<std::mutex> lock(windows.mutex);
    return windows.start;
}

void setProcessUbaCursorForTest(uint64_t offset) {
    auto& windows = poolWindows();
    std::lock_guard<std::mutex> lock(windows.mutex);
    windows.start = std::min(offset, kProcessUbaAperture);
}

void resetLoopbackStats() {
    counters().export_pool_calls.store(0, std::memory_order_relaxed);
    counters().export_useraddr_calls.store(0, std::memory_order_relaxed);
    counters().unexport_calls.store(0, std::memory_order_relaxed);
    counters().import_calls.store(0, std::memory_order_relaxed);
    counters().unimport_calls.store(0, std::memory_order_relaxed);
    counters().map_calls.store(0, std::memory_order_relaxed);
    counters().unmap_calls.store(0, std::memory_order_relaxed);
    counters().accel_copy_calls.store(0, std::memory_order_relaxed);
}

}  // namespace mooncake::tent::ubmem::mock
