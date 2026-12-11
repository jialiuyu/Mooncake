// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "tent/transport/ubmem/obmm_adapter.h"

#if defined(TENT_UBMEM_MOCK_ADAPTER) && TENT_UBMEM_MOCK_ADAPTER
#include "loopback_obmm_adapter.h"
#endif

#include <dlfcn.h>
#include <fcntl.h>
#include <glog/logging.h>
#include <glob.h>
#include <libgen.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <mutex>
#include <string>

namespace mooncake::tent::ubmem {
namespace {

constexpr char kUnavailableMessage[] =
    "TENT ubmem (OBMM) adapter is unavailable";
constexpr unsigned int kMaxSysfsControllers = 8;

std::string formatErrno(const char* op, int err) {
    return std::string(op) + " failed (errno=" + std::to_string(err) + ": " +
           std::strerror(err) + ")";
}

bool readSysfsUint64(const std::string& path, uint64_t& out) {
    FILE* fp = std::fopen(path.c_str(), "r");
    if (!fp) return false;
    char buf[64]{};
    const size_t nread = std::fread(buf, 1, sizeof(buf) - 1, fp);
    std::fclose(fp);
    if (nread == 0) return false;
    buf[nread] = '\0';
    errno = 0;
    char* end = nullptr;
    const unsigned long long val = std::strtoull(buf, &end, 0);
    if (end == buf || errno == ERANGE) return false;
    out = static_cast<uint64_t>(val);
    return true;
}

bool readSysfsInt(const std::string& path, int& out) {
    FILE* fp = std::fopen(path.c_str(), "r");
    if (!fp) return false;
    char buf[64]{};
    const size_t nread = std::fread(buf, 1, sizeof(buf) - 1, fp);
    std::fclose(fp);
    if (nread == 0) return false;
    buf[nread] = '\0';
    errno = 0;
    char* end = nullptr;
    const long val = std::strtol(buf, &end, 0);
    if (end == buf || errno == ERANGE || val < std::numeric_limits<int>::min() ||
        val > std::numeric_limits<int>::max()) {
        return false;
    }
    out = static_cast<int>(val);
    return true;
}

// Mirrors openEuler libobmm vendor_adaptor.c: scans
// `<ubc_sysfs_root>/ub_bus_controller{0..7}/*/ubc` and reads `eid`,
// `primary_cna`, and `numa` from the parent directory.
Status discoverSysfsControllers(const std::string& sysfs_root,
                                std::vector<ObmmControllerInfo>& out) {
    out.clear();
    for (unsigned int idx = 0; idx < kMaxSysfsControllers; ++idx) {
        const std::string pattern =
            sysfs_root + "/ub_bus_controller" + std::to_string(idx) + "/*/ubc";
        glob_t g{};
        const int rc = ::glob(pattern.c_str(), 0, nullptr, &g);
        if (rc != 0 || g.gl_pathc == 0) {
            ::globfree(&g);
            continue;
        }
        std::string match(g.gl_pathv[0]);
        ::globfree(&g);

        const size_t slash = match.rfind('/');
        if (slash == std::string::npos) continue;
        const std::string ubc_dir = match.substr(0, slash);

        uint64_t eid_raw = 0;
        uint64_t cna_raw = 0;
        int numa_id = -1;
        if (!readSysfsUint64(ubc_dir + "/eid", eid_raw) || eid_raw == 0 ||
            eid_raw > std::numeric_limits<uint32_t>::max()) {
            continue;
        }
        if (!readSysfsUint64(ubc_dir + "/primary_cna", cna_raw) ||
            cna_raw > std::numeric_limits<uint32_t>::max()) {
            continue;
        }
        (void)readSysfsInt(ubc_dir + "/numa", numa_id);

        ObmmControllerInfo info{};
        const uint32_t eid32 = static_cast<uint32_t>(eid_raw);
        // Matches vendor_adaptor.c: *(unsigned int*)sysfs_eid = eid (host
        // endian, little-endian on AArch64/x86_64).
        std::memcpy(info.eid.data(), &eid32, sizeof(eid32));
        info.cna = static_cast<uint32_t>(cna_raw);
        info.has_cna = true;
        info.numa_node = numa_id;
        out.push_back(info);
    }
    if (out.empty()) {
        return Status::DeviceNotFound(
            "No UB bus controller found under '" + sysfs_root +
            "/ub_bus_controller*/'" LOC_MARK);
    }
    return Status::OK();
}

// On kernel eb444c5d a failed ioctl can leave user PTEs changed without
// returning a mem_id. Reject ordinary pages before entering that ioctl so
// callers can still fall back to other transports.
bool isExportableHugetlbRange(void* va, size_t length) {
    uintptr_t cursor = reinterpret_cast<uintptr_t>(va);
    if (length > std::numeric_limits<uintptr_t>::max() - cursor) return false;
    uint64_t pmd_size = 0;
    if (!readSysfsUint64("/sys/kernel/mm/transparent_hugepage/hpage_pmd_size",
                         pmd_size) ||
        pmd_size == 0) {
#if defined(__aarch64__) || defined(__x86_64__)
        const long page_size = ::sysconf(_SC_PAGESIZE);
        if (page_size <= 0) return false;
        // A leaf page table on both platforms contains PAGE_SIZE / 8 PTEs.
        pmd_size =
            static_cast<uint64_t>(page_size) * (page_size / sizeof(uint64_t));
#else
        return false;
#endif
    }
    if (cursor % pmd_size || length % pmd_size) return false;
    const auto end = cursor + length;
    auto close_file = [](FILE* file) { std::fclose(file); };
    std::unique_ptr<FILE, decltype(close_file)> smaps(
        std::fopen("/proc/self/smaps", "r"), close_file);
    if (!smaps) return false;
    char line[1024];
    unsigned long start = 0, stop = 0;
    bool contains_cursor = false;
    while (std::fgets(line, sizeof(line), smaps.get())) {
        char perms[5]{};
        if (std::sscanf(line, "%lx-%lx %4s", &start, &stop, perms) == 3) {
            if (start > cursor) return false;
            contains_cursor = start <= cursor && cursor < stop;
            if (contains_cursor && perms[1] != 'w') return false;
        } else if (contains_cursor && std::strncmp(line, "VmFlags:", 8) == 0) {
            if (!std::strstr(line, " ht ")) return false;
            cursor = std::min<uintptr_t>(stop, end);
            if (cursor == end) return true;
            contains_cursor = false;
        }
    }
    return false;
}

Status classifyObmmCleanupErrno(const char* op, int err) {
    Status::Code code = Status::Code::kInternalError;
    switch (err) {
        case EBUSY:
        case EAGAIN:
        case EINTR:
            code = Status::Code::kTooManyRequests;
            break;
        case ENOENT:
            code = Status::Code::kInvalidEntry;
            break;
        case EINVAL:
            code = Status::Code::kInvalidArgument;
            break;
        default:
            break;
    }
    try {
        return Status(code, formatErrno(op, err) + LOC_MARK);
    } catch (const std::bad_alloc&) {
        return Status(code, {});
    }
}

class UnavailableObmmAdapter final : public ObmmAdapter {
   public:
    bool available() const noexcept override { return false; }

    Status initialize(const UbMemParams&) override { return unavailable(); }
    Status shutdown() override { return Status::OK(); }

    Status resolveLocalController(int, ObmmControllerInfo&) override {
        return unavailable();
    }

    Status resolveLocalControllerByEid(const std::array<uint8_t, 16>&,
                                       ObmmControllerInfo&) override {
        return unavailable();
    }

    Status exportPool(const std::vector<size_t>&, unsigned long,
                      ObmmExportResult&) override {
        return unavailable();
    }

    Status exportUserAddr(pid_t, void*, size_t, unsigned long,
                          ObmmExportResult&) override {
        return unavailable();
    }

    Status unexportMemory(uint64_t, unsigned long) override {
        return unavailable();
    }

    Status importMemory(const ObmmMemDesc&, unsigned long, int, int&,
                        uint64_t&) override {
        return unavailable();
    }

    Status unimportMemory(uint64_t, unsigned long) override {
        return unavailable();
    }

    Status mapDevice(uint64_t, size_t, bool, void*&) override {
        return unavailable();
    }

    Status unmapDevice(void*, size_t) override { return unavailable(); }

    bool hasAccelCopy() const noexcept override { return false; }

    Status accelMemcpy(void*, const void*, size_t, size_t,
                       unsigned int) override {
        return unavailable();
    }

   private:
    static Status unavailable() {
        return Status::DeviceNotFound(std::string(kUnavailableMessage) +
                                      LOC_MARK);
    }
};

class DlopenObmmAdapter final : public ObmmAdapter {
   public:
    using ObmmExportFn = uint64_t (*)(const size_t* length, unsigned long flags,
                                      void* desc);
    using ObmmExportUserAddrFn = uint64_t (*)(int pid, void* va, size_t length,
                                              unsigned long flags, void* desc);
    using ObmmUnexportFn = int (*)(uint64_t id, unsigned long flags);
    using ObmmImportFn = uint64_t (*)(const void* desc, unsigned long flags,
                                      int base_dist, int* numa);
    using ObmmUnimportFn = int (*)(uint64_t id, unsigned long flags);
    // Matches <libobmm-accel.h>:
    // void *memcpy_nc_mt(void *dst, const void *src, size_t n,
    //                    unsigned int nthreads, unsigned int flags);
    using MemcpyNcMtFn = void* (*)(void* dst, const void* src, size_t length,
                                   unsigned int num_threads,
                                   unsigned int flags);

    bool available() const noexcept override { return true; }

    Status initialize(const UbMemParams& params) override {
        std::lock_guard<std::mutex> lock(mu_);
        if (initialized_) return Status::OK();

        if (params.export_granularity_bytes < kObmmRealMinGranularityBytes) {
            return Status::InvalidArgument(
                "Real OBMM transport requires export_granularity_bytes >= "
                "2 MiB (got " +
                std::to_string(params.export_granularity_bytes) + ")" LOC_MARK);
        }

        dev_path_prefix_ = params.dev_path_prefix;
        ubc_sysfs_root_ = params.ubc_sysfs_root;
        accel_nc_dst_unsupported_.store(false, std::memory_order_relaxed);
        void* handle = dlopen(params.lib_path.c_str(), RTLD_LAZY | RTLD_LOCAL);
        if (!handle) {
            const char* err = dlerror();
            return Status::DeviceNotFound(
                "Failed to dlopen OBMM library '" + params.lib_path + "': " +
                (err ? err : "unknown error") + LOC_MARK);
        }

        auto loadRequired = [&](const char* sym, auto& out) -> Status {
            dlerror();
            void* ptr = dlsym(handle, sym);
            const char* err = dlerror();
            if (!ptr || err) {
                return Status::DeviceNotFound(
                    std::string("Missing required OBMM symbol '") + sym +
                    "': " + (err ? err : "not found") + LOC_MARK);
            }
            out = reinterpret_cast<std::decay_t<decltype(out)>>(ptr);
            return Status::OK();
        };

        CHECK_STATUS(loadRequired("obmm_export", fn_export_));
        CHECK_STATUS(loadRequired("obmm_unexport", fn_unexport_));
        CHECK_STATUS(loadRequired("obmm_import", fn_import_));
        CHECK_STATUS(loadRequired("obmm_unimport", fn_unimport_));

        dlerror();
        void* useraddr_ptr = dlsym(handle, "obmm_export_useraddr");
        if (useraddr_ptr && !dlerror()) {
            fn_export_useraddr_ =
                reinterpret_cast<ObmmExportUserAddrFn>(useraddr_ptr);
        } else {
            fn_export_useraddr_ = nullptr;
            LOG(INFO) << "obmm_export_useraddr symbol not found in "
                      << params.lib_path
                      << "; external host buffer export disabled";
        }

        lib_handle_ = handle;

        if (params.use_accel) {
            void* accel =
                dlopen(params.accel_lib_path.c_str(), RTLD_LAZY | RTLD_LOCAL);
            if (accel) {
                dlerror();
                void* copy_ptr = dlsym(accel, "memcpy_nc_mt");
                if (copy_ptr) {
                    fn_memcpy_nc_mt_ =
                        reinterpret_cast<MemcpyNcMtFn>(copy_ptr);
                    accel_handle_ = accel;
                    LOG(INFO) << "UbMem: loaded memcpy_nc_mt from "
                              << params.accel_lib_path;
                } else {
                    LOG(WARNING) << "UbMem: memcpy_nc_mt not found in "
                                 << params.accel_lib_path
                                 << "; falling back to standard memcpy";
                }
            } else {
                const char* err = dlerror();
                LOG(WARNING)
                    << "UbMem: failed to load optional accel library '"
                    << params.accel_lib_path
                    << "': " << (err ? err : "unknown")
                    << "; falling back to standard memcpy";
            }
        }

        cached_controllers_.clear();
        Status discover_status =
            discoverSysfsControllers(ubc_sysfs_root_, cached_controllers_);

        const bool has_explicit_controller =
            params.has_local_eid || !params.numa_controllers.empty();
        if (!has_explicit_controller) {
            if (!discover_status.ok()) {
                return discover_status;
            }
        } else {
            auto hasDiscoveredEid = [&](const std::array<uint8_t, 16>& eid) {
                for (const auto& info : cached_controllers_) {
                    if (info.eid == eid) return true;
                }
                return false;
            };
            if (params.has_local_eid && !params.has_local_cna &&
                (!discover_status.ok() ||
                 !hasDiscoveredEid(params.local_eid))) {
                return Status::DeviceNotFound(
                    "Configured UB.MEM local_eid has no local_cna and no "
                    "matching UBC in sysfs" LOC_MARK);
            }
            for (const auto& [numa_id, info] : params.numa_controllers) {
                (void)numa_id;
                if (!info.has_cna &&
                    (!discover_status.ok() || !hasDiscoveredEid(info.eid))) {
                    return Status::DeviceNotFound(
                        "Configured UB.MEM numa_controllers entry has no CNA "
                        "and no matching UBC in sysfs" LOC_MARK);
                }
            }
        }

        initialized_ = true;
        return Status::OK();
    }

    Status shutdown() override {
        std::lock_guard<std::mutex> lock(mu_);
        // Intentionally do not dlclose lib_handle_ / accel_handle_ so any
        // deferred teardown path never jumps through an unmapped library.
        initialized_ = false;
        cached_controllers_.clear();
        return Status::OK();
    }

    Status resolveLocalController(int preferred_numa,
                                  ObmmControllerInfo& out) override {
        std::lock_guard<std::mutex> lock(mu_);
        if (!initialized_) {
            return Status::DeviceNotFound(
                "DlopenObmmAdapter not initialized" LOC_MARK);
        }
        if (cached_controllers_.empty()) {
            CHECK_STATUS(
                discoverSysfsControllers(ubc_sysfs_root_, cached_controllers_));
        }
        if (preferred_numa >= 0) {
            for (const auto& info : cached_controllers_) {
                if (info.numa_node == preferred_numa) {
                    out = info;
                    return Status::OK();
                }
            }
            return Status::DeviceNotFound(
                "No local UB bus controller matches requested NUMA node " +
                std::to_string(preferred_numa) +
                "; refusing cross-socket UBC fallback" LOC_MARK);
        }
        out = cached_controllers_.front();
        return Status::OK();
    }

    Status resolveLocalControllerByEid(const std::array<uint8_t, 16>& eid,
                                       ObmmControllerInfo& out) override {
        std::lock_guard<std::mutex> lock(mu_);
        if (!initialized_) {
            return Status::DeviceNotFound(
                "DlopenObmmAdapter not initialized" LOC_MARK);
        }
        if (cached_controllers_.empty()) {
            CHECK_STATUS(
                discoverSysfsControllers(ubc_sysfs_root_, cached_controllers_));
        }
        for (const auto& info : cached_controllers_) {
            if (info.eid == eid) {
                out = info;
                return Status::OK();
            }
        }
        return Status::DeviceNotFound(
            "No local UB bus controller matches configured EID" LOC_MARK);
    }

    Status exportPool(const std::vector<size_t>& numa_lengths,
                      unsigned long flags, ObmmExportResult& result) override {
        if (!initialized_ || !fn_export_) {
            return Status::DeviceNotFound(
                "DlopenObmmAdapter not initialized" LOC_MARK);
        }
        if (numa_lengths.empty() ||
            numa_lengths.size() > kObmmMaxLocalNumaNodes) {
            return Status::InvalidArgument(
                "Invalid NUMA length array for obmm_export" LOC_MARK);
        }
        if (isAllZeroEid(result.desc.deid)) {
            return Status::InvalidArgument(
                "obmm_export requires non-zero provider controller deid"
                LOC_MARK);
        }
        if (result.desc.priv_len > kObmmMaxPrivLen) {
            return Status::InvalidArgument(
                "obmm_export priv_len exceeds OBMM_MAX_PRIV_LEN" LOC_MARK);
        }
        std::array<size_t, kObmmMaxLocalNumaNodes> lengths{};
        size_t total = 0;
        for (size_t i = 0; i < numa_lengths.size(); ++i) {
            lengths[i] = numa_lengths[i];
            total += numa_lengths[i];
        }
        if (total == 0) {
            return Status::InvalidArgument(
                "obmm_export total length must be > 0" LOC_MARK);
        }

        alignas(RawObmmMemDescHeader) uint8_t raw[kObmmRawDescMaxBytes]{};
        packRawObmmMemDesc(result.desc, raw, sizeof(raw));

        errno = 0;
        const uint64_t id = fn_export_(lengths.data(), flags, raw);
        if (id == kObmmInvalidMemId) {
            return Status::InternalError(formatErrno("obmm_export", errno) +
                                         LOC_MARK);
        }
        ObmmMemDesc out_desc;
        CHECK_STATUS(unpackRawObmmMemDesc(raw, sizeof(raw), out_desc));
        if (out_desc.length == 0) out_desc.length = total;
        result.mem_id = id;
        result.desc = out_desc;
        return Status::OK();
    }

    Status exportUserAddr(pid_t pid, void* va, size_t length,
                          unsigned long flags,
                          ObmmExportResult& result) override {
        result.mem_id = kObmmInvalidMemId;
        result.user_pages_may_be_modified = false;
        if (!initialized_) {
            return Status::DeviceNotFound(
                "DlopenObmmAdapter not initialized" LOC_MARK);
        }
        if (!fn_export_useraddr_) {
            return Status::NotImplemented(
                "obmm_export_useraddr is not available in loaded "
                "libobmm" LOC_MARK);
        }
        if (!va || length == 0) {
            return Status::InvalidArgument(
                "Invalid va or length for obmm_export_useraddr" LOC_MARK);
        }
        // eb444c5d records current->start_time and current->tgid, then
        // looks up the group leader at release to restore page attributes.
        if (pid != 0 || ::syscall(SYS_gettid) != ::getpid()) {
            return Status::NotImplemented(
                "Native useraddr export requires pid=0 on the thread-group "
                "leader" LOC_MARK);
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
        if (result.desc.priv_len > kObmmMaxPrivLen) {
            return Status::InvalidArgument(
                "obmm_export_useraddr priv_len exceeds "
                "OBMM_MAX_PRIV_LEN" LOC_MARK);
        }
        alignas(RawObmmMemDescHeader) uint8_t raw[kObmmRawDescMaxBytes]{};
        packRawObmmMemDesc(result.desc, raw, sizeof(raw));

        if (!isExportableHugetlbRange(va, length)) {
            return Status::NotImplemented(
                "Native useraddr export requires a writable PMD-aligned "
                "hugetlb range" LOC_MARK);
        }
        result.user_pages_may_be_modified = true;
        errno = 0;
        const uint64_t id =
            fn_export_useraddr_(static_cast<int>(pid), va, length, flags, raw);
        if (id == kObmmInvalidMemId) {
            const int err = errno;
            return Status::InternalError(
                formatErrno("obmm_export_useraddr", err) + LOC_MARK);
        }
        result.mem_id = id;
        ObmmMemDesc out_desc;
        CHECK_STATUS(unpackRawObmmMemDesc(raw, sizeof(raw), out_desc));
        if (out_desc.length == 0) out_desc.length = length;
        result.desc = out_desc;
        return Status::OK();
    }

    Status unexportMemory(uint64_t mem_id, unsigned long flags) override {
        if (!initialized_ || !fn_unexport_) {
            return Status::DeviceNotFound(
                "DlopenObmmAdapter not initialized" LOC_MARK);
        }
        if (mem_id == kObmmInvalidMemId) return Status::OK();
        errno = 0;
        const int rc = fn_unexport_(mem_id, flags);
        if (rc != 0) {
            return classifyObmmCleanupErrno("obmm_unexport", errno);
        }
        return Status::OK();
    }

    Status importMemory(const ObmmMemDesc& desc, unsigned long flags,
                        int base_dist, int& out_numa,
                        uint64_t& out_mem_id) override {
        if (!initialized_ || !fn_import_) {
            return Status::DeviceNotFound(
                "DlopenObmmAdapter not initialized" LOC_MARK);
        }
        if (desc.addr == 0 || desc.length == 0 ||
            desc.priv_len > kObmmMaxPrivLen || isAllZeroEid(desc.seid)) {
            return Status::InvalidArgument(
                "Invalid ObmmMemDesc for obmm_import (addr, length, and "
                "consumer seid must be valid)" LOC_MARK);
        }
        alignas(RawObmmMemDescHeader) uint8_t raw[kObmmRawDescMaxBytes]{};
        packRawObmmMemDesc(desc, raw, sizeof(raw));

        int numa = -1;
        errno = 0;
        const uint64_t id = fn_import_(raw, flags, base_dist, &numa);
        if (id == kObmmInvalidMemId) {
            const int err = errno;
            if (err == EEXIST) {
                return Status::InvalidEntry(
                    formatErrno("obmm_import", err) +
                    " (another engine or process on this host already owns "
                    "an overlapping OBMM PA import range)" LOC_MARK);
            }
            if (err == ENODEV) {
                return Status::DeviceNotFound(formatErrno("obmm_import", err) +
                                              LOC_MARK);
            }
            if (err == EINVAL) {
                return Status::InvalidArgument(formatErrno("obmm_import", err) +
                                               LOC_MARK);
            }
            return Status::InternalError(formatErrno("obmm_import", err) +
                                         LOC_MARK);
        }
        out_numa = numa;
        out_mem_id = id;
        return Status::OK();
    }

    Status unimportMemory(uint64_t mem_id, unsigned long flags) override {
        if (!initialized_ || !fn_unimport_) {
            return Status::DeviceNotFound(
                "DlopenObmmAdapter not initialized" LOC_MARK);
        }
        if (mem_id == kObmmInvalidMemId) return Status::OK();
        errno = 0;
        const int rc = fn_unimport_(mem_id, flags);
        if (rc != 0) {
            return classifyObmmCleanupErrno("obmm_unimport", errno);
        }
        return Status::OK();
    }

    Status mapDevice(uint64_t mem_id, size_t length, bool cacheable,
                     void*& out_addr) override {
        if (!initialized_) {
            return Status::DeviceNotFound(
                "DlopenObmmAdapter not initialized" LOC_MARK);
        }
        if (mem_id == kObmmInvalidMemId || length == 0) {
            return Status::InvalidArgument(
                "Invalid mem_id or length for mapDevice" LOC_MARK);
        }
        const std::string path = dev_path_prefix_ + std::to_string(mem_id);
        const int open_flags = O_RDWR | (cacheable ? 0 : O_SYNC);
        int fd = -1;
        do {
            errno = 0;
            fd = ::open(path.c_str(), open_flags);
        } while (fd < 0 && errno == EINTR);
        if (fd < 0) {
            return Status::InternalError(
                formatErrno(("open(" + path + ")").c_str(), errno) + LOC_MARK);
        }
        errno = 0;
        void* mapped =
            ::mmap(nullptr, length, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        const int saved_errno = errno;
        ::close(fd);
        if (mapped == MAP_FAILED) {
            return Status::InternalError(
                formatErrno(("mmap(" + path + ")").c_str(), saved_errno) +
                LOC_MARK);
        }
        out_addr = mapped;
        return Status::OK();
    }

    Status unmapDevice(void* addr, size_t length) override {
        if (!addr || length == 0) return Status::OK();
        errno = 0;
        if (::munmap(addr, length) != 0) {
            return Status::InternalError(formatErrno("munmap", errno) +
                                         LOC_MARK);
        }
        return Status::OK();
    }

    bool hasAccelCopy() const noexcept override {
        return initialized_ && fn_memcpy_nc_mt_ != nullptr;
    }

    Status accelMemcpy(void* dst, const void* src, size_t length,
                       size_t threads, unsigned int flags) override {
        if (!hasAccelCopy()) {
            return Status::NotImplemented(
                "libobmm-accel memcpy_nc_mt unavailable" LOC_MARK);
        }
        if ((flags & kObmmAccelNcDst) != 0 &&
            accel_nc_dst_unsupported_.load(std::memory_order_relaxed)) {
            return Status::NotImplemented(
                "libobmm-accel NC destination copy requires FEAT_LS64"
                LOC_MARK);
        }
        if (length == 0) return Status::OK();
        const unsigned int thread_count =
            threads == 0
                ? 1u
                : static_cast<unsigned int>(std::min<size_t>(threads, 128));
        errno = 0;
        void* res = fn_memcpy_nc_mt_(dst, src, length, thread_count, flags);
        if (!res) {
            const int err = errno;
            if (err == EOPNOTSUPP) {
                if ((flags & kObmmAccelNcDst) != 0) {
                    accel_nc_dst_unsupported_.store(true,
                                                    std::memory_order_relaxed);
                }
                return Status::NotImplemented(
                    formatErrno("memcpy_nc_mt", err) + LOC_MARK);
            }
            return Status::InternalError(formatErrno("memcpy_nc_mt", err) +
                                         LOC_MARK);
        }
        return Status::OK();
    }

   private:
    std::mutex mu_;
    bool initialized_{false};
    std::string dev_path_prefix_ = "/dev/obmm_shmdev";
    std::string ubc_sysfs_root_ = "/sys/devices";
    std::vector<ObmmControllerInfo> cached_controllers_;
    void* lib_handle_{nullptr};
    void* accel_handle_{nullptr};
    ObmmExportFn fn_export_{nullptr};
    ObmmExportUserAddrFn fn_export_useraddr_{nullptr};
    ObmmUnexportFn fn_unexport_{nullptr};
    ObmmImportFn fn_import_{nullptr};
    ObmmUnimportFn fn_unimport_{nullptr};
    MemcpyNcMtFn fn_memcpy_nc_mt_{nullptr};
    std::atomic<bool> accel_nc_dst_unsupported_{false};
};

}  // namespace

Status ObmmAdapter::unmapDeviceReserveVa(void* addr, size_t length,
                                         void*& reservation) {
    reservation = nullptr;
    CHECK_STATUS(unmapDevice(addr, length));
    if (!addr || length == 0) return Status::OK();
    int flags = MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE;
#ifdef MAP_FIXED_NOREPLACE
    flags |= MAP_FIXED_NOREPLACE;
#endif
    void* guard = ::mmap(addr, length, PROT_NONE, flags, -1, 0);
    if (guard == MAP_FAILED) return Status::OK();
    if (guard != addr) {
        // Older kernels can treat NOREPLACE as a hint. An alternate mapping
        // never protects addr. If cleanup fails, retain the actual mapping.
        if (::munmap(guard, length) == 0) return Status::OK();
    }
    reservation = guard;
    return Status::OK();
}

Status ObmmAdapter::releaseReservedVa(void* addr, size_t length) {
    if (!addr || length == 0) return Status::OK();
    if (::munmap(addr, length) == 0) return Status::OK();
    return Status::InternalError(formatErrno("munmap(reserved VA)", errno) +
                                 LOC_MARK);
}

void packRawObmmMemDesc(const ObmmMemDesc& src, uint8_t* raw,
                        size_t raw_capacity) {
    if (!raw || raw_capacity < sizeof(RawObmmMemDescHeader)) return;
    std::memset(raw, 0, sizeof(RawObmmMemDescHeader));

    RawObmmMemDescHeader hdr{};
    hdr.addr = src.addr;
    hdr.length = src.length;
    std::memcpy(hdr.seid, src.seid, sizeof(hdr.seid));
    std::memcpy(hdr.deid, src.deid, sizeof(hdr.deid));
    hdr.tokenid = src.tokenid;
    hdr.scna = src.scna;
    hdr.dcna = src.dcna;
    hdr.priv_len = src.priv_len;

    // Copy exactly up to kObmmPrivOffset (62), then write flexible array
    // `priv[]` starting at kObmmPrivOffset so it matches `struct obmm_mem_desc`.
    std::memcpy(raw, &hdr, kObmmPrivOffset);
    if (src.priv_len > 0 && kObmmPrivOffset + src.priv_len <= raw_capacity) {
        std::memcpy(raw + kObmmPrivOffset, src.priv, src.priv_len);
    }
}

Status unpackRawObmmMemDesc(const uint8_t* raw, size_t raw_capacity,
                            ObmmMemDesc& dst) {
    if (!raw || raw_capacity < kObmmPrivOffset) {
        return Status::InvalidArgument(
            "Raw OBMM descriptor buffer is too small" LOC_MARK);
    }
    RawObmmMemDescHeader hdr{};
    std::memcpy(&hdr, raw, kObmmPrivOffset);
    if (hdr.priv_len > kObmmMaxPrivLen ||
        kObmmPrivOffset + hdr.priv_len > raw_capacity) {
        return Status::InternalError(
            "libobmm returned priv_len exceeding OBMM_MAX_PRIV_LEN" LOC_MARK);
    }
    dst = ObmmMemDesc{};
    dst.addr = hdr.addr;
    dst.length = hdr.length;
    std::memcpy(dst.seid, hdr.seid, sizeof(dst.seid));
    std::memcpy(dst.deid, hdr.deid, sizeof(dst.deid));
    dst.tokenid = hdr.tokenid;
    dst.scna = hdr.scna;
    dst.dcna = hdr.dcna;
    dst.priv_len = hdr.priv_len;
    if (hdr.priv_len > 0) {
        std::memcpy(dst.priv, raw + kObmmPrivOffset, hdr.priv_len);
    }
    return Status::OK();
}

std::shared_ptr<ObmmAdapter> createUnavailableObmmAdapter() {
    return std::make_shared<UnavailableObmmAdapter>();
}

std::shared_ptr<ObmmAdapter> createDlopenObmmAdapter() {
    return std::make_shared<DlopenObmmAdapter>();
}

std::shared_ptr<ObmmAdapter> createDefaultObmmAdapter() {
#if defined(TENT_UBMEM_MOCK_ADAPTER) && TENT_UBMEM_MOCK_ADAPTER
    if (mock::loopbackRequested()) {
        return mock::createLoopbackObmmAdapter();
    }
#endif
    return createDlopenObmmAdapter();
}

}  // namespace mooncake::tent::ubmem
