// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "tent/transport/ubmem/remote_cache.h"

#include <glog/logging.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <limits>
#include <utility>

#include "tent/transport/ubmem/metadata.h"

namespace mooncake::tent::ubmem {
namespace {

std::atomic<uint64_t> g_next_cache_instance_id{1};

struct TlsCacheSlot {
    uint64_t instance_id = 0;
    uint64_t epoch = 0;
    SegmentID target_id = 0;
    uint64_t buffer_base = 0;
    uint64_t buffer_length = 0;
    std::string raw_attr;
    std::weak_ptr<ImportedEntry> entry;
};

thread_local TlsCacheSlot tl_ubmem_cache;

bool rangeWithinBuffer(uint64_t buffer_base, uint64_t buffer_length,
                       uint64_t target_offset, uint64_t length) {
    if (target_offset < buffer_base) return false;
    const uint64_t rel = target_offset - buffer_base;
    if (rel > buffer_length) return false;
    return length <= buffer_length - rel;
}

size_t hashCombine(size_t seed, size_t v) noexcept {
    return seed ^ (v + 0x9e3779b97f4a7c15ULL + (seed << 6) + (seed >> 2));
}

bool isRetryableUnmapStatus(const Status& status) noexcept {
    return !status.ok() && !status.IsInvalidArgument() &&
           !status.IsInvalidEntry();
}

bool physicalRangesOverlap(uint64_t a_addr, uint64_t a_len, uint64_t b_addr,
                           uint64_t b_len) noexcept {
    if (a_len == 0 || b_len == 0) return false;
    if (a_len > std::numeric_limits<uint64_t>::max() - a_addr ||
        b_len > std::numeric_limits<uint64_t>::max() - b_addr) {
        return true;
    }
    const uint64_t a_end = a_addr + a_len;
    const uint64_t b_end = b_addr + b_len;
    return a_addr < b_end && b_addr < a_end;
}

// The control block is allocated before this constructor counts the pin. The
// aliasing shared_ptr handed to the task shares this one lifetime.
struct PeerTaskPin {
    PeerTaskPin(std::shared_ptr<ImportedEntry> e, SegmentID id)
        : entry(std::move(e)),
          registry(entry->mapping->registry),
          record_id(entry->mapping->record_id),
          peer_id(id) {
        std::lock_guard<std::mutex> lock(registry->mu);
        ++registry->records.at(record_id).owner_pins.at(peer_id);
    }

    ~PeerTaskPin() {
        entry.reset();
        std::lock_guard<std::mutex> lock(registry->mu);
        auto record = registry->records.find(record_id);
        if (record != registry->records.end()) {
            --record->second.owner_pins.at(peer_id);
        }
    }

    std::shared_ptr<ImportedEntry> entry;
    std::shared_ptr<ImportRecordRegistry> registry;
    uint64_t record_id;
    SegmentID peer_id;
};

struct AbandonedImports {
    std::mutex mu;
    std::shared_ptr<ImportRecordRegistry> head;
};

AbandonedImports& abandonedImports() {
    static auto* abandoned = new AbandonedImports;
    return *abandoned;
}

Status retryImportRecords(const std::shared_ptr<ImportRecordRegistry>& registry,
                          std::optional<SegmentID> peer,
                          const PhysicalImportKey* range);

Status visitAbandonedImports(const PhysicalImportKey* range);

// The caller owns the record's kCleaning transition. Finish it even if an
// adapter cannot construct a diagnostic after a native operation.
void finishNativeCleanup(ImportRecordRegistry& registry, uint64_t id,
                         uint64_t mem_id, void* address, size_t length) {
    bool unmapped = (address == nullptr);
    bool retryable = false;
    Status result;
    try {
        if (!unmapped) {
            result = registry.adapter->unmapDevice(address, length);
            unmapped = result.ok();
            retryable = isRetryableUnmapStatus(result);
        }
        if (unmapped && mem_id != kObmmInvalidMemId) {
            result = registry.adapter->unimportMemory(mem_id, 0);
            if (result.IsInvalidEntry()) result = Status::OK();
            retryable = isRetryableObmmCleanupStatus(result);
        }
    } catch (...) {
        // The adapter may already have released the kernel ID. Never retry
        // by ID after an exception of unknown native outcome.
        result = Status::InternalError({});
        retryable = false;
    }

    {
        std::lock_guard<std::mutex> lock(registry.mu);
        auto it = registry.records.find(id);
        if (result.ok()) {
            registry.records.erase(it);
        } else {
            auto& record = it->second;
            record.mem_id = mem_id;
            record.mapped_addr = unmapped ? nullptr : address;
            record.unmapped = unmapped;
            record.last_error = std::move(result);
            record.phase = retryable ? ImportCleanupPhase::kRetryPending
                                     : ImportCleanupPhase::kFailed;
            if (!retryable) registry.has_terminal_error = true;
        }
    }
    registry.cv.notify_all();
}
}  // namespace

ImportedMapping::~ImportedMapping() {
    if (!registry || record_id == 0) return;
    {
        std::lock_guard<std::mutex> lock(registry->mu);
        registry->records.at(record_id).phase = ImportCleanupPhase::kCleaning;
    }
    finishNativeCleanup(*registry, record_id, mem_id, mapped_addr,
                        mapped_length);
}

size_t UbMemRemoteCache::PhysicalImportKeyHash::operator()(
    const PhysicalImportKey& k) const noexcept {
    size_t h = std::hash<uint64_t>{}(k.import_addr);
    h = hashCombine(h, std::hash<uint64_t>{}(k.mapped_length));
    h = hashCombine(h, std::hash<uint32_t>{}(k.scna));
    h = hashCombine(h, std::hash<uint32_t>{}(k.dcna));
    uint64_t s0 = 0, s1 = 0, d0 = 0, d1 = 0;
    std::memcpy(&s0, k.seid.data(), 8);
    std::memcpy(&s1, k.seid.data() + 8, 8);
    std::memcpy(&d0, k.deid.data(), 8);
    std::memcpy(&d1, k.deid.data() + 8, 8);
    h = hashCombine(h, std::hash<uint64_t>{}(s0));
    h = hashCombine(h, std::hash<uint64_t>{}(s1));
    h = hashCombine(h, std::hash<uint64_t>{}(d0));
    h = hashCombine(h, std::hash<uint64_t>{}(d1));
    return h;
}

UbMemRemoteCache::PeerResolveGuard::~PeerResolveGuard() {
    if (active_) {
        cache_.exitPeerResolve(target_id_);
    }
}

UbMemRemoteCache::UbMemRemoteCache(std::shared_ptr<ObmmAdapter> adapter,
                                   const UbMemParams& params,
                                   std::shared_ptr<ControlService> metadata)
    : adapter_(std::move(adapter)),
      params_(params),
      metadata_(std::move(metadata)),
      instance_id_(
          g_next_cache_instance_id.fetch_add(1, std::memory_order_relaxed)),
      import_registry_(std::make_shared<ImportRecordRegistry>()) {
    import_registry_->adapter = adapter_;
    auto& imports = abandonedImports();
    std::lock_guard<std::mutex> lock(imports.mu);
    import_registry_->next_abandoned = std::move(imports.head);
    imports.head = import_registry_;
}

UbMemRemoteCache::~UbMemRemoteCache() {
    {
        std::lock_guard<std::mutex> lock(import_registry_->mu);
        import_registry_->detached = true;
    }
    auto status = clear();
    if (!status.ok()) {
        LOG(WARNING) << "UbMemRemoteCache destructor cleanup incomplete: "
                     << status.code() << " " << status.message();
    }
    // Release a successfully drained registry and its adapter immediately,
    // including processes which create and destroy many idle engines.
    auto& imports = abandonedImports();
    std::lock_guard<std::mutex> lock(imports.mu);
    if (!hasPendingCleanup()) {
        auto* link = &imports.head;
        while (*link && *link != import_registry_)
            link = &(*link)->next_abandoned;
        if (*link) *link = std::move(import_registry_->next_abandoned);
    }
}

bool UbMemRemoteCache::permissionAllows(Permission perm,
                                        Request::OpCode opcode) {
    if (perm == kLocalReadWrite) return false;
    if (opcode == Request::WRITE) return perm == kGlobalReadWrite;
    return perm == kGlobalReadOnly || perm == kGlobalReadWrite;
}

void* UbMemRemoteCache::computeRemoteVa(const ImportedEntry& entry,
                                        uint64_t target_offset) {
    const uint64_t rel = target_offset - entry.buffer_base;
    return static_cast<uint8_t*>(entry.mappedAddr()) + entry.mapping_offset +
           rel;
}

bool UbMemRemoteCache::canReusePhysicalMapping(
    const PhysicalImportKey& existing,
    const PhysicalImportKey& requested) noexcept {
    if (existing.scna != requested.scna || existing.dcna != requested.dcna ||
        existing.seid != requested.seid || existing.deid != requested.deid) {
        return false;
    }
    if (requested.import_addr < existing.import_addr) return false;
    const uint64_t delta = requested.import_addr - existing.import_addr;
    if (delta > existing.mapped_length) return false;
    return requested.mapped_length <= existing.mapped_length - delta;
}

Status UbMemRemoteCache::enterPeerResolve(SegmentID target_id) {
    std::lock_guard<std::mutex> lk(peer_state_mu_);
    if (closed_peers_.count(target_id) > 0) {
        return Status::InvalidArgument(
            "Remote UB.MEM segment is closing or closed" LOC_MARK);
    }
    in_flight_peer_resolves_[target_id]++;
    return Status::OK();
}

void UbMemRemoteCache::exitPeerResolve(SegmentID target_id) {
    bool notify = false;
    {
        std::lock_guard<std::mutex> lk(peer_state_mu_);
        if (auto it = in_flight_peer_resolves_.find(target_id);
            it != in_flight_peer_resolves_.end()) {
            if (--it->second == 0) {
                in_flight_peer_resolves_.erase(it);
                notify = true;
            }
        }
    }
    if (notify) {
        peer_resolve_cv_.notify_all();
    }
}

std::shared_ptr<ImportedEntry> UbMemRemoteCache::makePeerPinnedEntry(
    std::shared_ptr<ImportedEntry> entry, SegmentID target_id) {
    auto* raw = entry.get();
    auto pin = std::make_shared<PeerTaskPin>(std::move(entry), target_id);
    return std::shared_ptr<ImportedEntry>(std::move(pin), raw);
}

Status UbMemRemoteCache::resolveConsumerController(
    ObmmControllerInfo& out) const {
    if (params_.lookupConfiguredController(params_.default_numa_node, out)) {
        if (!out.has_cna) {
            if (!adapter_) {
                return Status::DeviceNotFound(
                    "UbMemRemoteCache has no adapter to resolve CNA for "
                    "configured local EID" LOC_MARK);
            }
            ObmmControllerInfo discovered{};
            CHECK_STATUS(
                adapter_->resolveLocalControllerByEid(out.eid, discovered));
            out.cna = discovered.cna;
            out.has_cna = discovered.has_cna;
        }
        if (!out.hasNonZeroEid() || !out.has_cna) {
            return Status::InvalidArgument(
                "Configured UB.MEM consumer controller requires valid "
                "local_eid and matching primary CNA" LOC_MARK);
        }
        return Status::OK();
    }
    if (params_.default_numa_node >= 0 && !params_.has_local_eid &&
        !params_.numa_controllers.empty()) {
        return Status::DeviceNotFound(
            "No configured transports/ubmem/numa_controllers entry matches "
            "default_numa_node=" +
            std::to_string(params_.default_numa_node) +
            "; refusing cross-socket fallback" LOC_MARK);
    }
    if (!adapter_) {
        return Status::DeviceNotFound(
            "UbMemRemoteCache has no adapter to resolve local controller"
            LOC_MARK);
    }
    CHECK_STATUS(
        adapter_->resolveLocalController(params_.default_numa_node, out));
    if (!out.hasNonZeroEid() || !out.has_cna) {
        return Status::InvalidArgument(
            "Resolved UB.MEM consumer controller has invalid EID or CNA"
            LOC_MARK);
    }
    return Status::OK();
}

Status UbMemRemoteCache::resolve(SegmentID target_id, uint64_t target_offset,
                                 uint64_t length, Request::OpCode opcode,
                                 ResolvedTarget& out) {
    if (target_id == LOCAL_SEGMENT_ID) {
        if (target_offset == 0 && length > 0) {
            return Status::InvalidArgument(
                "Null local target address for UB.MEM transfer" LOC_MARK);
        }
        out.remote_va = reinterpret_cast<void*>(target_offset);
        out.pin.reset();
        return Status::OK();
    }

    if (!metadata_) {
        return Status::InvalidArgument(
            "UbMemRemoteCache requires ControlService for remote resolution"
            LOC_MARK);
    }

    CHECK_STATUS(enterPeerResolve(target_id));
    PeerResolveGuard resolve_guard(*this, target_id);

    if (params_.remote_cacheable && !params_.allow_cc_cc_without_ownership) {
        return Status::InvalidArgument(
            "Consumer remote_cacheable=true requires "
            "allow_cc_cc_without_ownership=true to prevent uncoordinated "
            "multi-host writable cacheable mappings" LOC_MARK);
    }

    BufferDesc buffer_copy;
    std::string peer_segment_name;
    SegmentDescRef pin;
    auto& segment_manager = metadata_->segmentManager();
    CHECK_STATUS(segment_manager.withCachedSegment(
        target_id, pin, [&](SegmentDesc* segment) -> Status {
            if (!segment || segment->type != SegmentType::Memory) {
                return Status::InvalidArgument(
                    "UB.MEM target segment must be a Memory segment" LOC_MARK);
            }
            const auto* seg_attr = segment->getMemory().getTransportAttrs(
                static_cast<int>(TransportType::UBMEM));
            if (!seg_attr || seg_attr->empty()) {
                return Status::NeedsRefreshCache(
                    "Remote segment does not publish UB.MEM segment metadata"
                    LOC_MARK);
            }
            UbMemSegmentMetadata seg_meta;
            CHECK_STATUS(decodeSegmentMetadata(*seg_attr, seg_meta));

            BufferDesc* buffer = segment->findBuffer(target_offset, length);
            if (!buffer) {
                return Status::NeedsRefreshCache(
                    "Requested address is not in registered remote buffer"
                    LOC_MARK);
            }
            auto attr_it = buffer->transport_attrs.find(TransportType::UBMEM);
            if (attr_it == buffer->transport_attrs.end() ||
                attr_it->second.empty()) {
                return Status::NeedsRefreshCache(
                    "Remote buffer does not publish UB.MEM attributes"
                    LOC_MARK);
            }
            peer_segment_name = segment->name;
            buffer_copy = *buffer;
            return Status::OK();
        }));

    return resolveBufferImpl(target_id, buffer_copy, target_offset, length,
                             opcode, out, peer_segment_name);
}

Status UbMemRemoteCache::resolveBuffer(SegmentID target_id,
                                       const BufferDesc& buffer,
                                       uint64_t target_offset, uint64_t length,
                                       Request::OpCode opcode,
                                       ResolvedTarget& out,
                                       const std::string& peer_segment_name) {
    CHECK_STATUS(enterPeerResolve(target_id));
    PeerResolveGuard resolve_guard(*this, target_id);
    return resolveBufferImpl(target_id, buffer, target_offset, length, opcode,
                             out, peer_segment_name);
}

Status UbMemRemoteCache::resolveBufferImpl(
    SegmentID target_id, const BufferDesc& buffer, uint64_t target_offset,
    uint64_t length, Request::OpCode opcode, ResolvedTarget& out,
    const std::string& peer_segment_name) try {
    if (!adapter_) {
        return Status::DeviceNotFound(
            "UbMemRemoteCache has no OBMM adapter" LOC_MARK);
    }
    if (params_.remote_cacheable && !params_.allow_cc_cc_without_ownership) {
        return Status::InvalidArgument(
            "Consumer remote_cacheable=true requires "
            "allow_cc_cc_without_ownership=true to prevent uncoordinated "
            "multi-host writable cacheable mappings" LOC_MARK);
    }
    if (!rangeWithinBuffer(buffer.addr, buffer.length, target_offset, length)) {
        return Status::InvalidArgument(
            "Transfer target range exceeds published UB.MEM buffer" LOC_MARK);
    }
    auto attr_it = buffer.transport_attrs.find(TransportType::UBMEM);
    if (attr_it == buffer.transport_attrs.end() || attr_it->second.empty()) {
        return Status::NeedsRefreshCache(
            "Missing UB.MEM transport attributes on target buffer" LOC_MARK);
    }
    const std::string& raw_attr = attr_it->second;

    // Fast path 1: thread-local weak_ptr cache avoids the peer map lookup.
    const uint64_t epoch = relocate_epoch_.load(std::memory_order_acquire);
    if (tl_ubmem_cache.instance_id == instance_id_ &&
        tl_ubmem_cache.epoch == epoch &&
        tl_ubmem_cache.target_id == target_id &&
        tl_ubmem_cache.buffer_base == buffer.addr &&
        tl_ubmem_cache.buffer_length == buffer.length &&
        tl_ubmem_cache.raw_attr == raw_attr) {
        if (auto entry = tl_ubmem_cache.entry.lock()) {
            if (!permissionAllows(entry->permission, opcode)) {
                return Status::InvalidArgument(
                    "Remote UB.MEM buffer permission denies requested "
                    "operation" LOC_MARK);
            }
            out.remote_va = computeRemoteVa(*entry, target_offset);
            out.pin = makePeerPinnedEntry(std::move(entry), target_id);
            return Status::OK();
        }
    }

    // Fast path 2: shared-lock lookup in global cache.
    {
        std::shared_lock<std::shared_mutex> guard(lock_);
        auto peer_it = entries_.find(target_id);
        if (peer_it != entries_.end()) {
            auto entry_it = peer_it->second.find(buffer.addr);
            if (entry_it != peer_it->second.end()) {
                const auto& entry = entry_it->second;
                if (entry->buffer_length == buffer.length &&
                    entry->raw_attr == raw_attr) {
                    if (!permissionAllows(entry->permission, opcode)) {
                        return Status::InvalidArgument(
                            "Remote UB.MEM buffer permission denies requested "
                            "operation" LOC_MARK);
                    }
                    tl_ubmem_cache.instance_id = instance_id_;
                    tl_ubmem_cache.epoch =
                        relocate_epoch_.load(std::memory_order_acquire);
                    tl_ubmem_cache.target_id = target_id;
                    tl_ubmem_cache.buffer_base = buffer.addr;
                    tl_ubmem_cache.buffer_length = buffer.length;
                    tl_ubmem_cache.raw_attr = raw_attr;
                    tl_ubmem_cache.entry = entry;

                    out.remote_va = computeRemoteVa(*entry, target_offset);
                    out.pin = makePeerPinnedEntry(entry, target_id);
                    return Status::OK();
                }
            }
        }
    }

    // Slow path: decode metadata, validate cross-field address consistency,
    // check permission, and build the consumer-side obmm_import descriptor
    // before acquiring the write lock.
    UbMemBufferMetadata meta;
    CHECK_STATUS(decodeBufferMetadata(raw_attr, buffer.length, meta));
    if (!validateBufferMetadataAddress(meta, buffer.addr).ok()) {
        return Status::NeedsRefreshCache(
            "UB.MEM buffer metadata base_addr + mapping_offset does not match "
            "published BufferDesc.addr" LOC_MARK);
    }
    if (!permissionAllows(meta.permission, opcode)) {
        return Status::InvalidArgument(
            "Remote UB.MEM buffer permission denies requested operation"
            LOC_MARK);
    }

    ObmmControllerInfo consumer_ctrl{};
    CHECK_STATUS(resolveConsumerController(consumer_ctrl));

    const std::string provider_deid_hex = encodeHex(meta.mem_desc.deid, 16);
    uint64_t consumer_import_pa = 0;
    CHECK_STATUS(params_.translateImportAddress(
        peer_segment_name, provider_deid_hex, meta.mem_desc.addr,
        meta.mem_desc.length, consumer_import_pa,
        adapter_->usesIdentityImportPa()));

    ObmmMemDesc import_desc = meta.mem_desc;
    import_desc.addr = consumer_import_pa;
    std::memcpy(import_desc.seid, consumer_ctrl.eid.data(),
                sizeof(import_desc.seid));
    import_desc.scna = consumer_ctrl.cna;

    PhysicalImportKey phys_key{};
    phys_key.import_addr = import_desc.addr;
    phys_key.mapped_length = meta.mapped_length;
    phys_key.seid = consumer_ctrl.eid;
    phys_key.scna = consumer_ctrl.cna;
    std::memcpy(phys_key.deid.data(), import_desc.deid,
                sizeof(phys_key.deid));
    phys_key.dcna = import_desc.dcna;

    // Drain any pending/in-flight cleanups overlapping this PA range before
    // calling obmm_import so prior evictions release kernel PA space first.
    CHECK_STATUS(visitAbandonedImports(&phys_key));
    auto retry_status =
        retryImportRecords(import_registry_, std::nullopt, &phys_key);
    if (!retry_status.ok()) {
        LOG(WARNING) << "Deferred UB.MEM remote cleanup retry warning: "
                     << retry_status.ToString();
    }
    waitForOverlappingCleanups(phys_key.import_addr, phys_key.mapped_length);

    std::shared_ptr<ImportedEntry> resolved_entry;
    uint64_t new_epoch = 0;
    // Dropped entries are destroyed AFTER releasing lock_ so ~ImportedMapping()
    // never runs unmapDevice/unimportMemory under the cache lock.
    std::vector<std::shared_ptr<ImportedEntry>> dropped_entries;
    std::shared_ptr<ImportedMapping> aborted_mapping;
    bool aborted_peer_closing = false;

    auto findReusableMappingLocked =
        [&](uint64_t& extra_offset) -> std::shared_ptr<ImportedMapping> {
        if (auto phys_it = physical_mappings_.find(phys_key);
            phys_it != physical_mappings_.end()) {
            if (auto m = phys_it->second.lock()) {
                extra_offset = 0;
                return m;
            }
            physical_mappings_.erase(phys_it);
        }
        for (auto it = physical_mappings_.begin();
             it != physical_mappings_.end();) {
            if (it->second.expired()) {
                it = physical_mappings_.erase(it);
                continue;
            }
            if (canReusePhysicalMapping(it->first, phys_key)) {
                if (auto m = it->second.lock()) {
                    extra_offset = phys_key.import_addr - it->first.import_addr;
                    return m;
                }
                it = physical_mappings_.erase(it);
                continue;
            }
            ++it;
        }
        return nullptr;
    };

    // Checks both live physical_mappings_ AND import_registry_ (including
    // kCleaning and kRetryPending records) so we never invoke obmm_import while
    // an overlapping native import is still live, cleaning, or EBUSY.
    auto hasConflictingOverlapLocked = [&]() -> bool {
        for (auto it = physical_mappings_.begin();
             it != physical_mappings_.end();) {
            if (it->second.expired()) {
                it = physical_mappings_.erase(it);
                continue;
            }
            if (physicalRangesOverlap(it->first.import_addr,
                                      it->first.mapped_length,
                                      phys_key.import_addr,
                                      phys_key.mapped_length)) {
                return true;
            }
            ++it;
        }
        if (import_registry_) {
            std::lock_guard<std::mutex> rlk(import_registry_->mu);
            for (const auto& [rec_id, rec] : import_registry_->records) {
                (void)rec_id;
                if (physicalRangesOverlap(rec.import_addr, rec.mapped_length,
                                          phys_key.import_addr,
                                          phys_key.mapped_length)) {
                    return true;
                }
            }
        }
        return false;
    };

    // Phase 1: check for exact/superset reuse; if a conflicting overlapping
    // physical mapping is cached, evict and unimport it OUTSIDE lock_ BEFORE
    // calling obmm_import to satisfy OBMM's non-overlapping import contract.
    std::vector<std::shared_ptr<ImportedEntry>> pre_drop_entries;
    {
        std::unique_lock<std::shared_mutex> guard(lock_);
        pruneWatchersLocked();

        auto peer_it = entries_.find(target_id);
        if (peer_it != entries_.end()) {
            auto entry_it = peer_it->second.find(buffer.addr);
            if (entry_it != peer_it->second.end() &&
                entry_it->second->buffer_length == buffer.length &&
                entry_it->second->raw_attr == raw_attr) {
                resolved_entry = entry_it->second;
                new_epoch = relocate_epoch_.load(std::memory_order_acquire);
            }
        }

        if (!resolved_entry) {
            uint64_t extra_offset = 0;
            auto reusable = findReusableMappingLocked(extra_offset);
            if (!reusable && hasConflictingOverlapLocked()) {
                for (auto p_it = entries_.begin(); p_it != entries_.end();) {
                    const SegmentID seg_id = p_it->first;
                    auto& p_map = p_it->second;
                    auto& p_fifo = fifo_order_[seg_id];
                    for (auto e_it = p_map.begin(); e_it != p_map.end();) {
                        const auto& entry = e_it->second;
                        const bool overlaps =
                            entry && entry->mapping &&
                            physicalRangesOverlap(
                                entry->mapping->phys_key.import_addr,
                                entry->mapping->phys_key.mapped_length,
                                phys_key.import_addr, phys_key.mapped_length);
                        const bool same_va =
                            (seg_id == target_id && e_it->first == buffer.addr);
                        if (overlaps || same_va) {
                            p_fifo.erase(std::remove(p_fifo.begin(),
                                                     p_fifo.end(), e_it->first),
                                         p_fifo.end());
                            pre_drop_entries.push_back(std::move(e_it->second));
                            e_it = p_map.erase(e_it);
                        } else {
                            ++e_it;
                        }
                    }
                    if (p_map.empty()) {
                        fifo_order_.erase(seg_id);
                        p_it = entries_.erase(p_it);
                    } else {
                        ++p_it;
                    }
                }
                if (!pre_drop_entries.empty()) {
                    relocate_epoch_.fetch_add(1, std::memory_order_acq_rel);
                }
            }
        }
    }

    // Release evicted conflicting mappings outside lock_ so ~ImportedMapping()
    // runs munmap + obmm_unimport BEFORE we call obmm_import for the new range.
    if (!pre_drop_entries.empty()) {
        pre_drop_entries.clear();
        waitForOverlappingCleanups(phys_key.import_addr,
                                   phys_key.mapped_length);
    }

    // Held outside unique_lock(lock_) so if a later container insert throws
    // std::bad_alloc inside lock_, lock_ unwinds BEFORE ~ImportedMapping()
    // runs.
    std::shared_ptr<ImportedMapping> owned_new_mapping;
    if (!resolved_entry) {
        std::unique_lock<std::shared_mutex> guard(lock_);
        pruneWatchersLocked();

        // Double-check after acquiring write lock.
        auto peer_it = entries_.find(target_id);
        if (peer_it != entries_.end()) {
            auto entry_it = peer_it->second.find(buffer.addr);
            if (entry_it != peer_it->second.end() &&
                entry_it->second->buffer_length == buffer.length &&
                entry_it->second->raw_attr == raw_attr) {
                resolved_entry = entry_it->second;
                new_epoch = relocate_epoch_.load(std::memory_order_acquire);
            }
        }

        if (!resolved_entry) {
            uint64_t extra_offset = 0;
            std::shared_ptr<ImportedMapping> mapping =
                findReusableMappingLocked(extra_offset);
            std::shared_ptr<ImportedEntry> preallocated_entry;

            if (mapping) {
                if (import_registry_ && mapping->record_id != 0) {
                    std::lock_guard<std::mutex> rlk(import_registry_->mu);
                    if (auto rec_it =
                            import_registry_->records.find(mapping->record_id);
                        rec_it != import_registry_->records.end()) {
                        rec_it->second.owner_pins.try_emplace(target_id, 0);
                    }
                }
            } else {
                if (hasConflictingOverlapLocked()) {
                    std::lock_guard<std::mutex> lock(import_registry_->mu);
                    for (const auto& [id, rec] : import_registry_->records) {
                        if (rec.phase == ImportCleanupPhase::kFailed &&
                            physicalRangesOverlap(
                                rec.import_addr, rec.mapped_length,
                                phys_key.import_addr, phys_key.mapped_length))
                            return rec.last_error;
                    }
                    return Status::TooManyRequests(
                        "Overlapping OBMM physical import range is still "
                        "pinned or pending unimport" LOC_MARK);
                }

                // Pre-allocate ownership objects AND reserve the authoritative
                // ImportRecord slot BEFORE invoking native obmm_import() so no
                // heap allocation failure can leak an untracked import or
                // mapped VMA after native calls succeed.
                auto mapping_shell = std::make_shared<ImportedMapping>();
                preallocated_entry = std::make_shared<ImportedEntry>();
                uint64_t record_id = 0;
                if (import_registry_) {
                    std::lock_guard<std::mutex> rlk(import_registry_->mu);
                    record_id = import_registry_->next_record_id++;
                    ImportRecord rec{};
                    rec.record_id = record_id;
                    rec.mem_id = kObmmInvalidMemId;
                    rec.import_addr = phys_key.import_addr;
                    rec.mapped_length = phys_key.mapped_length;
                    rec.mapped_addr = nullptr;
                    rec.unmapped = true;
                    rec.phase = ImportCleanupPhase::kLive;
                    rec.owner_pins.try_emplace(target_id, 0);
                    import_registry_->records.emplace(record_id,
                                                      std::move(rec));
                }

                // Hand the placeholder to its RAII owner before either adapter
                // call. This also removes the placeholder if import itself
                // throws.
                mapping_shell->adapter = adapter_;
                mapping_shell->registry = import_registry_;
                mapping_shell->record_id = record_id;
                mapping_shell->phys_key = phys_key;
                mapping_shell->mapped_length = meta.mapped_length;
                owned_new_mapping = std::move(mapping_shell);
                mapping = owned_new_mapping;

                int imported_numa = -1;
                try {
                    CHECK_STATUS(adapter_->importMemory(
                        import_desc, params_.effectiveImportFlags(),
                        params_.base_dist, imported_numa, mapping->mem_id));
                    CHECK_STATUS(adapter_->mapDevice(
                        mapping->mem_id,
                        static_cast<size_t>(meta.mapped_length),
                        params_.remote_cacheable, mapping->mapped_addr));
                } catch (const std::bad_alloc&) {
                    return Status::InternalError(
                        "Allocation failed during UB.MEM import or map");
                }
                {
                    std::lock_guard<std::mutex> lock(import_registry_->mu);
                    auto& record = import_registry_->records.at(record_id);
                    record.mem_id = mapping->mem_id;
                    record.mapped_addr = mapping->mapped_addr;
                    record.unmapped = false;
                    record.mapping = mapping;
                }
                physical_mappings_[phys_key] = mapping;
            }

            {
                std::lock_guard<std::mutex> plk(peer_state_mu_);
                aborted_peer_closing = (closed_peers_.count(target_id) != 0);
            }
            if (aborted_peer_closing) {
                aborted_mapping = std::move(mapping);
                owned_new_mapping.reset();
                pruneWatchersLocked();
            } else {
                auto entry = preallocated_entry
                                 ? std::move(preallocated_entry)
                                 : std::make_shared<ImportedEntry>();
                entry->mapping = std::move(mapping);
                entry->mapping_offset = extra_offset + meta.mapping_offset;
                entry->buffer_base = buffer.addr;
                entry->buffer_length = buffer.length;
                entry->generation = meta.generation;
                entry->permission = meta.permission;
                entry->raw_attr = raw_attr;

                auto& peer_map = entries_[target_id];
                auto& fifo = fifo_order_[target_id];

                // Retire replaced mapping at the same VA if present.
                if (auto existing = peer_map.find(buffer.addr);
                    existing != peer_map.end()) {
                    dropped_entries.push_back(std::move(existing->second));
                    peer_map.erase(existing);
                    fifo.erase(
                        std::remove(fifo.begin(), fifo.end(), buffer.addr),
                        fifo.end());
                }

                // FIFO evict oldest entries when peer cache reaches capacity.
                while (peer_map.size() >=
                           params_.max_imported_mappings_per_peer &&
                       !fifo.empty()) {
                    const uint64_t victim_base = fifo.front();
                    fifo.pop_front();
                    if (auto vit = peer_map.find(victim_base);
                        vit != peer_map.end()) {
                        dropped_entries.push_back(std::move(vit->second));
                        peer_map.erase(vit);
                    }
                }

                peer_map.emplace(buffer.addr, entry);
                fifo.push_back(buffer.addr);
                new_epoch =
                    relocate_epoch_.fetch_add(1, std::memory_order_acq_rel) + 1;
                resolved_entry = std::move(entry);
                owned_new_mapping.reset();

                pruneWatchersLocked();
            }
        }
    }

    // Drop replaced/evicted/aborted strong references OUTSIDE lock_.
    owned_new_mapping.reset();
    dropped_entries.clear();
    aborted_mapping.reset();
    if (aborted_peer_closing) {
        return Status::InvalidArgument(
            "UB.MEM remote segment is closing; refusing new mapping" LOC_MARK);
    }

    tl_ubmem_cache.instance_id = instance_id_;
    tl_ubmem_cache.epoch = new_epoch;
    tl_ubmem_cache.target_id = target_id;
    tl_ubmem_cache.buffer_base = buffer.addr;
    tl_ubmem_cache.buffer_length = buffer.length;
    tl_ubmem_cache.raw_attr = raw_attr;
    tl_ubmem_cache.entry = resolved_entry;

    out.remote_va = computeRemoteVa(*resolved_entry, target_offset);
    out.pin = makePeerPinnedEntry(std::move(resolved_entry), target_id);
    return Status::OK();
} catch (const std::bad_alloc&) {
    return Status::InternalError({});
}

void UbMemRemoteCache::pruneWatchersLocked() {
    for (auto it = physical_mappings_.begin();
         it != physical_mappings_.end();) {
        if (it->second.expired()) {
            it = physical_mappings_.erase(it);
        } else {
            ++it;
        }
    }
}

void UbMemRemoteCache::waitForOverlappingCleanups(uint64_t import_addr,
                                                  uint64_t mapped_length) {
    if (!import_registry_) return;
    std::unique_lock<std::mutex> lk(import_registry_->mu);
    import_registry_->cv.wait(lk, [&] {
        for (const auto& [rec_id, rec] : import_registry_->records) {
            (void)rec_id;
            if (!physicalRangesOverlap(rec.import_addr, rec.mapped_length,
                                       import_addr, mapped_length)) {
                continue;
            }
            if (rec.phase == ImportCleanupPhase::kCleaning ||
                (rec.phase == ImportCleanupPhase::kLive &&
                 !rec.unmapped && rec.mapping.expired())) {
                return false;
            }
        }
        return true;
    });
}

namespace {
Status retryImportRecords(const std::shared_ptr<ImportRecordRegistry>& registry,
                          std::optional<SegmentID> filter_peer,
                          const PhysicalImportKey* range) {
    if (!registry || !registry->adapter) return Status::OK();

    std::vector<uint64_t> pending;
    try {
        std::lock_guard<std::mutex> lock(registry->mu);
        for (const auto& [id, record] : registry->records) {
            if (record.phase != ImportCleanupPhase::kRetryPending) continue;
            if (filter_peer && !record.owner_pins.count(*filter_peer)) continue;
            if (range && !physicalRangesOverlap(
                             record.import_addr, record.mapped_length,
                             range->import_addr, range->mapped_length))
                continue;
            pending.push_back(id);
        }
    } catch (const std::bad_alloc&) {
        return Status::InternalError({});
    }

    Status first_error;
    for (uint64_t id : pending) {
        uint64_t mem_id;
        void* address;
        size_t length;
        {
            std::lock_guard<std::mutex> lock(registry->mu);
            auto it = registry->records.find(id);
            if (it == registry->records.end() ||
                it->second.phase != ImportCleanupPhase::kRetryPending)
                continue;
            auto& record = it->second;
            record.phase = ImportCleanupPhase::kCleaning;
            mem_id = record.mem_id;
            address = record.mapped_addr;
            length = record.mapped_length;
        }
        finishNativeCleanup(*registry, id, mem_id, address, length);
        if (first_error.ok()) {
            std::lock_guard<std::mutex> lock(registry->mu);
            auto it = registry->records.find(id);
            if (it != registry->records.end()) {
                try {
                    first_error = Status(it->second.last_error);
                } catch (const std::bad_alloc&) {
                    first_error = Status::InternalError({});
                }
            }
        }
    }
    return first_error;
}

// Live engines expose only quarantined PAs. An abandoned registry keeps its
// own adapter until outstanding native work completes. Never import through or
// share a different engine's live mapping.
Status visitAbandonedImports(const PhysicalImportKey* range) {
    auto& abandoned = abandonedImports();
    std::vector<std::shared_ptr<ImportRecordRegistry>> registries;
    {
        std::lock_guard<std::mutex> lock(abandoned.mu);
        auto* link = &abandoned.head;
        while (*link) {
            auto registry = *link;
            std::lock_guard<std::mutex> registry_lock(registry->mu);
            if (registry->detached && registry->records.empty()) {
                *link = std::move(registry->next_abandoned);
                continue;
            }
            if (registry->detached) {
                registries.push_back(registry);
            } else if (range && registry->has_terminal_error) {
                for (const auto& [id, rec] : registry->records) {
                    if (rec.phase == ImportCleanupPhase::kFailed &&
                        physicalRangesOverlap(
                            rec.import_addr, rec.mapped_length,
                            range->import_addr, range->mapped_length))
                        return rec.last_error;
                }
            }
            link = &registry->next_abandoned;
        }
    }
    for (const auto& registry : registries) {
        auto status = retryImportRecords(registry, std::nullopt, range);
        // A sweep is opportunistic. A poisoned, unrelated PA must never
        // prevent another engine's shutdown or use of its own mappings.
        if (!range) continue;
        if (!status.ok()) return status;
        std::lock_guard<std::mutex> lock(registry->mu);
        for (const auto& [id, rec] : registry->records) {
            if (!physicalRangesOverlap(rec.import_addr, rec.mapped_length,
                                       range->import_addr,
                                       range->mapped_length))
                continue;
            if (rec.phase == ImportCleanupPhase::kFailed) return rec.last_error;
            return Status::TooManyRequests(
                "Earlier UB.MEM import still owns this PA range");
        }
    }
    return Status::OK();
}
}  // namespace

Status UbMemRemoteCache::retryPendingCleanups(
    std::optional<SegmentID> filter_peer) {
    return retryImportRecords(import_registry_, filter_peer, nullptr);
}

Status UbMemRemoteCache::releasePeer(SegmentID target_id) {
    if (!adapter_ || target_id == LOCAL_SEGMENT_ID) return Status::OK();

    // Step 1: Close admission for `target_id` and wait for every already-
    // admitted resolve() on `target_id` to exit so no late resolve can
    // re-populate entries_[target_id] or trigger a post-close obmm_import.
    {
        std::unique_lock<std::mutex> lk(peer_state_mu_);
        closed_peers_.insert(target_id);
        relocate_epoch_.fetch_add(1, std::memory_order_acq_rel);
        peer_resolve_cv_.wait(lk, [&] {
            return in_flight_peer_resolves_.find(target_id) ==
                   in_flight_peer_resolves_.end();
        });
    }

    // Swap out the entire peer map without allocating or leaving partially
    // moved entries behind if the process is short of memory.
    decltype(entries_)::mapped_type dropped_entries;
    {
        std::unique_lock<std::shared_mutex> guard(lock_);
        if (auto peer_it = entries_.find(target_id); peer_it != entries_.end()) {
            dropped_entries.swap(peer_it->second);
            entries_.erase(peer_it);
            fifo_order_.erase(target_id);
        }
        pruneWatchersLocked();
    }

    // Step 3: Retry any previously retryable cleanups owned by `target_id`
    // (including mapDevice rollback EBUSY or failed unmapDevice) BEFORE
    // destroying newly dropped entries, so a single releasePeer() call attempts
    // each pending unmap/unimport once rather than silently double-retrying.
    (void)retryPendingCleanups(target_id);

    // Step 4: Destroy strong references OUTSIDE lock_ so unpinned mappings run
    // munmap + obmm_unimport synchronously before closeSegment() returns.
    dropped_entries.clear();

    // Step 5: Wait for all in-flight destructors / retries for `target_id` to
    // finish, then inspect the authoritative ImportRecordRegistry under lock.
    bool has_active_pins = false;
    bool has_pending_cleanup = false;
    Status first_backend_error = Status::OK();
    while (true) {
        if (import_registry_) {
            std::unique_lock<std::mutex> rlk(import_registry_->mu);
            import_registry_->cv.wait(rlk, [&] {
                for (const auto& [rec_id, rec] : import_registry_->records) {
                    (void)rec_id;
                    if (rec.owner_pins.count(target_id) == 0) continue;
                    if (rec.phase == ImportCleanupPhase::kCleaning) {
                        return false;
                    }
                    if (rec.phase == ImportCleanupPhase::kLive &&
                        !rec.unmapped && rec.mapping.expired()) {
                        return false;
                    }
                }
                return true;
            });
        }

        bool need_recheck = false;
        has_active_pins = false;
        has_pending_cleanup = false;
        first_backend_error = Status::OK();
        {
            std::unique_lock<std::shared_mutex> guard(lock_);
            pruneWatchersLocked();

            auto isReferencedByOtherPeer = [&](uint64_t rec_id) -> bool {
                for (const auto& [seg_id, peer_map] : entries_) {
                    if (seg_id == target_id) continue;
                    for (const auto& [base, entry] : peer_map) {
                        (void)base;
                        if (entry && entry->mapping &&
                            entry->mapping->record_id == rec_id) {
                            return true;
                        }
                    }
                }
                return false;
            };

            if (import_registry_) {
                std::lock_guard<std::mutex> rlk(import_registry_->mu);
                for (auto& [rec_id, rec] : import_registry_->records) {
                    if (rec.owner_pins.count(target_id) == 0) continue;
                    if (rec.phase == ImportCleanupPhase::kCleaning ||
                        (rec.phase == ImportCleanupPhase::kLive &&
                         !rec.unmapped && rec.mapping.expired())) {
                        need_recheck = true;
                        break;
                    }
                    if (rec.phase == ImportCleanupPhase::kRetryPending) {
                        has_pending_cleanup = true;
                        continue;
                    }
                    if (rec.phase == ImportCleanupPhase::kFailed) {
                        if (first_backend_error.ok()) {
                            first_backend_error =
                                rec.last_error.ok()
                                    ? Status::InternalError(
                                          "UB.MEM native teardown "
                                          "failed" LOC_MARK)
                                    : rec.last_error;
                        }
                        continue;
                    }
                    // rec.phase == kLive and mapping is still strong-pinned.
                    // Never detach `target_id` while `target_id` itself still
                    // holds in-flight task pins (even if another handle shares
                    // the physical mapping).
                    if (rec.owner_pins.at(target_id) != 0) {
                        has_active_pins = true;
                        continue;
                    }
                    const bool other_pins = std::any_of(
                        rec.owner_pins.begin(), rec.owner_pins.end(),
                        [target_id](const auto& owner) {
                            return owner.first != target_id &&
                                   owner.second != 0;
                        });
                    if (other_pins || isReferencedByOtherPeer(rec_id)) {
                        rec.owner_pins.erase(target_id);
                    } else {
                        // A last strong reference in a concurrently retiring
                        // entry still owes native cleanup before close
                        // succeeds.
                        has_active_pins = true;
                    }
                }
            }
        }
        if (!need_recheck) break;
    }

    if (has_active_pins) {
        return Status::TooManyRequests(
            "UB.MEM remote mappings for segment are still pinned by active "
            "transfers; wait for completion and retry closeSegment" LOC_MARK);
    }
    if (has_pending_cleanup) {
        return Status::TooManyRequests(
            "UB.MEM native munmap/obmm_unimport for segment is still pending "
            "retry; retry closeSegment before provider obmm_unexport" LOC_MARK);
    }
    if (!first_backend_error.ok()) {
        return first_backend_error;
    }
    return Status::OK();
}

void UbMemRemoteCache::finishReleasePeer(SegmentID target_id) {
    if (target_id == LOCAL_SEGMENT_ID) return;
    std::lock_guard<std::mutex> lk(peer_state_mu_);
    closed_peers_.erase(target_id);
}

Status UbMemRemoteCache::sweepRetired() try {
    if (!adapter_) return Status::OK();
    {
        std::unique_lock<std::shared_mutex> guard(lock_);
        pruneWatchersLocked();
    }
    (void)visitAbandonedImports(nullptr);
    CHECK_STATUS(retryPendingCleanups());
    std::lock_guard<std::mutex> lock(import_registry_->mu);
    if (import_registry_->has_terminal_error) {
        for (const auto& [id, record] : import_registry_->records) {
            if (record.phase == ImportCleanupPhase::kFailed)
                return record.last_error;
        }
    }
    return Status::OK();
} catch (const std::bad_alloc&) {
    return Status::InternalError({});
}

Status UbMemRemoteCache::clear() try {
    if (!adapter_) return Status::OK();
    decltype(entries_) dropped_entries;
    {
        std::unique_lock<std::shared_mutex> guard(lock_);
        dropped_entries.swap(entries_);
        fifo_order_.clear();
        relocate_epoch_.fetch_add(1, std::memory_order_acq_rel);
    }
    // Only finishReleasePeer can reopen admission after the metadata handle
    // has been retired. A sweep may leave the handle's PA quarantined.

    // Retry previously pending cleanups before destroying newly dropped
    // entries so each unmap/unimport is attempted once per clear() call.
    Status retry_status = retryPendingCleanups();

    // Destroy all unpinned ImportedMappings outside lock_.
    dropped_entries.clear();

    Status first_backend_error = Status::OK();
    if (import_registry_) {
        std::unique_lock<std::mutex> rlk(import_registry_->mu);
        import_registry_->cv.wait(rlk, [&] {
            for (const auto& [rec_id, rec] : import_registry_->records) {
                (void)rec_id;
                if (rec.phase == ImportCleanupPhase::kCleaning ||
                    (rec.phase == ImportCleanupPhase::kLive && !rec.unmapped &&
                     rec.mapping.expired())) {
                    return false;
                }
            }
            return true;
        });
        for (const auto& [id, record] : import_registry_->records) {
            if (record.phase == ImportCleanupPhase::kFailed) {
                first_backend_error = record.last_error;
                break;
            }
        }
    }

    {
        std::unique_lock<std::shared_mutex> guard(lock_);
        pruneWatchersLocked();
    }

    if (!retry_status.ok()) return retry_status;
    if (!first_backend_error.ok()) return first_backend_error;
    if (hasPendingCleanup()) {
        return Status::TooManyRequests(
            "UB.MEM remote mappings remain pinned or pending native cleanup"
            LOC_MARK);
    }
    return Status::OK();
} catch (const std::bad_alloc&) {
    return Status::InternalError({});
}

bool UbMemRemoteCache::hasPendingCleanup() const {
    if (!import_registry_) return false;
    std::lock_guard<std::mutex> lk(import_registry_->mu);
    return !import_registry_->records.empty();
}

size_t UbMemRemoteCache::activeCount() const {
    std::shared_lock<std::shared_mutex> guard(lock_);
    size_t count = 0;
    for (const auto& [seg_id, peer_map] : entries_) {
        (void)seg_id;
        count += peer_map.size();
    }
    return count;
}

size_t UbMemRemoteCache::activePhysicalMappingCount() const {
    std::shared_lock<std::shared_mutex> guard(lock_);
    size_t count = 0;
    for (const auto& [key, weak_m] : physical_mappings_) {
        (void)key;
        if (!weak_m.expired()) ++count;
    }
    return count;
}

size_t UbMemRemoteCache::retiredCount() const {
    std::shared_lock<std::shared_mutex> guard(lock_);
    if (!import_registry_) return 0;
    std::unordered_set<uint64_t> cached_record_ids;
    for (const auto& [seg_id, peer_map] : entries_) {
        (void)seg_id;
        for (const auto& [base, entry] : peer_map) {
            (void)base;
            if (entry && entry->mapping && entry->mapping->record_id != 0) {
                cached_record_ids.insert(entry->mapping->record_id);
            }
        }
    }
    std::lock_guard<std::mutex> lk(import_registry_->mu);
    size_t count = 0;
    for (const auto& [rec_id, rec] : import_registry_->records) {
        if (cached_record_ids.count(rec_id) == 0 &&
            (rec.phase == ImportCleanupPhase::kLive &&
             !rec.mapping.expired())) {
            ++count;
        }
    }
    return count;
}

size_t UbMemRemoteCache::peerRetiredWatcherCount() const {
    if (!import_registry_) return 0;
    std::lock_guard<std::mutex> lk(import_registry_->mu);
    size_t count = 0;
    for (const auto& [rec_id, rec] : import_registry_->records) {
        (void)rec_id;
        if (rec.phase != ImportCleanupPhase::kLive || rec.mapping.expired()) {
            ++count;
        }
    }
    return count;
}

size_t UbMemRemoteCache::failedUnimportCount() const {
    if (!import_registry_) return 0;
    std::lock_guard<std::mutex> lk(import_registry_->mu);
    size_t count = 0;
    for (const auto& [rec_id, rec] : import_registry_->records) {
        (void)rec_id;
        if (rec.phase == ImportCleanupPhase::kRetryPending) {
            ++count;
        }
    }
    return count;
}

}  // namespace mooncake::tent::ubmem
