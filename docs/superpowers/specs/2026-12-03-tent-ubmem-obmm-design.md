# TENT `ubmem`（OBMM）Transport 设计规格说明

日期：2026-12-03
状态：已审阅（同步代码评审修复）
目标分支：`feat/tent-ubmem`

---

## 1. 背景与架构现状

### 1.1 代码库调研结论（TE Classic 与 TENT 对比）

1. **TE Classic（`mooncake-transfer-engine/src/transport/kunpeng_transport/`）**：
   - 整体架构为四层：`TransferEngine` -> `TransferEngineImpl` -> `MultiTransport` -> `Transport`（`Slice` / `TransferTask` / `BatchDesc`）+ `TransferMetadata` + `Topology`。
   - `include/transport/kunpeng_transport/ub_transport.h` 定义了 `enum UB_ENDPOINT_TYPE { URMA_ENDPOINT = 0, OBMM_ENDPOINT = 1 }`，并注明了 openEuler OBMM 仓库链接（`https://atomgit.com/openeuler/obmm`）。
   - 但 TE Classic 中 **并未实现 OBMM**：`src/transport/kunpeng_transport/ub_transport.cpp` 的 `init()`、`uninit()`、`buildContext()` 对 `OBMM_ENDPOINT` 均仅打印 `"ObmmContext not support now."` 并返回失败；且 `UbContext` / `UbWorkerPool` 的抽象重度绑定 URMA 队列与完成轮询语义（`jfcCount()`、`poll()`、`eid`、`tseg`、`jetty_num`）。
   - 仓库中另有一份 `ascend_transport/ubshmem_transport`，底层走昇腾 CANN `aclrtMemExportToShareableHandleV2(FABRIC)`，并非昆鹏 `libobmm`。

2. **TENT（`mooncake-transfer-engine/tent/`）**：
   - TENT 已在 `tent/{include,src}/tent/transport/ub/` 实现原生纯 URMA 后端（`TransportType::UB`，wire 值 `11`，名称 `"ub"`），与 Classic TE 完全解耦，采用纯虚可注入的 `UrmaAdapter` 边界与 `LoopbackUrmaAdapter` 无硬件 mock；`tent/.../ub/` 下没有任何 OBMM / `ubmem` 代码。
   - TENT 运行时已具备通用的 JSON 元数据扩展槽（`MemorySegmentDesc::transport_attrs`、`DeviceDesc::transport_attrs`、`BufferDesc::transport_attrs`）、基于策略和 hint 的动态选路（`TransportSelector`）、`submitTransferTasks()` 的 all-or-nothing 原子回滚契约，以及 `quiesce()` 排空栅栏。
   - TENT 内部的 `ShmTransport`、`MnnvlTransport` 与 `MemFabricTransport` 分别提供了共享内存托管分配、跨机句柄导出/导入（含 `relocate_epoch_` TLS 快路径与 `retired_entries_` 延迟释放）、运行时 `dlopen` 加载以及有界异步拷贝线程池的成熟工程范式。

### 1.2 设计目标

基于 openEuler **OBMM（Ownership-Based Memory Management，`libobmm.so` / `/dev/obmm_shmdev<id>`）**，在 TENT 中实现原生跨机 Load/Store 内存传输后端 **`ubmem`**：

- 独立 `TransportType::UBMEM`（`"ubmem"`），与 URMA（`TransportType::UB`）、RDMA、SHM、TCP 解耦并可共存，由 `TransportSelector` / policy / `transport_hint` 独立路由。
- **混合本地导出模式**：`allocateLocalMemory()` 走 `obmm_export()` + `/dev/obmm_shmdev<id>` `mmap`；`addMemoryBuffer()` 既可直接发布托管分配块（含子区间），也支持对外部 PMD 对齐用户内存走 `obmm_export_useraddr()`。
- **默认单边 NC-CC 一致性模型**：Home（Export）侧默认 Cacheable（`O_RDWR`），Remote（Import）侧默认 Non-Cacheable（`O_RDWR | O_SYNC`），热路径无需 `obmm_set_ownership()`，写后统一补内存屏障；两端缓存属性均可按配置独立切换。
- **混合拷贝执行模型**：小块传输或 `worker_count == 0` 走提交线程同步低时延拷贝；大块传输且 `worker_count > 0` 走后台线程池异步多线程切片并行拷贝，并预留可选 `libobmm-accel.so`（`memcpy_nc_mt`）动态加速钩子。
- **可无硬件编译与全链路验证**：纯虚可注入 `ObmmAdapter` + 运行时 `dlopen("libobmm.so")` + 可选编译期 `<libobmm.h>` 强校验 + `LoopbackObmmAdapter` Mock，确保在无昆鹏 950 / `obmm.ko` 的 Linux 容器内即可完整编译并通过单元、故障注入、双引擎端到端及 `tebench` 冒烟测试。

### 1.3 非目标（一期不做）

- 显式全局虚地址接口（`supportsGlobalAddressing()`、`mapRemoteMemory()`、`unmapRemoteMemory()`）与 `obmm_preimport()` 预导入（模块边界已预留二期平滑扩展空间）。
- 传输热路径上的跨机软件所有权锁协调（`obmm_set_ownership()`）。
- GPU/NPU 设备内存直接导出/导入（一期仅声明 `Capabilities::dram_to_dram = true`，设备内存通过 TENT staging 或设备原生 transport 传输）。
- 回补 TE Classic `kunpeng_transport` 中的 `OBMM_ENDPOINT`。
- 原生通知通道（`supportNotification()` 返回 `false`，由 TENT 控制面 RPC 通知机制兜底）。

---

## 2. 模块目录布局与组件边界

与 `ub/`、`shm/`、`mnnvl/`、`memfabric/` 平级新增 `tent/{include,src}/tent/transport/ubmem/`，底层接口文件以 `obmm_` 命名：

```text
mooncake-transfer-engine/tent/
  include/tent/transport/ubmem/
    obmm_abi.h           # OBMM C ABI 结构体/宏定义与可选 <libobmm.h> static_assert 校验
    obmm_adapter.h       # 纯虚 ObmmAdapter 接口、数据结构与默认工厂函数
    params.h             # UbMemParams 严格 JSON 配置解析与校验
    metadata.h           # UbMemBufferMetadata / UbMemSegmentMetadata 版本化 JSON 编解码
    remote_cache.h       # UbMemRemoteCache：远端元数据校验、TLS 快路径与 pin 安全淘汰
    copy_workers.h       # UbMemCopyWorkers：同步/异步切片拷贝、取消与 quiesce 排空
    ubmem_transport.h    # UbMemTransport / UbMemSubBatch（TENT Transport 顶层实现）
  src/transport/ubmem/
    CMakeLists.txt       # tent_xport_ubmem 静态库目标
    obmm_adapter.cpp     # DlopenObmmAdapter + UnavailableObmmAdapter + 工厂实现
    metadata.cpp         # 版本化 JSON 序列化/反序列化与 hex 编解码
    remote_cache.cpp     # 懒加载 obmm_import + mmap、epoch TLS 缓存、延迟 unmap/unimport
    copy_workers.cpp     # 同步快路径、优先级异步线程池、写屏障、libobmm-accel 钩子
    ubmem_transport.cpp  # 生命周期、本地分配/导出管理、all-or-nothing 提交与状态查询
  tests/
    ubmem_mock/
      loopback_obmm_adapter.h
      loopback_obmm_adapter.cpp
    ubmem_core_test.cpp
    ubmem_teardown_test.cpp
    ubmem_loopback_engine_test.cpp
```

### 各单元职责边界

| 单元 | 职责 | 依赖 |
|---|---|---|
| `obmm_abi.h` | 定义 `ObmmMemDesc` ABI 布局、默认 flag 常量与 `<libobmm.h>` 编译期校验 | C++ 标准库、可选 `<libobmm.h>` |
| `ObmmAdapter` | 封装全部原生 OBMM 调用、`obmm_shmdev` `open`/`mmap`/`munmap` 与可选 `libobmm-accel` `memcpy_nc_mt` | `obmm_abi.h`、`Status`、`UbMemParams` |
| `UbMemParams` | 解析并严格校验 `transports/ubmem/*` 配置项 | `tent/common/config.h` |
| `metadata.{h,cpp}` | `BufferDesc::transport_attrs[UBMEM]` 的版本化 JSON 编解码与边界合法性检查 | `obmm_abi.h`、`tent/common/types.h`、`nlohmann::json` |
| `UbMemRemoteCache` | 远端地址重定位、懒加载 `importMemory`/`mapDevice`、epoch 标记 TLS 缓存与 `retired_entries_` 延迟释放 | `ObmmAdapter`、`ControlService`（`SegmentManager`）、`metadata.h` |
| `UbMemCopyWorkers` | 同步/异步分流执行、大块切片并行、优先级队列、取消、写屏障与 `quiesce()` 排空 | `ObmmAdapter`、`UbMemRemoteCache`（`ImportedEntry` pin） |
| `UbMemTransport` | 实现 TENT `Transport` 契约、管理本地托管分配与 `useraddr` 导出表、编排整体生命周期 | 上述所有单元 |

---

## 3. TENT 运行时接入点与 CMake 构建体系

在 `TransportType` 末尾（`kNumTransportTypes` 之前）追加 `UBMEM = 19`，保持 C++、C ABI、Python 绑定与持久化元数据的 wire 数值完全向后兼容。

### 3.1 运行时接线清单

| 文件 | 变更内容 |
|---|---|
| `tent/include/tent/common/types.h` | 新增 `UBMEM`（`19`），`kNumTransportTypes` 变为 `20`；在 `transportTypeName()` 与 `parseTransportType()` 中增加 `"ubmem"` 双向映射。 |
| `tent/include/tent/transfer_engine.h` | 新增 `#define TRANSPORT_UBMEM (19)`。 |
| `tent/src/python/pybind.cpp` | 新增 `static_assert(static_cast<int>(TransportType::UBMEM) == TRANSPORT_UBMEM)` 与 `.value("UBMEM", TransportType::UBMEM)`。 |
| `tent/src/runtime/transport_loader.cpp` | `#ifdef USE_UBMEM` 下，当 `conf_->get("transports/ubmem/enable", false)` 为 `true` 时实例化 `transport_list_[UBMEM] = std::make_shared<UbMemTransport>()`。**不依赖 `Topology::NIC_UB`**（OBMM 不需要 URMA NIC 发现）。 |
| `tent/src/runtime/transfer_engine_impl.cpp` | 1. `getSupportedTransports()`：将 `UBMEM` 排在 `RDMA` 与 `UB` 之前（`MNNVL -> NVLINK -> XPU -> MLU -> UBMEM -> RDMA -> UB -> ...`）。只有真正完成 OBMM 导出的 buffer 才会携带 `UBMEM` 标签，其余 buffer 自动走 RDMA/UB/TCP。<br>2. `allocateLocalMemory()`（两个重载）：对 `cpu` / `*` 且 `type == UNSPEC` 的请求，将 `UBMEM` 置于 `MNNVL`（主机 EGM）之后、`SHM`/`RDMA`/`UB` 之前，确保显式启用 `ubmem` 时优先分配可跨机导出的 OBMM 主机内存。<br>3. `findStagingPolicy()` / `planTransport()` / `transport_selector.cpp`：在 host-to-host DRAM 转发候选集中与 `RDMA`/`UB`/`FABRIC`/`TCP`/`HP_TCP` 并列纳入 `UBMEM`。 |
| `tent/include/tent/runtime/transport_selector.h` | `isPeerReachable(type, same_machine)` 已默认放行跨机（仅 `NVLINK`、`SHM`、`TPU` 限制同机），`UBMEM` 天然支持跨节点路由。 |
| `benchmark/tent_backend.cpp` | 在 `transport_map` 与 `getTransportType()` 中加入 `"ubmem"`，支持 `tebench --backend=tent --xport_type=ubmem`。 |
| `tent/tests/transport_selector_test.cpp` | 更新 `WireValuesRemainStableWithXpuAppended`（`UBMEM == 19`、`kNumTransportTypes == 20`），新增 `UbmemWireValueMatchesCApiAndRoundTrips`。 |

### 3.2 CMake 构建开关

- `mooncake-common/common.cmake`：
  - `option(USE_UBMEM "Enable TENT UB.MEM (OBMM) transport" OFF)`
  - `option(USE_UBMEM_MOCK "Enable loopback mock adapter for TENT UB.MEM tests" OFF)`（若单独打开而 `USE_UBMEM=OFF` 则报 `FATAL_ERROR`）。
  - 可选缓存变量 `OBMM_INCLUDE_DIR`：若在指定目录或系统默认路径找到 `<libobmm.h>`，定义 `TENT_HAS_OBMM_HEADERS=1` 并透传头文件路径给 `tent_xport_ubmem`。
  - 当 `USE_UBMEM=ON` 时执行 `add_compile_definitions(USE_UBMEM)`。
- `tent/src/transport/ubmem/CMakeLists.txt`：
  - `if(USE_UBMEM)` 下构建静态库 `tent_xport_ubmem`，链接 `tent_common` 与 `${CMAKE_DL_LIBS}`（无编译期 `libobmm.so` 强链接依赖）。
  - `if(USE_UBMEM_MOCK)` 下将 `../../../tests/ubmem_mock/loopback_obmm_adapter.cpp` 编译进 `tent_xport_ubmem` 并定义 `TENT_UBMEM_MOCK_ADAPTER=1`。
- `tent/src/transport/CMakeLists.txt`：`add_subdirectory(ubmem)`，将 `tent_xport_ubmem` 加入 `tent_transport_all`。
- `tent/src/CMakeLists.txt`：将 `tent_xport_ubmem` 加入 `tent_link_group`。
- `tent/tests/CMakeLists.txt`：`if(USE_UBMEM)` 下构建 `tent_ubmem_core_test` 与 `tent_ubmem_teardown_test`；`if(USE_UBMEM_MOCK)` 下构建 `tent_ubmem_loopback_engine_test` 并配置 `ENVIRONMENT "MC_TENT_UBMEM_MOCK=1"`。

---

## 4. 配置项定义（`UbMemParams`）

所有配置项位于 `transports/ubmem/*`，采用严格类型与范围校验（非法值在 `install()` 阶段直接返回 `Status::InvalidArgument`）：

| 配置键 | 类型 | 默认值 | 约束与语义 |
|---|---|---|---|
| `enable` | `bool` | `false` | opt-in 开关，启用加载与安装 `UbMemTransport`。 |
| `lib_path` | `string` | `"libobmm.so"` | 传给 `dlopen()` 的 OBMM 用户态库路径或库名。 |
| `accel_lib_path` | `string` | `"libobmm-accel.so"` | 可选 OBMM 加速库路径（提供 `memcpy_nc_mt`）。 |
| `use_accel` | `bool` | `false` | 为 `true` 时尝试动态加载 `memcpy_nc_mt` 加速 NC 拷贝；若库不存在则告警并回退标准 `memcpy`。 |
| `dev_path_prefix` | `string` | `"/dev/obmm_shmdev"` | 拼接 `/dev/obmm_shmdev<mem_id>` 的设备路径前缀。 |
| `ubc_sysfs_root` | `string` | `"/sys/bus/ub/devices"` | 本地 UB 总线控制器（UBC）EID / CNA / NUMA 发现路径。 |
| `local_cacheable` | `bool` | `true` | Home/Export 托管池映射模式：`true` 使用 `O_RDWR`（CC），`false` 使用 `O_RDWR \| O_SYNC`（NC）。外部 `obmm_export_useraddr` 由内核切换为 NC，单段元数据按实际属性发布 `local_cacheable: false`。 |
| `remote_cacheable` | `bool` | `false` | Remote/Import 侧映射模式：`false` 使用 `O_RDWR \| O_SYNC`（NC，构成默认 Home CC / Remote NC 拓扑）；`true` 仅在显式开启 `allow_cc_cc_without_ownership=true`（硬件跨主机一致性或外部所有权协议）时允许，否则 fail-closed 拒绝以防多使用方并发持有可写 CC 映射。 |
| `allow_cc_cc_without_ownership` | `bool` | `false` | 显式确认运行环境具备跨主机硬件缓存一致性或外部 `obmm_set_ownership()` 协调后，才允许 `remote_cacheable=true`。 |
| `export_fast` | `bool` | `false` | 为 `true` 时在 `obmm_export()` 中附加 `OBMM_EXPORT_FLAG_FAST`。 |
| `export_flags_override` | `uint64` | `0`（未覆盖） | 非零时覆写 `obmm_export()` 的 `flags`（必须包含 `OBMM_EXPORT_FLAG_ALLOW_MMAP` 且仅含合法 `OBMM_EXPORT_FLAG_MASK` 位）；`obmm_export_useraddr()` 始终固定 `flags = 0`。 |
| `import_flags_override` | `uint64` | `0`（未覆盖） | 非零时覆写 `obmm_import()` 的 `flags`（必须包含 `OBMM_IMPORT_FLAG_ALLOW_MMAP`，禁止与直接 mmap 互斥的 `PREIMPORT` / `NUMA_REMOTE` 位）。 |
| `export_granularity_bytes` | `uint64` | `134217728`（128 MiB） | 2 的幂；配置解析允许 `>= 4096`（供 mock 单测使用），真实模式 `DlopenObmmAdapter::initialize()` 强制要求 `>= 2 MiB`。 |
| `enable_useraddr_export` | `bool` | `false` | 默认关闭（opt-in）。开启后允许对满足粒度对齐且未被进程内任何非 UBMEM 后端占用的外部 hugetlb 内存，由线程组组长执行 `obmm_export_useraddr(pid=0, flags=0)`。 |
| `default_numa_node` | `int` | `-1` | `-1` 表示自动探测当前线程 NUMA 节点（失败回退 `0`）；`>= 0` 指定默认 NUMA 节点。指定节点时，只选 NUMA 已知且匹配的 UBC。 |
| `local_eid` / `local_cna` / `numa_controllers` | `string` / `uint32` / `object` | 未设置 | 可选显式本地 UBC 身份配置；缺失 CNA 时按**相同 EID** 在 sysfs 补全。无显式配置且 sysfs 未发现可用 UBC 时 `install()` 失败并自动回退其他 transport。 |
| `peer_import_pa_map` / `import_pa_offset` / `allow_identity_import_pa` | `object` / `int64` / `bool` | 空 / 未设置 / `false` | 使用方本地 decoder PA 翻译（默认 fail-closed 拒绝直接复用提供方 UBA）。`peer_import_pa_map` 匹配优先级：**精确 `peer_segment_name` 优先于 `provider_deid_hex`**。 |
| `base_dist` | `int` | `0` | 透传给 `obmm_import()` 的 `base_dist` 参数（`0` 或 `[11, 255]`）。 |
| `worker_count` | `uint64` | `4` | 后台异步拷贝线程数（`0` 表示纯同步执行；上限 `128`）。 |
| `async_threshold_bytes` | `uint64` | `262144`（256 KiB） | 长度小于该阈值的请求即使 `worker_count > 0` 也在提交线程同步完成，不占用异步队列额度。 |
| `slice_size_bytes` | `uint64` | `1048576`（1 MiB） | 异步并发拷贝的切片粒度（`>= 4096`）。 |
| `max_pending_tasks` | `uint64` | `4096` | 异步在途任务上限（`>= 1`，与同步内联执行解耦）。 |
| `max_imported_mappings_per_peer` | `uint64` | `64` | 单个 peer `SegmentID` 保留的活跃远端映射上限（`>= 1`）。 |

---

## 5. OBMM ABI 兼容层与 `ObmmAdapter` 抽象边界

### 5.1 `obmm_abi.h`

对齐 openEuler `openeuler/obmm`（`libobmm.h` / `<ub/obmm.h>`）：

```cpp
inline constexpr uint64_t kObmmInvalidMemId = 0;
inline constexpr size_t kObmmMaxPrivLen = 512;
inline constexpr size_t kObmmMaxLocalNumaNodes = 16;  // 存在 <libobmm.h> 时与 OBMM_MAX_LOCAL_NUMA_NODES 强校验

struct ObmmMemDesc {
    uint64_t addr = 0;        // Export 出参：UBA；Import 入参：远端 PA/UBA
    uint64_t length = 0;
    uint8_t seid[16]{};       // 源端 IODie EID（小端序）
    uint8_t deid[16]{};       // 目的端 IODie EID（小端序）
    uint32_t tokenid = 0;
    uint32_t scna = 0;
    uint32_t dcna = 0;
    uint16_t priv_len = 0;
    uint8_t priv[kObmmMaxPrivLen]{};
};
```

- 当检测到 `<libobmm.h>`（`TENT_HAS_OBMM_HEADERS=1`）时：直接 `#include <libobmm.h>`，通过 `static_assert` 校验结构体大小、所有字段偏移（`addr`、`length`、`seid`、`deid`、`tokenid`、`scna`、`dcna`、`priv_len`）以及 `OBMM_INVALID_MEMID`、`OBMM_MAX_PRIV_LEN`、`OBMM_MAX_LOCAL_NUMA_NODES`，并直接采用 `<libobmm.h>` 的权威宏值 `OBMM_EXPORT_FLAG_ALLOW_MMAP`、`OBMM_EXPORT_FLAG_FAST`、`OBMM_IMPORT_FLAG_ALLOW_MMAP`。
- 未提供 `<libobmm.h>` 时：使用内置兜底常量（`kObmmExportFlagAllowMmap = 1UL << 0`、`kObmmExportFlagFast = 1UL << 1`、`kObmmImportFlagAllowMmap = 1UL << 0`），并可通过配置 `export_flags_override` / `import_flags_override` 在不同内核 UAPI 版本上免重编译调整。
- 发起真实 `libobmm` C 调用时，按 `offsetof(struct obmm_mem_desc, priv) + priv_len` 分配连续缓冲区匹配柔性数组 `uint8_t priv[]` 的真实 C 布局，避免尾部 padding 错位。

### 5.2 纯虚 `ObmmAdapter` 接口

```cpp
struct ObmmExportResult {
    uint64_t mem_id = kObmmInvalidMemId;
    ObmmMemDesc desc;
    bool user_pages_may_be_modified = false;
};

class ObmmAdapter {
   public:
    virtual ~ObmmAdapter() = default;

    [[nodiscard]] virtual bool available() const noexcept = 0;
    virtual Status initialize(const UbMemParams& params) = 0;
    virtual Status shutdown() = 0;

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

    [[nodiscard]] virtual bool hasAccelCopy() const noexcept = 0;
    virtual Status accelMemcpy(void* dst, const void* src, size_t length,
                               size_t threads, unsigned int flags) = 0;
};
```

### 5.3 三种具体 Adapter 实现

1. **`DlopenObmmAdapter`**：
   - `initialize(params)` 通过 `dlopen(params.lib_path.c_str(), RTLD_LAZY | RTLD_LOCAL)` 解析 4 个必选符号（`obmm_export`、`obmm_unexport`、`obmm_import`、`obmm_unimport`）和 1 个可选符号（`obmm_export_useraddr`，若旧版库未导出则 `exportUserAddr()` 返回 `Status::NotImplemented`）。
   - 若 `params.use_accel == true`，尝试 `dlopen(params.accel_lib_path.c_str(), RTLD_LAZY | RTLD_LOCAL)` 解析 `memcpy_nc_mt`，失败仅告警降级。
   - `mapDevice(mem_id, length, cacheable, out_addr)`：以 `O_RDWR | (cacheable ? 0 : O_SYNC)` 打开 `<dev_path_prefix><mem_id>`，执行 `mmap(nullptr, length, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0)` 后立即 `close(fd)`。
   - `shutdown()`：参考 `MemFabric` 策略，不主动 `dlclose` 已加载库句柄，防止残留映射收尾时访问已卸载代码页。

2. **`UnavailableObmmAdapter`**：
   - 无 `libobmm.so` 且未启用 mock 时由工厂返回；`available()` 为 `false`，操作接口统一返回 `Status::DeviceNotFound`。

3. **`LoopbackObmmAdapter`**（仅在 `USE_UBMEM_MOCK=ON` 时编译，当 `MC_TENT_UBMEM_MOCK` 非空且不为 `"0"` 时由默认工厂选中，也支持在单元测试中直接构造注入）：
   - **`exportPool`**：创建唯一 POSIX 共享内存对象（`/mc_ubmem_mock_<pid>_<seq>`），大小等于 `numa_lengths` 总和，将其名称带 4 字节前缀 `"SHM\0"` 写入 `ObmmMemDesc::priv`，从进程的模拟地址窗口为存活导出分配互不重叠的 UBA `addr`，导出失败或注销后释放区间。另生成单调 `mem_id` 与 `tokenid`。`mapDevice()` 以不带 `O_CREAT` 的 `shm_open` + `mmap` 映射同一共享对象；`unexportMemory()` 解除链接 `shm_unlink`。天然同时支持**同进程与跨进程（同容器）**端到端测试。
   - **`exportUserAddr`**：校验 `va` 与 `length` 按 `export_granularity_bytes` 对齐，在进程内 mock 表登记 `(pid, va, length)`，以 4 字节前缀 `"USR\0"` + `(pid, id)` 写入 `ObmmMemDesc::priv`。`importMemory()` + `mapDevice()` 校验同进程且未释放后返回该 VA；`unmapDevice()` 对 useraddr 条目做引用计数跟踪但不 `munmap` 用户内存。
   - 暴露进程级 Adapter 边界统计结构 `LoopbackObmmStats`（`export_pool_calls`、`export_useraddr_calls`、`unexport_calls`、`import_calls`、`unimport_calls`、`map_calls`、`unmap_calls`、`accel_copy_calls`）供测试断言。

---

## 6. 本地内存生命周期与元数据协议

### 6.1 缓存一致性模型与支持拓扑（默认 Home CC / Remote NC）

- **Home / Export 侧**：`allocateLocalMemory()` 按 `local_cacheable`（默认 `true`，即 `O_RDWR` Cacheable）映射 `/dev/obmm_shmdev<id>`，并在单段 `UbMemBufferMetadata` 发布 `local_cacheable: params.local_cacheable`。通过 `obmm_export_useraddr()` 导出的外部 hugetlb 内存由内核 `obmm_export_from_user.c` 将本地页表切为 NC，单段元数据显式发布 `local_cacheable: false`。
- **Remote / Import 侧**：`UbMemRemoteCache` 默认以 `remote_cacheable=false`（`O_RDWR | O_SYNC` Non-Cacheable）映射远端 `/dev/obmm_shmdev<id>`。远端 Load/Store 绕过远端 CPU Cache 直达 Home 节点 HHA，由 Home 节点片内硬件 I/O Snoop 自动维持与本机 Cache 的一致性，支持任意 1 对 N（多使用方）拓扑且热路径免 `obmm_set_ownership()`。
- **多使用方 CC 保护（Fail-Closed）**：无跨主机硬件一致性或集群级 `obmm_set_ownership()` 协调时，即使提供方映射为 NC，多个使用方同时以 `remote_cacheable=true` 建立可写 CC 映射仍违反 OBMM 多主机所有权约束。因此默认拒绝任何 `remote_cacheable=true`，仅在硬件一致性域并显式配置 `allow_cc_cc_without_ownership=true` 时放行；若 Home 节点无 I/O Snoop，可将提供方 `local_cacheable` 设为 `false` 切为双端 NC-NC。
- **写后内存屏障**：每次 `Request::WRITE` 或 `OBMM_ACCEL_NC_DST` 拷贝完成后、标记 `COMPLETED` 之前必须执行写屏障：
  - AArch64（`__aarch64__`）：`asm volatile("dsb st" ::: "memory")`
  - 其他架构：`std::atomic_thread_fence(std::memory_order_seq_cst)`

### 6.2 `allocateLocalMemory` / `freeLocalMemory`

- `allocateLocalMemory(void** addr, size_t size, MemoryOptions& options)`：
  1. 拒绝 `size == 0` 或非主机内存 `options.location`（仅允许 `"cpu"` 或 `"*"`）。
  2. 计算 `alloc_size = alignUp(size, params.export_granularity_bytes)`（防整数溢出）。
  3. 确定目标 NUMA 节点并解析同 socket UBC（不跨 socket 回退）。
  4. 构造 `numa_lengths(kObmmMaxLocalNumaNodes, 0)`，置 `numa_lengths[node] = alloc_size`，填入提供方 `deid`。
  5. 调用 `adapter_->exportPool(numa_lengths, export_flags, res)`，再调用 `adapter_->mapDevice(res.mem_id, alloc_size, params.local_cacheable, mapped)`；若 `mapDevice` 失败，立刻回滚 `adapter_->unexportMemory(res.mem_id, 0)`。
  6. 在 `mem_mutex_` 下以 `emplace` 登记到 `local_allocs_`（拒绝覆盖任何仍在跟踪中的旧地址），返回 `*addr = mapped`。
- `freeLocalMemory(void* addr, size_t size)`：
  1. 在 `local_allocs_` 查找 `addr`，未找到返回 `InvalidArgument`；若 `published_count > 0` 拒绝释放。
  2. 先用 `munmap` 解除设备映射。失败时保留原映射并返回错误。成功后用 `MAP_FIXED_NOREPLACE` 申请原地址的 `PROT_NONE` 占位，其他映射可以先取得这段 VA。
  3. 随后按原 `mem_id` 调用 `unexportMemory`。取得原 VA 占位时，忙错误允许调用方用原地址重试。原 VA 已被占用时，本次释放向引擎报告旧分配已移交，transport 继续按编号回收，应用应使用 `quiesce()` 重试清理。
  4. 原生编号清理后单独释放占位。此步失败只重试释放占位。引擎依据本次释放返回的所有权结果删除旧分配记录。引擎析构后，进程仍持有未完成的分配和对应 adapter，后续安装、分配和清扫可继续回收。

### 6.3 `addMemoryBuffer` / `removeMemoryBuffer` 与进程级 `useraddr` 互斥

- **进程级互斥守卫（`ProcessUserAddrGuard`）**：因为 `obmm_export_useraddr` 在取消导出前会使对应物理页的内核线性映射 PTE 失效，进程内所有 `TransferEngine` 实例共用同一份区间守卫：
  1. 任何非 UBMEM 传输执行 `warmupMemory()` 或 `addMemoryBuffer()`（包含仅本地登记的 `HP_TCP` / `RDMA` `kLocalReadWrite` 与 `MNNVL`）以及 `planTransport()` 路由，都必须检查并登记区间；
  2. 发起 `obmm_export_useraddr(pid=0, flags=0)` 前必须先等待重叠的在途 `warmupMemory()` 结束、校验进程内无重叠非 UBMEM 注册，并先占位区间再调用原生导出；
  3. 若编码失败、并发重复回滚或批量注册回滚期间 `obmm_unexport` 返回 `EBUSY`，区间守卫 token 随 `stranded_useraddr_unexports_` 保持有效，直至 `obmm_unexport` 真正完成（可通过 `quiesce()` / `uninstall()` 及后续操作自动重试排空）。
  4. 在固定内核 `eb444c5d` 上，真实 adapter 仅在线程组组长调用原生用户页导出。它先校验目标内核的 PMD 对齐，并从 `/proc/self/smaps` 确认整个区间均为可写 hugetlb 映射。工作线程或无法证实为 hugetlb 的映射返回 `NotImplemented`，可继续选择其他后端。
  5. 原生调用失败、页属性恢复不确定且没有可清理的编号时，guard 在整个进程生命周期中隔离该区间。仍有编号则按编号注销。析构后遗留的忙记录在下次同区间注册、路由或 warmup 时重试。进程内托管 NC 池也登记地址范围，另一引擎的读写可据此设置 `kObmmAccelNcSrc` 和 `kObmmAccelNcDst`。
  6. 批量非 UBMEM 注册部分成功时，按各项后端注销结果释放保护。RDMA 临时和常驻 MR 均以原生注销完成为释放条件。
- **逐项可用传输与重复注册语义**：
  - 对已导出的 `useraddr` 区间以相同 `UNSPEC` 参数重复注册（单条或批内）正常命中 `SegmentTracker` 引用计数；
  - 混合批注册在所有后端循环结束后，逐项确认需要远端访问的 buffer 均具备至少一个有效后端，否则整体回滚。
- **`removeMemoryBuffer(BufferDesc& desc)`**：
  - 托管池仅递减 `published_count`；`useraddr` 在引用归零时调用 `unexportMemory()`：成功或 `ENOENT` 时同时清理 `useraddr_exports_`、释放 `ProcessUserAddrGuard` token、擦除 `UBMEM` 标签并返回 `OK`；`EBUSY` 时保留状态以便重试。

### 6.4 版本化 JSON 元数据协议

- **Segment 级**（`MemorySegmentDesc::transport_attrs[(int)TransportType::UBMEM]`，在 `install()` 时发布）：包含 `schema_version`、`protocol: "obmm"`、`local_cacheable`、`remote_cacheable`。
- **Buffer 级**（`BufferDesc::transport_attrs[TransportType::UBMEM]`）：包含 `schema_version`、`abi_version`、`generation`、`permission`、`base_addr`、`mapped_length`、`mapping_offset`、单段实际属性 `local_cacheable` 以及 `mem_desc`（含提供方 `deid_hex`/`dcna`）。
- **解码与跨字段校验规则**：
  - 校验版本号、非零 `generation` / `mapped_length`、`mem_desc.length == mapped_length`、32 hex 字符 `seid_hex`/`deid_hex`、`priv_hex` 长度上限与合法权限枚举；
  - 校验 `mapping_offset + buffer_length <= mapped_length` 且无溢出；
  - 校验 `base_addr + mapping_offset == BufferDesc.addr`（带溢出检查），矛盾描述返回 `NeedsRefreshCache` 触发元数据刷新并拒绝入缓存。

---

## 7. 远端导入缓存、混合拷贝引擎与安全卸载

### 7.1 `UbMemRemoteCache` 与 `ImportRecordRegistry`

- **RAII 物理映射共享**：多个指向同一物理导入（或被其完整覆盖）的 `ImportedEntry` 共享同一个 `std::shared_ptr<ImportedMapping>`，避免原生 OBMM 重叠区间 `EEXIST`。
- **原生导入的生命周期**。每次 import 分配独立的 `record_id`，在 mmap 前就接管内核 `mem_id`。账本保留物理范围、映射地址、阶段及各个 handle 的任务 pin 数。TLS 命中可省去缓存查找，任务 pin 仍由账本计数。
  - 最后一份映射引用释放后，账本从 `kLive` 进入 `kCleaning`。先执行 munmap，随后执行 unimport。可重试错误原地转为 `kRetryPending`，已完成的步骤不再执行。
  - 原生清理成功或首次直接返回 ENOENT 后删除该记录。发生终止性后端错误则保留 `kFailed`、原错误和 PA 范围。重复 close 继续报告原错误，重叠 PA 保持隔离。编号复用不影响其他导入记录。
  - cache 析构后，进程接管剩余账本和 adapter，后续导入检查遗留 PA 并重试可恢复的清理。
- **关闭句柄屏障（`closeSegment()`）**：
  1. `releasePeer(target_id)` 先在 `closed_peers_` 标记关闭、递增 `relocate_epoch_`，并等待该 `target_id` 上所有已接纳的在途 `resolve()` 退出，阻断并发新导入；
  2. 锁外销毁该 `target_id` 的缓存条目，重试属于该 `target_id` 的待清理记录，并在 `registry->cv` 上等待所有属于该 `target_id` 的 `kCleaning` 析构/重试完成；
  3. 若该 handle 仍有活跃任务 pin 或未完成的独占清理，返回 `Status::TooManyRequests`（保持 `closed_peers_` 以便重试）；仅当所有未与其他已打开句柄共享的导入均完成原生 `munmap + obmm_unimport` 时返回 `Status::OK()`；
  4. `SegmentManager::closeRemote(target_id)` 完成后调用 `finishReleasePeer(target_id)` 释放 tombstone。

### 7.2 `UbMemCopyWorkers` 与 `submitTransferTasks`

- 异步额度 `pending_async_tasks_` 与内联同步计数 `inflight_sync_tasks_` 分离，内联同步拷贝不占用 `max_pending_tasks`，但 `quiesce()` / `stop()` 同时等待二者及 `inflight_slices_` 全部归零。
- 批量切片先在局部 staging 容器预构造并在锁内支持异常回滚，分配异常不会残留半入队状态或挂死 `quiesce()`。
- `start()` 返回 `Status`：若部分 worker 线程创建失败，自动停止并 join 已创建线程、重置状态并返回 `Status::InternalError`，使 `TransferEngineImpl` 可跳过可选 `UBMEM` 并继续初始化其他后端。
- `UbMemSubBatch` 通过共享 `alive` 令牌保护异步完成回调，避免 `freeSubBatch()` 后的悬垂访问。

### 7.3 `quiesce()`、`uninstall()` 与部署边界

1. **`quiesce()`**：停止接新任务、等待异步与同步拷贝排空、清扫 `remote_cache_` 并重试所有待清理 `unexport`（含 `stranded_useraddr_unexports_` 与保留 VA 的托管池）。
2. **`uninstall()`**：返回当前清理结果。可重试的本地或远端记录连同 adapter 保留在 transport 中，后续调用从上次未完成的一步继续。
3. **部署与升级边界（v1）**：
   - **单机 PA 引入所有者**：原生 OBMM 约束作用于使用方主机的 PA 区间，`UbMemRemoteCache` 的物理映射共享作用域为单个 `TransferEngine` 实例。v1 要求同一主机上每个远端 PA 区间仅由单个 engine/进程导入；多 engine 导入重叠 PA 会由内核返回 `EEXIST`。
   - **跨机注销顺序**：单个消费端 `closeSegment() == OK` 证明该 handle 已释放自身引用并完成全部未共享导入的原生 `munmap + obmm_unimport`。在多使用方共享同一导出时，应用控制面须收齐**全部使用方**的关闭确认后，提供方才能执行 `unregisterLocalMemory` / `freeLocalMemory`（`obmm_unexport`）。
   - **灰度与混部升级**：`TransportType::UBMEM = 19`。版本混部时须先将所有读取端升级到包含未知 `TransportType` 边界检查的版本，再在提供方开启 `transports/ubmem/enable=true` 对外发布值 `19`。
   - **真机硬件验证项**：默认 Home CC / Remote NC 跨机读写可见性、实际 UBC/decoder PA 窗口映射与多机完整回收顺序仍须在具备真实 UB 硬件与 `libobmm` 的目标机上实测确认。

---

## 8. 错误处理矩阵

| 异常场景 | 处理策略 |
|---|---|
| `libobmm.so` 缺失且未启用 mock | `install()` 返回 `Status::DeviceNotFound`，TENT 引擎自动跳过 `ubmem` 并继续使用其他 transport。 |
| 向 `addMemoryBuffer` 传入非主机内存（`cuda`/`npu`） | `options.type == UBMEM` 返回 `Status::InvalidArgument`；`options.type == UNSPEC` 返回 `Status::OK()` 静默跳过。 |
| 外部内存未按 `export_granularity_bytes` 对齐 | `options.type == UBMEM` 返回 `Status::InvalidArgument`；`options.type == UNSPEC` 返回 `Status::OK()` 静默跳过。 |
| 加载的 `libobmm.so` 未导出 `obmm_export_useraddr` | 托管分配 `allocateLocalMemory` 正常可用；外部 `addMemoryBuffer` 在 `UNSPEC` 静默跳过、在 `UBMEM` 返回 `NotImplemented`。 |
| 远端 buffer 缺失或元数据过期 | `UbMemRemoteCache` 返回 `Status::NeedsRefreshCache`，触发 `SegmentManager` 自动刷新一次远端元数据。 |
| 远端 peer 在同一 VA 上重新注册了新 OBMM 块 | 通过 `raw_attr` 变化检测，导入新映射，旧映射移入 `retired_entries_` 待在途 pin 归零后再 `unmap/unimport`。 |
| 写入 `kGlobalReadOnly` 或偏移/长度越界 | 在预检阶段原子拒绝，不执行任何字节拷贝，`SubBatch` 保持不变。 |
| `obmm_unexport` / `obmm_unimport` 返回忙（`EBUSY`） | 保留原生导入记录或本地导出记录，在后续清扫、`quiesce()` 和 `uninstall()` 中重试。 |

---

## 9. 验证与测试矩阵

所有编译与测试均在工作区已缓存的 Ubuntu 24.04 Docker/Colima 容器内执行，使用独立构建目录 `.build-linux-tent-ubmem`（严禁触碰 `master/build/`）。

1. **`tent_ubmem_core_test`（`tent/tests/ubmem_core_test.cpp`）**：
   - `UbMemParams` 默认值、合法覆写以及对非法类型/范围的严格拒绝。
   - `UbMemBufferMetadata` JSON 编解码往返、hex 编解码、子区间偏移校验，以及对损坏 JSON / 错误 `schema_version` / 非法 `seid`/`deid` 长度 / 超长 `priv_hex` / 整数溢出的拒绝。
   - 托管分配 2 MiB 对齐、NUMA 节点选择、`useraddr` 对齐门控（`UNSPEC` 跳过 vs `UBMEM` 报错）及 `kLocalReadWrite` 跳过导出。
   - 同步/异步阈值分流、多切片聚合与 best-effort 取消状态机。

2. **`tent_ubmem_teardown_test`（`tent/tests/ubmem_teardown_test.cpp`）**：
   - 内联 `FailOnceObmmAdapter` 注入 `exportPool`、`mapDevice`、`exportUserAddr`、`unexportMemory`、`importMemory`、`unimportMemory` 瞬时失败。
   - 验证部分分配/导入失败回滚、`EBUSY` 清理重试、并发异步拷贝期间远端重注册触发 `retired_entries_` 延迟释放（断言拷贝完成前绝不 `unmapDevice`），以及 `quiesce()` -> `uninstall()` 顺序保证。

3. **`tent_ubmem_loopback_engine_test`（`tent/tests/ubmem_loopback_engine_test.cpp`，`USE_UBMEM_MOCK=ON`，`MC_TENT_UBMEM_MOCK=1`）**：
   - 启动两个完整 `tent::TransferEngine` 实例（P2P handshake）：
     - 托管 `allocateLocalMemory` + `registerLocalMemory`：小块同步 `WRITE`/`READ` 与大块多线程异步 `WRITE`/`READ`（如 4 MiB / 1 MiB 切片）逐字节一致性校验与 `LoopbackObmmStats` 断言。
     - 托管大块内的子区间注册与传输（`mapping_offset > 0`）。
     - 外部 2 MiB 对齐 `mmap` 内存经 `obmm_export_useraddr` 注册并完成端到端读写。
     - 非对齐内存 `UNSPEC` 跳过与显式 `TransportType::UBMEM` 拒绝。
     - `kGlobalReadOnly` 允许 `READ`、拒绝 `WRITE`。
     - Policy 选路（`"transports": ["ubmem"]`）、`Request::transport_hint = TransportType::UBMEM`，以及远端未导出 OBMM 时向 TCP 自动 failover。

4. **既有契约测试与 `tebench` 冒烟**：
   - `tent_transport_selector_test` 验证 `UBMEM == 19`、`TRANSPORT_UBMEM`、`transportTypeName` / `parseTransportType`。
   - 以 `-DUSE_TENT=ON -DUSE_UBMEM=ON -DUSE_UBMEM_MOCK=ON` 构建 `tebench`，验证 `MC_TENT_UBMEM_MOCK=1 tebench --backend=tent --xport_type=ubmem` 回环传输与数据校验通过。
