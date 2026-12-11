# TENT `ubmem`（OBMM）Transport 实施计划

> **面向执行者：** 按任务逐项以 TDD 推进，每完成一项在独立 Linux 构建目录 `.build-linux-tent-ubmem` 中编译并跑通对应测试后再提交。使用复选框（`- [ ]`）追踪进度。

**目标：** 在独立工作树 `/Users/jialiuyu/Developer/learning/Mooncake/feat-tent-ubmem`（分支 `feat/tent-ubmem`）中实现基于 openEuler OBMM 接口的 TENT 原生 `ubmem` 传输后端，完成 TENT 运行时接入、无硬件 Mock 单元测试、故障注入与双引擎端到端测试，以及 `tebench` 冒烟验证。

**架构：** 在 `tent/{include,src}/tent/transport/ubmem/` 新增独立传输类型 `TransportType::UBMEM`（wire 值 `19`，名称 `"ubmem"`），按 `obmm_abi` -> `ObmmAdapter`（`dlopen("libobmm.so")` + `LoopbackObmmAdapter`）-> `UbMemParams` / `metadata` -> `UbMemRemoteCache`（`RWSpinlock` + epoch TLS + `retired_entries_`）-> `UbMemCopyWorkers`（小块同步 + 大块切片并行异步 + 写屏障 + `quiesce()`）-> `UbMemTransport` 分层解耦，默认单边 NC-CC（`local_cacheable=true`, `remote_cacheable=false`），支持托管 `obmm_export` 与外部 PMD 对齐 `obmm_export_useraddr` 混合导出。

**技术栈：** C++17、CMake/Ninja、GoogleTest、glog、`nlohmann::json`、POSIX `dlopen`/`shm_open`/`mmap`、Docker/Colima（`mooncake-tent-dev:ubuntu24.04`）出树构建。

**设计规格：** `docs/superpowers/specs/2026-12-03-tent-ubmem-obmm-design.md`

---

## 容器构建与测试通用命令

严禁修改 `master/build/`。所有构建与测试在工作树 `/Users/jialiuyu/Developer/learning/Mooncake/feat-tent-ubmem` 和独立构建目录 `/Users/jialiuyu/Developer/learning/Mooncake/.build-linux-tent-ubmem` 中执行：

```bash
WS=/Users/jialiuyu/Developer/learning/Mooncake
WT="$WS/feat-tent-ubmem"
BUILD="$WS/.build-linux-tent-ubmem"
PYBIND_DIR="$(dirname "$(find "$WS/.clangd-deps/src/pybind11" -maxdepth 2 -name CMakeLists.txt -print -quit)")"
YLT_DIR="$(dirname "$(find "$WS/.clangd-deps/src/yalantinglibs" -maxdepth 2 -name CMakeLists.txt -print -quit)")"
IMG="mooncake-tent-dev:ubuntu24.04"

# CMake 配置（首次或 CMakeLists 变更时执行）
mkdir -p "$BUILD"
docker run --rm \
  -v "$WT:/workspace:ro" \
  -v "$PYBIND_DIR:/workspace/extern/pybind11:ro" \
  -v "$YLT_DIR:/deps/yalantinglibs:ro" \
  -v "$BUILD:/build" \
  "$IMG" \
  cmake -G Ninja -S /workspace -B /build \
    -DFETCHCONTENT_SOURCE_DIR_YALANTINGLIBS=/deps/yalantinglibs \
    -DCMAKE_BUILD_TYPE=RelWithDebInfo \
    -DENABLE_DEBUG_SYMBOLS=OFF \
    -DWITH_STORE=OFF -DWITH_STORE_RUST=OFF -DWITH_EP=OFF -DWITH_PG=OFF -DWITH_CONDUCTOR=OFF \
    -DWITH_TE=ON -DUSE_TENT=ON -DUSE_CUDA=OFF -DUSE_TCP=ON -DUSE_HTTP=ON \
    -DUSE_ETCD=OFF -DUSE_REDIS=OFF \
    -DUSE_UBMEM=ON -DUSE_UBMEM_MOCK=ON \
    -DBUILD_UNIT_TESTS=ON -DBUILD_EXAMPLES=OFF -DBUILD_BENCHMARK=ON

# 编译指定目标（必须确保 mooncake_common 先于 TENT 链接组构建）
docker run --rm \
  -v "$WT:/workspace:ro" \
  -v "$PYBIND_DIR:/workspace/extern/pybind11:ro" \
  -v "$YLT_DIR:/deps/yalantinglibs:ro" \
  -v "$BUILD:/build" \
  "$IMG" \
  bash -c 'cmake --build /build --target mooncake_common -j"$(nproc)" && cmake --build /build --target <TARGETS> -j"$(nproc)"'
```

---

## 文件清单与职责总览

### 新增文件
- `mooncake-transfer-engine/tent/include/tent/transport/ubmem/obmm_abi.h`
- `mooncake-transfer-engine/tent/include/tent/transport/ubmem/obmm_adapter.h`
- `mooncake-transfer-engine/tent/include/tent/transport/ubmem/params.h`
- `mooncake-transfer-engine/tent/include/tent/transport/ubmem/metadata.h`
- `mooncake-transfer-engine/tent/include/tent/transport/ubmem/remote_cache.h`
- `mooncake-transfer-engine/tent/include/tent/transport/ubmem/copy_workers.h`
- `mooncake-transfer-engine/tent/include/tent/transport/ubmem/ubmem_transport.h`
- `mooncake-transfer-engine/tent/src/transport/ubmem/CMakeLists.txt`
- `mooncake-transfer-engine/tent/src/transport/ubmem/obmm_adapter.cpp`
- `mooncake-transfer-engine/tent/src/transport/ubmem/metadata.cpp`
- `mooncake-transfer-engine/tent/src/transport/ubmem/remote_cache.cpp`
- `mooncake-transfer-engine/tent/src/transport/ubmem/copy_workers.cpp`
- `mooncake-transfer-engine/tent/src/transport/ubmem/ubmem_transport.cpp`
- `mooncake-transfer-engine/tent/tests/ubmem_mock/loopback_obmm_adapter.h`
- `mooncake-transfer-engine/tent/tests/ubmem_mock/loopback_obmm_adapter.cpp`
- `mooncake-transfer-engine/tent/tests/ubmem_core_test.cpp`
- `mooncake-transfer-engine/tent/tests/ubmem_teardown_test.cpp`
- `mooncake-transfer-engine/tent/tests/ubmem_loopback_engine_test.cpp`

### 修改文件
- `mooncake-common/common.cmake`（新增 `USE_UBMEM`、`USE_UBMEM_MOCK`、`OBMM_INCLUDE_DIR`）
- `mooncake-transfer-engine/tent/include/tent/common/types.h`（新增 `UBMEM = 19`、名称/解析映射）
- `mooncake-transfer-engine/tent/include/tent/transfer_engine.h`（新增 `TRANSPORT_UBMEM (19)`）
- `mooncake-transfer-engine/tent/src/python/pybind.cpp`（新增 `static_assert` 与枚举导出）
- `mooncake-transfer-engine/tent/src/transport/CMakeLists.txt`（加入 `ubmem` 子目录与 `tent_xport_ubmem`）
- `mooncake-transfer-engine/tent/src/CMakeLists.txt`（将 `tent_xport_ubmem` 加入 `tent_link_group`）
- `mooncake-transfer-engine/tent/src/runtime/transport_loader.cpp`（加载 `UbMemTransport`）
- `mooncake-transfer-engine/tent/src/runtime/transfer_engine_impl.cpp`（注册优先级、主机分配顺序、staging 候选）
- `mooncake-transfer-engine/tent/src/runtime/transport_selector.cpp`（host staging 候选纳入 `UBMEM`）
- `mooncake-transfer-engine/benchmark/tent_backend.cpp`（支持 `--xport_type=ubmem`）
- `mooncake-transfer-engine/tent/tests/transport_selector_test.cpp`（wire 值与往返断言）
- `mooncake-transfer-engine/tent/tests/CMakeLists.txt`（注册 `tent_ubmem_*` 测试目标）

---

### Task 1: TENT `TransportType::UBMEM` 契约、CMake 开关与 Benchmark 接线

**文件：**
- 修改：`mooncake-common/common.cmake:116-162`
- 修改：`mooncake-transfer-engine/tent/include/tent/common/types.h:46-144`
- 修改：`mooncake-transfer-engine/tent/include/tent/transfer_engine.h:112-131`
- 修改：`mooncake-transfer-engine/tent/src/python/pybind.cpp:38-54, 333-354`
- 修改：`mooncake-transfer-engine/tent/src/transport/CMakeLists.txt:1-46`
- 修改：`mooncake-transfer-engine/tent/src/CMakeLists.txt:233-257`
- 修改：`mooncake-transfer-engine/benchmark/tent_backend.cpp:67-122`
- 修改：`mooncake-transfer-engine/tent/tests/transport_selector_test.cpp:310-360`
- 创建：`mooncake-transfer-engine/tent/src/transport/ubmem/CMakeLists.txt`（空占位，后续任务逐步填入源文件）

- [ ] **Step 1: 先补充 `transport_selector_test.cpp` 的 `UBMEM` wire 契约与名称往返测试**
  - 在 `WireValuesRemainStableWithXpuAppended` 中追加 `EXPECT_EQ(static_cast<int>(UBMEM), 19);` 并将 `kNumTransportTypes` 改为 `20`。
  - 新增 `TEST(TransportTypeTest, UbmemWireValueMatchesCApiAndRoundTrips)`，断言 `TRANSPORT_UBMEM == static_cast<int>(UBMEM)`、`c_to_transport_hint(TRANSPORT_UBMEM) == UBMEM`、`transportTypeName(UBMEM) == "ubmem"`、`parseTransportType("ubmem") == UBMEM`。

- [ ] **Step 2: 接入枚举、C ABI 宏、Python 绑定、CMake 开关与 Benchmark**
  - `types.h` 追加 `UBMEM`（在 `MEMFABRIC` 之后、`kNumTransportTypes` 之前），补齐 `transportTypeName()` 与 `parseTransportType()`。
  - `transfer_engine.h` 增加 `#define TRANSPORT_UBMEM (19)`。
  - `pybind.cpp` 增加 `static_assert(static_cast<int>(TransportType::UBMEM) == TRANSPORT_UBMEM, ...)` 与 `.value("UBMEM", TransportType::UBMEM)`。
  - `common.cmake` 增加 `USE_UBMEM`、`USE_UBMEM_MOCK`（校验依赖 `USE_UBMEM`）、可选 `OBMM_INCLUDE_DIR` 探测（找到 `<libobmm.h>` 时设置 `TENT_HAS_OBMM_HEADERS=1`）及 `add_compile_definitions(USE_UBMEM)`。
  - `tent/src/transport/ubmem/CMakeLists.txt` 创建最小占位，`tent/src/transport/CMakeLists.txt` 与 `tent/src/CMakeLists.txt` 注册 `tent_xport_ubmem`。
  - `benchmark/tent_backend.cpp` 的 `transport_map` 与 `getTransportType()` 加入 `"ubmem"`。

- [ ] **Step 3: 容器内配置、编译并运行 `tent_transport_selector_test`**
  - 运行命令：`ctest --test-dir /build/mooncake-transfer-engine/tent/tests -R tent_transport_selector_test --output-on-failure`
  - 预期：`100% tests passed`（包含 `UbmemWireValueMatchesCApiAndRoundTrips`）。

- [ ] **Step 4: 提交 Task 1**
  - `git commit -m "[TENT][UBMEM] Wire TransportType::UBMEM, CMake options, and benchmark mapping"`

---

### Task 2: `obmm_abi.h`、`UbMemParams` 与版本化 JSON 元数据 `metadata.{h,cpp}`

**文件：**
- 创建：`mooncake-transfer-engine/tent/include/tent/transport/ubmem/obmm_abi.h`
- 创建：`mooncake-transfer-engine/tent/include/tent/transport/ubmem/params.h`
- 创建：`mooncake-transfer-engine/tent/include/tent/transport/ubmem/metadata.h`
- 创建：`mooncake-transfer-engine/tent/src/transport/ubmem/metadata.cpp`
- 创建：`mooncake-transfer-engine/tent/tests/ubmem_core_test.cpp`
- 修改：`mooncake-transfer-engine/tent/src/transport/ubmem/CMakeLists.txt`
- 修改：`mooncake-transfer-engine/tent/tests/CMakeLists.txt`

- [ ] **Step 1: 定义 `obmm_abi.h`、`params.h`、`metadata.h` 接口并先写失败单测 `ubmem_core_test.cpp`**
  - 在 `ubmem_core_test.cpp` 中覆盖：
    - `UbMemParams::FromConfig` 默认值断言（`local_cacheable == true`、`remote_cacheable == false`、`export_granularity_bytes == 2 MiB`、`worker_count == 4` 等）；
    - 合法覆写与非法参数拒绝（非 2 的幂粒度、`granularity < 4096`、`worker_count > 128`、负整数、类型错配、`slice_size_bytes < 4096`、`max_pending_tasks == 0`、`max_imported_mappings_per_peer == 0`）；
    - `UbMemBufferMetadata` 与 `UbMemSegmentMetadata` 编码/解码往返；
    - 拒绝损坏 JSON、错误 `schema_version` / `abi_version`、`generation == 0`、`seid_hex`/`deid_hex` 非 32 字符、奇数长度或非法字符 `priv_hex`、超过 `kObmmMaxPrivLen` 的 `priv_hex`、非法 `permission`、`mapping_offset + length > mapped_length` 以及整数溢出。

- [ ] **Step 2: 实现 `obmm_abi.h`、`params.h`、`metadata.h`、`metadata.cpp` 并注册 `tent_ubmem_core_test`**
  - `obmm_abi.h`：包含 `ObmmMemDesc`、`kObmmInvalidMemId = 0`、`kObmmMaxPrivLen = 512`、`kObmmMaxLocalNumaNodes = 16`、默认 flag 常量，以及 `#if defined(TENT_HAS_OBMM_HEADERS) && TENT_HAS_OBMM_HEADERS` 时的 `<libobmm.h>` `static_assert` 校验与权威常量映射。
  - `params.h`：参照 `tent/include/tent/transport/ub/params.h` 实现严格 `FromConfig` 与导出/导入 flag 计算辅助方法 `effectiveExportFlags()` / `effectiveImportFlags()`。
  - `metadata.cpp`：实现 `encodeHex`/`decodeHex`、`encodeSegmentMetadata`/`decodeSegmentMetadata`、`encodeBufferMetadata`/`decodeBufferMetadata` 及 `checkedEnd()` 防溢出校验。

- [ ] **Step 3: 编译并运行 `tent_ubmem_core_test`**
  - 运行命令：`ctest --test-dir /build/mooncake-transfer-engine/tent/tests -R tent_ubmem_core_test --output-on-failure`
  - 预期：全部测试用例 PASS。

- [ ] **Step 4: 提交 Task 2**
  - `git commit -m "[TENT][UBMEM] Add OBMM ABI header, UbMemParams, and JSON metadata codec"`

---

### Task 3: `ObmmAdapter`、`DlopenObmmAdapter`、`UnavailableObmmAdapter` 与 `LoopbackObmmAdapter`

**文件：**
- 创建：`mooncake-transfer-engine/tent/include/tent/transport/ubmem/obmm_adapter.h`
- 创建：`mooncake-transfer-engine/tent/src/transport/ubmem/obmm_adapter.cpp`
- 创建：`mooncake-transfer-engine/tent/tests/ubmem_mock/loopback_obmm_adapter.h`
- 创建：`mooncake-transfer-engine/tent/tests/ubmem_mock/loopback_obmm_adapter.cpp`
- 修改：`mooncake-transfer-engine/tent/src/transport/ubmem/CMakeLists.txt`
- 修改：`mooncake-transfer-engine/tent/tests/ubmem_core_test.cpp`
- 修改：`mooncake-transfer-engine/tent/tests/CMakeLists.txt`

- [ ] **Step 1: 在 `ubmem_core_test.cpp` 中增加 Adapter 行为单测**
  - `UnavailableObmmAdapter`：`available() == false`，各操作返回 `DeviceNotFound`，`shutdown()` 返回 `OK`。
  - `DlopenObmmAdapter`：传入不存在的 `lib_path` 时 `initialize()` 返回 `DeviceNotFound` 且不崩溃。
  - `LoopbackObmmAdapter`：
    - `exportPool` + `mapDevice` + `importMemory` + `mapDevice`（双映射共享同一 POSIX shm，写端写入、读端立即可见）+ `unmapDevice` + `unimportMemory` + `unexportMemory`；
    - `exportUserAddr` 对齐校验（非对齐报错）与对齐块 `importMemory` + `mapDevice` 读写往返；
    - `LoopbackObmmStats` 计数器准确递增。

- [ ] **Step 2: 实现 `obmm_adapter.{h,cpp}` 与 `loopback_obmm_adapter.{h,cpp}`**
  - `DlopenObmmAdapter`：
    - `dlopen(params.lib_path.c_str(), RTLD_LAZY | RTLD_LOCAL)` 解析 `obmm_export`、`obmm_unexport`、`obmm_import`、`obmm_unimport`（必选）与 `obmm_export_useraddr`（可选）；
    - 按 `offsetof(RawObmmMemDesc, priv) + priv_len` 动态构造柔性数组连续内存与 `ObmmMemDesc` 互转；
    - `mapDevice()` 打开 `<dev_path_prefix><mem_id>`（`O_RDWR | (cacheable ? 0 : O_SYNC)`）+ `mmap(PROT_READ | PROT_WRITE, MAP_SHARED)` + `close(fd)`；
    - 可选 `dlopen(params.accel_lib_path)` 加载 `memcpy_nc_mt`；
    - 析构/卸载不主动 `dlclose`。
  - `LoopbackObmmAdapter`：支持 POSIX `shm_open` 池化模拟与进程内 `exportUserAddr` 模拟，受 `USE_UBMEM_MOCK=ON` 与 `MC_TENT_UBMEM_MOCK` 环境变量控制。

- [ ] **Step 3: 编译并运行 `tent_ubmem_core_test`**
  - 预期：包含 Adapter 测试在内全部 PASS。

- [ ] **Step 4: 提交 Task 3**
  - `git commit -m "[TENT][UBMEM] Add ObmmAdapter, DlopenObmmAdapter, and LoopbackObmmAdapter"`

---

### Task 4: `UbMemRemoteCache`（远端映射缓存、epoch TLS 与延迟安全淘汰）

**文件：**
- 创建：`mooncake-transfer-engine/tent/include/tent/transport/ubmem/remote_cache.h`
- 创建：`mooncake-transfer-engine/tent/src/transport/ubmem/remote_cache.cpp`
- 创建：`mooncake-transfer-engine/tent/tests/ubmem_teardown_test.cpp`
- 修改：`mooncake-transfer-engine/tent/src/transport/ubmem/CMakeLists.txt`
- 修改：`mooncake-transfer-engine/tent/tests/CMakeLists.txt`

- [ ] **Step 1: 创建 `ubmem_teardown_test.cpp` 并编写 `FailOnceObmmAdapter` + `UbMemRemoteCache` 单测**
  - 测试 `resolve()`：首次 import+map（验证 `remote_cacheable=false` 透传 `cacheable=false`）、二次命中缓存不再重复 import、子区间 `mapping_offset` 精确计算、`kGlobalReadOnly` 允许 READ / 拒绝 WRITE。
  - 测试失败回滚：`mapDevice` 首次失败时自动调用 `unimportMemory` 回滚，重试后成功。
  - 测试安全退休与防 UAF：保留首次 `resolve()` 返回的 `ResolvedTarget.pin` 时，模拟对端 `raw_attr`（`generation`）更新后再次 `resolve()`，断言新映射导入成功而旧映射**未调用 `unmapDevice`**；释放 `pin` 并触发清扫/quiesce 后，旧映射精确执行 `unmapDevice` + `unimportMemory`。
  - 测试 FIFO 淘汰（超 `max_imported_mappings_per_peer`）与 `unimportMemory` 返回 `EBUSY` 时留入 `failed_unimports_` 后可重试清扫。

- [ ] **Step 2: 实现 `remote_cache.{h,cpp}`**
  - 实现 `ImportedEntry`、`ResolvedTarget`、`UbMemRemoteCache`（`resolve()`、`sweepRetired()`、`clear()`、`activeCount()`、`retiredCount()`、`failedUnimportCount()`）。
  - 使用 `RWSpinlock` + 全局唯一 `instance_id_` + 原子 `relocate_epoch_` 驱动的 `thread_local` 快路径，确保跨实例或 `clear()` 后 TLS 自动失效。

- [ ] **Step 3: 编译并运行 `tent_ubmem_teardown_test`**
  - 运行命令：`ctest --test-dir /build/mooncake-transfer-engine/tent/tests -R tent_ubmem_teardown_test --output-on-failure`
  - 预期：PASS。

- [ ] **Step 4: 提交 Task 4**
  - `git commit -m "[TENT][UBMEM] Implement UbMemRemoteCache with pin-safe deferred retirement"`

---

### Task 5: `UbMemCopyWorkers`（混合同步/异步切片拷贝引擎、写屏障与 `quiesce()`）

**文件：**
- 创建：`mooncake-transfer-engine/tent/include/tent/transport/ubmem/copy_workers.h`
- 创建：`mooncake-transfer-engine/tent/src/transport/ubmem/copy_workers.cpp`
- 修改：`mooncake-transfer-engine/tent/src/transport/ubmem/CMakeLists.txt`
- 修改：`mooncake-transfer-engine/tent/tests/ubmem_core_test.cpp`
- 修改：`mooncake-transfer-engine/tent/tests/ubmem_teardown_test.cpp`

- [ ] **Step 1: 在 `ubmem_core_test.cpp` 与 `ubmem_teardown_test.cpp` 中增加拷贝引擎测试**
  - 同步模式（`worker_count == 0`）与小块快速同步（`length < async_threshold_bytes`）：提交后立即 `COMPLETED`，数据逐字节一致。
  - 异步多线程切片模式（如 4 MiB / 1 MiB 切片、4 worker）：并发读写数据逐字节一致，`transferred_bytes == length`，触发 `notify_progress`。
  - 队列上限（`max_pending_tasks`）背压返回 `TooManyRequests`。
  - Best-effort 取消：挂起或大任务取消后收敛到 `CANCELED` 或 `COMPLETED`，且 `quiesce()` 正常返回。
  - 严格收尾顺序：`quiesce()` 返回时断言 `task->target.pin` 引用计数已归零（`remote_cache` 可立即安全 `unmap`）。
  - 可选 `accelMemcpy` 路径：在 mock adapter 开启 `hasAccelCopy() == true` 时验证 `WRITE`/`READ` 路由到 `accelMemcpy`。

- [ ] **Step 2: 实现 `copy_workers.{h,cpp}`**
  - 实现 `UbMemTask`（原子 `status`、`transferred_bytes`、`remaining_slices`、`canceled_slices`、`canceled`、`failed`，持有 `ResolvedTarget target` 与 `notify_progress`）、写后内存屏障 `writeMemoryBarrier()`（AArch64 `dsb st`，其余 `std::atomic_thread_fence(seq_cst)`）、3 级优先级队列与 `quiesce()` / `stop()` 排空逻辑。
  - 严格按 `pin.reset()` -> `status.store()` -> `notify_progress()` -> 递减 `pending_tasks_` / `inflight_slices_` -> 唤醒 `quiesce_cv_` 顺序收尾。

- [ ] **Step 3: 编译并运行 `tent_ubmem_core_test` 与 `tent_ubmem_teardown_test`**
  - 预期：全部 PASS。

- [ ] **Step 4: 提交 Task 5**
  - `git commit -m "[TENT][UBMEM] Implement UbMemCopyWorkers with sync/async hybrid copy and quiesce"`

---

### Task 6: `UbMemTransport` 完整实现与 TENT 运行时集成

**文件：**
- 创建：`mooncake-transfer-engine/tent/include/tent/transport/ubmem/ubmem_transport.h`
- 创建：`mooncake-transfer-engine/tent/src/transport/ubmem/ubmem_transport.cpp`
- 修改：`mooncake-transfer-engine/tent/src/transport/ubmem/CMakeLists.txt`
- 修改：`mooncake-transfer-engine/tent/src/runtime/transport_loader.cpp`
- 修改：`mooncake-transfer-engine/tent/src/runtime/transfer_engine_impl.cpp`
- 修改：`mooncake-transfer-engine/tent/src/runtime/transport_selector.cpp`
- 修改：`mooncake-transfer-engine/tent/tests/ubmem_teardown_test.cpp`

- [ ] **Step 1: 在 `ubmem_teardown_test.cpp` 中增加 `UbMemTransport` 生命周期与故障注入测试**
  - `allocateLocalMemory` 2 MiB 向上对齐、指定 `cpu:0` NUMA 分配、`mapDevice` 失败自动回滚 `unexportMemory`。
  - `freeLocalMemory` 拒绝释放仍被发布的块；反注册后成功释放；`unexportMemory` 首次失败时记录到 `failed_unexports_` 并在 `quiesce()`/`uninstall()` 重试成功。
  - `addMemoryBuffer`：
    - `kLocalReadWrite` 直接返回 `OK` 且不发布 `UBMEM`；
    - 托管块整块与子区间发布（验证 `mapping_offset`）；
    - 外部对齐块走 `exportUserAddr`，非对齐块在 `UNSPEC` 静默跳过、在 `UBMEM` 返回 `InvalidArgument`；
    - 非 host 位置在 `UNSPEC` 静默跳过、在 `UBMEM` 返回 `InvalidArgument`；
    - 批量注册第 2 个失败时自动回滚第 1 个。
  - `removeMemoryBuffer`：`unexportMemory` 首次失败保留状态供重试，二次成功。
  - All-or-nothing `submitTransferTasks`：批量中第 2 条请求目标非法时返回错误且第 1 条未执行拷贝、`SubBatch::size()` 为 0。

- [ ] **Step 2: 实现 `ubmem_transport.{h,cpp}` 并完成 TENT 运行时接线**
  - `UbMemTransport` 构造接受可选注入 `std::shared_ptr<ubmem::ObmmAdapter> adapter = nullptr`（默认 `createDefaultObmmAdapter()`）。
  - `install()` 解析 `UbMemParams`、初始化 `adapter_`、`remote_cache_`、`copy_workers_`，设 `caps.dram_to_dram = true`，向本地 `SegmentDesc` 发布 `MemorySegmentDesc::transport_attrs[(int)UBMEM]`。
  - `transport_loader.cpp` 在 `#ifdef USE_UBMEM` 下检查 `transports/ubmem/enable` 加载 `UbMemTransport`。
  - `transfer_engine_impl.cpp` 更新 `allocateLocalMemory()`（两重载）、`getSupportedTransports()`、`planTransport()` 与 `findStagingPolicy()`；`transport_selector.cpp` 更新 `host_staging` 候选集。

- [ ] **Step 3: 编译并运行 `tent_transport_selector_test`、`tent_ubmem_core_test`、`tent_ubmem_teardown_test`**
  - 预期：全部 PASS。

- [ ] **Step 4: 提交 Task 6**
  - `git commit -m "[TENT][UBMEM] Implement UbMemTransport and integrate into TENT runtime"`

---

### Task 7: 双引擎端到端测试（`tent_ubmem_loopback_engine_test`）与 `tebench` 冒烟验证

**文件：**
- 创建：`mooncake-transfer-engine/tent/tests/ubmem_loopback_engine_test.cpp`
- 修改：`mooncake-transfer-engine/tent/tests/CMakeLists.txt`

- [ ] **Step 1: 编写 `ubmem_loopback_engine_test.cpp` 并注册到 `tent/tests/CMakeLists.txt`**
  - 覆盖 6 个端到端场景（双 `tent::TransferEngine` 实例 + P2P handshake + `MC_TENT_UBMEM_MOCK=1`）：
    1. `ManagedPoolSyncAndAsyncWriteRead`：托管 `allocateLocalMemory` + `registerLocalMemory`，分别跑小块同步（4 KiB）和大块异步切片（4 MiB，1 MiB slice）的 `WRITE` 与 `READ`，逐字节校验并断言 `LoopbackObmmStats`（`export_pool_calls >= 1`、`import_calls >= 1`、`map_calls >= 2`）。
    2. `ManagedPoolSubrangeTransfer`：在 4 MiB 托管块内偏移 1 MiB 注册 2 MiB 子区间并读写校验。
    3. `ExternalUserAddrAlignedTransfer`：外部 `mmap` 2 MiB 对齐缓冲区走 `obmm_export_useraddr` 注册并完成 `WRITE`/`READ` 校验（断言 `export_useraddr_calls >= 1`）。
    4. `UnalignedExternalBufferBehavior`：非对齐外部缓冲区在 `UNSPEC` 下不报错但不走 `ubmem`；显式 `MemoryOptions::type = UBMEM` 返回错误。
    5. `GlobalReadOnlyRejectsWriteAllowsRead`：远端注册 `kGlobalReadOnly`，断言 `READ` 成功、`WRITE` 失败。
    6. `PolicyHintAndFailoverToTcp`：同时启用 `ubmem` 与 `tcp`：带 `transport_hint = UBMEM` 走 `ubmem`；当远端只有非对齐普通内存（仅注册 `tcp`）时请求自动路由/failover 到 `tcp` 成功。

- [ ] **Step 2: 编译并运行全部 UBMEM 及相关回归测试**
  - 运行命令：
    ```bash
    ctest --test-dir /build/mooncake-transfer-engine/tent/tests \
      -R "tent_transport_selector_test|tent_ubmem_core_test|tent_ubmem_teardown_test|tent_ubmem_loopback_engine_test" \
      --output-on-failure
    ```
  - 预期：4 个测试套件全部 PASS，无泄漏/超时。

- [ ] **Step 3: 编译 `tebench` 并执行 `ubmem` 冒烟传输校验**
  - 编译 `tebench` 目标；
  - 在同一容器内启动 `MC_TENT_UBMEM_MOCK=1` 的 `tebench --backend=tent --xport_type=ubmem` target 与 initiator 完成实际数据写入与校验（使用 `--shm-size=1g` 挂载 `/dev/shm`）。

- [ ] **Step 4: 提交 Task 7 与最终代码审查 / `git diff` 检查**
  - 检查 `git status`（确认 `master/` 未被改动，`feat-tent-ubmem` 干净整洁，仅包含预期变更）。
  - `git commit -m "[TENT][UBMEM] Add dual-engine loopback E2E tests for ubmem transport"`
