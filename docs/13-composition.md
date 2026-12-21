# 13 · Composition

## 为什么要这样的设计

前面 12 章把所有子系统都建成了独立可撤销的 plugin，但启动时仍需手工按依赖顺序一行行调用 `ctx.Plugin(...)`。在真实部署里，同一套 harness 需要根据不同模式（基础配置、profile 覆盖、用户自定义）开关子系统或替换配置。

如果上层 patch 采用“深层合并（deep merge）”来覆盖下层配置，当基础层字段变更或删减时，旧键会悄悄穿透到最终配置里，导致无法只看最后一层就确定该行到底生效了什么配置；如果靠数组行序决定加载先后，则任意补丁层插入或重排都会破坏启动依赖。

因此 Composition 将整个运行态表达为一份扁平纯数据列表：补丁层从空表起依序叠加，同名 ID 的 patch **整体替换整份 `Config`（绝不深层合并）**，`Disabled: true` 直接移除该行；装载阶段完全由服务就绪状态驱动（与行顺序无关），收敛后若仍有未激活行则显式审计报错并回滚。

## 核心机制

- **三动词补丁叠加 `ApplyLayers`**（`composition.go`）：在空 `[]EntryRow` 上依次应用多层 `[]EntryPatch`，按 `ID` 裁决：
  1. **新增**：未知 `ID` 且未禁用时必须指明插件名 `Name`（否则返回 `ErrUnknownPatchID`），插入新行；
  2. **整体替换**：已知 `ID` 且未禁用时，用新 `Config` 整体覆盖原配置，确保任何一行的最终配置只需阅读最后修改它的那一层；
  3. **禁用**：`Disabled: true` 将该行从列表移除（一行数据即可卸载整个子系统，如关闭 `skills`）。
- **服务就绪驱动装载与审计回滚 `MountEntries`**（`composition.go`）：
  - `RequireService[T](key)` 将泛型 `ServiceKey[T]` 包装为具名依赖检查 `ServiceRequirement`；
  - 每轮扫描所有待挂载行，只要某行声明的 `Requires` 全部在 `ctx` 上就绪即挂载，因此把 `MiniBase()` 彻底逆序也能完全一致地启动；
  - 若整轮无新行就绪但仍有待挂载行，立即返回 `ErrRowsNeverActivated` 并逐一列出每行等待的缺失服务（例如 `'agent' waits on sessions; 'job-tools' waits on owner`），同时通过 `defer` 逆序 `Dispose()` 本次调用已挂载的所有 `Fiber`，避免半启动泄漏。
- **16 行数据启动完整 Harness**（`composition.go`）：`DefaultPlugins()` 映射全部 16 个内置插件工厂，`MiniBase()` 以 16 条纯数据行描述整套系统，`Boot(layers...)` 一键完成补丁叠加与服务装配。

```text
[] (空表) ──► MiniBase (16 行) ──► Profile Patch (整块替换 model / 禁用子系统)
                                           │
                                           ▼ ApplyLayers()
                                     扁平 []EntryRow
                                           │
                                           ▼ MountEntries()（多轮按 ServiceRequirement 就绪挂载）
                         全部就绪 ─► 返回 map[id]*Fiber
                         仍有阻塞 ─► 审计报告缺失服务 + 逆序 Dispose 回滚
```

## 改了什么

相比 `12-subagent`：

- 既有所有源文件、测试文件及 `cmd/demo` 均未改动。
- 新增 `composition.go`：实现 `EntryPatch`、`EntryRow`、`ApplyLayers`、`ServiceRequirement`、`RequireService[T]`、`PluginFactory`、`MountEntries`、`DefaultPlugins`、`MiniBase`、`Boot` 及 `PrimaryAgentKey` / `OwnerKey`。
- 新增 `composition_test.go`：覆盖三动词补丁叠加、整块配置替换不泄漏基线键、16 行数据完整启动并跑通沙箱 shell、逆序行表无序启动、单行禁用卸载整个子系统、未激活审计精确点名缺失服务、未知插件拦截与失败挂载自动回滚。

验证命令：`go test -race -v ./...`
