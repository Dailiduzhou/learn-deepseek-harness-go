# 10 · Capability seams

## 为什么要这样的设计

Harness 与外部世界打交道的一切能力（文件系统 `fs`、命令执行 `shell`、沙箱 `sandbox`、模型调用 `llm`）都不应直接写死在工具或核心循环里。如果工具直接操作本地磁盘或绑定某家 SDK，换一套实现（例如测试时的内存文件系统、接入沙箱、或热切换模型后端）就会波及工具 schema 甚至整个 agent loop。

但也不是所有能力都要死板地拆成“定义 + 提供者 + 模型工具”三件套。本章通过四个能力展示角色分离的边界与例外：
- **`fs` / `shell`**：标准三元分离（Definition 接口、Provider 实现插件、Consumer 工具插件）；消费者只依赖接口键，更换后端不改变模型看到的 schema。
- **`sandbox`**：消费者不是模型而是其他 provider（例如带沙箱的 shell），因此不提供独立工具，只提供 fail-closed 的 `Confine` 动词。
- **`llm`**：消费者就是 agent loop 本身，因此将 Definition 与 Consumer 折叠进一个 `LLMRuntime` 服务，支持按名称多实例注册与调用期延迟绑定。

## 核心机制

- **独占服务键与泛型挂载**（`capabilities.go`）：`FileSystemKey`、`ShellKey`、`SandboxKey`、`LLMKey` 使用 `01-kernel` 的泛型 `ServiceKey[T]`；`ProvidePlugin[T](key, impl)` 复用了 `Provide` 的防重机制，重复挂载独占能力在挂载期立即返回 `ErrServiceAlreadyProvided` 报错。
- **四个能力边界**（`capabilities.go`）：
  1. **`fs`**：`FileSystem` 接口（`Read` / `Write`）与线程安全的 `MemoryFileSystem`；
  2. **`shell`**：`ShellExecutor` 接口（`Run(ctx, argv)`）、确定性回显替身 `EchoShellExecutor` 以及支持引号与转义的 `SplitCommandLine`；
  3. **`sandbox`**：`SandboxProvider` 接口（`Confine(argv, policy)`）、`ArgvRewriteSandbox`（未知策略直接返回 `ErrUnknownSandboxPolicy`，绝不无围栏放行）以及组合提供者 `SandboxedShellExecutor`；
  4. **`llm`**：`LLMRuntime` 与 `LLMPlugin`，支持按名称注册多个 `Model` 适配器并返回幂等撤销函数；`llm.Model(name)` 返回调用期动态解析的 `Model`，热替换适配器无需修改已运行的 `Agent`。
- **消费者工具插件 `CapabilityToolsPlugin`**（`capabilities.go`）：注册 `read`（并发安全）、`write`、`shell` 三个工具并挂入 `ctx.Effect` 实现可逆卸载。每个工具都在执行期通过 `Use(ctx, key)` 解析底层 provider——若尚未挂载，错误经第 05 章管线优雅降级为普通 `IsError: true` 结果，不撕裂对话日志。

```text
Model 工具层 (Consumer)         能力接口 (Definition)          后端实现 (Provider)
  read / write ──────────────► FileSystemKey ("fs") ◄──────── MemoryFileSystem
  shell ─────────────────────► ShellKey ("shell")   ◄──────── SandboxedShellExecutor
                                                                └─► SandboxKey ("sandbox") ◄── ArgvRewriteSandbox
AgentLoop (内置 Consumer) ───► LLMKey ("llm")       ◄──────── LLMRuntime (多适配器按名延迟绑定)
```

## 改了什么

相比 `09-skills`：

- 既有所有源文件、测试文件与 `cmd/demo` 均未改动。
- 新增 `capabilities.go`：实现 `ProvidePlugin`、`FileSystem` / `MemoryFileSystem`、`ShellExecutor` / `EchoShellExecutor` / `SplitCommandLine`、`SandboxProvider` / `ArgvRewriteSandbox` / `SandboxedShellExecutor`、`LLMRuntime` / `LLMPlugin` 与 `CapabilityToolsPlugin`。
- 新增 `capabilities_test.go`：覆盖无感切换 `fs` 后端且 schema/system 字节不变、独占 seam 重复挂载报错、沙箱通过 shell 重写 argv、未知策略 fail-closed、缺省 provider 降级为正常错误结果、多 LLM 适配器调用期热切换及并发安全。

验证命令：`go test -race -v ./...`
