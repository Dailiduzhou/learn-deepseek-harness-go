# 12 · Subagent

## 为什么要这样的设计

委派子任务需要为子任务提供独立的 session log、工具作用域与上下文窗口，同时只向父级交回一个最终答复。最直觉的写法是让 `Subagent` 继承或包装 `Agent` 类。

但并非所有子代理后端都是同进程里的一个 `Agent`——真实系统里，子代理可能是外部子进程、远端服务或其他 harness，甚至只是一个纯函数。如果契约绑定了 `Agent` 的内部结构，所有非进程内实现都会被迫伪造一套 `Agent` 外壳。

因此子代理抽象不绑定实现，只定义“按名称启动一个 `SubagentRun`”的注册表契约；更关键的是，`SubagentRun` 与第 11 章的 `JobRun` 三元组完全同构，使前台委派可直接等待结果，后台委派可零改造直接交给 `JobRegistry` 复用围栏、结算与唤醒通知。

## 核心机制

- **具名委派注册表与统一 Run 契约**（`subagent.go`）：`SubagentRun` 直接作为 `JobRun` 的类型别名（`Cancel`、`Done`、`ReadOutput` 三元组）；`SubagentRuntime`（注册为 `SubagentsKey`）按名称管理 `SubagentProvider`，支持重复名拦截（`ErrSubagentProviderExists`）与幂等撤销；`Start(name, task)` 仅解析名称并分配 `sub-N` ID，从不窥探后端实现。
- **进程内实现 `InProcessSubagentProvider`**（`subagent.go`）：只是众多 provider 之一，而非契约本身。它通过既有服务为子任务建立独立的 `Session`、`Agent` 与 `ToolScope`，在独立 goroutine（附带独立 `context` 与 panic 捕获）中驱动一轮 `child.Send`，`ReadOutput()` 直接反向读取子会话 log 的最后一条非空 `assistant/message`，子日志全程与父日志完全隔离。
- **单工具双模式 `SubagentToolsPlugin`**（`subagent.go`）：向 `owner.ID` 作用域挂载可逆的 `subagent` 工具：
  - **`foreground`**：启动后在工具体内阻塞等待 `Done()`，成功则返回 `ReadOutput()`，失败则返回错误由第 05 章管线转为正常 `IsError: true` 结果；
  - **`background`**：按需查找 `JobsKey`（未挂载时直接报错且绝不启动半成品子会话），随后把 `subagents.Start` 原样交由 `jobs.Start("subagent", ...)` 作为 `wakeup` 任务运行，第 11 章的 `job_output` / `job_kill` / `job_list` 无需一行新代码即可直接管理子代理任务。

```text
subagent(provider, task, mode)
   ├── foreground ──► SubagentRuntime.Start() ──► 等待 Done() ──► 返回 ReadOutput()
   └── background ──► 检查 JobsKey ──► JobRegistry.Start("subagent", Start)
                                          └─► 复用第 11 章围栏 / 先胜结算 / 唤醒通知
```

## 改了什么

相比 `11-jobs`：

- 既有所有源文件、测试文件及 `cmd/demo` 均未改动。
- 新增 `subagent.go`：实现 `SubagentMode`、`SubagentRequest`、`SubagentRun`（`= JobRun`）、`SubagentProvider`、`SubagentRuntime`、`SubagentPlugin`、`InProcessSubagentProvider` 与 `SubagentToolsPlugin`。
- 新增 `subagent_test.go`：覆盖前台委派与子日志隔离、非 Agent 纯函数 provider 共存、未知 provider 走正常错误结果、后台委派无缝接入 `JobRegistry` 与 `job_output`/`job_list`、缺少 `JobsKey` 时拒绝且不漏建子会话、子代理报错/panic 优雅收尾、重复名与可逆卸载及并发安全。

验证命令：`go test -race -v ./...`
