# 05 · Tools

## 为什么要这样的设计

引入工具调用后，一次 turn 不再只跑一个 step：模型先产出 `tool_calls`，系统执行工具并将结果写回 log，再开启下一个 step 让模型基于结果继续回答。

如果工具权限被拒、参数校验失败、工具不存在或执行体抛错/panic 时直接把异常抛穿 loop，对话日志就会出现“模型发出了 tool_call 却没有对应 tool/result”的断链，既破坏下一次请求的消息结构，也让日志重放失效。

因此，无论成功、拒绝还是崩溃，每一次工具调用都必须经过同一条固定管线并产出一条标准化的 `tool/result` 写入 surface；同时每个 agent 通过分层作用域（`ToolScope`）看到各自专属的工具视图，且一切注册均返回可撤销函数，与 kernel 生命周期保持一致。

## 核心机制

- **分层注册表与作用域隔离**（`tools.go`）：`ToolRegistry` 维护全局层（`scope == ""`）和按 `scope` 划分的局部层；`ToolScope` 在解析工具时先查局部层实现遮蔽（shadowing），再对所有适用该作用域的 `Restrict` 名单取交集（intersection）。`Register`、`Restrict`、`Pre`、`Guard`、`Post` 全部返回幂等的撤销函数，可直接交给 `ctx.Effect`。
- **五阶段固定执行管线**（`tools.go`）：`Execute` 先在读锁下对目标工具与钩子做快照再释放锁执行，保证回调安全无死锁，并依次经过：
  1. **可见性查找**：找不到或被限制则产出 `unknown tool` 错误结果；
  2. **`pre` 投票**：按 `allow < ask < deny` 单调收紧，绝不放宽；
  3. **`ask` 审批闸门**：无审批器（`asker == nil`）或拒绝时按 fail-closed 拦截；
  4. **`guard` 只拒绝检查**：任一 guard 返回非空理由即拦截；
  5. **参数校验 + `execute` 执行 + `post` 审查**：严格校验缺失/多余参数、深拷贝入参防止调用方被改写、通过 `recover` 将工具体 panic 转为 `IsError: true` 结果；所有出口最终都经过 `post` 钩子审查（可用于脱敏或改写）。
- **多步 Agent Loop 与消息扩展**（`message.go`、`session_log.go`、`agent_loop.go`）：
  - 保留 `Message` 的可比较性，新增 `ToolCall`、`ToolSchema`、`ToolMessage`（嵌入 `Message` 并携带 `ToolCalls` 与 `CallID`）及 `Session.DeriveToolMessages()`。
  - `Agent` 通过可选参数 `WithTools(scope)` 挂载作用域；当回复包含 `ToolCalls` 时，追加只进 log 的 `tool/call` 与进入 surface 的 `tool/result`，以 `reason: nil` 结束当前 step 并自动进入下一轮 step。

```text
call ──► 查找(Scope 遮蔽 + Restrict 交集)
           ├── 未找到 ──────────────────────────────┐
           ▼                                        │
         pre 投票 (allow < ask < deny)              │
           ├── deny ────────────────────────────────┤
           ├── ask ─► asker? ──(否/无)──────────────┤
           ▼                                        │
         guard 检查 ──(拒绝理由)────────────────────┤
           ▼                                        │
         参数校验 & 执行 (含 panic 捕获)            │
           ▼                                        ▼
         post 审查 ◄─────────────────── 统一出口 ToolResult{IsError, Content}
```

## 改了什么

相比 `04-agent-loop`：

- `kernel.go`、既有全部测试文件及 `cmd/demo` 均未改动且保持通过。
- 修改 `message.go`、`standin.go`、`session_log.go`：新增 `ToolCall`、`ToolSchema`、`ToolMessage`、`ScriptedResponse`、`NewScriptedModelWithResponses` 与 `DeriveToolMessages()`。
- 新增 `tools.go`：实现 `ToolRegistry`、`ToolScope`、`ToolDefinition`、`ToolResult`、五阶段执行管线与 `ToolsPlugin`（注册 `ToolsKey`）。
- 修改 `agent_loop.go`：新增 `EventToolCall`、`AgentOption` / `WithTools`，在 `step()` 中接入工具 schema、记录 `tool/call` 与 `tool/result` 并支持多 step 循环。
- 新增 `tools_test.go`：覆盖两步工具 turn、四类失败统一转结果、投票单调收紧与审批门、post 审查、作用域遮蔽与限制交集、插件可逆卸载、panic 捕获与并发注册安全。

验证命令：`go test -race -v ./...`
