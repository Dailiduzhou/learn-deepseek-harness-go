# 08 · System prompt

## 为什么要这样的设计

每次发给模型的请求由三部分组成：静态系统指令（`system`）、可用工具清单（`tools`）和动态运行态信息（如当前时间、工作目录等）。

如果把不断变化的动态状态直接拼进 `system` prompt，会导致每一步的 system 前缀字节不一致，直接击穿模型的 Prompt Prefix Cache；而且动态状态的变化不会留在对话日志里，事后重放也无法知道某一步当时看到了什么时间或目录。

因此，System prompt 将静态段落与动态上下文彻底拆分：静态段落与模板变量只拼入保持字节稳定的 `system`，动态运行态通过 `context` provider 组装为快照，并以带 `kind: "runtime-context"` 标记的 `user/message` 写入 log，且仅在内容相对日志里上一条快照发生变化时才重新发送。

## 核心机制

- **四类可撤销 Provider 与确定性排序**（`system_prompt.go`）：`SystemPrompt` 维护四类注册表，所有注册均返回幂等撤销函数（`sync.OnceFunc`）：
  1. `Section` / `SectionFunc`：静态系统文本，按 `(order, seq)` 稳定排序后以 `"\n\n"` 拼接（同 `order` 按注册顺序决胜）；
  2. `Context`：动态运行态 provider，按 `(order, seq)` 排序后以 `"\n"` 拼接成 `RuntimeContext`，绝不进入 `System`；
  3. `Variable`：模板变量表，渲染 `{{name}}` 时严格校验，未注册或值为 `nil` 直接返回 `ErrPromptVariableUnset` 拒绝发包；
  4. `Tools`：工具 schema provider 列表，`SystemPromptPlugin` 默认挂入内置身份段落（`order: -100`）和 `ToolScope.Schemas()` 桥接器。
- **基于日志的快照去重**（`system_prompt.go`、`agent_loop.go`）：`LatestSnapshot(session)` 直接反向扫描 `session.Log()` 查找最后一条 `kind == "runtime-context"` 的 `user/message`，不维护额外缓存状态。`Agent.step()` 在认领 inbox 后立即调用 `prompt.Assemble(...)`：若插值报错直接中止且不写 `request/header`；若 `RuntimeContext` 非空且不同于 `LatestSnapshot`，则追加一条快照消息，随后再调用 `DeriveToolMessages()` 组装完整请求并将 `system` 记入 `request/header`。

```text
step/start ──► Claim(inbox) ──► SystemPrompt.Assemble(Tools)
                                    │
         ┌──────────────────────────┼──────────────────────────┐
         ▼                          ▼                          ▼
     System (静态稳定)          Tools (桥接作用域)       RuntimeContext (动态)
         │                          │                          │
         │                          │              与 LatestSnapshot 不同?
         │                          │                ├─ 是 ─► 追加 user/message(runtime-context)
         │                          │                └─ 否 ─► 跳过（零开销去重）
         └──────────────────────────┴──────────────────────────┘
                                    ▼
                   DeriveToolMessages() ──► request/header ──► Model
```

## 改了什么

相比 `07-inbox`：

- `kernel.go`、`session_log.go`、`standin.go`、`tools.go`、`scheduler.go`、`inbox.go`、既有全部测试及 `cmd/demo` 均未改动。
- 修改 `message.go`：在 `ModelRequest` 上新增 `System string`。
- 新增 `system_prompt.go`：实现 `SystemPrompt`（`Section` / `SectionFunc` / `Context` / `Variable` / `Tools` / `Assemble`）、`IsSnapshot`、`LatestSnapshot` 与 `SystemPromptPlugin`（注册 `SystemPromptKey`）。
- 修改 `agent_loop.go`：新增 `WithSystemPrompt` 选项，在 `step()` 中接入每步组装、快照去重写入与 `request/header` 记录。
- 新增 `system_prompt_test.go`：验证三产物组装、动态时钟变化时 system 字节稳定且快照重发、无变化去重、严格模板插值报错不落 `request/header`、可逆卸载及并发安全。

验证命令：`go test -race -v ./...`
