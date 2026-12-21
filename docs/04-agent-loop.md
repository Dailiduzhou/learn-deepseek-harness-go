# 04 · Agent loop

## 为什么要这样的设计

第 00 到 03 章已经具备模型接口、插件内核与可压缩的 session log，但还缺少主动推进对话的驱动器。如果 agent loop 自己在内存里再维护一份 `messages` 切片，就会形成第二个真相来源：compaction 更新 `surface` 后缓存不会自动同步，程序崩溃重启后也必须额外重建这份内存列表，很难保证与历史严格一致。

因此 agent loop 自身不保存任何持久对话状态，log 是唯一的持久真相来源。每次 step 都现从 session log 推导消息、记录本次请求摘要，并将模型输出与 turn/step 边界全部写回 log。

## 核心机制

- **`Agent.Send()` 与 turn/step 状态机**（`agent_loop.go`）：`Agent` 只持有 `session`、`model` 和非持久的 `status`（`idle` / `running`）。`Send` 在运行中拒绝并发重入（返回 `ErrAgentBusy`，不污染 log）；进入 turn 后先追加 `user/message` 与 `turn/start`，再循环执行 `step()` 直到返回非空结束原因，最后写入 `turn/end`。
- **每步现推导历史与边界事件**（`agent_loop.go`）：`step()` 先写入 `step/start`，立即调用 `session.DeriveMessages()` 获取最新投影并记下 `request/header`（包含发送的消息数），再通过 `Model` seam 流式接收并追加 `assistant/chunk` 与 `assistant/message`，最后写入 `step/end`。
  - **跨 compaction 自动生效**：两个 turn 之间做完 `ReplaceSurfaceOp` 后，下个 step 推导出的消息数自然减少，无需通知 loop。
  - **崩溃不污染历史**：模型流中途报错时只留下只进 log 的 `step/start` / `request/header` / 孤立 `assistant/chunk`，下次 `DeriveMessages()` 依然干净。
  - **无状态恢复**：把 log 重放到新 `Session` 并新建 `Agent`，后续行为与原实例完全一致。
- **`AgentRegistry` 与在线演示**（`agent_loop.go`、`cmd/demo/main.go`）：`AgentLoopPlugin` 通过 `AgentsKey` 注册到 kernel；`cmd/demo` 使用纯标准库 `net/http` 对接 DeepSeek / OpenAI / Anthropic 的 SSE 流式接口，未配置密钥时自动跳过。

```text
Send(ctx, "and now?")
  │  user/message       {"content": "and now?"}
  │  turn/start
  ├─ step ─────────────────────────────────────────────
  │  step/start
  │  DeriveMessages()              ◄── 每次现从 log 推导
  │  request/header     {"messages": 3}
  │  assistant/chunk...            ◄── 通过 Model seam 流式写入
  │  assistant/message  {"content": "Now this."}
  │  step/end           {"reason": "completed"}
  ├─ reason 非空 ► 退出循环
  │  turn/end
```

## 改了什么

相比 `03-compaction`：

- `message.go`、`standin.go`、`kernel.go`、`session_log.go` 及已有测试保持不变。
- 新增 `agent_loop.go`：实现 `Agent`（`Send`、`step`、`Status`、`SetModel`）、`AgentRegistry`、`AgentsKey` 与 `AgentLoopPlugin`。
- 新增 `agent_loop_test.go`：验证单 turn 完整事件序列、跨 compaction 重推导（header 计数 `1 → 3 → 2`）、日志重放恢复、step 中途失败不污染历史、运行中重入拦截与并发安全。
- 新增 `cmd/demo/main.go`、`cmd/demo/main_test.go` 与 `.env.example`：纯标准库流式在线演示及离线 SSE 适配测试。

验证命令：`go test -race -v ./...`
