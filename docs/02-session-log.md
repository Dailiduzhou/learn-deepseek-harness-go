# 02 · Session log

## 为什么要这样的设计

一次 agent turn 产生的不仅是对话消息，还包括流式输出的 `assistant/chunk`、工具结果、turn 边界标记和请求头。

这些数据要同时服务三种需求：调用模型只需要干净的对话历史；持久化与审计需要保留每一条原始事件；后续的 compaction 需要在不破坏历史索引的前提下缩短模型可见内容。如果直接维护一份可变的 `[]Message` 列表，这三种需求会互相冲突——保留 chunk 会污染模型上下文，删掉 chunk 则无法重放流式过程，原地改写列表还会破坏回溯能力。

因此，Session 将“发生过的事实”与“模型看到的视图”彻底分离：底层是只追加、不可变的事件日志（log），模型历史不单独保存，而是每次按需从 surface 索引投影推导。

## 核心机制

- **只追加的 `log` 与不可变快照**（`session_log.go`）：`Session` 维护只增不减的 `[]SessionEvent`，事件的 `Seq` 恒等于其在日志中的下标。`Append` 在写入边界做 JSON 序列化/反序列化校验与深拷贝（拦截 `NaN`、函数等非法数据），`Log()` / `Event()` / `Append()` 均返回独立克隆，保证调用方事后修改 map 不会污染历史。
- **有序 `surface` 与 `DeriveMessages()`**（`session_log.go`）：`surface` 记录可投影为模型消息的事件下标，目前仅包含 `user/message`、`assistant/message`、`tool/result` 三种类型；`assistant/chunk` 等只入 log 不入 surface。每次调用 `DeriveMessages()` 按当前 `surface` 实时生成 `[]Message`。
- **事件派发与 `SessionLogPlugin`**（`session_log.go`）：`SessionStore` 作为 `SessionsKey` 服务挂载到 `01-kernel`；每次成功追加后，在释放锁的情况下按严格 `Seq` 顺序向总线发出 `session/event` 事件，使持久化或观测逻辑可以以 plugin 形式接入。

```text
Append(eventType, payload) ──► JSON 校验 + 深拷贝 ──► log[seq]
                                                        │
                        属于 surfaceRoles? ──► surface.append(seq)
                                                        │
                                          Emit("session/event", ...)

DeriveMessages() ──► 遍历 surface ──► log[seq] ──► Message{Role, Content}
```

## 改了什么

相比 `01-kernel`：

- `message.go`、`standin.go`、`kernel.go` 及对应测试保持不变。
- 新增 `session_log.go`：实现 `SessionEvent`、`Session`（`Append`、`DeriveMessages`、`Log`、`Surface`）、`SessionStore` 与 `SessionLogPlugin`（注册 `SessionsKey`）。
- 新增 `session_log_test.go`：验证插件挂载卸载、流式事件入 log 与 surface 过滤、不可变快照隔离、非 JSON payload 拒绝、事件总线有序投递、重复 session ID 拦截及并发安全。

验证命令：`go test -race -v ./...`
