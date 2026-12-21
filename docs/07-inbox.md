# 07 · Inbox

## 为什么要这样的设计

第 04 章在 turn 运行期间收到新的 `Send` 会直接返回 `ErrAgentBusy`，因为两个 turn 交错写同一份 log 会破坏上下文顺序。而第 06 章引入并行工具后，worker 协程也不能直接写 session log（单写者规则），同时运行中的步骤已经推导完本次请求，中途强行插入 `user/message` 会让日志声称模型看到了它实际未收到的文本。

但真实场景里，外部用户和工具执行过程中经常需要在运行期间输入新信息，而且这些输入存在两种完全不同的语义：
- **`next-turn`**：一条需要独立开启新 turn 的后续提问（不应和当前 turn 或其它排队的提问合并）；
- **`next-step`**：补充给当前正在进行中的工作的纠偏或上下文，应在最近一个 step 边界立刻进入。

因此引入收件箱（Inbox）：任何时候的输入都只“路由入队、不直接写 log”，由主循环仅在 step 边界统一认领并落盘。

## 核心机制

- **`Inbox` 双队列与边界认领**（`inbox.go`）：`Inbox` 线程安全地维护 `InboxTargetNextTurn`（`"next-turn"`）与 `InboxTargetNextStep`（`"next-step"`）两个有序队列。`Insert` 校验目标并深拷贝 payload；`Claim(target)` 始终先取出全部待处理的 `next-step` 消息，仅当 `target == InboxTargetNextTurn`（即开启新 turn 的首个 step 边界）时，才再从 `next-turn` 队列头部最多取出一条排队提问（保证多个排队提问绝不合并进同一轮，且停放的 `next-step` 上下文排在提问之前）。
- **单一入口与三种路由预设**（`agent_loop.go`）：`Agent` 提供 `SendTo(ctx, text, target, wakeup)` 及三个便捷预设：
  - `Followup`（等价 `Send`）：`target = next-turn, wakeup = true`，排队开启独立 turn；
  - `Steer`：`target = next-step, wakeup = true`，纠偏当前 turn 的下一步（若已空闲则唤醒）；
  - `Inject`：`target = next-step, wakeup = false`，静默停放上下文，不唤醒循环、不立即写 log。
- **Drain / Turn / Step 状态机与取消清空**（`agent_loop.go`）：
  - `step()` 在 `step/start` 后、`DeriveToolMessages()` 前调用 `inbox.Claim(target)` 将认领的消息写为 `user/message`；
  - `turn()` 在 step 结束前复查 `inbox.Has(InboxTargetNextStep)`：即使本步无工具调用而以 `"completed"` 结束，只要存在新鲜的 steering 输入，本轮 turn 也会继续跑下一步；
  - `drain()` 在同一把锁下检查是否仍有排队 `next-turn`（或 `turn/end` 期间到达的 `stepWake`），否则原子切回 `idle`，避免并发唤醒丢失；
  - `Cancel()` 会同步调用 `inbox.Clear()` 清空挂起输入，防止已取消的 turn 被残留输入“复活”。

```text
任意协程: Send / Followup / Steer / Inject ──► Inbox (next-turn / next-step)
                                                      │
主循环 step 边界: step/start ──► Claim(target) ──► user/message ──► DeriveToolMessages()
                                                      │
turn 收尾前复查: Has(next-step)? ──(有)──► 继续本 turn 的下一个 step
drain 收尾前复查: Has(next-turn)? ──(有)──► 开启下一个独立 turn；否则原子转 idle
```

## 改了什么

相比 `06-scheduler`：

- `message.go`、`standin.go`、`kernel.go`、`session_log.go`、`tools.go`、`scheduler.go` 及 `cmd/demo` 保持不变。
- 新增 `inbox.go`：实现 `InboxTarget`、`ErrUnknownInboxTarget` 与线程安全的 `Inbox`（`Insert`、`Claim`、`Has`、`Clear`）。
- 修改 `agent_loop.go`：集成 `Inbox`，新增 `SendTo`、`Followup`、`Steer`、`Inject`、`Inbox()`，将 `Send` 演进为 `drain -> turn -> step` 边界认领循环，`Cancel()` 同步清空收件箱。
- 同步更新 `agent_loop_test.go` 与 `tools_test.go` 中因 `user/message` 移入 `step/start` 边界认领而变化的事件顺序断言；新增 `inbox_test.go` 覆盖双目标路由、`Inject` 静默停放、turn 结束前复查 steering、`Cancel()` 清空收件箱与并发唤醒安全。

验证命令：`go test -race -v ./...`
