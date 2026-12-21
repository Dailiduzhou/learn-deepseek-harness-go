# 11 · Jobs

## 为什么要这样的设计

第 06 章的调度器保证“已派发的工具调用在当前 step 结束前必然跑完”。这意味着一个耗时的后台命令如果直接作为普通工具执行，会把整个 turn 长时间卡住；一旦 turn 被取消，又会陷入“要不要粗暴杀掉外部任务”的两难。

将长任务拆成后台工作（Job）后，生产工具（如 `shell_job`）启动任务并立刻返回 `job_id`，随后任务交由 `JobRegistry` 独立管理。此时出现了两个关键问题：
1. **权限边界**：`job_id` 一旦公开，如果任何会话都能拿这个 ID 去读输出或终止任务，多 agent 共存时就会发生越权干扰，甚至通过报错差异探测其他会话的任务 ID；
2. **并发竞争与通知时机**：后台任务可能在 owner 空闲时完成，也可能在 turn 进行中完成，还可能与 `job_kill` 同时竞争结束状态，且后台协程绝不能直接写 session log。

因此 Jobs 协议将调用者身份在工具挂载时绑定（环境隐式鉴权）、采用先胜（first-wins）结算，并通过第 07 章的 inbox 以原子 `Notify` 投递完成通知。

## 核心机制

- **三元组协议与独立生命周期**（`jobs.go`）：`JobRun` 仅由三个回调组成：`Cancel()`、`Done() (JobStatus, string)` 与 `ReadOutput() string`。`shell_job` 启动独立于当前 turn `ctx` 的后台 goroutine（取消发起 turn 不会误杀已发布 ID 的后台任务；但若在派发前 turn 已取消，调度器会补写 `aborted before dispatch` 且不启动任何任务）。`JobRegistry.Start` 立即发布 `job-N` 并拉起 watcher 协程等待 `Done` 自动结算。
- **拥有者围栏（Owner Fence）与隐式身份**（`jobs.go`）：`JobToolsPlugin(owner)` 在向 `tools.Scope(owner.ID)` 挂载 `shell_job`、`job_output`、`job_kill`、`job_list` 时将 `owner` 固化在闭包内，模型无需也不允许传入 caller ID。`fenced()` 对“ID 不存在”和“属于他人”返回完全相同的 `ErrJobNotOwned` 错误形态，不泄露任何存在性信息。
- **先胜结算与唤醒通知**（`jobs.go`、`agent_loop.go`）：
  - `settle()` 在锁内只允许状态从 `running` 迁移一次（`completed` / `failed` / `killed` 先到者胜出）；已完成的任务再被 `job_kill` 不会篡改状态，被杀任务之后产出的已有输出依然可读。
  - 结算后若 `delivery == "wakeup"`，在锁外调用 `Agent.Notify()`：owner 空闲时以 `next-turn` 唤醒新 turn；正在运行且未取消时以 `next-step` 停放到下一步边界；若正在取消收尾则转入 `next-turn` 队列，确保通知既不破坏单写者规则也不会因竞态丢失。`delivery == "quiet"` 则保持静默，等待按需轮询。

```text
发起工具 (shell_job) ──► Start() 启动独立 goroutine + watcher ──► 立即返回 "started job-1"
                                         │
                        Done() 或 job_kill() 竞争 settle()（先胜锁定一次）
                                         │
                             delivery == "wakeup"?
                               ├─ owner 空闲 ─► Notify -> next-turn（开启通知 turn）
                               └─ owner 忙碌 ─► Notify -> next-step（边界认领）
```

## 改了什么

相比 `10-capability-seams`：

- 除 `agent_loop.go` 外，既有所有源文件、测试文件及 `cmd/demo` 均未改动。
- 修改 `agent_loop.go`：新增原子方法 `Agent.Notify(ctx, text)` 及跨 `Cancel()` 保留未认领系统通知的追踪逻辑，避免空闲/忙碌切换及取消收尾期间的通知竞态。
- 新增 `jobs.go`：实现 `JobDelivery`、`JobStatus`、`JobOwner`、`JobRun`、`JobRegistry`（`Start`、`Output`、`Kill`、`ListFor`）、`JobsKey`、`JobsPlugin` 与 `JobToolsPlugin`。
- 新增 `jobs_test.go`：覆盖任务生命周期长于发起 turn、忙碌期通知停放边界、跨会话围栏与盲化报错、turn 取消不影响已启动任务、派发前取消不启动幽灵任务、kill 与 completion 双向竞态先胜、失败结算与插件可逆卸载。

验证命令：`go test -race -v ./...`
