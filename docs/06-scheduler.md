# 06 · Scheduler

## 为什么要这样的设计

第 05 章按顺序逐个执行工具调用，既无法并发执行多个只读工具，也没有处理 turn 中途取消的机制。

如果简单地把所有调用丢进 goroutine 并发执行，会立刻遇到三个问题：
1. 写操作或有副作用的工具不能与其它调用重叠，必须独占执行；
2. 并发 worker 直接写 session log 会破坏日志顺序与单写者约定；
3. 如果中途触发取消就丢弃尚未开始的调用或抛弃正在跑的调用，日志会出现有 `tool/call` 无 `tool/result` 的断链，或者留下无人收敛的僵尸任务。

因此引入四阶段并行调度器：默认所有工具都是互斥（独占）的，只有显式声明 `IsConcurrencySafe: true` 的工具才能重叠；并发结果按模型原始顺序由主协程统一落盘；已派发批次必然跑完，未派发调用则补写合成错误结果。

## 核心机制

- **显式并发安全声明**（`tools.go`）：`ToolDefinition` 新增 `IsConcurrencySafe bool`（默认 `false` 即独占）；`ToolRegistry.IsSafe` 与 `ToolScope.IsSafe` 仅在工具可见且显式声明并发安全时返回 `true`，未知或受限工具一律按独占处理。
- **四阶段并行调度器**（`scheduler.go`）：`executeToolCalls` 严格遵守单写者规则（worker 协程只负责执行工具并写入各自独立槽位，只有主协程写 session log）：
  1. **Prepare**：为全部调用判定并发安全并按模型顺序先全部写入 `tool/call`（先记账、后执行）。
  2. **Dispatch（分批）**：`buildBatches` 将连续的并发安全调用合并为同一批次并行执行，每个独占调用单独成批作为前后屏障（barrier）。每批派发前检查取消标志或 `ctx.Err()`，若已取消则停止派发后续批次。
  3. **Finalize（屏障）**：通过 `sync.WaitGroup` 等待当前批次全部完成，绝不抛弃已派发的工作。
  4. **Finish**：主协程按模型原始顺序为每个调用写入 `tool/result`；未派发的调用统一补写 `ToolResult{IsError: true, Content: "aborted before dispatch"}`。
- **Turn 级取消令牌**（`agent_loop.go`）：`Agent` 新增 `aborted atomic.Bool` 与 `Cancel()` 方法。每次 `Send` 开启新 turn 时清零（取消只作用于当前 turn，不永久污染 agent）；若调度返回后检测到取消，step 以 `reason: "aborted"` 结束并正常写入 `turn/end` 关闭本轮 turn。

```text
calls: [slow(safe), quick(safe), solo(excl), after(safe)]
  │
  ├─ Prepare:  全部写入 tool/call (c1, c2, c3, c4)
  ├─ Batch 1:  并发派发 [slow, quick] ──► WaitGroup 屏障等待全部完成
  ├─ Batch 2:  检查取消 ──► 独占执行 [solo] ──► 屏障
  ├─ Batch 3:  检查取消 ──► 执行 [after]（若取消则跳过，补写 aborted before dispatch）
  └─ Finish:   主协程按 c1, c2, c3, c4 原始顺序写入 tool/result
```

## 改了什么

相比 `05-tools`：

- `message.go`、`standin.go`、`kernel.go`、`session_log.go`、既有全部测试及 `cmd/demo` 均未改动。
- 修改 `tools.go`：新增 `ToolDefinition.IsConcurrencySafe` 与 `IsSafe` 方法。
- 新增 `scheduler.go`：实现 `AbortedBeforeDispatch`、`buildBatches` 与四阶段调度器 `executeToolCalls`。
- 修改 `agent_loop.go`：新增 `Agent.Cancel()` 与 `aborted` 标志，将顺序工具循环替换为 `executeToolCalls`，取消时以 `reason: "aborted"` 正常收尾。
- 新增 `scheduler_test.go`：验证并发安全调用真正重叠、独占屏障隔离、结果严格保持模型顺序、批次中途取消时已派发工作完成而未派发调用收到合成错误结果、context 取消与下一轮 turn 恢复正常。

验证命令：`go test -race -v ./...`
