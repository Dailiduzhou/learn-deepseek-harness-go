# 03 · Compaction

## 为什么要这样的设计

对话持续增长后会逼近模型的上下文窗口，必须用摘要替换较早的多轮消息。但第 02 章已经确立了 log 只能追加的原则：每个事件的 `Seq` 是永久索引，事件流、持久化记录与日志重放都依赖它，直接删改 log 会破坏这些不变量。

好在模型从不直接读 log，而是读从 `surface` 投影出的消息序列。因此 compaction 不需要修改或删除任何旧日志行，只需要追加一条承载摘要的新消息，并用一条声明式的 `SurfaceOp` 把 `surface` 中对应的旧索引段替换为这条摘要的 `Seq`。

## 核心机制

- **`SurfaceOp` 与记录在日志上**（`session_log.go`）：`SessionEvent` 新增 `SurfaceOp *SurfaceOp` 字段，支持 `append`、`replace`（半开区间 `[Start, End)`）或 `nil`（仅入 log）。因为每次变更的操作本身都记在事件里，重放整份 log 即可精确重建完全一致的 `surface`。
- **先校验、再提交的原子写入**（`session_log.go`）：`AppendWithOp` 在真正写入 `s.log` 与更新 `s.surface` 之前，先调用 `surfaceAfter` 计算并校验目标 `surface`。不合法的操作（非 surface 事件尝试入 surface、未知 op、空区间 `[s, s)`、未命中任何现有 surface 项，或压缩后因 seq 非单调导致的非连续区间）会直接返回 `ErrInvalidSurfaceOp`，保证 log、surface 与事件通知均不受影响。
- **可组合的压缩**：摘要本身只是普通的 `user/message`，无需独立子系统；后续还可以继续用新的 `ReplaceSurfaceOp` 覆盖包含旧摘要在内的更长区间。

```text
log      0:user  1:chunk  2:assistant  3:tool  4:user  5:assistant
surface  [0, 2, 3, 4, 5]

AppendWithOp("user/message", {"content": "Summary: ..."}, ReplaceSurfaceOp(0, 4))

log      0:user  1:chunk  2:assistant  3:tool  4:user  5:assistant  6:user
surface  [6, 4, 5]

DeriveMessages() ──► "Summary: ..."   "and now?"   "Now this."
```

## 改了什么

相比 `02-session-log`：

- `message.go`、`standin.go`、`kernel.go` 及已有测试文件保持不变，`Session.Append` 原签名保持兼容。
- 修改 `session_log.go`：新增 `SurfaceOpKind`、`SurfaceOp`、`AppendSurfaceOp`、`ReplaceSurfaceOp`、`ErrInvalidSurfaceOp`、`Session.AppendWithOp` 与 `surfaceAfter` 校验逻辑。
- 新增 `compaction_test.go`：验证替换后模型视图缩小且 log 完整保留、按 log 重放完全复现 surface、9 类非法 op 均被原子拒绝，以及多次 compaction 可叠加组合。

验证命令：`go test -race -v ./...`
