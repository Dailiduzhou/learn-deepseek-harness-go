# 00 · Setup

## 为什么要这样的设计

Harness 里很多模块都要调用模型。如果核心代码直接依赖某家 provider 的 SDK，它的请求结构、role 命名和响应对象就会渗入 prompt 组装、session log 和 agent loop 中，后续更换 provider 时必须大范围修改。

同时，模型回复天然是流式的：调用端需要实时拿到分片文本，log 也需要分别记录中间分片和最终完整消息。如果模型接口只返回最终字符串，就无法实现真正的流式输出；如果只产出分片而不产出最终消息，则每个调用方都得重复拼接。

因此核心层只认自己的统一 `Message` 类型，并把具体模型藏在可替换的 `Model` seam 后面；离线测试则通过 `ScriptedModel` 替身按序输出分片与完整消息，保证零外部依赖且结果可复现。

## 核心机制

- **统一消息类型**（`message.go`）：`Message`（含 `Role`：`user` / `assistant` / `tool` 与 `Content`）按值传递、不绑定任何 provider；请求参数封装在 `ModelRequest` 中，便于后续章节无破坏性扩展 `Tools` 与 `System`。
- **流式 Model seam**（`message.go`）：定义为函数类型 `Model func(ctx context.Context, req ModelRequest) iter.Seq2[StreamEvent, error]`。先产出若干 `StreamEventChunk`，最后产出一条 `StreamEventMessage`；采用 `iter.Seq2` 拉模式，天然支持早停与 `context.Context` 取消且无 goroutine 泄漏风险。
- **离线替身 `ScriptedModel`**（`standin.go`）：线程安全的 FIFO 预设回复队列，不读取请求内容，按 rune 边界将文本拆成确定性分片流式产出，最后返回完整 `Message`；队列耗尽时返回 `ErrNoScriptedResponse`。

```text
调用方                                  ScriptedModel
  │  model(ctx, ModelRequest{Messages})
  ├──────────────────────────────────►  从队列取出下一条预设回复
  │   StreamEvent{Chunk: "Hello"}  ◄──┐
  │   StreamEvent{Chunk: ", rea"}  ◄──┼─ 按 rune 均分流式产出
  │   StreamEvent{Chunk: "der."}   ◄──┘
  │   StreamEvent{Message: &Message{Role: "assistant", Content: ...}}
  │◄──────────────────────────────────
```

## 改了什么

作为演进链的起点分支 `00-setup`：

- 新增 `message.go`：定义 `Role`、`Message`、`ModelRequest`、`StreamEvent`、`Model` seam。
- 新增 `standin.go`：实现 `ScriptedModel`、按 rune 分块函数 `chunkText` 以及流消费辅助函数 `DrainStream`。
- 新增 `setup_test.go`：离线验证流式分片拼接、队列顺序、UTF-8/中文分块、提前中断、取消与并发安全。

验证命令：`go test -race -v ./...`
