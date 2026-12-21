# learn-deepseek-harness-go

基于 `learn-deepseek-harness` 教学脉络的 **Go 语言完整重写版**。

全仓库采用单包（`package harness`）与零第三方依赖的 Go 标准库实现，按 4 个阶段、14 个章节组织为线性演进的 Git 分支（`00-setup` → `13-composition`，`main` 指向最终完整版 `13-composition`）。切到任意分支均可直接运行 `go test -race ./...`，用 `git diff <上一章>..<本章>` 即可聚焦查看该章新增的核心机制。

## 章节索引

| 分支 | 主题 | 核心问题 | 核心机制 |
| :--- | :--- | :--- | :--- |
| `00-setup` | [Setup](docs/00-setup.md) | 为什么核心只使用统一 `Message` 并通过可替换的 Model seam 调用模型？ | `Message`、`Model` (`iter.Seq2`)、`ScriptedModel` |
| `01-kernel` | [Kernel](docs/01-kernel.md) | 为什么 plugin 的卸载与清理应由框架统一管理？ | `Fiber`、`Effect` 逆序撤销、泛型 `ServiceKey[T]` |
| `02-session-log` | [Session log](docs/02-session-log.md) | 为什么模型历史应从 log 推导，而不是另外保存一份消息列表？ | append-only log + `surface` + `DeriveMessages()` |
| `03-compaction` | [Compaction](docs/03-compaction.md) | 在 log 只能追加的情况下，compaction 如何缩小模型可见的历史？ | `SurfaceOp` (`replace`) 与先校验后提交 |
| `04-agent-loop` | [Agent loop](docs/04-agent-loop.md) | 为什么每个 step 都要重新组装请求并从 log 推导历史？ | turn/step 状态机，log 为唯一持久状态 |
| `05-tools` | [Tools](docs/05-tools.md) | 为什么被拒绝或运行失败的调用，仍然必须产生 `tool/result`？ | 分层作用域注册表 + `pre/ask/guard/execute/post` 管线 |
| `06-scheduler` | [Scheduler](docs/06-scheduler.md) | 为什么并行安全调用重叠执行、互斥调用形成屏障、取消后未开始调用收到合成结果？ | 四阶段并行工具调度器与 turn 级取消 |
| `07-inbox` | [Inbox](docs/07-inbox.md) | 为什么 inbox 需要 `next-turn` 与 `next-step` 两种目标，并只在 step 边界认领？ | 双目标收件箱路由与 step 边界认领 |
| `08-system-prompt` | [System prompt](docs/08-system-prompt.md) | 为什么动态状态要以 user 消息重新发送，而不是写进 system prompt？ | 有序 provider 组装 + `runtime-context` 快照去重 |
| `09-skills` | [Skills](docs/09-skills.md) | 为什么 skill 列表以 context 注入，完整内容却由工具按需加载？ | 分层 provider 注册表；目录快照注入，正文按需加载 |
| `10-capability-seams` | [Capability seams](docs/10-capability-seams.md) | 一个能力在什么情况下才值得拆成 Definition、Provider 与 Consumer？ | `fs` / `shell` / `sandbox` / `llm` 能力边界分离 |
| `11-jobs` | [Jobs](docs/11-jobs.md) | job id 公开后，谁拥有读取、等待与取消它的权限？ | 按拥有者围栏隔离的后台工作协议与先胜结算 |
| `12-subagent` | [Subagent](docs/12-subagent.md) | 为什么 subagent 接口是“启动 child 返回 run”，而不是继承 `Agent`？ | 具名 provider 委派注册表与 `JobRun` 同构复用 |
| `13-composition` | [Composition](docs/13-composition.md) | 为什么 patch 会替换完整 config，而不是深层合并？ | 空表上叠加补丁层 + 服务就绪驱动挂载与审计 |

## 按分支学习与验证

```bash
# 查看任意相邻章节的增量改动
git diff 05-tools..06-scheduler -- '*.go'

# 切换到任意章节分支并运行完整竞态检测测试
git checkout 06-scheduler
go vet ./...
go test -race -v ./...

# 切回完整版 main
git checkout main

# 可选在线演示（复制 .env.example 为 .env 并填入 DeepSeek / OpenAI / Anthropic 任一密钥，无密钥自动跳过）
go run ./cmd/demo
```
