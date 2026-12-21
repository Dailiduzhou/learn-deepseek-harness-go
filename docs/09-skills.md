# 09 · Skills

## 为什么要这样的设计

Skill 是带有一行简介的命名指令文本。随着技能库增多，如果把所有 skill 的完整正文都塞进系统提示词，不仅会消耗大量 token，而且任何一次增删技能都会破坏第 08 章辛辛苦苦保持的静态 system 前缀缓存。

另一方面，如果连技能目录也不告诉模型，模型就不知道有哪些技能可用。

因此 Skills 采用了“**目录作为动态上下文注入、正文通过工具按需加载**”的分层设计：目录体积小，复用第 08 章的 `runtime-context` 快照通道（不变时零额外发送，变更时自动重发）；完整正文只在模型真正调用 `skill` 工具时才作为普通 `tool/result` 进入上下文。同时多个 provider 按层叠加，后挂载层可无侵入地遮蔽基础层，卸载后自动恢复下层。

## 核心机制

- **分层 `SkillProvider` 与 `SkillRegistry`**（`skills.go`）：`SkillProvider` 接口只暴露两个动词——`List()` 返回只含 `Name` 与 `Description` 的摘要切片，`Get(name)` 按需返回完整正文。`SkillRegistry` 按注册顺序堆叠 provider 层并返回幂等撤销函数：
  - `Catalog()`：保留首次出现顺序，同名 skill 由更晚注册的层覆盖其描述；
  - `Get(name)`：逆序遍历（最近层优先），命中即返回；
  - `CatalogText()`：空目录返回 `""`（不发任何快照行），非空时格式化为 `- name: description` 列表。
- **插件胶水 `SkillsPlugin`**（`skills.go`）：自身零新协议，完全复用既有子系统并通过 `ctx.Effect` 保持完整可逆卸载：
  1. 向 `SystemPromptKey` 注册 `order: 100` 的 `"skills"` context provider，将目录接入 `runtime-context` 快照去重机制；
  2. 向 `ToolsKey` 注册并发安全（`IsConcurrencySafe: true`）的 `"skill"` 工具，找不到技能时返回错误，经由第 05 章工具管线自动转为 `IsError: true` 结果；
  3. 提供 `SkillsKey` 服务供外部挂载 `MemorySkillProvider` 或自定义 provider。

```text
SkillRegistry (多层 provider: 内置层 ◄── 工作区层遮蔽)
   ├── CatalogText() ──► SystemPrompt.Context("skills", order=100) ──► runtime-context 快照
   └── Get(name)     ──► Tool("skill", IsConcurrencySafe=true)     ──► tool/result 按需载入正文
```

## 改了什么

相比 `08-system-prompt`：

- 既有所有源文件、测试文件与 `cmd/demo` 均未改动。
- 新增 `skills.go`：实现 `SkillSummary`、`SkillEntry`、`SkillProvider`、`SkillRegistry`、`MemorySkillProvider`、`SkillsKey` 与 `SkillsPlugin`。
- 新增 `skills_test.go`：验证目录随快照注入且不含正文、正文按需由 `skill` 工具加载、运行中新增 provider 自动重发快照、分层遮蔽与撤销还原、未知 skill 走正常错误结果、空目录零输出、插件可逆卸载与并发安全。

验证命令：`go test -race -v ./...`
