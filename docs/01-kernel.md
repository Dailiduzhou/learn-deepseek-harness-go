# 01 · Kernel

## 为什么要这样的设计

工具、session 存储、prompt 片段乃至完整子系统，都会在 harness 运行期动态挂载和卸载（如切换配置、关闭 subagent 或结束测试）。如果要求每个 plugin 自己编写 `cleanup()` 手动清理，只要漏掉一个监听器或服务注销，卸载后就会留下悬空回调和泄漏状态。

Kernel 通过反转清理责任解决这一问题：任何注册动作在发生的瞬间就把对应的撤销函数（disposer）交给框架托管，卸载时由框架统一按反向顺序回收，plugin 本身无需写收尾代码。

## 核心机制

- **`Fiber`**（`kernel.go`）：代表一次 plugin 挂载的生命周期单元（`loading → active → disposed`），维护有序的撤销函数列表。`Collect` 将撤销逻辑包成基于 `atomic.Bool` 的单次生效函数，已释放的 fiber 会拒绝新注册并返回 `ErrInactiveEffect`；`Dispose` 幂等且先释放锁再按 LIFO（后进先出）顺序执行撤销，避免依赖顺序反转与死锁。
- **`Context` 与 `Effect`**（`kernel.go`）：每个 plugin 拿到的是绑定到自身 `Fiber` 的 `Context` 视图，共享底层 `registry`。`Effect` 是唯一底层原语，所有注册类 API（`On`、`Provide`）都建立在 `Effect` 之上；`Plugin` 挂载失败时会自动回滚已注册的局部副作用。
- **事件总线与泛型服务注册**（`kernel.go`）：
  - `On` / `Emit`：`Emit` 在读锁下快照监听器列表再逐个回调，回调中可安全退订或嵌套派发；每次 `On` 自动生成独立身份，撤销时互不干扰。
  - `ServiceKey[T]` + `Provide` / `Use` / `MustUse`：以 `(名称, 类型)` 作为编译期强类型键注册服务，重复注册返回 `ErrServiceAlreadyProvided`，卸载 fiber 自动删除服务；后续章节新增 service 无需修改 `kernel.go`。

```text
挂载:  ctx.Plugin(label, apply) ──► 新建 Fiber ──► apply(childCtx)
                                                    每次 On / Provide / Effect
                                                    都会向 Fiber 压入一条撤销动作
卸载:  fiber.Dispose() ──► 按逆序执行全部撤销 ──► 监听器与服务彻底消失
```

## 改了什么

相比 `00-setup`：

- `message.go`、`standin.go`、`setup_test.go` 保持不变。
- 新增 `kernel.go`：实现 `Fiber`、`Context`、`Effect`、`Plugin`、`On`/`Emit` 以及泛型服务注册 `ServiceKey[T]` / `Provide` / `Use` / `MustUse`。
- 新增 `kernel_test.go`：验证可逆挂载、LIFO 逆序撤销、单次生效 disposer、已释放 fiber 拦截、挂载失败自动回滚、邻居隔离及并发安全。

验证命令：`go test -race -v ./...`
