# ADR 023 跨 Worker Debug Observer 投影

## 背景

单进程空间可使用本地权威索引获取调试成员。实体迁移与多 Worker 覆盖需要通过已有 Mesh Runtime 读契约获取公开逻辑状态。调试观察者与玩家会话隔离。

## 决策

在 `engine/profile` 提供可复用的 `DebugProjection`。宿主传入 `View` 和完整区域 `Query`、明确的调试可见策略与观察半径预算。投影复用 `engine/world` 的配置、形状、迟滞、成员容量和差量语义。它保留最后一次成功的样本和配置修订。请求取消、来源不完整或实体锚点在采样期间变化时，保留先前样本及修订。实体移动后可重试，跨 Worker 迁移后可执行 Resync。

每个投影具有显式关闭与乐观并发校验。状态随诊断宿主存续。Mesh 读路径返回实际逻辑视图，不创建玩家会话、复制租约或游戏写入。详情查询仍使用已有 Mesh 客户端约束。

## 取舍和限制

单个 Worker 内的调试功能继续走现有本地索引。Mesh 使用分布式采样，锚点前后校验限制了移动造成的错误配对，跨 Worker 来源仍没有全局事务时间。显式读取避免为每个调试观察者添加后台采样任务或扩大模拟线程写入开销。前端和运维客户端应遵循服务端实际权限及预算。正式跨 Worker Management 租约、事件及 UI 接入单独验收。

## 验证

真实持久化双 Worker 迟滞、形状、并发修订、迁移与恢复，以及本地观察回归见 [E111](../interactive-world-observation/verification-evidence.md#e111-真正的跨-worker-debug-observer-runtime)。
