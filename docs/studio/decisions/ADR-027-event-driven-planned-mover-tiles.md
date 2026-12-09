# ADR-027 事件驱动的计划移动目标瓦片

SLG 的部队路线通过队列提交位置命令。运行时速度调度和已提交速度继续使用各自的观测契约。

事件驱动 Space 可配置 `SpatialTilePlanMovers`。Runtime 为活实体记录待执行位置命令数。首个指令加入该实体的当前瓦片，最后一个撤销或执行时移除。实体跨瓦片时转移一个计数，删除时同步清理。更新使用现有 Space 锁和稀疏层级索引。

评估了读取时扫描调度队列、解析 SLG 路线组件和维护 Runtime 索引。读取时扫描成本随队列增长。路线组件只适用于 SLG 并关联其视觉轨迹。采用队列计数可以复用正式命令语义，并让查询与现有空间索引保持同一修订。

Management 新增 `spatial-tile-plan-movers` 能力和 `scheduled-position-movers` 人口选项。既有接口默认值和速度筛选保持兼容。生产环境沿用诊断权限与 World、Space 约束。动态计数在适用的本地事件驱动 Space 启用，持久事件驱动 Worker 使用同一次已提交存储修订中的正式位置和位置定时器。聚合端异步维护另一份稀疏人口索引。

真实引擎、wfctl、mTLS、Chromium 及首尾调度维护成本见 [专项证据](../interactive-world-observation/verification-evidence.md#e298-事件驱动的计划移动者瓦片与回放)。

持久模式使用 `committed-spatial-tile-plan-movers` 和 `committed-position-movers`。持续兼容已存在的持久速度人口。计数跨固定 Cell 和 sticky 权威分离的范围见 [T444](../interactive-world-observation/verification-evidence.md#e301-真实持久-slg-计划移动者)。
