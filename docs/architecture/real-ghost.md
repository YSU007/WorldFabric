# Real 与 Ghost

Real 负责权威状态、持久化、命令和 outbox。Ghost 保存公开或受保护投影、来源权威与版本。禁止处理结算。受保护字段仅供指定服务器投影。私有字段、迁移记录和恢复状态由各自的可信存储及协议传递。

Haunt 关系按实体、目标 worker 和原因键计数。原因来自边界膨胀、空间订阅、路径预测或显式请求。首次订阅发快照，最后解除发删除并保留代数。延迟刷新、丢帧补偿及 TTL 清理由 Ghost 协议定义。提升只能读取达到高水位的迁移或恢复包并经权威目录激活。旧 Real 冻结并通过只读转发继续服务。

Phase 2 已实现边界 Haunt、权威版本、公开镜像和进程内生命周期。[本地运行时](local-multi-cell.md)。

## 进程内多来源生命周期

`world.SpaceConfig.GhostInterestLimit` 为显式镜像、区域租约和活跃预测设置共同容量。边界镜像由 `GhostMargin` 配置。显式句柄由 `RetainGhost` 创建，`SubscribeGhostRegion` 为指定 Cell 持续追踪区域内的当前实体和后续进入实体。分别关闭两个重叠句柄时，只有最后一个有效来源退出才移除该投影。发布了新拓扑后，已删除目标 Cell 的句柄失效。实体销毁时回收其显式句柄和预测。

移动策略可以用 `GhostPathFootprint` 把路径转成有限的矩形集合，再以新的移动版本调用 `SetGhostPrediction`。预测向路径所交的 Cell 填充实体当前的公开视图。提交另一条路径时，较早版本的更新会被拒绝。预测由模拟时钟和独立事件队列清退。Fixed Tick 与 Hybrid 在已有边界处理到期，Event-driven Space 可为到期推进一次。

每个实体与目标 Cell 最多安装一份 Ghost。当目标 Cell 成为 Real 所在地时，活跃来源保持有效，等实体离开后按当前来源恢复镜像。实体的版本、坐标和写权限由原有权威路径决定。远端仍通过区域快照及版本化差量工作，进程内租约的生命周期由 Space 托管。

[实现与回归](../benchmark/phase-9-local-ghost-interest.md)

## 跨 Worker 租约

保留型观察按远端实例和布局共享复制游标，供应端使用同一范围的有限租约验证后续快照及差量请求。主动释放与到期共同清理租约。 [协议](../protocols/ghost-replication.md#供应端租约) · [真实进程验收](../benchmark/phase-9-supplier-replica-leases.md)
