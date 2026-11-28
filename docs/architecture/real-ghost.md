# Real 与 Ghost

Real 负责权威状态、命令、迁移和持久回执。当前 Ghost 通道复制公开投影，绑定来源权威、实体 Epoch 和公开版本。结算与受限状态的访问由权威路径检查。私有字段、迁移记录和恢复状态保存在各自的可信存储和协议中。

进程内按实体、目标 Cell 和原因维护 Haunt 关系。活跃原因来自边界、区域订阅、路径预测或显式请求。远端 Ghost 通过区域协商获得快照与版本化差量。后续激活使用规范迁移或恢复状态与当前权威围栏。 [本地运行时](local-multi-cell.md) · [权威移交](../protocols/authority-handoff.md)

## 进程内多来源生命周期

`world.SpaceConfig.GhostInterestLimit` 为显式镜像、区域租约和活跃预测设置共同容量。边界镜像由 `GhostMargin` 配置。显式句柄由 `RetainGhost` 创建，`SubscribeGhostRegion` 为指定 Cell 持续追踪区域内的当前实体和后续进入实体。分别关闭两个重叠句柄时，只有最后一个有效来源退出才移除该投影。发布了新拓扑后，已删除目标 Cell 的句柄失效。实体销毁时回收其显式句柄和预测。

移动策略可以用 `GhostPathFootprint` 把路径转成有限的矩形集合，再以新的移动版本调用 `SetGhostPrediction`。预测向路径所交的 Cell 填充实体当前的公开视图。提交另一条路径时，较早版本的更新会被拒绝。预测由模拟时钟和独立事件队列清退。Fixed Tick 与 Hybrid 在已有边界处理到期，Event-driven Space 可为到期推进一次。

每个实体与目标 Cell 最多安装一份 Ghost。当目标 Cell 成为 Real 所在地时，活跃来源保持有效，等实体离开后按当前来源恢复镜像。实体的版本、坐标和写权限由原有权威路径决定。远端仍通过区域快照及版本化差量工作，进程内租约的生命周期由 Space 托管。

[实现与回归](../benchmark/phase-9-local-ghost-interest.md)

## 跨 Worker 租约

保留型观察按远端实例和布局共享复制游标，供应端使用同一范围的有限租约验证后续快照及差量请求。主动释放与到期共同清理租约。 [协议](../protocols/ghost-replication.md#供应端租约) · [真实进程验收](../benchmark/phase-9-supplier-replica-leases.md)


## Worker 主动维护边界 Ghost

持久 Mesh 可配置 `boundary_ghost_margin`。单位与场景坐标相同，默认值 0 表示关闭。启用后，Worker 扩张当前 Cell 的矩形，与当前有效供应 Cell 求交，按稳定顺序最多保留 8 条边界区域。独立循环每 500 ms 轮询，每次最多并发两个供应请求。单请求上限 95 ms，轮次上限 400 ms。每条区域使用现有 1,024 条公开投影和 512 KiB 组件载荷上限。原有供应租约负责增量、游标、清退与失联超时。

网关可用 `-retain-remote-regions` 启用保留观察。普通矩形请求在同一供应实例、拓扑修订与完整范围覆盖下，可以复用刷新成功后未满 1 秒及 `CacheMaxAge` 的快照，并按原请求裁剪。覆盖不足或证明失效时按前台路径取样。授权、可见性、进入退出和回执继续由现有调用路径处理。实体 RPC、普通查询和其他选择条件各用现有数据入口。

拓扑变化、供应实例换代和 Worker 关闭时回收旧引用。供应端也可到期回收失联 Worker 的持有状态。以下指标分别记录最近刷新接纳量、前台命中与刷新失败。

- `dwe_world_boundary_ghost_strips`
- `dwe_world_boundary_ghost_replicas`
- `dwe_world_boundary_ghost_aoi_hits_total`
- `dwe_world_boundary_ghost_refresh_failures_total`

真实 etcd、独立 Worker 和实际网关验证了无客户端观察时的自动快照、公开字段边界、差量移除与跨节点换代。 [设计决策](../adr/0026-worker-boundary-ghosts.md) · [原生结果](../benchmark/phase-9-worker-boundary-ghosts-native.txt)
