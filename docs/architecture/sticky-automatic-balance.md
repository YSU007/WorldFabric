# 独立权威的自动拆合

新建 World/Space 时，为所有 Worker 使用同一份初始布局和放置模式。在现有独立权威拆合配置上加 `durable_sticky_balance`。下面给出需要组合的选项。周期和首选 Worker 可按部署调整。 [手动拆合及节点准入](sticky-cell-resize.md) · [调度器租约](load-balancing.md)

```json
{
  "durable_sticky_ownership": true,
  "durable_sticky_geometry": true,
  "durable_sticky_resize": true,
  "durable_sticky_balance": true,
  "scoped_work_index": true,
  "balance_interval": 2000000000,
  "balance_leader": "west"
}
```

`balance_interval` 使用纳秒整数。示例配置每两秒执行一次。启用周期时还需配置独立 `admin_token`。启用 `balance_failover` 时需配置 `member_lease_ttl`，使用已有的租约选举。也可只启用放置模式，由持有管理员凭据的调用方通过 `POST /v3/rebalance` 分步推进。

## 规划和执行

- 规划器使用当前拓扑修订对应的 Worker 采样，核对成员实例、样本年龄、冷却时间和压力阈值。新拆分还需源 Cell 两侧均有正的空间采样成本。拆分目标必须是活跃、已持久准入且尚未分配的 Worker，Cell 也须空闲。静态负责节点所在 Cell 不能被合并移除。
- **拆分**在同一个 CAS 中发布几何、拓扑回执和持久任务。现存实体保持原权威，随后逐个检查源 Worker 工作项。冻结时仍处于新子 Cell 内的源实体通过现有权威移交转给子 Worker。新建实体使用当前几何。
- **合并**先持久登记排空任务。待移除 Worker 的存量实体可继续处理请求，新建和迁入暂时返回 `authority_migrating`。已承诺的幂等创建回执仍可重放。排空遍历该 Worker 的全部权威，涵盖位置已在其他 Cell 的实体。工作索引和现有合并事务确认空槽、空索引和版本守卫后，同时发布几何及回执并结束任务。
- 调度器优先处理已有任务，每次最多检查八个有序工作索引候选。游标比较存储键顺序。每次移交使用从任务修订和实体 ID 派生的标识，回执丢失时可重查，终止的移交可以用新的任务修订再试。两项配置同时启用时也沿用单一在途显式移交槽。
- 调度器进程重启或租约角色变化后从持久游标续跑。备用接管导致路由版本推进时，调度器先等待在途移交结束，再丢弃旧路由下的任务并重新采样。已提交的权威及几何由其各自的回执和 Epoch 保持。

## 运维和边界

`GET /v3/topology/progress` 返回 ChangeID、预期版本、开始时间、已推进索引项数以及 `redistributing` 或 `draining`。使用同一 ChangeID 调用 `POST /v3/topology/cancel` 可取消任务。在途移交占用槽时返回冲突。移交及几何的成功回执保留。分拆取消后子 Cell 继续存在，合并取消后入站写入恢复。

此功能按新命名空间选择，所有 Worker 必须使用该模式。已有的独立权威命名空间可以继续按原模式执行手动拆合。新 Cell 的同 NodeID 重启沿用既有权威恢复机制，备用名单仍以初始 Cell 为单位。

同时处理一个拆合任务和一个显式移交。长期不可用的参与者会推迟推进，运维可以在移交槽释放后取消任务。持续移动时，拆分位置判断以检查和冻结期间的权威状态为准，拆分结束后仍允许空间位置与权威分离。现有主动边界 Ghost 配置仍要求位置跟随模式。容量、带压迁移尾延迟和跨物理故障域恢复时间以部署实测为准。
