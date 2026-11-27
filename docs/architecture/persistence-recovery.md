# 持久化与恢复

Durable Worker 使用由 World 和 Space 决定的事务命名空间。已提交权威记录包括实体快照、定时器、当前权威、Epoch、Fencing 和迁移阶段。独立记录保存拓扑及版本、节点代数和实体 ID 高水位。Chunk 地图按固定网格另行版本化。Ghost、空间索引、观察游标与区域缓存从运行状态重建。

## 同步提交与应用日志

有幂等 ID 的数据面命令在同一 CAS 写入实体或计时器状态与操作回执。跨区操作在切换权威的同一提交中写回执。命令接收端校验实体和成员代数，后台到期任务也经过同一边界。到期前置条件已失效的操作记录为 `skipped`。成功写入且响应丢失时，调用者可凭相同 ID 和参数查询回执。

新版回执是不可变应用日志，含实体、操作 ID、意图摘要、提交后的权威与版本以及适用时的命令。旧摘要回执依然用于去重，回放中标记 `legacy`。基础运动 Tick、控制平面和 Chunk 原始状态仍由事务存储及其 WAL 保证。本日志向消费者提供有操作 ID 的提交事件。

```sh
go run ./cmd/worldctl journal -world example -space overworld -store http://127.0.0.1:2379
go run ./cmd/worldctl journal -world example -space overworld -store http://127.0.0.1:2379 -after 123
```

日志按一致快照中的存储提交 revision 顺序输出 JSON Lines。消费者在应用成功后记录 revision，重复投递按实体和操作 ID 去重。日志可含私有组件，命令在可信管理网络运行。回执当前保留至命名空间生命周期结束，大规模回放时需考虑扫描成本。

## 恢复与故障窗口

Worker 重启先登记新 incarnation，再对自己负责的实体执行权威恢复 CAS。已提交记录保留最新状态及未到期事件。过期事件会继续结算。未提交移交根据持久迁移阶段继续或中止。重新启用权威之前验证来源、版本、节点与 token。Ghost 只从确认的权威状态重建。

租约失联后的同 Cell 替换保存独立的接管计划、分页游标、源注册围栏和发布回执。备用节点可用新实例继续计划。已在配置中的同 Cell 候选在前一候选失联后可原子接续；计划重扫各候选的现有归属，持久快照及任务期限保持原值。新的权威在最终布局发布后才处理任务。 [原生 etcd 验证](../benchmark/phase-8-staged-failover-results.md)

存储使用 etcd Raft WAL 和定期快照。多数派存活时，存活端点继续协调写入。多数派不可达时，权威写入等待失败或超时，已冻结迁移依持久状态恢复。确认写入的普通故障 RPO 以多数派存储仍可恢复为前提。全量灾难恢复以最近可验证外部快照为边界。期间丢失的业务提交、会话和外部效果需要对账。恢复前隔离旧集群和旧 Worker，启动新的成员身份和客户端会话，避免原集群与恢复副本同时服务同一世界。在开放恢复后的分配器之前，使用旧时间线已发放 EntityID 的已知上界预留号段。该操作不会降低已有高水位。无法建立上界时，应采用新的世界标识以免复用仍被外部持有的 ID。消费者的回放游标按实际快照切点处理。

```sh
go run ./cmd/worldctl reserve-entity-ids -world example -space overworld \
  -store http://127.0.0.1:2379 -floor 10000
```

`/healthz` 表示 HTTP 进程存活。`/readyz` 在 Worker 完成首次加载后，检查存储多数派与当前 Worker 代数。丢失多数派或被新 Worker 替换时返回 503。

[etcd 持久文件与 WAL](https://etcd.io/docs/v3.7/learning/persistent-storage-files/) · [etcd 快照恢复和 revision bump](https://etcd.io/docs/v3.7/op-guide/recovery/)

### 查询历史迁移结果

在可访问权威后端的运维节点运行以下命令，将示例实体和迁移 ID 换成事故记录中的值。

```sh
go run ./cmd/worldctl inspect-migration -world production -space overworld \
  -store https://etcd-a.example:2379,https://etcd-b.example:2379 \
  -entity 123 -migration MIGRATION_ID
```

迁移标记与权威行同事务保存，在快照恢复时一起恢复。运行较早版本遗留的历史数据时，报告可以只确认 ID 用过。新终态继续沿用原标记的保留周期，目前该周期由命名空间数据保留策略决定，未自动清理。容量估算应考虑迁移历史与命令回执持续积累。 [终态证据](../protocols/authority-handoff.md#历史结果)
