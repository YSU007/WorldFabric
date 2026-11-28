# 权威目录

本地 `Space.Owner` 返回 Entity 的 Cell 和 Epoch。持久 Worker 以 World、Space 和 EntityID 定位规范记录。记录包含 NodeID、CellID、进程 incarnation、Epoch、Fence 和规范修订。路由查询用当前权威处理请求，Ghost 和复制快照可帮助发现目标。 [本地 owner](../../engine/world/cell.go) · [持久记录](../../internal/authority/store.go)

持久命令比较实体修订、成员实例和适用的拓扑修订。事务同时写入新状态与幂等回执。迁移由同一 MigrationID 串起准备、就绪和提交，Commit CAS 是唯一切换点。未知结果根据当前规范状态、原迁移与回执确认。 [权威移交协议](../protocols/authority-handoff.md) · [命令提交](../../internal/authority/write.go)

Worker 和 Gateway 的进程及会话各有独立生命周期。固定 Chunk 标识用于地图数据，Cell 用于动态空间运算。持久空间实体的可写范围由其 Cell 的当前归属约束，跨 Cell 移动经过移交。持久 Worker 的独立权威分配和跨多权威实体的业务事务协调仍属于扩展。 [Chunk 与 Cell](world-chunk-cell.md) · [会话连续性](mmo-profile.md)

持久 Worker 可合并同 Cell 固定步长运动。默认批次 64 条，可配置到 94 条，仍受比较项和独立字节预算约束。存储确认的修订可用于投影。明确的 CAS 冲突可拆批隔离陈旧项。结果未知时当前 Tick 停止重试该批，后续通过线性一致读取核对行。计时器、移交和恢复由各自的围栏协议推进。 [运动批实现](../../internal/authority/motion.go) · [配置边界](../../protocol/mesh/config.go)

## 本地空间放置与权威

进程内 `Space` 分别记录空间 Cell 与权威 Cell。默认权威跟随空间放置。配置 `SpaceConfig.OwnershipPolicy` 可在创建、移动和拓扑变更时选择有效权威 Cell。`StickyOwnership` 保留有效的当前权威，创建和移除原权威 Cell 时采用空间放置。空间索引随位置变化，`Query` 读取各有交集的空间 Cell，`QueryCell` 将空间视图和 Ghost 按实体去重。复制携带真实权威的 Cell 和 Epoch。

`Space.SpatialCell` 读取实体的空间 Cell，`Space.Owner` 读取其权威与 Epoch。`ApplyAtAuthority` 在空间写锁内比较 Cell 与 Epoch 并提交命令。`TransferAuthority` 还校验策略允许的目标 Cell。转移保持位置、状态版本和已有定时器，权威改变时递增 Epoch。拓扑替换先构建新空间索引和 Ghost，再一次发布各实体的空间及权威记录。分片位置变化且权威保持时不消耗 Epoch。

[进程内权威策略的决策](../adr/0029-local-ownership-policy.md) · [持久索引待验证的设计](durable-ownership-placement.md)
