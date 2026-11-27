# ADR 0001 · 模拟归属、地图分片与提交边界

| 项目 | 决策记录 |
|---|---|
| Context / Problem | 持久地图需要稳定数据键，实时模拟需要动态边界，节点故障后旧写入仍可能到达。 |
| Options | Chunk 同时承担数据和权威。动态 Cell 与固定 Chunk 正交。全局单执行器。迁移可选 peer ACK、租约锁或目录 CAS 加写入 fencing。 |
| Decision | Chunk 键稳定，Cell 可拆分换宿主。Space Worker 串行提交。分布式权威采用可重试 CAS 与写入时 fencing。 |
| Rationale | 让地图缓存不随拓扑迁移。把所有权切换绑定到可验证提交边界。 |
| Trade-offs | 路由与索引需要分别维护。目录不可用期间受影响操作暂停。 |
| Consequences | World 保持无玩法核心。Phase 1 使用内存索引与固定 Tick，后续适配器需通过原子提交与故障验证。 |
| Validation | 空间边界性质、竞态、同逻辑时间回放、目录操作历史、宕机恢复和结算幂等。 |
| Revisit | 数据存储无法原子 fencing、路由开销违反测得目标、对同一状态的单写入路径成为经剖析确认的瓶颈。 |
