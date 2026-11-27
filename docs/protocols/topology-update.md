# 拓扑更新（Phase 5）

Plan 记录 ChangeID、ExpectedTopologyVersion、新旧覆盖和受影响的 Cell/Chunk Simulation 权威键。Prepare 启动目标但禁止写入。Validate 校验全域无非法重叠、无空洞、容量与失败域，验证交接包和所有权前置条件。

权威读取从 routing Version 解析已发布的归属。GeometryVersion 标识迁移依赖的空间几何。新增字段前的拓扑记录以自身 routing Version 解释几何版本。

常规 Split、Merge、Reassign 与 Drain 比较布局版本、ID 高水位、在途迁移 barrier、目标成员和受影响 Cell 的 live revision。提交事务更新归属和路由版本，并推进几何代数。同一 ChangeID 重放返回原结果。现有单事务覆盖中小变更，超预算保留原布局。 [工程契约](../architecture/runtime-topology.md)

同 Cell 的租约故障接管按页写入实体归属，候选在旧布局下保持不可写。所有页确认后通过单次事务发布路由版本并写 ChangeID 回执，保留原几何代数。待决接管期间拒绝新的常规布局变更。 [分批接管协议](standby-failover.md)
