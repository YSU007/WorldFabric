# 动态分区

先实现手动 Split、Merge、Reassign 和 Drain，随后按负载决定候选操作。Fixed Grid、Chunk Assignment、BSP、QuadTree 均返回带预期版本的计划和不变的细分区域。新拓扑必须完整覆盖父区域，内部边界统一左闭右开。边界变化与实体迁移按同一几何版本校验。

TopologyVersion、Cell Epoch 与 Entity Epoch 分别计数。拓扑更新先验证覆盖、准备目标 worker 和迁移状态，再以 CAS 发布。分批交接时，旧路由通过目录跳转至当前持有者。切换之前写入仍受旧权威约束。详见[拓扑更新协议](../protocols/topology-update.md)。

Phase 5 已交付本地和 Durable 运行时。权威、容量和接口限制见[工程契约](runtime-topology.md)。

持久独立权威可为新命名空间启用矩形拆合。已有实体可继续由原权威模拟，合并按待移除权威的工作索引确认排空。 [独立权威拆合](sticky-cell-resize.md)
