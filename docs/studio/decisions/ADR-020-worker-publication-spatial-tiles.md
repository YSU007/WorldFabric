# ADR-020 Worker 投影分层瓦片

单进程 Space 和 Worker Feed 共用 `engine/spatial.TileIndex`。Worker 按 `spatial_tile_depth` 选择启用，在已有发布锁下用同一批已接受的新增、移动及删除更新稀疏计数。订阅侧的 Ghost 缓存不参与 Feed 的权威计数。查询工作量随瓦片窗口增长，Worker 读取返回来源进程、发布序号、索引修订和采样时间。已配置 Bounds 失效时停止提供该索引。

固定归属 Mesh 中，Coordinator 给实体分配唯一 ID，单实体的归属不会跨 Worker 迁移。Management 可合并这些互斥的投影计数。只使用认证路径上的当前样本。缺失来源按拓扑报告，全部缺失时返回不可用。已有连接可以在其他 Worker 失联期间继续使用经过验证的固定归属清单，样本须匹配实例与拓扑。重启后重新确认来源集合。汇总修订标识该批源修订的组合，可用于识别同一结果，不能比较先后。各节点没有共享采样时钟。

持久化多 Worker 的权威迁移先改变持久化 Epoch，发布投影随后协调。相同实体可在两个独立时间窗中出现。直接相加会得到错误的世界计数。持久化模式只公开选定 Worker 的 `projectedCount`。完整世界聚合仍需以权威交接为依据建立跨 Worker 统一可验证的去重和协调语义。

替代方案包括每次查询枚举实体后去重，以及将每个位置变化同步写入专用持久化聚合。前者使观察流量随世界实体数增加，后者增加模拟路径写放大。两者均需要单独的正确性和性能验收。当前实现复用已有投影发布、World/Space 权限、实例固定和有界查询。详见 [性能对照](../interactive-world-observation/performance-budget.md) 与 [真实验收](../interactive-world-observation/verification-evidence.md)。
