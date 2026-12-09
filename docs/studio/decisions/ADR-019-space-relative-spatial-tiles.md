# ADR-019 单进程 Space 稀疏瓦片计数

单进程 Space 持有所有 canonical placement，Ghost 在独立索引维护。使用已有 Space 生命周期维护逐层稀疏计数。Bounds 二分与坐标分类共享相同的浮点规则，避免归属边界与响应 Bounds 在大偏移下出现舍入差异。低于配置层级可表达精度的 Bounds 拒绝启用。

## 备选方案

| 方案 | 对 WorldFabric 的影响 |
|---|---|
| 完整分层规则网格 | 每级可直接寻址。空地图会为所有空间单元占用存储，十级单层含 1,048,576 个坐标。 |
| 稀疏规则网格金字塔 | 以固定 Space Bounds 得到稳定寻址。只为存在数据的层级与坐标保留计数。 |
| 自适应 Quadtree | 可围绕实体密度动态拆分，客户端窗口、缓存及订阅须适应节点结构变化。 |
| Chunk 层级汇总 | 可复用 Chunk 键。全景深度及完整预算将受模拟所用 Chunk 大小和边界约束。 |
| 保留详细索引并维护稀疏聚合 | 详细查询沿用原 Space 空间索引，远景直接从少量瓦片读取，不为每次缩放遍历实体。需要在同一提交边界维护两种表示。 |

采用稀疏规则网格金字塔，保留已有的详细实体索引。判断依据是稳定的 Space 相对坐标、覆盖全图时的有界查询，以及现有 Runtime 已有准确的详细查询及 Cell Ownership。Cell 拆分或接管可改变归属，却保持同一个世界坐标下瓦片的身份。边界和拓扑版本单独读取。Ghost 仍由复制路径处理。单进程索引复用创建、移除、移动和固定 Tick 的权威位置。Mesh 的 Worker 发布与写入权威另有独立契约，见 [ADR-020](ADR-020-worker-publication-spatial-tiles.md) 和 [ADR-021](ADR-021-durable-authority-spatial-tiles.md)。

稀疏计数查询成本以页内瓦片数及层级为界。生命周期写入增加至多配置深度的计数访问。页内计数和 Bounds 取样在同一 Space 读锁内完成，序列化在锁外执行。最高层级和页大小受限。空间较密或移动频繁时，用真实 Tick 对照决定配置。Profiler 从实际 Runtime 与 Management 获取活动瓦片、操作计数和可选维护耗时。

新能力默认关闭，原始 Backend 接口保持兼容，受保护监听复用诊断权限。多 Worker 场景将分别评估 Epoch、权威迁移和缺失节点覆盖。相关验收见 [专项验收矩阵](../interactive-world-observation/acceptance-matrix.md)。
