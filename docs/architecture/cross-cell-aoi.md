# 兴趣管理

兴趣源产生兴趣区域。核心支持矩形、圆形与二维多边形，先用外接矩形取候选，再按精确形状过滤。多边形支持凹边界，采用奇偶规则并包含边界。跨节点查询沿用外接矩形协议，由可信 Profile Runtime 应用精确形状。视图可见性由调用者提供。通用 Region 支持 Chunk 和 Cell 集合。

调用者可用 `interest.NewSphere` 构造有限球体，用 `interest.NewFrustum` 构造由六个向内半空间和有限三维包围盒共同定义的视锥。法向量允许任意有限非零尺度。包围盒直接参与裁剪。两者均支持三维点判定，以及 `SliceXY(z, worldBounds)` 到指定高度的闭截面。空截面返回 `ok=false`，非法输入返回错误。相切的点和线段仍可参与查询。

截面复用 `interest.Region`。边界比较以输入浮点值的精确有理数解释为准，候选外接矩形向外舍入，索引返回候选后再做形状过滤。调用者可将 Region 传给现有 `Space.Query`、`QueryCell` 或 Profile Runtime。跨节点协议继续传二维外接矩形，由可信 Runtime 补做精确过滤。球体和视锥计算只在调用这些几何接口时执行。

跨区订阅将区域投影到拓扑版本，使用每 worker 的区域缓存共享服务器间订阅。候选按实体 ID 去重，优先选择更高权威 Epoch 和投影版本。客户端结果要求 AOI、可见性与授权同时通过，LOD 控制投影内容与频率。迁移期间仅缓存来源变化不产生重复 Enter。

Phase 2 已实现全域的分 Cell Real 查询和 Cell 局部 Real/Ghost 观察者。连续可见的实体跨界时保留同一观察身份。

MMO Gateway 可启用请求端显式订阅。相同入口 Worker 按远端权威世代和精确区域共享复制游标。生命周期绑定会话观察序列。移动、离开、空闲或拓扑换代会释放相应引用，失联的引用按时清理。视图交给 Profile 处理真实兴趣范围及客户端可见性。 [多进程验收](../benchmark/phase-9-gateway-retained-regions.md)

## Cell 集合

`interest.CellSet(layout, ids...)` 从不可变分区快照构造一个 `Region`。选择按 CellID 去重和排序。空选择和未知 ID 返回 `ErrRegion`。区域保留快照中的空间范围，调用者可在拓扑变更后用新布局重新构造选择。共享边界按布局的半开归属判定，世界最大边界保持排除。

`Space.Query` 逐个选中范围查询索引并按实体去重，观察者继续执行可见性授权和 Enter、Leave、Resync。Mesh Runtime 通过已有候选查询协议发送子区域，分页仍可用于超大回复。保留观察使用同一组子区域订阅远端供应者。遇到早期协议或选择超过现有候选范围预算时，使用外包络查询并精确过滤。位置与权威解耦时，Mesh 仍会向可能持有选中实体的权威供应者取候选。

真实进程回归覆盖不连续选择、半开边界、实体跨越未选 Cell、未选 Worker 停机后的选中结果，以及两个观察者共享和释放同一远端订阅。 [原生测试](../../tests/distributed/cell_set_aoi_test.go)


## Chunk 集合及拓扑查询

`interest.ChunkSet(size, coords...)` 使用 Space 的 Chunk 尺寸和零基准网格坐标。相同选择按网格坐标去重并稳定排序。构造一次即可用于 `Space.Query`、`Space.QueryCell` 和 Mesh 的普通、分页或保留观察。拓扑改界及权威移动后，选择仍引用原地图坐标。空选择、非法尺寸、越界坐标或没有可表示位置的 Chunk 返回 `ErrRegion`。

`foundation.GridBounds` 输出等价于半开网格归属的可表示闭区间。局部索引逐盒获取候选，客户端可见性继续由观察策略判断。Mesh 优先发送独立子区域。矩形数超出协议预算且网格跨度能装进 Chunk 位图时，普通、分页和保留观察复用位图。Worker 将 Cell 半开空间与请求外包络取交集，再确认位图对应范围内是否有被选中的 Chunk。空选区供应者无需参与读取或保留订阅。固定独立权威以及可能投影到视野的全局实体类型仍需访问对应的全部权威供应者。过宽 Chunk 位图或旧协议使用外包络加精确过滤，此时可能访问间隙中的 Worker。 [跨进程 Chunk 集合回归](../../tests/distributed/chunk_set_aoi_test.go)

`Space.QueryIntersectingCells` 使用当前已提交的布局，对闭查询区域应用半开 Cell 归属。`Space.QueryNeighbors` 查询边界上有正长度公共线段的 Cell，支持 T 型交会并排除仅角点接触。两者按 CellID 顺序返回，各调用独立读取一次已提交布局。 [分区切换回归](../../engine/world/chunk_set_test.go)

## 无状态副本查询并发

Worker 可将 `replica_query_parallelism` 配置为 2–16，限制单个无状态查询的并发 Cell 拉取数。缺省和显式设置为 1 时按 Cell 串行读取。分页快照可复用此路径。保留观察继续按会话顺序管理订阅生命周期。

并发拉取共享请求开始时的一份拓扑和成员快照。每个供应者的身份、Cell 和复制世代经过原有校验。结果按原 Cell 顺序合并，同一实体仍由权威代次及版本决定取舍。查询在向客户端发布前重读当前拓扑修订，拓扑发生变更时拒绝整帧。在途拉取共享原请求截止时间，失败时收回剩余请求。 [并发、取消和拓扑回归](../../internal/meshnode/query_parallel_test.go)
