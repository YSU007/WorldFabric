# World、Space、Chunk 与 Cell

World 持有世界标识、实体 ID 分配域和若干独立 Space。Space 定义坐标边界与 Chunk 布局。Chunk 键由 World、Space 和固定整数坐标组成。索引桶属于查询实现，尺寸可以与 Chunk 独立配置。Cell ID 表示计算分区，Cell Reassign 更改宿主与 Cell Epoch。

世界及分区归属采用左闭右开。坐标使用有限二维 float64。Chunk 寻址使用向下取整，负坐标位于原点左侧的 Chunk。范围查询闭区间，边界相切可见。3D 扩展使用单独的几何与索引实现。

后续拓扑以不可变版本发布。按 Chunk 对齐时 Cell 管理完整 Chunk。BSP / QuadTree 切分允许一个 Chunk 与多个 Cell 相交，地图读访问通过 Chunk 键，模拟归属通过点查。Cell、Chunk Simulation、会话、实体与业务聚合均有自己的权威键。内核交付 Chunk 寻址和内存数据的版本化读写、每 Space 的固定矩形计算分区，以及内存实体和索引。地图数据通过独立锁更新，不阻塞 Cell 模拟的写入锁。

已实现的多 Cell 接口见[本地运行时](local-multi-cell.md)。
