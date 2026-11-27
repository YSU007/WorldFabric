# World、Space、Chunk 与 Cell

World 持有世界标识、实体 ID 分配域和若干独立 Space。Space 定义坐标边界与 Chunk 布局。Chunk 键由 World、Space 和固定整数坐标组成。索引桶属于查询实现，尺寸可以与 Chunk 独立配置。Cell ID 表示计算分区，Cell Reassign 更改宿主与 Cell Epoch。

世界及分区归属采用左闭右开。坐标使用有限二维 float64。Chunk 寻址使用向下取整，负坐标位于原点左侧的 Chunk。范围查询闭区间，边界相切可见。3D 扩展使用单独的几何与索引实现。

拓扑以不可变版本发布。按 Chunk 对齐时 Cell 管理完整 Chunk。矩形切分允许一个 Chunk 与多个 Cell 相交。模拟归属以位置查找 Cell，数据访问采用稳定的 Chunk 键。当前会话、实体和拓扑各自保留权威状态。

本地 Space 中的 Chunk 通过独立锁更新。Durable Worker 将 Chunk 数据、坐标和版本保存在独立的事务 KV 键。首次写入绑定 World/Space 的固定网格参数。此后变更 Cell 布局或宿主不影响 Chunk 键。快照恢复包含网格和数据的提交版本。

| API | 访问与语义 |
|---|---|
| 可信 Worker `POST /v1/chunk/read` | 使用 ClientToken 或内部 Secret，按 `id` 返回版本和数据 |
| 管理面 `POST /v1/chunk/write` | 使用 AdminToken，按 `id`、`expected`、`data` 执行 CAS |
| 写结果 | `expected=0` 创建。过期版本返回 409 和现有版本。请求结果不明时读取当前版本和数据进行比对。 |

地图字节在 HTTP JSON 中使用 Base64，持久层以二进制内容及版本保存。空间模拟写入独立走实体权威事务。

[本地运行时](local-multi-cell.md) · [持久化和快照](persistence-recovery.md)
