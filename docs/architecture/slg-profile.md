# SLG Profile

SLG 以共享 Runtime 创建城池、资源点和部队。部队的位置可以由路线、出发时间和速度在观察时计算，Worker 在关键时刻持久更新空间位置和权威 Cell。城池和资源点使用相同的实体生命周期。

## 行军与回放

每次开始、改道或停军提交同一实体的轨迹和计时器组。重复请求使用原 ID 与原意图。在新的路线成功提交后，旧路线的待执行事件被替换。关键事件包含路线中的中间位置和最终抵达，抵达命令同时更新位置与状态。未结算事件与权威实体一起迁移。进程重启后 Worker 重新加载状态并执行已到期事件。[模拟计划协议](../protocols/simulation-plan.md)

## 视野与缩放

摄像机可以使用矩形和 Chunk 集合订阅。战争迷雾谓词在实体投影及 Chunk 聚合前执行。配置为不同缩放层级指定允许显示的实体、细节字段和聚合方式。轨迹中的当前位置由读取时的时钟计算，摄像机在调度事件之间仍可发现移动部队。

用 `Game.CameraBatch` 或 `Game.CaptureCameras` 共享一批已知镜头的采集。Mesh 按矩形与 Chunk 包络并集选取静态候选，从每个权威 Cell 同时取得部队候选，覆盖尚未更新锚点的长程行军。快照以同一时刻插值部队，再按稳定 Chunk 编址。每个摄像机独立应用精确矩形、Chunk 集合、战争迷雾和 LOD。无预定镜头的 `Game.CameraSnapshot` 保留可在任意视口复用的全域快照。跨节点读取的一致性由 Runtime 决定。

## 约束

部队候选仍需访问所有 Cell，包括闲置部队。超过 256 个不同包络时默认使用全域采集。通过 `slg.Config.CameraChunkCoverage` 可为这类观测启用稳定 Chunk 位图，保守收窄静态候选。压测通过 `bot -slg-chunk-coverage` 或 `tools/capacity.py --slg-chunk-coverage` 启用同一策略，生成的报告用 `slg_chunk_coverage` 记录请求的配置。超过位图的 262144 个 Chunk 包络上限或遇到缺少相关能力的 Worker 时使用全域采集。远端采集超出单帧时用[有界分页](../protocols/aoi-subscription.md)。增量空间轨迹索引仍待实现。计时器组使用有界列表，持久模式的到期执行精度取决于 Worker 的发现间隔、存储延迟和迁移可用性。独立玩法模块可以用权威命令提供战斗或建设，跨实体事务需要应用层协调。

```sh
go run ./examples/slg_world
```

示例在本地内核运行。多进程验收使用同一 SLG Profile，通过 mesh 提交计划并验证重启后的到期结果。

`CaptureCamerasObserved` 可为批量摄像机保留远端候选游标。矩形并集和 Chunk 位图都携带全局行军实体类别，各摄像机依据同一模拟时间计算轨迹位置。Fog of War、详细视图和聚合结果仍由各自授权与缩放策略生成。使用 `ReleaseCameraObservation` 主动释放游标引用。 [跨 Worker 验收](../benchmark/phase-9-slg-retained-camera.md)
