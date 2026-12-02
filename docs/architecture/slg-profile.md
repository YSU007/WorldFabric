# SLG Profile

SLG 以共享 Runtime 创建城池、资源点和部队。部队的位置可以由路线、出发时间和速度在观察时计算，Worker 在关键时刻持久更新空间位置和权威 Cell。城池和资源点使用相同的实体生命周期。

## 行军与回放

开始、改道、暂停、续行、变速和停军都提交同一实体的状态及计时器组。重复请求使用原 ID 与原意图。在新的路线成功提交后，旧路线的待执行事件被替换。关键事件包含路线中的中间位置和最终抵达，抵达命令同时更新位置与状态。未结算事件与权威实体一起迁移。进程重启后 Worker 重新加载状态并执行已到期事件。 [模拟计划协议](../protocols/simulation-plan.md)

已读取该实体时，Mesh Runtime 优先从配置列表中最近一次返回的权威入口提交计划。路由变化后从其他配置入口重放原计划，计时器截止时间和操作 ID 保持原值。执行节点仍在存储验证所有权、版本、拓扑和幂等回执。

`Game.Pause` 将部队冻结在同一时刻的插值位置，保存尚未经过的航点及各段余时，同时清空行军定时器。`Game.Resume` 从冻结点续行，将原余时平移到续行时刻。`Game.ChangeSpeed` 从当前插值位置按指定正速度重算余程，支持加速和减速，速度受现有上限约束。原轨迹的到期时间已过去时，暂停和变速返回行军状态冲突。`Game.Stop` 丢弃暂停或运行中的路线。发起新行军可用新路线替换暂停路线。

暂停时新 Profile 报告 `Paused`，`ArrivalAt` 为零，`Waypoints` 中的时间用于计算余时。持久化使用原停止状态及可选余程字段，旧 Profile 仍可显示冻结位置。已保存的普通轨迹继续使用原航点时间计算余时。暂停、续行和变速推进路线版本，并按公开状态版本及当前权威提交。 [真实进程回归](../../tests/distributed/slg_march_control_test.go)

## 服务端导航

为 `slg.Config.Navigation` 注入只读路径规划器后，`Game.MarchTo` 和 `Game.RedirectTo` 接受目的地，由服务端生成途经点。改道从当前时间插值得到的位置开始。规划和权限检查在提交前完成。开始命令及各航点只通过现有持久计划一次提交，受实体公开版本与当前权威校验。失败的规划不会替换现有的计时器组。请求 ID 的意图包含目的地和有效速度，可按同一 ID 重放已记录的结果。现有 `March` 和 `Redirect` 继续接受明确途经点。

`movement.NewNavigator` 支持有限数量的静态矩形，优先尝试无遮挡直线，再在预计算的角点可见图上按距离求路。每段均通过闭合障碍的连续线段测试。正间距为候选角点的外移距离，通行仍按点实体处理。地图边界、重叠矩形和有限候选点可能使路径不可达。规划结果为权威 Worker 可以执行的现有轨迹和有限计时器，持久层保存该结果以供继续执行。

~~~sh
go run ./examples/slg_world -plan-route
~~~

## 可选进程内权威策略

在本地 Space 注入 [StickyOwnership](ownership.md) 后，部队抵达东侧，原西侧权威和 Epoch 保持。摄像机继续按空间位置发现部队。运行 `go run ./examples/slg_world -sticky-authority` 可查看位置 Cell、权威 Cell 及跨权威战斗示例。持久 Worker 仍以位置触发权威移交。

## 视野与缩放

摄像机可以使用矩形和 Chunk 集合订阅。战争迷雾谓词在实体投影及 Chunk 聚合前执行。配置为不同缩放层级指定允许显示的实体、细节字段和聚合方式。轨迹中的当前位置由读取时的时钟计算，摄像机在调度事件之间仍可发现移动部队。

用 `Game.CameraBatch` 或 `Game.CaptureCameras` 共享一批已知镜头的采集。Mesh 按矩形与 Chunk 包络并集选取静态候选，从每个权威 Cell 同时取得部队候选，覆盖尚未更新锚点的长程行军。快照以同一时刻插值部队，再按稳定 Chunk 编址。每个摄像机独立应用精确矩形、Chunk 集合、战争迷雾和 LOD。无预定镜头的 `Game.CameraSnapshot` 保留可在任意视口复用的全域快照。跨节点读取的一致性由 Runtime 决定。全域采集优先使用 Runtime 的完整快照接口，Mesh 走有界分页。缺少分页能力的旧端点沿用原查询。

本地 Runtime 使用相同候选契约。Space 在同一读锁内查询视口或 Chunk 位图覆盖的位置，再合并按实体类别维护的部队索引，以 EntityID 去重。生成公开视图前应用存储位置筛选。视口外的部队仍能在轨迹插值后进入摄像机视野。

## 约束

Mesh 的部队候选仍需访问所有供应者，包括可能持有闲置部队的 Cell。超过 256 个不同包络时默认使用全域采集。通过 `slg.Config.CameraChunkCoverage` 可为这类观测启用稳定 Chunk 位图，保守收窄静态候选。压测通过 `bot -slg-chunk-coverage` 或 `tools/capacity.py --slg-chunk-coverage` 启用同一策略，生成的报告用 `slg_chunk_coverage` 记录请求的配置。超过位图的 262144 个 Chunk 包络上限或遇到缺少相关能力的 Worker 时使用全域采集。远端采集超出单帧时用[有界分页](../protocols/aoi-subscription.md)。增量空间轨迹索引仍待实现。计时器组使用有界列表，持久模式的到期执行精度取决于 Worker 的发现间隔、存储延迟和迁移可用性。独立玩法模块可以用权威命令提供战斗或建设，跨实体事务需要应用层协调。

```sh
go run ./examples/slg_world
```

示例在本地内核运行。多进程验收使用同一 SLG Profile，通过 mesh 提交计划并验证重启后的到期结果。

`CaptureCamerasObserved` 可为批量摄像机保留远端候选游标。矩形并集和 Chunk 位图都携带全局行军实体类别，各摄像机依据同一模拟时间计算轨迹位置。Fog of War、详细视图和聚合结果仍由各自授权与缩放策略生成。使用 `ReleaseCameraObservation` 主动释放游标引用。 [跨 Worker 验收](../benchmark/phase-9-slg-retained-camera.md)

## 锚点计划提交

持久 EventDriven Worker 可显式启用 `event_anchored_plans`。本地副本提供位置提示，Worker 在实体写锁内使用一次批读取核对规范记录、回执、当前成员与拓扑。规范位置和目标 Cell 符合条件时，提交事务同时比较这些修订与缺席回执，原子写入同一实体状态及计时器组。计划命令、时间、版本和回执仍来自原协议。

锚点变化、实体当前由其他 Worker 持有或不具备批读取能力时走原入口。守卫拒绝和明确未写入的比较失败，根据现有入口规则处理。未知提交结果保留原错误，客户端可按同一计划 ID 重放，以持久回执决定结果。 [中档证据与复现](../benchmark/phase-9-event-anchored-plans.md)

## 跨 Cell 战斗结算

`Game.Battle` 通过 `profile.ConditionedRuntime` 读取源部队及权威锚点，读取目标公开状态，再以同一模拟时刻计算两条轨迹的位置并检查距离、所有者、兵力及可见性。目标权威在同一事务中复查源记录、成员与拓扑及目标公开版本，然后写入目标兵力和回执。源迁移、撤离、路线或其他权威状态变更会使此前锚点失效。距离判定以操作准备时的模拟时间为准。

内置本地与持久 Mesh Runtime 均实现此能力。自定义 Runtime 缺少条件结算接口时，`Battle` 返回 `profile.ErrConditionedUnsupported`。同一 Profile 实例保存已准备的条件命令，写入结果不明时按原请求 ID 和原锚点重放。已提交的回执先于当前源状态检查返回。示例只更新目标部队。 [条件结算协议](../protocols/conditioned-settlement.md) · [真实进程回归](../../tests/distributed/slg_cross_cell_battle_test.go)
