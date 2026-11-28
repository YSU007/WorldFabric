# Phase 5 · 动态分区与负载调度

本地 Space 提供 `Topology` 与 `ApplyTopology`，按版本发布独立几何快照。Real/Ghost 索引在原布局可用时验证并准备，提交时整体替换。Chunk 与计时器保持同一键。Cell 被删除后，原 Cell 观察游标在相同区域和授权下使用 Space 查询。

Durable mesh 的活动拓扑保存在权威 KV。Worker 可按原配置中的 `assignments` 或 `standby` 启动，也可按管理员预留的动态 Node/Cell 启动。动态注册固定 Cell 和可选 Zone。任一公开布局仍须精确覆盖世界，可提交 BSP、四叉、边界移动和稳定 Chunk 对齐布局。 [动态注册、清退和退役](../../deployments/ha/README.md#动态-worker-注册与退役)

备用进程与当前布局通过管理 API 组合。设置区别于客户端和内部令牌的 `admin_token`，读取 `GET /v3/topology` 获取版本，向 `POST /v3/topology` 提交 `id`、`expected_version` 与完整 `assignments`。权威更新、实体 Epoch 与计划回执共享 CAS。每次读看同一布局版本，并以该版本隔离区域缓存。网络查询在切换竞争时可返回临时不可用。

移动两个相邻 Cell 的完整公共边时，CellID 可保持稳定。按 Chunk 对齐的切边只转移完整块的模拟归属。地图数据的 Chunk 键和版本随独立 CAS 保持连续。原生进程覆盖并发提案的拓扑 CAS、无残留的拒绝以及实体返回原 Worker 后的旧 Fence。 [边界验收](../benchmark/phase-5-native-chunk-boundary.md)

规划器使用实测 Tick 耗时和滞后、CPU、堆、GC、活跃/真实实体、复制量、缓存 Ghost、并发观察、AOI 对数、跨区 RPC 和待安排工作。通过空间采样估计切分收益，以邻接流量、迁移量和故障域加权。MinSize、MaxCells、Cooldown、阈值和迟滞由策略提供。调用 `POST /v3/rebalance` 运行一轮。配置 `balance_leader`、`balance_interval`（纳秒）和管理令牌可周期执行，`balance_policy` 可覆盖默认权重。

远端计划先尝试有界的小事务。超过预算或显式指定 `staged` 时，记录持久计划，暂停新交接，冻结受影响 Cell，再分批重写实体权威和索引。通常批次最多读取 16 条候选记录。比较、写入数量或载荷预算触发更小的写入批次。单实体超过引擎保守字节预算时以无变更的后端事务检查真实容量。最终公布路由并解除冻结。期间作用域实体快照和 Chunk 网格保持稳定。 [运营协议](../protocols/topology-update.md)

冻结区域的客户端查询和复制暂停，其他 Cell 的本地写入继续。正常静态 Tick 复用工作快照的存储修订，只需在采样后读取一次拓扑。有本地运动候选时，复用 MotionWriter 的成员与拓扑一致读取。区域查询和复制响应在返回前再核对拓扑修订。需要后续权威读回的慢任务在发布投影前再次确认。旧工作适配器保留首尾拓扑校验。 [原生验收](../benchmark/phase-5-bounded-topology-results.md)
