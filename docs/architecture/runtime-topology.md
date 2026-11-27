# Phase 5 · 动态分区与负载调度

本地 Space 提供 `Topology` 与 `ApplyTopology`，按版本发布独立几何快照。Real/Ghost 索引在原布局可用时验证并准备，提交时整体替换。Chunk 与计时器保持同一键。Cell 被删除后，原 Cell 观察游标在相同区域和授权下使用 Space 查询。

Durable mesh 的活动拓扑保存在权威 KV。Worker 由 `assignments` 或 `standby` 配置中固定的 Node/Cell 对启动。后台清退可通过一笔拓扑计划将同 Cell 指派给另一已注册 standby，再关闭旧进程。所有最新布局仍精确覆盖世界，可提交 BSP、四叉、边界移动和稳定 Chunk 对齐布局。

备用进程与当前布局通过管理 API 组合。设置区别于客户端和内部令牌的 `admin_token`，读取 `GET /v3/topology` 获取版本，向 `POST /v3/topology` 提交 `id`、`expected_version` 与完整 `assignments`。权威更新、实体 Epoch 与计划回执共享 CAS。每次读看同一布局版本，并以该版本隔离区域缓存。网络查询在切换竞争时可返回临时不可用。

规划器使用实测 Tick 耗时和滞后、CPU、堆、GC、活跃/真实实体、复制量、缓存 Ghost、并发观察、AOI 对数、跨区 RPC 和待安排工作。通过空间采样估计切分收益，以邻接流量、迁移量和故障域加权。MinSize、MaxCells、Cooldown、阈值和迟滞由策略提供。调用 `POST /v3/rebalance` 运行一轮。配置 `balance_leader`、`balance_interval`（纳秒）和管理令牌可周期执行，`balance_policy` 可覆盖默认权重。

当前远端计划由一次线性一致的命名空间实体扫描验证。每次事务最多 96 项比较与写入合计，原始键值预算为 768 KiB，超限完整拒绝。自动策略只进行可用空间切分或低压合并，能力取决于已配置备用节点。跨区交接在途时布局变更暂缓。
