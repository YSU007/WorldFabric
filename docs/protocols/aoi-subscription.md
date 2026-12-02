# 区域订阅（Phase 2/3 设计）

服务器订阅键为 World、Space、RegionKey、ProjectionKey 和拓扑代数。观察者关联生成引用，零到一建立订阅。最后一个观察者离开时取消已有代数。投影按共享区域缓存，之后逐观察者授权与 LOD。

Snapshot 携基线序列。可靠 Enter/Snapshot/Leave 与状态差量带单调序列。移出视野记录 tombstone，旧更新不应重建已离开对象。漏掉可靠帧触发 Resync。瞬时更新使用独立序列和发送预算。Phase 1 仅提供本地观察游标和整批快照重建。

## 有界远端观测

`/v1/query` 和 `/internal/v1/replica` 保留旧帧和认证。既有 Go 调用者仅在收到 `response_limit` 时，向相同 Worker 的 `/v2/query/page` 或 `/internal/v2/replica/page` 发起完整采样。旧 Worker 没有分页实现时，调用者仍收到原有超限错误。单条实体投影仍须能放进一页。

新请求固定初始范围与复制基线。Worker 物化该结果，以已排序的条目按编码字节分片。同坐标实体也可跨页。第一页返回随机游标、拓扑版本、页数和第一页条目。后续请求仅发送游标及页索引，可重放该索引取得同一结果。每个请求都需要对应的客户端或 Peer 凭据，两个游标域独立。复制页固定来源 incarnation、Base、Sequence 和 Reset，客户端在汇齐并校验全部页后才更新区域缓存。入口按 Epoch 与公开版本消除跨 Cell 副本重复，再分片返回结果。结果的跨 Cell 采样沿用现有读语义；固定的是已物化结果，拓扑版本不是全局实体状态的事务修订。

拓扑版本变化或游标过期后，后续取页返回 `page_stale`。Worker 也会拒绝已退出权威存储的本机 incarnation。超时或页不一致时调用者丢弃整次结果。读完和取消时尽力主动释放游标，服务端用固定期限回收未释放的游标。

单 Worker 最多八个活跃或已留存的游标，其中最多两个同时捕获。单快照编码上限为 64 MiB，每个捕获预留该上限，留存及预留编码按 128 MiB 合计控制。游标期限为 15 秒。该预算覆盖分页编码，查询聚合、已有复制缓存和传输临时缓冲分别占用内存。保留旧帧优先的入口会先尝试一次旧帧编码。

## 固定权威整图快照

持久 sticky Mesh 可通过 `replica_supplier_snapshot` 让可信 Profile 的 `QuerySnapshot` 从各 Worker 读取整图。`/internal/v3/query/suppliers` 使用 Peer 凭据校验 World、Space 和完整世界范围，从同一次线性读取得存储 ClusterID、拓扑修订、原顺序中的供应者及其成员修订。调用方只连接显式配置为入口且与名册一致的地址，禁止重定向。旧入口或仅代理部署沿用公开查询。

调用方以最多四路并行读取各供应者的 `/internal/v2/replica/page`。每个游标仍受 64 MiB、20 页及既有服务端预留限制。供应者在捕获前后校验 World、Space、启动时绑定的 ClusterID、拓扑和成员修订。读完后，调用方再经同一入口复核整个名册，未完成或证明变化则丢弃本轮结果。按 Epoch、公开版本及原 Cell 顺序消除重复，按 EntityID 返回。各 Worker 的公开投影仍独立采样，可见性授权仍由 Profile 执行。公开 `/v2/query/page` 的协议和聚合预算保持原样。

Worker 和可信 Profile 可同时启用 `replica_supplier_snapshot_delta`。每次刷新继续读取名册并校验全部围栏。上一轮成功时保存每路完整基线及 Generation、Sequence。本轮精确名册相同时可提交同一 Generation 与 After。Worker 只为自身注册实例接受增量游标。复制历史缺页时返回完整重置。客户端验证 Base、Sequence、删除对象及 Epoch 和公开版本，确认最终名册后一次安装整组基线。某一路删除重复实体时，其他供应者的镜像仍参与原有去重规则。返回给调用者的公开组件使用独立复制。

一个 Profile Runtime 最多保留一组基线，供所有供应者共享 1,048,576 行和 256 MiB 逻辑预算。预算计入行结构、组件元数据和数据长度。Go 进程内存另行测量。预算不足时重新获取整图并释放保留状态。间隔超过 15 秒后，请求完整重置。读取失败或名册变化会清除旧游标。使用 `tools/capacity.py --replica-supplier-snapshot --replica-supplier-snapshot-delta` 比较固定负载。报告分别记录经复核的增量帧、变更行、重置帧和整图回退次数。

`tools/capacity_scaling.py --mmo-supplier-snapshot` 将该开关传给 MMO 工况。`supplier_snapshots` 来自 Bot 实际成功且完成名册复核的次数，严格验证要求每个计划时隙均使用此路径，原供给、时序和 Worker 门槛保持不变。

## SLG 候选采集

受 Peer 凭据保护的 `/internal/v3/query/candidates` 接收矩形外包络、有界的矩形并集和可选实体 Kind。Worker 返回储存位置命中并集或 Kind 匹配的公开候选。需要部队的采集从各权威 Cell 取候选，按现有拓扑修订和 Epoch 规则合并。复制缓存按拓扑、来源、矩形并集与 Kind 隔离，离开候选集时通过原有差量删除。直传超限时使用独立游标域 `/internal/v3/query/candidates/page`。旧入口和旧活跃 Peer 支持兼容回退。SLG 在对客户端投影前插值位置、检查准确视口与 Chunk、应用战争迷雾及 LOD。

SLG Profile 显式启用 Chunk 位图时，大批镜头可用互斥字段 `chunk_coverage` 替代矩形并集。覆盖包含稳定 GridCoord 原点、Chunk 大小、宽高和行间无填充的位图，最低有效位对应该字节的首个 Chunk。镜头闭区间的两个端点参与覆盖，世界最大边界仍按半开所有权裁剪。位图至多覆盖 262144 个 Chunk，占用最多 32 KiB。Worker 对静态位置使用相同的 `LocateGrid`，客户端继续执行精确视口和 Chunk、战争迷雾与 LOD。缓存标识包含位图几何和完整位序列。旧入口或 Peer 拒绝位图字段时，Profile 放弃这次候选读并按完整快照重试。

## 请求方 Worker 区域保留

在 Mesh 模式启动 `gatewayd -retain-remote-regions`，已认证 MMO 会话的 `/v1/observe` 通过入口 Worker 保留远端候选。Gateway 创建独立随机观察者 ID，按会话顺序递增请求序列。可信入口的两个新增路由使用 Peer 凭据，并校验 World、Space、ID、序列和有效期限。现有公开请求、观察者的可见性检查、供应端快照、分页及差量协议沿用原实现。

同一入口 Worker 上，远端成员 incarnation、Cell、拓扑版本和存储修订、精确区域选择相同的会话共用一个复制基线。查询完整成功才替换会话的区域引用。移动到不再相交的区域、成功离开、空闲过期、拓扑代或已知远端成员代变化均解除相应引用。最后一个引用移除时释放本地复制基线，并异步通知支持租约的供应端。供应端持有相同查询形状的有界租约，仍以快照和差量为数据源。 [供应端租约](ghost-replication.md#供应端租约)

入口 Worker 使用独立预算，最多保留 1024 个观察者状态（含防重放记录），每次查询最多保留 32 个远端区域。共享区域上限为 `cache_limit` 的四分之一，最少 1 个，最多 256 个。每个区域最多保留 1024 个镜像及 512 KiB 的公开字段键值数据。匿名查询保留原有独立缓存。旧入口缺少路由、保留容量达到上限或响应超限时，Gateway 使用已有匿名查询和分页。入口通过 `dwe_world_retained_regions` 和 `dwe_world_retained_observer_refs` 暴露区域和已建立的引用数。

成功 Observe 续期 15 秒。失联或入口切换释放失败时，Worker 到期回收。请求签发时有效期为 8 秒，入口拒绝已经过期或超出其本地未来 15 秒的请求。跨主机部署需保持 Gateway 与 Worker 时钟同步。新序列、释放或换代后的迟到结果无法重新安装已结束的缓存代。客户端连续可见实体及可靠帧顺序继续由 Gateway 管理。

Mesh 路由重试耗尽时，Gateway 对 `/v1/observe` 返回 `503 unavailable`。在同一 Gateway 会话重试时继续使用上一条请求的 ACK。未知 ACK 返回 `409 resync_required`，沿用显式重同步协议。

### SLG 摄像机候选

服务端调用 `CaptureCamerasObserved` 时，将观察者和矩形并集或 Chunk 位图发送至 Peer 路由 `/internal/v4/observation/candidates`。该路由复用 `observer_id`、`serial` 和 `valid_until_unix_ms`，可携带 `global_kind`，由入口 Worker 选择当前复制游标。入口返回保守候选集合，SLG 用轨迹位置及各镜头的可见性和缩放策略投影。一批镜头共享同一采样时间。

显式释放仍调用 `/internal/v4/observation/release`。没有候选路由、超过保留预算或响应超限时，先以相同候选条件请求既有候选接口及分页。候选协议不受支持时，使用 Profile 的完整世界查询路径。成功转入兼容路径后释放原有引用。 [原生验收](../benchmark/phase-9-slg-retained-camera.md)
