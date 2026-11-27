# Ghost 复制（Phase 2/3 设计）

帧头包含 World、Space、EntityID、源 AuthorityEpoch、订阅代数、状态版本及基线版本。Snapshot 建立基线，Delta 只能作用于相同代数、Epoch 和 BaseVersion。旧帧丢弃，版本缺口请求重新同步。Remove 记录墓碑并屏蔽同一已结束订阅的迟到帧。

同实体同目标的多订阅共用投影，引用归零才移除。过期 Ghost 可清理并从新代数重建。可靠控制消息有界排队，满时标记共享区域失步并重新拉取快照。瞬时坐标使用最新值覆盖。业务投影与位置采用独立版本。

Phase 3 的 v1 HTTP 主体使用源进程 incarnation 作为 Generation。每个区域快照确定初始 Sequence。Delta 声明 Base 与结束 Sequence，按实体 ID 返回该段内最终的公开状态或删除，空 Delta 也可推进游标。各实体更新继续携带 Epoch 与视图版本。未保留的 Base、源进程换代与远端失步触发完整区域快照。

## 供应端租约

保留型 MMO 与 SLG 观察由请求端为每个共享区域分配随机租约 ID。可信 Worker 通过 `/internal/v5/replica/leased` 请求快照或差量，并携带 World、Space、两端节点及其 incarnation、拓扑版本和存储修订、有效截止时间和查询形状。供应端在生成帧前后各做一次线性一致取样。每次取样同时读取双方成员和拓扑。返回帧使用现有 Generation、Base、Sequence 和实体公开版本。

租约绑定完整的选择条件。供应端按每个请求者实例和租约 ID 保存期限及条件摘要，共享现有复制历史，单 Worker 最多保留 1024 条状态，涵盖活跃租约、在途分配和释放墓碑。成功生成和校验响应后，租约续期 15 秒。仅保留处于有效范围的实例和布局，发生同逻辑版本的拓扑冻结时，存储修订仍会变化。发送端采用 8 秒请求有效期，保留缓存的重用期最多 5 秒。

请求端最后一个引用退出时，向 `/internal/v5/replica/release` 发送对应范围的释放。释放可重复，先于读取到达时也会留下有界墓碑。迟到请求和已经在途的旧结果会被原租约的墓碑或本地代数拦截。发送队列满、回包丢失或进程退出时，供应端通过到期回收。HTTP 缺少租约路由或明确达到容量时，选择沿用既有复制接口。响应超过单帧预算时使用分页。

`dwe_world_supplier_replica_leases` 显示供应端活跃租约数。请求端的 `dwe_world_retained_regions` 与 `dwe_world_retained_observer_refs` 用于核对共享和释放。 [真实进程验收](../benchmark/phase-9-supplier-replica-leases.md)
