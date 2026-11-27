# 区域订阅（Phase 2/3 设计）

服务器订阅键为 World、Space、RegionKey、ProjectionKey 和拓扑代数。观察者关联生成引用，零到一建立订阅。最后一个观察者离开时取消已有代数。投影按共享区域缓存，之后逐观察者授权与 LOD。

Snapshot 携基线序列。可靠 Enter/Snapshot/Leave 与状态差量带单调序列。移出视野记录 tombstone，旧更新不应重建已离开对象。漏掉可靠帧触发 Resync。瞬时更新使用独立序列和发送预算。Phase 1 仅提供本地观察游标和整批快照重建。
