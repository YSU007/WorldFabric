# Ghost 复制（Phase 2/3 设计）

帧头包含 World、Space、EntityID、源 AuthorityEpoch、订阅代数、状态版本及基线版本。Snapshot 建立基线，Delta 只能作用于相同代数、Epoch 和 BaseVersion。旧帧丢弃，版本缺口请求重新同步。Remove 记录墓碑并屏蔽同一已结束订阅的迟到帧。

同实体同目标的多订阅共用投影，引用归零才移除。过期 Ghost 可清理并从新代数重建。可靠控制消息有界排队，满时标记共享区域失步并重新拉取快照。瞬时坐标使用最新值覆盖。业务投影与位置采用独立版本。

Phase 3 的 v1 HTTP 主体使用源进程 incarnation 作为 Generation。每个区域快照确定初始 Sequence。Delta 声明 Base 与结束 Sequence，按实体 ID 返回该段内最终的公开状态或删除，空 Delta 也可推进游标。各实体更新继续携带 Epoch 与视图版本。未保留的 Base、源进程换代与远端失步触发完整区域快照。
