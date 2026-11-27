# 权威目录

AuthorityKey 包含 World、Scope 和 ObjectID。Authority 记录 NodeID、CellID、Epoch、FencingToken 与授权状态。Resolve 返回版本化路由。Transfer 使用来源凭据、目标就绪证据和更改 ID 原子推进权威。

权威提交的数据、幂等记录与 outbox 在同一事务执行。提交时校验当前 token 与预期版本。跨存储部署只有在存储后端也能原子禁止旧权威提交时才合格。考虑采用同一事务存储承载目录键与写入，避免每帧单独向协调器查询。只读查询不提供结算权。

Phase 1 在 Space 内通过单写入边界保证一致。跨进程契约见[迁移协议](../protocols/authority-handoff.md)。


持久 Worker 可在同 Cell 内合并固定步长移动。事务同时比较成员修订、拓扑修订与每个实体的修订，并使用存储确认的修订更新复制投影。批次最多 32 条，受独立字节预算约束。计时器到期、移交和恢复仍走原有单实体权威路径。明确的 CAS 冲突可以拆批隔离陈旧项；结果未知时当前 Tick 停止重试该批，后续通过线性一致读获取状态。
