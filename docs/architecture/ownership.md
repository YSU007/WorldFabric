# 权威目录

AuthorityKey 包含 World、Scope 和 ObjectID。Authority 记录 NodeID、CellID、Epoch、FencingToken 与授权状态。Resolve 返回版本化路由；Transfer 使用来源凭据、目标就绪证据和更改 ID 原子推进权威。

权威提交的数据、幂等记录与 outbox 在同一事务执行；提交时校验当前 token 与预期版本。跨存储部署只有在存储后端也能原子禁止旧权威提交时才合格。考虑采用同一事务存储承载目录键与写入，避免每帧单独向协调器查询。只读查询不提供结算权。

Phase 1 在 Space 内通过单写入边界保证一致。跨进程契约见[迁移协议](../protocols/authority-handoff.md)。
