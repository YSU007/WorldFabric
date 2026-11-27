# 跨区实体命令（Phase 3/4 设计）

请求带 Target、CommandID、预期 AuthorityEpoch、操作类型、截止时间与授权上下文。客户端与内部网络使用独立认证域。定位服务可命中缓存，目标收到命令时应校验权限、权威和业务前置条件。陈旧路由返回重定向。瞬态错误用原 CommandID 重试，结果不确定通过回执查询。

已处理结果、状态更新和消息出站记录原子提交。跨多个权威域使用显式协调器、预留提交、补偿或事务存储。业务聚合给出隔离级别与失败语义。

Phase 3 的 v1 请求包含目标、路由到的原进程 incarnation、Cell 和权威 Epoch。该版本支持跨节点命令和路由缓存。Phase 4 的 v2 请求使用调用者提供的 CommandID，并在持久提交边界校验实体和成员 fencing。

## 已实现的受信节点键控创建

持久 Worker 提供 `POST /internal/v3/spawn` 与 `POST /internal/v3/spawn/lookup`。两者要求内部 Mesh 凭据。请求只传 `id` 和实体 `spec`。Worker 根据配置的 World、Space 和服务端创建协议确定作用域。调用者在结果未知时保留原 ID 和参数。业务客户端继续使用原 `/v1/spawn`。

首次创建在同一 CAS 提升实体 ID 高水位、写入实体、工作索引与创建回执。规范化摘要覆盖完整 Spawn Spec。相同键和参数从任何能访问权威存储的配置 Worker 查到同一个 EntityID。同键参数变更返回冲突。回执跨路由变更、进程重启和实体删除保留，结果只表明创建历史。会话授权与当前实体权限需要各自的校验。

`profilemesh.Runtime.SpawnKeyed` 可在工作节点响应丢失后从其他配置入口查询回执。访问首次创建的目标仍按当前位置和已发布拓扑路由。RPC 边界仍使用实体和成员围栏。Gateway 的现有 Join 保持原接口，持久会话领取进入后续实现。

## MMO 守卫速度路由

配置了当前权威 Worker 入口时，Gateway 优先使用 `POST /internal/v3/profile/guarded-velocity`。缓存缺失或过期时，Gateway 通过受信的 `POST /internal/v3/entity` 取回当前实体的所有者提示。守卫调用收到明确的陈旧权威响应后，最多刷新一次。重试沿用原 CommandID 和条件。迁移中仍指向同一冻结节点时，将冲突返回调用者。守卫写入的未知提交、5xx 和第二次陈旧权威响应直接返回。Worker 在同一权威读取和 CAS 中检查业务条件、回执及围栏。

旧 Worker 明确返回通用 404 后按入口退避。成功读取缺少所有者提示，或提示的所有者未配置为 Gateway 入口时，保留原 Profile 的 View 与普通命令兼容路径。这个路径的业务预检与写入之间存在并发窗口。提示只允许选择已配置入口，刷新和守卫调用禁止 HTTP 重定向。
