# 跨区实体命令（Phase 3/4 设计）

请求带 Target、CommandID、预期 AuthorityEpoch、操作类型、截止时间与授权上下文。客户端与内部网络使用独立认证域。定位服务可命中缓存，目标收到命令时应校验权限、权威和业务前置条件。陈旧路由返回重定向。瞬态错误用原 CommandID 重试，结果不确定通过回执查询。

已处理结果、状态更新和消息出站记录原子提交。跨多个权威域使用显式协调器、预留提交、补偿或事务存储。业务聚合给出隔离级别与失败语义。

Phase 3 的 v1 请求包含目标、路由到的原进程 incarnation、Cell 和权威 Epoch。该版本支持跨节点命令和路由缓存。Phase 4 的 v2 请求使用调用者提供的 CommandID，并在持久提交边界校验实体和成员 fencing。

## 已实现的受信节点键控创建

持久 Worker 提供 `POST /internal/v3/spawn` 与 `POST /internal/v3/spawn/lookup`。两者要求内部 Mesh 凭据。请求只传 `id` 和实体 `spec`。Worker 根据配置的 World、Space 和服务端创建协议确定作用域。调用者在结果未知时保留原 ID 和参数。业务客户端继续使用原 `/v1/spawn`。

首次创建在同一 CAS 提升实体 ID 高水位、写入实体、工作索引与创建回执。规范化摘要覆盖完整 Spawn Spec。相同键和参数从任何能访问权威存储的配置 Worker 查到同一个 EntityID。同键参数变更返回冲突。回执跨路由变更、进程重启和实体删除保留，结果只表明创建历史。会话授权与当前实体权限需要各自的校验。

`profilemesh.Runtime.SpawnKeyed` 可在工作节点响应丢失后从其他配置入口查询回执。访问首次创建的目标仍按当前位置和已发布拓扑路由。RPC 边界仍使用实体和成员围栏。Gateway 的现有 Join 保持原接口，持久会话领取进入后续实现。

## MMO 守卫速度路由

网关优先从已配置的入口接触实体的当前权威。缓存缺失或过期时，网关先通过受信的 `POST /internal/v3/entity` 刷新所有者提示，并核对实体 ID 与 URL 格式。配置内的权威 Worker 接收 `POST /internal/v3/profile/guarded-velocity`。所有者在配置外时，提供提示的已配置 Worker 接收 `POST /internal/v3/profile/guarded-velocity-routed`，读取线性一致的权威记录后本地执行或向当前所有者的本地端点转发一跳。网关只向配置中的入口发请求。

两个命令路径只接受内部令牌，使用同一请求结构和原 CommandID、实体命令及 Profile 条件。Worker 在同一权威读取和 CAS 中校验业务条件、已持久化回执与围栏。调用方最多在明确的未提交陈旧权威响应后刷新一次路由。迁移仍指向同一冻结节点时，把冲突返回调用方。超时、未知提交、格式错误和 5xx 停止自动重试。兼容能力码的识别如下。

- 提示缺失时，可使用旧 Profile 的 View 与普通命令路径。
- 已配置入口返回标准缺少路由响应时，按入口和命令路径退避。
- 支持转发的入口确认目标没有本地守卫路由时，返回 `501 guarded_velocity_unsupported`，允许旧 Profile 路径。
- 旧兼容路径的预检与写入存在并发窗口。混合版本全部升级后可避免这个窗口。刷新、守卫及单跳转发都拒绝 HTTP 重定向。
