# 显式权威移交

为启用了 `durable_sticky_ownership` 的持久世界提供单实体运维移交。初始空间拓扑保持固定。授予目标 Worker 实体的权威后，位置和空间 Cell 保持原值。目标 Worker 可以接管位于其他几何 Cell 的实体。

向任意 Worker 发送 `POST /v3/authority/offload`，使用管理员凭据。请求字段包括 `migration_id`、`entity_id`、`source_epoch`、`target_node` 和 `target_cell`。目标必须是另一当前注册且已分配的 Worker，目标 Cell 使用其权威分配。入口按实体当前权威转发。目标通过专用的已认证 Ready 协议确认，并在 CAS 中校验成员、拓扑及规范记录修订。

移交准备封存源实体状态和原定时器。提交同一事务切换权威、递增 Epoch、产生新 fencing token，并保存终态。组件、位置、状态版本和定时器列表保持原值。旧 Worker 会停止发布该实体的权威投影。原有客户端路由可在权威切换后重新定位实体。

结果报告原请求、源和目标身份、终态、目标 Epoch、GeometryVersion 以及终态修订。终态由 `COMMITTED` 或 `ABORTED` 表示，均使用 HTTP 200。源 Worker 缺少移交协议时返回 501。目标缺少移交 Ready 协议时，未就绪的移交可安全终止。变更已经使用的 ID 的来源 Epoch 或目标会返回 409。首次请求超时或结果未知时，按原参数重试。相同请求在后续移交后仍返回原终态。已确认终止的请求使用新 ID 发起另一次移交。

存储使用 `offload-v1:<migration_id>` 区分显式移交，与原有迁移状态机和终态记录兼容。可在 `worldctl inspect-migration` 中用完整存储 ID 查看证据。参与新移交的源和目标 Worker 需要支持本协议。

```sh
go test -run '^TestNativeStickyAuthorityOffloadPreservesGeometryAndTimers$' ./tests/distributed
```
