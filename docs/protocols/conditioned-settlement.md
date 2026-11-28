# 跨实体读条件结算

`profile.ConditionedRuntime` 提供一次权威源实体观察和一次目标组件写入。调用方从公开视图计算业务结果，并将读取锚点、目标版本和计算结果绑定到同一个操作 ID。此原语可用于 MMO 单目标攻击等交互，业务公式由 Profile 提供。

## 读条件与提交

1. `ObserveCommandSource` 返回源实体的公开视图和锚点。持久 Mesh 在一条线性一致的有界批量读取中获取 canonical 实体、当前成员和拓扑。源记录必须处于活跃几何，当前成员的进程代与记录一致。只支持逐键读取的适配器及超出批量读取上限的请求返回功能不可用。冻结、失效或删除的实体无法签发锚点。
2. `ApplyConditioned` 只接收对另一实体的单组件写入或删除，调用方必须给出目标状态版本或公开视图版本。目标权威节点验证来源的 namespace、canonical 记录修订号、所有权 Epoch、随机 fencing token 的 SHA‑256 摘要、进程成员修订号和拓扑修订号，再构建目标状态。
3. 同一存储事务比较源记录、源成员、拓扑、目标记录、目标成员及回执缺失。源和目标共用成员时只比较一次成员键。事务同时写目标状态、相关索引和回执。事务成功是持久结算的线性化点。独立重新初始化的同名存储即使修订号相同，也无法通过原随机 fencing 摘要的比较。本地 Space 在同一写锁中比较源状态版本、所有权 Epoch 和拓扑，并应用目标命令。
4. 条件失效返回版本冲突。调用方可以用原 ID 和完整请求查询或重试。新的观察和业务计算使用新 ID。

## 路由与重放

Mesh 使用要求内部凭据的 `/internal/v3/profile/conditioned/source`、`/internal/v3/profile/conditioned/apply` 和 `/internal/v3/profile/conditioned/routed`。入口读取目标当前路由，目标节点以该进程的 fencing 身份提交。混合升级时缺少所需路由返回功能不可用。同一套 `command:` 回执键覆盖普通和带条件的命令，重复 ID 只能匹配同一载荷。

收到确认或成功响应丢失后的重放优先检查回执，即使源实体已移动、迁移或退出。对于确认失败的事务比较，只查同一 ID 的回执。对于未知结果，调用方保留原操作 ID、锚点和目标命令。MMO 在玩家会话中保留该载荷，Mesh 在持久存储中保留成功回执。网关进程重启后的请求恢复依赖未来的持久会话意图存储。多实体写入由玩法层协调。

内置 `profile.Local` 默认启用此能力。远程 Mesh 和自定义 Runtime 以原有方式运行，设置 `mmo.Config.RequireConditionedStrikes` 可要求带条件结算。部署时使用 `gatewayd -require-conditioned-strikes` 开启持久 Mesh 的严格结算。启用后，目标 Worker 缺少所需协议时返回服务不可用。

## 验证

定向 Go 竞态测试覆盖源移动、迁移、成员替换、拓扑改写、目标比较失败、旧命令回执冲突、同名独立后端拒绝旧锚点、混合版本拒绝和丢失成功回复。原生 etcd 3.7.1 验证了持久结算成功但返回未知结果，迁移源实体后，同一操作从回执定位且目标状态只变更一次。

```sh
go test -race ./internal/authority ./internal/meshnode ./profiles/mmo -run '^Test(NativeConditioned|Conditioned|Strike)'
```

将 `DWE_TEST_CONDITIONED_ETCD` 指向隔离的原生 etcd 测试实例可同时运行持久后端用例。

真实 Gateway 只配置西侧入口，成功提交对东侧权威实体的攻击。攻击者移交后重放原请求，目标的规范修订保持，持久日志确认一条攻击回执。 [决策](../adr/0030-cross-authority-conditioned-settlement.md) · [原生验证](../benchmark/phase-9-conditioned-settlement-verify.txt)
