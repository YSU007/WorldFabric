# MMO Profile

MMO 通过共享 `profile.Runtime` 驱动本地或持久 mesh。模拟流程包括固定 Tick、速度积分、NPC 巡逻、圆形 AOI 滞回、权限检查和远程战斗意图。默认 Tick 为 50ms，本地部署由 Profile 步进，mesh 由 Worker 执行权威移动。NPC 控制使用状态版本 CAS，无需为每次速度调整创建持久业务回执。

## 会话与迁移

`gatewayd` 持有会话和观察游标，Worker 持有权威实体。Gateway 使用稳定 EntityID 定位当前权威，跨 Cell 移交由 [fencing 协议](../protocols/authority-handoff.md)保护。旧节点退出后，已建立的会话可以通过其他 Worker 继续输入。Gateway 进程重启后本地已领取会话与观察游标需重新建立。

| 请求 | 授权 | 用途 |
|---|---|---|
| `POST /v1/join` | Join bearer | 指定名字和出生位置，返回 EntityID 和单独会话 token |
| `POST /v1/input` | 会话 bearer | 指定幂等意图 ID 和速度向量 |
| `POST /v1/strike` | 会话 bearer | 指定幂等意图 ID 和目标 EntityID |
| `POST /v1/observe` | 会话 bearer | 确认可靠帧、拉取新位置或要求重同步 |
| `POST /v1/leave` | 会话 bearer | 移除实体、关闭会话 |

Gateway 只用服务器绑定的实体处理输入。可见性规则检查每一个候选实体，随后只发布公开投影。近战先读攻击者和目标的权威视图，检查生命值和距离，再提交目标伤害及幂等回执。内置本地运行时同时校验源权威锚点和目标公开版本。持久 Mesh 默认保留目标版本校验，使用 `gatewayd -require-conditioned-strikes` 可要求同事务校验源锚点和目标版本。跨多个权威的多实体写入由玩法协调协议承载。 [跨实体结算协议](../protocols/conditioned-settlement.md)

## 复制

- 使用 `ack` 确认可重放的可靠帧。发生断线、帧序列丢失或 ACL 撤回时以 `resync` 请求新基线。收到 `reset` 时清空本地观察集。
- 位置以 `position_sequence` 编号，可跳过已过时的帧。实体版本随位置一起发送。可靠帧在未确认时重放，位置可以更新。每会话限制可跟踪实体数、帧字节数和在途请求数。网关通过 `-max-visible` 设置观察集合上限。可见性和滞回生效后，优先保留观察者与距其最近的授权实体。帧尺寸过大继续通过背压处理。
- `mmo.Interpolator` 为单实体保留两个位置样本，支持按本地接收时间延迟插值。在离开视野、基线重置和传送时清空缓冲。

同一模拟帧中有多个观察者时，可以调用 `Game.OpenObservationFrame`，然后用同一个帧逐个执行 `Observe`。帧对公开空间状态建一次只读点索引，按滞回和权限过滤，并在有预算时查询精确最近集合，以实体 ID 决定等距顺序。每次观察返回独立的组件副本。迁移期间若活跃观察者未出现在帧中，该次观察回退到独立权威查询。推进模拟或修改权限后应采集新帧。独立网关请求仍按各自的时间查询。大范围 Mesh 采集超出单帧限制时使用[有界分页](../protocols/aoi-subscription.md)。

本地运动示例运行 `go run ./examples/mmo_world`。[容器部署](../../deployments/mmo/README.md)提供持久 mesh 网关。默认仅启用示例的移动、巡逻和近战。持久 Worker 可启用[静态速度碰撞](simulation.md#速度碰撞)。动态物体碰撞、导航、复杂 AI、跨权威战斗事务和网关进程级会话接管仍需实现与验收。

`gatewayd -session-idle-ttl=10m` 可启用进程内空闲会话回收。零值保留显式 Leave。Token 过期时立即停止接入。清理沿当前权威路由重试每个实体的同一 Leave 操作，只有确认成功或实体已不存在后才释放会话槽位。正在处理的请求持有单会话锁，后台扫描跳过该会话。该机制覆盖存活网关已经收到玩家 EntityID 时的断线或旧版 Join 响应丢失。

## 持久预留与领取

持久 Mesh 可在 `gatewayd` 设置 `DWE_JOIN_RECOVERY_SECRET` 和正的 `-join-reserve-ttl`。Secret 使用 32 随机字节的十六进制表示，同一测试世界的 Gateway 更换时保留。普通 `/v1/join` 仍可使用。

客户端调用 `POST /v2/join` 时，以 Join bearer 授权，并在 `Join-Recovery-Key` 传独立生成的 32 字节随机值，采用无填充 Base64URL 编码。请求体沿用 v1 的名字和出生位置。客户端应保留该私钥直到预留结果明确。返回包含 `entity`、`token`、`deadline` 和 `claim_required`。响应丢失时，用相同凭据、恢复键和请求重试，会返回原实体和原截止时刻。

客户端以返回的 token 调用 `POST /v2/claim`，请求体为空或 `{}`。领取完成后，原输入、观察、攻击和 Leave 接口接收该 token。实体与预留期限在首次创建时同事务提交，权威节点在到期时执行 Despawn。领取及定时器撤销在同一 fenced CAS 中执行。到期或实体已经删除时返回 410。不匹配的请求或已由其他接入进程领取的预留返回 409。Gateway 的同一代可重试未知领取结果。

未领取实体可以按正常公开投影进入空间视图，其 token 在领取前不能发送业务操作。Gateway 重启可接续未领取的预留。已领取的会话仍绑定其领取进程，进程级恢复需要持久化会话、业务意图和观察进度。

本地 MMO 示例先跨 Cell 命中 NPC，随后演示角色移动、权威移交和 AOI。 [示例验证](../benchmark/phase-9-cross-cell-profile-demos.txt)
