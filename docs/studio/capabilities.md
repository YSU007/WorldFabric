# 能力审计

| 能力 | 分类 | 源码与验证入口 |
| --- | --- | --- |
| 世界、空间、矩形 Cell 拓扑、Chunk 寻址 | 已实现。Management 可检查实际地图 Chunk 的版本和载荷长度，适用于进程内及持久 Worker | `engine/world/{world,topology,chunk}.go`、`tests/integration/multi_cell_test.go`、`tests/distributed/chunk_boundary_test.go` |
| 进程内 Real、空间归属、版本、权威与 Epoch | 已实现，需要原子化观测入口。权威主体是逻辑 Cell | `engine/world/{query,cell,ownership}.go`、`engine/world/ownership_test.go` |
| Worker 权威、etcd 恢复、持久定时器和回执 | 已实现，具有不同运行模式。需要通过 Worker 或持久权威服务作受限检查 | `internal/authority/{store,timer,migration_status,receipt_inspection}.go`、`tests/distributed/{authority,standby_failover,checkpoint_receipts,migration_status}_test.go` |
| Sticky Authority | 进程内由 OwnershipPolicy 提供。持久模式采用独立放置协议与配置 | `engine/world/ownership.go`、`docs/adr/0031-durable-sticky-ownership.md`、`tests/distributed/sticky_ownership_test.go` |
| AOI 与 Ghost | 已实现。玩家 AOI 带权限和游标。进程内和跨 Worker Ghost 使用不同生命周期 | `engine/world/{observer,ghost_interest}.go`、`profiles/mmo/observe.go`、`internal/gateway/observation.go`、`tests/distributed/boundary_ghosts_test.go` |
| MMO 移动与 SLG 行军 | 可通过正式 Profile 命令复用。SLG 存储锚点和按服务端时钟投影的位置语义不同 | `profiles/mmo/game.go`、`profiles/slg/{march,march_control,camera}.go`、`examples/{mmo_world,slg_world}` |
| 过程诊断 | Mesh 进程已有独立 ops HTTP、Prometheus 和 OTLP。采集各节点需要显式配置 | `internal/ops/server.go`、`internal/meshnode/metrics.go`、`docs/architecture/observability.md`、`tests/distributed/worker_trace_test.go` |
| 节点拓扑 | 目录与版本化 Cell 拓扑可用。Gateway 持有会话，进程内模式没有远端 Worker | `internal/meshdir`、`protocol/mesh/topology.go`、`cmd/{coordinatord,worldd,gatewayd}` |
| 统一生命周期流、集群级快照、确定性重放 | 需要额外工程。现有观察帧、状态版本、计时器结果和持久迁移状态分别提供局部证据 | `engine/world/space.go`、`protocol/mesh/{observation,replica}.go`、`internal/authority/migration_status.go` |
| 容量与隔离故障 | 仓库含真实进程试验和负载生成器。Studio 仍需受限编排入口和资源配额 | `cmd/bot`、`internal/workload`、`tests/{distributed,chaos}`、`deployments/{mesh,authority,ha,mmo}`、`docs/benchmark/methodology.md` |

源码审计覆盖仓库现有架构、ADR、运行入口及 CI。运行证据随实施更新，见 [实施状态](implementation-status.md)。

## 完整平台初始审计

本轮按 `3cb9204` 复核源码，并与原始附件《WorldFabric Studio — Master Implementation Prompt》§3、§6–§7、§10–§17 和完整契约 §4、§7–§18 交叉核对。以下分类以该能力在 Studio 及相应 Runtime 模式中的交付范围为准。独立引擎已有的基础列入实现边界。

| 能力 | 分类 | 当前实现和验收层级 |
| --- | --- | --- |
| 管理 v1、能力发现、作用域与实体分页 | Implemented and Verified | `management/{v1,local,worker}` 提供正式 HTTP 入口。Go 契约和双 Worker 检查。V2、V3。 |
| 独立 Server 和 Web | Implemented and Verified | `cmd/studiod` 启动真实 Runtime 接入，Chromium 通过地图和检查流程。V4。 |
| Local 与 Mesh Snapshot / Delta、重连 | Implemented and Verified | `management/v1/observation.go` 与 `internal/studio/stream.go`。先收到真实 Snapshot，再应用 Delta；支持重连。V2、V3、V4。 |
| World Explorer、Entity Inspector、Cell/Chunk/Worker、权威、AOI/Ghost | Partially Implemented | 现有地图与组件检查有浏览器证据。玩家 AOI、Ghost 支持范围依模式；部分图层、跨工作空间联动待验证。 |
| MMO 与 SLG Sandbox、Sticky Authority | Implemented and Verified | 真实 Profile。SLG 本地模式验证跨空间 Cell 保持权威。引擎另有特定持久 Sticky 部署，Studio 场景仍以能力声明为准。V4、V6。 |
| 多 Worker 观测与持久回执 | Implemented and Verified | 配置名单内 Worker 合并，检查权威从持久存储读取。双进程移交、定时器和重启有证据。V3。 |
| Cluster Explorer 与 Profiler | Partially Implemented | 持久 Worker 的真实布局、接管角色、版本和就绪状态可直接查询。单一 Worker 失联时仍显示其余来源，已验浏览器事件联动。Profiler 已显示真实 Go 进程用量和暂停分布。Gateway 的管理连接与会话指标也已验证。Coordinator 的真实目录就绪、登记和授予数已验证。持久 Worker 的真实 etcd 客户端端点和失联恢复已验。Router、存储集群全量成员发现、网络连通及系统资源诊断待补。V16、V17、V20、V21、V24、V25。 |
| 原生 Runtime 生命周期和 Timeline | Partially Implemented | 首发有视口推导与局部 Timer。当前覆盖持久移交、定时器、命令、备用接管、持久 Mesh 边界 Ghost 和区域订阅，以及进程内的实体、Ghost 和观察游标。真实测试覆盖续读、订阅配额和代际恢复。已验证真实 Gateway 授权投影的 AOI 进入、离开及重新同步。其他运行模式剩余事件待补。V2、V3、V4、V10、V12、V13、V18、V21。 |
| Trace 与因果查询 | Partially Implemented | 持久 Worker 已支持可选的有界 Span 保留、独立 Management 查询和 Studio 瀑布图。真实跨 Worker 用例验证事件与 OTLP 关联、事务 Span 和命令或迁移搜索。Gateway 的真实 AOI 与输入 Trace 已与 Worker 聚合验证。完整失败诊断及关键路径待补。V5、V14、V15、V22。 |
| Scenario Framework 与 Test Lab | Partially Implemented | 公共 Go 注册、能力检查、步骤、断言、证据及套件共用同一执行器。Studio、wfctl 和独立 Go 入口已验。更多回归场景和托管 CI 证据待补。V27–V30、V37。 |
| Chaos Lab | Partially Implemented | 在隔离真实 Worker 和 etcd 中已验证崩溃、重启、Standby 接管、围栏、定时器和存储恢复。仍需补迁移中断及网络故障。V31–V35。 |
| Load Lab 和 Studio 规模验收 | Partially Implemented | 真实进程内 Runtime、Management HTTP、Studio 已连接和实时 WebSocket 已完成本机分级对照。当前阶段、已验证样本、实际取消及有界报告历史已验。真实 AOI 观察者、半径、进入、更新和离开也可配置及测量。分布式配置和长期预算见验收矩阵。V36、V50、V133、V134。 |
| Observation Replay | Partially Implemented | 有界录制含真实 Snapshot、Delta、原生事件、指标与 Trace 引用。浏览器和 CLI 校验完整性、兼容和历史定位。长期保留待补。V38、V39。 |
| Deterministic Simulation Replay | Partially Implemented | 固定 Tick 单进程场景可用真实 Runtime 重执行并定位首个差异。分布式调度不在当前确定性范围。V40。 |
| 跨进程 Trace、故障恢复和真实持久移交在 Local | Unsupported in Current Runtime Mode | 进程内没有远程 Worker、etcd 或租约。使用真实持久 Worker 验证。 |
| 管理写、生产及多实例 | Partially Implemented | Production Management 与 Studio 已验证 TLS、mTLS、受限读取、相同实体 ID 的实例切换和授权暂存拓扑取消。其他管理动作和多 Mesh 集群待补。V42–V45。 |
| wfctl 与第三方工具、AI 扩展 | Partially Implemented | wfctl 共用正式 Management、场景、回放及基准接口。已验持久 Mesh、TLS 和授权操作。扩展文档及剩余能力待补。V37–V45。 |
| CI、部署和双语文档 | Partially Implemented | 当前 CI 有 Studio、引擎、部署和 Chromium。完整平台入口、验证矩阵及文档随阶段更新。 |

完整的验收链见 [矩阵](acceptance-matrix.md) 和 [运行证据](verification-evidence.md)。

## 当前复核

下表汇总有明确实现边界的复核证据。每项保留代码、接口、单元或契约测试、真实集成、浏览器以及性能或安全证据的实际层级。逐条最新状态见 [验收矩阵](acceptance-matrix.md)。

| 能力 | 分类 | 证据层级和实际边界 |
| --- | --- | --- |
| 原生生命周期 | Implemented and Verified | Go Journal 和独立 Management 契约，持久 Coupled、Sticky、固定 Worker、独立和持久 Gateway 及 SLG 真实源。Chromium 按实际节点、时间、迁移和 Trace 打开。V2、V3、V66、V230、V233、V248、V251。 |
| Trace 与因果 | Implemented and Verified | 一个 OpenTelemetry 采集链。独立查询和真实存储调用、Gateway、跨 Worker Trace、部分来源和过期均已验。V14、V15、V22、V62、V115、V116。 |
| 正式管理写入 | Implemented and Verified | 独立 mTLS、wfctl 和浏览器通过实际拓扑、定向迁移、Worker 准入、退役和排空、实体移除、录制和诊断动作。按正式支持范围管理已配置 World。 [V352](verification-evidence.md#v352-正式世界管理组合) · [V355](verification-evidence.md#v355-授权采集与能力边界) |
| 持久 World 的全局启停 | Unsupported in Current Runtime Mode | 正式运行时在部署绑定的 World 内提供控制。个别 Worker 和 Sandbox 的生命周期各有独立语义。 [ADR-009](decisions/ADR-009-durable-world-provisioning.md) |
| 托管 CI 场景报告上传 | Implemented but Unverified | CI 已声明 Linux 场景执行和报告上传，上传路径与本地真实 Linux 报告逐项一致。托管执行及上传仍无观察证据。V241。 |
| Hosted CI 当前工作树验收 | Blocked by Environment | 当前工作树未发布，配置的远端托管工作流没有当前工作树的执行对象。继续使用 Linux 和锁定工具链独立运行验证命令。V241。 |
| Fixed Mesh Gateway 玩家发现 | Unsupported in Current Runtime Mode | Gateway 加入需要持久发现及权威读。固定无持久 Worker 的原生观测仍支持正式 Management。独立 Gateway 与持久 Gateway 有真实玩家观察。V175、V251。 |
| 确定性分布式调度 | Blocked by Runtime Limitation | 当前确定性重放使用真实本地固定 Tick Runtime。多 Worker 网络交错、故障和持久租约结算的完整输入排序未记录。V40。 |
| 运行中注册和移除持久 World | Missing | Runtime 进程按配置启动固定 World 与 Space。进程内 World 初始化由 Profile 或 Sandbox 管理。正式 Management 已支持变更现有 World 的实际拓扑。V244。 |
| 规模与稳定性 | Partially Implemented | 本机三档真实 Runtime 和浏览器样本、可选百万实体和两条实测持久观察流已验证。持久写入的存储占用与驻留继续跟踪。V168、V199、V218、V232、V239。 |

## 工作空间的实际来源与验收

工作台从当前连接和 Space 读取能力。外层连接状态用于无法访问、拒绝和等待首次基线。可读工作空间分别显示自己的装载、空结果、来源异常或过期状态。Sandbox 实验仅在服务端提供对应编排能力时可用。

| 工作空间 | 运行来源与实际验证 | 适用边界 |
| --- | --- | --- |
| World Explorer | 独立 worldd 与嵌入式世界的正式 Snapshot、Delta、选择、图层、跟随及断线基线。 [V340](verification-evidence.md#v340-本地和持久-mesh-浏览器回归) | 地图范围和响应预算来自当前视口能力。 |
| Entity Inspector | 真实持久 Authority、Ghost、Epoch、计时器和回执。生产切换及拒绝会移除无权读取的详情。 [V302](verification-evidence.md#v302-生产读取权限与显示缓存) · [V344](verification-evidence.md#v344-边界-ghost-热点浏览器复验) | 公开组件和精确查询按 Profile 与当前主体授权。 |
| Cluster Explorer | 实际持久成员、Worker 连接和独立范围。失联后 Alpha 与 Beta 各保持独立读写证据。 [V260](verification-evidence.md#v260-真实存储文件与有效占用) · [V311](verification-evidence.md#v311-双集群的实例管理范围) | 按连接配置或 Runtime 发现来源显示。 |
| Event Timeline | 原生事件、同范围 Cursor、正式 Gap、重新取样和暂停状态下的授权清理。 [V302](verification-evidence.md#v302-生产读取权限与显示缓存) · [V345](verification-evidence.md#v345-management-trace-关联查询) | 采样推导和 Runtime 原生来源分别显示。 |
| Trace Explorer | 持久命令、关联查询、真实 Span、真实授权拒绝与授权空结果。 [V346](verification-evidence.md#v346-共享-trace-id-与拒绝恢复) | 原生关联与 Span 受各自采样和留存范围约束。 |
| Profiler | 实际 Worker 来源、时间窗口、过期、拒绝清除、Cell 与 Ghost 热点。 [V294](verification-evidence.md#v294-实体到真实节点与指标) · [V302](verification-evidence.md#v302-生产读取权限与显示缓存) · [V344](verification-evidence.md#v344-边界-ghost-热点浏览器复验) | 浏览器渲染观测有独立口径。 |
| Playground | 本地 MMO、SLG、Sticky、AOI 与 Ghost，隔离大场景和实际恢复预设。 [V333](verification-evidence.md#v333-真实-aoi-与大型世界预设) · [V334](verification-evidence.md#v334-故障恢复预设和执行边界) | 受管进程依赖 Sandbox 实验二进制。 |
| Test Lab | 真实注册、隔离运行、步骤进度、失败和取消、结构化报告，以及同一执行器。 [V335](verification-evidence.md#v335-playground-之后的浏览器回归) | 独立 wfctl 或 CI 复用同一场景，托管产物另验。 |
| Chaos Lab | 持久 Worker 崩溃、重启、备用接管和受控传输。浏览器保留实际故障时间、结果和审计。状态流中断时标记已接收记录可能过期，并自动重读进度或审计。 [V391](verification-evidence.md#v391-chaos-浏览器状态及时效) [V310](verification-evidence.md#v310-真实-mesh-故障及负载工作空间) · [V334](verification-evidence.md#v334-故障恢复预设和执行边界) | 资源由隔离编排组件创建并登记。 |
| Load Lab | 实际入口、进度、完成、取消与回执；进程内及持久 Mesh 的对照样本。 [V310](verification-evidence.md#v310-真实-mesh-故障及负载工作空间) · [V333](verification-evidence.md#v333-真实-aoi-与大型世界预设) | 使用显式实体、观察者与持续时间预算。 |
| Recording & Replay | 真实观察录制、摘要、导入等待及完整性，模拟重放固定 Tick 状态差异。 [V323](verification-evidence.md#v323-生产-replay-作用域与授权) · [V335](verification-evidence.md#v335-playground-之后的浏览器回归) · [V337](verification-evidence.md#v337-实际-录像导入等待) | 生产录像绑定当前授权来源，受支持的模拟重放为单进程固定 Tick。 |
| World Administration | 检查连接、World、Space、实际拓扑、独立授权、确认、提交回执和审计。 [V291](verification-evidence.md#v291-生产退役与控制组合) · [V314](verification-evidence.md#v314-管理作用域拒绝与复查) | 在正式 Runtime 协议支持范围内操作。生产进程的部署及 World 的全局生命周期由部署边界管理。 |


## 工作空间状态与证据

顶部状态和观察底栏覆盖当前连接的等待、断线、过期、错误和 scope 拒绝，切换实例、World 或 Space 从独立基线重新读取。授权内的工作空间仍根据各自实际源的请求状态显示结果。按运行模式无法请求的能力会在作用域、控制动作或工作台入口体现。各工作空间独立验证的状态如下。

| 工作空间 | 等待、空结果、时效及操作证据 |
| --- | --- |
| World Explorer | 观察新基线与地图模块独立加载。未授权时卸载实际世界；已断开的投影标记过期，重连后取实际 Snapshot。 [V312](verification-evidence.md#v312-渲染就绪与管理观测) · [V401](verification-evidence.md#v401-production-连接目录重新读取) |
| Entity Inspector | 按真实实体延迟精确读取。无选择、已失联的详情、读权限拒绝及恢复单独处理。日志复核实际记录及凭据。 [V302](verification-evidence.md#v302-生产读取权限与显示缓存) · [V344](verification-evidence.md#v344-边界-ghost-热点浏览器复验) |
| Cluster Explorer | 拓扑按节点实际就绪、连接、最后采样和不可用来源显示。仅发现配置布局时注明来源。空连接、实时停止或启动由已管理节点真实复验。 [V368](verification-evidence.md#v368-持久-mesh-与实验工作空间) |
| Event Timeline | 原生来源等候、筛选无结果、缺口恢复、来源不可用和暂停状态下的权限清理均依靠真实数据。 [V302](verification-evidence.md#v302-生产读取权限与显示缓存) · [V408](verification-evidence.md#v408-工作空间状态与来源) |
| Trace Explorer | 真实查询加载、拒绝和空结果。查询完成后按缺失 Span、留存和时钟范围说明完整性。 [V346](verification-evidence.md#v346-共享-trace-id-与拒绝恢复) |
| Profiler | 指标加载、没有样本、失联成员、过期采样、独立误差和权限范围。拒绝时清除实际采样。 [V294](verification-evidence.md#v294-实体到真实节点与指标) · [V302](verification-evidence.md#v302-生产读取权限与显示缓存) |
| Playground | 目录加载、空定义、失败后手动重试、已有场景实际输入和确认。服务端 Sandbox 范围限制实验。 [V363](verification-evidence.md#v363-真实-workspace-加载与复验) |
| Test Lab | 目录和可用套件、无测试、执行进度、已失败和不可用步骤、取消以及有界历史源。受管场景从 Sandbox 启用。 [V368](verification-evidence.md#v368-持久-mesh-与实验工作空间) · [V394](verification-evidence.md#v394-最新真实隔离环境全组) |
| Chaos Lab | 历史加载和空列表、已启动的实际状态、断线及过期、重新读取、故障结果与审计。仅支持当前 Sandbox 已授权实验。 [V391](verification-evidence.md#v391-chaos-浏览器状态及时效) · [V394](verification-evidence.md#v394-最新真实隔离环境全组) |
| Load Lab | 基准和历史分别等待。第一次运行前有真实空历史。临时断线时最后进度标记过期，真实状态重新读取。已完成或取消报告有真实状态。 [V363](verification-evidence.md#v363-真实-workspace-加载与复验) · [V408](verification-evidence.md#v408-工作空间状态与来源) |
| Recording & Replay | 无档案、录制、等待校验、坏文件、已授权的历史范围、拒绝状态下清除相关录制。回放来源显示实际采样时间和历史模式。 [V323](verification-evidence.md#v323-生产-replay-作用域与授权) · [V337](verification-evidence.md#v337-实际-录像导入等待) |
| World Administration | 真实操作的加载、无活动方案、已拒绝的范围、读写凭据、失联时移除当前进度及审计和正式回执。 [V352](verification-evidence.md#v352-正式世界管理组合) · [V367](verification-evidence.md#v367-生产管理输入上限与持久结果) |

The opt-in `spatial-tiles` Management query exposes exact Space counts and per-level tiles from supported local runtimes. With `spatial-tile-stream`, Management consumers and Studio can receive a snapshot and subsequent tile deltas in one bounded subscription. The protected listener advertises it only to principals with diagnostics permission and the configured scope. See the [specialized capability audit](interactive-world-observation/capability-audit.md) and [tile contract](interactive-world-observation/spatial-aggregation.md).

Local and Mesh MMO expose the scoped `player-observer` query and advertise the supported player operation per connection. Both sample on gameplay observation requests. Sandbox accepts Profile-validated configuration. Protected production reads require diagnostics permission. An explicit Profile, listener and principal grant enables production writes. SLG supports the separate Debug Observer capability. The MMO retained projection can expose optional counts for region, policy, and capacity exclusions. Protected Management diagnostics supplies the statistics. See the [Player Observer contract](interactive-world-observation/observer-configuration.md#玩家-observer).

持久化 Mesh 可在具备同一存储谱系的 Worker 上提供已提交的分层瓦片，固定归属 Mesh 则报告独立来源和部分覆盖。Studio 的输入重执行与确定性校验都在独立 Sandbox 执行。适用范围、最新证据和性能规模见[专项交付报告](interactive-world-observation/final-delivery-report.md)。

Persistent Mesh can serve committed hierarchical tiles from enabled providers on the same storage lineage. Fixed-ownership Mesh reports the contributing Workers and partial coverage. See the [interactive observation delivery report](interactive-world-observation/final-delivery-report.md).
