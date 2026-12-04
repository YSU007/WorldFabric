# Studio 实施状态

## 完整平台 Goal

Stage 5 集成验收已完成。实际多进程、架构、权限、原生事件、追踪、场景、生产管理、资源与性能预算均在各自支持的运行模式通过复核。完整清单和逐项矩阵的适用范围、执行命令和实际结果见 [最终交付报告](final-delivery-report.md)、[验收矩阵](acceptance-matrix.md) 与 [最终证据](verification-evidence.md#v413-逐条完成及交付审查)。

### 恢复执行检查点

- 工作区基于 `3cb9204`。契约完整性从 [原始契约](COMPLETION_GOAL.md) 校验。先检查 `git status --short` 和变更内容，再运行 `python3 -B tools/studio_acceptance.py` 读取当前状态。
- 近期实现涉及 `management/{v1,worker}`、`internal/{meshnode,studio}`、`web/studio/src` 和 `tests/distributed`。节点准入与退役已经通过真实持久 Worker、双层权限和浏览器。原场景到 Test Lab、Playground 到 Replay，以及两类 Load Lab 的完成回执通过实际浏览器。
- 近期通过的回归及复现命令见 [V270](verification-evidence.md#v270-完整冻结回归)、[V286](verification-evidence.md#v286-冻结工作区-slg-专项竞态)、[V306](verification-evidence.md#v306-短模式的冻结回归)、[V308](verification-evidence.md#v308-本地场景到实验及负载回执) 和 [V311](verification-evidence.md#v311-双集群的实例管理范围)。运行全仓回归使用 `make verify GO_TEST_TIMEOUT=30m`，以同一冻结源码构建测试子进程。
- 已知失败包括 V252 的 SLG Watch 竞态覆盖以及 V295 的 Chromium 地图启动超时。前者保留严格的连续流验证，补了真实强制断流及源端重建验收。后者在正式地图载入前使用可观测的有界启动视口，独立浏览器证据见 [V312](verification-evidence.md#v312-渲染就绪与管理观测)。Go 半小时专项已通过并保留原始报告。Chromium 修正后半小时已验成功释放连接、地图、录制和选定渲染资源。默认浏览器仍测到堆增长，已利用独立运行和堆对象路径归因。此前失败和原始资源报告保留。
- 最新本地及普通持久 Mesh 浏览器回归，以及 Production Trace 的实际授权、拒绝、恢复及独立 Scope 已通过，见 [V340](verification-evidence.md#v340-本地和持久-mesh-浏览器回归) 和 [V341](verification-evidence.md#v341-生产追踪关联权限)。
- 本地、Development、持久 Mesh、Chaos 与 Production 浏览器已验证全部 12 个工作空间各自支持的真实入口。关闭采集工具网络历史后仍定位到 Pixi 着色器键和监听器的重复留存，同负载及已完成的半小时复验中，相关着色器键及纹理监听器保持稳定。 [V363](verification-evidence.md#v363-真实-workspace-加载与复验) · [V371](verification-evidence.md#v371-正式-chromium-半小时资源验收)
- 当前已具备独立 Go 竞态与 Chromium 半小时、真实持久双 Worker 45 分钟的资源证据。继续按原性能门槛复验四 Worker 的分层开销、逐项核对工作空间状态并执行冻结源码回归。固定 Tick 外部输入的明确格式及真实 CLI 重放见 [V397](verification-evidence.md#v397-固定-tick-外部输入归档)。
- 最新全仓普通测试已验实际持久分布式。浏览器本地全组及独立构建一致性通过。当前源码增加 Chaos Lab 进度中断时的过期反馈和审计读取恢复，真实 Worker 浏览器修复前失败、修复后通过。 [V380](verification-evidence.md#v380-最新-studio-自动化验收) · [V387](verification-evidence.md#v387-构建一致性和文档内链) · [V391](verification-evidence.md#v391-chaos-浏览器状态及时效)
- 托管工作流执行和上传需要其运行器能读取待验的源码版本。局部 Linux 容器证据见 [V241](verification-evidence.md#v241-linux-场景报告与隔离端口)。项目执行约束保留发布和推送边界。
- 正式 Production 管理针对已配置的 World。拓扑、节点、控制回执、受控录制和诊断各按正式 Runtime 支持范围完成验收。持久 World 的全局启停保持 Unsupported，属部署边界。见 [V352](verification-evidence.md#v352-正式世界管理组合)、[V355](verification-evidence.md#v355-授权采集与能力边界) 与 [ADR-009](decisions/ADR-009-durable-world-provisioning.md)。
- 矩阵交付清单及资源释放、四 Worker 原预算已验。独立浏览器整组和最后 Production 夹具复验的结果已归档。场景复现实验依赖受控沙盒和原生事件。生产写入依赖 Management 作用域、权限和持久审计。浏览器资源测试依赖明确的地图和观察流生命周期。完整依赖见 [实施顺序](implementation-plan.md)。


持久 Worker 现在在已确认的持久事务后记录迁移阶段。覆盖普通迁移、成批移交及委托目标提交。重启后的持久实体重挂载产生独立的恢复事件。持久实体创建和删除记录原生事件，包括批量创建的已确认记录。正式定时器事务产出计划、本地触发、跨 Worker 触发与取消事件。标准持久命令已接入入口、确认提交、回执重放和已确定的拒绝事件。持久 Worker 启停、已证实的成员丢失与 Standby 接管均为独立的原生事件。进程内 Runtime 也提供独立 Space 来源，用真实 World 检查实体、权威、Ghost、AOI 及逻辑定时器。Management API 可独立订阅、过滤、分页和续读，报告缓冲覆盖、采集缺口及 Worker 代际变化。Studio Timeline 显示来源、阶段及原始负载，支持暂停、过滤和导出。运行中的世界状态仍从现有 Snapshot / Delta 路径获取。

本轮改动覆盖 `internal/authority`、`internal/runtimeevents`、`internal/meshnode`、`internal/telemetry`、`management`、`internal/studio`、`web/studio` 和对应分布式测试。短回归、聚焦竞态、真实双 Worker、OTLP 关联、浏览器基础及真实双 Worker 时间线用例和开关微基准见 [验收证据](verification-evidence.md)。

已诊断并修复两项集成失败。原始 CommandID 现在与持久命令键做规范转换。Studio 请求夹具使用被受信校验接受的真实本地 Host。原生生命周期其余覆盖、跨模式一致性和其余工作空间验收仍为 Partial。Management 接口已能读取主动启用保留的持久 Worker Span。Studio 已接入瀑布图、命令和迁移精确关联，以及 Timeline 跳转。OTLP 与本地查询共享实际 Span，包括权威存储事务。Cluster Explorer 已加入可独立调用的 Worker 拓扑和就绪查询，区分运行时分配和配置布局。真实进程停止期间可区分断开的 Worker 和仍就绪的 Worker。备用节点的角色与正式接管同步。持久 Mesh 已在边界 Ghost 的正式发布和区域观察持有提交时记录原生事件，另有公开视图版本与供给来源。Profiler 新增真实 Go 进程 CPU 类估计、内存、Goroutine、GC 周期和暂停直方图，已验证按 Worker 过滤及显示。正式 Gateway 玩家投影已提供原生 AOI Enter/Leave，Studio 可从 Gateway 拓扑节点定位事件与指标。管理接口与玩家监听器独立。Coordinator 管理接口已接入，能够独立读取目录就绪、注册和授予数。已用实际 etcd 停止与恢复验证存储端点状态，并实现集群身份与采样显示。仍需扩展实际 Mesh 连接关系和存储多成员验收。Trace 已核对 Gateway 玩家输入和 AOI 与 Worker 的真实调用关系。待补其他节点、完整故障因果、采样状态和关键路径。

- 真实持久 Worker 权威写入已提供实际存储事务耗时和调用计数，并单独展示端点探测。真实 etcd 和 Chromium 验收见 [V26](verification-evidence.md)，计时微基准见 [性能预算](performance-budget.md)。

- 公共 `scenario` 包提供版本化 Go 注册、能力检查、步骤结果、超时和取消。标准 MMO、SLG 和 Sticky 场景通过正式 Profile、Game 命令和 Management 检查，在 Test Lab、头部命令行和 Go 集成测试中共用执行器。Chromium 已验证步骤及清理报告。Go、头部命令行与 Test Lab 可运行同一套件。浏览器已验实时步骤和从有限历史恢复执行结果，CI 已配置导出套件 JSON，托管上传仍待验。标准场景已验证实际原生事件、规范实体及模拟时间，报告提供采样值和原始事件。本地受限多进程沙盒已跑通实际 Worker 崩溃、重启、已提交内容和回执恢复。停机期间由另一真实 Worker 重放原命令回执，并验证原持久定时器在重启后触发。独立 Standby 实验已通过真实租约到期、权威接管、旧请求围栏和单次定时器提交。隔离 etcd 故障已验证写入不可用、同一存储成员恢复和正式命令的单次重试提交。待补迁移中断及网络故障实验。Load Lab 已提供独立 Runtime 和 Management 对照，完成本机三档规模复测和浏览器导出。继续测量 Studio WebSocket、浏览器和多 Worker 的实际开销。正式 wfctl 已跑通本机和持久 Mesh 观测、原生事件续读、Trace 查询、套件和基准。CI 已改用同一 CLI 入口。观察回放已支持实际 Snapshot 和 Delta、校验、历史定位和 v1 导入，CLI 可检查浏览器录制。真实双 Worker 已验原生事件、指标和 Trace 引用随录制保留。确定性回放已通过真实固定 Tick 内核重放、CLI 和 Chromium，支持检测首个不同的状态摘要或生命周期事件。独立 Production Management 已具备 TLS/mTLS、身份和只读授权、审计及限额，独立 worldd 与 wfctl 已实测。继续接入 Studio 生产端认证、远程连接、隔离和受控管理操作，并补长时间录制与多层开销。见 [V27–V42](verification-evidence.md)。

Production Studio 新增独立 mTLS 入口。配置限定登录证书和可访问连接，分别保存各上游的服务端凭据。Chromium 已验收切换两个独立 worldd 的真实 WebSocket Snapshot，核对相同 EntityID 与不同 InstanceID，以及 Viewer 只看到获准连接。已验收跨 Origin、错配 World/实例和禁用 Sandbox 操作。剩余生产控制、多个 Mesh 集群、不同 World 同时接入和长期限额验证见矩阵。复现入口见 [V43](verification-evidence.md)。

正式 Management Control 已通过 mTLS 和 wfctl 取消隔离持久集群的非 Sticky 暂存拓扑。生产默认只读。须显式启用写入、为角色授予动作，并指定及确认 World、Space、实例和变更。实际 etcd 事务验收确认原拓扑、权威、Epoch、围栏和实体状态保持，变更取消在 Worker 重启后仍可查询。后续补 Studio 管理工作空间和其他 Runtime 控制。见 [V44](verification-evidence.md)。

World Administration 已接入真实的非 Sticky 暂存拓扑和读写凭据分离的生产授权。浏览器按实际目标要求匹配变更 ID，完成取消后展示 Runtime 结果及当前实例的近期操作历史。已经在真实持久进程和 Chromium 验证，浏览器只读角色、Sandbox 和 Development 回归通过。其余管理动作、长期审计及生产多集群验收继续推进。见 [V45](verification-evidence.md)。

真实 SLG Profile 已提供部队玩家雾视图及最终授权投影的原生观察事件。Chromium 核对实际行军、相机裁剪、敌方隐藏和时间线的同一观察引用。真实持久四 Worker 分层对照完成，直接 Management 预算通过。Studio 聚合有一组出现固定时隙超期。独立 etcd 映射样本已区分文件驻留和 Go 堆，映射实验的双观察连接中断，稳定性门槛维持。见 [V218、V222 与 V223](verification-evidence.md#v218-真实-etcd-文件映射)。

非 Sticky 持久拓扑新增正式 Production 管理替换动作。独立 mTLS、wfctl 和 Studio 共享 Runtime 前置条件和持久方案回执。已验真实目标租约到期、同 Cell 备用节点重新暂存、发布及旧围栏。World Administration 可进入实际节点检查。仍按矩阵跟踪完整 World 生命周期。见 [V225](verification-evidence.md#v225-正式生产拓扑目标替换)。

最新冻结树在 etcd 端点失联测试中未通过。规范行已完成真实迁移。现用独立计数区分完整清单重新证实与增量删除，两项真实过程的专项竞态均已通过，全仓继续在新冻结树复验。另已通过实际 Gateway 丢失响应和重启的实体及系统定时器验收。验收矩阵可自动校验逐条原文与正式列表、表格的锚点完整性。[V233、V234、V235](verification-evidence.md#v233-gateway-待认领实体与系统定时器)

正式非 Sticky 拓扑发布已通过生产 mTLS、CLI 和 Chromium。现有隔离 World 的实际迁移、持续持久审计、旧权威围栏和可重试回执已验。原生生命周期已完成各种适用模式的真实验收；新增独立 Gateway 可靠 AOI 与计划取消/重放。两条 Studio 长时只读观察流的对照持平，持续写入的持久容量和完整全仓回归仍跟踪。[V232、V244、V246、V248、V251](verification-evidence.md)

浏览器新增两个工作台分隔条的键盘和指针验收。已验生产页面在真实权限拒绝后清理 World，恢复访问时重新获取独立基线。[V253、V255](verification-evidence.md)

## 阶段记录

以下按当次实现记录，当前状态以开头的恢复执行检查点为准。

阶段集中在正式生产管理、工作空间交互和完整回归。可变几何的 Sticky 与非 Sticky 持久 Worker 均已通过独立 mTLS 和浏览器发布布局。真实应答丢失后可按同一计划复查，审计跨 Studio 重启保留。续查当前生产模式的 World 生命周期、已准入 Worker 的维护及剩余交互。持续写入复现了连续双视口，真实数据库映射仍随文件增长。原验证阈值和先前中断证据均登记。[正式管理](verification-evidence.md#v268-生产-sticky-几何原子发布) · [持续资源](verification-evidence.md#v261-双-worker-持续写入和映射复验)

Production 准入通过真实持久 Worker、独立 mTLS、wfctl、Chromium 与 Studio 重启审计。固定 Sticky 与可扩容 Sticky 的能力行为分别验证。继续推进受约束的 Worker 维护及 World 管理。 [V277](verification-evidence.md#v277-生产-worker-准入)

正式 Worker 退役复用 Runtime 的成员与拓扑围栏。真实 mTLS、Chromium 及 CLI 已完成拒绝在役或已连接 Worker、脱离后的永久退役、拒绝身份再用及持久审计。Production 控制的组合回归全部通过。 [V291](verification-evidence.md#v291-生产退役与控制组合)

原冻结树 V252 普通测试通过，Race 在 SLG 升级后的 Watch 删除计数断言失败。隔离真实断流后已复现完整清单重建和唯一业务结算。V270 冻结树全仓普通、Race 和 Go vet 均通过。包含 Watch 验收修订的 V286 冻结树已完成两轮专项竞态，全仓并行推进。托管 CI 当前工作树未投递，五套 Linux 场景报告已复现。 [V282 与回归证据](verification-evidence.md#v282-slg-升级后真实-watch-重建)

实际跨 Worker 诊断已通过实体到 Timeline、Trace、实际 Worker 和限定该节点的 Profiler 跳转。完整的复现实验与回放导航继续按矩阵追踪。 [V294](verification-evidence.md#v294-实体到真实节点与指标)

生产实体检查、暂停的事件流和 Profiler 已验真实权限拒绝清理缓存及随后授权恢复。仍授权的其他工作空间可用。 [V302](verification-evidence.md#v302-生产读取权限与显示缓存)

## 首发基线

首发以 Phase 0–3 及目标中的首发验收为准。Phase 4 已接入多个同机 Worker。Phase 5 已提供独立场景断言和视口观察回放。

| 验收项 | 实现与证据 |
| --- | --- |
| 启动和独立连接 | `make studio`、`make studio-dev`、`make studio-mesh` 实际启动。Playwright 通过独立 worldd 与 studiod 进程验证浏览器接入 |
| Capability、查询和版本 | 管理 HTTP 协议测试验证世界隔离、过滤、实时分页、64 位 ID、权威读和错误响应。支持直接 HTTP NDJSON |
| 地图和实体检查 | PixiJS GPU 地图，平移、缩放、框选、定位、跟随，真实 Cell、Chunk、Worker、权威和密度。浏览器实际点击地图实体并验证检查器 |
| MMO 和观察 | 真实 MMO 命令跨 Cell，实体 ID 保持，Epoch 增加。浏览器验证连接断开后重新同步。Go 测试验证 AOI、Ghost、旧权威被拒绝和同命令 ID 的单次伤害 |
| SLG 和 Sticky | 正式 Profile 服务端规划、行军控制、计划定时器、实际计时事件。浏览器验证跨空间 Cell 但保持原权威。无浏览器验证覆盖三种内置场景 |
| 多 Worker | 两个实际 worldd、Coordinator 和 etcd 验证视口、Worker 过滤、持久定时器随 Handoff 转移、真实权威读取、精确命令回执和 readiness。真实终止并重启 Worker 验证失联、重新同步、Epoch 和定时器恢复。聚合范围为配置的 Worker |
| 场景验证与回放 | Test Lab 启动独立运行并导出 JSON，CLI 可独立执行。观察回放使用捕获到的视口和事件，支持本地导入和导出 |
| 安全和资源 | 管理面与玩家面分离，监听器限 loopback，浏览器命令与流验证 Origin。查询、流、场景、录制均有资源上限 |
| 运行时依赖 | 引擎核心和 Mesh 运行包提供中立的检查操作。Studio、浏览器协议和场景运行器位于外层 |

## 验证记录

- `go test -race -short ./...`、`go vet ./...` 和 `make demo` 通过。
- `make studio-test`，覆盖独立管理接口、序列合并、断线与场景生命周期。
- `make studio-e2e`，通过真实进程接入、MMO 操作和重连、SLG Sticky Authority、Test Lab 和回放。
- `go test -timeout=5m ./tests/distributed -run '^TestStudioManagementObservesDurableWorkers$' -v`，通过双 Worker 的迁移、持久回执、定时器迁移与重启恢复验收。
- `go test -race ./management/... ./internal/studio/...`，通过新增 Go 模块的竞态检查。
- `go test -short ./...`，通过第一版工作台验收。最终工作区的短测试与 `go vet ./...` 已通过。完整 `make verify` 通过，包括常规 Go 测试、竞态检测、分布式进程测试及 vet。最终回执改动另通过全仓短竞态检查、Worker 集成和真实 Chromium 操作。
- `go run ./cmd/studiod -verify-scenario slg-march`，通过真实服务端路径和权威变更的断言。
- 十万实体索引查询验证返回指定视口的全部一百个匹配项，并在全图请求达到工作预算时拒绝查询。总量通过生成序列与运行时统计交叉验证，命中集合通过坐标到 Entity ID 映射与空间索引结果交叉验证。
- `go test ./engine/spatial -run '^$' -fuzz=FuzzGridQuery -fuzztime=10s -parallel=2` 通过。
- 使用 Go 1.23.12 验证管理、Studio 及其运行入口，使用锁定依赖构建 Web。

## 首发阶段记录中的限制

以下条目反映当时的工程状态。当前范围、验收及限制见章首和验收矩阵。

- 进程内模式的权威主体是逻辑 Cell，进程内定时器清单限 Profile 计划分组。玩家 AOI 使用实际 Profile 判定和迟滞游标，管理员与玩家投影使用独立数据通路。
- 多 Worker 的发布采样互相独立。跨进程状态精确读取来自引擎，地图可能晚于权威提交。独立源失联时，地图以断线状态保留最近一次观察并尝试重新同步，Cluster Explorer 可继续展示其他已连接 Worker 的独立诊断。
- Event Timeline 含原生持久和本地事件及视口采样推导事件。原生订阅和 Trace 保留受各来源能力限制。Gateway 会话与存储节点图仍需建设。
- Studio 在服务端按连接和 Space 共享诊断样本，保留有界历史。成功 Tick 速率由成功计数变化与实际采样间隔计算。大规模世界需要合适的空间索引与缩小后的视口。本机已完成分级总体规模的 Management HTTP 和 Studio WebSocket 对照。大视口、多 Worker 和浏览器渲染待验。
- Production 已支持授权取消持久拓扑暂存及有界持久审计。其他管理操作与完整管理空间待实现。Chaos Lab 执行范围限明确登记的本机实验进程。确定性模拟重放覆盖固定 Tick 的单进程场景。

## 当前回归状态

首轮全量测试的 etcd 端点切换用例超时。原提交和当前工作区各独立复测两轮通过，第二轮全量测试遇到 HTTP 回调时间同值时的阶段误判，已在原提交确定性复现并按实际回调顺序修复。原生持久和本地事件快照随后通过完整 `make verify`。包含 Trace、Worker 拓扑与持久 Mesh 观测的后续固定快照也通过完整 `make verify`。Profiler、Gateway、跨节点 Trace 与 Coordinator 增量使用各自的聚焦验证证据。对应命令和边界见 [证据记录](verification-evidence.md)。

独立受保护 Management、wfctl 及 Replay 已纳入固定工作区的完整 Go 回归，见 [V46](verification-evidence.md)。

Trace Explorer 已验证真实持久移交的 CorrelationID 检索与双向 Entity Inspector 导航。原生事件分页、续读和 CLI 复用同一精确过滤。接下来补实际 Span 的执行依赖、关键路径及捕获完整性诊断。见 [V47](verification-evidence.md)。

关键路径估计从正式父 Span 和采样时间计算，避免重复计算重叠区间。真实 Mesh 与 Chromium 验收已覆盖估计路径、RPC 耗时、采样信息和远端父项缺失。后续补跨 Trace 的实际 Span Links 和故障捕获边界。见 [V48](verification-evidence.md)。

Gateway 真实会话接入和后续 AOI 观察已通过 OpenTelemetry Span Link 关联，Management 与 Studio 复用同一原生链路。尚未扩展到持久定时器或跨重启恢复。见 [V49](verification-evidence.md)。

Load Lab 已增加真实 Studio 连接与 WebSocket 阶段。独立监听、实际 Snapshot/Delta、两名客户端及三档总体世界规模的报告已验，UI 可导出 JSON 和 CSV。见 [V50](verification-evidence.md)。

Profiler 可按需采集本浏览器的帧回调与实际地图绘制提交，并独立导出报告。Chromium 基准使用进程内 Live World 逐档测量。见 [V51](verification-evidence.md)。

嵌入式 Runtime 已提供单 Tick 扩展视口，Studio 与 Load Lab 可通过正式订阅观察千实体。1 万和 10 万实体 World 均通过千实体 Chromium 验证。一万可见实体和持久 Mesh 的扩展视口仍待验证。见 [V52](verification-evidence.md)。

独立 Go Race 和 Chromium 十分钟实验通过连接回收、事件游标过期、录制上限及浏览器资源释放检查。Go 和浏览器 GC 后保留堆均增长，保留内存分析和分布式复验任务。见 [V53](verification-evidence.md)。

持久 Mesh 已验收源 Worker 在目标 Ready 后的真实故障。隔离 relay 保留一次原生 Ready 响应，目标 Worker 在原进程停止后完成真实提交。浏览器可查看迁移 ID、时间线与原生证据，独立 CLI 可执行同一场景。范围是该细化故障点。见 [V54](verification-evidence.md)。

Chaos Lab 已验收对隔离 East 命令链路的真实延迟、断连和恢复。持久状态与失败 Trace 可核对，协议未知结果保持为观测缺口。更广的全链路分区和分布式拓扑组合单独验证。见 [V55](verification-evidence.md)。

Timeline 已在真实 Mesh 验证精确范围、原生拒绝原因、分开的三种时间和到实体、来源节点、Trace 的导航。客户端继续明确标记观测派生事件和缺口。下一步补齐持久状态更新事件及其事务因果。见 [V56](verification-evidence.md)。

持久 Worker 的已确认标量状态变更已接入原生事件及 Management。真实双 Worker、etcd 和 Chromium 验证回执、状态版本和 Trace 关联。专用批量运动、跨 Worker 状态迁移和其他模式应继续使用实际事务证据补齐。见 [V57](verification-evidence.md)。

持久 Worker 的已确认标量空间跨越覆盖普通权威移交和 Sticky 所有权两种模式。真实双 Worker、etcd 与 Chromium 验证独立空间和权威字段、持久 revision、移交关联及幂等边界。见 [V58](verification-evidence.md)。

Timeline 已通过真实持久 Worker 环缓冲覆盖的 Chromium 验收。新 Snapshot 与后续同流 Delta 恢复当前视口，历史缺口单独保留。见 [V59](verification-evidence.md)。

批量 Motion Handoff 的源提交与目标直接提交，以及 SLG 持久定时器跨 Worker 路径，都已在真实 etcd 核对原生空间事件和事务结果。拓扑调整和其他模式的事件覆盖待补。见 [V60](verification-evidence.md)。

浏览器已经通过真实双 Worker、etcd 的换代验收。固定连接重启后保留该连接的来源代际，重新采样真实状态并显示恢复和后续写入。生产 mTLS 实例切换验证了代际隔离。见 [V61](verification-evidence.md)。

真实 West 停机期间，Chromium 已验证 East 持续产出事件和跨节点 Trace，失联来源独立标记。World 范围错误和旧实例请求的拒绝也已验。见 [V63](verification-evidence.md)。

真实 Trace 保留实验已验证 TTL 和容量覆盖的差异。默认 Tick 的样本先发生环容量覆盖，低频真 Mesh 夹具则在真实五分钟后确认过期。浏览器可打开事务 Span 详情，并将已证实的过期与未知 Trace ID 分开显示。见 [V62](verification-evidence.md)。

已确认的跨 Worker 状态版本变化通过真实标量、批量、目标委托和 SLG 定时器结算验收，原生事件关联权威事务及空间变化。见 [V64](verification-evidence.md)。

此前的 wfctl 偶发失败已在冻结版本复现，原生事件窗口报告采集缺口。独立环槽读取消除了在未复用槽时的全局读写竞争。修复后 20 轮 wfctl Race、真实双 Worker 与 Chromium 复验通过。合并版仍在完整回归。见 [V65](verification-evidence.md)。

Timeline 的验收矩阵条目已齐。真实 Chromium 补齐源批量、目标委托批量和目标定时器的持续验证，实际展示对应提交阶段、实体及导出证据。继续完善观测指标来源的隔离和 Cluster Explorer 的 Authority 分布。见 [V66](verification-evidence.md)。

Cluster Explorer 已验收两个持久 Worker 的权威实体盘点及移交后的计数变化。读取复用已发布的盘点，保留独立采样时刻和拓扑版本。见 [V67](verification-evidence.md)。

Profiler 已验收持久 Worker 部分失联、指标缺失提示、进程代际和盘点时间来源。Production 双 mTLS 正负向验证覆盖新的报告入口。见 [V68](verification-evidence.md)。

Profiler 的 Tick 速率、执行耗时、调度滞后及采样过期恢复已通过真实 Mesh 浏览器验证。保留旧 cadence 计数契约，Runtime 单独发布同一次完成 Tick 的测量。见 [V69](verification-evidence.md)。

Cluster Explorer 显示持久 Worker 实际 RPC 确认，保留两端进程代际和时间，并区分目录注册。已复验真实成功与失败握手、浏览器、有限采集与过期。见 [V70](verification-evidence.md)。

Trace Explorer 已通过真实版本冲突验收，显示原生拒绝理由并关联到同源 Span 的 HTTP 响应。V65 冻结树全量常规、Race 和 Go vet 均通过。见 [V71](verification-evidence.md)。

Cluster Explorer 已验收存储集群正式成员清单。单节点恢复保持身份，三成员 mTLS 集群故障换主后仍可从单一端点读取完整登记清单。见 [V72](verification-evidence.md)。

Trace Explorer 的全部 8.3 条目已验收。独立时钟的 QEMU Worker 在真实持久移交后触发跨节点时序提示，复现入口为 `make studio-trace-clock-e2e`。引擎其余追踪路径继续按矩阵单独验收。见 [V73](verification-evidence.md)。

Studio Trace 已验收真实 HTTP 超时与目标已确认移交可同时存在，保留各自 Span 和结果。见 [V74](verification-evidence.md)。

Profiler 已验收 Darwin 和 Linux 的实际进程 CPU、峰值 RSS 及 Linux 当前 RSS，真实 Mesh 浏览器也已验收派生的活跃核数。见 [V75](verification-evidence.md)。

固定 Sticky 分页 V1、Marker Delta 和守卫 V2 的实际 Tick 越界已验收，来源为持久页事务。Chromium 验证空间与权威归属独立，实际分布式常规和 Race 回归采用 V71 冻结树补充证据。见 [V76](verification-evidence.md)。

持久转发命令的协议围栏和存储权威拒绝已接入独立原生事件。真实 West 重启和移交后的 Chromium 验收确认旧权威的事件与 Trace 409 一致，见 [V77](verification-evidence.md)。

浏览器已验持久 West 重启后两个实体分别重挂载，Worker 代际只产生一个原生恢复标记，并能关联真实事务 revision、Epoch 和 Trace，见 [V78](verification-evidence.md)。

Management 客户端按成功消费游标验证单一 Watch 中的连续原生页，并严格核对范围和请求过滤条件。Chromium 对 Worker 代际变化和断线恢复的行为通过回归，见 [V79](verification-evidence.md)。

Profiler 已关联同 Worker 和同代际的原生事件与实际样本时间窗。真实 Mesh Chromium 核对事件时间戳、区分同时发生的其他 Worker 操作并打开对应 Trace，见 [V80](verification-evidence.md)。

持久 Mesh 性能工具开始测量真实 Worker、Bot、Studio Server 与 WebSocket 对照。单、双 Worker 固定节奏四组通过，四、八 Worker 部分基线超时，保留详细结果。见 [V81](verification-evidence.md)。

本地项目场景目录已通过 Go、wfctl、无浏览器 studiod 和 Chromium Test Lab 验收。真实执行复用了已登记的 Runtime Profile，通过规范实体状态、Authority Epoch、原生事件和诊断指标断言。见 [V82](verification-evidence.md)。

Test Lab 与 wfctl 已支持同一真实场景执行的 JUnit 报告。浏览器和 CLI 验收成功用例及实际断言失败，流水线制品上传配置等待托管运行，见 [V83](verification-evidence.md)。

公开 Management API 已通过独立 Python 工具连接两个真实 mTLS Runtime，并验证实例凭据隔离。持久 Mesh 在原固定节奏下通过并行派发的四、八 Worker 对照及万实体真实视口变更。十万实体在启用副本空间索引后已有真实变更 Delta，固定节奏与完整视口继续验收，见 [V84](verification-evidence.md)。

自定义 Beacon Profile 经公开引擎及管理接口向 Studio 和 wfctl 提供真实组件、定时器、权威和生命周期事件，见 [V85](verification-evidence.md)。

程序化接口已通过真实持久 Mesh、授权 Production 操作及负载报告验收。有限查询绑定发现实例，可显式固定事件来源，见 [V86](verification-evidence.md)。

标量移交 Ready 失败、已提交中止及同一命令重新准备已通过真实双 Worker 和浏览器验收，见 [V87](verification-evidence.md)。

Production Studio 已通过不同 World 及相同 EntityID 隔离验收，独立示例可用 `worldd -example-world` 设定 World，见 [V88](verification-evidence.md)。

Production Studio 已通过两个真实持久集群的独立观察和交叉存储拒绝验收，见 [V89](verification-evidence.md)。

验收矩阵支持程序化进度与证据索引校验，场景与 JUnit 冻结树已完成引擎全量回归，见 [V90](verification-evidence.md)。

双集群 Production 浏览器也已通过实际 Worker 失联、独立连接保持和重新接入验证，见 [V91](verification-evidence.md)。

观测录制已通过本地跨刷新持久留存和到期清理。两种回放的验收证据已汇总，见 [V92](verification-evidence.md)。

真实标准与独立自定义 Profile 均已通过录像版本元数据和双向兼容验收，见 [V93](verification-evidence.md)。

Production 控制审计增加有界持久文件与写前保护，真实操作、拒绝及强制停止后恢复已验，见 [V94](verification-evidence.md)。

原生事件在 Management、wfctl 与 Studio 中支持跨 Cell 的精确筛选，见 [V95](verification-evidence.md)。

Management 和 Studio 的事件包络新增分类，来源由原字段表达。真实移交、故障和观察差异的筛选见 [V96](verification-evidence.md)。

规范回执携带稳定、可复查的持久业务记录。已验证跨 Worker、重启、独立集群及浏览器，见 [V97](verification-evidence.md)。

Management v1 声明、双向兼容与已知错误契约通过真实进程验证，V89 冻结树也已通过全仓常规、Race 和 vet，见 [V98](verification-evidence.md)。

版本化事件身份和作用域覆盖原生、采样、持久回执与授权审计。实际 Production 审计及浏览器回归见 [V99](verification-evidence.md)。

已从实际目标投影确认标量、批量和定时器迁移的激活，成功重试保留 Trace 和业务回执关联，见 [V100](verification-evidence.md)。

源激活通知失败可关联规范提交、目标恢复视口和具体 HTTP Span，见 [V101](verification-evidence.md)。

真实批量激活通知中断后的目标 Work 盘点发出有界首次 Epoch 发布确认，见 [V102](verification-evidence.md)。

真实 Ready 后源 Worker 租约到期，目标原生 RECOVERING、提交与业务回执通过 Chromium。修复可选证据引入的 Chaos 回执比较误报，见 [V103](verification-evidence.md)。

Test Lab 可执行已登记的隔离分布式场景并保留原生事件及实际失败 Trace。浏览器、wfctl 和 JUnit 已验证边界及三态报告。GitHub 托管上传待实际运行。见 [V104](verification-evidence.md)。

已发布嵌入式 Profile 的公开观察组件与有界诊断接口。独立 Beacon Runtime 的真实 Gauge 经独立 HTTP、wfctl 和 Chromium 查阅，见 [V105](verification-evidence.md)。

Profiler 的 Worker 压力对比已核对真实权威路由调用、副本应用层发送与持久定时器积压。速率按同一代际采样计算。见 [V106](verification-evidence.md)。

持久移交已确认提交与中止分别按实际事务确认方计数，真实 Ready 拒绝、同命令重试、批量提交、定时器及租约恢复均有证据。见 [V107](verification-evidence.md)。

Profiler 从真实 Runtime 读取本地打开游标和 Worker 保留观察者。Management 与 Prometheus 已按实际 Gateway 生命周期核对，八 Worker 加四个诊断组件可同时采样，见 [V108](verification-evidence.md)。

Sandbox 状态接口和 Chaos Lab 可实时查看受管子进程。真实取消、超时和重启均核对实际退出及回收，跨 Studio 重启的 Sandbox 审计待补。见 [V109](verification-evidence.md)。

Sandbox 编排完整验收。实验前持久写入确认，Chaos Lab 与分布式 Test Lab 用同一有界日志。通过真实实验后的 Studio 重启和中断复查，写入故障时拒绝启动。Chaos Lab 的实验拓扑与按能力划定的不可用区间仍待验收。见 [V110](verification-evidence.md)。

Chaos Lab 的故障前、故障中和恢复后拓扑及能力级不可用窗口已通过真实进程和 Chromium 验收。Gateway 原会话与客户端重连继续单项推进。见 [V111](verification-evidence.md)。

真实 MMO Gateway Sandbox 场景已加入 Chaos Lab、Test Lab 和 wfctl。验证 West 崩溃后原会话、两个既有持久回执及新 HTTP 连接的观察序列。Management 原事件流及新 Snapshot 的统一重连验收继续推进。见 [V112](verification-evidence.md)。

真实 Management 重连和玩家显式 Resync 已验。原生 NDJSON 订阅随着进程中断，旧游标收到代际缺口，新 Snapshot 恢复同一权威实体。另外在真实 Gateway 通过主动 Resync 验证同一会话的新可靠基线。见 [V113](verification-evidence.md)。

V110 全仓回归发现批量激活丢失验收只承认一种实际目标发布路径。真实目标的 `local_commit` 和 `work_reconciliation` 均已复查，定向修正完成，所有持久不变量保持。最新冻结代码继续跑全量回归。见 [V114](verification-evidence.md)。

实体 ID 已随真实单实体 Trace Span 传递并以十进制呈现。实际两 Worker、Gateway、持久事务、失败 RPC 和 Chromium 均已验；保留请求仍为原分配次数。见 [V115](verification-evidence.md)。

Trace Context 已核对真实 Gateway、跨 Worker、事件驱动和混合 Tick，新增实际 JSON 或 gRPC 存储读写及真实存储离线后的失败 Span。下一项为基于观察窗口的 Cell 密度和权威分布。见 [V116](verification-evidence.md)。

Profiler Cell 热图在真实 Sticky SLG 分离空间及权威，在实际持久 Mesh 移交后同步反映两种已提交状态。热图仍按当前 Viewport 样本和原连接过滤。见 [V117](verification-evidence.md)。

Profiler 新增 Worker、Gateway 与 Coordinator 已接收 Runtime 服务 TCP 连接的字节计数和采样收发速率。真实 West Worker、Gateway 的相邻计数和页面速率已完成 Chromium 对照。见 [V118](verification-evidence.md)。

Profiler 可按 Worker 原生边界 Ghost 持有量排名，并查看 strip、AOI 命中和刷新失败。V119 的真实双 Worker 与浏览器验证均通过。V114 冻结树全仓正常、Race、vet 通过。V118 冻结树 `7f3c9746abdd2030db06b2146dec9217a29036bc` 的全仓回归正在运行。见 [证据](verification-evidence.md)。

当前 RSS 在 macOS 启用 cgo 时来自 libproc，并与独立 ps 和真实 Worker 浏览器读数核对。Profiler 的 Worker 活权威实体总数已通过真实 spawn 与双 Worker 持久移交对照。见 [V120](verification-evidence.md)。

Profiler 重新打开时恢复作用域内已保留的历史。真实双 Worker 的 30 秒和 120 秒切换完成 Chromium 验收。移交盘点测试使用隔离的无自主巡逻 Mesh fixture。见 [V121](verification-evidence.md)。

Profiler 已通过强制工作空间条目。真实 Worker 故障可从指标缺失跳转到对应拓扑项与事件，Tick lag 和权威 RPC 按实际 Worker 采样对比，浏览器绘制指标单独采样和展示。剩余 P0 进入 Cluster Explorer 和原生生命周期覆盖。见 [V122](verification-evidence.md)。

已观测的 Gateway 和 Coordinator 停机后在 Cluster Explorer 保留最后证实的身份和采样时间，重启时以新进程代际替换。真实三种进程角色的停机与恢复通过 Chromium。V118 和 V122 冻结树的全仓正常、Race、vet 均通过。见 [V123](verification-evidence.md)。

Cluster Explorer 已在真实部署验收 Gateway 的 Mesh 接入路由、Worker 的实体权威路由及同方向已确认的命令转发。三类运行节点显示实际构建版本。见 [V124](verification-evidence.md)。

World 原生创建事件已覆盖 Runtime 支持的本地与两种持久路径。实际持久双 Worker 中首次确认者的事件与真实 etcd revision 一致，重启不重复发布。见 [V125](verification-evidence.md)。

Cluster Explorer 现在展示 Worker 实际持久权威重挂载和 Gateway、Coordinator 管理重连的各自时间。真实三角色停机、重启和同源事件时间对照通过。见 [V126](verification-evidence.md)。

Cluster Explorer 通过强制工作空间验收。Gateway 入口可达性与 Runtime 权威 Readiness 分别呈现，完成了实际断线恢复及节点到地图、实体、指标、事件和 Trace 的端到端联动。见 [V127](verification-evidence.md)。

可显式启用原生同 Cell Tick 移动摘要，语义为当次 Tick 中已确认的批次和行数。Chromium 已用实际两个移动体核对。采集默认关闭，Native 与 Sample-derived 来源的回归均通过。见 [V128](verification-evidence.md)。

持久 Sticky 守卫 Tick 按实际指令收据发布确认事件，区分同一事务中的命令收据版本和随后推进的运动版本。真实双 Worker 连续三轮通过确认、重放、拒绝和 Trace 查找。V128 冻结树全仓回归运行中。见 [V129](verification-evidence.md)。

生产连接的后台视口操作已共享有界节拍。真实 mTLS 并发验收发现并修复了视口流占满上游凭据配额导致的跨主体读取失败。生产沙盒入口、直调控制、配置目标重定向、连接配额及释放均已验证。安全负向验收已覆盖当前接口，全平台安全验收随剩余管理面推进。见 [V130](verification-evidence.md)。

V2 守卫 Cold 批量在真实 etcd 中逐条确认原生事件对应实际回执，融合通过匹配收据及未知应答隔离的 Race 测试。下一步覆盖本地 Profile 命令准入和内存收据。见 [V131](verification-evidence.md)。

进程内 Profile 已在现有准入和回执路径输出真实命令接收、提交、重放和拒绝。独立 Management 验证命令过滤、来源声明和实际权威结果，Chromium 已实际显示 MMO 提交。计划和调度命令关联继续通过真实 Timer 契约深化。见 [V132](verification-evidence.md)。

Load Lab 已接入当前真实阶段、已完成 Tick 与经正式通路验证的视口采样。Browser 和 Go 已通过实时观察、取消、资源槽回收以及历史报告恢复。隔离的 Production mTLS 继续拒绝直接读取实验入口。下一步扩展真实 AOI 观察者负载配置。见 [V133](verification-evidence.md)。

Load Lab 与 wfctl 已支持实际 Runtime AOI 游标数量与半径，使用同一真实测量执行器。千、一万、十万实体的三档本机 CLI 验收均通过。大视口的 WebSocket 与 Chromium 渲染、持久多 Worker 和独立性能预算保留待验。见 [V134](verification-evidence.md)。

V135 已验证进程内 Coupled、Sticky 和持久 Coupled 的确认几何发布。真实三 Worker 浏览器按变更 ID 查看分裂，遇到已落盘而无确认应答的合并时报告采集缺口。合并撤出一个 Worker 后的多节点视口恢复待专项修复及验收。见 [V135](verification-evidence.md#v135-规范拓扑的原生发布)。

V136 修复已连接 Worker 从活动拓扑撤出后影响视口的行为。仍为有效成员且没有活动分配的节点返回当前拓扑版本的空投影。真实三 Worker 和 Chromium 核对合并后重同步的 WebSocket Snapshot、迁回实体的权威及冻结中的读取保护。见 [V136](verification-evidence.md#v136-持久几何合并后的视口重同步)。

V137 为进程内计划和调度补充独立回执作用域，并关联真实定时器的安排、替换、触发和失败。Chromium 从真实 SLG 定时器联动同一计划的原生提交，整套本地 E2E 通过。V132 的冻结工作树同时通过全仓常规、竞态及 Go vet。后续增量继续冻结复验。见 [V132 和 V137](verification-evidence.md)。

V138 将融合守卫 Tick 的回执验收扩展到真实双 Worker 和 etcd。确认情形核对两条原生提交，实际丢失确认时核对持久回执、采集缺口及同 ID 重放。见 [V138](verification-evidence.md#v138-持久融合-tick-的真实事务)。

V139 为 Runtime、Management 和 Studio 建立可重复的编译依赖检查，并加入现有 `make studio-test`。已实测无前端资产构建守护进程，独立 wfctl 查询真实双 Worker，人工注入的浏览器专用依赖触发失败。见 [V139](verification-evidence.md#v139-runtime-依赖边界与独立-management)。

V140 可经独立 Management v1 HTTP 捕获同一 Tick 的 10,000 个实体。真实十万实体世界的宽视口测量和协议分段负向检查已通过。当前浏览器与持久 Mesh 宽视口继续实现。见 [V140](verification-evidence.md#v140-单次采样的-management-宽视口)。

V141 将独立宽视口接入 Studio。真实 Chromium 在十万实体世界中完成一万实体的 Snapshot、持续 Delta、地图绘制与列表分页。权威环复用降低同负载下的绘制开销；宽视口网络负载、持久 Mesh 和大视口录制继续分别处理。见 [V141](verification-evidence.md#v141-chromium-宽视口和权威环复用)。

V142 在相同真实 Runtime 下通过 Load Lab 和 wfctl 观察两个万实体 WebSocket 消费者。独立 JSON 与 CSV 结果核对了 Management 逐页身份和两个完整快照后的有效 Delta。V137 冻结树的全仓常规、Race 和 Go vet 已全部通过。 [V142](verification-evidence.md#v142-load-lab-双万实体消费者)

V143 三轮实测把同一一万实体浏览器视口的 WebSocket 应用负载中位数从 9.13 MB/s 降至 4.26 MB/s。旧宽视口保持完整更新，已验证紧凑运动、完整更新与标准录制的协议边界。 [V143](verification-evidence.md#v143-宽视口紧凑移动-delta)

V144 双 Worker 验证实际 Sticky 边界的留权语义、etcd 提交修订和未确认采集缺口，并重复通过暂存 Coupled 的真实三 Worker 与 Chromium 测试。 [V144](verification-evidence.md#v144-sticky-几何提交与未知应答)

V145 在真实双 Worker、etcd 与 Management 环境对照原生采集关闭、仅事件、事件与 Trace。各组实际采集状态以正式 API 核验，并保留 250 ms 高频调度的失败样本。 [V145](verification-evidence.md#v145-原生事件和-trace-同负载对照)

V146 在真实千可见移动实体下对比活跃和关闭录制，独立 wfctl 校验三个活跃归档及一个触顶归档。录制边界保留，实时观察在自动停录后继续。 [V146](verification-evidence.md#v146-千可见实体录制对照)

V147 真实 mTLS 持久集群验收五类角色、实际 Trace 读取、直接写请求拒绝和授权取消。生产 Chromium 亦覆盖 Tester 与无显式授权的 Administrator。授权模型和角色矩阵均已核验；新增控制动作继续逐项验收。 [V147](verification-evidence.md#v147-真实生产角色权限矩阵)

V148 原生事件向 Timeline 表达 Sticky 权威卸载，记录与真实持久阶段和 Trace 对齐。实际成功、客户端应答重试和 Ready 拒绝后的终态均通过双 Worker 验收，浏览器核对空间与权威的不同归属。 [V148](verification-evidence.md#v148-sticky-权威卸载)

V149 独立 wfctl 输出带来源和新鲜度的诊断报告，已在实际本地 World、持久双 Worker、Gateway、Coordinator 和 etcd 上验证。V142 冻结树全仓常规、Race 及 Go vet 退出 0。 [V149](verification-evidence.md#v149-独立诊断报告和来源完整性)

V150 独立持久 Management 的宽视口已从一个 Worker 的单次实际投影核对 10,000 实体。捕获序列及拓扑作用域明确，标准读取保持原预算。跨 Worker 宽视口继续验收。 [V150](verification-evidence.md#v150-持久-worker-独立宽视口)


V151 真实双 Worker 已通过跨节点宽视口、单 Worker 选择和换代后的完整重同步验收。Chromium 显示一万实体。Production mTLS 拒绝错配实例。持久 Mesh 的分级负载对照和长期资源预算继续测量。 [V151](verification-evidence.md#v151-双-worker-聚合宽视口与重同步)

V152 独立 wfctl 已核对真实 Worker 重启后的事件游标及缺口。真实进程中断和超时均输出完整 NDJSON 并使用规定退出码。正式 CLI 验收已更新，托管 CI 上传仍单独跟踪。 [V152](verification-evidence.md#v152-独立-wfctl-进程换代取消和超时)

V153 持久 Mesh 宽视口负载加入每连接应用字节与 TCP 负载计量。万实体两种编码均通过且各观察 2,431 个实体。十万实体双、四 Worker 两消费者均观察 9,577 个完整结果，输入固定时隙门槛仍失败。补测基线与持续资源。 [V153](verification-evidence.md#v153-持久宽视口的应用与-tcp-负载)

V154 Gateway 的原生观察者开立和关闭已验实际玩家首帧、重复读取、显式离场、空闲回收及 Chromium Timeline。 [V154](verification-evidence.md#v154-gateway-玩家投影开启与关闭)

V155 持久 Worker 的原生开始与正常停止已从真实独立 NDJSON 订阅核对，实际 SIGTERM 后进程正常退出。 [V155](verification-evidence.md#v155-worker-正常退出原生事件)

V157 当前 Management 契约、实际 mTLS 错误及版本协商均通过 Race。新旧独立 Beacon 与 wfctl 两向读到相同真实实体和原生事件数，补齐宽视口、回执和存储整数序列化检查。 [V157](verification-evidence.md#v157-management-契约回归与双向兼容)

V156 持久双 Worker 的 444 秒观测通过固定轮次、两个 WebSocket 消费者及进程资源采样。记录 Studio 与 Worker 的实际 RSS 和 CPU，etcd 历史增长与更长稳定性分别跟踪。 [V156](verification-evidence.md#v156-持久双-worker-持续观察)

V158 独立 Management 与 wfctl 已通过真实 mTLS、Sticky 权威迁移、持久中止与幂等回执。动作授权与拓扑取消独立，原 Worker 受围栏拒绝。继续接入 Studio 管理工作空间。V149 冻结树全仓常规、Race、vet 已通过。 [V158](verification-evidence.md#v158-正式-management-授权权威迁移)

V159 Production Studio 已通过真实 Chromium 复验独立授权的 Sticky 权威迁移、精确目标确认、原生事件联动和持久审计。原有取消授权不继承新动作，实际迁移保留物理 Cell 并推进权威 Epoch。节点维护、Drain 及其他管理路径继续实施。 [V159](verification-evidence.md#v159-studio-生产权威迁移与审计)

V160 四 Worker、三 etcd 在同一十万实体负载对照中启用 V2 紧凑持久写入。双 Studio 宽视口无截断，纯 Runtime 与双消费者均未通过原固定时隙门槛。 [V160](verification-evidence.md#v160-四-worker-十万实体紧凑持久写入复验)

V161 项目目录可登记有序测试套件，复用同一运行器混跑项目与内置场景。真实 Chromium、无浏览器 Studio 和 wfctl 已通过，失败和缺少能力的用例仍会出现在报告和 JUnit 中。 [V161](verification-evidence.md#v161-项目套件端到端执行)

V162 项目场景已支持说明、标签、uint64 种子、有界初始坐标、Profile 配置和实际超时。Go、CLI、无浏览器 Studio 和 Chromium 使用同一目录和真实 Runtime 验收。资源前置条件另行处理。 [V162](verification-evidence.md#v162-种子初始状态与真实-profile-配置)

V163 真实分布式故障恢复验收整组通过。当前持久、Sticky、Gateway 及 Storage 故障路径按实际运行模式核对恢复，Chromium 验证 Worker 换代与视口重新同步。 [V163](verification-evidence.md#v163-分布式故障恢复整体验收)

V164 项目场景的资源前置条件读取实际 Management 能力和范围内实体计数，并在缺少资源时停止于游戏命令之前。独立 CLI、无浏览器 Studio 和 Chromium 继续使用统一的项目超时及套件预算。可扩展 Scenario Framework 达到当前验收范围，分布式回归场景覆盖仍独立跟踪。 [V164](verification-evidence.md#v164-场景资源前置条件及共享运行预算)

V165 真实持久 Timer 调度的旧权威与旧代际围栏已发布原生拒绝，关联实际 HTTP Trace，并独立校验没有持久调度。Chromium 可从原生 Timer ID 过滤直接打开 Trace。 [V165](verification-evidence.md#v165-原生-timer-围栏拒绝及-trace)

V167 两种历史 Worker 与当前实际持久格式的拒绝兼容路径通过。V158 冻结树全仓常规、Race 和 Go vet 退出 0，当前更晚源码仍需冻结复验。 [V167](verification-evidence.md#v167-真实历史-worker-围栏和全仓冻结回归)

V169 采样推导事件补齐可追溯的实际采样 Tick、拓扑与状态版本。Chromium 在同一个实际 Runtime 中核对原生和推导包络，录制、Management 和 Studio 竞态回归通过。 [V169](verification-evidence.md#v169-实际采样事件一致包络)

V166 通过面向当前实现的 Chromium 全工作空间验收。真实 Sandbox、Mesh、Chaos 和 Production 的专项共 39 个用例通过。工作空间尚缺的管理或性能功能继续对应各自需求。 [V166](verification-evidence.md#v166-完整-chromium-工作空间回归)

V168/V170 在十万实体的四 Worker、多投票 etcd 和双 Studio TCP 观察中启用现有的已校验布局复用。V170 的开启与关闭两组均通过原 500 ms 时隙。八 Worker 及重复开销对照另行执行。 [V168/V170](verification-evidence.md#v168-和-v170-十万实体完整观察与固定时隙)

V171 检查正式事件流对慢读的实际写入超时、同一 Runtime 的持续 Tick、已确认的状态变更与后续缺口。 [V171](verification-evidence.md#v171-慢事件消费者写入超时和实时-tick)

V172 八 Worker 十万实体按原时隙扩档。两个宽视口消费者均完整，纯 Runtime 和双消费者累计时隙失败。观察阶段成为该工况瓶颈，原门槛保留。 [V172](verification-evidence.md#v172-真实八-worker-十万实体性能扩档)

V174 非 Sticky 持久 Worker 排空接入正式 Management API、wfctl 和 Production Studio。实际暂存合并保持实体与待执行 Timer，规范收据、事件与持久审计可复查。适用共享完整边界的两个 Cell，由原 Runtime 发布与围栏流程执行。World 生命周期操作及更广的维护能力继续按验收矩阵跟踪。 [V174](verification-evidence.md#v174-真实-production-worker-排空)

V173 的持久 Mesh 真实 Runtime 负载完整，但 Studio 探针采样容量使连线提前结束。后续探针保留有界精确延迟样本，并以实际负载终点验收连接覆盖。V176 已开始重复运行。 [V173](verification-evidence.md#v173-双-studio-测量窗口缺口)

V175 启用非持久 Mesh 的固定分配原生事件。共享引擎 Space 的实体变更源，Worker 生命周期和路由拒绝在同一来源发布。Chromium 已核对来源、权威和版本，直接接口验证换代重连。 [V175](verification-evidence.md#v175-固定-mesh-原生实体和权威拒绝事件)

V177 完成契约 §24.3 的真实 Runtime 集成验收。持久与非持久夹具覆盖实际引擎组件、真实 Gateway AOI、Ghost、持久 Timer、权威移交、命令重试、Worker 故障恢复及 Management 重同步。 [V177](verification-evidence.md#v177-真实-runtime-集成验收)

V178 事件查询和订阅支持 TimerID 精确过滤。正式管理详情保留真实组，计划替换取消和直接调度使用各自操作作用域。独立 CLI、真实持久 Mesh 和 Chromium 通过。 [V178](verification-evidence.md#v178-timer-精确订阅和实际计划分组)

V176 十二分钟真实持久环境及双 Studio 观测完成。两条视口持续到负载终点且无截断。Studio RSS 的首末窗口接近，etcd RSS 增长与逻辑已用空间分别跟踪。 [V176](verification-evidence.md#v176-真实持久双视口完成十二分钟)

V179 八 Worker 十万实体的共享 AOI 和供应端增量复验保持载荷和原门槛。供端已按增量工作，双 Studio 视口完整。两组均未通过原固定时隙，继续跟踪观察阶段。 [V179](verification-evidence.md#v179-八-worker-十万实体共享-aoi)

V180 含 V178 的独立冻结树已通过全仓常规测试，包含 918.886 秒真实分布式测试。全仓 Race 发现标准 SLG 场景在原生事件窗口报告 `capture_incomplete`，分布式竞态包通过，包含 1168.263 秒实测。旧冻结树因 SLG 缺口整体退出 1。其前序完整通过证据见 V167。

V181 持久命令、Timer 调度和计划可用各自的正式回执作用域。相同文本 ID 的三个规范记录通过独立 wfctl、实际 Worker 重启和 Chromium 复验。 [V181](verification-evidence.md#v181-持久计划与调度独立回执)

V182 持久计划和调度的原生接收、提交、去重重放和已确认拒绝已通过真实集群及 Chromium。精确作用域查询隔离相同公开 ID，提交事件可复查真实业务回执及当前 Trace。 [V182](verification-evidence.md#v182-原生调度与计划生命周期)


V183 对八 Worker 共享 AOI 读取增加分阶段诊断。实际拉取供应端数据为主要耗时，本地组装及最终索引查询较短。原时隙验收保持失败。 [V183](verification-evidence.md#v183-八-worker-观察分段诊断)


V184 本地开发、内嵌、独立接入、真实持久多进程和 Sandbox 均已启动验证。两份独立构建目录的 Web 和 Go 产物一致。远程只读在内部网桥三容器验证 mTLS，授权 Production Chromium 复验通过。 [V184](verification-evidence.md#v184-可复现构建和实际部署)

V185 在同一真实负载检查按完成顺序继续拉取的候选调度。两组均未通过八 Worker 十万实体的固定时隙。保留对照数据，撤回该候选。 [V185](verification-evidence.md#v185-供应端完成顺序候选)


V186 合并供应端首个分页编码前后的拓扑成员检查，保持精确 revision 和最终清单校验。真实八 Worker 纯 Runtime 仍超时，双 Studio 尚有三轮超时，视口完整。 [V186](verification-evidence.md#v186-原子供应端页面围栏)

V187 修复标准 SLG 场景在全仓 Race 中暴露的并行事件发布竞争。预留序号保证来源顺序，严格 Gap 断言保持。聚焦重复 Race 和真实 Mesh/Gateway 通过，完整冻结树待复验。 [V187](verification-evidence.md#v187-并发原生发布与标准场景完整性)


V188 在包含 V187 的独立冻结树 `7b808773715394f61b9d4809380211e1d314d45a` 完成 `make verify`，常规、全仓 Race 和 Go vet 退出 0。冻结之后的生产实体移除和负载编排已有聚焦验收，后续持续验证。

V189 的双方已建立 AOI 工况确认出真实完整建档帧与第一轮增量。相同 500 ms 固定门槛未通过，长尾包含实际输入阶段开销。 [V189](verification-evidence.md#v189-八-worker-冷观察与已建立-aoi)

V190 在正式 mTLS Management、wfctl 和 Production Studio 中支持精确单实体移除。既有 Runtime 协议提交 tombstone、Timer 清理及独立回执。具备范围拒绝、旧状态冲突、真实换代重放和持久审计。World 生命周期、诊断控制与录制控制继续按矩阵实施。 [V190](verification-evidence.md#v190-真实-production-实体移除)


- V197：八 Worker 十万实体冷 AOI 下调整到 32 并行输入，两套纯 Runtime／双 Studio 均通过原 500 ms 门槛。16 并发冷启动失败和已建立 AOI 的对照保留。
- V196：已验按 Worker 及实例授权的真实限时 Trace 采集。CLI、Chromium、双层授权、规范事件和落盘审计通过。生产视口遇到共享上游 429 时在原请求期限内做一次有界重试，两轮全生产 Chromium 通过。
- V195：八 Worker 十万实体，16 并发派发在已建立 AOI 下两套纯 Runtime／双 Studio 对照均通过原时隙。冷启动纯 Runtime 通过，双 Studio 首轮仍超时，保留原阈值和记录。
- V194：真实持久 Worker 可对选定实体发布提交后的同 Cell 状态变化。独立 etcd 状态、事件 revision、Trace、竞态与 Chromium 证据通过。
- V193：Load Lab 和 wfctl 共用受限持久 Mesh 执行器。真实 CLI 验证一至八 Worker、千及万实体；Chromium 验证状态、取消、清理、历史、报告和生产禁用。
- V192：宽视口在低倍率下按真实 Chunk 聚合密度，保留完整 WebSocket 观测、选择与恢复实体绘制。三轮真实一万实体 Chromium 完成定量对照，13 项本地 E2E 通过。
V191 已验证真实 etcd 和受管 Worker 堆采样，区分上次 GC 存活堆、运行时映射及进程 RSS。三十分钟真实双视口复验已启动，继续核对压缩后的实际资源。 [V191](verification-evidence.md#v191-真实持久堆和驻留采样)

V198 完成中英文 Studio 使用入口、相应语言的主页链接与双语排障，已核对文档链接及独立 Runtime 的正式 CLI 命令。V201 将真实本地 Tick 和视口预算纳入共享场景，在 wfctl、Test Lab 和 CI 使用同一执行器。本地 Go Race、CLI/JUnit 和 Chromium 全量用例通过。托管上传及更长时间的持久 Mesh 回归继续在矩阵跟踪。见 [V198 与 V201](verification-evidence.md#v198-中英文-studio-使用指南)。

V202 补齐本机 Management 读端的实例绑定验证。相同地址上的真实 Runtime 或持久 Worker 重启时，旧实例不能获得新实体及事件，新实例须经发现建立基线。已通过 Go Race、实际持久重启及 Mesh 和 mTLS Chromium 回归。见 [V202](verification-evidence.md#v202-management-实例绑定)。

V203 将真实玩家 AOI 的进入与离开、对应规范实体的 Ghost 生命周期，以及同一输入 ID 仅造成一次健康变化纳入 CLI、CI 及 Test Lab 共用的本地用例。幂等预设也可在 Playground 直接操作。四个本地回归场景和十五个 Chromium 用例通过。见 [V203](verification-evidence.md#v203-本地场景真实-aoighost-与重复命令)。

V200 常规全仓验证在 Production 排空事件的单来源查询失败，竞态和 Vet 尚未开始。V206 通过两个真实发布来源复验，并在隔离 etcd 事务门控下证实 East 受理和 West 规范提交这一组合。浏览器通过已授权的单 Worker 观测连接验证同一变更。下一份冻结工作树继续做全仓复验。见 [V206](verification-evidence.md#v206-生产排空的实际发布节点)。

V204 补齐普通持久跨 Worker 移交的共享可执行场景，独立验证原生阶段、单次规范提交、Trace、两次精确回执及资源回收。与本地场景及受控真实故障用例一起覆盖强制自动回归场景。真实 Go 和 Chromium 通过，托管 CI 上的报告上传单独跟踪。见 [V204](verification-evidence.md#v204-正常持久跨-worker-移交场景)。

V205 用真实 Chromium 添加合成与光栅阶段采样，并将已实际使用的短回归、分布式定时和录制预算集中记录。三组宽视口观察完整，保留浏览器回调及交换时延的波动。硬件 GPU 时间、远程网络和存储稳态仍在矩阵跟踪。见 [V205](verification-evidence.md#v205-chromium-合成阶段采样)。

V207 将已保存地图 Chunk 的精确版本和大小接入独立 Management 和 wfctl。实际本地地图写入、双持久 Worker 和 mTLS Viewer 均通过，East 重启后可复查 West 的原有地图记录。见 [V207](verification-evidence.md#v207-实际-chunk-元数据检查)。

V209 接入实际 Worker 边界保留的精确 Ghost 检查。正式独立 API 与 Studio 可以核对持有节点、供应节点、版本和覆盖；真实变更及移除经双 Worker 与 Chromium 验证。此入口范围限定于边界区域的实际缓存。见 [V209](verification-evidence.md#v209-实体边界-ghost-检查)。

V210 增加 CLI 管理视口录制。独立实时 Runtime 的初始 Snapshot 和 Delta 归档可直接在 Studio 导入并定位；真实内核测试同时验证超时不导出和实例约束。见 [V210](verification-evidence.md#v210-独立管理视口录制)。

V211 核对独立管理读取。进程内真实写入持锁时，HTTP 到期退出，原移动完成后可再次读取；高密度世界拒绝跨工作量上限的查询。双 Worker 独立入口验收已发布投影、规范实体、分区和查询约束。见 [V211](verification-evidence.md#v211-独立管理读取与写锁期限)。

V199 四十五分钟持久试验已完成。固定时隙、双 Studio 和独立采样通过；Worker 与 Studio 资源中位数在已测区间。etcd 逻辑占用和驻留内存继续增加，保留原稳定性状态。见 [V199](verification-evidence.md#v199-持久双-worker-四十五分钟)。

V212 将真实持久 Timer 的前置版本失效连到同一次已确认的跳过回执、原生诊断和执行 Trace。Chromium 按 Timer ID 核对并打开执行链。见 [V212](verification-evidence.md#v212-持久-timer-已确认失败)。

V208 顶层普通、Race 和 Go Vet 均通过，覆盖正常分布式场景与 V206 排空证据修正。后续代码继续独立验收。见 [V208](verification-evidence.md#v208-冻结树全仓复验)。

V214 生产模式独立 Runtime、wfctl 与 Studio 均支持受控持久 Worker 观测录制。Chromium 核对独立动作权、真实归档的 Replay 和持久审计。全局 World 生命周期、长期录制管理及更广的节点维护仍各自跟踪。见 [V214](verification-evidence.md#v214-生产受控观测录制)。

V217 用独立 Management 归档库满足生产录制和 Runtime 依赖方向。原工具调用兼容，依赖检查规则保持原样。见 [V217](verification-evidence.md#v217-独立管理归档依赖)。

V213 在两轮固定真实负载中核对一条成功的唯一输入保留一条活跃业务回执。实际压缩历史并未移除这些回执。该实验只读取并统计临时集群，未改写保留契约。见 [V213](verification-evidence.md#v213-持久回执和压缩历史对照)。

V219 在当前代码复验生产和 Sandbox 安全。真实两集群、四项规范状态管理、限时 Trace、录制以及直接拒绝实验均有 Chromium 或独立 mTLS 证据。见 [V219](verification-evidence.md#v219-生产入口安全复验)。

V220 为真正的源 Worker 退出补齐原生移交验收。目标联结 Ready、自治提交与实际激活，持久回执确认同一个 MigrationID，并验证原请求重试无重复推进。见 [V220](verification-evidence.md#v220-源-worker-退出后的移交)。

V221 在真实批量移交的三种容错路径中核对唯一原生提交和规范终态。两轮均验收；标量和 Sticky 的已验路径仍保留各自证据。见 [V221](verification-evidence.md#v221-批量移交真实提交)。

本地 Chromium 验证原 Playground 场景进入共用 Test Lab 和观察回放。Load Lab 的本地及持久 Mesh 执行身份由实际运行产生，进度、完成及历史一致。生产双集群拒绝交叉作用域，真实进程重启后 Administration 显示新实例，另一集群保持在线。短模式全仓 Race、Go vet 和架构依赖已通过，冻结的全量回归继续执行。半小时 Chromium 在地图渲染启动遇到超时，保留原日志并补独立渲染启动及资源诊断。见 [V308](verification-evidence.md#v308-本地场景到实验及负载回执)、[V310](verification-evidence.md#v310-真实-mesh-故障及负载工作空间)、[V311](verification-evidence.md#v311-双集群的实例管理范围)。
