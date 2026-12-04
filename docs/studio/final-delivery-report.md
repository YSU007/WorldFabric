# WorldFabric Studio 交付与验收报告

## Executive Summary

WorldFabric Studio 已形成面向 Sandbox、Development 和 Production 的真实 Runtime 工作台。管理接口、命令行、场景执行和工程测量可以由独立客户端调用。在已记录的运行模式和能力边界内，完成 Stage 5 的实现和真机验收。优先清单 81 项、完整矩阵 1414 项均已验证。工具的结构化统计和独立按原文锚点的计数一致，已用两种方式验证。 [完整契约](COMPLETION_GOAL.md) · [验收矩阵](acceptance-matrix.md) · [当前状态](implementation-status.md)

## Architecture

Runtime 保存权威世界、定时器、事务及围栏状态。Management v1 通过模式适配器暴露经过版本和范围约束的观察、诊断、追踪、回执及控制。Studio Server 管理连接、鉴权、数据聚合、视口订阅和受管实验，Web 负责显示和交互。wfctl 和自动化运行程序直接复用协议及场景执行器。 [架构与依赖](architecture.md) · [Management v1](../management-api/README.md)

## Implemented Capabilities

- 独立 World、Space、Cell、实体、权威、Ghost、Observer、持久定时器与命令回执检查，包含受限分页和空间视口。
- 版本化原生事件、采样推导标识、来源游标、丢失检测、重新同步，及关联真实 Command、Migration 和 OpenTelemetry Span 的查询。
- 真实 Cluster 拓扑、Worker 和 Gateway 指标、可用性、时窗、热区及节点和实体之间的上下文跳转。 [当前能力](capabilities.md) · [真实事件与追踪](verification-evidence.md#v345-management-trace-关联查询)
- 可版本化场景和断言、共用测试套件、可审计的 Worker 和网络实验、Load Lab、性能对照、观测录制、固定 Tick 模拟重放及首次差异定位。 [操作入口](README.md) · [性能预算](performance-budget.md)
- mTLS、独立上游凭据、服务端角色和连接范围、默认只读及按动作授权、持久回执和隔离。 [安全与权限](security.md)

## Repository Changes

| 路径 | 主要变更 |
| --- | --- |
| `internal/runtimeevents`、`internal/telemetry`、`internal/meshnode` | 已确认的运行时事件、跨节点追踪、状态发布及采集约束。 |
| `management/v1`、`management/worker`、`internal/managementhttp` | 正式版本协议，作用域与模式适配，授权和独立运行时接口。 |
| `internal/studio`、`web/studio` | 连接、聚合、实验与录制入口，工作空间状态和上下文导航。 |
| `scenario`、`recording`、`cmd/wfctl` | 共享场景与断言、真实过程报告、容量验证、回放检查和外部消费者。 |
| `tests/distributed`、`web/studio/tests`、`.github/workflows` | 真进程、多集群、浏览器、延长实验和 Linux 工具链。 |
| `docs/studio`、`docs/management-api` | 需求追踪、架构、兼容性、部署、安全、性能、决策及工程运行证据。 |

## Management API

v1 使用能力发现、来源标识、版本及明确错误语义。高精度标识以十进制字符串传输，事件续读按具体来源分代。读和写凭据、玩家和管理生命周期分别受服务端校验。持久拓扑、节点维护、采集和实体控制仅公开实际支持的动作。请求确认和执行结果遵循当前权威、Epoch、围栏与回执契约。固定 Sticky 布局的受限操作返回 Unsupported。 [协议及兼容性](../management-api/README.md) · [Production 管理](verification-evidence.md#v352-正式世界管理组合) · [受授权采集](verification-evidence.md#v355-授权采集与能力边界)

## Runtime Changes

Runtime 以有界环发布真实操作事件，复用 OpenTelemetry 的跨节点上下文，折返读取保留 Management 投影与正式事务的先后关系。固定 Tick 本地驱动负责受支持的模拟重放。持久 World 的受控拓扑和 Worker 生命周期复用正式状态转换。 [架构记录](decisions/ADR-001-native-handoff-events.md) · [确定性范围](decisions/ADR-004-deterministic-local-replay.md) · [真实回放复验](verification-evidence.md#v379-真实模拟重放的范围复核) · [Worker 准入](decisions/ADR-017-production-worker-admission.md)

## Studio Workspaces

| 工作空间 | 有真实运行证据的入口 |
| --- | --- |
| World Explorer | 视口查询、地图图层、定位、跟随、框选及新基线。 |
| Entity Inspector | 组件、位置、权威与 Epoch、Ghost、活动计时器和回执。 |
| Cluster Explorer | 实际 Worker、Gateway、Coordinator 和存储成员及其可用性，显示拓扑与采样来源。 |
| Event Timeline | 有来源的过滤、暂停、阶段关联、缺口与导出。 |
| Trace Explorer | 真实 Span 瀑布、命令和迁移查询、事件与节点跳转。 |
| Profiler | 真实 Runtime 和进程指标、时间窗口、热点及采样状态。 |
| Playground | 场景发现、内置 MMO 与 SLG、独立玩家视图及复现实验导航。 |
| Test Lab | 注册场景、真实执行、步骤、断言、结果、取消及报告。 |
| Chaos Lab | 受管进程故障、真实接管与恢复、可用性、进度及审计。 |
| Load Lab | 本地和隔离持久 Mesh 的真实负载、进度和结果导出。 |
| Recording & Replay | 观测留存、历史播放、摘要和导入，固定 Tick 模拟执行和差异。 |
| World Administration | 当前实例、World、Space、受权动作、确认、实际回执及审计。 |

模式、范围、授权和浏览器证据逐项单独查看。 [工作空间的实际来源与验收](capabilities.md#工作空间的实际来源与验收)

## Developer Toolchain

wfctl 复用 Management、Scenario、Benchmark 和录制接口，支持连接配置、认证、超时、结构化结果和稳定错误。外部工具可使用管理协议、Go 场景注册或项目场景目录。CI 复用实际 CLI，已在隔离 Linux 执行工作流的命令并核对 JSON 与 JUnit。托管调度及制品上传仍未实测。 [CLI 与构建](README.md#wfctl) · [扩展指南](extension-guide.md) · [实际 Linux 报告](verification-evidence.md#v374-工作流所定义的真实-linux-报告)

## Test Evidence

阶段复验使用 `make verify GO_TEST_TIMEOUT=30m`、`make studio-test`、`make studio-e2e` 和相应真实持久、Production、专项浏览器入口。保留全仓普通和竞态、Go vet、真实故障、角色隔离及持久结果，以及原性能阈值下的修复前后对照。Vite 生产构建与各工作空间验收分别记录。

现行 Runtime 并发回归覆盖普通及竞态持久用例。截至最后验证，流程仍保留真实环境失败的原始测试，包含 Chromium 地图保留、Chaos 过期状态、Production 目录恢复和原 Tick 阈值的隔离复验。 [完整测试台账](verification-evidence.md) · [全仓回归](verification-evidence.md#v400-全仓回归与最终-go-增量) · [Studio 正常工作流](verification-evidence.md#v409-最终浏览器与场景候选) · [独立构建一致性](verification-evidence.md#v387-构建一致性和文档内链)

## Distributed Verification

受管沙盒和持久多进程部署实测 Authority Handoff、Epoch、旧围栏、确认及取消、失联与重新同步、定时器和幂等回执，包含真正停止 Worker、恢复和 Standby 接管。Gateway 会话重连使用原会话和新的客户端连接验证，证据与 Worker 恢复分开。 [持久 Mesh 与隔离实验](verification-evidence.md#v368-持久-mesh-与实验工作空间) · [两个独立生产集群](verification-evidence.md#v311-双集群的实例管理范围)

## Performance Report

在已记录的 Apple M4、macOS 和独立 Linux 条件下，层级实验分别测量 Runtime、管理 HTTP、主动观察、Studio WebSocket、浏览器渲染、事件、追踪和录制。报告同时记录规模、Worker 数、负载、阈值、尾部指标、未通过样本及适用范围。可选百万实体为合成世界规模实验。写入后端有持久容量和单独的物理文件占用，观察数据与存储和浏览器引擎的内部增长独立记录。两组相反顺序的四 Worker 负载均符合原时隙，历史受干扰失败保留。正式 Chromium 在同一标签页完成半小时重复连接、重连、录制与卸载。Go Race 与真实持久观察另有半小时和更长证据。 [性能预算](performance-budget.md) · [四 Worker 分层复验](verification-evidence.md#v405-四-worker-原预算复验) · [早期分层记录](verification-evidence.md#v222-持久-management-与-studio-分层) · [正式半小时](verification-evidence.md#v371-正式-chromium-半小时资源验收) · [实际浏览器渲染](verification-evidence.md#v229-真实-metal-渲染与进程驻留) · [百万实体](verification-evidence.md#v239-百万实体与真实-studio-视口)

## Security Report

生产支持明确配置的 TLS 和 mTLS，默认只读。不同连接的凭据位于服务端，Viewer、Developer、Tester、Operator 与 Administrator 的角色检查落实到实际入口。真实负向测试覆盖拒绝越界查询及操作、不同实例及 World、恶意配置地址、Origin、范围、资源限额和审计。实验只操作本次在隔离环境中创建的受控资源。 [安全协议与权限表](security.md) · [安全及架构复核](verification-evidence.md#v360-安全模式与管理架构复核) · [管理输入与持久审计](verification-evidence.md#v367-生产管理输入上限与持久结果)

## Acceptance Matrix

矩阵为当前事实来源。根契约保留原文；检查点及验收代码可机械复核每个 Requirement ID、原文位置及记录状态。 [验收矩阵](acceptance-matrix.md) · [结构及证据复验](verification-evidence.md#v376-验收矩阵结构与证据复核)

## Run Instructions

```sh
make studio
make studio-mesh
make studio-test
make studio-e2e
make studio-chaos-test
make studio-chaos-e2e
make studio-production-control-e2e
make verify GO_TEST_TIMEOUT=30m
python3 -B tools/studio_acceptance.py
```

运行持久 Mesh 和 Sandbox 实验需要对应的本机 `etcd` 与受管产物。独立连接、证书配置、真实 Runtime 源和复验输出参照部署说明。 [本地与远程部署](deployment.md) · [命令与资源要求](README.md)

## Known Limitations

- Production 管理针对配置的 World 以及 Runtime 已提供的正式动作。完整持久 World 的全局启停由部署生命周期管理。
- 固定 Tick 的进程内 Runtime 支持已验证的确定性模拟重放，可归档进程外取得的实际输入值。对无法保证独立调度、网络时序和跨进程持久化顺序的操作，使用已验证的 Input Re-execution 重新执行场景并核对结果。
- 性能预算覆盖报告列明的设备和负载。托管 GitHub Actions 调度及上传需要远端分支包含候选版本，当前通过隔离 Linux 验证工作流命令和实际报告结构。
- 所有剩余的逐条状态、采样失败和复验记录仍保留在 [验收矩阵](acceptance-matrix.md) 与 [证据台账](verification-evidence.md)。

## Remaining Blockers

持久 Goal 的强制项判定见 [完成条件](COMPLETION_GOAL.md#25-definition-of-done) 和 [当前状态](implementation-status.md)。在已承诺和适用部署范围内，验收矩阵无待解决的强制项。各部署约束、可选托管运行和不具备的 Runtime 模式能力见本报告以及矩阵的 Limitations。
