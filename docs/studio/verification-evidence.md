# Studio 验收证据

本批验证在 2026-12-03 的工作区执行，基础 revision `3cb9204b39c683e220f9a1665dce8cea3fe1dc1d`。V2–V8 使用 Stage 1 原生迁移事件改动。环境为 macOS 26.5 arm64、Go 1.27.1、Node 26.12.0、etcd 3.7.1 和本地 Chromium。分布式测试使用专属本机进程、临时数据目录和测试配置。

| 证据 | 命令 | 实际结果与限制 |
| --- | --- | --- |
| V1 | `go test -short ./...` | 修改前和修改后均退出 0。short 跳过需要完整环境的长测试。 |
| V2 | `go test -race -short ./internal/runtimeevents ./internal/authority ./internal/studio/... ./management/...` | 退出 0。覆盖缓冲上限、过滤游标、竞争丢失、未知提交、拒绝及幂等重试。 |
| V3 | `go test -count=1 -timeout=5m ./tests/distributed -run '^TestStudioManagementObservesDurableWorkers$' -v` | 退出 0。真实多进程验证迁移阶段、精确回执、事件源、游标、进程停止与代际变化。详见下方。 |
| V4 | `npm --prefix web/studio run build` 及 `make studio-e2e` | 均退出 0。四个浏览器用例覆盖独立 Runtime 接入、MMO 重连、SLG Sticky、Test Lab 与观察回放。Native Timeline 的专用多进程浏览器用例待新增。 |
| V5 | `go test -count=1 -timeout=5m ./tests/distributed -run '^TestWorkerTickTraceAcrossNativeHandoff$' -v` | 退出 0。普通和批量真实 Tick 移交包含跨 Worker Trace，管理事件的 TraceID 和 SpanID 与同一节点的实际 OTLP 样本匹配。 |
| V6 | `go run ./cmd/studiod -sandbox -verify-scenario mmo-seamless` 与 `go run ./cmd/studiod -sandbox -verify-scenario slg-sticky` | 均退出 0，真实 Profile 执行跨 Cell 并分别验证 Epoch 前进与权威保持。 |
| V7 | `go test -count=1 -timeout=5m ./tests/distributed -run '^TestDurableHandoffFaults$' -v` | 退出 0。真实多进程在 Ready 拒绝、响应丢失、Worker 重启和存储中断下验证权威与回执。当前由 Go 集成测试编排。 |
| V8 | [移交微基准的精确命令和样本](performance-budget.md) | 修改前及同轮开关对照均退出 0。规模、远程和浏览器成本尚未度量。 |
| V10 | `make studio-mesh-e2e` | 退出 0。在 Chromium 与真实 Coordinator、两个持久 Worker、Gateway、etcd 和独立 Studio 中运行迁移事件用例。核对目标 Worker 的 Ready、提交阶段、命令过滤、暂停和导出的统一 MigrationID。 |
| V12 | `go test -timeout=5m -count=1 ./tests/distributed -run '^TestAutomaticStandbyPromotesAfterWorkerKill$' -v` | 退出 0。启动真实备用 Worker 后停止原进程，通过受限 Management API 读取启动事件、原成员失效及接管事件。变更 ID 与规范拓扑匹配，并检查原权威围栏、定时器和回执。 |
| V13 | `go test -race -short ./engine/world ./management/... ./internal/studio/...` 及 `make studio-build studio-e2e` | 本地真实 Space 验证原生实体、Ghost、AOI、旧 Epoch 拒绝及逻辑定时器。浏览器使用真实 MMO/SLG 命令，分别验证本地原生权威和定时器来源。 |
| V14 | `go test -count=1 -timeout=5m ./tests/distributed -run '^TestWorkerTickTraceAcrossNativeHandoff$' -v` 及 `go test -race -short ./internal/telemetry ./internal/studio/... ./management/... ./cmd/worldd` | 均退出 0。真实标量和批量跨 Worker 移交中，两个 Worker 的管理 Trace 和 OTLP 再现相同的 Span ID、父级和操作名，均有权威事务 Span。错误 World 范围返回未找到。缓冲覆盖、竞争丢失、保留过期和样本上限有独立测试。 |
| V15 | `make studio-mesh-e2e` | 退出 0，一项真实 Chromium 用例从迁移事件打开 Trace，检查东西两侧来源和权威事务 Span，并使用实际 CommandID 及 MigrationID 匹配 Trace。 |
| V16 | `go test -count=1 -timeout=5m ./tests/distributed -run '^Test(StudioManagementObservesDurableWorkers\|AutomaticStandbyPromotesAfterWorkerKill)$' -v` 及 `go test -race -short ./internal/meshnode ./internal/studio/... ./management/... ./cmd/worldd` | 均退出 0。实测停止一个 Worker 后，另一个 Worker 可继续报告连接及就绪，失联节点不提供就绪值。不同 World/实例被拒绝。备用进程在登记后就绪，正式接管后报告新角色及对应的规范拓扑版本。 |
| V17 | `make studio-mesh-e2e` | 退出 0，一项真实双 Worker Chromium 用例检查东西两侧连接、就绪和从指定 Worker 打开已过滤事件。 |
| V18 | `go test -count=1 -timeout=5m ./tests/distributed -run '^Test(NativeWorkerOwnsBoundaryGhostBeforeAnyObserver\|SupplierReplicaLeasesFollowNativeGatewayObservers)$' -v` 及 `go test -race -short ./internal/meshreplica ./internal/meshnode ./management/...` | 均退出 0。真实 Worker 核对边界 Ghost 的建立、更新、移除、供给来源、Epoch 和公开视图版本。真实 Gateway 触发区域观察的提交、显式释放和供给 Worker 重启后的同一观察者重新同步。缓存测试另验证失败尝试不产生生命周期及超时清理。 |
| V19 | `make verify` | 退出 0。隔离工作区索引树 `7becb38995fe808c96288b62b3709362ecdc577f`，覆盖原生持久和本地事件、Worker 接管及 HTTP 回调顺序修复。通过常规及竞态全量测试和 Go vet，两个分布式包任务分别耗时 698.497 s 和 706.481 s。后续 Trace、Topology 和 Mesh 观测增量使用各自的验证记录。 |
| V20 | `go test -race -short ./management/... ./internal/studio/...`、`go test -count=1 -timeout=5m ./tests/distributed -run '^TestStudioManagementObservesDurableWorkers$' -v`、`make studio-mesh-e2e studio-e2e` | 2026-12-04，全部退出 0。真实双 Worker 诊断按进程归属核对 Goroutine 与 GC 桶计数。浏览器验证从指定 Worker 打开 Profiler、过滤其他 Worker 及查看该 Worker 的暂停分布。旧的独立连接与 Sandbox Chromium 用例通过。 |
| V21 | `go test -count=1 -timeout=5m ./tests/distributed -run '^TestGatewayProducesNativeAuthorizedAOIEvents$' -v`、`go test -race -short ./internal/gateway ./internal/studio/... ./management/... ./cmd/gatewayd ./cmd/studiod ./cmd/worldd`、`make studio-mesh-e2e` | 2026-12-04，均退出 0。真实 Gateway 和双持久 Worker 验证授权 AOI 进入、无变化不重复、显式重新同步和离开。直接管理接口核对会话数、作用域及不同 Origin 请求拒绝。Chromium 从真实 Gateway 拓扑节点导航到其 Runtime AOI 事件。 |
| V22 | `go test -count=1 -timeout=5m ./tests/distributed -run '^Test(GatewayProducesNativeAuthorizedAOIEvents\|WorkerTickTraceAcrossNativeHandoff)$' -v`、聚焦 Go 竞态测试、`go vet ./...`、`WF_STUDIO_MESH_E2E=1 npm --prefix web/studio run e2e` | 2026-12-04，退出 0。实际 AOI 事件引用 Gateway 的 HTTP ingress，Worker 观察 Span 的父级为同一 Trace 的真实 Gateway 客户端 Span。正式玩家输入在 Gateway 启动同一 Trace，Worker 回执事件关联实际命令 ID 和 Span。Chromium 验证父 Span 导航与 Trace 返回事件行。 |
| V23 | `make verify` | 2026-12-04，退出 0。隔离索引树 `58c64bb2269478a981e271388dc47abd9d552356`，覆盖 Worker Trace、拓扑、边界 Ghost 和区域观察。常规与竞态分布式套件分别耗时 703.770 s 和 717.666 s，Go vet 退出 0。 |
| V24 | `go test -count=1 -timeout=5m ./tests/distributed -run '^Test(MeshProcessesRecoverAfterWorkerRestart\|GatewayProducesNativeAuthorizedAOIEvents)$' -v`、`go test -race -short ./internal/meshdir ./internal/studio/... ./management/... ./cmd/coordinatord ./cmd/studiod`、`make studio-mesh-e2e` | 2026-12-04，均退出 0。真实非持久 Mesh 的独立 Coordinator 返回东西 Worker 注册、实际目录授予数和就绪，拒绝其他 World。浏览器在真实持久 Mesh 中核对独立 Coordinator 管理连接和就绪。 |
| V25 | `go test -count=1 -timeout=5m ./tests/distributed -run '^TestStudioObservesRealStorageEndpointOutageAndRecovery$' -v`、`go test -race -short ./internal/authoritykv ./internal/meshnode ./internal/studio/... ./management/...`、`make studio-mesh-e2e` | 2026-12-04，均退出 0。实际停止与重启隔离 etcd 后，端点失联和恢复能经真实 Worker 的管理接口读取。恢复后的 MemberID 与 ClusterID 保持一致。拒绝其他 World 或实例，响应无原始端点 URL。Chromium 显示真实存储状态。多成员组合尚未专项验收。 |
| V26 | `go test -race -short ./internal/authority ./internal/meshnode ./internal/studio/... ./management/...`、`go test -count=1 -timeout=5m ./tests/distributed -run '^TestStudioObservesRealStorageEndpointOutageAndRecovery$' -v`、`make studio-mesh-e2e`、[基准命令](performance-budget.md) | 2026-12-04，均退出 0。实际 Worker 写入 etcd 后，管理面返回非零的事务数、最新耗时及可容纳该耗时的累计值。Chromium 在真实 East Worker 的 Profiler 样本中显示事务耗时。微基准证据限内存 KV 权威写入路径。 |
| V27 | `go test -race -count=1 ./scenario/... ./internal/studio/... ./cmd/studiod`、`go run ./cmd/studiod -verify-scenario slg-sticky`、`make studio-build studio-e2e` | 2026-12-04，均退出 0。三个标准场景均运行真实本地世界。一项外部 Go 注册通过标准 Management 接口验证真实 MMO 实体。竞态测试覆盖不满足能力、取消、超时和清理。无浏览器执行产生含阶段时间的 v1 JSON，Chromium 验证命令和清理步骤，继续验证原有独立连接、MMO、SLG 和观察回放。 |
| V28 | `go test -race -count=1 ./scenario/... ./internal/studio/... ./cmd/studiod`、`go run ./cmd/studiod -verify-suite local-regressions`、`make studio-test`、`npm --prefix web/studio run build`、`make studio-e2e` | 2026-12-04，均退出 0。真实本地 MMO、SLG 与 Sticky 场景各自使用独立实例，流出完整步骤及清理结果。Chromium 验证实时状态、套件结果及离开工作空间后从服务器取回历史。负向测试拒绝跨 Origin 操作及 Development 读取历史。已接入 CI 上传 JSON，托管 CI 的运行及上传待验证。 |
| V29 | `go test -race -count=3 ./scenario/... ./internal/studio/...`、`go test -short ./...`、`go vet ./...`、`npm --prefix web/studio run build`、`make studio-e2e` | 2026-12-04，均退出 0。真实 MMO 和 SLG 的跨 Cell 事件、权威 Epoch 和模拟时间同源采样。Sticky 用例核对当期原生流无权威变更且实际权威保持。Chromium 展开同一报告的原生事件和指标。 |
| V30 | `make verify` | 2026-12-04，退出 0。隔离索引树 `166f07a5a352c03f905d1586e84d9d0f52cb3e08`，覆盖 Gateway 玩家 AOI、跨 Gateway/Worker Trace 和 Coordinator 目录诊断。常规和竞态分布式测试分别运行 701.082 s 和 720.271 s。Go vet 退出 0。 |
| V31 | `make studio-chaos-test`、`go run ./cmd/studiod -verify-chaos worker-crash-recovery -chaos-binaries web/studio/.build/chaos`、`make studio-chaos-e2e` | 2026-12-04，均退出 0。启动真实 etcd、Coordinator 和两个 Worker。直接停止编排器启动的 West，确认 East 仍就绪。重启 West 后同一实体、已提交位置和原始回执恢复，Epoch 从 1 到 2。续读旧游标报告代际变化，原生恢复事件记录旧 Epoch。取消后临时目录清空。安全用例覆盖模式、确认、Origin、任意目标及二进制符号链接。Chromium 通过确认执行并查看采样结果。 |
| V32 | `make studio-chaos-test`、`WF_STUDIO_CHAOS_E2E=1 WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" npm --prefix web/studio run e2e`（先运行 `make studio-build studio-chaos-binaries`） | 2026-12-04，均退出 0。West 进程停止后从 East 读取仍在持久存储中的定时器，重发实际已提交游戏命令并核对原回执。West 恢复后，定时器触发产生单次权威状态版本推进，原生事件与恢复 Epoch 和状态版本一致。Chromium 同时看到原生回执重放和定时器触发。 |
| V33 | `make studio-chaos-test`、`go run ./cmd/studiod -verify-chaos standby-authority-takeover -chaos-binaries web/studio/.build/chaos`、`WF_STUDIO_CHAOS_E2E=1 WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" npm --prefix web/studio run e2e`（先运行 `make studio-build studio-chaos-binaries`） | 2026-12-04，均退出 0。真实 Standby 从已登记备用角色晋升为活动 Worker，接管同一实体和 Cell，Epoch 递增并使用新围栏。两个原生故障事件使用已确认的拓扑版本及同一 ChangeID。之前的进程恢复运行后，真实 Worker 路由拒绝旧身份和围栏，规范状态无未授权修改。恢复后的定时器单次提交，浏览器核对晋升和原生事件。 |
| V34 | `make studio-chaos-test`、`go run ./cmd/studiod -verify-chaos storage-outage-recovery -chaos-binaries web/studio/.build/chaos`、`make studio-chaos-e2e` | 2026-12-04，均退出 0。停止受管 etcd 后，真实 Worker 报告端点失联且正式写入返回 503。恢复后核对同一成员及集群 ID、原有回执和实体状态。原请求无回执，按同一 ID 重试产生一次提交。初次验收将整个故障窗口当成连续窗口，随后显式报告 `capture_incomplete`，从新游标核对单次提交。Chromium 验证实测存储状态、缺口和提交事件。 |
| V35 | `make verify` | 2026-12-04，退出 0。隔离索引树 `4b498074b05459e88ed07674893df1d00edffd23`，覆盖权威事务计时、场景注册、套件及原生事件和指标断言。常规、竞态分布式测试分别运行 706.769 s 和 712.926 s，Go vet 退出 0。后续 Chaos 与 Load 另列专项证据。 |
| V36 | `go test -race -count=1 ./scenario/load ./internal/studio ./cmd/wfctl`、`npm --prefix web/studio run build`、`make studio-e2e`、[分级性能对照命令](performance-budget.md) | 2026-12-04，均退出 0。三个实际规模各重复三次，通过正常 HTTP 管理接口逐页核对视口数量和身份。Chromium 使用真实隔离 Runner，显示三种测量状态并下载 CSV。负向测试拒绝超资源、跨 Origin 及 Development 运行。结果范围为进程内 Runtime 和 Management。 |
| V37 | `go test -race -count=1 ./cmd/wfctl`、`go test -count=1 -timeout=5m ./tests/distributed -run '^TestWfctlReadsActualWorkerTopologyCommandReceiptAndTrace$' -v` | 2026-12-04，均退出 0。实际本地 Runtime 核对诊断、实体和原生事件断线后继续原游标。实际双持久 Worker 验证拓扑、跨 Worker 后权威、正式回执及从原生事件查询的权威事务 Span。正式 CLI 和 Test Lab 使用同一套标准场景执行器。修订的 CI 已配置使用该执行器，托管任务仍待实际验收。 |
| V38 | `npm --prefix web/studio run test`、`npm --prefix web/studio run build`、`go test -race -count=1 ./recording ./cmd/wfctl`、`make studio-e2e`，另 `npm --prefix web/studio run e2e -- --grep 'seeks a recorded Runtime'` | 2026-12-04，均退出 0。真实 MMO 命令跨 Cell，浏览器 Seek 从原始 Snapshot 和 Delta 重建相同实体在前后的权威，可按真实衍生事件定位并暂停、继续。浏览器导出由正式 CLI 复核。更改原始数据的文件被拒绝，旧版 Snapshot 可导入，缺失 Delta 也有独立校验。 |
| V39 | `go test -race -count=1 ./recording ./cmd/wfctl`、`npm --prefix web/studio run test`、`make studio-e2e studio-mesh-e2e`、聚焦录制 Chromium 复验 | 2026-12-04，均退出 0。实际独立 Runtime 和双持久 Worker 同时录制原始视口、原生事件和真实诊断指标。持久移交原生事件携带实际 Trace 引用。Chromium 可导出后查验这些数据，正式 CLI 验证文件并列出事件和指标采样数。事件页保留来源、代际、采集时间及缺口标记。 |
| V40 | `go test -race -count=10 ./recording ./internal/studio -run 'Test(Simulation\|SandboxReplay\|Inspect)'`、`npm --prefix web/studio run build`、`make studio-e2e`、[wfctl 录制与验证命令](README.md#确定性模拟重放) | 2026-12-04，均退出 0（预期发散命令退出 1）。两次同种子运行重建相同状态摘要和有序事件。实际固定 Tick Runtime 验证跨 Cell 权威变化和同截止时间定时器按顺序触发。修改实际移动输入时，CLI 与 Chromium 都定位到第 3 个输入。修改原生事件证据时定位到首次事件差异。 |
| V41 | `make verify` | 2026-12-04，退出 0。隔离索引树 `76c7b2372fd758865aed089af528c0187815f098`，覆盖 Chaos Lab、真实存储恢复、独立 Load Lab 和 wfctl 基准。常规、竞态分布式任务分别运行 704.481 s 和 706.138 s，Go vet 退出 0。后续 CLI 及 Replay 使用各自专项证据。 |
| V42 | `go test -race -count=1 ./internal/managementhttp ./cmd/wfctl ./cmd/worldd ./cmd/gatewayd ./cmd/coordinatord ./management/...` | 2026-12-04，退出 0。真实 TLS 监听和独立 worldd 验证 wfctl mTLS 认证与实体读取，拒绝缺失客户端证书、错误凭据、越级角色、外部 Origin、跨 World、异实例范围及生产写入。原生 NDJSON 事件可在受保护监听读取。审计核对主体和结果并检查不含测试凭据。 |
| V43 | `make studio-production-e2e`；`go test -race -short -count=1 ./internal/studio ./internal/managementhttp ./cmd/studiod ./cmd/wfctl` | 2026-12-04，均退出 0。隔离的两个独立 worldd 实例和 studiod 通过真实 TLS/Chromium 验证。两个真实 WebSocket Snapshot 含相同 EntityID，分别匹配各自 InstanceID。测试拒绝错配的实例、World、未授权连接、证书或角色、跨 Origin WebSocket 以及生产 Sandbox 写入。浏览器夹具使用临时 CA，独立 Go 客户端测试校验 TLS 根证书。当前浏览器场景为同 World 名称的两个进程。 |
| V44 | `go test -race -count=1 -timeout=4m ./tests/distributed -run '^TestProductionManagementCancelsDurableTopologyBeforeAuthorityChanges$' -v` | 2026-12-04，退出 0。实际 worldd、Coordinator 和 etcd。仅隔离夹具在第二个暂存事务前设闸，生产 mTLS 与 wfctl 取消真实持久保留。检查 Viewer、错配实例、缺少匹配确认和跨 Origin 均拒绝。验证日志无测试凭据、默认只读、原拓扑与权威不变、重试及重启后复查同一持久取消结果。适用于非 Sticky 的暂存拓扑。 |
| V45 | `make studio-production-control-e2e`；`make studio-production-e2e`；`make studio-e2e` | 2026-12-04，退出 0。真实 Chromium 和独立 Production Studio 通过 mTLS 读取非 Sticky 暂存拓扑，经显式匹配变更 ID 取消，并按实例查看带浏览器主体的操作历史。wfctl 得到相同持久结果，Worker 重启后可重试。只读角色的写入被拒绝。Development 与 Sandbox 浏览器回归退出 0。 |
| V46 | `make verify` | 2026-12-04，退出 0。隔离索引树 `594d535550ebfa9fe22ccfb2d745d8ea1b91b6ad`，覆盖独立受保护 Management、wfctl、录制和确定性回放。常规和竞态分布式测试分别为 714.462 s 和 716.712 s，末尾 Go vet 成功。后续 Studio 管理操作使用 V43–V45 的独立证据。 |
| V47 | `go test -race -count=1 -timeout=5m ./tests/distributed -run '^TestWorkerTickTraceAcrossNativeHandoff$' -v`；`make studio-mesh-e2e` | 2026-12-04，均退出 0。真实双 Worker、Coordinator、Gateway 和 etcd。Go 从独立 Worker 按原生 CorrelationID 精确查到同一次实体移交的实际 Trace。Chromium 验证 CorrelationID、CommandID、MigrationID 和 EntityID 查询，Trace 与 Entity Inspector 双向联动。 |
| V48 | `go test -race ./management/v1`；`go test -race -count=1 -timeout=5m ./tests/distributed -run '^TestWorkerTickTraceAcrossNativeHandoff$' -v`；`make studio-mesh-e2e` | 2026-12-04，均退出 0。合成时序覆盖顺序、重叠、缺失父 Span、偏移及循环。真实跨 Worker Trace 核对估计只引用已采集 Span，并在东侧独立捕获标明缺失远端父 Span。Chromium 验证关键路径根节点、原生 RPC 调用耗时和采样模式。 |
| V49 | `go test -race -count=1 ./internal/telemetry ./internal/gateway ./management/...`；`go test -race -count=1 -timeout=5m ./tests/distributed -run '^TestGatewayProducesNativeAuthorizedAOIEvents$' -v`；`make studio-mesh-e2e` | 2026-12-04。实际 Gateway 的 AOI 发布关联当前观测 Span，父项为本次真实观测入口，链接指向仍可查询的独立玩家接入 Trace。OTLP 与 Management 输出核对同一 Link。Chromium 通过链接跳转到正式接入 Span。作用域限同一真实会话。 |
| V50 | `go test -race -count=1 ./scenario/load ./internal/studio ./cmd/wfctl`；`make studio-build studio-e2e`；`wfctl benchmark run -studio-stream` 分级运行 | 2026-12-04，退出 0。新增独立 Studio HTTP 接入与真实 WebSocket Snapshot/Delta 阶段。三个世界规模，各三轮。验证同一视口的真实实体 ID、权威、流序号、Snapshot/Delta 数与 Runtime 轨迹。Chromium 验证工作区和导出，帧来自独立 Go WebSocket 消费者。耗时、流量、原始样本及复现参数见 [性能预算](performance-budget.md)。 |
| V51 | `make studio-browser-benchmark`；三个规模各三轮 Chromium 原始样本及 Profiler 报告；`go test -race -count=1 ./scenario/load ./cmd/wfctl ./internal/studio` | 2026-12-04。实际进程内 Runtime、独立 Studio Server、浏览器地图和 WebSocket。通过 Live Inspector、实际移动 Delta、帧回调、CDP JavaScript 堆和主线程测量验证浏览器样本。Profiler 导出实际地图绘制提交次数、耗时分位数和峰值可见数。提交和帧回调的口径及限制见 [性能预算](performance-budget.md)。 |
| V52 | `go test -race -count=1 ./engine/world ./management/... ./internal/managementhttp ./internal/studio ./recording ./scenario/load ./cmd/wfctl`；`make studio-browser-benchmark WF_STUDIO_BENCH_ENTITIES=10000 WF_STUDIO_BENCH_EXPANDED=1`；`wfctl benchmark run -studio-stream -entities 10000 -visible 1000` | 2026-12-04。真实 Runtime 经正式接口生成扩展单 Tick 快照。核对原分页限制、作用域、认证以及扩展查询边界。千实体 Chromium 视口在 1 万和 10 万实体 World 各通过三轮。两个独立 CLI WebSocket 消费者逐帧还原同一完整千实体视口。 [原始样本与复现](performance-budget.md) |
| V53 | `make studio-stability`；`make studio-browser-stability` | 2026-12-04，均退出 0。两项独立十分钟实验，使用真实 Runtime 和 Studio。Go Race 实验核对实际 Tick、两条 WebSocket、事件过期标识和资源回收。Chromium 执行重连、录制 SHA-256 校验、录制容量边界、地图卸载，采集堆与 DOM。 [完整样本口径](performance-budget.md) |
| V54 | `go test -race -count=1 -run '^TestManagedMigrationRecoversAfterTheSourceDiesBeforeReceivingReady$' ./scenario/sandbox -v`（`WF_STUDIO_CHAOS_BINARIES` 指向 `make studio-chaos-binaries` 的产出）；`WF_STUDIO_CHAOS_PORT=8104 make studio-chaos-e2e` | 2026-12-04，退出 0。短暂挂起 East 发出的真实 Ready 响应时停止 West，验证 East 在无源 Worker 和无客户端重试时自主提交。验证实际迁移 ID、Epoch、持久回执、原生阶段、恢复后事件续采与浏览器导出。 |
| V55 | `make studio-chaos-test`；`WF_STUDIO_CHAOS_PORT=8104 make studio-chaos-e2e`；`studiod -verify-chaos worker-link-recovery -chaos-binaries web/studio/.build/chaos` | 2026-12-04，真实 etcd、Coordinator 与双 Worker。原生跨 Worker 命令经过隔离 East relay，延迟、传输中断和恢复被真实验证。核对中断期间状态不变、恢复后的持久回执和原生 Trace。Chromium 显示实际失败 Span 和细节。 |
| V56 | `make studio-mesh-e2e`；`make studio-test` | 2026-12-04。真实 Mesh 中用错误实体版本触发 HTTP 409，Chromium 显示 Runtime `command.rejected`、原始 `version_conflict`、事件发生/采集/接收时间，并导航至同一实体和 West Worker。覆盖精确 World、Cell、Worker、Entity 与 Command 过滤。 |
| V57 | `go test -race -count=1 ./internal/authority ./internal/runtimeevents ./management/...`；`go test -race -count=1 -timeout=4m ./tests/distributed -run '^TestStudioManagementObservesDurableWorkers$' -v`；`make studio-mesh-e2e` | 2026-12-04，退出 0。真实持久 Worker 的标量命令成功后发布实体状态事件，核对 Position、Epoch、版本、持久回执 revision、请求 Trace 和实际事务 Span。重复、拒绝及无变化命令均未重复发出状态变更。Chromium 读取实际事件及回执，打开同一 Trace。 |
| V58 | `go test -race -count=1 -timeout=4m ./tests/distributed -run '^TestStudioManagement(ObservesDurableWorkers\|CapturesStickySpatialMovement)$' -v`；`make studio-mesh-e2e` | 2026-12-04，退出 0。真实 etcd 和双 Worker 验证耦合移交与 Sticky 越界的空间和权威身份、事务 revision、已提交回执和幂等重试。Chromium 导出同一 MigrationID 的原生空间事件。 |
| V59 | `make studio-mesh-e2e` | 2026-12-04，退出 0，五项真实 Chromium 用例。延迟浏览器的 West 事件轮询，执行 280 次实际移动命令跨过持久 Worker 的事件环保留窗口。Timeline 显示 West 的覆盖缺口，通过新连接接收状态一致的 Snapshot 和同流连续 Delta，视口恢复后保留历史缺口。 |
| V60 | `go test -race -count=1 -timeout=4m ./tests/distributed -run '^(TestStudioManagement(CapturesBatchedSpatialMovement\|ObservesDurableWorkers\|CapturesStickySpatialMovement)\|TestNativeSLGDeadlinePagedProjectionAndTargetFinalizeWithCatchup)$' -v`；`go test -race -count=1 ./internal/authority -run '^(TestFinalizeTickHandoffBatchAtomicAndReplay\|TestTickCommitUnknownAppliedComparisonNeverFallsBack\|TestTickCommitByteMismatchUsesCanonicalSemanticPath)$' -v` | 2026-12-04，退出 0。双 Worker 与真实 etcd 见证批量源和目标提交，组内每个空间事件都对应同一持久 revision。SLG 到达的空间变化和定时器触发关联同一实际 MigrationID 与 revision。委托事务未确认或读回重试按缺口、保留事件语义处理。 |
| V61 | `make studio-worker-recovery-e2e`；`make studio-test`；`sh tools/studio-production-e2e.sh`（先 `make studio-build`） | 2026-12-04，退出 0。Chromium 保持同一浏览器会话，真实双 Worker/etcd 停止并重启 West 后展示代际变化、恢复的持久实体与后续移动。生产测试通过真实 mTLS 连接切换，两实例的事件代际没有互相传递。 |
| V62 | `make studio-trace-retention-e2e`；`go test -race -count=1 ./internal/telemetry ./management/... ./internal/studio` | 2026-12-04，退出 0。真实 Worker 以固定低频 Tick 保留实际事务 Span 到五分钟时间窗口边界，浏览器确认过期、空 Span 列表与未见标识。详情可读取源、开始及结束时间。 |
| V63 | `go test -race -count=1 ./internal/studio ./management/...`；`WF_STUDIO_WORKER_RECOVERY=1 go test -race -count=2 -timeout=4m ./tests/distributed -run '^TestStudioBrowserResumesAfterWorkerRestart$' -v`（先 `make studio-build`）；`sh tools/studio-production-e2e.sh` | 2026-12-04，退出 0。真实 West 停机期间 East 接受命令并持续产出事件。Chromium 打开跨 Worker Trace，展示 West 不可用和 East 原生 Span。错误 World 和新代际下的旧实例请求均返回 404。生产 mTLS 测试通过。 |
| V64 | `go test -race -count=1 -timeout=4m ./tests/distributed -run '^(TestStudioManagement(CapturesBatchedSpatialMovement\|ObservesDurableWorkers\|CapturesStickySpatialMovement)\|TestNativeSLGDeadlinePagedProjectionAndTargetFinalizeWithCatchup)$' -v`；`make studio-mesh-e2e` | 2026-12-04，退出 0。真实标量、批量和定时权威提交关联实体状态与空间事件的 MigrationID、已提交版本和存储 revision。Chromium 核对普通迁移的同一 Trace、事件及浏览器导出。 |
| V65 | `go test -race -count=5 ./internal/runtimeevents ./scenario/standard ./cmd/wfctl`；`go test -race -count=20 -timeout=5m ./cmd/wfctl -run '^TestWfctlRunsTheSameStandardScenariosAndSuites$' -v`；`make studio-mesh-e2e` | 2026-12-04，退出 0。旧实现的独立并发回归可复现采集丢失。独立环槽检查、真实 wfctl 套件重复竞态回归、真实 Worker 覆盖与 Chromium 视口重同步通过。 |
| V66 | `make studio-optimized-handoff-e2e` | 2026-12-04，退出 0。真实 etcd 与双 Worker 上的源批量提交、目标委托批量和 SLG 目标定时提交均通过 Chromium。按移交 ID 展示实际阶段、选择同一权威实体并导出共享实际 revision 的状态、空间和定时事件。 |
| V67 | `go test -race -count=1 -timeout=4m ./tests/distributed -run '^TestStudioManagementObservesDurableWorkers$' -v`；`WF_STUDIO_WORKER_RECOVERY=1 go test -race -count=2 -timeout=4m ./tests/distributed -run '^TestStudioBrowserResumesAfterWorkerRestart$' -v`（先 `make studio-build`） | 2026-12-04，退出 0。真实双 Worker 按有效 authority fence 的工作盘点上报计数，Cluster Explorer 显示由持久提交产生的计数转移，并保留每个 Worker 的采样时间。 |
| V68 | `make studio-worker-recovery-e2e`；`make studio-production-e2e`；`go test -race -count=1 -timeout=4m ./tests/distributed -run '^TestStudioManagementObservesDurableWorkers$' -v`；`go test -race -count=1 ./management/... ./internal/studio ./internal/meshnode` | 2026-12-04，退出 0。真实 etcd Worker 故障期间，Profiler 保留存活 Worker 的诊断值并标记缺失 Worker。双 mTLS Production 与 Runtime 盘点来源一致性通过。 |
| V69 | `make studio-mesh-e2e`；`go test -race -count=1 ./internal/meshnode ./internal/studio ./management/...`；`go test -run '^$' -bench '^BenchmarkStudioCadenceSampling$' -benchtime=200ms -count=5 ./internal/meshnode` | 2026-12-04，退出 0。真实双 Worker、Gateway、Coordinator、etcd 和 Chromium；Runtime Tick 速率、同一次 Tick 的耗时与调度时滞，及过期后恢复。 |
| V70 | `make studio-mesh-e2e`；`go test -race -count=2 -timeout=4m ./tests/distributed -run '^TestStudioManagementObservesDurableWorkers$' -v`；`go test -race -count=10 ./internal/meshnode -run '^TestPeerAcknowledgmentsBoundedAndExpire$'` | 2026-12-04，退出 0。实际双 Worker 移交握手与 Chromium 链路展示，失败拒绝不产生确认，身份、容量、过期及采集非阻塞得到验证。 |
| V71 | `make studio-mesh-e2e` | 2026-12-04，退出 0。真实双 Worker、Gateway、Coordinator、etcd 和 Chromium；从版本冲突的 Runtime 拒绝事件进入 Trace，核对理由、来源和同一 Span 的 HTTP 409，再从 Trace 回到真实事件。 |
| V72 | `go test -race -count=1 -timeout=4m ./tests/distributed -run '^(TestStudioObservesRealStorageEndpointOutageAndRecovery\|TestNativeTLSMeshSurvivesEtcdLeaderLoss)$' -v`；`make studio-mesh-e2e` | 2026-12-04，分别执行并退出 0。单节点 etcd 实际停止与同身份恢复，三投票节点 mTLS etcd 故障与换主，以及实时成员清单浏览器展示。 |
| V73 | `make studio-trace-clock-e2e` | 2026-12-04，退出 0。ARM64 Linux 容器、独立 QEMU 客体、双 Worker、真实 etcd 和 Chromium。实际移交发生后，Studio 提示跨来源时序异常。 |
| V74 | `make studio-worker-recovery-e2e`；`go test -race -count=1 ./internal/telemetry ./management/...` | 2026-12-04，退出 0。真实 East Ready 已生效而其响应延迟至 West HTTP 截止，源超时 Span 与目标真实 HTTP 200 同时可见，权威移交保持一致。 |
| V75 | `go test -race -count=5 ./management/internal/processmetrics`；Linux ARM64 容器运行该原生测试二进制；`make studio-mesh-e2e`；Windows/amd64 交叉构建管理包及 Studio | 2026-12-04，退出 0。直接检查 Darwin、Linux OS CPU 和 RSS 读数，Chromium 显示真实 Worker CPU 用量、活跃核数及峰值 RSS。 |
| V76 | `make studio-optimized-handoff-e2e`；`go test -race -short -count=1 ./internal/authority ./internal/meshnode`；`go test -race -count=2 -timeout=4m ./tests/distributed -run '^(TestNativeStickyMotionPages(MarkerDelta)?CrossRecoverAndOffload\|TestNativeGuardedStickyMotionPagesCaptureCrossing)$' -v` | 2026-12-04，分别执行并退出 0。真实 etcd 双 Worker 验证分页 Tick、可观测事务 revision、原生 Trace 及 Sticky 权威。Chromium 验证 V1、守卫 V2、批量与定时移交流程。 |
| V77 | `go test -race -short -count=1 ./internal/meshnode ./management/...`；`go test -race -count=2 -timeout=4m ./tests/distributed -run '^TestNativeStickyMotionPagesMarkerDeltaCrossRecoverAndOffload$' -v`；`make studio-optimized-handoff-e2e` | 2026-12-04，退出 0。真实 West 重启与权威移交后，两种围栏拒绝产生不同原生事件，Chromium 将决策与同一 Span 的 HTTP 409 关联。 |
| V78 | `go test -race -short -count=1 ./internal/meshnode ./internal/runtimeevents ./management/...`；`go test -race -count=2 -timeout=4m ./tests/distributed -run '^TestNativeStickyMotionPages(MarkerDelta)?CrossRecoverAndOffload$' -v`；`make studio-worker-recovery-e2e` | 2026-12-04，退出 0。真实 etcd 中的历史重挂载 revision 与原生 Worker 恢复对应，Chromium 验证重启后的两个持久实体恢复事件和一个 Worker 恢复标记。 |
| V79 | `go test -race -short -count=1 ./management/... ./internal/studio ./recording ./scenario/...`；`go test -race -count=2 -timeout=4m ./management/v1 ./tests/distributed -run '^(TestWatchEventsNeverRedeliversConsumedSequence\|TestNativeEventCursorAcceptsAnnouncedResets\|TestStudioEventWatchContinuesFromEachConsumedCursor\|TestStudioManagementObservesDurableWorkers)$' -v`；`make studio-worker-recovery-e2e`；`make studio-e2e` | 2026-12-04，退出 0。真实 Worker 的顺序写入在一个 NDJSON Watch 读到连续不同事件；续读无重复；隔离协议测试证明重复报文不会再次到达回调，Chromium 继续正确报告代际变化。 |
| V80 | `npm --prefix web/studio run build`；`make studio-mesh-e2e` | 2026-12-04，退出 0。真实双 Worker 的 Chromium Profiler 使用相同来源及代际的指标时间段，关联真实创建事件和 Worker Trace。原有 Mesh 套件通过。 |
| V81 | `PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tools -p 'capacity*_test.py'`；`go build -o /tmp/studio-capacity-stream tools/studio-capacity-stream.go`；[实际 Studio 容量对照](performance-budget.md#v81-持久-mesh-观测对照) | 2026-12-04。工具测试、构建和短时真实推送通过。固定节奏单、双 Worker 四组通过。四、八 Worker 多组未满足 Bot 调度，失败保留。 |
| V82 | `go test -race -short ./scenario/standard ./internal/studio ./cmd/studiod ./cmd/wfctl`；`go test -race -count=2 ./scenario/standard -run '^TestProjectCatalog' -v`；`make studio-build studio-e2e`；[两个无浏览器入口](extension-guide.md#项目场景目录) | 2026-12-04，退出 0。真实项目场景在独立 Runtime 中推进权威 Epoch，原生事件和 Runtime 指标进入同一报告。Chromium 显示配置发现、实时发布和清理。 |
| V83 | `go test -race -short -count=1 ./scenario/... ./internal/studio ./cmd/wfctl`；`go test -race -count=3 ./scenario -run '^TestJUnit' -v`；`go run ./cmd/wfctl tests run -suite local-regressions -junit /tmp/worldfabric-tests.xml`；`make studio-build studio-e2e` | 2026-12-04，退出 0。相同实际执行导出可独立解析的 JSON 与 JUnit。真实失败用例退出 1 并保留具体断言和清理。Chromium 下载同一次执行的报告。 |
| V84 | `make studio-production-e2e`；`python3 -m unittest discover -s tools -p 'capacity*_test.py'`；[持久 Mesh 分级复验](performance-budget.md#v84-并行派发与较大实体规模) | 2026-12-04。独立 Python 客户端与 Chromium 在真实双 Runtime 的 mTLS 环境通过；四、八 Worker 按原节奏和并行派发在基线与 Studio 两组通过；万实体有实际变更 Delta。十万实体宽视口与固定节奏失败保留。 |
| V85 | `make studio-custom-profile-e2e`；[独立 Profile 启动与 CLI](extension-guide.md#自定义-profile) | 2026-12-04，退出 0。独立 Beacon Profile 使用公开 World Runtime 与 Management。Chromium 和 wfctl 读到实际组件、逻辑定时器、原生事件及同一规范实体。 |
| V86 | `go test -race -count=2 -timeout=4m ./cmd/wfctl ./tests/distributed -run '^TestWfctl(ReadsActualWorkerTopologyCommandReceiptAndTrace\|ReadsRealManagementAndKeepsNativeCursorAcrossReconnect)$' -v`；`make studio-production-control-e2e`；`go run ./cmd/wfctl benchmark run -studio-stream -entities 1000 -visible 100 -movers 100 -consumers 2 -duration-ms 1000 -interval-ms 250 -seed 1` | 2026-12-04，退出 0。自动化读取真实 Worker 拓扑、规范实体、权威、持久回执、原生事件和持久事务 Trace，显式目标实例拒绝错配。真实生产夹具的 mTLS、授权控制与 Chromium 流程通过。基准 JSON 可独立解析。 |
| V87 | `go test -race -count=2 -timeout=4m ./tests/distributed -run '^TestStudio(ReportsFailedReadyAndDurableCommandRetry\|ManagementObservesDurableWorkers)$' -v`；`make studio-build`；`WF_STUDIO_HANDOFF_BROWSER=1 go test -count=1 -timeout=4m ./tests/distributed -run '^TestStudioReportsFailedReadyAndDurableCommandRetry$' -v` | 2026-12-04，退出 0。真实双 Worker 和 etcd 观察 Ready HTTP 503、已确认中止、同一命令重试及实际目标回执。Chromium 按命令定位失败和两个迁移，显示原生原因及前次迁移标识。 |
| V88 | `go test -race -short ./cmd/worldd ./internal/studio ./internal/managementhttp`；`make studio-production-e2e` | 2026-12-04，退出 0。独立 Python 客户端和 Chromium 连接三个真实受保护 Runtime。Alpha 和 Beta 保持同名 World 隔离。Alpha 和 Gamma 在不同 World 中同时观察相同 EntityID，交叉 World 和实例查询被拒绝。 |
| V89 | `go test -race -count=2 -timeout=4m ./tests/distributed -run '^TestProductionStudioSeparatesTwoDurableClusters$' -v`；`make studio-production-clusters-e2e`；`go test -race -count=1 -timeout=4m ./tests/distributed -run '^TestProductionManagementCancelsDurableTopologyBeforeAuthorityChanges$' -v` | 2026-12-04，退出 0。真实独立 etcd、双 Coordinator 和四 Worker。浏览器经 Production mTLS 连接切换两个同名 World 集群，独立读取同一实体 ID 的不同位置。跨实例实体读取与混用存储的数据源被拒绝。单端点原有管理操作回归通过。 |
| V90 | `python3 tools/studio_acceptance.py`；`PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tools -p studio_acceptance_test.py -v`；V83 冻结树 `make verify` | 2026-12-04，退出 0。矩阵与契约交付清单一致。负向检查覆盖遗漏和不存在的证据引用，另验只变更实现状态不会虚增通过项。V83 隔离树完成全量 Go、Race 和 go vet。 |
| V91 | `make studio-production-clusters-e2e` 或先 `make studio-build` 再 `WF_STUDIO_MULTI_CLUSTER_BROWSER=1 go test -count=1 -timeout=4m ./tests/distributed -run '^TestProductionStudioSeparatesTwoDurableClusters$' -v` | 2026-12-04，退出 0。受保护 Alpha Worker 实际停机并在原 etcd 中重启，浏览器自动重新发现实例。Beta 在线并保留独立同 ID 实体值。 |
| V92 | `make studio-build studio-e2e`；`make studio-production-e2e` | 2026-12-04，退出 0。真实 Runtime 的录像在 Chromium 跨刷新按原状态重建，SHA-256 验证、录制数量边界、显式删除和到期清理通过。正式 Production UI 保留手动回放，限制本机持久入口。 |
| V93 | `go test -race -short ./management/... ./profiles/... ./scenario/standard ./recording ./cmd/wfctl ./examples/beacon_profile`；`make studio-custom-profile-e2e studio-e2e`；V89 与当前 `wfctl capabilities` 和 `entities inspect` 双向真实运行 | 2026-12-04，退出 0。实际 Beacon 和 MMO 运行录像保存 Profile 声明版本，Chromium 和 wfctl 核对导出。旧 Runtime 与新客户端、新 Runtime 与旧客户端均可读取能力与规范 EntityID。 |
| V94 | `go test -race -short -count=2 ./internal/studio ./cmd/studiod -run 'TestOperationAudit' -v`；`make studio-production-control-e2e`；`WF_STUDIO_PRODUCTION_CONTROL=1 go test -race -count=1 -timeout=4m ./tests/distributed -run '^TestProductionManagementCancelsDurableTopologyBeforeAuthorityChanges$' -v` | 2026-12-04，退出 0。实际防止无法先写审计的授权操作，恢复存储后真实 Chromium 发出并确认控制。强制停止 Studio 后从同一文件重开，读出相同审计 ID 和 200，检查凭据未落盘。 |
| V95 | `go test -race -count=2 -timeout=4m ./management/v1 ./tests/distributed -run '^Test(StudioReportsFailedReadyAndDurableCommandRetry\|WfctlReadsActualWorkerTopologyCommandReceiptAndTrace\|WatchEvents\|NativeEventCursor)' -v`；`go test -race ./management/v1 -run '^TestNativeEventPageAcceptsSecondaryCellFromEarlierV1Responses$'`；`make studio-optimized-handoff-e2e` | 2026-12-04，退出 0。真实双 Worker 在目标 Cell 过滤器中返回源 Worker 的 Ready 失败和准备记录。wfctl、Chromium 与旧负载解析通过。 |
| V96 | `go test -race -short ./management/... ./scenario/... ./recording ./internal/studio`；`make studio-optimized-handoff-e2e`；`make studio-e2e` | 2026-12-04，退出 0。真实 Ready 失败与确认后的移交分别表达诊断与生命周期。浏览器验证实际观察推导分类及筛选。 |
| V97 | `go test -race -count=2 -timeout=4m ./tests/distributed -run '^Test(StudioReportsFailedReadyAndDurableCommandRetry\|WfctlReadsActualWorkerTopologyCommandReceiptAndTrace\|ProductionStudioSeparatesTwoDurableClusters)$' -v`；`go test -race ./management/v1 -run '^TestReceiptEvidenceAcceptsEarlierV1AndRejectsScopeMismatch$' -v`；`make studio-build && WF_STUDIO_HANDOFF_BROWSER=1 go test -count=1 -timeout=4m ./tests/distributed -run '^TestStudioReportsFailedReadyAndDurableCommandRetry$' -v` | 2026-12-04，退出 0。真实回执具备持久业务类别。两个独立 etcd 对相同作用域同名命令给出不同记录，同一记录跨 Worker 和真实重启保持。Chromium 从移交看到同一个持久回执 ID。 |
| V98 | `go test -race -count=1 ./management/v1 ./internal/managementhttp -v`；`python3 tools/studio-management-compatibility.py --old-runtime OLD_BEACON --old-wfctl OLD_WFCTL --new-runtime NEW_BEACON --new-wfctl NEW_WFCTL` | 2026-12-04，退出 0。真实 mTLS 能力与权限错误返回 v1 声明。独立旧版与当前 Beacon 及 wfctl 双向读取真实实体和原生 NDJSON。单元覆盖明确不兼容版本与十进制大整数。 |
| V99 | `go test -race -count=2 ./internal/studio -run '^TestOperationAudit' -v`；`make studio-production-control-e2e`；`make studio-e2e` | 2026-12-04，退出 0。真实 Production 审计和独立原生观测使用共用版本化事件元数据。强制停止 Studio 后保留审计事件 ID、类目、时间和结果。 |
| V100 | `go test -race -count=1 -timeout=4m ./tests/distributed -run '^(TestStudioReportsFailedReadyAndDurableCommandRetry\|TestStudioManagementCapturesBatchedSpatialMovement\|TestNativeSLGDeadlinePagedProjectionAndTargetFinalizeWithCatchup\|TestNativeSLGReadOnlyTimerActivation\|TestNativeSLGDeadlineAndReadOnlyTimerActivation)$' -v`；`make studio-optimized-handoff-e2e`；`DWE_BENCH_ETCD=http://127.0.0.1:PORT go test ./internal/meshnode -run '^$' -bench '^BenchmarkDurableObservedHandoffActivation$' -benchtime 3x -count 4 -benchmem` | 2026-12-04，退出 0。真实标量、源提交批量、目标提交批量、定时器通知和目标定时提交均核对实际 Epoch、规范 revision 和目标发布 revision。浏览器和真实失败重试验收通过。 |
| V101 | `make studio-build`；`WF_STUDIO_HANDOFF_BROWSER=1 go test -race -count=2 -timeout=4m ./tests/distributed -run '^(TestStudioObservesRejectedActivationAndTargetRecovery\|TestBatchMotionHandoffPeerFaults)$' -v`；同参数单独复验标量 Trace | 2026-12-04，退出 0。实际激活通知遭实验代理拒绝导致 HTTP 503，规范态与回执不变，目标恢复发布。独立批量路径验证五个成员的确认，Chromium 从诊断进入真实失败 Trace。 |
| V102 | `go test -race -count=2 ./internal/meshnode -run '^TestProjectionActivationCapturePublishesOnlyConfirmedEpochs$' -v`；`go test -race -count=2 -timeout=4m ./tests/distributed -run '^TestBatchMotionHandoffPeerFaults$/^lost-batch-activation-notice$' -v`；`make studio-build` 后运行同一真实故障组的 `WF_STUDIO_HANDOFF_BROWSER=1` Chromium 验收 | 2026-12-04，退出 0。真实拒绝批量激活后，East 的周期盘点对五个成员发布 Epoch 2、revision 18 的原生确认，浏览器按 MigrationID 串联实际拒绝和恢复。 |
| V103 | `go test -race -count=2 -timeout=3m ./tests/distributed -run '^TestReadyHandoffFinishesAfterSourceLeaseExpires$' -v`；`make studio-build` 后以 `WF_STUDIO_HANDOFF_BROWSER=1` 重跑同一用例；`make studio-chaos-test`；`make studio-chaos-e2e` | 2026-12-04，退出 0。真实客户端请求在持久 Ready 后暂停，实际停止源 Worker 并等待租约过期。目标产生原生 RECOVERING 和 COMMITTED，保留定时器、围栏及原回执。修复可选回执证据引入的重复比较回归，真实 Chaos 场景通过。 |
| V104 | 分布式 Test Lab、CLI、三态和报告 | [真实 Runtime 场景和 JUnit](#v104-分布式-test-lab-和-clijunit) |
| V105 | 独立 Profile 观察与诊断扩展 | [公开组件、自定义诊断及外部客户端](#v105-profile-观察与诊断扩展) |
| V106 | Profiler Worker 压力及流量 | [真实计数、速率和 Timer](#v106-worker-压力与实际流量) |
| V107 | 移交已确认提交与中止 | [真实持久结果与计数归属](#v107-移交已确认终态的计数) |
| V108 | 当前观察者与最大诊断连接 | [观察生命周期和实际采样](#v108-观察者生命周期与诊断容量) |
| V109 | Sandbox 进程观察及期限清理 | [真实启动、退出、重启与超时](#v109-sandbox-实时进程与期限) |
| V110 | 持久 Sandbox 审计与编排验收 | [真实运行、取消及 Studio 重启](#v110-sandbox-确认与持久审计) |
| V111 | Chaos Lab 拓扑与能力级恢复时间 | [实际故障期成员、Cell 和检测窗口](#v111-chaos-lab-拓扑与采样区间) |
| V112 | Gateway 原会话与新连接恢复 | [真实 HTTP 503、持久回执和连续位置序列](#v112-gateway-会话与-客户端重连) |
| V113 | 原生事件续订、真实 Snapshot 和玩家重同步 | [旧游标缺口及新基线](#v113-management-续订及-gateway-观察重同步) |
| V114 | 批量激活通知丢失回归执行 | [目标续跑与周期对账的真实竞态](#v114-批量激活丢失验收修正) |
| V115 | Trace Span 实体关联 | [真实 Gateway、跨 Worker 与持久事务](#v115-单实体-span-关联) |
| V116 | Trace 上下文与存储事务边界 | [真实 JSON 和 gRPC etcd 事务及故障](#v116-真实-etcd-存储-span) |
| V117 | Profiler 空间密度和权威 Cell 热图 | [真实 Sticky 与跨 Worker 对照](#v117-viewport-cell-热图) |
| V118 | Runtime 服务端 TCP 收发吞吐 | [TCP、TLS 与真实 Mesh Profiler](#v118-runtime-服务端连接吞吐) |
| V119 | Worker 原生边界 Ghost 热点 | [真实持有、命中和浏览器排名](#v119-原生边界-ghost-热点) |
| V120 | macOS 当前 RSS 和双 Worker 实体盘点 | [本机及 Chromium 对照](#v120-当前-rss-及实体盘点) |
| V121 | Profiler 可恢复历史与真实时间窗口 | [保留窗口和确定性移交盘点](#v121-profiler-历史窗口) |
| V122 | Profiler 诊断入口与工作空间验收 | [真实 Worker 停机、排序和渲染](#v122-profiler-诊断闭环) |
| V123 | Gateway 与 Coordinator 可观测失联及恢复 | [真实依赖进程停机与重连](#v123-gateway-和-coordinator-失联及恢复) |
| V124 | 嵌入式路由节点与可证实转发 | [真实路径及 API 兼容性](#v124-嵌入式路由及构建版本) |
| V125 | 持久 World 原生创建事件 | [双 Worker 与实际 etcd 提交确认](#v125-持久-world-创建) |
| V126 | Runtime 权威恢复和管理重连状态 | [真实进程恢复及原生事件时间](#v126-权威恢复与管理重连) |
| V127 | Cluster Explorer 完整链路与 Gateway 入口健康 | [真实入口失联及拓扑联动](#v127-入口健康与-cluster-explorer) |
| V128 | 同 Cell 原生移动批次与类型来源 | [真实 Tick 和未知确认边界](#v128-已确认的本地-tick-移动) |
| V129 | 守卫 Tick 指令的持久生命周期 | [真实回执、重放和拒绝](#v129-守卫-tick-指令的持久生命周期) |
| V130 | Production 权限边界、视口配额与回收 | [真实 mTLS、持久控制与 Sandbox](#v130-production-权限边界与视口配额) |
| V131 | 守卫 Cold、Warm 和融合的命令事件 | [etcd 精确回执与融合应答隔离](#v131-守卫-cold-与融合事件) |
| V132 | 真实 in-process Profile 命令与回执生命周期 | [Management、Chromium 及成本](#v132-进程内-profile-命令生命周期) |
| V133 | Load Lab 实时进度、取消和有限历史 | [真实 Runtime Go、Chromium 与 Production 隔离](#v133-load-lab-正在运行的实验与历史) |
| V134 | 真实 AOI 观察者、半径和三档实体试验 | [Runtime 游标、Chromium 及 CLI 数据](#v134-实际-aoi-游标与分级负载) |
| V135 | 真实几何发布与不确定确认 | [进程内与三 Worker 命令、存储和 Chromium](#v135-规范拓扑的原生发布) |
| V136 | 持久几何合并后的视口重同步 | [真实三 Worker 的 HTTP、WebSocket 与 Chromium](#v136-持久几何合并后的视口重同步) |
| V137 | 进程内计划、调度和定时器的原生关联 | [Management、Chromium 和基准](#v137-进程内计划与定时器的真实关联) |
| V138 | 实际持久融合 Tick 的确认及应答丢失 | [双 Worker、独立 etcd 和正式回执](#v138-持久融合-tick-的真实事务) |
| V139 | Runtime 编译依赖和 Management 独立运行 | [静态审计、负向对照与真实接口](#v139-runtime-依赖边界与独立-management) |
| V140 | 同一 Tick 的独立 Management 宽视口 | [真实万实体、分段错误及十万规模测量](#v140-单次采样的-management-宽视口) |
| V141 | 真实一万实体宽视口与 WebGL 绘制 | [真实 Chromium、WebSocket 与绘制成本](#v141-chromium-宽视口和权威环复用) |
| V142 | Load Lab 双万实体消费者 | [五阶段 CLI 和隔离 Sandbox 一致结果](#v142-load-lab-双万实体消费者) |
| V143 | 宽视口紧凑移动 Delta | [真实旧客户端兼容与 Chromium A/B](#v143-宽视口紧凑移动-delta) |
| V144 | Sticky 几何真实提交和未知应答 | [双 Worker 和三 Worker 几何回归](#v144-sticky-几何提交与未知应答) |
| V145 | 双 Worker 原生事件与 Trace 开销隔离 | [同配置三组与真实采集验证](#v145-原生事件和-trace-同负载对照) |
| V146 | 活跃录制开销及高密度触顶 | [真实 Chromium、录制校验与 CLI 读取](#v146-千可见实体录制对照) |
| V147 | 五类生产角色和真实控制授权 | [持久集群与 Chromium 权限矩阵](#v147-真实生产角色权限矩阵) |
| V148 | Sticky 权威卸载的阶段和 Trace 联动 | [真实提交、中止和 Chromium 联动](#v148-sticky-权威卸载) |
| V149 | 独立 wfctl 机器可读诊断报告 | [本地、Worker、Gateway、Coordinator 和 etcd](#v149-独立诊断报告和来源完整性) |
| V150 | 持久 Worker 单次一万实体投影 | [真实 etcd、双 Worker 与分段响应约束](#v150-持久-worker-独立宽视口) |
| V151 | 真实双 Worker 聚合宽视口、换代与 mTLS 隔离 | [真实 Chromium 和持久投影](#v151-双-worker-聚合宽视口与重同步) |
| V152 | 独立 wfctl 换代、取消和超时 | [真实进程和 NDJSON](#v152-独立-wfctl-进程换代取消和超时) |
| V153 | 持久宽视口网络计数和十万实体负载 | [双消费者帧、真实 TCP 字节与保留的门槛失败](#v153-持久宽视口的应用与-tcp-负载) |
| V154 | Gateway 玩家投影生命周期 | [真实持久 Worker、Gateway 和 Chromium](#v154-gateway-玩家投影开启与关闭) |
| V155 | Worker 正常退出原生事件 | [真实进程 SIGTERM 与同代事件订阅](#v155-worker-正常退出原生事件) |
| V156 | 持久双 Worker 持续观察与进程资源 | [444 秒固定输入和双消费者](#v156-持久双-worker-持续观察) |
| V157 | 最终层 Management 契约与两代独立二进制 | [mTLS、序列化和双向兼容实测](#v157-management-契约回归与双向兼容) |
| V158 | 独立 Production 受控 Sticky 权威迁移 | [实际 mTLS 授权、规范回执和审计](#v158-正式-management-授权权威迁移) |
| V159 | Production Studio Sticky 权威迁移 | [真实 Chromium、独立动作授权及审计恢复](#v159-studio-生产权威迁移与审计) |
| V160 | 四 Worker 十万实体紧凑持久写入 | [同配置 Runtime Only 与双消费者门槛](#v160-四-worker-十万实体紧凑持久写入复验) |
| V161 | 自定义项目套件 | [Go、CLI、无浏览器与 Chromium 的真实场景](#v161-项目套件端到端执行) |
| V162 | 项目场景的种子、初始位置和 Profile 配置 | [真实 Runtime 重复与浏览器证据](#v162-种子初始状态与真实-profile-配置) |
| V163 | 真实分布式故障恢复整组 | [Race、持久定时器、围栏、Gateway 及 Chromium 换代](#v163-分布式故障恢复整体验收) |
| V164 | 项目场景资源前置及运行预算 | [实际计数、拒绝游戏输入和超过六秒的跨 Cell](#v164-场景资源前置条件及共享运行预算) |
| V165 | Timer 调度的原生围栏拒绝 | [真实双 Worker、持久回执与 Chromium Trace](#v165-原生-timer-围栏拒绝及-trace) |
| V166 | 全工作空间 Chromium 综合回归 | [本地、Mesh、Chaos、Production 及 Ghost 专项](#v166-完整-chromium-工作空间回归) |
| V167 | 历史 Worker 持久格式围栏及 V158 全仓回归 | [两代真实二进制与冻结树](#v167-真实历史-worker-围栏和全仓冻结回归) |
| V168 | 十万实体已校验布局复用 | [首轮双持久 Studio 达到固定时隙](#v168-和-v170-十万实体完整观察与固定时隙) |
| V169 | 采样派生事件补全实际包络 | [真实 Chromium、采样时钟和身份、录制回归](#v169-实际采样事件一致包络) |
| V170 | 十万实体纯 Runtime 与双 Studio 对照 | [相同输入和不变时隙均通过](#v168-和-v170-十万实体完整观察与固定时隙) |
| V171 | 事件慢读隔离与恢复 | [真实 Tick、HTTP 写超时及明确缺口](#v171-慢事件消费者写入超时和实时-tick) |
| V172 | 八 Worker 十万实体扩档 | [真实观察与保留的固定时隙失败](#v172-真实八-worker-十万实体性能扩档) |
| V174 | 独立 Management、wfctl 与 Production Chromium 的真实 Worker 排空 | [复现命令及实际证据](#v174-真实-production-worker-排空) |
| V173 | 持久双 Worker 十二分钟当中的双观察缺口 | [真实通过的 Runtime 负载与探针失败](#v173-双-studio-测量窗口缺口) |
| V175 | 固定 Mesh 的真实实体与路由围栏事件 | [独立 Management 与 Chromium](#v175-固定-mesh-原生实体和权威拒绝事件) |
| V177 | 按契约 §24.3 验收分布式 Runtime、Management 与 Studio | [命令、部件及行为证据](#v177-真实-runtime-集成验收) |
| V178 | 按 TimerID 精确查询、续读并进入真实拒绝 Trace | [正式 Management、wfctl 与 Chromium](#v178-timer-精确订阅和实际计划分组) |
| V176 | 双持久 Worker、双 Studio 接收者与 etcd 压缩的十二分钟复验 | [窗口、负载及资源证据](#v176-真实持久双视口完成十二分钟) |
| V179 | 八 Worker 共享 AOI 和供应端增量十万实体对照 | [保留原固定门槛与实际观测结果](#v179-八-worker-十万实体共享-aoi) |
| V181 | 同实体同 ID 下隔离游戏命令、调度与计划的持久回执 | [真实 Worker 换代、CLI 及 Chromium](#v181-持久计划与调度独立回执) |
| V182 | 持久计划与调度的原生入口、事务、重放和拒绝 | [真实 NDJSON、规范回执与 Chromium](#v182-原生调度与计划生命周期) |
| V183 | 八 Worker 观察路径分段 | [供应端读取、组装和最终 AOI 查询](#v183-八-worker-观察分段诊断) |
| V184 | 可重现构建、本地拓扑和独立远程生产部署 | [构建、实际启动与 TLS](#v184-可复现构建和实际部署) |
| V185 | 八 Worker 供应端完成顺序候选 | [十万实体真实对照和未达门槛记录](#v185-供应端完成顺序候选) |
| V186 | 供应端页面的原子拓扑和成员围栏 | [隔离 etcd、十万实体和保留的时隙失败](#v186-原子供应端页面围栏) |
| V187 | 修复全仓竞态中的标准 SLG 原生采集缺口 | [并发续读、真实场景和微基准](#v187-并发原生发布与标准场景完整性) |
| V188 | V187 冻结树全仓常规、Race 和 Go vet | [独立树与完整结果](#v188-v187-冻结树全仓回归) |
| V189 | 冷观察与已建立 AOI 的八 Worker 对照 | [完整预建帧、首轮增量和失败门槛](#v189-八-worker-冷观察与已建立-aoi) |
| V190 | Production 精确持久实体移除 | [独立 Management、wfctl、Chromium 和真实换代](#v190-真实-production-实体移除) |
| V191 | 真实 Worker 与 etcd 的长周期内存测量入口 | [独立来源、短实测与后续窗口](#v191-真实持久堆和驻留采样) |
| V9 | `shasum -a 256 docs/studio/COMPLETION_GOAL.md` | 完整契约与原消息逐字节一致，SHA-256 为 `e1c600bc63bbcb7514d957bf5cb08752910927df5f5951582141b447c9f21324`。持久 Goal 已激活。 |
| V192 | 真实一万实体视口的区块密度与缩放切换 | [Chromium 原始数据与复现入口](#v192-万实体缩放密度概览) |
| V193 | 受管持久 Mesh Load Lab 与 wfctl | [真实进程、输入、AOI、导出与权限](#v193-受管持久-mesh-load-lab) |
| V194 | 指定实体的真实持久 Tick 状态事件 | [持久版本、确认丢失与 Chromium Trace](#v194-同-cell-真实持久状态事件) |
| V195 | 八 Worker 十万实体的并行派发复验 | [两次已建立 AOI 对照和冷启动结果](#v195-八-worker-十万实体原时隙复验) |
| V196 | 生产按 Worker 限时 Trace 采集与 WebSocket 限流恢复 | [真实 mTLS、持久审计和用例](#v196-production-限时-trace-采集) |
| V197 | 八 Worker 十万实体冷启动两套固定时隙对照 | [输入、原冷观察及完整双视口](#v197-八-worker-冷启动两套原时隙对照) |
| V198 | 中英文 Studio 使用指南、链接和真实 CLI | [复现与产物](#v198-中英文-studio-使用指南) |
| V199 | 持久集群四十五分钟运行 | [双连接、固定时隙和独立资源采样](#v199-持久双-worker-四十五分钟) |
| V201 | Go、CLI、CI 和 Studio 共用本地性能回归场景 | [复现与产物](#v201-共享本地性能回归场景) |
| V202 | Management 读请求在进程替换时拒绝旧实例 | [真实本地与持久 Worker 重启](#v202-management-实例绑定) |
| V203 | 本地真实 AOI、Ghost 与同 ID 命令场景 | [Go、CLI/JUnit、Playground 与 Test Lab](#v203-本地场景真实-aoighost-与重复命令) |
| V204 | 正常持久双 Worker 移交与真实回归场景验收 | [双 Worker、原生阶段、Trace 与持久回执](#v204-正常持久跨-worker-移交场景) |
| V205 | 实际 Chromium 合成器与光栅阶段测量 | [十万实体和完整宽视口的三轮复验](#v205-chromium-合成阶段采样) |
| V206 | 生产排空同时核对实际发布节点与退役接受方 | [冻结失败、真实 West 恢复提交及 mTLS Chromium](#v206-生产排空的实际发布节点) |
| V207 | 正式 Management Chunk 元数据 | [真实地图写入、mTLS Viewer 和独立 wfctl](#v207-实际-chunk-元数据检查) |
| V208 | 排空修正后的冻结树全仓复验 | [全部普通、竞态及 Go Vet](#v208-冻结树全仓复验) |
| V209 | 实体边界 Ghost 的现有持有状态 | [独立读取、实际移除与 Chromium 检查器](#v209-实体边界-ghost-检查) |
| V210 | 独立管理视口录制 | [真实命令行采样、完整性与 Chromium 导入](#v210-独立管理视口录制) |
| V211 | 独立管理读取与写锁期限 | [真实进程内写锁、候选预算和持久双 Worker](#v211-独立管理读取与写锁期限) |
| V212 | 持久 Timer 已确认条件失败 | [规范回执、原生事件与 Chromium](#v212-持久-timer-已确认失败) |
| V213 | 持久业务回执大小和压缩历史对照 | [真实等规模双 Worker 的键数及字节](#v213-持久回执和压缩历史对照) |
| V214 | 生产受控观测录制 | [真实双 Worker、mTLS、配额及 Chromium Replay](#v214-生产受控观测录制) |
| V215 | 第二次冻结树全仓复验 | [普通、竞态和静态检查](#v215-最近一次冻结树全仓复验) |
| V217 | Management 归档包的独立依赖 | [依赖审计与协议回归](#v217-独立管理归档依赖) |
| V219 | 生产入口与 Sandbox 安全复验 | [真实角色、双集群、正式受控动作及隔离](#v219-生产入口安全复验) |
| V220 | 移交 Ready 后源 Worker 退出 | [真实目标自治、事务回执与原生生命周期](#v220-源-worker-退出后的移交) |
| V221 | 批量移交的同一真实提交 | [Ready 应答丢失、旧路径回退与目标发布](#v221-批量移交真实提交) |
| V218 | 持久后端驻留文件页 | [真实文件页、进程与不完整的观测窗口](#v218-真实-etcd-文件映射) |
| V222 | 持久 Management 与 Studio 分层 | [四 Worker、逆序实验及原时隙结果](#v222-持久-management-与-studio-分层) |
| V223 | SLG 玩家雾视图及原生观察 | [真实行军、授权裁剪和 Chromium](#v223-slg-玩家雾视图) |
| V224 | World Explorer 真实输入和订阅 | [地图键鼠、框选、跟随和服务端视口](#v224-world-explorer-真实地图操作) |
| V225 | 生产暂存拓扑替换与节点检查 | [真实失效租约、正式赋权、持久回执与 Chromium](#v225-正式生产拓扑目标替换) |
| V226 | 真实宽视口 mTLS 开销 | [持久四 Worker 与同负载逆序对照](#v226-生产-mtls-真实宽视口) |
| V227 | 工作区归档迁移校验 | [冻结树发现重复文件，按内容校对并修复](#v227-归档路径同步与再冻结) |
| V228 | 真实区域 Ghost 生命周期 | [共享持有、供应节点和 Chromium 原生事件引用](#v228-真实区域-ghost-生命周期) |
| V229 | 实际硬件浏览器渲染 | [Apple M4 与 SwiftShader 配对、GPU 合成和 RSS](#v229-真实-metal-渲染与进程驻留) |
| V230 | 真存储链路故障的原生接管 | [原进程仍存活、真事务中断、原生事件与规范拓扑](#v230-真实存储链路故障和原生接管) |
| V231 | 真实 Worker 网络与进程 | [Production mTLS 下真实服务连接及进程遥测](#v231-四-worker-网络与进程实测) |
| V232 | 持久双 Worker 只读稳态 | [两条真实 Studio 流和固定阶段资源](#v232-持久双-worker-只读稳态) |
| V233 | Gateway 真正的系统定时器和实体事件 | [应答丢失、认领取消和 Gateway 停机后过期](#v233-gateway-待认领实体与系统定时器) |
| V234 | 契约逐项追踪校验 | [逐条原文、编号和规定的表格行](#v234-逐项契约追踪校验) |
| V235 | etcd Watch 失联与重建 | [冻结树失败、实际故障和恢复验收](#v235-etcd-端点故障后的-watch-完整性) |
| V239 | 可选百万 Runtime 实体 | [两次五阶段实际对照和视口上限](#v239-百万实体与真实-studio-视口) |
| V241 | Linux 上实际 CI 报告与沙盒端口 | [真实工具链、原始失败、已核对 JSON/JUnit](#v241-linux-场景报告与隔离端口) |
| V242 | Chromium Chaos 与分布式 Test/Load Lab | [真实节点、存储、连接和清理](#v242-chromium-隔离沙盒复验) |
| V243 | 持久 Mesh 工作空间复验 | [真实 Runtime、联动和缺口恢复](#v243-持久-mesh-工作空间复验) |
| V244 | 正式发布持久拓扑 | [独立 mTLS、wfctl、Chromium、围栏与审计](#v244-正式拓扑发布和持久回执) |
| V245 | 本地工作空间复验 | [真实 Playground、Test Lab、Replay 与地图](#v245-本地工作空间复验) |
| V246 | Production 控制组合回归 | [授权取消、替换、卸载、排空、删除及发布](#v246-production-控制组合回归) |
| V248 | 锚定计划原生 Timer 与命令 | [实际优化路径、回执、Trace 与拒绝](#v248-真实锚定计划和原生计时器) |
| V251 | 真实独立 Gateway 原生 AOI | [独立 Runtime、可靠帧和观察范围](#v251-独立-gateway-原生-aoi) |
| V253 | Chromium 可调整工作台 | [独立 Runtime、分隔条、键盘和窄屏](#v253-独立-runtime-工作台交互) |
| V254 | 完整契约与 Runtime 依赖复核 | [文件摘要、包依赖和实际命令入口](#v254-契约和依赖复核) |
| V255 | Production 页面权限变化 | [真实 mTLS 拒绝、清理与重新同步](#v255-真实-production-权限变化) |
| V256 | Chromium 本地工作台全回归 | [真实本地和独立 Runtime](#v256-本地工作台完整复验) |
| V257 | etcd 真实写配额 | [已登记的持久原子回归](#v257-真实-etcd-写入配额) |
| V258 | 端点修复后的冻结回归 | [普通测试通过、竞态包时限与未完成用例](#v258-端点修复的冻结回归) |
| V260 | 正式存储用量与 Chromium | [实际 etcd 状态、协议兼容及浏览器](#v260-真实存储文件与有效占用) |
| V261 | 真实双 Worker 写入与文件映射复跑 | [固定时隙、连续观察和过程资源](#v261-双-worker-持续写入和映射复验) |
| V263 | Production 检查发布回执 | [丢失应答、同计划重试与持久审计](#v263-实际拓扑应答丢失与回执复查) |
| V265 | 可配置 Studio 视口推送 | [两档真实流和原始时间](#v265-可配置的真实视口推送) |
| V268 | 生产 Sticky 几何发布 | [独立 Management、真实持久记录和 Chromium](#v268-生产-sticky-几何原子发布) |
| V270 | 冻结树全仓普通、Race、Go vet | [Sticky 生产几何和存储诊断基线](#v270-完整冻结回归) |
| V271 | 真实 Metal WebGL 批量提交 | [十万实体和一万实体视口](#v271-metal-实际索引绘制批次) |
| V272 | 证据段落链接校验 | [自动拒绝断开的索引与矩阵链接](#v272-证据段落链接校验) |
| V277 | 真实持久 Worker 准入 | [Production mTLS、Chromium、wfctl 与实际成员注册](#v277-生产-worker-准入) |
| V278 | 生产控制组合回归 | [八项独立真实操作和 Chromium](#v278-生产授权控制组合复验) |
| V282 | SLG 升级和 Watch 清单重建 | [冻结树失败、原测试复现和真实断流复验](#v282-slg-升级后真实-watch-重建) |
| V286 | 修订后冻结 SLG 竞态 | [十组路径两轮](#v286-冻结工作区-slg-专项竞态) |
| V290 | Watch 重建后的全仓回归 | [同一冻结树的普通、竞态和 vet](#v290-watch-重建后全仓回归) |
| V291 | 生产 Worker 永久退役 | [独立 CLI、真实 Worker、Chromium 及组合复验](#v291-生产退役与控制组合) |
| V294 | 实体到迁移、Trace、节点与指标 | [真实持久双 Worker 的 Chromium 导航](#v294-实体到真实节点与指标) |
| V302 | Production 显示缓存与真实授权 | [实体、暂停 Timeline 与 Profiler](#v302-生产读取权限与显示缓存) |
| V306 | 冻结树短模式兼容 | [短竞态、Go vet、依赖校验](#v306-短模式的冻结回归) |
| V308 | 本地 Chromium 全工作空间回归 | [真实场景、负载回执与报告](#v308-本地场景到实验及负载回执) |
| V310 | 隔离 Chaos 和多进程负载 | [完整多进程 Chromium、真实负载归档](#v310-真实-mesh-故障及负载工作空间) |
| V311 | Production 实例管理范围 | [两个持久集群、失联重接与管理范围](#v311-双集群的实例管理范围) |
| V312 | 检测延迟渲染启动 | [隔离 Chromium 与真实 Runtime](#v312-渲染就绪与管理观测) |
| V313 | 冻结树第二次长时浏览器诊断 | [首次订阅停滞与保留的资源样本](#v313-首次订阅停滞与样本保留) |
| V314 | Production 管理读取拒绝与复查 | [真实拓扑取消及审计缓存清理](#v314-管理作用域拒绝与复查) |
| V315 | 恢复执行检查点与追踪 | [源码、验收、复验及阻塞定位](#v315-工程恢复检查点与追踪) |
| V317 | 延时启动的真实 Chromium 证据 | [失败前样本及新世界有效快照](#v317-长时浏览器等待超时) |
| V318 | 地图相机与真实流的本地回归 | [渲染独立、地图真实几何与多流回放](#v318-启动视口及本地工作空间) |
| V320 | Linux 手工容量及工作流校验 | [真实百万实体、五阶段及上传配置](#v320-linux-扩展验收入口) |
| V322 | Go 半小时资源稳定性 | [真实 Runtime、观测循环和有界缓冲](#v322-真实-observation-半小时竞态测试) |
| V323 | Production 录制作用域与权限清理 | [三个真实 Runtime 的浏览器复验](#v323-生产-replay-作用域与授权) |
| V324 | 释放证据留存入口 | [Go Race 与临时诊断文件](#v324-go-释放报告留存) |
| V325 | 正式录制的权限与 Playback 复验 | [隔离持久 Worker 与真实浏览器](#v325-受控录制仍进入原-workspace) |
| V326 | Profiler 到实际复现与观察回放 | [Sandbox 中不需抄写场景 ID 的路径](#v326-从实际指标到场景验证和录制) |
| V327 | 冻结版短竞态和正式边界 | [全仓短回归、Go vet 和矩阵](#v327-录制范围冻结回归) |
| V328 | 真实 Studio 基础与 Web 回归 | [Go、Management、架构与 Vitest](#v328-studio-契约和-web-回归) |
| V331 | 半小时 Chromium 资源与录制 | [释放记录、真实重连与仍增长的堆](#v331-chromium-半小时实际生命周期) |
| V330 | 正式 AOI 与 Ghost 预设 | [独立 CLI、原生事件与 JUnit](#v330-aoi-and-ghost-场景回归) |
| V333 | 两个真实 Playground 预设 | [独立 MMO 和十万实体 Sandbox](#v333-真实-aoi-与大型世界预设) |
| V334 | Playground 的真实 Worker 故障 | [受控进程崩溃、恢复和原生事件](#v334-故障恢复预设和执行边界) |
| V335 | 更新预设后的本地浏览器回归 | [全部本地交互及真实 Runtime](#v335-playground-之后的浏览器回归) |
| V336 | 冻结引擎全量回归 | [普通与竞态分布式测试及核心源码比对](#v336-完整引擎回归) |
| V337 | Replay 的录制导入状态 | [真实归档的 SHA-256 等待、校验及错误路径](#v337-实际-录像导入等待) |
| V338 | 可复现的资源报告校验 | [拒绝实际中途停止的报告](#v338-长时报告范围与资源校验) |
| V339 | Studio 决策及仓库检查点 | [ADR、原工作约定、工作状态及验收索引](#v339-浏览器边界与项目记忆) |
| V340 | 本地及 Mesh 浏览器回归 | [真实浏览器与固有条件跳过](#v340-本地和持久-mesh-浏览器回归) |
| V341 | Production Trace 查询的权限边界 | [真实 Trace、两个持久集群和恢复](#v341-生产追踪关联权限) |
| V342 | 管理兼容性及中英文复核 | [Go 1.23.12、构建入口和文档内链](#v342-兼容性和文档复核) |
| V343 | 规范正文及完成门槛防遗漏 | [矩阵逐句锚点与删除回归](#v343-契约正文逐句核对) |
| V344 | 区域副本的真实边界 Ghost | [专用拓扑下的浏览器复验](#v344-边界-ghost-热点浏览器复验) |
| V345 | 标准 Trace 关联查询 | [独立 mTLS CLI、浏览器和 v1 事件续读](#v345-management-trace-关联查询) |
| V346 | CLI 与 Chromium 的同一真实 Trace ID | [提交命令、共同查询结果及独立持久回执](#v346-共享-trace-id-与拒绝恢复) |
| V348 | 首次视口订阅及正式 Trace 角色 | [完整 mTLS 浏览器和延迟渲染](#v348-首次视口与追踪角色复验) |
| V350 | 最新冻结树的短回归 | [全仓竞态、Go vet 和架构边界](#v350-标准关联后的全仓短回归) |
| V351 | Chromium 地图标签样式缓存 | [真实堆保留链及配对复验](#v351-地图标签堆保留链) |
| V352 | 当前正式 Production 管理组合 | [实际 World 拓扑、Worker、权限和审计](#v352-正式世界管理组合) |
| V354 | 真实视口的稳定性驱动 | [关闭已收到基线的实际连接](#v354-断流驱动复验) |
| V355 | Production 采集和能力边界 | [限时 Trace、录制及固定 Sticky 的拒绝](#v355-授权采集与能力边界) |
| V360 | 安全模式和架构复核 | [作用域、配额、兼容及依赖](#v360-安全模式与管理架构复核) |
| V362 | 独立 Management 和 Trace 隐私 | [TLS 真实进程、审计字段及 Span 脱敏](#v362-实际-mtls-进程和-trace-脱敏) |
| V363 | 本地和 Development 工作空间 | [真实目录恢复、空记录、地图及实验](#v363-真实-workspace-加载与复验) |
| V365 | Production 读写边界 | [独立 mTLS、权限和流配额](#v365-production-浏览器模式和隔离) |
| V367 | Production 管理请求边界 | [真实超限和异常请求、持久结果](#v367-生产管理输入上限与持久结果) |
| V368 | Mesh 观测与实验工作空间 | [正式持久 Mesh、Chaos 和 Load Lab](#v368-持久-mesh-与实验工作空间) |
| V370 | Pixi WebGL 销毁与着色器缓存 | [真实堆、同轮次配对和发布版本范围](#v370-webgl-着色器与纹理监听器保留) |
| V374 | 当前 CI Linux 实际报告 | [正式工作流命令和 JSON/JUnit 文件名、运行身份及步骤逐项核对](#v374-工作流所定义的真实-linux-报告) |
| V376 | 验收矩阵覆盖和证据字段 | [原文、状态、命令、证据段和独立计数](#v376-验收矩阵结构与证据复核) |
| V378 | 真实工作台视觉复核 | [桌面、窄屏及键盘布局](#v378-真实桌面和窄屏布局) |
| V379 | 固定 Tick Replay 确定性范围 | [实际输入摘要、Runtime 范围和竞态](#v379-真实模拟重放的范围复核) |
| V381 | SLG 路线与地图计时器 | [真实路径点、计时器图层和权威](#v381-slg-路线及计时器地图图层) |
| V373 | 独立十分钟 WebGL 复验 | [范围相同的堆窗口、真实连接回收及剩余增长](#v373-十分钟配对着色器和浏览器保留) |
| V384 | Development 调试访问 | [真实本机 TLS 管理读、无凭据和越界拒绝](#v384-development-授权调试访问) |
| V380 | 最新 Studio 构建和浏览器复验 | [同一负载、原阈值的隔离复测](#v380-最新-studio-自动化验收) |
| V371 | 修正后 Chromium 完整半小时 | [实际释放和堆保留归因](#v371-正式-chromium-半小时资源验收) |
| V386 | Chromium 无 JIT 资源诊断 | [半小时前置对照与无 JIT 结果](#v386-chromium-引擎保留诊断) |
| V387 | 生产依赖和可复现构建复核 | [独立构建、二进制摘要和文档内链](#v387-构建一致性和文档内链) |
| V391 | Chaos Lab 数据陈旧和重新读取 | [真实隔离 Worker 及浏览器传输断开](#v391-chaos-浏览器状态及时效) |
| V394 | 修复后的本地与 Chaos 全部浏览器用例 | [实际命令和证据](#v394-最新真实隔离环境全组) |
| V399 | 归档真实外部随机值并验证重放 | [实际命令和证据](#v399-固定-tick-捕获外部随机输入) |
| V401 | Production 连接目录重试与隔离 | [实际命令和证据](#v401-production-连接目录重新读取) |
| V400 | 全仓最新冻结回归与差异校验 | [普通、竞态、vet 及新 CLI](#v400-全仓回归与最终-go-增量) |
| V405 | 四 Worker 同预算分层复验 | [正反顺序、八臂均达到原始时隙](#v405-四-worker-原预算复验) |
| V408 | 工作空间状态和依据复核 | [实际等候、观察、时效和授权](#v408-工作空间状态与来源) |
| V409 | 最终浏览器和实际场景候选 | [普通、持久、Chaos 与专用边界](#v409-最终浏览器与场景候选) |
| V410 | 最低 Go 版本和原引擎示例 | [工具、协议、场景和 Demo](#v410-最低-go-版本与原引擎示例) |
| V412 | Production 额度夹具隔离 | [真实 429、验证证书和两轮完整复验](#v412-production-额度夹具隔离) |
| V413 | 逐条完成判定与交付依赖 | [契约和最终证据交叉审查](#v413-逐条完成及交付审查) |
| V406 | 源码、保留证据与文档审查 | [真实入口、文档锚和关键边界](#v406-最终-文档与运行边界复核) |
| V403 | 验收脚本按两个分母独立计算 | [实际命令和证据](#v403-逐条验收百分比校验) |
| V397 | 外部固定 Tick 输入归档 | [实际 CLI 归档、重放和差异定位](#v397-固定-tick-外部输入归档) |
| V389 | 工程约束、真实复验和失败证据 | [编写、验证、迁移与发布边界](#v389-工程约束与回归复核) |

## V3 原生事件的可复现行为

```text
studio-inspection-abort: PREPARING FROZEN TRANSFERRING ABORTED
studio-inspection-handoff: PREPARING FROZEN TRANSFERRING TARGET_READY COMMITTING COMMITTED FORWARDING
studio-inspection-handoff (idempotent replay): PREPARING FROZEN TRANSFERRING TARGET_READY COMMITTING COMMITTED FORWARDING
```

测试用同一存储 revision 核对迁移序列，分别检查源端和目标事件、同一 MigrationID、命令 ID、提交后 Epoch、回执、定时器以及 Worker 重启后的新 generation。重启后读取 `authority.persistence.recovered`，确认它只发出一次，并检查跨代际旧、新 Epoch。同一用例还验证原生创建和删除事件。删除命令重放只产生一条删除事件，该事件的 revision 与正式回执一致。还核对真实持久定时器的计划、本地触发、跨 Worker 触发及取消，按实际记录验证了目标归属和迁移 ID。Studio 路由沿用实例范围与 loopback 约束。独立 NDJSON 订阅从分页游标续读，同一监听器的第五个并发订阅被明确拒绝。标准持久命令的已确认提交与真实移交共用同一 MigrationID；回执重放与冲突拒绝分别可观察。

首轮实际集成测试按原始命令 ID 查询超时，修复了持久命令键到公开 CommandID 的映射。第二轮读到了正确阶段，Studio 测试请求因默认 Host 被拒绝，改为真实 loopback Host 后通过，服务约束保持生效。

扩展实体生命周期后的首轮测试显示，删除会保留实体的 StateVersion，过滤后的事件序号也继承同一来源的统一序列。修正断言后，按持久回执 revision 验证删除，并按来源序号的单调性检查过滤结果。

定时器迁移初验发现，重启已推进东侧实体 Epoch。改为用触发前读取的规范 Epoch 和触发后的权威记录核对事件。

订阅配额初验时，测试刚关闭的连接仍在服务端清理。现在测试等待配额释放后再填满并验证拒绝，配额保持原值。

## V11 全量回归中发现的旧路径问题

首轮 `make verify` 在 `TestNativeSLGWatchRecoversAfterEtcdEndpointLoss` 等待源事件标记删除时超时，退出 2。保留原有断言及超时，随后在基准提交和改动工作区分别运行以下命令，均实际通过两轮。在本轮隔离复测中未再次出现超时。

```sh
go test -count=2 -timeout=3m ./tests/distributed -run '^TestNativeSLGWatchRecoversAfterEtcdEndpointLoss$' -v
```

隔离全量重试中，`TestGuardedHTTPTraceRejectsUnpairedHooks` 发现第一字节与写入回调先后颠倒却具有相同时间戳，统计误判为正常阶段。把该同时间戳用例加到基础提交后可稳定复现，退出 1。增加回调序号后，下列竞态测试退出 0，连续十轮通过。完整回归保持待验收。

```sh
go test -race ./internal/workload -run '^TestGuardedHTTPTrace' -count=10
```

隔离的第二轮 `make verify` 中，分布式包整体通过，运行 710.793 秒。该轮在 HTTP 回调顺序修复之前构建，最终退出 2。后续需对全部已纳入改动重新验收。


## V18 边界副本与区域观察

修改前运行现有边界 Ghost 分布式测试通过。扩展验收初轮在供给 Worker 就绪后过早读取玩家视图，随后改为先等恢复后的规范实体进入实际投影。再次运行发现旧夹具沿用了原供给者的 Epoch。当前验收从正式持久记录核对接管后的供给者、Epoch 和租约，并保留同一个区域观察者的关联 ID。两条分布式用例均通过。

## V44 暂存目标和负向测试夹具

首轮单实体计划走了 Runtime 的原子拓扑路径，未形成可取消的保留。夹具改为使用标准拓扑计划的 `Staged` 选项，并用真实 etcd 事务闸在保留提交之后暂停推进。第二轮的授权负向夹具显式发送空 Origin，触发同源保护，优先于命令确认校验。夹具改为在没有浏览器 Origin 时省略该报头，并独立保留跨 Origin 负向测试。

## V45 确认期间的观测

浏览器完成取消前，夹具中原始的暂停事务可能先到达存储客户端超时。独立浏览器已完成操作，但第一轮集成夹具仅接受原请求的取消冲突，因实际返回存储不可用而失败。现在同时用正式拓扑命令重提同一计划，要求收到持久的 `topology_change_canceled` 冲突，并继续核对实际回执、规范状态和重启重试。

## V49 浏览器夹具

首轮新增断言的局部变量与既有观测响应重名，TypeScript 构建拒绝通过。更正名称后，浏览器断言仍因把工作区根定位器嵌入行内定位条件而超时。现在只匹配行内 Span 标题，再用相同的已验证 Gateway 执行完整跳转。

## V50 既有报告测试

旧 HTTP 用例硬编码了三个报告阶段。新工作区返回五阶段时，该用例失败。已更新真实结果断言，保留资源与模式限制，并新增对 Studio Delta 和导出列的检查。仅使用 Management 的独立 CLI 继续由旧三阶段用例验证。

## V51 浏览器基准

`make studio-browser-benchmark` 先构建同一工作区的 Studio Web、Studio Server 与 `wfctl`。Playwright 启动 `wfctl benchmark serve` 的独立进程内种子 World，并通过正式 Management API 接入 Studio。夹具仅监听 loopback，默认结束时释放进程。真实浏览器按实体 ID 定位、缩放地图，核对 Authority Cell 和至少四个移动 Delta，之后下载 Profiler 的 JSON 报告。初次测试使用精确 “Profiler” 名称，未匹配带图标的可访问名称。修正定位器后重新执行测试。

V45 完整回归在冻结索引 `5e7cbd875b84670f90b1d53c5f79726bce81f05e` 执行 `make verify`，退出 0。实际分布式常规与 Race 测试分别耗时 716.377 秒、715.795 秒，随后 Go vet 通过。日志保存在 `/private/tmp/worldfabric-platform-administration-regression.log`。

## V52 扩展视口验收

`TestExpandedViewportUsesOneRuntimeTickAndKeepsNormalPagesBounded` 创建实际 World，推进 Tick 后通过 HTTP 检查实体 ID、位置、权威和截断标识，验证原快照页和扩展入口的不同上限。`TestProtectedManagementUsesTLSRolesScopesAndAudit` 直接校验生产环境对应读取权限、越权 World 拒绝及过量 limit 拒绝。浏览器夹具曾因初始缩放覆盖过大而收到查询预算错误，随后校准相同种子视口，在保留预算的情况下通过六轮 1000 真实可见实体验证。

`make studio-e2e` 在 V51 工作区退出 0，实际 Chromium 通过全部七个既有场景。日志位于 `/private/tmp/worldfabric-platform-browser-render-e2e.log`。

## V54 迁移源故障

Sandbox 在本次创建的 East loopback 链路上挂起一次实际的成功 Ready 响应。随后停止已登记的 West 进程，客户端收到失败。East 在 West 停止期间自主推进已准备迁移，同一实体在 East 的 Epoch 增加一，确认了持久回执和原生 Ready/Commit 阶段。恢复后的 West 转发同一命令，读取到原有权威，已提交回执保持一致。旧事件游标触发真实 generation_changed，Chromium 展示故障先后与 Migration ID。初次执行复用 checkpoint 时尚未设置源 Worker，补齐场景初始化后重新执行 Race 与 Chromium 验收。适用范围为本机真实持久多进程和固定故障点。

## V53 持续运行证据

Go Race 和 Chromium 各先执行 15 秒的夹具 smoke 验证。Go 初次 smoke 混用了日志全局覆盖计数与特定游标是否过期，按真实游标阈值修正。浏览器初次 smoke 使用了错误的归档摘要字段，改为标准 `digest` 并复验。两个十分钟正式实验均通过，浏览器在 240 个记录帧时停止采集，所有卸载检查点均无残留连接或地图 Canvas。

V50 冻结索引 `713633024a496438ce771a862ea6b2866866b0e3` 的 `make verify` 退出 0。真实分布式常规和 Race 测试分别为 715.188 秒、716.204 秒，随后 Go vet 通过。日志位于 `/private/tmp/worldfabric-platform-load-stream-regression.log`。V52 `make studio-e2e` 退出 0，七项真实 Chromium 场景通过。V54 完整 `make studio-chaos-test` 退出 0，Sandbox 及 Studio 的 Race 测试通过。

## V55 Worker 链路实验

实现仅作用于本次运行登记的 East Worker 命令链路，实验按固定步骤启用 120 ms 延迟并中断一次实际连接。重现命令见 Studio README。单次 CLI 报告记录实际响应时间 133,541,291 ns，延迟和中断各一次，调用方收到 HTTP 503。中断期间直连两台 Worker 均就绪，目标状态未变且无该命令持久回执。恢复路由后重试同一命令，East 提交一次，重复请求读取同一回执且 Epoch 保持 1。

Worker 对未知传输结果只发布 `capture_incomplete`，因此验收从原生 `command.accepted` 定位真正的失败 Trace。Trace 含 West HTTP 503 Span、无 HTTP 响应的失败出站 Span 和独立的成功存储读取 Span。初次验收错误假设传输故障等于业务拒绝，并期待出站 Span 包含 URL 路径，按真实捕获契约修正。三轮针对性 Race 及五项真实 Chromium Chaos Lab 场景通过。原始本机 CLI 报告位于 `/private/tmp/worldfabric-studio-worker-link-report.json`。

## V56 Timeline 上下文验收

Chromium 从实时 Management 事件读取实际 World、Cell、Worker 和 Entity ID，逐一过滤创建事件。通过真实 Worker 触发版本冲突后，按 Command ID、Runtime 来源和 Warning 筛选，选中唯一拒绝事件。检查三种原始时间、事件负载、同一实体及聚焦的 Worker 卡片。既有跨 Worker 迁移 Trace 和录制导出也在同一轮实际浏览器验证中通过。

## V57 持久状态写入

以实际持久双 Worker 和 etcd 验证实体状态事件，使用相同命令 ID 重试并核对同一回执；传入过时版本及重复相同位置验证无状态变更。无写入 revision 的后端夹具验证该字段缺省，并模拟底层提交后调用方丢失确认，此时事件流报告缺口。Chrome 继续验证既有迁移、录制、拒绝与新状态写入。性能报告保留采集开启、关闭及变更前后的原始样本。 [标量事件微基准](performance-budget.md)

## V58 标量空间事件与回归诊断

普通移交的空间越界与 COMMITTED 阶段具有相同事务 revision、Epoch 和 MigrationID。验证中止路径没有产生空间越界事件。Sticky 模式通过原 Worker 路由真实命令，空间 Cell 切换，权威 Cell 和 Epoch 保持原值；重复命令读取已提交回执且仅产生一条空间事件。普通移交的真实浏览器验证通过四项。

`make verify` 的迁移与稳定性冻结工作区曾发生一次 `TestWfctlRunsTheSameStandardScenariosAndSuites` 失败。该次测试只报告命令退出码，未保存失败步骤。相同 CLI 套件随后串行执行 8 次、并行执行 24 次，退出码全部为 0；对应 Race 测试连续执行 12 次通过。回归测试现保留失败时的原始 JSON。最初失败原因仍待定位。报告与日志位于 `/private/tmp/worldfabric-platform-migration-stability-regression.log`、`/private/tmp/worldfabric-wfctl-suite-rerun-data/`、`/private/tmp/worldfabric-wfctl-suite-concurrent/` 和 `/private/tmp/worldfabric-platform-wfctl-suite-rerun.log`。

## V59 Timeline 缺口与视口重同步

浏览器测试挂起 West 事件读取的传输，Runtime、etcd、Management 和 WebSocket 继续运行。真实命令覆盖此前已读取的游标，未拦截或构造任何服务端响应。工作台显示 West 的原生覆盖结果。主动重同步创建另一条视口连接，首帧为序列 1 的 Snapshot，实体为真实持久写入后的位置。后一条实际命令触发相同 stream ID 的连续 Delta 和新原生状态事件。界面保留历史覆盖提示，并独立显示视口已经恢复。

## V60 优化路径的持久空间事件

源端原子批量和目标端委托批量各验证一组实际跨 Cell 实体，Management 读取每个实体的原生空间事件，与线性化迁移证明的 revision 一致。SLG 目标直接结算同一事务的定时器、持久回执及空间阶段。内部定时器操作按照既有公开契约通过 MigrationID、定时器标识和 revision 关联。丢失确认的夹具验证事件缓冲显式报告缺口，重复读回未产生第二次写入或空间事件。另行运行真实 etcd 采集开关短基准。 [原始样本与适用范围](performance-budget.md)

## V61 Worker 换代后的浏览器恢复

同一浏览器先读取 West 原生创建事件。测试仅停止受管理的 West 进程，等待工作台显示事件来源不可用，再启动新进程。下一实例的 West 请求携带此前已观察的代际，真实 Worker 响应 generation_changed，Timeline 将其显示并恢复后续事件。实体从新视口重新可见，Epoch 增加一，同一实体之后的移动由 Runtime 提交并发布。首次 Chromium 验收暴露了对模式名的错误假设，现使用实际支持的事件来源与连接范围进行判断。生产 mTLS Chromium 测试观察到 Alpha 已在使用的代际不会发送给同名 World 的 Beta。

## V63 部分故障下的固定连接诊断

V61 浏览器故障记录中，West 停止后全节点能力检查曾使 East 的事件读取同时返回 503。独立事件和 Trace 读取现使用已验证的固定端点名册，各来源按原实例代际验收。实际 West 停机时浏览器继续消费 East 创建事件，并从真实迁移 Trace 保留 East Span、明确显示 West 不可用。后续代际发现使旧聚合实例查询返回 404，错误 World 同样返回 404。完整权威视口仍按全节点一致性规则恢复。原始浏览器证据见 /private/tmp/worldfabric-platform-partial-sources-browser-final.log。

V57 冻结工作区树 59622f35f111ee09d8ad4bf69b9d4d1c8257f859 的完整 make verify 退出 0。真实多进程常规与 Race 测试分别持续 722.880 秒、730.547 秒，Go vet 完成。此前记录的 wfctl 单次失败在该轮回归中未再出现，最初失败原因仍未知。日志位于 /private/tmp/worldfabric-platform-native-state-regression.log。

## V62 Trace 时间窗口与容量证据

默认 Tick 节奏的首次实际实验中，Worker 背景存储 Span 使环缓冲在时间窗口之前覆盖了目标 Trace。该轮未能验收时间过期，保留原始报告 /private/tmp/worldfabric-platform-trace-retention-capacity-browser.log 和 Playwright trace ZIP。随后使用同一真实 Mesh 低频 Tick 夹具，独立保持已确认事务的 Trace 直到五分钟窗口关闭。服务端匹配到已过期的源记录，仅返回期限证据。Chromium 验证已过期 Trace 的详情已清空，未知标识显示没有可用 Span，并实际打开来源为 West 的事务详情。日志位于 /private/tmp/worldfabric-platform-trace-retention-browser-final.log。

## V64 权威移交的状态变更

真实跨 Worker 路径的已提交状态版本变化与空间过界分开表示。普通及优化批量、委托定时器分别从承认写入的真实事务发布，保持已确认状态版本与移交的关联。断言还覆盖中止路径并核对同版本的事务回执。状态采集仅在 Management 原生事件开启时执行。

## V65 原生缓冲读写隔离与全量回归

冻结树 332ee663541a5d61fe7395efa139a8364a7a3171 的完整常规 Go 测试复现此前 wfctl 场景失败。捕获的报告将失败缩小到 slg-sticky 的 native-events 步骤，错误为 incomplete native event window，缺口是 capture_incomplete。相同报告中的位置、权威 Epoch 和指标均通过。旧环全局锁让只读查询与发布竞争；独立测试用同一组并发查询在旧实现稳定重现丢失。修复后每次查询只持有复制的槽，发布不等待读取，持有下一待复用槽的读取仍可产生明确的丢失计数。

修复后 targeted Race、连续 20 轮 wfctl 本地标准套件、真实持久多进程覆盖、定时及批量路径和合并工作区的五项 Chromium 用例均通过。失败原文位于 /private/tmp/worldfabric-platform-worker-event-resume-regression.log。复现旧锁的样本与修复后全套 JSON 日志分别位于 /private/tmp/worldfabric-platform-journal-race-old-contention.log 和 /private/tmp/worldfabric-platform-journal-race-wfctl-stress.log。后续完整 make verify 仍须对合并快照完成。

## V66 专用阶段的 Timeline 验收

同一浏览器验收脚本连接各真实实验的双 Worker。源批量路径在工作台显示已写入的 TARGET_READY；目标委托批量与目标定时器路径只显示真实 TRANSFERRING 和 COMMITTED 的事务边界，事务中的内部准备阶段无独立事件。以最终权威实体和原子 revision 核对空间变化、状态变化、定时器输出及浏览器 JSON 导出。报告位于 /private/tmp/worldfabric-platform-optimized-timeline-browser.log。

## V67 Worker Authority 分布

复用 Worker Tick 已发布的本地权威盘点及其原采样时间。采样与发布拓扑 revision 必须匹配，每个 Worker 独立返回。不会额外扫描实体世界。实例可用性与采样状态独立，缺少样本时显示不可用。首次浏览器断言使用启动 Gateway NPC 的共享世界，实际后台实体改变了计数。最终使用同一真实集群夹具中显式创建的两个实体，验收 West 与 East 从 2/0 变为 1/1，Management 集成另验收 1/1 变为 0/2。

## V68 Profiler 部分故障及采样来源

本机 Go 1.27.1、darwin arm64、etcd 3.7.1 和 Chromium。在真实双 Worker 中停止 West 后，Profiler 仍显示 East 的 Tick 计数及实例代际，明确显示 West 不可用且不生成 West 值。额外验证未登记 World 拒绝。分别检查 West、East 的 `worker.real` 指标与同版本 Topology Authority 样本拥有同一时间、实例和计数。Production 以两套本地 mTLS Runtime 和真实客户端身份验证操作员可读、跨 World 拒绝、Viewer 无诊断权限。Studio 报告保留显式缺失列表。原 Management API 和 Studio 指标数组入口仍支持原有读取语义。

## V69 Tick 诊断采样

Go 1.27.1、darwin arm64、etcd 3.7.1。完成 Tick 后在 cadence 锁中发布相关样本，保证 Tick 耗时和调度延迟来自同一已结束的操作。Chromium 只延迟送达真实管理响应，响应内容保持原样。Profiler 显示该指标过期，随后收到实时样本并恢复。第一次 Race 复验检查出扩展旧计数结构破坏既有计数契约，独立发布测量后 Race 和浏览器复验均通过。cadence 更新微基准及对照见 [性能预算](performance-budget.md)。

## V70 Worker RPC 确认观察

Go 1.27.1、darwin arm64、etcd 3.7.1、Chromium。Management 对真实双 Worker 的失败握手确认无链路，然后成功提交同类移交并确认 West → East、命令路径、两端实际实例和时间。Chromium 在 Cluster Explorer 显示实际握手确认，与已有目录注册关系区分。采集限定有管理监听的持久 Worker，保留最近一分钟的成功确认，固定 32 槽并且写入不等待诊断读取。Go Race 独立验证同名不同代际、容量、过期和读写争用。观测覆盖选定的移交和命令转发；其他链路和长连接状态待验。

## V71 Trace 原生失败证据

Trace Explorer 使用原有的 Trace ID 事件查询。通过 World/Space、来源、事件代际和 Trace ID 检查后，展示原生 Runtime 公开的失败理由。HTTP 状态仅与同来源同 Span ID 的保留 Span 关联。未取得原因的事件保持原状。Chromium 在真实持久集群用不匹配的版本触发拒绝，看到 West 的 `command.rejected`、`version_conflict` 与实际 HTTP 409。
原生缓冲隔离的最新冻结树 `49b417cb5278d3e36e7c4caf36c6ec4103f99e92` 完整 `make verify` 在 2026-12-04 退出 0，覆盖 V65 的日志修复。真实分布式常规与 Race 分别运行 743.184 秒和 742.342 秒，wfctl 两阶段通过，随后 Go vet 通过。日志保存于 `/private/tmp/worldfabric-platform-handoff-journal-regression.log`。

后续冻结树 `a2331aef3578a364e847e54c3d70965d19bb7cc8` 同日执行 `make verify` 并退出 0。真实分布式常规和 Race 分别运行 731.398 秒和 725.095 秒。两轮 wfctl 测试以及随后 Go vet 通过。日志位于 `/private/tmp/worldfabric-platform-profiler-topology-regression.log`。

## V72 etcd 成员清单

Go 1.27.1、darwin arm64、etcd 3.7.1、Chromium。真实 mTLS 三成员集群停止 Leader 后，从新 Leader 的单一已配置端点完成线性一致成员查询。旧、新 Leader 都在登记表中，只有实际探测响应的端点带可达观测。另在单节点停止与恢复后核对缺失及身份恢复：停机时成员清单缺省，恢复后显示同一成员与集群。浏览器验证真实成员和端点匹配，原始服务地址与凭据不进入管理响应。

## V73 独立虚拟机时钟验收

Apple M4、ARM64 OrbStack Docker、Debian bookworm、Debian QEMU 包 1:7.2+dfsg-7+deb12u18+b3、etcd 3.7.1。West 使用 Linux 容器时钟，East 运行在独立 Linux 客体中，客体 RTC 启动时间后移两秒。程序仍使用实际系统时钟，Studio 读取真实传播的 TraceParent 和 Worker Span。该检查识别异常时间关系，状态机结果来自实际持久移交。目标既有校验仍接受时钟同步与异步执行两种解释。
实际 Trace `6bf9eed74623b7ac0e88f065dae20498` 中，East Ready Span 的起点比 West 父 Span 早 `1971364389 ns`。已用 Python 整数与 JavaScript BigInt 独立核对。实体从 West 移交到 East，Epoch 变为 2。原始 JSON、Chromium 截图、客体控制台与 RTC 启动日志保存在 `/var/folders/rq/t1lvglhj5rn9vkz8f3xglzyw0000gn/T/worldfabric-trace-clock.bVcedhcB`。

## V74 真实传输超时与权威结果

Go 1.27.1、darwin arm64、etcd 3.7.1、Chromium。故障代理保留真实 East Ready 响应直到调用上下文取消，未替换响应或 Runtime。West HTTP 客户端真实超时，OTLP 写入有限错误分类并由管理接口返回；该 Span 缺省 HTTP 状态。Chromium 核对 East 子 Span 的 HTTP 200、West 父 Span 的 Transport timeout 与真实权威计数转移，随后继续原 Worker 停机和恢复测试。未暴露地址、异常文本和凭据。

## V75 Profiler 操作系统 CPU 与驻留内存

本机 darwin arm64、Go 1.27.1、Chromium 及 arm64 Debian 隔离容器。测试分别在指标采样前后读取操作系统进程资源计数，核对 CPU 和峰值 RSS 在期间取值；Linux 另锚定页大小和真实 procfs 采样。真实双 Worker Chromium 验证了来源、单位和派生 CPU 活跃核数。Windows 使用已有 Go 指标并通过交叉构建。Linux 复现可用 `GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go test -c -o processmetrics.test ./management/internal/processmetrics`，在 Linux ARM64 中运行 `./processmetrics.test -test.run TestOSProcessSamplesMatchNativeCounters -test.count=5`。

## V76 Sticky 分页越界

Go 1.27.1、darwin arm64、etcd 3.7.1、Chromium。以 Tick 的持久记录、围栏拓扑与实际事务确认识别越界。V1 页、Marker Delta 和守卫 V2 分别验证同一个实体、页 revision、独立 Cell 与 Authority 和原生 Trace。Chromium 在实体检查器显示 Spatial Cell 为 East、Authority Cell 为 West、Epoch 保持。基准覆盖有原生采集及关闭的两个配置，见 [性能预算](performance-budget.md)。依赖旧版二进制的原有兼容子测试在未提供该二进制时跳过。

## V77 持久路由拒绝

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1、真实双 Worker 与 Chromium。重复两轮，通过原有命令入口复验前权威写入和进程重启前旧代际写入均被拒绝，原有持久回执未变化。日志 `/private/tmp/worldfabric-platform-authority-rejection-distributed-rerun.log` 记录两个原因及各自的 Trace ID。浏览器日志 `/private/tmp/worldfabric-platform-authority-rejection-browser.log` 包含从以 CommandID 过滤的原生事件跳转至实际 HTTP 409。初次测试夹具未在重启后带回 Management 监听参数，导致观察超时，原始记录保存在 `/private/tmp/worldfabric-platform-authority-rejection-distributed.log`。

## V78 Worker 恢复原生标记

2026-12-04，darwin arm64、Go 1.27.1、真实 etcd 3.7.1 与 Chromium。重复两轮，分页 V1 的恢复事件精确使用历史 revision 15，Marker Delta 使用 revision 16。浏览器观察两个不同实体重挂载，且 Worker 代际内只观测到一个同 revision、Epoch 和 Trace 的 `worker.recovered`。重启期间观察过 West 失联、East 存活、新代际接入及新命令正常交付。第一轮浏览器夹具的定位器未匹配，第二轮使用已失效的旧实例标识。修正夹具后正式命令退出 0。记录保存在 `/private/tmp/worldfabric-platform-worker-recovered-{distributed,browser,browser-fixture-failure,browser-scope-failure}.log`。

## V79 原生事件续读

2026-12-04，darwin arm64、Go 1.27.1、真实 etcd 3.7.1 与 Chromium。真实 West 两次创建先后以序列 2 和 3 发送，在消费第二项后使用正式游标分页得到空结果。两次 Race 执行一致。Chromium 继续正确识别重启带来的合法代际变化，并恢复实体与后续 Delta。协议单元夹具重复发送完整报文时，客户端只执行一次回调。日志位于 `/private/tmp/worldfabric-platform-event-cursor-{distributed,browser,race}.log`。

## V80 指标时间窗的原生事件

2026-12-04，darwin arm64、Go 1.27.1、真实 etcd 3.7.1、两 Worker、Gateway、Coordinator 与 Chromium。选取 `tick.attempts` 的 West 样本时段后，Chromium 确认 West 实体创建真实时间戳与 Management API 原生事件一致，排除同时在 East 创建的实体，并按事件自身 TraceID 打开实际 `POST /v1/spawn`。正式六项 Mesh 浏览器用例第二轮退出 0。初轮新增用例定位器将表的路径重复嵌套，日志保存在 `/private/tmp/worldfabric-platform-metric-event-window-browser-fixture-failure.log`。通过日志位于 `/private/tmp/worldfabric-platform-metric-event-window-browser.log`。

## V81 持久 Mesh 观测对照

完整单机多进程引擎与 Studio 观测对照使用现有 Bot、真实 etcd 和独立 Worker。按正式工作负载起点开始读取 Studio WebSocket，校验 Snapshot 所属实例与世界、Delta 连续性以及视口实体身份。保留应用层 UTF-8 负载字节、采样时延、Worker Tick、Bot 轮次和进程采样。失败和适用范围见 [性能预算](performance-budget.md#v81-持久-mesh-观测对照)。

V75 冻结树 `6102387e81cec82904a04979957391a656175f60` 同日执行完整 `make verify` 并退出 0。真实分布式常规和 Race 分别运行 727.674 秒、744.762 秒，随后 `go vet` 通过。日志位于 `/private/tmp/worldfabric-platform-runtime-observation-regression.log`。后续专项使用各自验收记录。

## V82 项目场景目录

2026-12-04，darwin arm64、Go 1.27.1、Chromium。`wfctl scenarios list` 读出项目目录。`wfctl scenarios run` 与 `studiod -verify-scenario` 的真实实例相互独立，执行步骤一致，均提供源为实际 Runtime 的权威事件。Chromium 用同一目录完成 Test Lab 执行、检查原生事件并从历史核对实际逻辑 Tick、实例和清理。正式浏览器全套八项通过。负向目录测试拒绝未知步骤、未知字段、重复 ID、未知模板、过大输入、额外文档和长度超限。新工作树首次浏览器启动缺少依赖，安装后首次新增断言同时匹配摘要和原始 JSON，修正定位器后通过。日志及报告位于 `/private/tmp/worldfabric-platform-scenario-catalog-{race,test,browser,browser-selector,browser-deps}.log` 和 `/private/tmp/worldfabric-platform-project-{wfctl,studiod}.json`。

## V83 CI 与 Test Lab 报告

2026-12-04，darwin arm64、Go 1.27.1、Chromium。正式 `local-regressions` 套件覆盖真实 MMO 和两个 SLG 用例。JSON 与 XML 的场景 ID、步骤 ID 和成功状态逐项一致。将项目场景的权威断言改为保持原 Epoch 后，真实移交使断言失败，CLI 退出 1，JUnit 和 JSON 精确标明失败步骤，清理仍通过。单元测试验收 XML 转义、失败、Blocked 与套件取消。Chromium 检查实际下载文件名，解析 XML 的所有步骤 ID 并与历史 JSON 对比。CI 配置同时上传两种文件，托管运行待验。原始报告在 `/private/tmp/worldfabric-platform-{scenario-suite,project-junit-failure}.{json,xml}`，浏览器输出在 `/private/tmp/worldfabric-platform-scenario-junit-browser.log`。

## V84 独立客户端与规模复验

两真实 Runtime 在独立 HTTPS Management 监听上分别返回各自规范实例、World 和十进制字符串实体 ID。第三方 Python 客户端直接使用标准库和公开 v1 契约。用 Alpha 凭据读取 Beta 时收到 HTTP 401 与 `unauthenticated`。初次运行发现测试证书缺少签发者键标识，补齐临时 CA 与叶子证书的标准约束和标识后通过 Python 证书校验。浏览器已有两项认证和权限隔离用例通过。日志保存于 `/private/tmp/worldfabric-platform-external-management-client{,-cert-fixture}.log`。仓库 [扩展指南](extension-guide.md) 说明运行方式。

持久容量验证保留串行授权负载的早期失败。保持相同固定节奏与输入数量的并行派发、万实体观测和十万实体查询预算见 [性能预算](performance-budget.md#v84-并行派发与较大实体规模)。

## V85 可独立使用的 Profile 契约

2026-12-04，darwin arm64、Go 1.27.1、Chromium。独立 Beacon 进程通过公开 `engine/profile` 注册真实实体及定时命令，通过标准 `management/local` 暴露能力。Studio 显示自定义 Profile、实体、信号组件及权威 Cell，按标准事件读取实际 `timer.fired`。独立 wfctl 读到同一状态版本和实际逻辑 Tick 20。浏览器初轮需要展开 Inspector 内的组件详情，修正夹具后通过。原始记录在 `/private/tmp/worldfabric-platform-custom-profile-{browser,browser-component-fixture,cli}.log` 与 `/private/tmp/worldfabric-platform-custom-profile-{worlds,entity,timer}.json`。

## V86 实例约束与程序化验收

2026-12-04，darwin arm64、Go 1.27.1。CLI 从真实 East Worker 读取发现信息和移交后状态，使用 East 实例查询 West 时退出 1，标准输出为空。默认 NDJSON 续读核对相同来源游标和下一页序号。实际 Production Operator 获得持久取消回执，所选拓扑版本与权威 Epoch 保持，重启后复查同一业务结果。基准报告由独立 JSON 解析核验，包含 2 个 Snapshot、6 个 Delta 与 181879 应用字节。原始日志路径 `/private/tmp/worldfabric-platform-automation-{scope,authorized-control,benchmark}.log` 和 `/private/tmp/worldfabric-platform-automation-benchmark.json`。

## V87 真实 Ready 失败与持久重试

2026-12-04，darwin arm64，Go 1.27.1，etcd 3.7.1。真实 West 日志按同一代际采集了 Ready HTTP 503、已持久中止和重新准备，序列分别为 7、8、10。首笔尝试保留 West 权威及 Epoch，未产生已提交命令回执。相同命令输入的后续尝试产生不同 MigrationID，成功切换至 East 并读取 revision 17 的回执。独立 Chromium 核查实际事件和关联负载。日志在 `/private/tmp/worldfabric-platform-handoff-retry-{go,evidence,browser-build,browser}.log`。标量成功路径维持 14 次 etcd HTTP 调用，测量范围见 [性能预算](performance-budget.md#v87-标量移交成功路径)。

## V88 Production 多 World 隔离

2026-12-04，darwin arm64、Go 1.27.1、Chromium。三个独立 Runtime 绑定 loopback，使用独立服务端 Bearer 文件及 mTLS。Alpha 和 Beta 为 `example`，Gamma 为 `gamma-world`。Chromium 在两个标签保持不同 World 的真实 Snapshot，匹配重复 EntityID；从 Gamma 连接查询 Alpha World 返回 403，携带 Alpha Instance 返回 404，两个原始作用域各自正常读取。三个 Chromium 用例全部通过，原始日志路径 `/private/tmp/worldfabric-platform-multi-world-{go,browser}.log`。

## V89 Production 多集群验收

2026-12-04，darwin arm64，Go 1.27.1，etcd 3.7.1 与 Chromium。四个 Worker 使用独立凭据。两个集群使用同 World、Space 和 Worker ID 名称，存储身份不同。浏览器在 Alpha 读到 West/East 的 X 坐标 -8、8，在 Beta 读到 -4、4。切换连接后收到新实例的真实 Snapshot，错配实例返回 404，跨存储拼接返回 503。初次浏览器断言修正了原始 JSON 坐标字段的大小写。日志在 `/private/tmp/worldfabric-platform-multi-cluster-{runtime,browser,browser-coordinate-fixture,single-control}.log`。

## V90 验收矩阵自检与 V83 冻结回归

2026-12-04，darwin arm64。验收工具按完整契约读取实际清单，验证唯一 Requirement ID 和契约锚点，检查明确标为 Verified 的行是否引用已登记证据。标准输出为结构化各状态计数。用临时副本验证删除清单、未登记证据或实现中状态的行为。该工具不替代 Runtime、性能和安全实测。

V83 隔离索引树 `6d4b92f540c3a954dc0cf6ca388e2029b0d91311`。常规及 Race 分布式回归分别为 736.403 s 和 737.985 s，`go vet ./...` 退出 0。原始记录 `/private/tmp/worldfabric-platform-catalog-junit-regression.log`。V89 的隔离回归独立运行。

## V91 Production 实例失联与重新接入

2026-12-04，darwin arm64，Go 1.27.1，etcd 3.7.1 与 Chromium。实际停止 Alpha 的 West 服务，Alpha 标签显示 Disconnected，旧作用域查询返回 503。Beta 保持在线，实体仍为 X -4、Epoch 1。真实 Alpha 重启后 Chromium 在不同的实例连接获得同一持久实体 X -8、Epoch 2。旧作用域返回 404。测试通过，日志 `/private/tmp/worldfabric-platform-production-reconnect-browser.log`。

## V92 观测录制留存

2026-12-04，darwin arm64，Go 1.27.1 与 Chromium。实际 Sandbox 录制五段，在第五段中执行真实跨 Cell 命令。保存目录保留四段，刷新后重开第五段，Seek 到末尾恢复 East 权威并检查 SHA-256。手动删除后在测试用例推进浏览器时间，录像索引和实际内容均清空。独立 Production 夹具验证保留范围。日志在 `/private/tmp/worldfabric-platform-recording-retention-{browser,production}.log`。首次 TypeScript 构建发现存储模块与组件名称仅大小写不同，改用独立文件名后通过。

## V93 录像 Profile 版本及双向兼容

2026-12-04，darwin arm64，Go 1.27.1，Chromium。真正运行的独立 Beacon 通过 Management 发布其 Profile 版本，浏览器导出的录像匹配运行时公开的版本。Sandbox 的真实 MMO 跨 Cell 录像经 wfctl 读取同一 Profile 版本。V89 和 V93 的独立 Beacon 及 wfctl 同时运行并交换查询，旧端点自身未发布该字段，原有能力与实体仍正常。实测路径 `/private/tmp/worldfabric-platform-profile-version-{go,browser}.log`、`/private/tmp/worldfabric-studio-profile-interop.GNmIV9`。持久 Mesh 的可选 Profile 缺省按实际能力保留。

## V94 Production 持久审计

2026-12-04，darwin arm64，Go 1.27.1，etcd 3.7.1 与 Chromium。实际 Production 端点在目标审计文件无法替换时返回 503，暂存拓扑仍可用。恢复文件状态后，真实浏览器流程取消暂存计划。测试夹具授权角色为 Operator，持久回执记录已取消，拓扑和实体 Epoch 均保持。强制停止 Studio 进程后，通过同一作用域读到原审计事件 ID、主体和状态 200。测试校验上游 Bearer 不出现在文件。专项单元验证独占锁、记录上限、实例隔离及未确认结果。日志 `/private/tmp/worldfabric-platform-audit-journal-{tests,browser,race-browser}.log`。

## V95 移交事件的跨 Cell 过滤

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 及 Chromium。West 产生实际的 Ready HTTP 503，`cell=east` 可读到该事件，保留主 Cell West 和关联 Cell East。相同命令重试后 East 提交了回执。真实 NDJSON 中 wfctl 的目标 Cell 过滤保留 West 的准备阶段。Chromium 以 East 过滤时显示该失败，输入无关 Cell 后不显示。旧 v1 的类型负载可用于新客户端的兼容校验。日志 `/private/tmp/worldfabric-platform-event-cell-{go,browser}.log`。

## V96 事件来源和分类

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 及 Chromium。真实 West 发出的 Ready 503 和之后的移交提交都来自 `native.runtime`，分类分别为 `diagnostic` 和 `lifecycle`。沙箱实际跨 Cell 命令同时产生 `authority.local.changed` 与 `observed.authority.changed`，后者携带 `sample.derived` 和 `observation`。两个浏览器入口按类别反向检查另一类型不出现。旧录像或 Runtime 可省略分类。日志 `/private/tmp/worldfabric-platform-event-classes-{go,browser}.log`。

## V97 持久业务回执证据

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 及 Chromium。真实 Ready 失败后回执无事件，合法重试确认后返回业务记录和持久 revision 17。同一真实回执经 wfctl 从 West 和重启后的 East 读取，实例不同，业务 ID 和 revision 保持。两个独立 TLS 连接与 etcd 集群中相同 World、Space、EntityID 和 CommandID 的回执产生不同事件 ID。Chromium 从真实移交事件打开实体检查，返回 Management 报告的相同业务 ID。旧版回执可省略新增成员，客户端拒绝作用域矛盾的新版成员。本接口按键读取，尚未发布面向任意历史的业务事件订阅。日志 `/private/tmp/worldfabric-platform-business-event-{distributed,browser}.log`。

## V98 Management API 版本和兼容性

2026-12-04，darwin arm64，Go 1.27.1。测试当前 `worldd` Production mTLS，断言能力响应和 Viewer 403 的 Wire 版本与业务字段。真实双向测试沿用 V93 从 V89 冻结树 `5595d350157101fe06d17e4f77a234789d813137` 构建的 Beacon 和 wfctl，并与当前编译的同程序比较。两个 BEACON 由 `go build -o DEST ./examples/beacon_profile` 构建，两个 CLI 由 `go build -o DEST ./cmd/wfctl` 构建。新客户端读取缺少版本头的旧服务，旧客户端读取带 v1 版本头的新服务，双方均订阅 `local` 原生事件且读到实体 `1`。结构测试拒绝显式 v2 或冲突的版本头，并验证最大 UInt64 标识保留为十进制字符串。日志 `/private/tmp/worldfabric-platform-api-version-{go,interop}.log`。

独立 V89 冻结树 `5595d350157101fe06d17e4f77a234789d813137` 同日通过 `make verify`。普通真实分布式包运行 744.708 秒，Race 运行 739.504 秒，并完成 `go vet ./...`。退出状态 0。日志 `/private/tmp/worldfabric-platform-multi-cluster-regression.log`。

## V99 共用版本化事件包络

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 与 Chromium。沿用 V96 的真实原生生命周期、诊断与采样观察以及 V97 的真实业务回执。Production mTLS 的真实取消操作可从授权审计读取 `schemaVersion=v1`、`type=management.control.operation`、`eventOrigin=management.audit`、`eventClass=audit` 和统一时间。重启后字段一致。浏览器以规范时间呈现审计并接受旧时间字段，普通测试复验既有 Replay、Test Lab 和观测交互。日志 `/private/tmp/worldfabric-platform-event-envelope-{go,browser}.log`。

## V100 正式确认目标激活与投影发布

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 及 Chromium。实际 Ready 被暂拒时目标没有对应激活。重试后同一 Command 和 Trace 在 East 产生 Epoch 2、发布 revision 18，对应持久业务回执 revision 17。源提交批量在目标统一确认 revision 15，委托目标的批量确认 revision 14，定时委托提交确认 revision 21。两种只读定时器通知模式保留原始回执且核对目标实际发布。浏览器按真实 MigrationID 查到激活，解析其方法和发布 revision。基准使用独立本地真实 etcd，批量规模 12，开关两组每组四次，每次三组移动。两组均为 8 次 etcd HTTP 和 1 次 Worker HTTP 每组。完整原生采集关与开分别测得 11.90–19.82 ms 和 14.84–22.32 ms，样本范围交叠，两种方式核对。日志 `/private/tmp/worldfabric-platform-activation-{final-race,browser,benchmark}.log`。

## V101 通知故障、规范提交和目标恢复

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 与 Chromium。真实 Worker 先完成规范提交，再收到实验网络代理的 503。标量回执为 revision 13、Epoch 2，East 独立恢复真实视口。首次一条断言把可出现的 `local_commit` 计作 RPC 确认，依据真实包络修正为核对 `method`。复验发现瀑布摘要只标记子 Span 失败，HTTP 状态位于展开详情。为失败 Span 增加可见状态后，Chromium 从源端失败打开实际新权威及真实 HTTP 503 Span。批量一条拒绝通知对应五项持久成员证明，目标可公开已恢复实体。命令与 MigrationID 关联同一失败、状态及保留的 Trace。日志 `/private/tmp/worldfabric-platform-activation-recovery-{final,trace-verified}.log`。

## V102 目标 Work 盘点的实际恢复发布

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 及 Chromium。真实代理拒绝单次批量激活通知。East 工作索引在周期盘点发布五个实体，从各自 MigrationID 读取 `work_reconciliation`，报告 Epoch 2、revision 18。源端和目标端由各自 Management source 读取，恢复路径省略旧 RPC Trace。Chromium 验证失败、恢复及 Entity Inspector 权威。固定边界单元测试同时验证发布后确认、同 Epoch 去重及溢出丢失记账。日志 `/private/tmp/worldfabric-platform-projection-activation-{distributed,final,browser}.log`。

V101 冻结树 `7a52a8700fa6a14e1031a196caa6c35266915c28` 与当前树在实际独立本机 etcd 上运行 `WF_STUDIO_BENCH_MOTION_EVENTS=1 DWE_BENCH_ETCD=http://127.0.0.1:PORT go test ./internal/meshnode -run "^$" -bench "^BenchmarkStudioStickyMotionCapture$" -benchtime 4x -count 4 -benchmem`。每组四次，固定 64 个 Sticky mover。基准 5.92–9.02 ms，当前 7.22–12.49 ms，已用两种方式核对。样本区间交叠，本轮同机并发验证可能影响结果，完整回归预算仍保留待验。日志 `/private/tmp/worldfabric-platform-projection-activation-benchmark.log`。

## V103 真实租约到期后的移交恢复

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 与 Chromium。通过正式游戏和定时器入口建立状态。实验代理在 Ready 实际持久化后暂停响应。真实源 Worker 停止并丢失成员租约，目标恢复后原生观察记录顺序为 `TARGET_READY`、`RECOVERING`、`COMMITTED`，分别是 revision 14、16、17。原始命令的持久回执是 revision 17，目标 Epoch 推进，旧写入被围栏，定时计划保持。Chromium 验证相同 MigrationID 的实际阶段及实体回执。两轮 Race 和两轮 Chromium 复验。日志 `/private/tmp/worldfabric-platform-lease-native-{go,browser}.log`。

Chaos 回归在 V102 冻结树真实复现。新增回执事件指针使旧逻辑比较不同响应的指针地址，导致真实链路恢复误报回执变化。回执比较现使用规范字段和稳定业务 ID，允许读取者代际变化。真实 Worker 恢复、Standby 接管、迁移中断、存储故障和链路故障通过 `make studio-chaos-test`。Chromium 首轮的链路断言仍查找通用失败标签。按实际记录的 `transport_error` 对齐断言后，Chaos Lab 通过复验。日志 `/private/tmp/worldfabric-platform-receipt-regression-{before,after,chaos-browser}.log`。

另一个冻结树 `069b896deb599ee59e468f5f026560d6d6d89f8a` 同日完成 `make verify`，实际分布式包在常规和 Race 分别运行 759.784 和 749.343 秒，随后 `go vet ./...` 退出 0。日志 `/private/tmp/worldfabric-platform-business-regression.log`。

## V104 分布式 Test Lab 和 CLI/JUnit

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 及 Chromium。工作区为基线 `3cb9204` 加 V104。`make studio-chaos-e2e` 在真实独立 etcd 和双 Worker 上核对确认门槛、原生命令与失败跨 Worker RPC、同次运行的 JSON/JUnit 下载及历史。CLI 的 `scenarios list -sandbox-binaries web/studio/.build/chaos` 列出同一执行器的五个场景，`scenarios run -sandbox-binaries web/studio/.build/chaos -id worker-link-recovery -junit /tmp/worker-link-recovery.xml` 通过七个步骤。结构化报告中保留原事件 TraceID 和 SpanID，失败 RPC 的父级匹配，分类是实际 `transport_error`。示例 TraceID `2ad6bd99d55f684a4f92e00b0e406f8d`。JSON 步骤数量与 XML 测试数量一致，双方退出 0。

`make studio-e2e` 使用项目目录中真实但不满足前置条件的 MMO 用例检查 Failed 和 Blocked。前者实际查询时实体仍在 West、Epoch 1，后者由实际 Runtime 能力发现拒绝 `managed-runtime`。两次均核对清理成功。同两个用例通过 CLI 返回退出码 1，报告在 JUnit 中分别记录 failure 和 skipped。没有配置受管 Sandbox 时，直接请求返回 501。相关包通过 `go test -race -short ./internal/studio ./scenario/... ./cmd/wfctl`。托管 CI 配置已接入本地和分布式报告上传，等待托管平台实际执行。日志 `/private/tmp/worldfabric-platform-distributed-test-lab-{go-fixed,browser-rerun,local-browser-fixed}.log`，CLI 报告同路径前缀的 `.json` 和 `.xml`。

## V105 Profile 观察与诊断扩展

2026-12-04，darwin arm64，Go 1.27.1 和 Chromium。工作区为 `3cb9204` 加 V105。独立运行 `./examples/beacon_profile`。HTTP 客户端在同一真实实例 `6164bf0f5b5555b705dd9cf15457d550` 的 `observation-field` 看到公开组件驱动的 `profile.beacon.transmitting` 从 `0` 变成 `1`。真实 `wfctl diagnostics -runtime http://127.0.0.1:PORT -instance INSTANCE_ID` 得到 Gauge、单位 beacon、实际采样时间和 `profile.beacon` 来源。`make studio-custom-profile-e2e` 同时核对独立 Runtime 公开组件、原生定时器、Profile 版本及 Profiler，不需要 Studio 特定的 Beacon 逻辑。

`go test -race -count=1 ./management/... ./examples/beacon_profile ./internal/studio` 包含真实双 Space 的作用域负向检查、不同组件值的精确传输、缺失和无效采样的省略、声明上限及重复名拒绝。Go 测试通过管理 HTTP 核对大于 JavaScript 安全整数范围的两次实际值。日志 `/private/tmp/worldfabric-platform-profile-diagnostics-{final-go,final-browser,cli}.log`。

## V106 Worker 压力与实际流量

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 和 Chromium。工作区为 `3cb9204` 加 V106。`make studio-mesh-e2e` 启动真实 etcd、Coordinator、Gateway 和双 Worker。实际 East 实体通过 West 收到跨 Cell 权威路由请求。Gateway 通过玩家 AOI 产生实际副本响应，管理采样保留各自进程代际和原始计数。一次真实浏览器采样中，West 的跨 Cell 权威调用从 288 到 294，对应每秒 5.90 次；East 的编码副本从 245 到 1072 字节，对应每秒 812.43 字节。实际持久 Timer 使 East 排到积压首位，从表中可打开指标和该节点的事件窗口。率值分别由服务端计算、浏览器从原始计数和采样时差复算。已用两种方式验证。

`go test -race -count=1 ./internal/studio` 验证代际、来源、单位、时间、类型和计数回退的边界，并核对大整数的精确差值。浏览器复验一度在 Forwarding 到达前暂停 Timeline；改为等待原生 Forwarding 后检查完整导出。当前流量覆盖已测权威路由与应用副本发送；全网卡或跨物理主机带宽另行验收。日志 `/private/tmp/worldfabric-platform-profiler-pressure-{go-final,browser-verified}.log`，浏览器采样附件在同前缀的 `final-report.json`。

V102 冻结树 `dd956434e5ffb7454c2a4a0c12e40394c42d0b44` 的 `make verify` 同日退出 0。普通与 Race 真实分布式分别运行 743.650 和 751.863 秒，并完成 `go vet ./...`。V103 已记录该冻结树专项 Chaos 的回执比较问题及修复。日志 `/private/tmp/worldfabric-platform-activation-regression.log`。

## V107 移交已确认终态的计数

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1、Chromium。工作区为 `3cb9204` 加 V107。源 Worker 收到真实 Ready 503 后记录一次持久中止。原命令重试后 West 记录一次提交。再次执行同一命令后，调用尝试 2、调用错误 1、已确认提交 1、已确认中止 1。独立双 Worker 源提交和目标委托提交分别只在实际确认方增加四次，规范 revision 分别为 15 和 14。真实源租约到期后的目标恢复与实际定时器委托提交，在各自目标各记录一次确认。Chromium 从同一真实失败、重试和回执进入 Profiler，在 West 查到提交和中止各 1，East 两项为 0。

复现 `make studio-optimized-handoff-e2e` 和 `go test -race -count=1 -timeout=4m ./tests/distributed -run '^(TestStudioReportsFailedReadyAndDurableCommandRetry|TestStudioManagementCapturesBatchedSpatialMovement|TestReadyHandoffFinishesAfterSourceLeaseExpires|TestNativeSLGDeadlinePagedProjectionAndTargetFinalizeWithCatchup)$' -v`。实际测试覆盖单写、两种批量提交和持久租约恢复。`go test -race -short -count=1 ./internal/authority ./internal/meshnode ./management/...` 验证响应不确定、重放及 Standby 拆分事务。日志 `/private/tmp/worldfabric-platform-handoff-metrics-{go-final,distributed,timer,browser}.log`。

隔离本机 etcd 的 `BenchmarkNativeObservedHandoff` 基线与新增计数组均为 4 轮，每轮 25 次。基线中位数 53.9209 ms、范围 48.8558–54.3648 ms；当前中位数 53.6178 ms、范围 48.8509–54.0847 ms。两组固定 14 次 HTTP 事务请求每次移交。已用两种方式验证。样本区间重叠。日志 `/private/tmp/worldfabric-platform-handoff-metrics-{quiet-baseline,measure}.log`。 [测量方法](performance-budget.md#已确认移交终态计数)

冻结树 `375ecf6538b95d4e0ec693d3e75611af517ca240` 的全仓 `make verify` 退出 0。常规真实分布式包用时 742.738 秒，Race 分布式包 738.255 秒，末尾 `go vet ./...` 通过。日志 `/private/tmp/worldfabric-platform-handoff-metrics-regression.log`。

## V108 观察者生命周期与诊断容量

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 和 Chromium。工作区为 `3cb9204` 加 V108。`go test -race -short -count=1 ./engine/world ./internal/meshreplica ./internal/meshnode ./management/...` 从实际嵌入式 Space 读取两个打开游标、关闭一个、重复关闭及最终归零。真实双 Worker 和 Gateway 的 `go test -race -count=1 ./tests/distributed -run '^TestGatewaySharesRetainedReplicaAcrossRealWorkers$' -v` 同时经 Management 和 Prometheus 核对，共享区域数及已提交引用数依次为 1/2、1/1、0/0。实际运行的 `make studio-mesh-e2e` 验证真实观察者样本可在 Profiler 读取。浏览器率值复验按本次操作后匹配采样区间，避免把前一用例的共享诊断样本当作当前基线。

独立本机最大诊断组启动八台 Worker、三个 Gateway、一个 Coordinator 和 etcd。Studio Management 与 Chromium Profiler 均读取 354 项诊断，涵盖 12 个实际来源，Worker 压力表有八行，无 Worker 缺失。首次加载此前构建的 Web 资产仍采用旧响应上限，使用当前工作区 Web 重新构建后复验通过。单帧上限随来源规格覆盖 400 项，单个历史作用域仍保留最多 38,400 项并按帧淘汰。Race 测试核对宽帧历史边界。日志 `/private/tmp/worldfabric-platform-observer-metrics-{go-verified,browser-verified,distributed,budget,roster-repro}.log`。实际报告 `/private/tmp/worldfabric-platform-observer-max-roster-final/diagnostic-report.json`。

原有 `BenchmarkStableAOI` 在同机以 `-benchmem -cpu=1 -count=5 -benchtime=250ms` 重跑。基线中位数 31,136 ns、范围 30,302–33,722 ns。变更后中位数 30,705 ns、范围 30,306–33,849 ns。两组每次均为 24,568 字节与 11 次分配。已用两种方式验证。样本区间重叠。该基准测量已有游标的 Pull，不估计打开或关闭游标的成本。日志 `/private/tmp/worldfabric-platform-observer-metrics-{baseline,measure}.log`。


使用本机 etcd 和当前 Web 构建复现最大诊断组。Chromium 通过项目的 Playwright 安装。

```sh
make studio-build
roster_bins=$(mktemp -d)
go build -o "$roster_bins/" ./cmd/worldd ./cmd/coordinatord ./cmd/gatewayd ./cmd/studiod
python3 tools/studio-diagnostic-roster.py --bin-dir "$roster_bins" --output /tmp/worldfabric-diagnostic-roster --browser
```

## V109 Sandbox 实时进程与期限

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 和 Chromium。工作区为 `3cb9204` 加 V109。`make studio-chaos-test` 使用真实独立 etcd、目录和双 Worker。在真实持久检查点之后取消，以及达到用例的六秒期限，分别观测四个已启动子进程全部退出，均未再触发故障步骤，临时目录已清空。正常重启记录五次实际启动及各自真实退出。每次运行持有有界进程记录，编号区分同一 Worker 的两次启动，输出不含操作系统进程号和启动参数。

`make studio-chaos-e2e` 完成六项真实浏览器用例。运行中可查看原 West 启动，完成后从同一工作台和 Sandbox 状态接口分别核对原 West 启动和退出、重启的 West 启动和退出。浏览器按真实 HTTP 503 链路恢复证据读取失败 Span。受管状态路由在未配置及 Development 返回 501，跨 Origin 被拒。状态与本次报告可复查，跨 Studio 重启的 Sandbox 持久审计仍待单独验收。日志 `/private/tmp/worldfabric-platform-sandbox-process-{go-final,real,browser}.log`。

## V110 Sandbox 确认与持久审计

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1、Chromium，工作区 `3cb9204` 加 V110。先用 `make studio-chaos-binaries` 构建固定本机实验二进制，随后运行 `WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" go test -race -count=1 -v ./internal/studio -run '^(TestChaosAPIUsesRealSandbox|TestSandboxAudit.*|TestOperationAudit.*)$'`，退出 0。真实 etcd 与双 Worker 的重启实验完成后，启动另一轮，等待至少一个子进程确实启动后中断请求。重建 Studio HTTP 服务并重开审计文件，复查已通过与已取消记录，已启动进程都有实际退出事件，Runtime 实例及审计 ID 保持一致。独立启动 `studiod -sandbox -chaos-binaries ... -chaos-audit-file ...` 并做正常进程重启的复验前后均得到 `cancelled / 2 条进程事件` 与 `passed / 10 条进程事件`，文件权限 `0600`。

校验持久存储消失时两入口均返回 503，监视器保持空闲；第二个写者不能打开同一历史，17 次确认只保留 16 条，以无已知终态的记录重开可见中断，Development 与不同 Origin 无法访问。`go test -race -count=1 -short ./internal/studio ./cmd/studiod` 退出 0。`make studio-chaos-e2e` 退出 0，六项 Chromium 用例在真实 Sandbox 通过，Browser 对比了实际进程状态与审计 JSON，且分布式 Test Lab 的导出报告审计 ID 可关联同一真实实验。记录针对 Studio 的本机 Sandbox；独立 wfctl 仍输出自己执行的报告。日志 `/private/tmp/worldfabric-platform-sandbox-audit-{real,negative,browser,restart}.log`。

## V111 Chaos Lab 拓扑与采样区间

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1、Chromium，工作区 `3cb9204` 加 V111。`make studio-chaos-binaries` 后执行 `WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" go test -race -count=1 -v ./scenario/sandbox`，退出 0。五类实际实验的报告都有故障前、故障中和验证恢复后的拓扑及采样时刻。Worker 重启时 West 停止、East 保持就绪，随后 West 的 Runtime Incarnation 更新。Standby 的身份由备用 Worker 变为活动 Worker，持久 west Cell 归属指向 spare-west。真实 etcd 停止后探测由响应变为进程停止，原成员恢复后重新响应。真实跨节点命令返回 503 时，两侧 Worker 仍就绪。源在 Ready 后崩溃的用例保留源进程停止和重连证据。每项用例分别验证受影响能力的检测与恢复时段，两段相加等于从实施故障到验证恢复。

`make studio-chaos-e2e` 六项真实 Chromium 用例通过。工作区核对所述采样、实际 Cell、已配置关系、作用范围及实际未恢复的最迟观测区间。连接关系表读取由编排器实际配置的关系。组件健康与持久分配来自对应接口及真实进程，若读取超时状态保持未知。定时结果包含检查点之间的探针开销。Gateway 玩家连续性继续单独跟踪。日志 `/private/tmp/worldfabric-platform-chaos-topology-{runtime,browser}.log`。

## V112 Gateway 会话与 客户端重连

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1、Chromium，工作区 `3cb9204` 加 V112。`make studio-chaos-binaries` 构建明确许可的本机 Gateway、World、Coordinator 与 etcd。`WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" go test -race -count=1 -v ./scenario/sandbox -run 'TestManagedGateway|TestGatewayExperiment'` 退出 0。Gateway 在 West Worker 被真实停止后仍响应健康探针，原玩家输入收到 HTTP 503。West 的 Standby 按新 Epoch 恢复同一玩家。原会话完成观察和输入后，从新建的真实 HTTP 连接继续读取，位置序列实测 1、2、3。旧的两条输入回执逐项相等，第三条新输入持久提交一次，重放旧输入不增加回执。管理端核对原生成员丢失和接管事件。缺少受管 Gateway 可执行文件时实验在启动任何子进程前 Blocked。

`go run ./cmd/studiod -chaos-binaries web/studio/.build/chaos -verify-chaos gateway-session-after-worker-failure` 及 `go run ./cmd/wfctl scenarios run -sandbox-binaries web/studio/.build/chaos -id gateway-session-after-worker-failure -junit /tmp/gateway-scenario.xml` 都退出 0。wfctl JSON 保存实测位置序列、HTTP 状态及接管后的回执数量，JUnit 无失败。`make studio-chaos-e2e` 的七项用例通过。Gateway 故障用例核对实际停止的 Worker、健康 Gateway、新 HTTP 连接与 JSON 原生事件。定向 Chromium 复跑同时通过分布式 Test Lab 查看同一实验规格的测量值。受影响范围是原 Gateway 上由 Worker 故障打断的既有会话和客户端 HTTP 重连。日志 `/private/tmp/worldfabric-platform-gateway-recovery-{go,browser,test-lab,short}.log`，报告 `/private/tmp/worldfabric-platform-gateway-recovery-{headless,wfctl}.json`。

## V113 Management 续订及 Gateway 观察重同步

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 和 Chromium，工作区 `3cb9204` 加 V113。运行 `make studio-chaos-binaries` 后，`WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" go test -race -count=1 -v ./scenario/sandbox -run 'TestManagedGateway|TestManagedWorkerCrash'` 通过。Worker 运行时建立真实 Management NDJSON 订阅及基线 Snapshot，确认实际失去进程后订阅结束且旧 Snapshot 端点不可用。West 重启后用原游标续订，接收 `generation_changed`，再取得无缺口的新订阅和原生恢复事件。从新的 Worker Incarnation 读取真实 Snapshot，验证同一实体、权威位置和推进后的 Epoch。Gateway 玩家已使用原会话和新连接继续接收后续帧，另发 Resync 得到新的可靠基线及同一玩家位置。

`make studio-chaos-e2e` 的七项实际 Chromium 用例通过。页面可查阅断开、续订缺口、新 Snapshot 和玩家显式基线。`go run ./cmd/wfctl scenarios run -sandbox-binaries web/studio/.build/chaos -id worker-crash-recovery -junit /tmp/management-recovery.xml` 的 JSON 同时承载断开前后实际来源代际和 Incarnation，两个标识均发生真实变化。日志 `/private/tmp/worldfabric-platform-managed-observation-{runtime,final,browser}.log`，CLI 报告 `/private/tmp/worldfabric-platform-managed-observation-cli.json`。

## V114 批量激活丢失验收修正

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1、Chromium。V110 冻结树 `93bc2652920471634792a4ca872d249691ac62ec` 的 `make verify` 常规分布式包在 `TestBatchMotionHandoffPeerFaults/lost-batch-activation-notice` 超时，命令退出非零。更早的 V107 冻结树全量常规、Race 和 vet 通过。独立复现用同一 V110 源码和临时诊断输出，以 `go test -count=15 -v ./tests/distributed -run '^TestBatchMotionHandoffPeerFaults$/^lost-batch-activation-notice$'` 执行。三次失配均从真实目标返回 `local_commit`，另十二次走原断言允许的 `work_reconciliation`。源通知均在受控代理处拒绝。前一种路径来自目标 Tick 在源提交前已经读到 Ready，续跑后以同一持久结果发布，后一种由目标首次直接读到已提交状态时对账。

V114 继续逐实体核对原生目标事件、迁移 ID、目标 Epoch、持久终态 revision 和发布 revision，以及失败通知对应的 HTTP 503。浏览器从实际捕获的 method 显示同一个目标事件，两种路径都保持没有 RPC Span 的证据。`go test -count=10 -v ./tests/distributed -run '^TestBatchMotionHandoffPeerFaults$/^lost-batch-activation-notice$'` 十次通过，共见三条 `local_commit` 和四十七条 `work_reconciliation`。相同定向测试在 `WF_STUDIO_HANDOFF_BROWSER=1` 下使用 Chromium 通过。未修改 Runtime 状态机或增加超时。V114 冻结工作树 `f7a3e923dd523d637602f4430d36cd4e57c6ae98` 的 `make verify` 后续退出 0，实际分布式常规 751.497 秒、Race 752.660 秒，vet 通过。回归日志 `/private/tmp/worldfabric-platform-batch-activation-regression.log`。日志 `/private/tmp/worldfabric-platform-sandbox-audit-regression.log` 及 `/private/tmp/worldfabric-platform-batch-reconciliation-{diagnostic,fixed,browser}.log`。

## V115 单实体 Span 关联

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 和 Chromium，工作区 `3cb9204` 加 V115。`go test -race -count=1 -v ./tests/distributed -run '^(TestStudioObservesRejectedActivationAndTargetRecovery|TestGatewayProducesNativeAuthorizedAOIEvents)$'` 退出 0。实际标量移交中，源 Worker 的移交父 Span、失败 HTTP 503 客户端 Span、成功持久事务和目标 Ready 服务 Span 携带同一真实实体。相同 Playwright 入口经 `WF_STUDIO_HANDOFF_BROWSER=1` 显示失败 Span 的十进制字段并从该 Span 打开实体。真实 Gateway 加入、认证观察以及原生投影 Span 均关联当前玩家，AOI 的原生事件仍保留实际目标实体。父可在 Gateway 到 Worker 的真实连接中关联。

`go test -race -short ./internal/telemetry ./internal/gateway ./internal/meshnode ./management/v1` 验证位宽和本地保留。通过 `GOMAXPROCS=2 go test -run '^$' -bench '^BenchmarkTraceHTTPLocalRetention$' -benchtime 250ms -count=3 ./internal/telemetry` 在 V114 冻结树与 V115 复测同一 HTTP 微基准。关闭保留时两版均 27 B/op 和 2 allocs/op，开启时从 619 到 635 B/op，均为 8 allocs/op。该基准只说明采样请求分配，未改变预算。日志 `/private/tmp/worldfabric-platform-trace-entity-{runtime-final,browser-final,go-final,bench-final}.log` 与 `/private/tmp/worldfabric-platform-trace-baseline-bench.log`。

## V116 真实 etcd 存储 Span

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 和 Chromium，工作区 `3cb9204` 加 V116。`go test -race -count=1 -v ./tests/distributed -run '^TestStudioObservesRejectedActivationAndTargetRecovery$'` 退出 0。在原有命令、跨 Worker Ready、成功持久提交和失败激活 Trace 中同时核对实际读事务和写事务，写尝试位于 `authority.transaction` 下，确认读取同一实体且结束时刻晚于开始。使用 `GOFLAGS="-mod=readonly -modfile=$PWD/etcdgrpc.mod -tags=etcdgrpc" WF_STUDIO_ETCD_GRPC_TRACE=1` 重跑，验证实际原生 gRPC 读写的同等结果。Chromium 从真实 503 移交 Trace 打开 JSON 存储读写耗时。另外运行 `go test -race -count=1 -v ./tests/distributed -run '^(TestWorkerTickTraceAcrossNativeHandoff|TestNativeHybridHandoffUsesCorrectTraceRoot|TestGatewayProducesNativeAuthorizedAOIEvents)$'`，确认标量、批量、事件驱动和混合 Tick 的真实父子路径及 Gateway 接入与观察联动。

`WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" go test -race -count=1 -v ./scenario/sandbox -run '^TestManagedStorageOutageRejectsAndThenCommitsTheSameWrite$'` 验证 etcd 实际停机、原生输入事件与失败存储读 Span 的 Trace ID，恢复后同一写入完成。`make studio-chaos-e2e` 验收等价 Chromium 入口。最初的浏览器断言误匹配父 Span 中的子链接，修正后同一范围的整组复跑通过。日志 `/private/tmp/worldfabric-platform-trace-storage-{go,http,grpc-final,browser,chaos-go,chaos-browser,chaos-browser-final,propagation}.log`。

## V117 Viewport Cell 热图

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 和 Chromium，工作区 `3cb9204` 加 V117。`make studio-e2e` 十项通过。在真实 Sticky SLG 中，四个观察实体中一支队伍从 West 进入 East，同一帧的空间位置 West 一、East 三，权威归属仍是 West 二、East 二。实际点击 East 空间 tile 后 Explorer 的 Cell 过滤变为 East。`make studio-mesh-e2e` 八项通过。真实双 Worker 的同类型取样先各显示一个实体。实际持久移交后，West 的空间与权威样本均为零，East 的空间与权威样本均为二，East 的权威 Worker 字段由实际 Runtime 提供。场景覆盖了同一空间格与权威格可分离及可同步变化的两种语义。两张图都复用有界 Viewport 帧，随原连接的筛选范围变化。日志 `/private/tmp/worldfabric-platform-profiler-cell-{browser,mesh-browser}.log`。

## V118 Runtime 服务端连接吞吐

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 与 Chromium，工作区 `3cb9204` 加 V118。`go test -race ./internal/telemetry ./management/... ./internal/studio ./cmd/worldd ./cmd/gatewayd ./cmd/coordinatord` 通过，loopback TCP 真正读写 15/16 字节与 Prometheus 计数逐项一致，启用监控的 TLS HTTP/2 请求也实际完成。`make studio-mesh-e2e` 八项通过。浏览器对真实 West Worker 和 Gateway 均从相同代际相邻原始字节样本独立重算了接收速率和发送速率，并验证 Gateway 发送曲线所属的表格单位。`go test ./internal/telemetry -run '^$' -bench 'BenchmarkServiceSocketRoundTrip$' -benchtime=750ms -count=5` 在实现前基线和实现后对照均退出零，记录见 [性能预算](performance-budget.md)。对应日志 `/private/tmp/worldfabric-platform-network-{go-race,mesh-browser,benchmark-baseline,benchmark}.log`。计量范围为 Runtime 服务端从 TCP 接收入站连接所读写的字节。

## V119 原生边界 Ghost 热点

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 与 Chromium，工作区 `3cb9204` 加 V119。`go test -race ./tests/distributed -run '^TestNativeWorkerOwnsBoundaryGhostBeforeAnyObserver$' -count=1` 通过，实际阶段测得 West 先持有一个 East 的边界 Ghost，Management 支持能力、持有数、边界 strip 数、AOI 命中、Worker 运行代际和采样时间均得到验证。`make studio-ghost-hotspots-e2e` 独立启动持久 Mesh，Chromium 在 East 真实创建三个实体后确认 West 持有数增加三、East 持有数不变，并将 West 排至第一、打开该 Worker 的指标和事件来源。区域查询缓存继续独立显示。数据源为当前发布的 Worker 边界副本批次，计数范围是已接纳的条目和 strip。日志 `/private/tmp/worldfabric-platform-ghost-hotspots-{distributed,browser}.log`。

## V120 当前 RSS 及实体盘点

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 与 Chromium，工作区 `3cb9204` 加 V120。`go test -race -count=5 -v ./management/internal/processmetrics` 通过，五轮独立读取 `proc_pidinfo` 与 `ps` 的当前进程 RSS。末轮 libproc 为 32,079,872 字节，前后 ps 为 32,079,872 和 32,276,480 字节。`CGO_ENABLED=0 go test ./management/internal/processmetrics` 通过，Linux arm64 测试交叉编译与 Windows/amd64 Management 和 Studio 交叉构建成功。`make studio-mesh-e2e` 八项通过，一项边界 Ghost 条件用例在专用入口中已另通过。浏览器读出真实 Worker 当前 RSS 及字节单位。真实双 Worker 各创建一个实体后，界面分别显示总数加一。持久移交后，源恢复到初始计数，目标达到初始值加二，Viewport 和 Cluster 权威身份按真实移交更新。日志 `/private/tmp/worldfabric-platform-current-rss-{darwin,nocgo,mesh-browser}.log`。

## V121 Profiler 历史窗口

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 与 Chromium，工作区 `3cb9204` 加 V121。`go test -race ./internal/studio -run 'Test(DiagnosticHistory|RetainedMetric|TelemetryShares)'` 通过，验证窗口参数、同源采样、筛选和输出上限。`make studio-mesh-e2e` 的首轮历史窗口用例通过，同套运行的实体总数用例在移交后实际记录 West 仍为六，East 仍为七，两侧样本持续更新。测试环境同时运行能跨边界的自主 NPC 巡逻。浏览器测试集群改为关闭额外巡逻，独立部署样例仍保留原默认行为。复跑九项通过，一项边界 Ghost 用例在 V119 专用入口通过。实际 Profiler 离开再进入后恢复同一 West/East Tick 样本。120 秒窗口保留原采样时刻，30 秒窗口将其排除。分布式移交的实体计数再度验收通过。日志 `/private/tmp/worldfabric-platform-profiler-history-{go,browser,browser-final}.log`。

## V122 Profiler 诊断闭环

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 和 Chromium，工作区 `3cb9204` 加 V122。`go test -race -short ./internal/studio` 通过。`make studio-worker-recovery-e2e` 先发现失联节点的角色标签退化为未知，恢复真实 Worker 身份后复跑通过。真实 West Worker 进程停止时，Profiler 仍展示 East 指标，对 West 显示缺失并提供节点入口。点击后 West 节点获得焦点并显示失联、East 仍就绪，继续打开 West 的事件并恢复原连接。短时浏览器采样的首轮等待与测量窗口同为五秒，复跑扩大验收等待并在测量期间实际移动实体。`make studio-build` 后运行 `WF_STUDIO_MESH_E2E=1 npm --prefix web/studio run e2e`，九项通过，一项边界 Ghost 用例走 V119 的分开入口。Chromium 核对实际 Tick lag 和跨 Cell 权威 RPC 速率排名、指标单位和来源，以及独立的浏览器帧回调、地图绘制耗时和 JavaScript 堆区域。累计验收包括 V117 至 V122。日志 `/private/tmp/worldfabric-platform-profiler-{recovery-browser,recovery-browser-final,final-mesh-browser,final-mesh-browser-retry,final-go}.log`。

V122 冻结工作树 `0a065afd96aca27e56c69a472bb85c65967e9c7f` 的 `make verify` 退出 0，真实分布式常规 844.775 秒、Race 861.180 秒，末尾 `go vet ./...` 通过。日志 `/private/tmp/worldfabric-platform-profiler-regression.log`。

## V123 Gateway 和 Coordinator 失联及恢复

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 和 Chromium，工作区 `3cb9204` 加 V123。`go test -race -short ./internal/studio -run '^TestDiagnosticGroup'` 通过，验证同 World/Space 的最后可证身份、另一 World/Space 的隔离、节点碰撞、新代际和来源换域。`make studio-worker-recovery-e2e` 退出 0，实际 Worker 恢复通过后，测试停止此前观测过的 Gateway 和 Coordinator。Chromium 同时显示两个依赖节点失联与最后采样，East 与 West 保持就绪。实际依赖重启后，两角色重新连接，原有稳定节点名对应不同进程代际。日志 `/private/tmp/worldfabric-platform-dependent-outage-{race,browser}.log`。

V118 冻结工作树 `7f3c9746abdd2030db06b2146dec9217a29036bc` 的 `make verify` 后续退出 0，实际分布式常规 755.650 秒、Race 731.246 秒，vet 通过。回归日志 `/private/tmp/worldfabric-platform-network-regression.log`。

## V124 嵌入式路由及构建版本

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 与 Chromium，工作区 `3cb9204` 加 V124。`go test -race -short ./management/... ./internal/gateway ./internal/studio` 退出 0，管理客户端接受旧 Worker、当前 Worker 权威路由、Mesh Gateway 和本地 Gateway，验证非法角色或模式组合不被接受。`make studio-mesh-e2e` 九项通过，Chromium 在实际 Gateway 与 Worker 条目显示各自的路由职责，并看到三种运行角色的构建版本。向实际 West 提交只由 East 管理的实体命令后，Runtime 回执证明 East 实际执行，Explorer 显示同一方向的真实 `command.forward` 确认。日志 `/private/tmp/worldfabric-platform-routing-{race,mesh-browser}.log`。

## V125 持久 World 创建

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 和 Chromium，工作区 `3cb9204` 加 V125。`go test -race -count=1 -v ./tests/distributed -run '^TestManagementWorldCreationUsesDurableTopologyReceipt$'` 通过。Coupled 和 Sticky 各自使用两个实际 Worker 竞争初始化同一新 World。两个模式各发布一条原生创建事件，Coupled 的实际拓扑键 revision 为 5，Sticky 为 9。重启各自胜出的 Worker 后，Management 记录新源代际，该 World 创建事件没有重发。`go test -race -short ./internal/authority ./internal/meshnode ./management/...` 通过，其中隔离事务测试覆盖已写入但应答未知的 Sticky 路径。`make studio-mesh-e2e` 九项通过，Chromium Event Timeline 显示原生 `world.created`、拓扑版本与已确认的 revision。日志 `/private/tmp/worldfabric-platform-world-lifecycle-{distributed,distributed-retry,go-race,browser}.log`，首个分布式启动前的测试类型编译错误已修正。

## V126 权威恢复与管理重连

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 和 Chromium，工作区 `3cb9204` 加 V126。`go test -race -short ./internal/studio ./internal/meshnode ./management/...` 通过，覆盖作用域隔离和新进程代际的重连身份。`make studio-worker-recovery-e2e` 退出 0。实际 West 重启后，Cluster Explorer 的首个持久权威重挂载时间与该代际原生 `worker.recovered` 的发生时间一致。两个真实依赖进程从失联回到连接后，Gateway 和 Coordinator 分别显示各自的 Management 重连时间与新代际。初始拓扑无恢复标记，Worker 的就绪仍采样其原生 Readiness。日志 `/private/tmp/worldfabric-platform-topology-recovery-{go,browser}.log`。

## V127 入口健康与 Cluster Explorer

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 和 Chromium，工作区 `3cb9204` 加 V127。`go test -race -short ./internal/profilemesh ./management/... ./cmd/gatewayd ./internal/studio` 通过。`go test -race -count=5 ./internal/profilemesh -run '^TestIngressHealthKeepsProbeBoundAndUsesOnlyConfiguredTargets$'` 五次通过，验证有限数量的实际 HTTP 请求、禁止跟随重定向、尾斜杠和缓存。`make studio-worker-recovery-e2e` 退出 0，停机时真实 Gateway 的入口健康显示一可达、共探测二，实际重启 West 后显示二可达。Worker 原生 Readiness 和 Gateway 的入口连通性分别呈现。`make studio-mesh-e2e` 九项通过。Chromium 从 East 节点触发带真实 Worker 范围的 WebSocket，并可选中对应权威实体打开 Inspector、查看 Worker 指标与来源事件。Gateway 节点的事件打开同一真实 Trace。累计 Cluster Explorer 证据覆盖 V67、V70、V72、V111、V122–V127。日志 `/private/tmp/worldfabric-platform-ingress-health-{go,targeted,browser}.log` 及 `/private/tmp/worldfabric-platform-complete-topology-browser.log`。

## V128 已确认的本地 Tick 移动

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 和 Chromium，工作区 `3cb9204` 加 V128。`go test -race -short ./internal/meshnode ./management/...` 退出 0。隔离事务回归使一批两行实际写入但隐藏应答，原生流没有发布该批次。后续新 Tick 的确认生成一条事件，报告一批两行。`make studio-mesh-e2e` 首轮发现 Timeline 只能按已出现的事件类型筛选。使类型列表包含已声明能力后复跑十项通过。真实 West 的两个同 Cell 实体触发浏览器读取原生事件，Management 中的确认批次与行数为一和二。`make studio-e2e` 十项通过，在真实本地世界中同时验证采样推导标记及原生事件。使用 `GOMAXPROCS=2 go test ./internal/meshnode -run '^$' -bench '^BenchmarkDurableLocalTick/movers=16$' -benchmem -benchtime=300ms -count=5`，对采集前、关闭、开启分别测量。启用复现通过 `WF_STUDIO_BENCH_MOTION_EVENTS=1`。各组原始日志和时间区间见[性能预算](performance-budget.md)。日志 `/private/tmp/worldfabric-platform-motion-native-{baseline,disabled,enabled,race,browser,browser-final}.log` 及 `/private/tmp/worldfabric-platform-native-origin-browser.log`。

V128 冻结工作树 `98b6556df035688908ac9ddcc79138e20b3b101c` 的全仓常规分布式包 841.351 秒，Race 分布式包 870.486 秒，两轮均通过。全仓命令及最后的 `go vet ./...` 见 `/private/tmp/worldfabric-platform-motion-regression.log`。

## V129 守卫 Tick 指令的持久生命周期

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1，工作区 `3cb9204` 加 V129。运行 `go test -race -count=3 -v ./tests/distributed -run '^TestNativeGuardedTickPublishesLifecycleAndReceipt$'`，退出 0。实际固定 Tick 的 Sticky 双 Worker 中，West 每轮两次接收同一指令，仅确认一次事务，第二次收到实际重放。另一个指令因 Component 条件不满足被拒绝。四类原生生命周期可按实际 CommandID 查询，来源和实体与发出的请求一致，Trace 可从 Management 读取。三轮回执 revision 为 9、收据状态版本为 2。首轮实际校验指出已确认状态前进至 3，修正后按收据的版本语义发布。配置预跑也补齐了实际引擎要求的 Marker Delta。

`go test -race -short ./internal/meshnode ./internal/authority ./management/...` 覆盖真正的内存事务确认、确认丢失和确认后投影失败。通过 exact operation 检查确认的数据仍可读取。事务应答未知时流中没有断言为已确认的命令事件。当前原生批量集成证据覆盖 Warm guarded Tick V1，其他布局保留逐项验证范围。日志 `/private/tmp/worldfabric-platform-guarded-command-{distributed-marker,distributed-receipt,final-go-inspection}.log`。

## V130 Production 权限边界与视口配额

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 和 Chromium，工作区 `3cb9204` 加 V130。首轮 Production 浏览器用例补齐了真实实例查询和 v1 几何字段。随后无共享节拍的基线在同一连接开六条真实视口流时，使另一个主体正常授权的同连接能力查询收到上游 HTTP 429。修正后运行 `make studio-production-e2e` 退出 0，重新生成证书后独立复跑五项 Chromium 用例也通过。每个实验启动三个本机独立 worldd、一个 Studio 和临时 CA。

同一认证主体的六条视口均接收真实有界初始 Snapshot，并分别继续收到三条 Delta。该主体的额外读取返回 HTTP 429。另一个主体对同一上游的两次读取返回 200，取样覆盖流持续运行时段。关闭一个 WebSocket 后原主体恢复读取。超出查询结果上限时返回 400。未授予控制的 Operator 直接调用场景、命令、校验、Chaos、Load、模拟 Replay 和管理控制均收到 403。Viewer 越权、未登记证书、另一个 Origin、错配实例或 World 及未配置的上游目标也被拒绝。独立 Python 客户端核对 Management 实例与凭据隔离。

`go test -race -short ./internal/studio ./internal/managementhttp ./scenario/sandbox ./cmd/studiod ./management/...` 退出 0。真实 TLS 测试对同 Origin 路径和另一隔离 TLS 监听各返回一次重定向，已认证原请求抵达配置端点，被指向端点的请求数保持为零。限流窗口重置测试及 Sandbox 服务器拒绝未知目标、进程参数和其他 Origin 子用例通过。`make studio-chaos-test` 退出 0，真实受管实验及进程退出回收回归通过。真实隔离控制复验可用 `make studio-production-control-e2e` 和 `make studio-production-clusters-e2e`。两项通过，分别在实际持久 Worker 验证授权取消、等值回执、跨重启审计与不变的权威，以及在两个真 etcd 集群验证作用域隔离。上述安全验证使用临时本机环境。后台节拍作用于一套 Studio 进程内的每个配置连接，使用相同上游凭据的多个进程仍共同受上游限额约束。

日志 `/private/tmp/worldfabric-platform-production-boundary-browser-retry.log`、`/private/tmp/worldfabric-platform-production-boundary-go.log` 和 `/private/tmp/worldfabric-platform-production-pacing-{browser,browser-recheck,go,control,clusters,sandbox}.log`。

## V131 守卫 Cold 与融合事件

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1，工作区 `3cb9204` 加 V131。启动专用本机 etcd 后，运行 `DWE_TEST_ETCD="$endpoint" go test -race -count=3 -v ./internal/meshnode -run '^TestNativeVelocityCohortsPublishExactReceipts$'`，退出 0。每轮使用独立命名空间。实际 Worker Tick 的 V2 宽页 Cold 布局产生 48 条已确认的原生指令事件。通过 Worker 执行结果与线性一致的独立回执检查逐条核对实体、命令 ID、状态版本、Epoch、Worker 和 revision。事件和回执来自同一三组不同的持久事务 revision。

`go test -race -count=4 -short ./internal/meshnode -run '^(TestVelocityCohortsFenceHotAndColdReceipts|TestFusedTickRetainsQueueOrderAndProjectionOwnership|TestStickyMotionTickVelocityPublishesOnlyConfirmedResults)$'` 退出 0。融合内存事务中，Warm 和 Cold 的原生版本分别与各自收据一致。已写入但隐藏融合事务应答时，两条真实收据可复查，原生流没有发布指令确认。融合事件尚无独立多进程集成证据。日志 `/private/tmp/worldfabric-platform-guarded-modes-{cold,fusion}.log`。

## V132 进程内 Profile 命令生命周期

2026-12-04，darwin arm64，Go 1.27.1 和 Chromium，工作区 `3cb9204` 加 V132。运行 `go test -race -short ./engine/profile ./engine/world ./management/... ./profiles/... ./recording ./scenario/standard ./internal/studio` 退出 0。实际嵌入式 World 和独立 HTTP Management 核对了普通输入与条件输入的接收、单次提交、回执重放和拒绝。来源、实例、目标和过滤后的原生事件顺序与实际 CommandID 一致。条件输入首次写入状态版本 2，来源变化后的旧输入重放沿用原回执，新 ID 明确拒绝。裸 Space 的能力列表未声明 Profile 命令来源。

`make studio-e2e` 的十项 Chromium 用例通过，真实 MMO 玩家操作的 Timeline 显示原生 `command.committed` 及 `in_process_receipt`。第一次定向复跑发现画布可见早于玩家视口数据就绪。等待真实玩家行再通过画布选择后，MMO 和固定 Tick 回放各复跑两次通过。观察事件位于原有固定容量环，启用时增加接收和回执的原生记录。

在同一宿主交错运行基线与变更后的两个独立 Go 测试二进制，各模式五个样本，每样本 300,000 次。启用采集前的中位数为 319.4 ns/op，变更后 445.1 ns/op。关闭采集两组分别为 239.4 和 253.9 ns/op，样本区间重叠。四组均为每次 310 字节、一次分配。统计函数与独立排序验证一致。完整区间见 [性能预算](performance-budget.md)。日志 `/private/tmp/worldfabric-platform-local-command-{final-go,browser,registered-browser,registered-browser-final,paired-before,paired-after}.log`。

隔离索引树 `0471ec844fad1a593f7f0287ab9c922897746c67` 的 `make verify` 退出 0。常规和 Race 分布式套件分别为 853.709 s 和 877.651 s，Go vet 完成。原始日志 `/private/tmp/worldfabric-platform-local-command-regression.log`。

## V133 Load Lab 正在运行的实验与历史

2026-12-04，darwin arm64，Go 1.27.1 与 Chromium，工作区 `3cb9204` 加 V133。`go test -race -count=2 -short ./internal/studio -run '^TestLoadLab'` 退出 0。实际 Load 进程内 Runtime 从两个观察客户端得到非零有效样本。实验仍在执行时，第二个请求收到 503。通过真实 HTTP 中断第一个实验后，状态写入结束时间与取消结果，历史报告保留已验证的 Runtime Only 与 Management Idle，两轮均可从同一服务重新获取执行槽。历史保留策略额外核对最早记录淘汰。`go test -race -short ./scenario/load ./internal/studio` 通过。

`npm --prefix web/studio run e2e -- --grep 'measures a real local Runtime'` 退出 0。Chromium 验收实际 Tick 和视口样本，完成五个对照阶段并下载 CSV，切换工作空间后重新打开历史报告。再启动并取消另一轮，确认历史显示 Cancelled，执行入口恢复，正在使用的 Playground 保持连接。独立生产 mTLS 浏览器套件五项通过，实际 Operator 直接调用新的 Load 状态与历史入口均被拒绝。报告历史限本次 Studio 进程最近 12 项。实时数据来自现有测试的已验证采样，每轮进度展示保留聚合计数。

日志 `/private/tmp/worldfabric-platform-load-progress-{go-initial,go,go-final,build,browser,production}.log`。

## V134 实际 AOI 游标与分级负载

2026-12-04，darwin arm64，Go 1.27.1 与 Chromium，工作区 `3cb9204` 加 V134。`go test -race -short -count=2 -v ./scenario/load ./internal/studio -run '^(TestLoad|TestStudioLoad)'` 退出 0。半径 8、32、64 的实际游标读取分别得到 1、10、32 个实体，与独立坐标枚举一致。真实阶段报告核对进入和更新，检查 Runtime 打开游标数在清理后归零。负向测试拒绝超出数量与半径上限。`go test -race -short ./scenario/load ./cmd/wfctl ./internal/studio` 完成范围内回归。

Chromium 打开真实 Load Lab，输入两个 Runtime AOI 游标与半径 24。实际 Runtime Only 行显示从真实游标中测量的读取及进入、更新和离开计数。报告的 Management 视口计量、CSV、历史和取消仍通过。复现 `npm --prefix web/studio run e2e -- --grep 'measures a real local Runtime'`。

真实本机 CLI 的 JSON 与另一次独立 CSV 运行验证千、一万、十万三个规模。各阶段使用相同种子和 AOI 配置。前两档使用正式 Studio 连接与 WebSocket 对照，十万实体对应的一万可见视口完成正式 Management 分页。三档 Management 实际完成视口样本均为 16，成功页数为 16、32、320。报告和独立页数计算一致。详见 [V134 性能预算](performance-budget.md#v134-分级观察者与-aoi)。原件目录由 `/private/tmp/worldfabric-platform-load-aoi-tiers.path` 和 `/private/tmp/worldfabric-platform-load-tiers.path` 指向。Go 与浏览器日志 `/private/tmp/worldfabric-platform-load-aoi-{go-initial,go,build,browser,full-browser}.log`。

## V135 规范拓扑的原生发布

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 与 Chromium，工作区 `3cb9204` 加 V135。执行 `make studio-build` 后，可通过以下命令复现聚焦验收。

```sh
WF_STUDIO_HANDOFF_BROWSER=1 go test -race -count=2 -timeout=4m -v ./management/local ./tests/distributed -run '^(TestLocalGeometryEventCountsSpatialAndAuthorityChangesSeparately|TestStagedGeometrySplitMergeSurvivesLostPublicationACK)$'
```

两轮退出 0。进程内 Coupled 与 Sticky 都有一个实体实际改变空间 Cell，权威改变数分别为 1 和 0，正式实体查询验证相同结果。同 ID 重放、同布局空操作和无效版本请求均无额外发布事件。

真实三 Worker 的两轮分裂各有一次原生事件，West 的事件、活动拓扑和持久回执共享 etcd revision 173，阶段累计重写 64 条记录。合并的实际回执落在 revision 205，最后应答遭受控代理丢弃，同时读取各来源可见 `capture_incomplete`，无第二条已确认发布事件。Chromium 两轮按正式变更 ID 读取实际本地来源事件与原始负载，且显示捕获缺口。首次浏览器运行还发现，合并撤出一个配置 Worker 后多 Worker 视口无法恢复。该问题由独立验收覆盖，当前证据只验证 Timeline、Management 与确定的发布信号。

相同的进程内 1,024 实体分裂微基准，禁用生命周期时变更前后各五轮的中位数为 231,855 和 233,315 ns/op，均 1,919 allocs/op。样本区间重叠，不能估计开启采集在持久 Mesh 上的成本。原始结果在 `/private/tmp/worldfabric-platform-geometry-event-{baseline,after,browser-recheck}.log`。

## V136 持久几何合并后的视口重同步

2026-12-04，darwin arm64，Go 1.27.1、etcd 3.7.1 和 Chromium，工作区 `3cb9204` 加 V136。原有代码在三 Worker 夹具确认合并后仍无法取得 Middle 的 Management Snapshot。该进程仍在线，其原活动 Cell 已被合并。加入对正式成员身份和当前拓扑的检查后，该节点返回版本 3、零投影与真实采集时间。分裂和合并的冻结阶段，仍在活动拓扑中的 West 继续返回不可用。

```sh
make studio-build
WF_STUDIO_HANDOFF_BROWSER=1 go test -race -count=3 -timeout=4m -v ./tests/distributed -run '^TestStagedGeometrySplitMergeSurvivesLostPublicationACK$'
go test -race -short ./internal/meshnode ./management/worker ./internal/studio
```

三轮真实三 Worker 和 Chromium 退出 0。浏览器从 Timeline 的采集缺口触发重同步，捕获实际 WebSocket 序列 1 的版本 3 Snapshot，并核对原迁移实体的权威已在 West。实体详情独立确认相同权威，实时连接恢复。测试代理在确认取消抵达存储后放行后续分裂尝试，显式验证没有活动分配和已分配但冻结的响应差异。原始日志在 `/private/tmp/worldfabric-platform-geometry-viewport-{baseline-recheck,final,packages}.log`。此次验证的剩余来源仍保持连接，失联节点属于独立恢复用例。

## V137 进程内计划与定时器的真实关联

2026-12-04，darwin arm64，Go 1.27.1 与 Chromium，工作区 `3cb9204` 加 V137。

```sh
go test -race -count=3 -v ./management/local -run '^TestLocalManagement(CorrelatesTimerAdmissionReplacementAndExecution|ReportsProfileCommandReceipts)$'
go test -race -short ./engine/... ./management/... ./internal/runtimeevents ./recording ./scenario/...
make studio-build studio-e2e
```

全部退出 0。通过独立 Management HTTP 三轮核对同一实体和 ID 的普通输入、调度和计划，各自使用独立回执。替换计划取消旧 TimerID，取消事件保留原 ID 和新计划关联。实际执行后规范组件证实新计划与独立定时器均写入，旧计划重放没有重建定时器。拒绝的截止时间没有进入队列。另一已入队定时器因实际版本不符在执行时产生 `timer.failed`，没有修改实体。原生采集没有报告缺口。

全量本地 Chromium 10 项通过。真实 SLG 行军由计划定时器推进。Timeline 从已触发的原生 Timer 跳到同一实体及运行时 CommandID 的计划提交。第一次直接运行 `make studio-e2e` 使用了旧前端产物，新增导航断言失败。按 `make studio-build studio-e2e` 重建后复验通过。启用及关闭采集的成本见 [性能预算](performance-budget.md#v137-进程内调度与执行)。日志 `/private/tmp/worldfabric-platform-timer-chain-{real-final,regression,browser-rebuilt}.log`。冻结树 `d9ad3b6d6f59db00692fc0fa3ce6ebe0005edaf0` 的 `make verify` 退出 0。真实分布式套件常规 878.645 秒、Race 888.663 秒，随后 Go vet 通过。原始日志 `/private/tmp/worldfabric-platform-timer-command-full-regression.log`。

## V138 持久融合 Tick 的真实事务

2026-12-04，darwin arm64，Go 1.27.1 与 etcd 3.7.1，工作区 `3cb9204` 加 V138。执行 `go test -race -count=3 -timeout=4m -v ./tests/distributed -run '^TestStudioReportsNativeFusedVelocityReceipts$'`。退出 0。

启动真实 Coordinator、两个持久 Worker 和独立 etcd，启用守卫 V2 与融合 Tick。East 将正式守卫输入发送给 West，同一轮提交已在移动及从静止启动的两个实体。三个已确认用例中，West 的融合计数各增加一次，两条正式回执共享修订 11，业务状态版本分别为 3 与 2。两个原生 `command.committed` 与实际回执的修订、状态版本和 Epoch 一致，包含真实 Trace 标识。

三轮独立应答丢失用例通过限定回执键的夹具在 etcd 确认事务后丢弃应答。两个客户端收到不可用，West 的融合未知计数增加一次。同修订的两条回执仍可从规范读入口读取。原生流返回采集缺口，两条命令都没有确认事件。两种情形再从 East 重放同一守卫请求，持久回执保持原样。原始日志 `/private/tmp/worldfabric-platform-fused-native-final.log`，本用例覆盖此明确配置的双 Worker。

## V139 Runtime 依赖边界与独立 Management

2026-12-04，darwin arm64，Go 1.27.1，工作区 `3cb9204` 加 V139。以下命令退出 0。

```sh
python3 tools/studio_architecture.py
make studio-test
go test -race -count=1 -timeout=4m -v ./cmd/wfctl ./tests/distributed -run '^TestWfctl(ReadsActualWorkerTopologyCommandReceiptAndTrace|ReadsRealManagementAndKeepsNativeCursorAcrossReconnect)$'
```

使用 `go list -deps` 审计实际编译图。Runtime 核心及守护进程均无 Studio、场景编排、录制和已审计的浏览器专用 Go 传输依赖。核心不依赖 Management。独立 Runtime 守护进程、Management 适配器、wfctl、Studio 及标准场景引用同一 Management v1 协议。以临时 Go overlay 给 Spatial 包注入现有 WebSocket 库的空白 import，检查器退出 1，并定位 Runtime 核心、守护进程与 Management 中的三条违规链。源文件不变。

在无 `web/studio/node_modules` 和 `web/studio/dist` 的冻结树 `d9ad3b6d6f59db00692fc0fa3ce6ebe0005edaf0`，直接执行 `go build -o <空目录>/ ./cmd/worldd ./cmd/gatewayd ./cmd/coordinatord ./cmd/wfctl`，四个实际可执行文件构建成功。真实双 Worker 用例中，独立 wfctl 无需 Studio 进程即可查询规范拓扑、实体、持久回执及 Trace，重启后的另一 Worker 仍返回相同回执标识。本地 HTTP 用例通过既有游标继续消费真实事件。原始证据 `/private/tmp/worldfabric-platform-architecture-{negative,standalone,studio-test}.log`。依赖审计覆盖列出的 Go 入口与已知浏览器传输，不替代 API 权限与消息契约测试。

## V140 单次采样的 Management 宽视口

2026-12-04，Apple M4、darwin arm64、Go 1.27.1，工作区 `3cb9204` 加 V140。以下命令退出 0。

```sh
go test -race -count=3 -v ./management/v1 ./management/local -run '^TestWideViewport'
go test -race -short ./engine/world ./management/... ./internal/managementhttp
GOMAXPROCS=2 go test ./management/local -run '^$' -bench '^BenchmarkWideViewport$' -benchmem -benchtime=25x -count=4
```

在真实进程内 World 创建 10,001 个实体。正式独立 HTTP 客户端收到同一个 Tick 的 10,000 项，逐项核对 ID、位置及权威归属。截断由 `next` 表达。常规视口保持原有工作预算，缩窄选择仍返回完整的 512 个实体。协议负向测试覆盖漏段、重复或越界实体、实例不匹配、版本不符和超长行。并发测试验证单监听器槽位，以及取消后恢复接收。

另在 100,000 个真实实体的同一世界内测量完整 10,000 项视口，四轮各执行和核对 25 次。每次核对返回集合的数量、完整性及总世界实体数。[基准与样本范围](performance-budget.md#v140-进程内-management-宽视口)。原始结果 `/private/tmp/worldfabric-platform-wide-viewport-{final,contract,benchmark}.log`。此增量覆盖 Management HTTP，浏览器和持久 Mesh 宽视口继续验收。

## V141 Chromium 宽视口和权威环复用

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V141。

```sh
go test -race -short ./management/v1 ./internal/studio ./scenario/load ./cmd/wfctl
make studio-browser-benchmark WF_STUDIO_BENCH_ENTITIES=100000 WF_STUDIO_BENCH_MOVERS=10000 \
  WF_STUDIO_BENCH_WIDE=1 WF_STUDIO_BENCH_LAYOUT=clustered
make studio-e2e
```

状态与浏览器命令均退出 0。本机正式二进制启动独立真实 Runtime 和 Studio，种子相同，世界总量 100,000，10,000 个活跃实体。三轮 Chromium 都通过真实 WebSocket 读取完整 10,000 项，五秒窗均观察到 20 条真实移动 Delta。实体表分页，绘制探针的峰值为 10,000 个实际可见实体。录像入口标明 1,024 项的作用域。派生事件过量用例核对了完整状态上行与移除，并显式报告被省略的样本事件数量。原生事件保留独立通道。

保留同负载的第一轮未复用权威环结果，再复用已描边纹理与 Sprite 池。前后均绘制实际 10,000 项。三轮后测的统计、有效传输字节及 JS 堆见 [性能预算](performance-budget.md#v141-十万世界中的万实体浏览器视口)。全量本地 Chromium 10 项通过。`make studio-production-e2e` 的独立 mTLS 客户端与五项生产 Chromium 回归通过，复核现有连接权限、World 隔离和观测槽位。原始日志和报告由 `/private/tmp/worldfabric-platform-wide-browser-{first,pooled,measured-1,measured-2,measured-3,normal}` 前缀定位。持久 Mesh 宽视口、大视口录制和长时浏览器资源稳定性继续单独验收。

## V142 Load Lab 双万实体消费者

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V142。

```sh
go test -race -short ./scenario/load ./internal/studio ./cmd/wfctl
go build -o /tmp/wfctl ./cmd/wfctl
for format in json csv; do
  /tmp/wfctl benchmark run -entities 100000 -visible 10000 -movers 10000 -layout clustered \
    -observers 32 -aoi-radius 64 -consumers 2 -duration-ms 2000 -interval-ms 250 -seed 9 \
    -studio-stream -format "$format" > "/tmp/wf-wide-load.$format"
done
make studio-build
WF_STUDIO_WIDE_LOAD_E2E=1 npm --prefix web/studio run e2e -- --grep 'complete wide viewport consumers'
```

全程使用五个独立同配置阶段、真实 Runtime 和分别绑定的 Management、Studio。JSON 与独立 CSV 两次运行均有 100,000 世界实体、10,000 可见活跃实体和 32 个 AOI 游标。每次共核对 320 个 Management 分页结果和两条完整宽视口 WebSocket 快照，随后核对 14 条 Delta。单个流验证来源、序列、全量 ID 与真实权威。两个宽视口上游捕获按连接串行，返回的编码与写 socket 不占用捕获槽。先启动场景再打开 Load Lab 的 Chromium 用例核对相同的真实五阶段报告，独立隔离了实验世界。最初直接导航在未加载场景时找不到工作空间，按正常入口复验。冻结树 `c7d37c7f83810230476e139779f7d8ed571c2ac8` 的 `make verify` 退出 0，真实分布式常规套件 884.590 秒，Race 883.048 秒，随后 Go vet 通过。完整日志 `/private/tmp/worldfabric-platform-wide-load-full-regression.log`。工作区保留 `/private/tmp/worldfabric-platform-load-wide-{final.json,final.csv,race.log,chromium-final.log}`。测量范围和原始统计见 [性能预算](performance-budget.md#v142-双消费者宽视口对照)。

## V143 宽视口紧凑移动 Delta

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V143。

```sh
go test -race -count=3 ./internal/studio -run '^Test(LiveWideViewportNegotiatesMotionEncoding|StreamAdmissionAndMutationAuthorization)$'
go test -race -short ./management/v1 ./internal/studio ./scenario/load ./recording
make studio-build studio-e2e
make studio-browser-benchmark WF_STUDIO_BENCH_ENTITIES=100000 WF_STUDIO_BENCH_MOVERS=10000 \
  WF_STUDIO_BENCH_WIDE=1 WF_STUDIO_BENCH_LAYOUT=clustered
WF_STUDIO_WIDE_LOAD_E2E=1 npm --prefix web/studio run e2e -- --grep 'complete wide viewport consumers'
```

退出 0。真实 Runtime 与独立 Management 的两种协议请求分别返回完整更新和仅移动投影。负向测试验证无宽视口、错误或重复参数被拒绝。序列化测试核对超过 JavaScript 安全整数上限的 ID，重建状态与完整投影一致。速度、Cell、Epoch 等变化保持完整更新，派生事件完全相同。标准录制对含移动专用字段的归档拒绝导入。

三轮真实 Chromium 均核对 10,000 可见实体，分别通过 210,000、200,000 和 200,000 条已协商的移动更新，接收的快照沿用完整实体。常规本地 Chromium 10 项及独立宽视口 Load Lab 浏览器用例通过。CLI 核对 320 个 Management 分页、2 个完整宽视口快照、14 条 Delta，双消费者应用负载 9,597,305 B/s。原始日志前缀 `/private/tmp/worldfabric-platform-wide-compact-`。统计口径见 [性能预算](performance-budget.md#v143-同负载的移动-delta-负载对照)。

## V144 Sticky 几何提交与未知应答

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V144。

```sh
go test -race -count=3 -timeout=4m -v ./tests/distributed -run '^TestNativeStickyBoundaryKeepsAuthorityAndRefreshesSpatialRouting$'
go test -race -short ./internal/authority ./internal/meshnode ./internal/runtimeevents ./management/...
WF_STUDIO_HANDOFF_BROWSER=1 go test -race -count=2 -timeout=4m -v ./tests/distributed -run '^TestStagedGeometrySplitMergeSurvivesLostPublicationACK$'
```

退出 0。真实 Sticky 边界在双 Worker 各次运行均由 etcd 修订 12 原子提交配置和回执。来自 East 的原生几何事件携带对应版本及修订，准确报告零权威重分配与零权威记录重写。世界中实际发生空间归属变化，仍保持原实体、原权威节点、Epoch、组件及持久定时器。事件未给出未统计的受影响实体数。另一 Worker 重放同一回执。

同一试验里实际恢复边界的 etcd 修订 15 已落盘但确认应答被受控测试代理丢弃。客户端读取同一持久结果，且事件游标报告 `capture_incomplete`，无该操作的确认事件。并复验两轮真实三 Worker 暂存 Coupled 分裂与合并；同源 Chromium Timeline 浏览原生分裂事件，从缺口恢复至新拓扑。原始日志由 `/private/tmp/worldfabric-platform-sticky-geometry-{native-final,race,coupled-regression}.log` 定位。

## V145 原生事件和 Trace 同负载对照

2026-12-04，Apple M4、Darwin 25.5.0、arm64、Go 1.27.1、etcd 3.7.1，工作区 `3cb9204` 加 V145。

```sh
for trial in 1 2; do
  for mode in off events events-and-traces; do
    python3 tools/capacity.py --output "/tmp/wf-collection-$mode-$trial" --workers 2 \
      --scenarios mmo --entities 1000 --observers 4 --movers 16 --samples 12 --round-interval 750ms \
      --studio-observation management-idle --studio-collection "$mode" \
      --process-sample-ms 1000 --tick-sample-ms 250 --timeout 55
  done
done
python3 -m unittest discover -s tools -p 'capacity*_test.py'
go test -race -short ./cmd/worldd ./internal/managementhttp ./management/...
go test -race ./internal/managementhttp -run '^TestProductionWorlddServesActualRuntimeThroughWfctl$'
```

六轮同配置实验与测试退出 0。各实验真实运行双 Worker 和 etcd。每轮创建 1,000 个实体，12 轮命令与 AOI 各自完整，无丢弃或错误。关闭采集组的两个已启动的 Management 监听均在实际事件请求返回 501。启用事件的四轮实测各 Worker 的结果含 64 个原生提交样本。Trace 两轮中每个 Worker 均通过真实命令事件的 TraceID 取回 6 个保留 Span。采集能力和样本只在负载结束后查询。进程内独立 worldd 两种配置也通过实际实体检查和事件能力验证，已有真实 mTLS 测试通过。

首次 250 ms 调度的关闭组，有 3 个运行轮次超过窗口，失败记录保留于 `/private/tmp/worldfabric-studio-collection.oBbhLN/off/mmo-2`；六轮以单独的 750 ms 工作负载验收，使用同一调度判定。原始结果目录由 `/private/tmp/worldfabric-platform-collection-paced.path` 指向。报告口径见 [V145 性能结果](performance-budget.md#v145-持久-worker-采集成本)。

## V146 千可见实体录制对照

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、Chromium 159.0.8154.6。工作区 `3cb9204` 加 V146。构建后使用同一真实负载夹具运行 10,000 世界实体、1,000 移动且可见实体。Playwright 测量同一个 Replay 页面在停止与活跃录制情况下的浏览器开销。

```sh
make studio-build
for mode in off on saturation; do
  WF_STUDIO_BROWSER_BENCHMARK=1 WF_STUDIO_BENCH_ENTITIES=10000 WF_STUDIO_BENCH_MOVERS=1000 \
    WF_STUDIO_BENCH_EXPANDED=1 WF_STUDIO_BENCH_RECORDING="$mode" \
    WF_STUDIO_BROWSER_REPORT="/tmp/wf-recording-$mode.json" npm --prefix web/studio run e2e
done
web/studio/.build/wfctl recordings inspect -file /tmp/wf-recording-on.json.recording.json
web/studio/.build/wfctl recordings inspect -file /tmp/wf-recording-saturation.json.recording.json
```

各次实验退出 0。录制关闭和开启各三轮，第二轮先开启录制以交换执行顺序。各三秒活跃窗口均核对 12 条移动 Delta。三份录制分别由 Node SHA-256 和独立 wfctl 校验。每份保留一个 1,000 实体快照、12 条 Delta 与 4 个指标样本。五秒实验在录制达到存储上限时自动停止，地图仍收到 20 条移动 Delta，导出保留一个快照、17 条 Delta 和 5 个指标样本，wfctl 校验通过。首个五秒活跃测量因录制提前正常停止记录为测试失败，保留 `/private/tmp/worldfabric-platform-recording-measured-on-1.log`。正式对照没有修改录制边界和 Runtime 负载。原始报告由 `/private/tmp/worldfabric-platform-recording-{active-*,inspect-*,saturation*}` 定位。

## V147 真实生产角色权限矩阵

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V147。

```sh
go test -race -count=2 -timeout=4m ./tests/distributed -run '^TestProductionManagementCancelsDurableTopologyBeforeAuthorityChanges$' -v
make studio-production-e2e
WF_STUDIO_PRODUCTION_CONTROL=1 go test -race -count=1 -timeout=4m ./tests/distributed \
  -run '^TestProductionManagementCancelsDurableTopologyBeforeAuthorityChanges$' -v
```

全部退出 0。真实持久集群中五类角色使用独立凭据，核对实体读取、诊断及已提交命令的 Trace。允许读取的 Trace 含真实 Span。直接伪造角色请求头未提升权限。Viewer、Developer、Tester 和无动作授权的 Administrator 均不能取消同一实际暂存计划，正式 Operator 则经 wfctl 成功。拥有显式授权的 Administrator 可读取同一持久取消回执。测试同时保留目标实例及确认拒绝、审计、拓扑与权威一致性、重启重试及默认只读断言。

生产 Chromium 套件的六项用例通过，独立证书验证 Tester 与无显式授权的 Administrator 的 API 权限，禁止调用其他连接、场景实验和控制。另一个真实持久集群的生产控制浏览器验证 Operator 完成实际取消并留下重启后可读的审计。测试只使用隔离资源。原始日志在 `/private/tmp/worldfabric-platform-production-role-{matrix,browser,control-browser}.log`。

## V148 Sticky 权威卸载

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V148。

```sh
go test -race -count=2 -timeout=4m -v ./tests/distributed -run '^TestNativeStickyAuthorityOffloadPreservesGeometryAndTimers$'
make studio-build
WF_STUDIO_HANDOFF_BROWSER=1 go test -race -count=2 -timeout=4m -v ./tests/distributed \
  -run '^TestNativeStickyAuthorityOffloadPreservesGeometryAndTimers$'
go test -race -short ./internal/authority ./internal/meshnode ./internal/runtimeevents ./management/...
```

全部退出 0。两个真实持久 Worker 的权威卸载不改变实体位置、业务组件和定时器。真实成功卸载的七个规范阶段按各事务的已确认修订递增，终态修订 16 与实际持久回执相同，其 Trace 从源 Worker 取得 40 个保留 Span。丢失客户端已收到的成功响应后，重试只读回相同终态。拒绝真实 Ready 的尝试在修订 28 中止，含失败事件与 36 个保留 Span，无目标激活。原生事件仍保留已存在的 MigrationID 和 CorrelationID。两轮真实 Chromium 从 Timeline 核对权威卸载标记，跳到原实体和 Trace。Inspector 独立显示实际空间在 West，权威在 East。原始日志由 `/private/tmp/worldfabric-platform-offload-native{,-build,-browser,-race}.log` 定位。

## V149 独立诊断报告和来源完整性

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1，工作区 `3cb9204` 加 V149。

```sh
go test -race -count=2 -timeout=4m -v ./cmd/wfctl ./tests/distributed \
  -run '^Test(WfctlReadsActualWorkerTopologyCommandReceiptAndTrace|WfctlReadsRealManagementAndKeepsNativeCursorAcrossReconnect|DiagnosticReportMarksFreshnessAndRejectsForeignMetricSamples|ProductionManagementCancelsDurableTopologyBeforeAuthorityChanges)$'
go test -race -short ./cmd/wfctl ./management/... ./internal/{studio,managementhttp}
```

退出 0。不启动 Studio 的测试使用真实进程内 World、两个持久 Worker、Gateway、Coordinator 和 etcd。独立 CLI 在两个 Worker 各取得实际 36 项指标、节点拓扑与规范 etcd 成员清单；Gateway 和 Coordinator 分别返回 16 和 18 项指标及各自拓扑，存储段明确为 unsupported。进程内报告验证原指标来源、实例和时间，保留无拓扑及存储能力的实际语义。现有裸指标数组、事件游标、分布式命令回执及 Trace 回归通过。

第一次核对发现本地 World 和进程指标未写实例标识，且诊断能力过滤用了不一致的拓扑查询名称。修复正式生产者和能力名称后复验。真实 Viewer 的 mTLS 能力声明和直接拓扑请求均核对。独立的固定时钟契约用例校验缺失、陈旧、服务端时钟领先及异实例指标，不合规指标不进入报告样本。原始日志 `/private/tmp/worldfabric-platform-diagnostic-report-{verified,race}.log`。

V149 冻结树 `7bd4d97aa3c569166b4fb75275bf77801f0c37ee` 的 `make verify` 退出 0。真实分布式普通和 Race 分别耗时 883.285 和 927.586 秒，随后 Go vet 退出 0。原始日志 `/private/tmp/worldfabric-platform-diagnostic-full-regression.log`。

## V150 持久 Worker 独立宽视口

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1，工作区 `3cb9204` 加 V150。

```sh
go test -race -short ./internal/meshnode ./management/...
go test -race -count=2 -timeout=4m -v ./management/v1 ./tests/distributed \
  -run '^Test(PersistentWorkerProvidesOneWideProjectionSample|WideManifestSeparatesLogicalTicksAndWorkerPublication)$'
```

退出 0。初次与后续两轮均启动两个真实固定布局 Sticky Worker 及独立 etcd。使用 Runtime 的批量种子入口持久化 10,001 个实际实体，等待正式发布确认，再从独立 Management NDJSON 读取同一个 Worker 的一万条投影。三个实际来源序列为 65、61、57。逐项核对实体标识、位置、空间 Cell、权威与 Epoch，声明在第 10,001 个实体前截断。标准查询在同一高密度范围保留原预算，缩小范围可用。契约用例拒绝同时带逻辑 Tick 和投影序列，接受有序列契约的空投影。跨 Worker 聚合宽视口仍在单独验收。证据 `/private/tmp/worldfabric-platform-worker-wide-{integrated,race,repeat}.log`。

## V151 双 Worker 聚合宽视口与重同步

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V151。

```sh
go test -race -short ./internal/studio ./management/v1
go test -race -count=1 -timeout=4m -v ./tests/distributed \
  -run '^TestClusterStudioStreamsWideProjectionAcrossWorkersAndRecovers$'
make studio-build
WF_STUDIO_HANDOFF_BROWSER=1 go test -race -count=2 -timeout=4m -v ./tests/distributed \
  -run '^TestClusterStudioStreamsWideProjectionAcrossWorkersAndRecovers$'
WF_STUDIO_MULTI_CLUSTER_BROWSER=1 go test -race -count=2 -timeout=4m -v ./tests/distributed \
  -run '^TestProductionStudioSeparatesTwoDurableClusters$'
```

以上退出 0。两个真实持久 Worker 从实际投影聚合 10,001 个实体，按 ID 核对 10,000 个唯一结果与截断标记。结果未携带全局 Tick、投影序列或总量；单独选择 East 返回真实的 5,000 项、总量与投影序列。两轮 Chromium 核对完整 WebSocket 快照，地图与东侧实体 Inspector 均可用。停止 East 后收到明确的不可用帧；替换进程原样恢复已持久的投影，三次完整读取耗时 18.883、17.868、21.405 秒。初次运行达到原测试夹具的 12 秒等待上限。复验以真实完整结果为结束条件并记录耗时。该值是本地夹具的恢复实验结果。

另两次实际 Production mTLS 集群测试为各自两 Worker 取得宽视口，核对独立存储中的同名 World 和相同 EntityID，并在握手前拒绝错配实例，返回 HTTP 404。两轮已配置的真实 Chromium 切换通过。原始日志 `/private/tmp/worldfabric-platform-cluster-wide-{race,recovery,build,browser}.log` 和 `/private/tmp/worldfabric-platform-secure-cluster-wide-final.log`。

## V152 独立 wfctl 进程换代、取消和超时

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1，工作区 `3cb9204` 加 V152。

```sh
go test -race -count=2 -timeout=4m -v ./tests/distributed \
  -run '^TestWfctlReadsActualWorkerTopologyCommandReceiptAndTrace$'
```

两轮退出 0。独立构建并运行 `wfctl`，持续订阅同一个实际持久 East Worker。原进程被停止并由同一持久存储重启，CLI 使用已消费游标续读，报告 `generation_changed`，来源 Worker 保持不变。中断命令收到 SIGINT 后退出 130，标准错误为 `context canceled`。两个 750 ms 超时用例各输出三条可完整解码的 NDJSON 页，随后退出 1，标准错误为 `context deadline exceeded`。持久回执和其业务事件身份仍可在真实新进程读取。正式 mTLS 授权管理已由 V44 和 V147 覆盖，CLI 的场景、基准和报告执行证据见 V37、V83、V104、V142、V149。托管 CI 制品上传单独跟踪。原始日志 `/private/tmp/worldfabric-platform-wfctl-watch-process.log`。

## V153 持久宽视口的应用与 TCP 负载

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、etcd 3.7.1，工作区 `3cb9204` 加 V153。真实持久 Worker、etcd 和独立 Studio 按固定 500 ms 时隙运行。复现使用 [性能预算的分档命令](performance-budget.md#v153-持久-mesh-宽视口和-tcp-应用负载)。

持久 10,000 实体场景的完整与紧凑宽视口均退出 0，每次完成 384 个真实输入。两消费者均保持 2,431 个实际可见实体。紧凑连接各验证 23 条实际变更 Delta 和 138 项移动。五种 10,000 实体模式记录了三次时隙失败，Runtime Only、Management Idle、Studio Idle 分别有 4、7、1 轮超时。100,000 实体的双 Worker 和四 Worker 实验均完成实体创建、12 轮与 384 个真实输入，两条连接各观察到 9,577 个实体且无截断。两个运行均因全部 12 轮超过同一时隙而退出 1，并保留单独的有效 WebSocket 报告。

探针在每条连接验证作用域、帧序号、实体标识及实际矩形覆盖，只有协商成功才处理紧凑移动。网络计数取自该消费者实际 socket，另保留各帧解码前的应用字节。124 项现有 Python 测试以及独立 Go vet 通过。补齐十万实体 Runtime Only 对照后，双及四 Worker 同样有 12/12 轮超过 500 ms，输入轮次 P95 分别为 7,052.854 和 3,801.197 ms。原始报告 `/private/tmp/worldfabric-v153-{paired-10k-*,wide-10k,wide-100k-*,runtime-only-100k-*}`。

## V154 Gateway 玩家投影开启与关闭

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V154。

```sh
go test -race -short ./internal/gateway ./management/gateway ./internal/studio
go test -race -count=2 -timeout=4m -v ./tests/distributed -run '^TestGatewayProducesNativeAuthorizedAOIEvents$'
make studio-build
WF_STUDIO_MESH_E2E=1 npm --prefix web/studio run e2e -- --grep 'renders and exports acknowledged migration events from real Workers'
```

以上退出 0。独立 Gateway 和双持久 Worker 验证实际第一帧创建、重复观察不创建、协议重同步、显式玩家离场以及真实空闲回收。空闲回收通过 Worker 的正式精确查询核对已确认的实体清理。未建立观察的会话可以作为别人的 AOI 目标，但没有自己的创建或关闭事件，首次用例据此修正了类型筛选。创建与关闭共享同一诊断引用，无原会话凭据。Trace 验证实际投影、Gateway 请求、Worker 读取及已提交命令。Chromium 核对 Timeline 的原生创建和关闭，保留同一观察者引用。原始证据 `/private/tmp/worldfabric-v154-gateway-observer-{units,mesh-final,build,browser}.log`。

## V155 Worker 正常退出原生事件

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1，工作区 `3cb9204` 加 V155。

```sh
go test -race -count=3 -timeout=4m -v ./tests/distributed -run '^TestWorkerNativeEventWatchSeesActualGracefulStop$'
```

三轮退出 0。持久 Worker 的独立 Management 客户端订阅真实 `worker.started`，随后对夹具启动的 Worker 发出 SIGTERM。原订阅接到同一代际的 `worker.stopped`，`reason=shutdown`，两条事件序列均分别为 1 和 2，实际进程退出 0。突发进程终止仍依赖其他进程观测的成员丢失和新代际，已由 V12、V59 与 V61 的对应场景验收。原始证据 `/private/tmp/worldfabric-v155-worker-lifecycle-signal.log`。

## V157 Management 契约回归与双向兼容

2026-12-04，darwin arm64，Go 1.27.1，工作区 `3cb9204` 加 V157。

```sh
go test -race -count=1 -timeout=5m -v ./management/... ./internal/managementhttp ./cmd/wfctl
go build -o NEW_BEACON ./examples/beacon_profile
go build -o NEW_WFCTL ./cmd/wfctl
python3 tools/studio-management-compatibility.py \
  --old-runtime OLD_BEACON --old-wfctl OLD_WFCTL --new-runtime NEW_BEACON --new-wfctl NEW_WFCTL
```

全部退出 0。旧端点和旧 CLI 来自 V89 冻结树 `5595d350157101fe06d17e4f77a234789d813137`，新版使用当前源码重编。交叉验证均从实际实体 1 取得六条 `local` 原生记录，保持原有 v1 路径和版本头兼容规则。当前工具包通过包括实际独立 mTLS worldd 在内的鉴权和版本契约。扩展的序列化单测要求事件、实体、逻辑 Tick、持久投影、紧凑移动、帧游标、回执和存储成员标识的最大整数以原样十进制字符串传输。兼容策略保留 v1，当前无公告弃用入口。原始结果 `/private/tmp/worldfabric-v157-compat-{report.json,contracts.log}`。

## V156 持久双 Worker 持续观察

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、etcd 3.7.1，基于 V153 的真实持久双 Worker，连接独立 Studio。复用 V153 命令并使用 `--entities 1000 --samples 112 --round-interval 4s --timeout 540`。退出 0，报告 112 轮完成，零中断、遗漏及超时轮次，共 3,584 次实际输入，两条宽视口各接收 1 条基线及 1,776 条实际更新 Delta，各 10,922 项紧凑移动更新。两个连接均无截断，报告有实际 socket 字节。两个 Worker 分别采集 1,738 项 cadence 样本，成功 8,848 次和 8,845 次 Tick，失败为零。进程资源 426 个有效采样，从工作窗开始 444.194 秒覆盖至结束。 [进程内存实测](performance-budget.md#v156-持久双-worker-持续资源采样)

同一场景未主动重连，重连及针对连接和浏览器资源的清理由 V53 与 V151 分别验证。Worker 的采样前后 Go 堆与 Goroutine 包含创建及建立网络连接，长期稳定不能仅凭首末差判定。原始证据 `/private/tmp/worldfabric-v156-stability-wide/mmo-2`。

## V158 正式 Management 授权权威迁移

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1，工作区 `3cb9204` 加 V158。

```sh
go test -race -short ./management/... ./internal/managementhttp ./cmd/worldd ./cmd/wfctl
go test -race -count=2 -timeout=4m -v ./internal/managementhttp ./tests/distributed \
  -run '^Test(ProductionManagementExecutesScopedStickyAuthorityOffload|ProductionManagementCancelsDurableTopologyBeforeAuthorityChanges|ProductionWorlddServesActualRuntimeThroughWfctl)$'
```

以上退出 0。两轮隔离生产配置实际启动双 Worker、独立 etcd 与 mTLS。授予操作的 Operator 通过独立 wfctl 提交显式 Sticky 权威迁移，得到规范提交修订 14。实体保留 West 物理 Cell，权威和 Epoch 更新到 East，旧 Worker 写入受围栏拒绝。CLI 对目标 Ready 被拒绝的真实第二个迁移输出持久中止收据和退出 1，修订 20。重放保留原持久收据，在相同迁移 ID 下改变目标或用新迁移 ID 携带旧 Epoch 返回 409。

仅取消拓扑的角色、Viewer 和无该动作授权的 Administrator 无法提交迁移。单项授权不允许该 Operator 取消拓扑；实例和目的确认不匹配直接拒绝。重新以默认只读启动后，带有效认证和旧授权的请求仍返回 501。审计记录实际主体、实例、作用域、目标、预期 Epoch、返回状态和规范结局，检查凭据未进入记录。已有非 Sticky 拓扑取消与认证回归均通过。Studio 写入联动仍在下一阶段。原始日志 `/private/tmp/worldfabric-v158-offload-{contracts,production-audit}.log`。

## V159 Studio 生产权威迁移与审计

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V159。

```sh
go test -race -short ./internal/studio ./management/...
make studio-build
make studio-production-control-e2e
WF_STUDIO_OFFLOAD_BROWSER=1 WF_STUDIO_PRODUCTION_CONTROL=1 go test -race -count=2 -timeout=5m -v ./tests/distributed \
  -run '^Test(ProductionManagementExecutesScopedStickyAuthorityOffload|ProductionManagementCancelsDurableTopologyBeforeAuthorityChanges)$'
```

全部退出 0。两轮真实 Production Studio 使用独立读取和写入凭据、不同浏览器 mTLS 身份及实际持久 Sticky Worker。仅拥有拓扑取消连接授权的浏览器角色不能看到权威迁移，并在直接提交时被服务端拒绝。获得独立迁移动作授权的 Operator 先读取真实实体的 West 空间及权威位置，按已发现的 East 目标和当前 Epoch 输入逐项确认。浏览器收到真实提交回执，进入原生 MigrationID Timeline，核对 COMMITTED 阶段。独立 Management 验证已确认的 East 权威、新 Epoch 和保持的 West 空间归属。实际持久 Studio 审计保存目标及规范结果，重启后相同 EventID 和 revision 仍可读取，无上游凭据。原有非 Sticky 取消和审计故障回归通过。日志 `/private/tmp/worldfabric-v159-studio-offload-{backend,build-final,browser,make}.log`。

## V160 四 Worker 十万实体紧凑持久写入复验

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、etcd 3.7.1，工作区 `3cb9204` 加 V159。实际四 Worker、三 etcd 投票成员、原 500 ms 固定输入时隙及隔离两组保留在 [性能预算](performance-budget.md#v160-四-worker-十万实体紧凑持久写入复验)。两组均有 384 次输入尝试和 12 轮完成，均因 12 轮超出固定时隙退出 1。双 Studio 消费者分别完整收到 9,577 个峰值可见实体以及 61 条有实际变化的 Delta。保留失败门槛，当前单轮数据未用于归因。原始报告 `/private/tmp/worldfabric-v160-v2-100k-{runtime-only,studio-live}/mmo-4`。

## V161 项目套件端到端执行

2026-12-04，darwin arm64、Go 1.27.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V161。

```sh
catalog=scenario/standard/testdata/project-catalog.json
go test -race -count=2 -timeout=3m -v ./scenario/standard -run '^TestProjectCatalog'
go test -race -short ./scenario/... ./internal/studio ./cmd/studiod ./cmd/wfctl
go run ./cmd/wfctl tests list -catalog "$catalog"
go run ./cmd/wfctl tests run -catalog "$catalog" -suite project-authority-regressions -junit /tmp/project-suite.xml
go run ./cmd/studiod -scenario-catalog "$catalog" -verify-suite project-authority-regressions
make studio-build
npm --prefix web/studio run e2e -- --grep 'project suite with the built-in'
go build -o /tmp/wfctl-suite ./cmd/wfctl
/tmp/wfctl-suite tests run -catalog "$catalog" -suite project-diagnostic-outcomes -junit /tmp/project-diagnostics.xml
```

成功套件的 wfctl、无浏览器 Studio、Chromium 和 Go 复验均退出 0。项目 MMO 跨 Cell 和内置 SLG Sticky 按声明顺序在两个实际实例验证了各自权威条件及清理。CLI JUnit 解析得到 21 项、零失败。混合套件按顺序产生 Failed、Blocked、Passed，独立 wfctl 退出 1 并完整写出 JSON 与 JUnit。未知用例和内置套件 ID 冲突在装载时拒绝。原始结果 `/private/tmp/worldfabric-v161-project-suite-*`。

## V162 种子、初始状态与真实 Profile 配置

2026-12-04，darwin arm64、Go 1.27.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V162。

```sh
catalog=scenario/standard/testdata/project-catalog.json
go test -race -count=2 -timeout=3m -v ./scenario/standard -run '^TestProjectCatalog'
go test -race -short ./scenario/... ./internal/studio ./cmd/studiod ./cmd/wfctl
make studio-build
npm --prefix web/studio run e2e -- --grep 'configured project scenario|project suite with the built-in'
go run ./cmd/wfctl scenarios run -catalog "$catalog" -id project-east-crossing
go run ./cmd/studiod -verify-scenario project-east-crossing -scenario-catalog "$catalog"
```

以上均退出 0。两轮 Go Race 各创建不同真实实例并核对同一最大 uint64 种子重复产生相同出生位置，替换种子后 Runtime 实际坐标不同。AOI 半径 2 时只返回玩家本身，半径 32 时返回额外实体。SLG 的实际行军路线以已读取的航点及时间核对配置的速率 13。100 ms 的场景预算使静止等待提前终止并成功清理。wfctl 和无浏览器 Studio 分别验证真实出生位置 `(-9, 2.794921875)` 和同一精确十进制种子，坐标用十进制与分数独立复核。Chromium 验证场景说明、Runtime 测量证据、实际跨 Cell 及项目套件。原始报告 `/private/tmp/worldfabric-v162-project-setup-*`。

## V163 分布式故障恢复整体验收

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V162。

```sh
go test -race -json -count=1 -timeout=12m ./tests/distributed \
  -run '^(TestAutomaticStandbyPromotesAfterWorkerKill|TestAutomaticStandbyFencesTheOriginalPausedProcess|TestNativeStickyStandbyTakesOverRemotePositionAndSLGTimer|TestStudioObservesRealStorageEndpointOutageAndRecovery|TestStudioObservesRejectedActivationAndTargetRecovery|TestStudioReportsFailedReadyAndDurableCommandRetry|TestClusterStudioStreamsWideProjectionAcrossWorkersAndRecovers|TestNativeStickyMotionPageStandbyRecoversLatestPageAndGatewaySessions)$'
make studio-worker-recovery-e2e
```

Go 命令退出 0，按顶层测试结果核对八项通过。真实进程终止后的 Standby 接管、恢复旧进程后的 Epoch 围栏、跨节点 Sticky 位置与 SLG 持久定时器、两代紧凑页当前实现、Gateway 会话恢复、etcd 暂停、Ready 失败重试、失败激活与恢复，以及双 Worker 宽视口重建均通过。未提供 Standby 功能之前的历史二进制，可选兼容子用例按原契约跳过，当前两种格式与 V2 到 V1 Standby 检查通过。Chromium 实际停止并重启 Worker，校验换代、重建视口及后续实际移动，退出 0。原始报告 `/private/tmp/worldfabric-v163-distributed-recovery-acceptance.jsonl` 和 `/private/tmp/worldfabric-v163-worker-recovery-browser.log`。

## V164 场景资源前置条件及共享运行预算

2026-12-04，darwin arm64、Go 1.27.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V164。

```sh
catalog=scenario/standard/testdata/project-catalog.json
go test -race -count=2 -timeout=3m -v ./scenario/standard -run '^TestProjectCatalog'
go test -race -short ./scenario/... ./internal/studio ./cmd/studiod ./cmd/wfctl
make studio-build
npm --prefix web/studio run e2e -- --grep 'isolated Runtime lacks required resources|project deadline for a real crossing'
go build -o /tmp/wfctl-resource ./cmd/wfctl
go build -o /tmp/studiod-resource ./cmd/studiod
/tmp/wfctl-resource scenarios run -catalog "$catalog" -id project-slow-east-crossing
/tmp/studiod-resource -scenario-catalog "$catalog" -verify-scenario project-slow-east-crossing
/tmp/wfctl-resource scenarios run -catalog "$catalog" -id project-required-resources-unavailable -junit /tmp/project-resources.xml
```

成功及构建步骤均退出 0。Go 两轮核对实际 Management 返回一个 Space、两个 Cell 和六个实体。需要七个实体时报告 Blocked，执行到资源校验后直接完成清理。CLI 同一失败条件退出 1，JSON 保留实际数量，JUnit 一项跳过，零失败。项目慢速场景在 Chromium、独立 CLI 和无浏览器 Studio 均跨过旧六秒时限，并通过实际权威 Epoch 增长的断言。CLI 等待阶段 7.231137 秒，无浏览器 Studio 7.232120 秒，由时间差和十进制时间戳独立复核。原始结果 `/private/tmp/worldfabric-v164-project-*`。

## V165 原生 Timer 围栏拒绝及 Trace

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V165。

```sh
go test -race -short ./internal/meshnode ./management/...
go test -race -count=1 -timeout=6m -v ./tests/distributed \
  -run '^TestNativeStickyMotionPages(MarkerDelta)?CrossRecoverAndOffload$'
make studio-build
WF_STUDIO_HANDOFF_BROWSER=1 go test -race -count=1 -timeout=5m -v ./tests/distributed \
  -run '^TestNativeStickyMotionPagesMarkerDeltaCrossRecoverAndOffload$'
```

均退出 0。真实 West 重启并完成向 East 的权威卸载后，原 West 代发的调度请求收到 HTTP 409 和 `authority_fenced`，更早的 West 代际收到 HTTP 409 和 `route_fence_mismatch`。拒绝各与一个真实 HTTP Span 对应，保留 TimerID、实体和被拒绝的旧 Cell 与 Epoch。持久定时器清单未变化，两次请求均无持久回执。Chromium 分别按 CommandID 和 TimerID 定位原生事件并打开作为来源的 HTTP 409 Trace。历史旧二进制为可选子用例，本次未提供。原始结果 `/private/tmp/worldfabric-v165-timer-rejection-*`。

## V167 真实历史 Worker 围栏和全仓冻结回归

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1，当前工作区 `3cb9204` 加 V165。两个历史 Worker 分别从提交 `37b851a7ae490700258fa1f7d8218952bb9c893e` 和 `6d9d3db5ae367315b5a76cf354ba170e989dc673` 使用 `go build -o OUTPUT ./cmd/worldd` 构建。后者为历史紧凑格式的发布映射，见 [提交映射](../research/published-commit-ids.tsv)。

```sh
DWE_TEST_PRE_MOTION_PAGES_WORLDD=OLDER_NO_PAGES DWE_TEST_PRE_STANDBY_COMPACT_WORLDD=OLDER_COMPACT \
  go test -race -count=1 -timeout=7m -v ./tests/distributed \
  -run '^(TestNativeStickyMotionPageStandbyRecoversLatestPageAndGatewaySessions|TestNativeStickyMotionPagesMarkerDeltaCrossRecoverAndOffload)$'
```

退出 0。历史 compact Worker 在注册及写入前被新命名空间模式围栏拒绝。更早未支持分页的 Worker 在注册及写入前拒绝新版持久拓扑。真实备用、Gateway 会话、Marker Delta 和原生 Timer 围栏断言通过。先前 V163、V165 报告中因未提供历史二进制而跳过的对应子用例在 V167 均通过。日志 `/private/tmp/worldfabric-v167-interop-real-result.log`。

V158 冻结树 `7a09603d6c60042619dcf384b3e5be50edfa7915` 的 `make verify` 退出 0。真实分布式常规测试耗时 925.791 秒，Race 耗时 914.597 秒，Go vet 完成。日志 `/private/tmp/worldfabric-platform-v158-full-regression.log`。

## V169 实际采样事件一致包络

2026-12-04，darwin arm64、Go 1.27.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V169。

```sh
go test -race -short ./management/... ./recording ./internal/studio
npm --prefix web/studio run e2e -- --grep 'uses real MMO inputs'
```

两条命令均退出 0。内核分别变更真实空间和权威后，Chromium 在同一个实际实体上收到原生 `authority.local.changed` 和采样推导 `observed.authority.changed`。两者共用实例、World、Space、实体和当前 Epoch，保留各自的来源、代际、序号及类别。推导记录保留采样窗口及实际状态版本，并省略无法确认的命令与 Trace。序列化断言覆盖四种推导事件，确认离开记录保留实体上次可见版本，采样未发布 Tick 或拓扑版本时字段保持缺省。历史业务回执、授权审计和两代 Management 兼容分别保留 V94、V97、V157 的独立证据。原始结果 `/private/tmp/worldfabric-v169-envelope-{go,browser}.log`。

## V166 完整 Chromium 工作空间回归

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V165。Ghost 专项在加入 V169 的工作区复验。

```sh
make studio-test
make studio-e2e
make studio-mesh-e2e
make studio-chaos-e2e
make studio-production-e2e
make studio-production-control-e2e
make studio-ghost-hotspots-e2e
```

命令全部退出 0。按各套件统计及逐条通过记录独立核算，共 39 个 Chromium 用例，包含本地 13 项、持久 Mesh 10 项、真实 Chaos 7 项、Production 6 项、真实授权操作 2 项和 Ghost 热点专项 1 项。标准 Mesh 因拓扑配置跳过 Ghost 热点，随后在实际启用边界 Ghost 的专项配置通过。覆盖 World Explorer、Inspector、Cluster、Timeline、Trace、Profiler、Playground、Test Lab、Chaos、Load、Replay 和 Administration，检查真实数据、输错实体、缺少能力、被拒权限、数据过期、部分故障和重连。V163 另外复验了真实 Worker 换代后的 Chromium 恢复。日志 `/private/tmp/worldfabric-v166-studio-*`。

## V168 和 V170 十万实体完整观察与固定时隙

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、etcd 3.7.1，工作区 `3cb9204` 加 V169。 [完整复现及配对数据](performance-budget.md#v168-与-v170-十万实体已校验布局复用)

V168 的纯 Runtime 对照仍有五轮超时并退出 1。双 Studio 宽视口通过原时隙，接收完整 9,577 个可见实体并退出 0。V170 对两组以相同的 8 路并行派发实际输入，纯 Runtime 和双 Studio 均 12 轮完成、零超时、零遗漏、零中断并退出 0。两组均核对 100,000 个实际世界实体和 384 个输入。原始结果 `/private/tmp/worldfabric-v168-stamped-100k-{runtime-only,studio-live}/mmo-4` 和 `/private/tmp/worldfabric-v170-stamped-p8-100k-{runtime-only,studio-live}/mmo-4`。

## V171 慢事件消费者写入超时和实时 Tick

2026-12-04，darwin arm64、Go 1.27.1，工作区 `3cb9204` 加 V171。

```sh
go test -race -count=3 -timeout=2m -v ./management/local \
  -run '^TestStalledManagementEventTransportDoesNotPauseLiveSimulation$'
```

三轮退出 0。使用无缓冲连接对正式 Management HTTP 事件处理器施加确定背压。实际进程内 Runtime 在三次约 2 秒写入超时期间分别推进 100 Tick，应用 1,024 次真实状态变更，管理读取确认最终值、旧游标缺口和同一代际的后续事件顺序。采集发布对读写锁使用 TryLock，无法入环时记丢失。V59 已验证真实多进程 Worker、etcd 和 Chromium 变慢后的覆盖缺口与视口重同步。原始证据 `/private/tmp/worldfabric-v171-stalled-event-transport.log`。

## V172 真实八 Worker 十万实体性能扩档

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、etcd 3.7.1，工作区 `3cb9204` 加 V171。复用 V170 的两组命令并切换 `--workers 8`。实际纯 Runtime 和双 Studio 两组完成全部规定输入，均因观察阶段使总体轮次超出 500 ms 固定时隙而退出 1。Studio 双连接保留实际 Delta、应用/TCP 字节和数据完整性。 [指标与门槛](performance-budget.md#v172-八-worker-十万实体扩档) · 原始结果 `/private/tmp/worldfabric-v172-stamped-8w-100k-{runtime-only,studio-live}/mmo-8`。

## V174 真实 Production Worker 排空

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V174。真实独立 etcd、Coordinator、West 与 East。经 Production mTLS 请求排空后，现有暂存合并协议发布版本 2，保留源实体 ID、已提交组件和待执行 Timer，East 权威 Epoch 增至 2，旧写入返回 HTTP 409。随后实际停止 West，在其原坐标创建实体仍路由到 East。真实拓扑与已提交事件分别核对版本与规范 ChangeID，Management 与 wfctl 独立读取同一持久回执。独立取消授权和未授予动作的 Administrator 均被拒，旧拓扑或错误持有者不改变引擎状态。

`make studio-build` 后运行 `WF_STUDIO_DRAIN_BROWSER=1 go test -race -count=1 -timeout=5m -v ./tests/distributed -run '^TestProductionManagementDrainsAWorkerThroughDurableStagedMerge$'`，退出 0。真实 Production Chromium 拒绝旧取消角色的直接请求，要求复述准确目标，成功后从回执进入对应的原生 `topology.geometry.published`。规范回执由独立 wfctl 复查，重启独立 Studio 后，同一审计 ID 和终态仍存在。适用非 Sticky 持久、相邻 Cell 完整合并。组合 `make studio-production-control-e2e` 的真实拓扑取消、Sticky 权威迁移及 Worker 排空全部通过。日志 `/private/tmp/worldfabric-v174-drain-{native,browser}.log` 和 `/private/tmp/worldfabric-v174-combined-control.log`。

## V173 双 Studio 测量窗口缺口

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、etcd 3.7.1，工作区 `3cb9204` 加 V174 前的已通过范围。以下是同规格复现，报告标明此次探针对 2048 个已采样 Delta 和约 512 秒处理窗口的限制。实际 Runtime 与 Bot 持续完成 720 秒和 360 轮，整体因探针提前结束退出 1。已按实际时钟与 250 ms 帧周期复核探针终止位置。已用两种方式验证。

```sh
python3 tools/capacity.py --output /tmp/worldfabric-v173-stability --workers 2 --scenarios mmo \
  --entities 1000 --observers 8 --movers 32 --duration 12m --round-interval 2s \
  --tick-hz 20 --tick-sample-ms 1000 --process-sample-ms 2000 --seed 42 --timeout 850 \
  --revisioned-work-index --durable-sticky-ownership --mmo-setup-spawn-batch --replica-spatial-index \
  --parallelism 8 --etcd-retention-seconds 180 --studio-observation studio-live \
  --studio-viewport wide-motion --studio-viewport-fraction 0.5 --studio-consumers 2
```

原始 Bot、Worker Tick、两连接、资源及压缩日志位于 `/private/tmp/worldfabric-v173-persistent-stability/mmo-2`。 [资源和窗口限制](performance-budget.md#v173-双-worker-十二分钟及测量窗口缺口)

## V175 固定 Mesh 原生实体和权威拒绝事件

2026-12-04，darwin arm64、Go 1.27.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V175。真实 Coordinator 和两台无 etcd、固定分配的 Worker。通过 West 向 East 上的实体发送实际移动，East 记录创建、版本推进及已执行的临时实体删除。对旧代际路由返回 409，并通过实体实际详情确认位置、版本无变化。原生拒绝保留真实处理 Worker，无持久命令标识。East 实际进程退出并替换后，旧游标报告 `generation_changed`，原进程实体不进入新的原生流。

`WF_STUDIO_EPHEMERAL_MESH=1 go test -race -count=1 -timeout=4m -v ./tests/distributed -run '^TestMeshProcessesRecoverAfterWorkerRestart$'` 在构建 Studio 后退出 0。Chromium 查看同一实体的三项原生事件、权威 Epoch 及源 Worker，独立 Studio 聚合响应的状态版本与正式 Management 实体详情一致。能力不宣告持久移交、定时器或全局 World 创建。 `go test -race -short ./engine/world ./internal/meshnode ./management/worker ./cmd/worldd` 通过。日志 `/private/tmp/worldfabric-v175-ephemeral-{native,browser-final,go-final}.log`。

## V177 真实 Runtime 集成验收

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V176。运行 `make studio-ephemeral-mesh-e2e` 及 `make studio-worker-recovery-e2e studio-ghost-hotspots-e2e`，均退出 0。独立 Runtime、Coordinator、Gateway、真实 Worker、etcd、Management API、Studio Server 和 Web 通过适用的夹具实际运行。Chromium 从真实世界选择实体、读取权威，核对边界 Ghost。停止并重启 Worker 后，管理事件报告代际缺口、视口重建为新 Snapshot 并继续接收 Delta。非持久夹具独立验证固定分配、真实实体生命周期和路由拒绝。

```sh
go test -race -count=1 -timeout=6m -v ./tests/distributed \
  -run '^(TestGatewayProducesNativeAuthorizedAOIEvents|TestDurableHandoffAndTimer|TestStudioReportsFailedReadyAndDurableCommandRetry|TestStudioObservesRealStorageEndpointOutageAndRecovery)$'
```

真实分布式包退出 0。正式 Gateway 输出实际 AOI 首次投影、重同步和关闭。正式 Runtime 在 Ready 返回 503 后公布中止，同一命令重试后由 East 激活，持久回执可查。真实 Timer 路径、存储失联与恢复通过。定时持久化、已提交回执、旧 Epoch 围栏和 Standby 的交叉证据仍见 V163。日志 `/private/tmp/worldfabric-v175-ephemeral-target-final.log`、`/private/tmp/worldfabric-v177-persistent-{browser,real}.log`。

## V178 Timer 精确订阅和实际计划分组

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V178。

```sh
go test -race -count=1 -timeout=5m -v ./tests/distributed \
  -run '^(TestStudioManagementObservesDurableWorkers|TestWfctlReadsActualWorkerTopologyCommandReceiptAndTrace)$'
make studio-build
WF_STUDIO_HANDOFF_BROWSER=1 go test -race -count=1 -timeout=5m -v ./tests/distributed \
  -run '^TestNativeStickyMotionPagesMarkerDeltaCrossRecoverAndOffload$'
```

聚焦命令退出 0。真实持久 Mesh 验证普通调度、实际计划创建和替换取消、跨 Worker 触发及删除实体造成的取消。正式详情公布实际计划分组，按真实 TimerID 从 Worker 查询得到精确匹配且保留来源操作。独立 wfctl 在同一实体的两条真实调度中只读取目标 Timer。Chromium 对旧权威的 Timer 拒绝经聚合查询和 Timeline 得到同一个 EventID，随后打开 HTTP 409 Trace；无普通游戏 CommandID。Sticky 历史 Worker 二进制使用 V167 独立验收，本次仅完成当前二进制路径。日志 `/private/tmp/worldfabric-v178-timer-filter-{short,real-final,browser}.log`。

## V176 真实持久双视口完成十二分钟

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、etcd 3.7.1，隔离工作区 `3cb9204` 加 V176 探针。使用 V173 的命令并追加 `--etcd-sample-ms 5000`，整体退出 0。两条实际 Studio WebSocket 均覆盖至 Bot 终点，各自验证了流顺序、实际变更 Delta、紧凑移动和位置信息。Bot 轮次、真实输入和 Worker Tick 达到原窗口要求。etcd 自身压缩与 RSS 分别记录。

探针进程按 Bot 预算配置有界总时长，保留有界精确时延样本，触及边界或过早关闭返回失败。直接 `go test tools/studio-capacity-stream.go` 编译通过，`python3 -m unittest discover -s tools -p 'capacity*test.py'` 退出 0。证据位于 `/private/tmp/worldfabric-v176-persistent-stability/mmo-2`。 [资源与窗口](performance-budget.md#v176-十二分钟真实双视口复验)

## V179 八 Worker 十万实体共享 AOI

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、etcd 3.7.1，隔离索引树 `196782e5a1d1a1c9f7e74e3f310be9a059b7c56c`。执行 V172 两组复现命令，各追加 `--batch-aoi --replica-supplier-snapshot --replica-supplier-snapshot-delta`。成功创建 100,000 个实体，运行实际 MMO 负载和供应端增量。两组因原固定时隙门槛退出 1。双 Studio 连接全窗各恢复完整视口，按帧报告，无截断或提前关闭。原始报告 `/private/tmp/worldfabric-v179-retained-8w-100k-{runtime-only,studio-live}/mmo-8`。 [分阶段耗时和供应端数据](performance-budget.md#v179-八-worker-十万实体共享-aoi-对照)

## V181 持久计划与调度独立回执

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V181。同一实体用同一外部 ID 实际提交游戏命令、普通 Timer 调度及计划。独立 Management 与 wfctl 返回三个作用域各自的回执、持久 revision 和不同的稳定业务 EventID。调度与计划各自沿用真实持久操作键，返回实际作用域及公开 ID。真实 East 重启后，West 与新 East 均读到原业务记录。Chromium 在 Entity Inspector 按动作类型查询同一外部 ID，显示三个 Runtime 回执；不允许直接查询内部 `fire` 作用域。

```sh
go test -race -short ./management/v1 ./internal/studio ./cmd/wfctl
go test -race -count=1 -timeout=5m -v ./tests/distributed \
  -run '^TestWfctlReadsActualWorkerTopologyCommandReceiptAndTrace$'
make studio-build
WF_STUDIO_MESH_E2E=1 npm --prefix web/studio run e2e -- --grep 'three distinct durable receipts'
```

退出 0。原游戏命令事件类型及 ID 算法保持兼容。日志 `/private/tmp/worldfabric-v181-operation-receipt-{short,real,build,browser}.log`。

## V182 原生调度与计划生命周期

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V182。真实双持久 Worker 在同一个实体及同一个公开 ID 上运行游戏命令、Timer 调度和计划。两类扩展操作均从正式入口接受，经真实持久事务提交，用相同内容触发去重重放，用变化内容触发 HTTP 409。每类独立 NDJSON 查询返回三条接收、一条真实提交、一条实际重放和一条冲突拒绝。提交事件的状态版本和 revision 与实际持久回执一致，关联本次 Trace 和 Span。两种操作按原作用域单独查询，无普通游戏 CommandID。

```sh
go test -race -short ./internal/{authority,meshnode,runtimeevents,studio} ./management/...
go test -race -count=1 -timeout=5m -v ./tests/distributed \
  -run '^TestWfctlReadsActualWorkerTopologyCommandReceiptAndTrace$'
make studio-build
WF_STUDIO_MESH_E2E=1 npm --prefix web/studio run e2e -- --grep 'three distinct durable receipts'
```

全部退出 0。Chromium 通过真实聚合 API 和 Timeline 按操作查看不同提交，显示实际可查 Trace。范围覆盖有持久收据的公开入口，内部自动工作保持其现有 Timer 生命周期表达。日志 `/private/tmp/worldfabric-v182-operation-events-{short,real,build,browser}.log`。


## V183 八 Worker 观察分段诊断

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、etcd 3.7.1，工作区 `3cb9204` 加 V183。三成员真实 etcd、八个 Worker。与 V180 全仓回归同机，以下延迟用于定位观察路径开销。

```sh
python3 tools/capacity.py --output /tmp/wf-supplier-phases-10k \
  --workers 8 --scenarios mmo --entities 10000 --observers 8 --movers 32 --samples 12 \
  --round-interval 500ms --tick-hz 20 --tick-sample-ms 250 --seed 42 --timeout 120 \
  --etcd-members 3 --revisioned-work-index --durable-sticky-ownership --replica-spatial-index \
  --mmo-setup-spawn-batch --parallelism 8 --batch-aoi --replica-supplier-snapshot \
  --replica-supplier-snapshot-delta
```

工况完整执行 384 个输入与 96 次 AOI 查询，12 个轮次均超出原 500 ms 门槛，命令退出 1。报告独立记录打开清单、并发拉取、组装及最终校验的墙钟时间。四阶段各有 12 个实际样本，P95 分别为 82.811、733.055、5.780 和 99.667 ms。最终单次 `Game.Observe` 的 P95 为 0.036 ms，整帧采集 P95 为 804.022 ms。阶段分位数各由本阶段样本计算。供端产生 88 帧增量、352 个变化和 8 次初始重置，未回退全量。源码聚焦竞态回归退出 0。原始证据 `/private/tmp/worldfabric-v183-supplier-phases-10k/mmo-8` 和 `/private/tmp/worldfabric-v183-supplier-timing-short.log`。


## V184 可复现构建和实际部署

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、Node 26.12.0、npm 11.20.0、etcd 3.7.1、Chromium 159.0.8154.6、Docker 29.8.2。两个独立冻结目录均为源码树 `1f55169126abecdd1cbea21ff71c25822b852750`，均应用同一构建目标的 `-trimpath`。两次运行 `make studio-build` 退出 0。对打包的 Web 产物及 studiod 先按相对路径计算 SHA-256，再逐文件执行 `cmp`，全部一致。studiod 的摘要为 `91ed3a1381e30faa3f157cad2b2a3de71ff98a3ef9d6e301c1e38a6b13f8a1c9`。

按 [部署指南](deployment.md) 实际启动 `make studio-dev`、`make studio`、`make studio-mesh`、`make studio-chaos`，分别检查 Vite 转发、打包页面和真实世界、持久 Worker 与 Gateway / Coordinator 拓扑、预置实验目录。运行独立 worldd 后再启动独立 studiod，验证同一 World 和 Instance。夹具关闭自身进程。固定非持久 Mesh 的真实启动、Worker 换代和浏览器回归见 V175。

```sh
make studio-remote-e2e studio-production-e2e studio-production-clusters-e2e studio-production-control-e2e
```

命令退出 0。隔离 Docker 内部网桥中启用独立 Viewer、Studio 和 worldd，各有非 loopback 地址。严格 TLS 校验覆盖目标地址和证书链。受权 Viewer 从 Studio 获得实际 Runtime 能力和打包页面。无浏览器证书收到 TLS 告警，直接 Runtime 请求缺少上游 Bearer 凭据时返回 401，直接请求 Chaos 返回 403。容器和网桥退出后清除。Production Chromium 还验证实例和 World 隔离、两个实际持久集群及受限拓扑取消、Sticky 权威卸载和 Worker 排空。原始证据 `/private/tmp/worldfabric-v184-build-verify.log`、`/private/tmp/worldfabric-v184-deployment-smoke-final.log` 和 `/private/tmp/worldfabric-v184-production-deployment-final.log`。

## V185 供应端完成顺序候选

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、etcd 3.7.1，工作区 `3cb9204` 加 V183 与临时完成顺序候选。沿用 [V179 负载](performance-budget.md#v179-八-worker-十万实体共享-aoi-对照)，与 V180 竞态回归同机。纯 Runtime 与双 Studio 均执行十万实体、八 Worker、三 etcd 投票成员以及 384 个输入，均有 12/12 轮超过 500 ms，退出 1。完整观察帧的 P95 分别为 851.655 和 767.653 ms。供应端增量与 V179 一致。候选的固定并发和取消回归通过，真实对照未证实改动的时隙收益，候选调度未纳入主工作区。原始证据 `/private/tmp/worldfabric-v185-ordered-result-8w-100k-*`。


## V186 原子供应端页面围栏

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、etcd 3.7.1，工作区 `3cb9204` 加 V186。供应端页编码前后分别执行可识别存储中的原子拓扑和活动成员读取。验证 World、Space、集群、拓扑版本及 revision、成员 revision 和进程身份。保留本机拓扑推进检查、数据投影交付边界和全体供应清单的末次确认。旧游标续页沿用现有拓扑校验。

在隔离 etcd 设置 `DWE_TEST_ETCD` 后执行：

```sh
go test -count=1 -timeout=4m ./internal/meshnode \
  -run '^TestNativeSupplier(DeltaReplaysAndFallsBackToGuardedReset|SnapshotExceedsAggregateBudget)$' -v
```

命令退出 0。实际验证增量、保留窗口外重置、旧围栏、无凭据、错误集群及两个供应端 800 个完整可见实体。与其他分布式任务重叠的 Race 首轮中，旧版聚合路径未在客户端超时内返回预期的大响应拒绝。聚焦增量和围栏用例在同轮 Race 通过。原始证据 `/private/tmp/worldfabric-v186-native-supplier{,-standard}.log`。

用 [V179 负载](performance-budget.md#v179-八-worker-十万实体共享-aoi-对照) 重复八 Worker、三 etcd、十万实体。纯 Runtime 和双 Studio 各执行 384 个输入、96 次实际 AOI 查询。纯 Runtime 的观察帧 P50/P95 为 170.496/595.194 ms，双 Studio 为 110.248/317.832 ms。双 Studio 仍有 3/12 轮超时，纯 Runtime 仍有 12/12 轮超时，均退出 1。两条视口各收到 23 条变化 Delta、峰值 9,577 个实体且零截断。早期轮次已形成累积落后。保留原门槛。原始证据 `/private/tmp/worldfabric-v186-atomic-fence-8w-100k-*`。

## V187 并发原生发布与标准场景完整性

2026-12-04，Apple M4、darwin arm64、Go 1.27.1，工作区 `3cb9204` 加 V187。V180 全仓常规阶段通过，冻结树 `196782e5a1d1a1c9f7e74e3f310be9a059b7c56c` 的 Race 阶段发现标准 SLG 场景在真实运行跨界之后得到 `capture_incomplete`。丢失的事件窗口仍会导致场景失败。

采用固定环的原子序列预留，生产者无需争抢单一写锁。续读保持在最后一个完成序号之前，槽复用和真实未确认采集仍报告缺口。按序恢复、真正覆盖、慢读和八路生产者同时写入不同槽均有测试。

```sh
go test -race -count=15 -timeout=5m ./internal/runtimeevents ./scenario/standard \
  -run '^(TestJournal.*|TestConcurrentJournalWritersDoNotLoseDistinctSlots|TestPublisherDoesNotWaitForReader|TestPublishPreservesEventsWhileQueriesScanTheCurrentWindow|TestRegisteredScenariosUseRealRuntime)$' -v
go test -count=1 -timeout=5m ./tests/distributed \
  -run '^(TestStudioManagementObservesDurableWorkers|TestGatewayProducesNativeAuthorizedAOIEvents|TestMeshProcessesRecoverAfterWorkerRestart)$' -v
go test ./internal/runtimeevents -run '^$' -bench '^BenchmarkJournal(Publish|FilteredRead)$' \
  -benchtime=300ms -count=5 -cpu=1 -benchmem
```

聚焦 Race 和真实分布式命令退出 0。三个标准场景的 15 轮通过，验证同一真实跨界的原生空间和权威事件以及原先的严格窗口完整性。真实 Mesh 和 Gateway 的原生事务、Worker 换代及授权 AOI 通过。固定容量发事件微基准的前后中位数为 60.15 和 72.35 ns，前后均零分配。过滤扫描中位数为 37.412 和 33.992 µs。微基准同机存在后台任务。原始证据 `/private/tmp/worldfabric-v187-journal-*.log` 和 `/private/tmp/worldfabric-v187-native-distributed.log`。`go test -race -short ./...`、`go vet ./...`、`make studio-test` 和真实 Mesh Chromium 的迁移与覆盖重同步两项也退出 0。V180 的分布式 Race 包通过（1168.263 秒），整条 `make verify` 因冻结树原有标准 SLG 采集缺口退出 1。当前修复的全仓冻结验证见 V188。


## V189 八 Worker 冷观察与已建立 AOI

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、etcd 3.7.1，覆盖 V187 的工作区。沿用 [V179 拓扑及实体配置](performance-budget.md#v179-八-worker-十万实体共享-aoi-对照)，改用 `--duration 6s` 声明固定运行窗口。两组明确保留冷启动，另外两组追加已有的 `--mmo-established-aoi`，独立记录经过 Worker 建档屏障的首个完整帧。与冻结回归及阶段性 Studio 测试同机。

| 观察方式 | 实际输入 | 超时轮次 | 中断轮次 |
| --- | ---: | ---: | ---: |
| 冷纯 Runtime | 364 | 12/12 | 1 |
| 冷双 Studio | 384 | 5/12 | 0 |
| 已建立 AOI，纯 Runtime | 384 | 6/12 | 0 |
| 已建立 AOI，双 Studio | 384 | 10/12 | 1 |

四组退出 1。已建立的两组分别用 291.421 和 267.254 ms 取得完整 100,000 行，并计入独立建档报告，正式首轮均收到 8 个增量且无重置。两条双 Studio 对照的每条视口峰值均为 9,577 个可见实体、零截断。原始证据 `/private/tmp/worldfabric-v189-8w-100k-*`。

## V190 真实 Production 实体移除

2026-12-04，darwin arm64、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作区 `3cb9204` 加 V190。使用两个实际持久 Worker、独立 etcd、正式 mTLS Management 和独立 Production Studio。

```sh
go test -race -short ./management/... ./internal/meshnode ./internal/managementhttp ./internal/studio ./cmd/wfctl
go test -count=1 -timeout=5m ./tests/distributed -run '^TestProductionManagementDespawnsAnExactDurableEntity$' -v
make studio-production-control-e2e
```

全部退出 0。拒绝同一 Operator 的其他动作授权、只读主体、其他 World、确认错配、过期版本、过期 Epoch 及非目标 Worker。满足权限和版本的实际操作写入 tombstone 和 revision 12，待执行 Timer 已取消，另一个实体保持可见。原生事件同时包含此实体删除及该 Timer 取消。相同公开 ID 的游戏回执保留不同 revision。修改同请求 ID 的确认目标返回冲突。相同请求经 wfctl 重放后命中同一回执，实际 Worker 换代后仅接受当前实例作用域。

Chromium 读取规范实体、检查准确确认、直接验证另一授权主体不能调用站点写入口，实际完成删除并显示已持久化操作历史。Studio 重启后读取原审计 ID 和原 revision，CLI 重放同一请求。现有取消、卸载和 Worker 排空同轮通过。原始证据 `/private/tmp/worldfabric-v190-despawn-{short,native,browser}.log`。


## V191 真实持久堆和驻留采样

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、etcd 3.7.1，工作区 `3cb9204` 加 V191。对正式 Management Worker 样本验证名称、来源和节点作用域。Worker 报告上次 GC 的存活堆及同源 GC 计数。etcd 自身指标按角色记录正在使用的堆、释放堆、GC 和逻辑存储。进程 RSS 仍由独立系统采样读取。

```sh
python3 -m unittest discover -s tools -p 'capacity*test.py'
python3 tools/capacity.py --output /tmp/wf-persistent-heap-smoke --workers 2 --scenarios mmo \
  --entities 1000 --observers 8 --movers 32 --duration 8s --round-interval 2s --tick-hz 20 \
  --tick-sample-ms 1000 --process-sample-ms 1000 --etcd-sample-ms 1000 --worker-runtime-sample-ms 1000 \
  --seed 42 --timeout 60 --revisioned-work-index --durable-sticky-ownership --mmo-setup-spawn-batch \
  --replica-spatial-index --parallelism 8 --etcd-retention-seconds 180 --studio-observation studio-live \
  --studio-viewport wide-motion --studio-viewport-fraction 0.5 --studio-consumers 2
```

命令退出 0。正式双持久 Worker 和真实 etcd 各取得 8 个有效指标样本，采样错误为零。覆盖按原样本及汇总独立核对。真实负载及双视口窗口亦通过。短窗验证指标与采样边界。更长运行见 [性能预算](performance-budget.md#v191-持久堆和驻留对照方法)。原始证据 `/private/tmp/worldfabric-v191-runtime-heap-smoke/mmo-2`。

三十分钟复验按 V173 命令改为 `--duration 30m --timeout 2040`，并追加 `--etcd-sample-ms 5000 --worker-runtime-sample-ms 5000`。实际运行退出 0。完成 900 轮、28,800 次输入和 7,200 次 AOI 读取，无漏轮、中断或原 2 秒时隙超时。两个实际 Studio WebSocket 各收到 1 个 Snapshot 和 7,199 个有变化的 Delta，零截断。Worker 和 etcd 各有 360 个独立指标样本，五个受管目标各有 883 个系统进程样本。无采样错误或进程缺失。全仓回归与其他夹具在部分窗口同机。原始报告、压缩日志和固定窗口比较在执行机 `/private/tmp/worldfabric-v191-persistent-30m/mmo-2`，其中 `stability-window-comparison.json` 保留各指标原始计数和中位数。 [资源对照](performance-budget.md#v191-持久堆和驻留对照方法)

## V192 万实体缩放密度概览

2026-12-04，Apple M4、darwin/arm64、Go 1.27.1 和 Chromium 159.0.8154.6，工作树基于 `3cb9204`。先运行 `make studio-build` 与 `go build -o web/studio/.build/wfctl ./cmd/wfctl`，再运行以下入口，三轮均退出 0。

```bash
WF_STUDIO_BROWSER_BENCHMARK=1 WF_STUDIO_BENCH_OVERVIEW=1 \
WF_STUDIO_BENCH_WIDE=1 WF_STUDIO_BENCH_ENTITIES=10000 WF_STUDIO_BENCH_MOVERS=10000 \
npm --prefix web/studio run e2e -- --grep 'aggregates a real wide viewport'
```

同一个条带 World、视口和缩放步骤下，改动前绘制 10,000 个标记，主线程绘制 P95 为 6.8 ms。改动后三次完整视口仍接收 10,000 个实体，概览绘制 0 个独立标记，P95 依次为 2.5、2.8、3.5 ms，中位数 2.8 ms。三轮共各测量 20、20、21 次提交。点击真实地图后退出聚合并恢复单实体绘制。最终 `make studio-e2e` 退出 0，13 项本地 Chromium 回归通过。基线、候选 JSON 和概览截图在执行机 `/private/tmp/worldfabric-v192-overview-baseline.json` 与 `/private/tmp/worldfabric-v192-overview-final-{1,2,3}.json[.png]`。同机还有其他验收，样本用于同一视口绘制对照，未用于固定 Runtime 时隙判定。

## V188 V187 冻结树全仓回归

2026-12-04，Apple M4、darwin/arm64、Go 1.27.1 和 etcd 3.7.1。冻结工作树 `7b808773715394f61b9d4809380211e1d314d45a`（HEAD `3cb9204` 加 V187）执行 `make verify`，退出 0。常规 `go test -timeout=20m ./...`、完整 `go test -timeout=20m -race ./...` 与 `go vet ./...` 均结束，真实分布式测试包分别耗时 1051.617 秒与 981.368 秒。此前失败的标准 SLG 包在该冻结树的 Race 回归通过。执行机原始日志 `/private/tmp/worldfabric-v188-full-regression.log`。该冻结树早于后续生产实体移除和 Load Lab 变更。

## V193 受管持久 Mesh Load Lab

2026-12-04，Apple M4、darwin/arm64、Go 1.27.1、etcd 3.7.1 和 Chromium 159.0.8154.6，工作树基于 `3cb9204`。独立 CLI 和 Studio Server 使用同一受管执行器，后者复用真实 Bot 的 MMO 输入和 AOI 观察逻辑。每次新建独立目录、etcd、Coordinator 及 Worker，独立分配短期凭据和 loopback 地址。

```bash
make studio-chaos-binaries
go build -o /tmp/wfctl ./cmd/wfctl
for workers in 1 2 4 8; do
  /tmp/wfctl benchmark mesh -sandbox-binaries web/studio/.build/chaos \
    -workers "$workers" -cell-layout grid -entities 1000 -movers 8 -observers 4 \
    -aoi-radius 16 -distribution hotspot -duration-ms 3000 -input-interval-ms 1000 -seed 42
done
/tmp/wfctl benchmark mesh -sandbox-binaries web/studio/.build/chaos \
  -workers 2 -cell-layout striped -entities 10000 -movers 8 -observers 4 \
  -aoi-radius 32 -distribution cross-all -duration-ms 4000 -input-interval-ms 2000 -seed 42 -format csv
make studio-chaos-test
make studio-chaos-e2e
make studio-production-e2e
```

四档真实 Worker 都完成全部 3 轮、24 次输入和 12 次 AOI 读取，零错误、零漏轮和超时。每档核对独立 Management 返回的 Worker 就绪、持久 Cell 分配及确实退出的子进程。双 Worker 万实体跨界负载运行退出 0，CSV 核对 16 次输入、8 次 AOI 读取均零错误。真实 Chromium 验证四 Worker 网格、当前阶段、32 次输入和 16 次 AOI 读取、比较入口、导出的 JSON/CSV、可精确恢复的纳秒时间、持久审计及取消后四个子进程退出。来源不符、未配置接口字段和共用执行槽竞争分别被拒绝。六项 Production Chromium 回归通过，已授权 Operator 的同源请求也不能启动或读取 Sandbox Load Lab。Go Race 覆盖真实 Sandbox 与 Studio；完整 Chaos Chromium 九项通过。原始产物 `/private/tmp/worldfabric-v193-load-final-*`、`/private/tmp/worldfabric-v193-mesh-load-{race,production,e2e-verified}.log` 与 `/private/tmp/worldfabric-v193-chaos-regression.log`。浏览器入口限制为隔离的 1,000 或 10,000 实体、最多八 Worker；固定十万实体及长周期实验的性能验收另列。

## V194 同 Cell 真实持久状态事件

2026-12-04，Apple M4、darwin/arm64、Go 1.27.1、etcd 3.7.1 和 Chromium 159.0.8154.6，工作树基于 `3cb9204`。

```bash
go test -race -count=1 -run '^TestNativeDurableMotionEventsIdentifySelectedExactCommit$' ./tests/distributed
go test -race -run '^TestDurableTickUnknownBatchResultDoesNotReplay$' ./internal/meshnode
make studio-build
WF_STUDIO_MOTION_ENTITY_BROWSER=1 go test -count=1 \
  -run '^TestNativeDurableMotionEventsIdentifySelectedExactCommit$' -v ./tests/distributed
go test -short ./cmd/worldd ./internal/authority ./internal/meshnode ./management/...
```

实际双 Worker 和 etcd 中，选定与未选定实体均在 West Cell 内发生实际位移及到边界后的停止。选中实体返回两个精确 Tick 状态事件。停止记录的状态版本、空间 Cell、权威、Epoch、revision 和 ViewVersion 与独立持久读取一致。另一实体的正常命令事件保持，未额外发布 Tick 事件。Chromium 对实际实体过滤并打开关联的真实 Tick Trace。模拟存储确认丢失的竞态回归核对实际写入已应用一次，未确认操作不产生精确或汇总事件；缺少 revision 的后端只产生受支持的汇总。全部退出 0。原始日志 `/private/tmp/worldfabric-v194-motion-{real,real-race,unknown,go,browser}.log`。数据范围为启动时选定的实体和确认后的有界诊断留存。

## V195 八 Worker 十万实体原时隙复验

2026-12-04，Apple M4、darwin/arm64、Go 1.27.1、etcd 3.7.1，工作树基于 `3cb9204`。以 V189 的八 Worker、三成员 etcd 和十万实体配方运行，使用 `--parallelism 16`，保持八观察者、三十二移动实体、20 Hz Tick、六秒观测及 500 ms 固定时隙。每组启动独立集群。四组已建立 AOI 在固定窗口之前核对包含 100,000 行的实际初始投影，之后使用实际供应端增量。冷启动两组使用同一配置并省略 `--mmo-established-aoi`。

| 试验 | 轮次 | 输入 | AOI | 时隙超时 | 输入 P95 | 观测帧 P95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 已建立 AOI，纯 Runtime，第 1 次 | 12 | 384 | 96 | 0 | 110.438 ms | 255.755 ms |
| 已建立 AOI，双 Studio，第 1 次 | 12 | 384 | 96 | 0 | 91.592 ms | 243.276 ms |
| 已建立 AOI，纯 Runtime，第 2 次 | 12 | 384 | 96 | 0 | 103.522 ms | 239.371 ms |
| 已建立 AOI，双 Studio，第 2 次 | 12 | 384 | 96 | 0 | 104.712 ms | 228.182 ms |
| 冷启动，纯 Runtime | 12 | 384 | 96 | 0 | 120.542 ms | 314.062 ms |
| 冷启动，双 Studio | 12 | 384 | 96 | 1 | 96.458 ms | 355.924 ms |

前五次退出 0。冷启动双 Studio 退出 1，首轮用时 502.833 ms，其中输入 146.786 ms、观察 356.043 ms，加启动落后共超出 3.010 ms。所有输入、AOI 和实际 Studio 数据均有记录。三组双 Studio 实验各有两条流，每条均为 1 个 Snapshot、23 条变化 Delta，峰值 9,577 个可见实体，零截断。原始证据 `/private/tmp/worldfabric-v195-8w-100k-p16-*` 和 `/private/tmp/worldfabric-v195-repeat-8w-100k-p16-*`。计数用报告交叉核对及固定派发量复核。已用两种方式验证。V189 的 8 并发失败与此次冷启动超时继续保留。

## V196 Production 限时 Trace 采集

2026-12-04，Apple M4、darwin/arm64、Go 1.27.1、etcd 3.7.1 和 Chromium 159.0.8154.6，工作树基于 `3cb9204`。两个真实持久 Worker 及独立 etcd。East 使用生产 mTLS Management，浏览器使用独立的 Studio mTLS 授权与持久审计。

```sh
go test -race -short ./internal/telemetry ./internal/managementhttp ./management/... ./internal/studio ./cmd/{worldd,wfctl}
go test -count=1 -v -run '^TestProductionManagementCapturesTracesOnlyInAuthorizedWorkerWindow$' ./tests/distributed
make studio-build
WF_STUDIO_TRACE_CAPTURE_BROWSER=1 go test -race -count=1 -v \
  -run '^TestProductionManagementCapturesTracesOnlyInAuthorizedWorkerWindow$' ./tests/distributed
go test -race -count=1 -run 'TestProductionViewportPacerRetriesWithinSharedQuota|TestSlowConsumerWriteStopsAtDeadline' ./internal/studio
make studio-production-e2e
```

CLI 以实际授权开启 5 秒采集。受保护的浏览器用例开启 10 秒采集。采集前、采集期间和期限后的三个实际命令均产生规范事件，只有窗口内的命令携带有效 Trace。独立 Trace 读取主体核对 Span 的因果 ID 及开始、结束时间。其他动作的 Operator、只读角色、旧代际和另一 Worker 被拒绝；重叠窗口及修改目标的同 ID 被拒绝。相同 ID 在窗口结束后仍获得原回执，无额外采集。Chromium 核对双层授权、准确确认、实际期限和落盘审计中的开始、结束与请求 ID。

第一次全浏览器回归在已存在的六并发验证中实际收到上游 HTTP 429。Studio 已按共享连接等待一个上游限流窗口，在原请求时限内重试一次；保持主体限额及浏览器槽位。聚焦 Race 核对时间和取消，完整生产 Chromium 两次各六项全部通过，保留原失败日志。原始证据在执行机 `/private/tmp/worldfabric-v196-trace-{short,real,browser-race,production}.log`、`/private/tmp/worldfabric-v196-stream-quota-test.log` 与 `/private/tmp/worldfabric-v196-production-{fresh,repeat}.log`。

## V197 八 Worker 冷启动两套原时隙对照

2026-12-04，Apple M4、darwin/arm64、Go 1.27.1、etcd 3.7.1，实际工作树基于 `3cb9204` 并包含 V194 和 V195。使用 V195 的同一八 Worker、三成员 etcd、100,000 实体、32 个移动实体、8 个 AOI 观察者和 500 ms 时隙，使用 `--parallelism 32`。四个独立集群均从冷 AOI 开始，省略 `--mmo-established-aoi`。两个 Studio 对照各维持双视口接收。两个纯 Runtime 对照不启用管理监听及 Studio。每组六秒固定窗口。

| 试验 | 首轮输入 | 首轮观测 | 输入 P95 | 观测帧 P95 |
| --- | ---: | ---: | ---: | ---: |
| 纯 Runtime，第 1 次 | 72.709 ms | 310.530 ms | 78.364 ms | 310.416 ms |
| 双 Studio，第 1 次 | 74.058 ms | 323.451 ms | 83.701 ms | 323.311 ms |
| 纯 Runtime，第 2 次 | 88.546 ms | 260.650 ms | 88.239 ms | 260.523 ms |
| 双 Studio，第 2 次 | 90.424 ms | 281.600 ms | 124.154 ms | 281.407 ms |

全部退出 0，每组完成 12 轮、384 次真实输入及 96 次 AOI 读取，零漏轮、零中断、零时隙超时。每条 Studio 流有 1 个 Snapshot、23 条变化 Delta，峰值 9,577 个可见实体，零截断。两组每条连接的应用负载约 1.844 MB，各自采样延迟 P95 分别为 52.923、46.433、32.165、36.707 ms。各组最低成功 Tick 速率为 19.104、18.557、19.352 和 19.938 Hz。完整输入数和观察次数以独立报告及每轮目标人数乘轮次核对。已用两种方式验证。保留 V195 中 16 并发的冷启动超时及其已建立 AOI 的两轮通过证据。

复现时用 [V179 的八 Worker 配置](performance-budget.md#v179-八-worker-十万实体共享-aoi-对照)，将派发参数改为 `--parallelism 32 --duration 6s`。纯 Runtime 和双 Studio 两组分别用 `--studio-observation runtime-only` 或 `--studio-observation studio-live --studio-viewport wide-motion --studio-viewport-fraction 0.31 --studio-center-entity 1 --studio-consumers 2`。使用各自独立的 `--output`，整组重复两次。原始数据在执行机 `/private/tmp/worldfabric-v197-8w-100k-p32-*`。

## V198 中英文 Studio 使用指南

2026-12-04，Apple M4、darwin/arm64、Go 1.27.1，工作树基于 `3cb9204`。中英文仓库首页链接相应 Studio 指南，指南互链，并从真实能力和运行模式链接到协议、生产部署、扩展、性能预算和双语排障入口。逐一核对五份 Markdown 的 39 个不同仓库目标均存在。

```sh
go build -o /tmp/wfctl ./cmd/wfctl
go run ./cmd/worldd -management-listen 127.0.0.1:8092
```

在另一终端执行 `/tmp/wfctl capabilities -runtime http://127.0.0.1:8092`、`/tmp/wfctl worlds list -runtime http://127.0.0.1:8092`、`/tmp/wfctl diagnostics report -runtime http://127.0.0.1:8092 -max-age 30s`。在独立 loopback Runtime 上实际执行，CLI capabilities 与原始 HTTP 完全一致，诊断使用同一真实实例，World 为 `example`。CLI `replay record -seed 1729` 与 `replay verify -file FILE` 实际完成，报告匹配真实重执行摘要。v1 服务端部署与三容器远程核对见 [V184](#v184-可复现构建和实际部署)。本次原始输出 `/private/tmp/worldfabric-v198-docs-validation.log`，产物目录 `/private/tmp/worldfabric-v198-docs.cQBacF`。

## V201 共享本地性能回归场景

2026-12-04，Apple M4、darwin/arm64、Go 1.27.1 和 Chromium 159.0.8154.6，工作树基于 `3cb9204`。每次执行依次启动三套新建同配置进程内 Runtime，包含纯 Runtime、有 Management 监听、连续实际查询 Management 三组。每组 1,000 个实体、100 个移动体，100 个可见实体，固定 50 ms Tick，1 s 样本，250 ms 视口轮询。运行时和 Management 采样分别对照 Tick 的 50 ms 和视口的 250 ms 原生间隔。

```sh
go test -race -short ./scenario/{load,standard} ./cmd/wfctl
go run ./cmd/wfctl scenarios run -id performance-regression -junit /tmp/performance-regression.xml
make studio-e2e
```

CLI 的三个步骤通过，每相位均完成 20 次 Tick，真实管理相位完成四次视口校验。三组 Tick P95 分别为 96,458、70,333、90,916 ns，管理响应 P95 为 837,083 ns。JSON 保留样本数、单位和来源，JUnit 三项零失败。初次执行的通用测试把性能用例当成游戏场景，要求持久游戏实体、固定步骤数及事件。现在游戏通用测试继续独立验证原有三类真实游戏场景，新测试验证性能场景实际需要的世界、空间、观测字段及来源。Chromium 专项及完整本地回归 14 项通过，从 Test Lab 读取以上字段并下载同一执行 JUnit。CI 已接入报告归档命令，本次由本机执行。持久 Mesh 的容量与长时间回归见性能预算。原始产物 `/private/tmp/worldfabric-v201-perf-scenario.{json,xml,log}`、`/private/tmp/worldfabric-v201-perf-scenario-short.log`、`/private/tmp/worldfabric-v201-perf-scenario-browser.log` 与 `/private/tmp/worldfabric-v201-full-browser.log`。

## V202 Management 实例绑定

2026-12-04，Apple M4、darwin/arm64、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作树基于 `3cb9204`。

```sh
go test -race -short ./management/... ./internal/managementhttp ./internal/studio ./cmd/{wfctl,worldd}
go test -race -count=1 -v ./tests/distributed -run '^TestWorkerNativeEventWatchSeesActualGracefulStop$'
make studio-mesh-e2e
make studio-production-e2e
```

两套独立本地内核在同一监听入口先后承载同名 World、Space 和 Entity ID，其规范位置各为 X=2 与 X=9。核对旧查询在 Snapshot、Viewport、实体、诊断、事件页、事件 Watch 和观察流均不能读取新数据。明确绑定新代际后读取新实体成功。重复查询值包括百分号编码形式，返回 HTTP 400。针对旧服务，新客户端还会核对 Snapshot 自身提供的实例身份。

隔离真实两 Worker 和独立 etcd 验证 West 正常结束后使用原地址与原持久存储重启。World 和 Worker 标识保持，实例代际变化。旧代际诊断及 Watch 返回 HTTP 503，新绑定的原生事件页证明新代际。Mesh Chromium 常规测试 11 项通过，专题 Ghost 的条件用例另有已验专用入口。真实独立 mTLS Production Chromium 六项全部通过，包含同 Entity ID 的跨实例、跨 World 与权限隔离。原始记录在 `/private/tmp/worldfabric-v202-pin-{short,distributed,mesh-browser,production-browser}.log`。

## V203 本地场景真实 AOI、Ghost 与重复命令

2026-12-04，Apple M4、darwin/arm64、Go 1.27.1、Chromium 159.0.8154.6，工作树基于 `3cb9204`。

```sh
go test -race -short ./scenario/standard ./internal/studio ./cmd/wfctl
go run ./cmd/wfctl tests run -suite local-regressions -junit /tmp/studio-local-suite.xml
go run ./cmd/wfctl scenarios run -id mmo-idempotent-command -junit /tmp/studio-idempotent.xml
make studio-e2e
```

本地 4 个场景的实际 43 个步骤全部通过，已用 JSON 步骤数和 JUnit 用例数两种方式验证。MMO 的规范实体跨 East 时 Epoch 推进，West 留有与当前 Epoch 和视图版本一致的副本，原生日志确认一次匹配实体的 `ghost.created`。随着实际游戏继续运行，玩家列表报告 Enter 和 Leave，期间没有重复 Entity ID。初次断言在刚跨 Cell 且 AOI 成员尚未变化时失败，检查现按真实玩家采样等待实际过渡。SLG 两个用例继续分别验证普通与 Sticky 的权威，因为只有本地配置声明 Sticky。新幂等场景的真实健康值为 100→90→90，规范版本推进一次，源事件报告一次实际提交。第二次游戏请求返回已完成回执，未要求产生额外的内核事件。

Chromium 可从 Playground 加载幂等预设，观察公开组件，点击相同 ID 重试后保持 Health 90。Test Lab 使用同一正式执行器复核原生提交及采样字段。专项和完整 15 项用例通过。CLI JSON、JUnit、Go Race 与 Chromium 原始记录在 `/private/tmp/worldfabric-v203-{suite,idempotent}.{json,xml}` 及 `/private/tmp/worldfabric-v203-{scenario-race,retry-browser,scenario-full-browser}.log`。

## V206 生产排空的实际发布节点

2026-12-04，Apple M4、darwin/arm64、Go 1.27.1、etcd 3.7.1 和 Chromium 159.0.8154.6。冻结树 `adc7cfcd5c793eb85c0aa553f0664b9b5c42028a` 执行 `make verify`。常规分布式包在 1040.710 秒后出现一个失败，`TestProductionManagementDrainsAWorkerThroughDurableStagedMerge` 超时等待 East 的原生发布；全程日志显示操作回执成功和新拓扑已提交。该轮因此未进入完整 Race 与 Vet。验收现在在退役前从两个真实 Worker 查询，按来源核对唯一原生发布、规范修订和拓扑版本。

```sh
go test -race -v -count=4 -run '^TestProductionManagementDrainsAWorkerThroughDurableStagedMerge$' ./tests/distributed
WF_STUDIO_DRAIN_RECOVERY_WRITER=1 go test -race -v -count=3   -run '^TestProductionManagementDrainsAWorkerThroughDurableStagedMerge$' ./tests/distributed
make studio-build
WF_STUDIO_DRAIN_RECOVERY_WRITER=1 WF_STUDIO_DRAIN_BROWSER=1 go test -race -v -count=1   -run '^TestProductionManagementDrainsAWorkerThroughDurableStagedMerge$' ./tests/distributed
```

默认的四次真实验收均由 East 发布。只对 East 的提交请求使用隔离测试代理并等待持久结果，三次复验均由实际 West 恢复循环提交。在真实 mTLS Chromium 的操作和审计均经配置的 East 连接，浏览器从独立授权的 West 观测连接找到同一次原生发布。测试确认规范拓扑 2、存储 revision 18、规范实体 Epoch 2；旧权威写入被拒绝，West 退出后 East 仍能接受新输入。单 Worker 连接下的原生事件范围仍为该来源。原始日志 `/private/tmp/worldfabric-v200-full-regression.log`、`/private/tmp/worldfabric-v206-drain-{repeat,alternate,alternate-browser,alternate-browser-rerun}.log`。

## V204 正常持久跨 Worker 移交场景

2026-12-04，Apple M4、darwin/arm64、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作树基于 `3cb9204`。每次运行使用新建的、受管的真实 etcd、Coordinator 及两个 Worker。

```sh
make studio-chaos-test
go run ./cmd/wfctl scenarios run -sandbox-binaries web/studio/.build/chaos   -id durable-cross-worker-handoff -junit /tmp/wf-handoff.xml
make studio-chaos-e2e
```

真实原始命令从 West 将已存在实体迁移到 East，空间和权威 Cell 一致推进，Epoch 由 1 到 2。West 源序列观察到 PREPARING、FROZEN、TRANSFERRING、COMMITTING、COMMITTED，East 源序列观察到 TARGET_READY、FORWARDING。不将独立来源排列当作总时序。同一 MigrationID 关联两分支。West 提交事件的 revision 12 与规范持久移交回执一致。真实 Trace 报告保留该事件的 SpanID，包含 `world.handoff`。重发同一输入后，原状态更新和移交的规范回执不变。六个步骤以 JSON 和 JUnit 核对，已用两种方式验证。临时集群通过实际进程关闭后的目录检查。

完整受管 Go Race 和 Chromium 分布式回归通过。Chromium 10 项覆盖正常移交、Worker 崩溃重启与持久定时器、Standby 接管与旧权威围栏、真实存储恢复、迁移中断、链路恢复、原玩家会话恢复及管理重新同步等。早期 Chromium 运行中，两个并发 Playwright 命令共享产物目录而使原成功的网关用例无法归档；分离输出目录后通过。新用例的事件与 Trace 摘要选择器也已按实际结构修正，最终浏览器打开真实 `world.handoff` Span 并导出 JUnit。原始 CLI、Go 与最终浏览器证据位于 `/private/tmp/worldfabric-v204-{handoff.json,handoff.xml,chaos-go.log,chaos-browser-final.log}`。

## V205 Chromium 合成阶段采样

2026-12-04，macOS 26.5、Apple M4 arm64、32 GiB、Go 1.27.1、Chromium 159.0.8154.6，工作树基于 `3cb9204`。

```sh
for round in 1 2 3; do
  WF_STUDIO_BENCH_COMPOSITOR=1 WF_STUDIO_BROWSER_REPORT="/tmp/studio-compositor-$round.json"     make studio-browser-benchmark WF_STUDIO_BENCH_ENTITIES=100000 WF_STUDIO_BENCH_MOVERS=10000       WF_STUDIO_BENCH_WIDE=1 WF_STUDIO_BENCH_LAYOUT=clustered
done
```

三次均退出 0。每次均接收完整 10,000 实体及实际紧凑 Delta。Chromium 独立采样 Viz DrawAndSwap、RasterTask、Skia 交换，逐项保留原时长数组，区别 Runtime Tick、浏览器地图 CPU 和 CDP JavaScript 堆。测试使用会话内有限跟踪，无已报告丢失。Trace 不需要增加 Runtime 或 Web 的生产代码。实际阶段范围、波动和预算见 [性能文档](performance-budget.md#v205-chromium-合成阶段)。原始报告与日志为 `/private/tmp/worldfabric-v205-compositor-{1,2,3}.{json,log}`。

## V207 实际 Chunk 元数据检查

2026-12-04，macOS 26.5、Apple M4、Go 1.27.1、etcd 3.7.1，工作树基于 `3cb9204`。

```sh
go test -race -short ./management/... ./internal/{managementhttp,meshnode} ./cmd/wfctl
go test -race -v -count=1 ./tests/distributed -run '^TestManagementInspectsDurableChunkThroughAuthorizedWorker$'
```

本地用真实 World 写入两个地图版本，在 HTTP 核对同坐标、版本及载荷长度，作用域不匹配和取消均被拒绝，原始载荷未被序列化。真实 West Worker 通过已有地图写入命令两次修改坐标 `(-2,1)`，East 经 mTLS Viewer 查询先读到版本 1 再读到版本 2。East 重启并发现新的实例标识后，独立的 wfctl 仍确认版本 2、47 字节。旧实例约束、跨 World 和缺少 Viewer 凭据的请求均被拒绝。原始日志 `/private/tmp/worldfabric-v207-chunk-{local,short-final,durable}.log`。

## V209 实体边界 Ghost 检查

2026-12-04，macOS 26.5、Apple M4 arm64、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作树基于 `3cb9204`。新的只读查询读取 Runtime 中已提交且未过期的边界 Ghost，使用真实供应代际、条带和拓扑修订。分布式测试先确认真实 West 持有 East 的副本，再核对修改后的投影版本和移出后的空副本。本地实时复制与独立支持的原生创建、更新、移除事件同时核对。原有测试还核对该副本不会进入 West 的规范发布，以及拓扑围栏和供应节点重启。

```sh
go test -race -count=1 -v ./tests/distributed -run '^TestNativeWorkerOwnsBoundaryGhostBeforeAnyObserver$'
make studio-ghost-hotspots-e2e
```

第一次 Chromium 运行实际发现启用 Gateway 和 Coordinator 时，`DiagnosticGroup` 声明了底层能力但未转发请求。补齐转发后专项通过。真实 Chromium 从 Profiler 的 West 热点查看同一实际 East 实体，在 Entity Inspector 确认 West 持有源、East 供应源和实际 Epoch。原始证据 `/private/tmp/worldfabric-v209-ghost-{short,distributed,browser,browser-rerun}.log`。

## V210 独立管理视口录制

2026-12-04，macOS 26.5、Apple M4 arm64、Go 1.27.1、Chromium 159.0.8154.6，工作树基于 `3cb9204`。通过现有权限从独立 Runtime Management 读取有界视口样本，生成与 Studio 相同的 v2 SHA-256 归档。真实内核测试在两个样本间通过现有命令移动同一实体，核对初始位置与实际变动，并确认错误实例和超时被拒绝。Chromium 让 wfctl 从真实移动的基准世界生成一帧 Snapshot 和三帧 Delta，先由 CLI 检查完整性，再由浏览器导入和定位最后一帧。同一实体的 Y 坐标连续增加，经 Go CLI 和 Python 独立 SHA-256 校验。采样上限为 512 可见实体、240 帧及 4 MiB 载荷。CLI 归档包含采样衍生事件，浏览器现场录制同时支持原生事件和指标。原始证据 `/private/tmp/worldfabric-v210-recording-{race,browser}.log` 与 `/private/tmp/worldfabric-v210-pw-recording/*/cli-recording.json`。

```sh
go test -race -count=1 ./recording ./cmd/wfctl
make studio-build
go build -o web/studio/.build/wfctl ./cmd/wfctl
WF_STUDIO_BROWSER_BENCHMARK=1 npm --prefix web/studio run e2e -- --grep 'imports a bounded wfctl recording'
```


## V211 独立管理读取与写锁期限

2026-12-04，macOS 26.5、Apple M4 arm64、Go 1.27.1、etcd 3.7.1，工作树基于 `3cb9204`。真实 Space 的索引在一次正常移动写入期间被测试门闩暂停。直接 HTTP 观察在两秒服务端期限返回 504，移动仍保持未提交，释放门闩后写入成功，下一次 HTTP 检查看到新位置。还核对 Go 取消、同名作用域或筛选拒绝、512 返回上限及 8,300 实体的真实密集空间。稀有过滤宽查询返回 `budget_exceeded`，精确小矩形仍返回唯一实体与准确 Space 总量。

本地既有集成同时核对跨越 JavaScript 53 位边界的实体分页、真实 AOI 离开、观察游标开立和关闭以及公开组件。持久双 Worker 集成用独立 East 管理 HTTP 核对 Worker、空间 Cell、Authority Cell、Kind、围栏 Epoch、样本来源与作用域失败，并在真实迁移、存储恢复之后核对权威、版本及公开组件。发布读锁争用的竞态回归同样核对 Worker 读取按期限退出。常规 Worker 页来自独立已发布投影，精确读可以达到较新的规范状态，不提供跨页同一时刻保证。Observer 范围为运行时声明的游标和区域保留集统计，以及获准的生命周期事件。原始证据 `/private/tmp/worldfabric-v211-management-{short-final,local-final,worker-final}.log`。

```sh
go test -race -short ./engine/world ./management/... ./internal/{managementhttp,meshreplica,ctxlock}
go test -race -count=1 -v ./management/local -run '^Test(Management(InspectionHonorsDeadlineDuringRuntimeWrite|ReadsCanonicalState)|StandardManagementQueryRejectsUnboundedCandidateWork)$'
go test -race -count=1 -v ./tests/distributed -run '^TestStudioManagementObservesDurableWorkers$'
```


## V199 持久双 Worker 四十五分钟

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1，工作树基于 `3cb9204` 加已验收的 V197。维持 V191 的固定负载，实际运行 2,700 秒，退出 0。两台持久 Worker、单 etcd、两个真实 Studio WebSocket、1,000 个实体、32 个移动输入及 8 个 AOI 查询每轮。

```sh
python3 tools/capacity.py --output /tmp/wf-persistent-45m --workers 2 --scenarios mmo   --entities 1000 --observers 8 --movers 32 --duration 45m --round-interval 2s --tick-hz 20   --tick-sample-ms 1000 --process-sample-ms 2000 --etcd-sample-ms 5000 --worker-runtime-sample-ms 5000   --seed 42 --timeout 3060 --revisioned-work-index --durable-sticky-ownership --mmo-setup-spawn-batch   --replica-spatial-index --parallelism 8 --etcd-retention-seconds 180 --studio-observation studio-live   --studio-viewport wide-motion --studio-viewport-fraction 0.5 --studio-consumers 2
```

1,350 轮中没有漏轮、中断或超时。43,200 次输入及 10,800 次 AOI 操作均无失败。两条连接各有一个完整 Snapshot，分别收到 10,799 与 10,798 条变化 Delta，峰值均为 238 个完整实体，没有截断。两个 Worker 各取得 539 个 Go 运行样本，etcd 有 540 个样本，五个进程分别有 1,323 个系统样本。采样错误及进程缺失均为零。时隙、真实操作计数和样本摘要分别从运行报告及独立原始记录核对，中位数按排序中点和统计函数核对。已用两种方式验证。原始报告及窗口固定说明位于 `/private/tmp/worldfabric-v199-persistent-45m/mmo-2` 和 `/private/tmp/worldfabric-v199-stability-window.txt`。与本机冻结回归及部分 Chromium 测试重叠。 [资源窗口及限制](performance-budget.md#v199-四十五分钟持久资源)


## V212 持久 Timer 已确认失败

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作树基于 `3cb9204`。真实 Worker 调度带实际当前版本约束的 Timer，另一已提交命令推进实体版本。等到期限，规范事务消费 Timer、保留 `skipped` 回执，失效命令没有写入组件或推进实体版本。旧 `timer.fired` 结算及新 `timer.failed` 按来源顺序可见，后者携带 `version_conflict`。两条事件与独立线性一致回执读取的修订相同，可打开实际执行 Span。浏览器按 Timer ID 精确选择，从真实失败记录打开 Trace Explorer，并核对既有结算行。首次浏览器断言同时指向类型选择项和事件行，限定事件行后通过。原始证据 `/private/tmp/worldfabric-v212-{persistent-timer-failure,timer-browser,timer-browser-final,timer-short}.log`。

```sh
make studio-build
WF_STUDIO_DURABLE_TIMER_FAILURE_BROWSER=1 go test -race -count=1 -v ./tests/distributed   -run '^TestPersistentTimerFailurePublishesCommittedDiagnostic$'
go test -race -short ./internal/authority ./management/...
```

## V208 冻结树全仓复验

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1。冻结从 `3cb9204` 派生的工作区，树对象 `160b0c9ffb63a8a1e8c6ee0866b9b70e6de8e1c5`。包含正常持久跨 Worker 回归场景、生产 Trace 与双来源确认排空原生发布的 V206 修正。V200 的单来源断言失败记录保留。此次 `make verify` 退出 0。普通分布式包耗时 994.204 秒，Race 分布式包耗时 974.742 秒，最后执行 `go vet ./...`。验收使用真实 Runtime、Worker、Gateway、Coordinator 与持久 etcd 测试夹具。其余较新的功能以独立证据跟踪。复现时以同一工作树执行 `make verify`。原始输出 `/private/tmp/worldfabric-v208-full-regression.log`，冻结树定位 `/private/tmp/worldfabric-v208-frozen.path`。

## V214 生产受控观测录制

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作树基于 `3cb9204`。独立持久双 Worker 的 West 开启单次受控录制。真实已发布实体进入 wfctl 保存的一帧 Snapshot 和三帧 Delta。HTTP 拒绝 Viewer、无令牌、错误实例、其他 World 或 Space、不一致确认和目标 Worker。两个同时提交的真实请求分别成功及限流。首次并发验收先于实体发布，因 Worker 未完成标准投影而返回不可用。用独立 Snapshot 等待真实发布后复验通过。关闭启动开关并换代后，即使原动作配置仍在，当前实例也不再开放路由。

Production Chromium 使用两张不同客户端证书。具备连接读权限但无录制授予的 Operator 直接调用得到 403。授予主体在 World Administration 复述目标后取得真实归档。浏览器独立验 SHA-256、跳转到 Replay、定位末帧、选中真实 Worker 的原实体。Studio 持久审计保存目标及完成状态，未写入归档。Worker 审计日志也保留动作、主体及请求标识摘要。原始证据 `/private/tmp/worldfabric-v214-recording-control-{short,cli,studio,real-final,browser}.log`。

```sh
go test -race -short ./management/... ./internal/managementhttp ./internal/studio ./recording ./cmd/wfctl ./cmd/worldd
make studio-build
WF_STUDIO_MANAGED_RECORDING_BROWSER=1 go test -race -count=1 -v ./tests/distributed   -run '^TestProductionManagementCapturesOnlyConfirmedDurableViewport$'
```

## V217 独立管理归档依赖

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1，工作区基于 `3cb9204` 加 V214。首次全量 Studio 检查拒绝 Runtime 进程依赖工具层 `recording`。共享的 v1 观测归档编解码、采样、完整性检查和原测试迁入独立 `management/observationarchive`，只使用正式 Management 与基础类型。原 `recording` 入口保留调用兼容。原依赖检查规则保持原样，再次执行返回零违规。实际观测样本、归档完整性和受保护入口的聚焦 Go Race 全部通过。原始输出 `/private/tmp/worldfabric-v216-studio-test.log`、`/private/tmp/worldfabric-v217-{architecture,archive-short}.log`。

```sh
python3 tools/studio_architecture.py
go test -race -short ./management/... ./recording ./cmd/{worldd,wfctl} ./internal/{managementhttp,studio}
```

## V213 持久回执和压缩历史对照

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1，工作树基于 `3cb9204`。独立真实双 Worker 和 etcd，依次运行同规模、同随机种子、同双 Studio 配置的四分钟和八分钟两轮。V199 命令的其余项保持一致，分别指定 `--duration 4m`、`--duration 8m`，并追加 `--etcd-receipt-inventory`。输出目录分别为 `/private/tmp/worldfabric-v213-inventory-4m` 和 `/private/tmp/worldfabric-v213-inventory-8m`。该选项仅在运行前后对本次创建的 etcd 读取同一修订的活跃键，不在负载窗口内枚举。通过独立计数和有上界的有序遍历核对，报告只保留数量及编码字节，不保留实际键值。

四分钟完成 120 轮、3,840 次真实输入、960 次实际 AOI 读取，八分钟完成 240 轮、7,680 次真实输入、1,920 次实际 AOI 读取，均无错误。结果分别保留 3,840 和 7,680 条业务回执，键值分别占 2,088,849 B 和 4,179,679 B。两轮均只有 1,000 个规范实体及零迁移终态新增。八分钟运行中 etcd 完成实际历史压缩至修订 8,974，压缩 103,805 个历史项，仍保留全部 7,680 条实时业务去重回执。数量与字节由独立整数计算和原始 JSON 提取核对。已用两种方式验证。

```sh
python3 -m unittest discover -s tools -p 'capacity*test.py'
```

容量工具回归退出 0。原始 `durable-inventory.json`、Bot 报告及 etcd 压缩日志均保留。此实验量化活跃业务键实际构成，存储映射页占用还需独立测量。

## V219 生产入口安全复验

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，工作树基于 `3cb9204` 加 V217。实际运行隔离持久 Worker、两套独立集群、正式 Production mTLS Studio 及 Sandbox。当前实现范围中，直接 HTTP 拒绝未授予的操作，隔离同 World 名与实体/命令 ID，错误证书和异常 Origin 不能连接。并发名额限定主体和动作，断开后复用。实际已认证 Operator 对 Chaos、Load 和 Sandbox 路由直接请求均被拒绝。两套持久集群的相同输入 ID 独立生成可区分业务回执。实际拓扑取消、明确实体移除、排空、Sticky 权威卸载、限时 Trace 和正式观测录制保持各自授权和审计。

```sh
go test -race -count=1 ./internal/managementhttp ./internal/studio ./scenario/sandbox
make studio-production-e2e
make studio-production-control-e2e
WF_STUDIO_TRACE_CAPTURE_BROWSER=1 go test -race -count=1 -v ./tests/distributed   -run '^TestProductionManagementCapturesTracesOnlyInAuthorizedWorkerWindow$'
WF_STUDIO_MULTI_CLUSTER_BROWSER=1 go test -race -count=1 -v ./tests/distributed   -run '^TestProductionStudioSeparatesTwoDurableClusters$'
WF_STUDIO_MANAGED_RECORDING_BROWSER=1 go test -race -count=1 -v ./tests/distributed   -run '^TestProductionManagementCapturesOnlyConfirmedDurableViewport$'
```

上述命令退出 0。基本 Production 的六项 Chromium 通过，四项持久正式动作、限时 Trace、独立集群和受控录制分别通过真实浏览器验收。同期 `make studio-test` 和本地真实 Chromium 十五项通过。原始报告 `/private/tmp/worldfabric-v217-{studio-test,local-browser,production-browser,managed-browser}.log`、`/private/tmp/worldfabric-v219-{security-race,production-control,production-trace,production-two-clusters}.log`。新开放操作及目标需要各自的安全验收。测试只操作本次构建的隔离资源。

## V220 源 Worker 退出后的移交

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1，工作树基于 `3cb9204`。真实 East 持久处理 Ready，其 HTTP 应答在测试代理处暂缓。停止实际 West Worker 后释放应答，原客户端收到失败。没有新的客户端命令时，East 通过真实运行路径取得权威并发布实体。三轮 Go Race 均通过。单一 East 管理来源的实际 Ready 序号为 2，提交为 6。Epoch 推进为 2，持久移交与命令回执均指向修订 12。独立检验原生包络与规范事务，并从游戏投影核验目标真实发布。已用两种方式验证。原输入在 East 和重启后的 West 分别重试，返回同一权威 Epoch。独立目标恢复的原生发布保留 MigrationID 和 CommandID，未附加不存在的请求 Trace。日志 `/private/tmp/worldfabric-v220-native-interruption.log`。

```sh
go test -race -count=3 -v ./tests/distributed -run '^TestSourceDeathAfterDestinationReady$'
```

## V221 批量移交真实提交

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1，工作区基于 `3cb9204`。依次运行真实 Ready 应答丢失、旧批量 Ready 端点回退、激活通知拒绝。两轮 Go Race，每轮三个独立双 Worker 场景。每个场景有五个同一 Tick 的真实成员。对每项同时独立读两个管理源，原生 COMMITTED 恰好一次，Epoch、目标 Cell、MigrationID 和规范修订与线性一致持久终态相同。六个场景合计三十项，按场景轮数和各成员验证独立核对。已用两种方式验证。激活通知遭拒时仍逐个验证目标实际公布原生确认，未来定时器保留，未因重试推进两次。见 `/private/tmp/worldfabric-v221-batch-native.log`。

```sh
go test -race -count=2 -v ./tests/distributed -run '^TestBatchMotionHandoffPeerFaults$'
```

## V218 真实 etcd 文件映射

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1，基于 `3cb9204` 的隔离工作区。使用 V199 同规格命令，将窗口改为 `--duration 12m --timeout 850` 并追加 `--etcd-mapping-sample-ms 10000`。只采本次实验创建的 etcd 后端文件映射，报告页级统计。实际运行 360 轮，11,520 次输入及 2,880 次 AOI 查询均成功，一轮跨过分配时隙。两条实时 Studio 流在约 593 秒比较窗口中断，分别收到 2,258、2,264 条变更增量，均无截断。全命令退出 1。资源记录保留两次 `ps` 超时和一次 `vmmap` 超时。样本从独立进程映射、etcd metrics 和进程 RSS 获取。中位数分别用排序中点和统计函数核算。原始报告 `/private/tmp/worldfabric-v218-mapped-stability-12m/mmo-2`。[分窗结果](performance-budget.md#v218-持久后端文件映射)

## V222 持久 Management 与 Studio 分层

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1，基于 `3cb9204` 的隔离工作区。四个真实 Worker、同一实际中心宽视口、同一持久工作负载，正反顺序复现。直接 Management 对照由独立 v1 客户端并发轮询各 Worker，校验来源及实例、真实实体 ID、无重叠、无截断和数据真实变化。用 Worker 注册和 Bot 报告复核样本。以下命令每次使用独立输出目录。A 依表顺序，B 反向。

```sh
python3 tools/capacity.py --output /tmp/wf-v222-ARM --workers 4 --scenarios mmo \
  --entities 10000 --observers 8 --movers 32 --duration 20s --round-interval 500ms \
  --tick-hz 20 --tick-sample-ms 1000 --process-sample-ms 1000 --seed 42 --timeout 180 \
  --revisioned-work-index --durable-sticky-ownership --mmo-setup-spawn-batch \
  --replica-spatial-index --parallelism 32 --studio-observation PHASE OPTIONS
```

将 `PHASE` 依次换成 `runtime-only`、`management-idle`、`management-active`、`studio-live`。`runtime-only` 的 `OPTIONS` 为空。其余阶段追加 `--studio-collection off`，`studio-live` 再追加 `--studio-viewport wide`。真实两 Worker 短探针及 124 项容量工具测试均通过。八臂均完成 40 轮和全部实际输入、AOI 操作，无命令错误。第一组 Studio 有三轮超出固定时隙，该臂退出 1，其余七臂退出 0。CPU 百分比按整数比例和浮点除法交叉核对。使用同机开发验收环境，期间有其他回归。原始报告及故障记录 `/private/tmp/worldfabric-v222-{a,b}-*/mmo-4`。[分项资源与时隙](performance-budget.md#v222-四-worker-逐层隔离)


## V223 SLG 玩家雾视图

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium 159.0.8154.6，基于 `3cb9204` 的隔离工作区。真实 SLG Profile 的部队相机使用实际行军插值、所有权和现有可见性规则。行军前玩家能看到自己的港口。行军后中立铁矿进入视野，港口离开。敌方城市在移动后的相机矩形内，仍未进入玩家响应和原生 AOI。独立 Management 事件核对同一观察引用、原生来源、开立与关闭、无变更无重复以及取消未推进序列。最初的验收预期敌方城市在空间范围内即可见，实际 Profile 规则通过后修正为同时核对中立进入与敌方隐藏。在 Chromium 切回管理视图后，两条原生 AOI 的事件详情持有同一引用。适用 Studio 进程内 SLG 场景。原始日志 `/private/tmp/worldfabric-v223-slg-fog-{go,browser-fixed,full-studio}.log`。

```sh
go test -race -short ./scenario/standard -run '^TestSLGTroopFogViewPublishesAuthorizedMembership$' -count=3
make studio-test studio-e2e
```

## V224 World Explorer 真实地图操作

2026-12-04，Apple M4、macOS 26.5、Chromium 159.0.8154.6，基于 `3cb9204` 和 V223。真实本地 MMO Runtime、独立 Studio 进程与 Web。用实际滚轮、指针拖动、键盘框选和清除，验证本地地图设置。缩放后实际小地图重绘。独立观察浏览器 WebSocket，从真实 Snapshot 确认平移、缩放和 Fit 改变了服务端视口。按真实实体 ID 精确查找并启用跟随，发送真实 MMO 东移动命令。实体从 West 迁移到 East，收到新的视口 Snapshot，中心实际向东更新。未注入页面状态或伪造 Socket。单项目退出 0，原始日志 `/private/tmp/worldfabric-v224-explorer-browser.log`。

```sh
make studio-build
cd web/studio
npx playwright test tests/live.spec.ts --grep 'pans, zooms, box selects'
```

## V215 最近一次冻结树全仓复验

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1 和 etcd 3.7.1。基于 `3cb9204` 的隔离索引树 `9d9f9cdf8ed7f2fddf1a27480cb4ac784c797b5d`，含原生持久 Timer 条件失败、独立查询的分页和超时、Ghost 检查及受控录制入口。自冻结目录执行 `make verify`，最终退出 0。全部仓库普通测试、竞态测试和 Go vet 通过，分布式包分别耗时 1,072.719 s 和 1,156.737 s。与持久资源采样、浏览器及后续开发试验同机交错。V217 归档独立依赖和后续功能另有各自验证记录。冻结目录及树记录 `/private/tmp/worldfabric-v215-frozen.path`，原始日志 `/private/tmp/worldfabric-v215-full-regression.log`。

## V225 正式生产拓扑目标替换

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，隔离工作区基于 `3cb9204`。真实暂存拓扑分裂已转存 64 个实体，目标 Worker 实际退出。运行独立 Production mTLS 的 Management API 和 wfctl。原目标成员尚活跃时返回 409。成员真实租约到期后，错误 Cell 仍返回 409。替换由同 Cell 的已注册备用 Worker 完成。正式能力只向获明确动作授权的身份发布，直接核对仅获取消权限的 Operator、Developer、Viewer、不同 World、错误运行实例和确认不匹配均被拒绝。

规范拓扑及发布门核对重暂存与最终版本。64 个实体保留逻辑 ID，实际注入命令的实体保留业务组件、已提交命令和待执行 Timer。原写入者的旧围栏仍拒绝。Management 和旧 Mesh 正式入口均能重新查询同一操作结果，同时重放原方案维持规范拓扑。浏览器两层权限已通过，包括直接越权和错误确认，并从正式操作进入实际 East 节点检查。Studio 重启后保留同一审计 ID 和动作结果。首次扩展浏览器用例发现入口在前端查找的能力名与 Runtime 声明不同，改为正式集群拓扑能力后复验通过。正式 Workspace 构建、依赖审计与原有四种生产控制均退出 0。原始日志 `/private/tmp/worldfabric-v225-retarget-{native,browser,short,final-build}.log` 和 `/private/tmp/worldfabric-v225-combined-production-control-fixed.log`。

```sh
go test -race -timeout=4m -count=1 -v ./tests/distributed   -run '^TestStagedGeometrySplitRetargetsAfterTargetLeaseExpires$'
make studio-test studio-production-control-e2e
```

## V226 生产 mTLS 真实宽视口

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1，工作树基于 `3cb9204`。使用 V222 的四 Worker `studio-live` 宽视口命令，同一组输入与 AOI。在两个处理顺序中分别用普通 HTTP 和追加 `--studio-tls` 的 Production 连接。只对本次真实隔离进程创建临时证书。每个上游持有自己的作用域令牌，Studio 观察者另持 Viewer 证书，无证书请求被拒绝。探针从实际连接核对 TLS 1.3 和 `TLS_AES_128_GCM_SHA256`，分别记录 WebSocket 应用数据与底层 TCP 读写。四臂均退出 0，全部输入、AOI、取样窗口和固定时隙通过。TCP 接收差额及比例使用整数分数和高精度十进制各复算一次。资源、帧、Bot 定时和进程分别保留。短冒烟及 124 项容量工具测试通过。原始报告路径 `/private/tmp/worldfabric-v226-{a,b}-{http,mtls}/mmo-4`，运行次序 `/private/tmp/worldfabric-v226-transport-plan.txt`。[分项开销](performance-budget.md#v226-宽视口-production-mtls-的实际字节)

## V227 归档路径同步与再冻结

2026-12-04，实际工作区首次重新冻结得到树 `f88f98555e493b4295b12e0fa5f53f15d26e6eb8`。`make verify` 在普通测试编译阶段退出 2。归档移动后的新代码和公开兼容包装均正确，但同步时遗留了旧目录下的 `capture.go`、`capture_test.go` 和 `observation_test.go`，导致公开符号重复和原有包私有类型未定义。逐文件核对三个旧文件与新 Management 包副本只有 package 声明不同。清理三个重复文件，保留归档、原测试与兼容入口。从实际工作区执行归档专项与重新冻结，后续完整结果单列。初次失败日志 `/private/tmp/worldfabric-v227-full-regression.log`。

## V228 真实区域 Ghost 生命周期

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1、Chromium 159.0.8154.6，隔离工作区基于 `3cb9204`。真实 Gateway、两个持久 Worker、独立 Studio 和 Management。East 提供 NPC 副本，West 启用精确实体诊断。匿名查询触及实际远端实体，原生区域 Ghost 数为零。两个玩家观察共用一份实际区域持有，读取同一个原生创建，首个玩家离开保持托管。正式 East 移动后，收到原生更新。最后一个观察者离开后，独立确认 West 和 East 的持有计数归零，再读取原生移除。三个事件的实际视图版本为 1、2、2，来源为 West，供应为 East，使用同一隐藏内部租约的不透明引用。Chromium 从任一原生详情进入同一持有的三个事件。原有 East 重启后重同步和 West 崩溃后供应方过期验收通过。采集可选且按实体 ID 设上限，原生记录使用现有有界 Journal。未配置的实体与匿名 LRU 生命周期不发布这一诊断。原始日志 `/private/tmp/worldfabric-v228-regional-replica-{runtime,browser,short}.log`。

```sh
make studio-build
WF_STUDIO_REGIONAL_REPLICA_E2E=1 go test -race -timeout=4m -count=1 -v ./tests/distributed   -run '^TestSupplierReplicaLeasesFollowNativeGatewayObservers$'
```

## V229 真实 Metal 渲染与进程驻留

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium 159.0.8154.6，基于 `3cb9204` 的独立 Runtime 与 Studio。两组反向顺序比较软件和硬件路径，再附独立进程 RSS 读数复跑全部四臂。Chromium CDP 和实际地图 WebGL Canvas 共同鉴别设备。Metal 臂均显示 Apple 设备、实际启用 GPU 合成与光栅。渲染和 GPU 进程的 PID 由同一浏览器 CDP 获取，并用系统 RSS 核对。两轮实验每次均测得以正式 Management 提供的真实万实体视口及实际移动。Compositor Trace 的计数和 P95 从原始完成阶段计算，使用排序秩和计数条件交叉核对。回调率按原始窗口以浮点与十进制各复算。全部运行退出 0。原始报告位于 `/private/tmp/worldfabric-v229-{a,b}-{software,metal}.json` 与 `/private/tmp/worldfabric-v229-memory-{a,b}-{software,metal}.json`。

```sh
WF_STUDIO_BENCH_GPU=metal WF_STUDIO_BENCH_COMPOSITOR=1 make studio-browser-benchmark \
  WF_STUDIO_BENCH_ENTITIES=100000 WF_STUDIO_BENCH_MOVERS=10000 \
  WF_STUDIO_BENCH_LAYOUT=clustered WF_STUDIO_BENCH_WIDE=1
```

普通软件对照使用 `WF_STUDIO_BENCH_GPU=swiftshader`。唯一性能用例由独立 Playwright 模式运行，也可通过 `--grep 'records Chromium frame cadence'` 选定。与本机冻结引擎回归并行。保留实际浏览器 CPU 变化、各阶段和进程内存差异。 [采样结果与限制](performance-budget.md#v229-chromium-实际-metal-与内存)

## V230 真实存储链路故障和原生接管

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1，隔离工作区基于 `3cb9204`。真实中断 West 到存储的 TCP 连接，保留原 West 进程和健康接口。确认隔离期间真实事务及成员续租均被截断。通过独立 Standby Management 源，从此前同代际游标精确读取有序的 `worker.membership.lost` 和 `authority.standby.takeover`，并同时确认原 West 的服务进程仍可达。两条原生事件核对真实事件时间、同一规范变更 ID、拓扑版本 2、备用节点及真实 `member_absent` 原因。Management 实体详情读到与规范行一致的 Epoch 2。恢复链路后旧进程退出，新进程的启动事件携带实际新成员身份。独立规范行、日志和旧写入拒绝证明状态保持，重试仅产生一次启用后的持久结算。三轮竞态均通过，共 9 次实际续租请求均被阻断。原始日志 `/private/tmp/worldfabric-v230-native-standby-partition.log`。

```sh
go test -race -timeout=4m -count=3 -v ./tests/distributed   -run '^TestAutomaticStandbyFencesLiveWorkerAfterStoreLinkPartition$'
```

## V231 四 Worker 网络与进程实测

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1，工作树基于 `3cb9204`。以 V222 的四 Worker `studio-live` 宽视口复现命令增加 `--studio-tls --worker-runtime-sample-ms 2000`。每个 Worker 发布实际累计服务连接字节和副本应用负载，同时从操作系统读取匹配 PID 的 CPU 时间与 RSS。独立 mTLS Management 路径提供 Go 运行时活堆。每个测量仅取工作量时间窗内完整样本。四个增量窗都覆盖实际工作时段约 95%，从原始首尾累计值及整数分数重新核对字节速率。CPU 时间、活堆中位数分别复核。已用两种方式验证。报告记录 40 轮全部完成，无错过、提前结束或超期，Studio 观察 2,431 个最大可见实体、79 条变化 Delta。实际命令退出 0。125 项容量工具单元测试通过，包含超过 2^53 的计数和重置检测。原始输入、传输及资源报告位于 `/private/tmp/worldfabric-v231-worker-network/mmo-4/`，容量日志为 `/private/tmp/worldfabric-v231-worker-network-tests.log`。[V222 复现参数](#v222-持久-management-与-studio-分层) [测量值与范围](performance-budget.md#v231-四-worker-实际资源与网络)

## V233 Gateway 待认领实体与系统定时器

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1，隔离工作树基于 `3cb9204`。在实际 Gateway、两个 Worker 与 etcd 中截断首次 Gateway 响应，再启动真实 Gateway。East 源以同一规范 revision 发布原生 `entity.created` 和 `timer.scheduled`。正式认领产生与规范更新 revision 一致的 `timer.cancelled`。另一个实体的到期发生时 Gateway 已停止，West 在实际截止时间后产生同修订的 `entity.deleted` 和 `timer.fired`，并报告 `applied`。原生事件中的实体、来源、代际、序号、系统定时器范围及真实截止时间逐一对照。认领、原会话和过期请求重试均无重复事件。首次测试编译发现分页字段写错，改用 v1 的 `More` 后三轮真实多进程 Race 均通过。日志 `/private/tmp/worldfabric-v233-gateway-join-native{,-fixed}.log`。

```sh
go test -race -timeout=5m -count=3 -v ./tests/distributed -run '^TestGatewayRecoversUnclaimedJoinAfterResponseLossAndRestart$'
```

## V234 逐项契约追踪校验

2026-12-04，Apple M4、macOS 26.5，隔离工作树基于 `3cb9204`。逐条验证对应契约锚点与原文，检查所有实际列表条目、产品能力表、性能测试维度表及矩阵字段表均有独立编号。第 4.1 节的历史仓库基线和契约中的格式示例按原契约语义处理。负向测试删除性能表中的某项，或改变原生实体生命周期的契约原文，两者均被拒。状态和证据索引检查仍通过。日志 `/private/tmp/worldfabric-v234-acceptance-structure.log`。

```sh
python3 -B tools/studio_acceptance.py
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tools -p studio_acceptance_test.py -v
```

## V235 etcd 端点故障后的 Watch 完整性

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1。冻结树 `2ba4c8d` 的 `make verify` 在真实三成员 etcd 的端点失联用例中失败，退出 2。仍可读到已提交的 Epoch 2 与跨 Worker 行军结果。验收当时只接受旧 Watch 流报告增量删除。重跑原用例五轮通过。修订添加计数器记录实际新读且经证明的线性一致清单，重新验收时需要先证实源有实际实体、迁移后继续获得新 Watch 证明、源的真实实体数归零，并出现可测量的增量删除或完整清单重建。不中断的独立用例继续要求增量删除。两用例各跑五轮 Race，全部退出 0。端点故障轮次均实测新的完整清单及真实增量删除。原始日志 `/private/tmp/worldfabric-v227-corrected-full-regression.log`、`/private/tmp/worldfabric-v235-watch-{repro,fixed-race}.log`。全仓冻结版本重新执行普通、竞态和 Go vet。

```sh
go test -race -timeout=6m -count=5 -v ./tests/distributed -run '^TestNativeSLG(WatchRecoversAfterEtcdEndpointLoss|ArrivalUsesCompleteWatchInventory)$'
```

## V239 百万实体与真实 Studio 视口

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1，工作区基于 `3cb9204`。专用本地 `wfctl` 运行可选百万实体实验。默认命令拒绝该规模并退出 2。资源允许标记不进入 JSON，覆盖反序列化边界的短竞态测试及实际 Studio 和 wfctl 回归均退出 0。带显式开关的两次实际运行均退出 0。每次使用真实 World、Management HTTP 和 Studio WebSocket，核对全部实体总量、实际 Tick、真实移动轨迹、Runtime AOI 和视口边界。两轮均完成五阶段。实时 Studio 各收到一个完整 Snapshot 和五条 Delta，观测界限为 100 个实体。使用 jq 与独立 Python 读取原始结果核对规模、连接、样本和帧。已用两种方式验证。日志和原始输出为 `/private/tmp/worldfabric-v239-million{,-repeat}.{json,log}` 及 `/private/tmp/worldfabric-v239-million-short.log`。

```sh
go build -o /tmp/wfctl ./cmd/wfctl
GOMEMLIMIT=3GiB GOMAXPROCS=2 /usr/bin/time -l /tmp/wfctl benchmark run \
  -allow-million-entities -studio-stream -entities 1000000 -visible 100 -movers 100 \
  -observers 2 -aoi-radius 24 -consumers 1 -duration-ms 1500 -interval-ms 250 -seed 42
```

[采样结果及运行范围](performance-budget.md#v239-可选百万实体本机对照)

## V241 Linux 场景报告与隔离端口

2026-12-04，OrbStack Linux arm64 容器，`golang:1.23.0-bookworm` 按 `go.mod`，etcd 3.7.1 来自工作流固定镜像。首轮镜像访问 Go 模块代理超时，第二轮从经过 `go.sum` 校验的本地模块缓存供给依赖，再关闭容器外部网络。Linux 全仓短回归、Gateway 会话和真实 etcd Watch 定向 Race 以及 Go vet 均退出 0。该轮一次 `worker-link-recovery` 的 West 在就绪前退出。启动诊断后的原逻辑多轮均完成，首次退出的具体原因未确定。发现沙盒在启动前会释放已选端口，导致后建立的 Relay 或同机进程可能取得这些地址。现在保留端口直到对应子进程启动，清理时释放未启动角色的端口。短竞态测试实际尝试绑定受管地址，并验证释放。

沙盒修订后的冻结树为 `6a2bbeb8f9a729eef2eb681cacf3ef1e5530ae2f`。固定 Linux 工具链中生成普通 Studio CI 指定的五套 JSON 和 JUnit 报告。均退出 0，包含真实本地套件、性能冒烟、双 Worker 命令链路恢复、持久移交和原 Gateway 会话跨节点故障。逐一核对工作流上传配置中的文件名、文件内容、70 个 JSON 步骤 ID 和 JUnit 用例。Ruby 的工作流与 JUnit 计数及 Python 的场景和步骤身份分别复核。已用两种方式验证。原始启动记录和 Linux 初次输出在 `/private/tmp/worldfabric-v237-linux-ci/`，通过的工作树与报告在 `/private/tmp/worldfabric-v241-linux-ci/`。运行证据范围为本机 Linux；托管 CI 本次尚未投递。

```sh
make studio-chaos-binaries
go test -race -short ./scenario/sandbox ./scenario/load ./cmd/wfctl
go run ./cmd/wfctl tests run -suite local-regressions -junit studio-scenario-results.xml > studio-scenario-results.json
go run ./cmd/wfctl scenarios run -id performance-regression -junit studio-performance-smoke.xml > studio-performance-smoke.json
go run ./cmd/wfctl scenarios run -sandbox-binaries web/studio/.build/chaos -id worker-link-recovery -junit studio-distributed-scenario.xml > studio-distributed-scenario.json
go run ./cmd/wfctl scenarios run -sandbox-binaries web/studio/.build/chaos -id durable-cross-worker-handoff -junit studio-handoff-scenario.xml > studio-handoff-scenario.json
go run ./cmd/wfctl scenarios run -sandbox-binaries web/studio/.build/chaos -id gateway-session-after-worker-failure -junit studio-gateway-scenario.xml > studio-gateway-scenario.json
```

## V242 Chromium 隔离沙盒复验

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1 与 Chromium。当前工作区基于 `3cb9204`，真实隔离 Sandbox 启动 Worker、Gateway、Coordinator 和存储。Go 的完整 Sandbox 及 Studio Race 用例和十项 Chromium 用例均通过。执行 Worker 崩溃、备用接管、真实存储失联、源 Ready 应答故障、East 命令链路故障及原 Gateway 会话恢复。真实分布式 Test Lab 导出结果、Trace 及原生事件。Load Lab 跑通真实 Mesh 基准、报告历史与结束时关闭所属进程。日志 `/private/tmp/worldfabric-v242-chaos-browser.log`。

```sh
make studio-chaos-test studio-chaos-e2e
```

## V243 持久 Mesh 工作空间复验

2026-12-04，基于 `3cb9204` 的当前工作区，Apple M4、macOS 26.5、etcd 3.7.1、Chromium。独立 Studio、两个持久 Worker、etcd、Gateway 和 Coordinator。Chromium 实际验证权威移交及 Inspector、原生事件和 Trace 联动、双来源拓扑和指标、不同 Worker 的视口分布、原生事件环覆盖及重新同步、真实计时器与 RPC 压力、空间密度、Profiler 历史窗口及持久命令回执。通过 11 项，专门的边界 Ghost 模式按测试条件跳过，已有实际供给版本和浏览器证据另见 V209、V228。命令退出 0。日志 `/private/tmp/worldfabric-v243-mesh-browser.log`。

```sh
make studio-mesh-e2e
```

## V245 本地工作空间复验

2026-12-04，基于 `3cb9204` 的当前工作区，Apple M4、macOS 26.5、Chromium。通过本地 Sandbox、实际独立 worldd 和独立 Studio Server，复验使用真实命令的 MMO 与 SLG、场景套件和自定义场景、历史和 Replay、可取消性能实验、视口查询、框选、跟随及实际重连。包含真 SLG 雾视图和原生 AOI 进入、离开事件。17 项通过，命令退出 0，`/private/tmp/worldfabric-v245-local-browser.log`。

```sh
make studio-e2e
```

## V244 正式拓扑发布和持久回执

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1 和 Chromium，隔离工作区基于 `3cb9204`。真实生产 mTLS 管理端点、Coordinator、两个权威 Worker 加一个中间 Cell 新 Worker。通过正式命令发布从版本 1 到版本 2 的布局。核对实体从 West 交给 Middle、Epoch 到 2、原实体状态和定时器保留、原命令回执可读、旧权威写入被拒。相同方案重试复读同一回执，规范实体 revision 保持。只获取消、替换或 Viewer 权限，或者提交过期实例、未确认的边界、错误拓扑版本时，变更均被拒。真实 Chromium 使用第二层单独授权，填写已审阅布局并明确确认；另一 Operator 直接调用仍为 403。Studio 重启后使用同一审计 ID、摘要和规范发布版本。独立正式 API/CLI 两轮 Race、Chromium 与已有替换用例的组合 Race、Management/Studio 短测和 Web 构建均退出 0。日志 `/private/tmp/worldfabric-v244-topology-{apply,browser,studio-short,web-build}.log`。

```sh
go test -race -timeout=5m -count=2 -v ./tests/distributed -run '^TestProductionManagementPublishesAuthorizedDurableTopology$'
make studio-production-control-e2e
```

## V246 Production 控制组合回归

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1 与 Chromium，工作树基于 `3cb9204`。使用 `make studio-production-control-e2e` 同时覆核真实生产权限和六个实际持久控制夹具。真实管理工作空间执行暂存拓扑取消、失效目标替换、Sticky 权威卸载、安全排空、指定实体删除及新拓扑的审阅和发布。逐项核对真实控制后果、权限拒绝与规范回执。命令退出 0。日志 `/private/tmp/worldfabric-v246-control-combined.log`。

## V248 真实锚定计划和原生计时器

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1，隔离工作区基于 `3cb9204`。真实 Event Driven Worker 用实际独立 etcd 执行锚定计划。已获确认的原生计划写入、调度及后续取消对应独立持久回执和规范行修订，同次调度与提交共享实际 Trace 和状态版本。相同计划重试实际重放。修改同 ID 的请求返回 409，产生有 Trace 的 `operation_conflict`，不改变已提交行。按 `operation=plan` 与 `operationId` 查询有来源的接受、提交、重放和拒绝事件，再按实际 TimerID 核对调度和取消。正式进程指标确认两次锚定提交、一次重放和一次冲突，回退计数为零。三轮真实多进程 Race 均通过。日志 `/private/tmp/worldfabric-v248-anchored-native-timer-fixed.log`。

```sh
go test -race -timeout=5m -count=3 -v ./tests/distributed -run '^TestNativeAnchoredPlanEmitsDurableTimerLifecycle$'
```

## V232 持久双 Worker 只读稳态

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1，隔离工作树基于 `3cb9204`。先短冒烟，通过相同视口契约，再运行 35 分钟固定只读负载。实际双 Worker、1,000 个持久实体、八个正式 MMO AOI、零主动移动输入，每两秒一轮。两条独立 Studio WebSocket 各收到 1 帧完整 Snapshot 和 8,399 条同流连续 Delta。Delta 均无实体变化或截断。共完成 1,050 轮、8,400 次 AOI，所有固定时隙达标，命令退出 0。持久盘点确认结束时存有原始 1,000 条实体行和零业务回执。三次系统进程 RSS 取样超时，使全窗资源报告标记 `partial`。预先登记的三个等长分析窗口无采集失败。使用统计库和排序中位数各复算一次，并核对原始调度与流日志。已用两种方式验证。运行计划为 `/private/tmp/worldfabric-v232-static-stability-plan.txt`。原始报告为 `/private/tmp/worldfabric-v232-static-stability/mmo-2/`。

```sh
python3 tools/capacity.py --output /tmp/wf-static-stability --workers 2 --scenarios mmo \
  --entities 1000 --observers 8 --movers 0 --duration 35m --round-interval 2s \
  --tick-hz 20 --tick-sample-ms 1000 --process-sample-ms 2000 --etcd-sample-ms 5000 \
  --worker-runtime-sample-ms 5000 --seed 42 --timeout 2460 --revisioned-work-index \
  --durable-sticky-ownership --mmo-setup-spawn-batch --replica-spatial-index --parallelism 8 \
  --etcd-retention-seconds 180 --etcd-receipt-inventory --studio-observation studio-live \
  --studio-viewport wide-motion --studio-viewport-fraction 0.5 --studio-consumers 2
```

[首中末窗口及写入对照](performance-budget.md#v232-持久只读对照的资源曲线)

## V251 独立 Gateway 原生 AOI

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1，隔离工作区基于 `3cb9204`。启动真实独立 `gatewayd` 和该进程运行的 World。公开加入接口实际生成两个玩家。观察者先收到目标的真实可靠进入帧，随后确认序号。目标玩家发出实际移动输入离开观察半径，观察者收到可靠离开帧。独立 Management 读取同一来源中两条有序的原生 AOI 事件，核对真实玩家、同一不透明观察引用、Gateway 代际、Trace 和 Span。三轮 Race 均退出 0。

额外的固定无持久 Mesh 探针在公开加入时连续复现 503。该模式没有 Gateway `profilemesh` 依赖的持久发现和权威读取入口，源代码在无持久 Store 时明确返回不支持。固定 Mesh 的 Worker 原生实体、围栏和重启仍以 V175 单列；Gateway 玩家诊断覆盖独立进程内 Runtime、持久 Mesh，以及真实本地 SLG 玩家投影。报告 `/private/tmp/worldfabric-v251-native-standalone-aoi.log` 与 `/private/tmp/worldfabric-v250-native-fixed-aoi-reliable.log`。

```sh
go test -race -timeout=5m -count=3 -v ./tests/distributed -run '^TestStandaloneGatewayPublishesCommittedPlayerAOI$'
```

## V254 契约和依赖复核

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1。以实际工作区的 HEAD `3cb9204` 为基准。完整契约与原输入存档逐字节比较相同；`shasum -a 256` 和 Python `hashlib.sha256` 各自计算结果均为 `e1c600bc63bbcb7514d957bf5cb08752910927df5f5951582141b447c9f21324`。已用两种方式验证。独立 Goals 状态为 Active。检查适用路径现行仓库规范、公开文档入口和脚本。实测 Go 包传递依赖的检查结果包含 World、原生事件和独立 Management v1 与 Worker 包，没有 Studio、studiod 或 Scenario Runner。依赖检查与 v1 实际协议证据分别保留。发行和值班验收状态见矩阵。[当前分类](capabilities.md#当前复核)

```sh
shasum -a 256 docs/studio/COMPLETION_GOAL.md
python3 -c 'import hashlib, pathlib; print(hashlib.sha256(pathlib.Path("docs/studio/COMPLETION_GOAL.md").read_bytes()).hexdigest())'
python3 -B tools/studio_acceptance.py
python3 tools/studio_architecture.py --go go
go list -deps -f '{{if .Module}}{{.ImportPath}}{{end}}' \
  ./engine/... ./internal/meshnode ./internal/gateway ./management/... ./cmd/worldd ./cmd/gatewayd \
  > /tmp/worldfabric-runtime-dependencies.txt
if rg '^distributed_world_engine/(cmd/studiod|internal/studio|scenario)(/|$)' /tmp/worldfabric-runtime-dependencies.txt; then exit 1; fi
```

## V253 独立 Runtime 工作台交互

2026-12-04，macOS 26.5 arm64、Go 1.27.1、Node 26.12.0、真实 Chromium，隔离工作区基于 `3cb9204`。独立 worldd、studiod 和浏览器建立真实流。键盘验证两个可聚焦分隔条的方向键和边界，鼠标拖动调整观察窗。浏览器量取 GPU 画布尺寸，同时验证已选 Runtime 实体及权威字段仍然可查询。验证地图 V/H 切换与 Esc 取消、窄屏隐藏固定宽度分隔条。首轮直接运行浏览器使用了上一次构建的 Web 资源。重建后通过。重建日志 `/private/tmp/worldfabric-v253-layout-build.log` 和实际结果 `/private/tmp/worldfabric-v253-layout-rebuilt-browser.log`。

```sh
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- -g 'resizes the live workbench'
```

## V255 真实 Production 权限变化

2026-12-04，macOS 26.5 arm64、Go 1.27.1、Node 26.12.0、真实 Chromium，隔离工作区基于 `3cb9204`。运行 `make studio-production-e2e`，七项 Chromium 用例与独立 Python mTLS 客户端退出 0。浏览器用真实 Viewer 加载 alpha World，测试把一次轮询路径转到该 Viewer 无权浏览的 beta。由真实 Production 服务发出 403。Studio 明确显示拒绝，卸载 World 和实体数据。恢复正常路径以后，核对同一实例的独立新 Snapshot 及当前实体。其他用例独立验证只授权的连接和只读界面、角色隔离、重连额度释放。此测试保留服务器启动时配置的角色，使用真实被拒的连接检查客户端失去访问的行为。日志 `/private/tmp/worldfabric-v255-production-permission.log`。

## V257 真实 etcd 写入配额

2026-12-04，macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1，实际工作区基于 `3cb9204`。以 1 MiB 数据库配额启动隔离 etcd，三次测试均在第三个辅助写入后拒绝后续写入。正式持久定时器结算也被拒绝，核对权威实体、记录 revision 和计时器仍保持原状态，事务未写入该次触发的命令回执。此小配额实验验证过载时的原子性；持续正常写入的容量门槛及物理 RSS 另见 V199、V213、V232。日志 `/private/tmp/worldfabric-v257-etcd-quota-probe.log`。

```sh
go test -race -count=3 -v ./tests/chaos -run '^TestAuthorityEtcdQuotaRejectsAtomicTimerCommit$'
```

## V258 端点修复的冻结回归

2026-12-04，macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1。冻结树 `2334ee3ea4185d36197c9ee960daa9623675f554` 包含 V235 修复。默认 `make verify` 的普通测试通过，分布式包 957.103 s。竞态运行到 20 分钟包级超时时，`TestWorkerNativeEventWatchSeesActualGracefulStop` 已运行约 4 秒。此次命令退出 2。使用同一冻结树列出用例，按原声明顺序定位该用例及其后的两个真实 Trace 用例，以下聚焦竞态通过，`go vet ./...` 独立通过。记录保留整包超时。最新工作树仍有独立全仓回归。原始日志 `/private/tmp/worldfabric-v238-full-regression.log`、`/private/tmp/worldfabric-v258-v238-{race-tail,vet}.log`。

```sh
go test -race -timeout=20m -count=1 -v ./tests/distributed -run '^(TestWorkerNativeEventWatchSeesActualGracefulStop|TestWorkerTickTraceAcrossNativeHandoff|TestNativeHybridHandoffUsesCorrectTraceRoot)$'
go vet ./...
```

## V260 真实存储文件与有效占用

2026-12-04，macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1 与 Chromium，隔离工作区基于 `3cb9204`。正式 Management 复用原有 etcd 状态调用。真实三轮 Go Race 独立对照同一 etcd 的原始状态，两值在该短窗各为 98,304 B。实际停止后省略旧读数，重新启动同一成员后恢复该报告。独立契约验证十进制字符串承载上界，并验证旧版或不一致数据不影响成员探测。已用两种方式验证。持久双 Worker 的 Chromium 核对从 Studio HTTP 实际收到的两个字节值与 Cluster Explorer 表格。初次浏览器进程使用较早的 studiod，旧版正确显示缺失。同步构建后，持久 Mesh 的 11 项用例通过，一项不同能力的边界 Ghost 验收见 V209 和 V228。日志 `/private/tmp/worldfabric-v260-storage-{compatibility,go,browser}.log`。

```sh
go test -race -short ./internal/authoritykv ./management/... ./internal/studio
go test -race -v -count=3 -timeout=8m ./tests/distributed -run '^TestStudioObservesRealStorageEndpointOutageAndRecovery$'
make studio-mesh-e2e
```

## V256 本地工作台完整复验

2026-12-04，macOS 26.5 arm64、Go 1.27.1、Chromium，隔离工作区基于 `3cb9204` 并含 V253、V255。实际执行 `npm --prefix web/studio run test` 和 `npm --prefix web/studio run e2e`。前者 7 项通过，后者 18 项通过，退出 0。按逐条成功记录和测试工具摘要独立核对。已用两种方式验证。覆盖两个独立服务、真实 MMO 和 SLG 场景、合法管理观测、录制和验证、断线恢复、地图操作、面板调整。实际日志 `/private/tmp/worldfabric-v256-{web-unit,browser-workbench}.log`。

## V263 实际拓扑应答丢失与回执复查

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1、Chromium，隔离工作区基于 `3cb9204`。正式三 Worker 持久集群及生产 mTLS。浏览器通过正常入口提交已审阅布局，测试代理收到真实 200 和持久结果后中断浏览器应答。页面显示结果待确认，保留原方案及确认，允许复查同一 ChangeID。复查应用真实原回执。两个真实操作审计条目分别保留原请求名与同一方案摘要，Studio 重启后两条 ID 保持一致。独立直接读取实际拓扑、原权威记录和浏览器两次回执，确认布局推进一次。已用两种方式验证。单项 Chromium 与 Race 通过，随后正式 `make studio-production-control-e2e` 的六个独立真实操作均通过。实际报告 `/private/tmp/worldfabric-v263-publication-receipt.log`、`/private/tmp/worldfabric-v264-official-control-e2e.log`。

```sh
make studio-production-control-e2e
```

## V265 可配置的真实视口推送

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1，隔离工作区基于 `3cb9204`。以真实本地 World 产生 40 ms 移动 Tick，独立 v1 Management 后建立实际 Studio WebSocket。分别配置 150 ms 与 600 ms 两档推送采样。每档均核对实际初始实体、五条后续 Delta 的代际、序号和移动更新。三次 Race 均退出 0。五条 Delta 的时间跨度从原始 Runtime 采样戳计算。快组为 750.975–751.304 ms，慢组为 3.000025–3.001302 s。分别使用逐行提取和独立排序核对，已用两种方式验证。启动命令对应的正式设置为 `studiod -sample-interval`。日志 `/private/tmp/worldfabric-v265-viewport-cadence.log`。

```sh
go test -race -count=3 -v ./internal/studio -run '^TestConfiguredViewportCadenceUsesRealRuntimeSamples$'
```

## V268 生产 Sticky 几何原子发布

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1、Chromium，隔离工作区基于 `3cb9204`。按照生产 mTLS 和具体动作授权，在真实持久双 Worker 上发布经过完整确认的 Sticky 几何。规范直接读与独立 Management 检查同一锚定实体的空间归属从 West 到 East，权威仍为 West，Epoch 仍为 1。定时器、规范状态、原业务命令结果和变更回执得到独立复查。已用两种方式验证。已批准的发布可在原作用域查回，Viewer 无写权限，持久 Sticky 不声明非 Sticky 的暂存替换能力。先纠正夹具中受保护的底层拓扑读缺少正式测试凭据导致的 401，随后真实 Sticky 用例连续三轮 Race 通过。最后，Coupled 与 Sticky 的两项真实浏览器用例均在正确收到各自 Runtime 协议的实际回执后模拟客户端应答丢失，核对重试以及 Studio 重启后的持久审计。`go vet ./...` 与独立依赖检查也通过。日志 `/private/tmp/worldfabric-v267-sticky-publication-{final,with-read}.log`、`/private/tmp/worldfabric-v268-sticky-publish-browser.log`、`/private/tmp/worldfabric-v269-{sticky-control-vet,architecture}.log`。

```sh
make studio-build
WF_STUDIO_TOPOLOGY_APPLY_BROWSER=1 go test -race -count=1 -v ./tests/distributed \
  -run '^TestProductionManagementPublishes(AuthorizedDurableTopology|StickyGeometryWithoutMovingAuthority)$'
```

## V261 双 Worker 持续写入和映射复验

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1，隔离工作树基于 `3cb9204`。完整复跑 V218 的原定过程、负载与采样间隔。十二分钟内完成 360 轮。11,520 次输入，2,880 次真实 AOI，所有固定时隙满足，零操作失败。两个真实 Studio 流各有一次 Snapshot，连续收到 2,805 与 2,801 个 Delta，业务变化分别见于 2,793 和 2,790 个 Delta，峰值各包含 237 个实体。实时观察达到声明的 720 s，全窗所有资源记录均有效。工作负载报告与调度独立核对，每窗内中位数分别用统计库和排序计算，已用两种方式验证。此前 V218 的失败记录保留。独立 etcd 数据库文件驻留上升，未得出运行任意时长的存储容量结论。原始报告在 `/private/tmp/worldfabric-v261-write-mapping-12m/mmo-2/`，事先登记方案在 `/private/tmp/worldfabric-v261-writing-stability-plan.txt`。[同口径比较](performance-budget.md#v261-原负载的存储映射复验)

```sh
python3 tools/capacity.py --output /tmp/wf-mapped-repeat --workers 2 --scenarios mmo \
  --entities 1000 --observers 8 --movers 32 --duration 12m --round-interval 2s --tick-hz 20 \
  --tick-sample-ms 1000 --process-sample-ms 2000 --etcd-sample-ms 5000 --worker-runtime-sample-ms 5000 \
  --seed 42 --timeout 850 --revisioned-work-index --durable-sticky-ownership --mmo-setup-spawn-batch \
  --replica-spatial-index --parallelism 8 --etcd-retention-seconds 180 --studio-observation studio-live \
  --studio-viewport wide-motion --studio-viewport-fraction 0.5 --studio-consumers 2 --etcd-mapping-sample-ms 10000
```

## V271 Metal 实际索引绘制批次

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium，隔离工作区基于 `3cb9204`。真实 Runtime 实际承载 100,000 实体和 10,000 个运动实体，浏览器接收 10,000 实体的宽视口。独立统计真实 WebGL Canvas 的三角形索引提交，关闭其他实体叠层后先观察实际实体，再隐藏实体图层。实体可见的七次调用各提交 60,330 个索引；隐藏图层的八次调用各提交 36 个。按浏览器 JSON 及独立终端输出核对，最大值用直接最大与排序复算。已用两种方式验证。调用计数包含地图底板及选中对象绘制，描述 WebGL 向实际 Apple Metal 图形栈的提交。原始样本 `/private/tmp/worldfabric-v271-gpu-batch-playwright/`，日志 `/private/tmp/worldfabric-v271-gpu-batch.log`。

```sh
make studio-build
go build -trimpath -o web/studio/.build/wfctl ./cmd/wfctl
WF_STUDIO_BROWSER_BENCHMARK=1 WF_STUDIO_BENCH_BATCHES=1 WF_STUDIO_BENCH_GPU=metal \
  WF_STUDIO_BENCH_ENTITIES=100000 WF_STUDIO_BENCH_MOVERS=10000 \
  WF_STUDIO_BENCH_WIDE=1 WF_STUDIO_BENCH_LAYOUT=clustered \
  npm --prefix web/studio run e2e -- -g 'indexed WebGL batches'
```

## V272 证据段落链接校验

2026-12-04，macOS 26.5 arm64，工作区基于 `3cb9204`。校验器现在读取证据文件的实际标题，验证本地证据索引和验收矩阵中指向证据段落的链接。修复了 V203 标题中斜线生成的实际锚点。可复现的负向输入包括有效证据编号的缺失标题，覆盖索引和矩阵。七项验收单元测试及实际矩阵校验均退出 0。日志 `/private/tmp/worldfabric-v272-evidence-anchor-tests.log`。

```sh
python3 -B tools/studio_acceptance.py
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tools -p studio_acceptance_test.py -v
```

## V277 生产 Worker 准入

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1、Chromium，隔离工作区基于 `3cb9204`。独立 Management 准入与 wfctl 使用实际持久成员协议。不同实例或仅有另一动作权限的请求拒绝。不同 Cell 对同一 Worker 返回冲突。真实 Chromium 以证书绑定的独立权限审阅并确认完整预留，操作历史跨真实 Studio 重启保留。随后实际新 Worker 使用持久预留启动，进程健康且等待正式分配，活动拓扑和版本一致。独立 CLI 回执与直接 etcd 保留记录一致。固定 Sticky 拒绝准入，可扩容 Sticky 成功保留预留。两组聚焦测试三轮 Race 通过。按 Management 权威读取与浏览器及 CLI 结果交叉验证。首次浏览器验收使用了 APIResponse 专用匹配器，在已收到实际 HTTP 200 后失败，改用 Browser Response 状态后复跑通过。原始日志 `/private/tmp/worldfabric-v27{6,7}-admission-runtime-browser.log`、`/private/tmp/worldfabric-v279-admission-race.log`。

```sh
make studio-build
WF_STUDIO_ADMISSION_BROWSER=1 go test -race -count=1 -v -timeout=8m ./tests/distributed \
  -run '^TestProductionManagementReservesAnExactWorkerPlacement$'
go test -race -count=3 -v -timeout=8m ./tests/distributed \
  -run '^TestProductionManagement(ReservesAnExactWorkerPlacement|WorkerAdmissionMatchesStickyLayout)$'
```


## V278 生产授权控制组合复验

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1、Chromium，隔离工作树基于 `3cb9204`。运行 `make studio-production-control-e2e`，通过八项独立的真实持久控制。包括目标替换、取消、实体移除、Worker 准入和排空、Sticky 权威卸载、非 Sticky 和 Sticky 拓扑发布。每项都执行独立的生产 mTLS Chromium。Go 的唯一测试名称和 Chromium 的退出报告独立核对，已用两种方式验证。实际分布式包 76.548 s，退出 0。记录 `/private/tmp/worldfabric-v278-official-production-controls.log`。

## V282 SLG 升级后真实 Watch 重建

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1。冻结树 `c7fb8d4c11f317bd187c57da32d6b14584aebb3b` 的 `make verify` 普通测试通过，分布式包 1139.083 s。Race 分布式包在 1011.205 s 结束并返回失败。缓存升级用例已验证从 V3 恢复实体及真实行军，在要求旧 Watch 报告增量删除时失败。失败日志显示删除计数为零，缺少该轮完整清单计数。原测试和连续 Watch、端点失联对照随后各复跑四轮通过。修订在继续检查线性一致的已提交投影和唯一真实结算回执的同时，记录迁移前已证实的源清单、迁移提交后的新 Watch 证明、源投影清空、增量删除和重新读完整清单。

在独立两 Worker 持久集群，测试代理只切断实际 West 的 etcd Watch，通过相同真实 etcd 继续普通读取和定时器提交。等待实际行军持久提交，再恢复 Watch。三轮 Race 都观察到源清单重建、真实投影为零、没有跨断流的增量删除，结算和原始 Receipt 保持唯一。分别核对实际计数器和规范持久状态。连续 Watch 测试保留无回退、无重建及增量删除均匹配的要求。原始日志 `/private/tmp/worldfabric-v252-full-regression.log`、`/private/tmp/worldfabric-v280-slg-watch-unmodified.log`、`/private/tmp/worldfabric-v282-slg-watch-forced-reseed.log`。

```sh
go test -race -count=3 -v -timeout=5m ./tests/distributed \
  -run '^TestNativeSLGWatchReseedsAfterSettledCacheUpgrade$'
```


## V286 冻结工作区 SLG 专项竞态

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1。实际冻结树 `3ded00373eea6f0fcdf01d6f0b82958d2d9ffddf`。两轮运行实际 SLG 缓存、完整及增量 Watch、强制重建、只读激活和实际 etcd 端点失联相关测试。十个不同的实际用例各通过两轮，合计二十次，按完整测试名计数和测试组、重复次数核对。已用两种方式验证。分布式包 145.494 s，退出 0。同一冻结树已启动全仓普通、Race 和 vet，结果保留于独立日志。先前工作区直接复验曾因测试运行期间的另一个开发改动使后续子进程重编译失败，此处从不变的冻结树构建所有子进程。日志 `/private/tmp/worldfabric-v286-frozen-slg-watch.log`、`/private/tmp/worldfabric-v290-frozen-full-regression.log`。

```sh
go test -race -count=2 -v -timeout=8m ./tests/distributed \
  -run '^TestNativeSLG(Arrival.*|CombinedEventWorkAndAnchoredPlan|ReadOnlyTimerActivation|DeadlineAndReadOnlyTimerActivation|Watch.*)$'
make verify GO_TEST_TIMEOUT=30m
```

## V291 生产退役与控制组合

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1、Chromium，隔离工作树基于 `3cb9204`。真实持久 Worker 先以正式准入注册。该进程仍连接时退役被拒，活动拓扑中的 Worker 同样被拒。脱离后 Chromium 需单独 mTLS 授权并明确确认。实际预留成为永久退役记录，原 Cell 和故障域保留。重复 CLI 和 Management 读回同一结果，直接检查规范记录。实际使用该 Worker ID 再启动被 Runtime 拒绝，活动拓扑与版本未变。两层授权和 Studio 重启后的同一审计 ID 通过隔离验收。正式控制组合九项真实 Go 用例和对应 Chromium 全部退出 0，独立 Go 名称及 Playwright 摘要相互核对。已用两种方式验证。日志 `/private/tmp/worldfabric-v285-retirement-core.log`、`/private/tmp/worldfabric-v288-retirement-browser-runtime.log`、`/private/tmp/worldfabric-v291-official-production-controls.log`。

```sh
make studio-production-control-e2e
```


## V270 完整冻结回归

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1。冻结树 `1837810432b01596a885661592d963866ece0d50` 包含动态 Sticky 正式拓扑发布、实际存储有效占用和视口采样节奏验证。运行 `make verify GO_TEST_TIMEOUT=30m`，全仓普通、Race 和 Go vet 均完成，退出状态 0。分布式包普通 980.410 s，竞态 1058.975 s。保留 V252 的失败及调整后 V286 正在进行的后续冻结验收。原始日志 `/private/tmp/worldfabric-v270-full-regression.log`。

## V294 实体到真实节点与指标

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1、Chromium，隔离工作树基于 `3cb9204`。双真实持久 Worker 上创建实体、移动、提交跨 Worker 迁移并验证实际原生阶段。保持 Event Timeline 打开时，从 Inspector 精确切到实体过滤，旧事件类型清除。打开同一次迁移的 Trace，从实际 East Span 进入拓扑中的已就绪 East 节点，再用指标入口确认实际采样仅为 East。重新打开 Trace 保留原选择，可继续按 CommandID 追踪。真实 Mesh Chromium 十一项通过。边界 Ghost 的不同部署按条件跳过，已在 V209 与 V228 独立验证。初次构建测试变量名重叠，改为独立命名后通过整组。原始日志 `/private/tmp/worldfabric-v29{3,4}-contextual-mesh-browser.log`。

```sh
make studio-mesh-e2e
```


## V302 生产读取权限与显示缓存

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium，基于 `3cb9204`。Production 真实三 Runtime、两个 World 名称、独立中转身份和各浏览器客户端证书。外部 Python 客户端独立校验作用域与上游凭据隔离。首次构建修正类型收窄，随后与 30 分钟 Sandbox 共用默认端口冲突，使用保留的独立 Gamma 端口重跑。浏览器测试等待实际响应再取消拦截，避免夹具提前处理被暂停的请求。

实体读取实际暂断时保留上一次成功观测并标记。真实服务端拒绝跨连接读取后，实体详情和定位缓存清除，仍授权的地图保持。暂停 Timeline 的源拒绝后历史项立即隐藏且清除，恢复时以新游标首页重读。Profiler 接到真实跨 World 请求拒绝后清理实际样本和历史，待重新获得许可读取新值。Chromium 十项通过，实际测试行与工具总计独立核对，已用两种方式验证。日志 `/private/tmp/worldfabric-v29{6,7,8}-inspector-production-*.log`、`/private/tmp/worldfabric-v302-diagnostics-protection-browser.log`。

```sh
WF_STUDIO_PRODUCTION_GAMMA_PORT=8157 make studio-production-e2e
```

## V306 短模式的冻结回归

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1。实际冻结树 `bf93c26a4e267e93ea35b512878ec1d49e5dc547`。专项竞态在短模式中核对真实 etcd 测试的子用例及其父用例同样按约定跳过。长模式真实多进程与存储的相同测试见 V286。冻结树全仓短竞态、Go vet 和架构依赖校验均退出 0。原始日志 `/private/tmp/worldfabric-v306-short-skip.log` 与 `/private/tmp/worldfabric-v306-corrected-{short-race,vet,architecture}.log`。

```sh
go test -race -short -count=1 -v ./tests/distributed -run '^TestNativeSLGArrivalUsesCompleteWatchInventory$'
go test -race -short -count=1 ./...
go vet ./...
python3 -B tools/studio_architecture.py
```


## V308 本地场景到实验及负载回执

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium，隔离工作区基于 `3cb9204`。真实 Playground 场景带入 Test Lab。浏览器等待真实场景目录后选择运行同一 MMO 断言，保留 Replay 路径。重建后的初次全浏览器执行发现同一次已返回负载结果仍显示正在测量，且一个旧测试的 Test Lab 定位命中新入口。负载进度、POST 结果和历史记录使用运行编号及起始时间识别同一次执行，旧异步轮询不能将已完成的同一次执行重新标为进行中，其他执行仍可区分。浏览器验证实时、完成、历史、取消及原导出。Go 专项竞态的两项测试各执行两轮并退出 0。Chromium 本地整组十八项通过，逐项及工具总计独立核对，已用两种方式验证。原始日志 `/private/tmp/worldfabric-v305-rebuilt-sandbox-browser.log`、`/private/tmp/worldfabric-v307-load-result-go.log`、`/private/tmp/worldfabric-v308-local-browser-final.log`。

```sh
go test -race -short -count=2 -v ./internal/studio -run '^TestLoadLab(UsesIsolatedRuntimeAndEnforcesResourceLimits|PublishesValidatedProgressAndReapsCancelledRun)$'
WF_STUDIO_SANDBOX_PORT=8287 WF_STUDIO_ATTACHED_PORT=8288 WF_STUDIO_RUNTIME_PORT=8289 make studio-e2e
```


## V310 真实 Mesh 故障及负载工作空间

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1、Chromium，隔离工作区基于 `3cb9204`。完整 Chaos 和 Mesh Load 浏览器测试十项退出 0，按逐项结果及 Chromium 总计核对，已用两种方式验证。真实四 Worker 实验逐项核对活动进度、相同执行身份的最终报告和历史条目，以及 CSV、JSON、同一沙盒运行配额与进程清理。Chromium 同组复验真实 Worker、Standby、etcd、RPC 链路、Gateway 会话、Test Lab 和持久迁移。原始日志 `/private/tmp/worldfabric-v310-chaos-browser.log`。

```sh
WF_STUDIO_CHAOS_PORT=8387 make studio-chaos-e2e
```

## V311 双集群的实例管理范围

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1、Chromium，隔离工作区基于 `3cb9204`。两套真实持久集群使用相同 World 字符串以及独立存储、进程、凭据。以受限 Viewer 在 World Administration 查看并切换实际配置的实例。关闭 Alpha 的 West 进程后 Alpha 显示断线，Beta 继续读取自己的持久实体。真实 Alpha 重新启动后显示新实例和新 Epoch，旧作用域从不可用变为明确拒绝，Administration 不显示旧实例。相同 EntityID 和 CommandID 在两个集群产生不同持久业务记录。首次运行的精确按钮定位包含装饰图形而未命中，修正后 Go 与 Chromium 均退出 0。原始日志 `/private/tmp/worldfabric-v309-production-instance-browser.log`、`/private/tmp/worldfabric-v311-production-instance-browser.log`。

```sh
make studio-production-clusters-e2e
```


## V312 渲染就绪与管理观测

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1 和 Chromium。V295 半小时浏览器试验在 6.4 分钟的一次重新加载后无 Canvas，仍显示 Connecting。已有截图文本及失败日志未证实 GPU 缓慢的根因。浏览器在地图渲染脚本尚未加载时，使用 Runtime 声明的世界范围及标准有界查询继续维持观察。地图加载状态单独显示，正式渲染上线后恢复真实视口几何。隔离 Chromium 暂缓实际构建的渲染模块响应，确认 WebSocket 已同步，实际 MMO 实体的 Authority Cell 仍从 Runtime 检查与显示。释放原响应后实际 Canvas 出现，原实体检查保留。构建与专项浏览器均退出 0。长时浏览器测试会在失败时保存此前采样和有界的浏览器异常记录。原始日志 `/private/tmp/worldfabric-v295-browser-stability-1800.log`、`/private/tmp/worldfabric-v312-renderer-bootstrap.log`。

```sh
npm --prefix web/studio run build
WF_STUDIO_SANDBOX_PORT=8287 WF_STUDIO_ATTACHED_PORT=8288 WF_STUDIO_RUNTIME_PORT=8289   npm --prefix web/studio run e2e -- --grep 'keeps genuine observation'
```


## V315 工程恢复检查点与追踪

2026-12-04，Apple M4、macOS 26.5。重新从现有工作区、冻结源码、实际运行日志和验收矩阵恢复任务。状态文档现有可执行工作区检查、阶段、实际修改范围、已验用例、失败、复现命令、外部条件、剩余风险和依赖。矩阵解析校验契约锚点、证据段落以及各状态的字段。原始契约与保存副本逐字节一致。最近验证与调整可按 V286、V306、V308 和 V312 重现；各正式能力仍保留各自的验证状态。

```sh
git status --short
git diff --check
python3 -B tools/studio_acceptance.py
python3 -B -m unittest discover -s tools -p studio_acceptance_test.py
```


## V313 首次订阅停滞与样本保留

2026-12-04，Apple M4、macOS 26.5、Chromium，冻结树 `712563f6ba5bb6e76d8f451ec7d5db86567f3d48`。计划 1800 秒。完成五轮独立场景、真实断线重连和导出校验后，下一个初始订阅在约 110 秒处于 Connecting，Chromium 用例退出 1。此前五个已释放状态的样本均有一个文档、无流连接且无 Canvas，首次录制达到 240 帧上限，浏览器 pageerror 无记录。测试在失败时保留原始样本。清理项不能替代未完成的半小时验证。复现通过 `WF_STUDIO_SANDBOX_PORT=8487 WF_STUDIO_BROWSER_STABILITY_SECONDS=1800 make studio-browser-stability`。原始日志和报告 `/private/tmp/worldfabric-v313-browser-stability-1800.log`、`/private/tmp/worldfabric-v313-browser-stability-1800.json`。

## V314 管理作用域拒绝与复查

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1、Chromium，隔离工作区基于 `3cb9204`。使用具有合法明确权限的真实 Operator，修改请求作用域触发真实 mTLS 服务拒绝，去除进度和危险动作选择。恢复合法范围后，按准确 Change ID 确认并取消真实暂存拓扑。再触发真实审计作用域拒绝，已显示的审计记录清空。恢复读取后同一记录重新显示，历史结果可在 Studio 重启后复查。Chromium 专项和实际持久后端均退出 0。原始日志 `/private/tmp/worldfabric-v314-admin-status-browser.log`。

```sh
make studio-build
WF_STUDIO_PRODUCTION_CONTROL=1 go test -count=1 -timeout=4m ./tests/distributed   -run '^TestProductionManagementCancelsDurableTopologyBeforeAuthorityChanges$' -v
```


## V318 启动视口及本地工作空间

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium，隔离工作区基于 `3cb9204`。Startup WebSocket 由 Management 的 World 几何直接获得标准有界视口。成功计算相机视口后再订阅真实相机范围。前一轮后端数据及业务结果正确，旧测试把启动查询当作相机宽度，并把录制 Snapshot 数固定为单连接而失败。本轮在实际相机范围确定后验证真实缩放与平移，每个录制流比对自己的初始 Snapshot，CLI 解析与原始归档分别核对。重建版本的本地 Chromium 十九项通过，逐项与总计独立计数，已用两种方式验证。原始日志 `/private/tmp/worldfabric-v316-local-browser.log` 和 `/private/tmp/worldfabric-v318-local-browser.log`。

```sh
WF_STUDIO_SANDBOX_PORT=8287 WF_STUDIO_ATTACHED_PORT=8288 WF_STUDIO_RUNTIME_PORT=8289 make studio-e2e
```

## V320 Linux 扩展验收入口

2026-12-04，Apple M4 主机的 Linux arm64 容器，Go 1.23.0，冻结树 `712563f6ba5bb6e76d8f451ec7d5db86567f3d48`。配置单独的手工工作流和固定容量对照。首次容器下载依赖超时，后续挂载只读模块缓存并以 `go mod verify` 验证依赖后，在无外部网络的容器真实执行。工作流百万实体命令与 V239 的参数一致，Linux 结果包含五阶段、一个真实 Studio Snapshot、五个 Delta，每次查询最多一百个可见实体。真实规模、阶段和传输样本用 jq 与 Python 独立核对。已用两种方式验证。原始日志 `/private/tmp/worldfabric-v319-linux-extended/container.log`、`/private/tmp/worldfabric-v320-linux-extended/container.log`，报告 `/private/tmp/worldfabric-v320-linux-extended/studio-million-entities.json`。工作流 YAML 解析通过。托管调度及真实上传仍需要运行器访问待验源码。 [原始容量报告](evidence/linux-million-entities.json)

```sh
GOMEMLIMIT=3GiB GOMAXPROCS=2 go run ./cmd/wfctl benchmark run   -allow-million-entities -studio-stream -entities 1000000 -visible 100 -movers 100   -observers 2 -aoi-radius 24 -consumers 1 -duration-ms 1500 -interval-ms 250 -seed 42
```

## V322 真实 Observation 半小时竞态测试

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1。冻结树 `46c08d791019c3046a48ce57ad904318b1b83958`。在 Race 下使用真实 Runtime、Studio WebSocket 及本地原生事件运行 1800 秒，测试退出 0。一百五十一个释放检查点的 Goroutine 数均为五，开放流均为零。边界通过重建获得完整 Snapshot 和事件环缺口标记。相对时间三个先设窗口在 [性能预算](performance-budget.md#v322-go-半小时释放检查) 记录。原始报告和日志 `/private/tmp/worldfabric-v295-go-stability-1800.json`、`/private/tmp/worldfabric-v295-go-stability-1800.log`。退出状态、范围和计数以日志、jq 与独立 Python 核对，已用两种方式验证。 [原始稳定性报告](evidence/runtime-stability-1800.json)

```sh
WF_STUDIO_STABILITY_REPORT=/tmp/studio-runtime-stability.json make studio-stability WF_STUDIO_STABILITY_SECONDS=1800
```


## V323 生产 Replay 作用域与授权

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium，隔离工作区基于 `3cb9204`。三个独立真实 Runtime，两个 World 名称，独立服务端凭据与各浏览器客户端证书。Operator 在 Alpha 的成功观测上完成真实录制。切换 Beta 后相同 EntityID 隶属独立实例，Replay 无 Alpha 数据及导出入口。Viewer 在 Alpha 建立真实录制，收到实际 403，恢复授权并重新订阅后旧录制仍已清除。更新后的浏览器辅助逻辑仅接受实际 Snapshot，允许启动查询被真实相机视口替换。实际 Chromium 十项和独立 Python 身份校验全部退出 0，逐项与总计独立核对，已用两种方式验证。原始日志 `/private/tmp/worldfabric-v321-production-recording-browser.log`、`/private/tmp/worldfabric-v323-production-recording-browser.log`。

```sh
WF_STUDIO_PRODUCTION_ALPHA_PORT=8494 WF_STUDIO_PRODUCTION_BETA_PORT=8495 WF_STUDIO_PRODUCTION_PORT=8496 WF_STUDIO_PRODUCTION_GAMMA_PORT=8497 make studio-production-e2e
```

## V324 Go 释放报告留存

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1。和半小时验收相同的真实进程内 Runtime 及 Studio 流，专项运行十五秒。Go Race 成功释放连接，诊断报告在测试清理时写入，有开始及最后释放状态。原始日志及报告 `/private/tmp/worldfabric-v324-runtime-stability-short.log` 与 `/private/tmp/worldfabric-v324-runtime-stability-short.json`。完整半小时的原始结果见 V322。

```sh
WF_STUDIO_STABILITY_REPORT=/tmp/studio-runtime-stability.json make studio-stability WF_STUDIO_STABILITY_SECONDS=15
```


## V325 受控录制仍进入原 Workspace

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1、Chromium，隔离工作区基于 `3cb9204`。正式受控录制在真实持久 Worker 使用实际认证及发布投影。另一证书不包含授权，实际控制请求受拒。已授权主体的归档仍跳到同一实例的 Replay，Chromium 验证 SHA-256、原实体定位与实际帧。专项 Go Race 及浏览器均退出 0。原始日志 `/private/tmp/worldfabric-v325-controlled-recording-browser.log`。

```sh
make studio-build
WF_STUDIO_MANAGED_RECORDING_BROWSER=1 go test -race -count=1 -v -timeout=4m ./tests/distributed   -run '^TestProductionManagementCapturesOnlyConfirmedDurableViewport$'
```


## V326 从实际指标到场景验证和录制

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium，隔离工作区基于 `3cb9204`。在实际 Sandbox Profiler 查看 `simulation.tick`，从当前场景进入 Test Lab，无需复制场景 ID。Run 执行真实 MMO Runtime 并核对原生迁移、实际度量与清理。场景结果提供当前在线世界的观察回放入口，独立标签表示新录制取自当前在线视口。另核对实际套件结果可重开，以及真实观察记录和地图。专用 Chromium 用例退出 0。原始日志 `/private/tmp/worldfabric-v326-diagnostics-reproduction.log`。

```sh
make studio-build
WF_STUDIO_SANDBOX_PORT=8287 WF_STUDIO_ATTACHED_PORT=8288 WF_STUDIO_RUNTIME_PORT=8289   npm --prefix web/studio run e2e -- --grep 'runs an isolated Test Lab'
```


## V317 长时浏览器等待超时

2026-12-04，Apple M4、macOS 26.5、Chromium 159.0.8154.6。含独立有界初始视口的同一浏览器标签完成 194 轮实际场景、输入、断线、录像和资源释放，工具总计和报告内累积重连数核对，已用两种方式验证。下一轮初始连接在 5 秒等待到期时未成功满足 Playwright 定位。随同错误的页面快照已展示真实 Live Connection 与六个实体的同步状态，无法把该次故障判作数据损坏或证明符合半小时要求。约 755 秒时保留全部既有样本，录制达到 240 帧边界，释放检查无未关闭的地图 Canvas 或观察连接。原始日志 `/private/tmp/worldfabric-v317-browser-stability-1800.log`、报告 `/private/tmp/worldfabric-v317-browser-stability-1800.json`。后续在独立冻结树隔离构建，不改变功能断言并单独记录每次加载及重连耗时。

## V327 录制范围冻结回归

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1。冻结树 `36b64f9a07f741dc7f04693ad720e53c06a39d53`，范围包括正式录制的连接隔离和资源报告留存。全仓短竞态、Go vet、Runtime 编译依赖边界及矩阵单元测试均退出 0。原始记录 `/private/tmp/worldfabric-v327-current-{short-race,vet,architecture,acceptance}.log`。长模式真实分布式覆盖另外运行。

```sh
go test -race -short -count=1 ./...
go vet ./...
python3 -B tools/studio_architecture.py
python3 -B -m unittest discover -s tools -p studio_acceptance_test.py
```

## V328 Studio 契约和 Web 回归

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Node 26。在本机隔离环境运行 `make studio-test`，实际检查 Runtime 单向编译依赖，Go Spatial、Management、Scenario 和 Studio 栈，及 Web 测试。两份 Web 测试文件共七项成功，报告与文件分别核对，已用两种方式验证。整套进程退出 0。原始日志 `/private/tmp/worldfabric-v328-studio-tests.log`。

## V330 AOI and Ghost 场景回归

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1，隔离工作区基于 `3cb9204`。标准注册器复用原有实际 MMO Profile 与同一位置迁移断言。新场景拥有真实独立 World、实际玩家 AOI 成员进入离开、同逻辑实体 Ghost、空间和权威变化及清理。专项 Go Race 两轮成功，实际 CLI 场景运行输出 JSON 和 JUnit，原生事件种类与 Report 样本核对。原始日志和报告 `/private/tmp/worldfabric-v330-aoi-native-registry.log`、`/private/tmp/worldfabric-v330-aoi.json` 与 `/private/tmp/worldfabric-v330-aoi.junit.xml`。

```sh
go test -race -count=2 -v ./scenario/standard -run '^TestRegisteredScenariosUseRealRuntime/mmo-aoi-ghost$'
go run ./cmd/wfctl scenarios run -id mmo-aoi-ghost -junit /tmp/aoi-ghost.junit.xml
```


## V290 Watch 重建后全仓回归

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1。冻结树 `3ded00373eea6f0fcdf01d6f0b82958d2d9ffddf`，包含生产 Worker 准入、真实强制 Watch 断流与规范重建的覆盖。运行 `make verify GO_TEST_TIMEOUT=30m`，全仓普通、Race 和 Go vet 均退出 0。普通分布式包耗时 1422.280 秒，竞态分布式包耗时 1465.909 秒。该测试限时用于分布式完整验收。性能预算及相对开销仍使用独立负载试验的测量设置。更新后的退役和 Studio 功能另按专项证据核对。原始输出 `/private/tmp/worldfabric-v290-frozen-full-regression.log`，采集树路径 `/private/tmp/worldfabric-v286-post-watch-frozen.path`。


## V333 真实 AOI 与大型世界预设

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium，隔离工作区基于 `3cb9204`。从 Playground 选择正式 `mmo-aoi-ghost`，浏览器核对独立 World 和真实 AOI、Ghost 创建断言。大型世界入口进入有界 Load Lab 预设。真实隔离 Runtime 使用十万实体、千个活跃移动实体、八个 Observer 及千个可见实体，Chromium 核对 Studio 实际 Snapshot 和后续 Delta。实验前后原 Playground 实例一致。首轮发现同一 Load Lab 标签取消按钮启动的实验。复验中保留原真实执行，两个 Chromium 用例均退出 0。日志 `/private/tmp/worldfabric-v332-playground-local-browser.log`、`/private/tmp/worldfabric-v333-playground-local-browser.log`。

```sh
make studio-build
WF_STUDIO_SANDBOX_PORT=8287 WF_STUDIO_ATTACHED_PORT=8288 WF_STUDIO_RUNTIME_PORT=8289   npm --prefix web/studio run e2e -- --grep 'Playground large-world|AOI and Ghost Playground'
```


## V334 故障恢复预设和执行边界

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1、Chromium，隔离工作区基于 `3cb9204`。真实隔离环境声明后才打开 Worker Failure and Recovery。Browser 从 Playground 进入受管 Chaos Lab 并核对文本、实际目标和未确认时禁止启动。确认后停止实际 West Worker，验证 East 可观测、实际 West 重启、Epoch 前进、真实持久定时器、连接重建和持久审计。普通进程内 Sandbox 用例确认该预设缺少真实受管资源时入口隐藏。专项 Chromium 退出 0。原始日志 `/private/tmp/worldfabric-v334-playground-worker-browser.log`、`/private/tmp/worldfabric-v333-playground-local-browser.log`。工作区使用相同的受管执行器和实际过程报告。

```sh
WF_STUDIO_CHAOS_PORT=8387 make studio-chaos-e2e
```


## V335 Playground 之后的浏览器回归

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium，隔离工作区基于 `3cb9204`。同一构建执行全部本地 Chromium，包括地图实际视口、独立 Runtime、MMO/SLG Profile、原生事件与回放、AOI 与 Ghost、真实十万实体启动、记录导出与导入、确定性回放和测试报告。二十一项通过，逐项及汇总分别核对，已用两种方式验证。原始日志 `/private/tmp/worldfabric-v335-playground-all-browser.log`。

```sh
WF_STUDIO_SANDBOX_PORT=8287 WF_STUDIO_ATTACHED_PORT=8288 WF_STUDIO_RUNTIME_PORT=8289 make studio-e2e
```

## V338 长时报告范围与资源校验

2026-12-04，Apple M4、macOS 26.5。将真实 Go 与 Chromium 原始样本输入统一的报告校验命令，检查检查点顺序、实际持续时间、释放、有效观测帧和重连计数。Go 半小时报告退出 0，原先已中断的真实 Chromium 报告输出已有中位数和明确不完整状态并退出 1。Go 三窗口的中位数与独立排序一致。正式手工 CI 检查各自的原始报告，分别保留原始样本及校验结果。托管上传待真实环境执行。

```sh
python3 -B tools/studio_stability_review.py runtime docs/studio/evidence/runtime-stability-1800.json --seconds 1800
python3 -B tools/studio_stability_review.py browser /tmp/worldfabric-v317-browser-stability-1800.json --seconds 1800
```


## V337 实际 录像导入等待

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium，隔离工作区基于 `3cb9204`。从实际 MMO 运行录制并导出，Go CLI 核对真实 Snapshot、Delta 及证据；浏览器篡改一份实际归档后拒绝。保留原生浏览器 SHA-256，暂缓开始验证输入，核对 Replay 显示等待且禁用启动另一条录制。释放同一真实 SHA-256 校验后成功显示完整性，原始归档无需转换。实际专项 Chromium 退出 0。原始日志 `/private/tmp/worldfabric-v337-replay-import-browser.log`。

```sh
make studio-build
WF_STUDIO_SANDBOX_PORT=8287 WF_STUDIO_ATTACHED_PORT=8288 WF_STUDIO_RUNTIME_PORT=8289   npm --prefix web/studio run e2e -- --grep 'seeks a recorded Runtime delta'
```


## V339 浏览器边界与项目记忆

2026-12-04，Apple M4、macOS 26.5。核对根工作约定增量、原始完整契约及文档入口。Studio 项目检查点、能力审计、阶段依赖、当前验证矩阵和真实证据可从根约定定位。ADR-018 记录浏览器启动视口、回放作用域的背景、备选方案、采用边界、兼容性、性能、安全和限制，关联已通过的真实隔离运行。原有工作约定的文本通过 Git 行级检查与基线版内容独立核对。

```sh
git diff -- AGENTS.md
git diff --check
python3 -B tools/studio_acceptance.py
```


## V343 契约正文逐句核对

2026-12-04，macOS Apple M4，当前工作区基于 `3cb9204`。核对显示，既有列表与表格验证以外还有开发生态、历史基线重验和验收门槛的直接表达。保留其原文，补上 ID 和适用证据。自动检查同步覆盖代码块以外的明确规范性正文。删除仅用正文表达的完成门槛会失败。规则同时保留原始清单与当前全部证据锚点检查。通过删除用例和独立原文锚点扫描两种方式验证。

```sh
python3 -B tools/studio_acceptance.py
python3 -B -m unittest discover -s tools -p studio_acceptance_test.py
```


## V340 本地和持久 Mesh 浏览器回归

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium，基于 `3cb9204` 的当前工作区。录制导入更新后，本地浏览器全组二十一项通过，持久 Mesh 十一项通过。普通 Mesh 启动按预期跳过一项专用真实边界 Ghost，用独立隔离拓扑的 V228 验证。日志主题与 Playwright 汇总独立核对，已用两种方式验证。退出状态 0。原始日志 `/private/tmp/worldfabric-v340-chromium-local-{latest,mesh}.log`。

```sh
WF_STUDIO_SANDBOX_PORT=8287 WF_STUDIO_ATTACHED_PORT=8288 WF_STUDIO_RUNTIME_PORT=8289 make studio-e2e
make studio-mesh-e2e
```

## V341 生产追踪关联权限

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium。冻结工作树 `5c40968796cac1649c30d12f9b95dc4c61975000`。在一套实际持久 Mesh 写入真实命令，浏览器通过 CommandID 找到原生事件相关的 Trace，独立 mTLS 访问实际持久节点。限制为未授权 World 后，真实 HTTP 403 携带 `permission_denied`。Trace Explorer 移除旧结果并说明关联事件权限，恢复范围后重新查得同一个 Trace 和实际 Span。浏览器继续验证两个同名 World 的独立持久状态、一次真实 Worker 故障和重接。另一组独立 mTLS Chromium 十项通过，独立 Python 客户端同时核对三套实际 Runtime 与凭据拒绝。两个命令退出 0。日志 `/private/tmp/worldfabric-v341-durable-trace-auth.log` 和 `/private/tmp/worldfabric-v341-prod-browser.log`。

```sh
make studio-production-clusters-e2e
WF_STUDIO_PRODUCTION_ALPHA_PORT=8494 WF_STUDIO_PRODUCTION_BETA_PORT=8495 WF_STUDIO_PRODUCTION_PORT=8496 WF_STUDIO_PRODUCTION_GAMMA_PORT=8497 make studio-production-e2e
```


## V342 兼容性和文档复核

2026-12-04，Apple M4、macOS 26.5。使用缓存的 Go 1.23.12 工具链验证 Management v1、独立 Adapter、Studio Server、场景执行、录像和 wfctl。第一次直接调用继承了另一版系统 Go 的 GOROOT；移除继承后，沙盒阻止 Darwin 实际 RSS 比对调用 `/bin/ps`。使用同一版本和相同测试范围在获准读取真实进程信息的本机重跑，全部通过；日志为 `/private/tmp/worldfabric-v342-go123-contract-compatible-rerun.log`。Go 1.23.12 的全依赖审计零违规。中英文指南补齐真实 Sandbox 预设和 Production 有界录制。根说明和 Studio、Management、ADR 的本地路径和段落核对通过。同一 Studio 构建及隔离验收入口由 Make 解析，并分别使用实际本机的 V340、V341 和 V344 验证。常规及手工 CI 定义可解析，托管执行待独立运行。

```sh
env -u GOROOT GOTOOLCHAIN=go1.23.12 go test -count=1 -short ./management/...   ./internal/managementhttp/... ./internal/studio/... ./scenario/... ./recording/... ./cmd/wfctl ./cmd/studiod
env -u GOROOT GOTOOLCHAIN=go1.23.12 python3 -B tools/studio_architecture.py
make -n studio-build studio-e2e studio-mesh-e2e studio-production-e2e   studio-production-clusters-e2e studio-stability studio-browser-stability
python3 -B tools/studio_acceptance.py
```

## V344 边界 Ghost 热点浏览器复验

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium，基于 `3cb9204` 的当前工作区。专用本地持久区域副本拓扑听取实际 Worker 拥有的边界条带。浏览器显示来自同一 Worker 的接纳 Ghost、AOI 命中与其样本时间，并核对实体逻辑身份。实际单例退出 0，原始日志 `/private/tmp/worldfabric-v344-ghost-hotspot-browser.log`。该项补齐 V340 普通 Mesh 的条件跳过。

```sh
make studio-ghost-hotspots-e2e
```


## V345 Management Trace 关联查询

2026-12-04，macOS 26.5、Apple M4、Go 1.27.1、Chromium。冻结工作树 `6bd79fb3f715ddfa86d9015ae92b31606bb61139`。以真实持久 Worker 原生已提交命令为输入。独立 wfctl 经 Runtime Management mTLS 直接读取。Studio 用同一 v1 处理函数找出相关 Trace，真实一致性隔离保持。真实 World 权限拒绝返回 HTTP 403，区分无结果与拒绝并在授权恢复后重新定位实际 Span。v1 契约测试核对原生页去重、确切命令、续读游标、源端缺口以及重复或模糊查询的拒绝。Management、访问层、Studio 和 wfctl 的聚焦短竞态均通过。实际 mTLS 回归退出 0。原始日志 `/private/tmp/worldfabric-v345-production-trace-associations.log` 和 `/private/tmp/worldfabric-v345-trace-associations-race.log`。仅使用已保留的原生事件作为关系依据，Trace Span 有自己的采样和保留范围。

```sh
go test -race -short ./management/v1 ./internal/managementhttp ./internal/studio ./cmd/wfctl
make studio-production-clusters-e2e
```


## V346 共享 Trace ID 与拒绝恢复

2026-12-04，macOS 26.5、Apple M4、Go 1.27.1、Chromium，同 V345 实现加入独立结果对照。wfctl 直接连接真实西侧持久 Worker，从正式命令记录取回 Trace ID。Playwright 用同一 ID 与 Studio 关联结果做精确比较。当前授权范围外的查询被拒时明确显示拒绝，已授权的未知命令显示空结果。范围恢复后重新读取并打开同一 Trace 的真实 Span。两套真实持久 Runtime 的隔离、Worker 停止与恢复及独立回执仍通过。退出 0，原始日志 `/private/tmp/worldfabric-v346-trace-shared-id.log`。新版本普通 Mesh 浏览器全组通过，固有边界 Ghost 条件跳过由 V344 独立覆盖。原始日志 `/private/tmp/worldfabric-v345-mesh-trace-associations.log`。

```sh
make studio-production-clusters-e2e
make studio-mesh-e2e
```


## V348 首次视口与追踪角色复验

2026-12-04，macOS 26.5、Apple M4、Go 1.27.1、Chromium，当前工作区基于 `3cb9204`。V347 在多项并行本机实验期间有一次首次连接仍显示 Connecting，五秒浏览器等待失败，同次九项用例通过，包括真实 Tester 的 Trace 关联拒绝。保留失败日志及页面状态。首次视口在没有已采样数据时立即启动，后续相机更新保留有界合并。保持真实 Runtime 和渲染模块的延迟夹具，浏览器仍在地图完成前完成范围内实体与权威检查。独立 Production mTLS 全组复验退出 0，包含正式 Trace 关联授权发现、Tester 真实 403、Administrator 合法空查询及浏览器重连。原始日志 `/private/tmp/worldfabric-v347-trace-role-browser.log`、`/private/tmp/worldfabric-v347-production-startup-context.md`、`/private/tmp/worldfabric-v348-browser-bootstrap.log` 与 `/private/tmp/worldfabric-v348-prod-browser.log`。

```sh
make studio-build
WF_STUDIO_SANDBOX_PORT=8287 WF_STUDIO_ATTACHED_PORT=8288 WF_STUDIO_RUNTIME_PORT=8289   npm --prefix web/studio run e2e -- --grep renderer
WF_STUDIO_PRODUCTION_ALPHA_PORT=8494 WF_STUDIO_PRODUCTION_BETA_PORT=8495 WF_STUDIO_PRODUCTION_PORT=8496   WF_STUDIO_PRODUCTION_GAMMA_PORT=8497 make studio-production-e2e
```


## V331 Chromium 半小时实际生命周期

2026-12-04，macOS 26.5、Apple M4、Chromium 159.0.8154.6。冻结工作树 `fd1f31c17a6260280eddfe2349937bc526e650a4`。隔离 Sandbox 使用真实引擎。浏览器逐轮完成世界启动、主动断流、正式重连、真实移动 Delta、SHA-256 录制校验及世界卸载。553 轮均释放所有 WebSocket 和地图 Canvas，每次余下一个文档。实际收到 1194 个 Snapshot 和 1276 个含位置更新的 Delta，另测录制达到 240 帧上限。启动中位数 1016 ms、最大 8207 ms。重连中位数 864 ms、最大 1074 ms。按原始样本及 Playwright 输出核对轮数，由独立排序与统计库复核各窗口的中位数。已用两种方式验证。

实际命令退出 0。半小时测试的功能等待窗口是每次 12 秒，前一轮五秒等待曾保留约十二分钟的失败样本。本次释放实测范围为同一标签页的独立本机 Sandbox 生命周期。GC 后浏览器 JS 堆仍随窗口增长，单独定位。日志 `/private/tmp/worldfabric-v331-browser-stability-1800.log`。原始 JSON [随仓库可复核](evidence/browser-stability-1800.json)，SHA-256 为 `4787f514a15413d122bc553f0730339ec67c91aa7d2ac48d4c329ed7de5168d6`。

```sh
WF_STUDIO_SANDBOX_PORT=8487 WF_STUDIO_BROWSER_STABILITY_SECONDS=1800   WF_STUDIO_BROWSER_STABILITY_REPORT=/tmp/worldfabric-browser-stability.json make studio-browser-stability
python3 -B tools/studio_stability_review.py browser docs/studio/evidence/browser-stability-1800.json --seconds 1800
```


## V350 标准关联后的全仓短回归

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1。含标准 Trace 关联、双集群 CLI 比较、最新首次视口订阅和原始浏览器报告的冻结工作树 `f3e1e3333cfea21521a96996ad3cebd929c58d58`。全仓短竞态、Go vet、架构依赖和矩阵测试全部退出 0。架构审计包括 Runtime、Management Adapter、独立守护进程及各自消费者。正式全时模式的分布式进程测试在短检查以外单独验收。日志 `/private/tmp/worldfabric-v350-latest-{short-race,vet,architecture}.log`。

```sh
go test -race -short ./...
go vet ./...
python3 -B tools/studio_architecture.py
python3 -B -m unittest discover -s tools -p studio_acceptance_test.py
python3 -B tools/studio_acceptance.py
```


## V351 地图标签堆保留链

2026-12-04，Apple M4、macOS 26.5、Chromium 159.0.8154.6。基于 `3cb9204` 的当前工作区，V349 和 V351 对同一个真实 Sandbox 场景做两个固定相位的 GC 后堆快照。原实现的 Pixi `CanvasTextMetrics` 测量缓存引用每次重建生成的独立样式。复用色板中的不可变测量样式后，EAST 和 WEST 各自从第一份到最后一份快照均保持同一个实际缓存键。原实现每个标签从 11 个增至 48 个。分别按堆中实际属性关系和唯一字符串核对，已用两种方式验证。真实资源释放试验两次均退出 0。

早晚快照同时指向 Chromium DevTools 的真实网络诊断资源。移除控制台诊断条目后，首次对照的 JS 堆读数未下降。浏览器诊断对象、JIT 指令与应用的 Pixi 缓存保留各自口径。新 JS 堆仍有增长，半小时对照继续。比较摘要 [随仓库保存](evidence/browser-label-cache-comparison.json)，三份原始堆快照分别位于 `/private/tmp/worldfabric-v349-browser-heap/` 和 `/private/tmp/worldfabric-v351-browser-heap/`，运行日志 `/private/tmp/worldfabric-v349-browser-heap.log` 和 `/private/tmp/worldfabric-v351-browser-heap.log`。

```sh
WF_STUDIO_BROWSER_STABILITY_SECONDS=240 WF_STUDIO_BROWSER_HEAP_DIR=/tmp/worldfabric-browser-heap   WF_STUDIO_BROWSER_STABILITY_REPORT=/tmp/worldfabric-browser-heap/stability.json make studio-browser-stability
python3 -B tools/studio_browser_heap_review.py /tmp/worldfabric-browser-heap/early.heapsnapshot   /tmp/worldfabric-browser-heap/late.heapsnapshot --label EAST --label WEST
```


## V352 正式世界管理组合

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium。冻结工作树 `f3e1e3333cfea21521a96996ad3cebd929c58d58`。隔离持久 Mesh 和独立 etcd 验证受授权的 World 拓扑正式发布、暂存取消和目标替换。浏览器确认当前 World、Space、实例、目标和版本，Runtime 持久收据及实际 Authority、Epoch 和旧围栏可独立核对。Worker 准入、退役、排空、Sticky 权威迁移和精确实体移除同时通过。各写操作使用真实授权及工作台审计。所有实际组和 Chromium 专项退出 0，原始日志 `/private/tmp/worldfabric-v352-current-production-controls.log`。与规范条目对照，管理对象是 Runtime 已配置并可访问的 World，物理进程和持久 World 的全局启停由部署配置决定。

```sh
make studio-production-control-e2e
```

## V354 断流驱动复验

2026-12-04，Apple M4、macOS 26.5、Chromium。V353 的驱动在首次摄像机更换订阅时准备关闭已经结束的流，首次迭代停止。保留失败日志。驱动改为只选择已经收到真实 Snapshot 且当前仍打开的实际连接，选中连接后记录切断时刻。等待新流返回真实基线、收到 Runtime 移动、核对录制摘要、卸载及释放的原有端到端断言保持。45 秒预试验通过，12 轮实际重连及释放，报告与浏览器退出状态一致。原日志 `/private/tmp/worldfabric-v353-browser-palette-full.log`，复验日志和报告 `/private/tmp/worldfabric-v354-browser-45.{log,json}`。同源码半小时运行完成，资源释放与重连通过；渲染保留需要修复。见 V386。

```sh
WF_STUDIO_SANDBOX_PORT=8687 WF_STUDIO_BROWSER_STABILITY_SECONDS=45   WF_STUDIO_BROWSER_STABILITY_REPORT=/tmp/worldfabric-browser-45.json make studio-browser-stability
python3 -B tools/studio_stability_review.py browser /tmp/worldfabric-browser-45.json --seconds 45
```

## V355 授权采集与能力边界

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium。冻结工作树 `f3e1e3333cfea21521a96996ad3cebd929c58d58`。实际 etcd 和持久 World 验证了可扩容 Sticky 通过正式准入留存规范预留信息，固定 Sticky 无对应 capability，授权主体直接请求也返回 Unsupported。真实 Production 管理通过两种独立许可验证限时 Worker Trace 和有界 Observation Capture。其他证书的实际请求被拒，获得授权后真实结果、审计和同实例回放均通过。全部退出 0，原始日志 `/private/tmp/worldfabric-v355-production-capture-and-unsupported.log`。

```sh
make studio-build
WF_STUDIO_MANAGED_RECORDING_BROWSER=1 WF_STUDIO_TRACE_CAPTURE_BROWSER=1   go test -count=1 -timeout=7m ./tests/distributed   -run '^TestProductionManagement(CapturesTracesOnlyInAuthorizedWorkerWindow|CapturesOnlyConfirmedDurableViewport|WorkerAdmissionMatchesStickyLayout)$' -v
```


## V336 完整引擎回归

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1 与本地 etcd。冻结树 `c79d0339f81250584cd01c167e234740f82f23fe` 执行 `make verify GO_TEST_TIMEOUT=30m`。全仓普通及 Race 通过，其中实际分布式包分别耗时 1309.122 秒和 1178.988 秒，随后 Go vet 通过。原始日志 `/private/tmp/worldfabric-v336-go-current-full.log`，退出 0。

对照当前 Trace 关联及最终管理测试的冻结树 `f3e1e3333cfea21521a96996ad3cebd929c58d58`。Go 源码差异仅含 Management v1、Studio 管理入口、wfctl 及对应测试。Workspace 和最新冻结树的全部 Go 文件逐路径 SHA-256 完全一致。Runtime 核心、Profiles、协议和进程入口的实际源码在前后两次冻结中一致，最新树同时通过 V350 的短竞态、架构及 Go vet，以及 V346、V352、V355 的真实 Management 分布式专项。最终含新 Management 增量的完整复验独立执行。

```sh
make verify GO_TEST_TIMEOUT=30m
go test -race -short ./...
go vet ./...
```


## V360 安全模式与管理架构复核

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1，冻结树 `f3e1e3333cfea21521a96996ad3cebd929c58d58`。架构检查报告无禁止依赖。聚焦 Race 全部退出 0，覆盖 Sandbox 的真实独立场景、测试运行和取消、负载进度、配额归还及受保护的 Production TLS 鉴权、范围拒绝、审计和视口资源清理。短模式对需要外部进程的特例保持显式跳过。实际进程的互操作另见 V362。原始日志 `/private/tmp/worldfabric-v360-review-security-api.log`。

```sh
python3 -B tools/studio_architecture.py
go test -race -short -count=1 -v ./internal/managementhttp ./internal/studio ./management/v1 ./scenario ./scenario/sandbox ./scenario/standard
```

Production 隔离在实际三 World 本地部署、实际持久集群分工及领域操作中复核。V130 验证直接调用被禁用的实验、配额和不同主体，V348 验证证书到角色、真实关联接口的拒绝和授权空结果，V346 及 V355 验证真实持久 Worker 的能力、控制凭据、范围及审计。Production 的部署能力以启动配置为准。Development 支持观察、诊断、指标和浏览器录制。场景命令与实验处理器仍要求 Sandbox。原生单来源及失联情况从真实 Worker 和依赖节点报告，具体恢复能力因运行模式而异。

## V362 实际 mTLS 进程和 Trace 脱敏

2026-12-04，同 V360 冻结树及工具链。完整 `go test -race -count=1 -v ./internal/managementhttp ./internal/telemetry` 退出 0。实际 worldd 通过本机 mTLS 位于独立监听。wfctl 用文件凭据正常读取运行中的实体。未经允许的诊断读取遭服务端拒绝，缺少客户端证书时握手失败。结构化审计测试验证真实允许与拒绝决策，并检查实际 Bearer 凭据没有进入审计结果。重定向测试使用真实 TLS 监听，目标未收到后续请求。Worker Span 测试核对实际层级、错误码及脱敏后的属性，OTLP 用实际隔离 HTTP 采集链验证进程内 Span 编码及跨 HTTP 上下文。应用可配置的外部采集后端另受部署网络和访问策略约束。日志 `/private/tmp/worldfabric-v362-production-trace-redaction.log`。


## V363 真实 Workspace 加载与复验

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1 及 Chromium 159，冻结树 `82cabd9241952aa821c4c7d356d22a4d25b4d59d`。Playwright 暂缓对实际场景目录的读取以核对加载状态，真实连接中断后确认请求失败，通过界面重试真实 Sandbox 目录，启动正式 MMO Runtime。打开 Load Lab 后核对服务首次返回的实际空历史及显示。后续浏览器专项运行真实 Load Lab 并导出数据。完整本地 Chromium 22 项通过，已按案例结果和运行器汇总交叉核对。

V359 和 V361 并行共用输出目录时出现 Playwright 追踪文件缺失。保留初次失败日志。使用同一冻结源码，分开浏览器产物路径后重跑，两组均退出 0。未改变产品动作或等待判据。

```sh
make studio-build
WF_STUDIO_SANDBOX_PORT=8287 WF_STUDIO_ATTACHED_PORT=8288 WF_STUDIO_RUNTIME_PORT=8289   npm --prefix web/studio run e2e -- --output /tmp/worldfabric-local-test-artifacts
```

原始日志在 `/private/tmp/worldfabric-v359-workspace-{targeted,full}.log` 与 `/private/tmp/worldfabric-v363-workspace-rerun.log`。

## V365 Production 浏览器模式和隔离

2026-12-04，同 V363 冻结树及 Chromium。使用独立试验端口和 Playwright 产物目录执行 `make studio-production-e2e` 对应的 `tools/studio-production-e2e.sh`。独立 Python mTLS 工作进程验证凭据绑定，Chromium 10 项通过。按测试逐项和汇总交叉核对。测试覆盖同名和不同名 World 的重叠实体 ID、Viewer 与其他角色的能力、直接禁止实验、两个主体同时建立真实观察、限额释放，以及失联、过期和权限拒绝进入 Inspector、Profiler 与暂停 Timeline 的清理。原始失败和通过分别见 `/private/tmp/worldfabric-v361-current-production-browser.log` 及 `/private/tmp/worldfabric-v365-current-production-browser.log`。

## V367 生产管理输入上限与持久结果

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1 和 Chromium 159，冻结树 `3f75d00797d768bc0063f856f5447caa50b350af`。使用实际授权 Operator 对真实活动且可取消的暂存拓扑提交未知字段、追加 JSON 和超出 2 KiB 的请求。前两项返回 `400 invalid_query`，超限请求在 Production Studio 接入层返回 `403 permission_denied`。未留下动作审计且真实拓扑仍可管理。合法浏览器确认后返回真实 `canceled`，审计可在 Studio 重启后读取，原拓扑与权威 Epoch 保持。V364 初次夹具预期超限也返回 400，实际接口按上述入口策略拒绝。V367 使用实际契约复测通过，同范围另有五种真实 Management Bearer 角色校验。日志 `/private/tmp/worldfabric-v364-browser-contract.log` 和 `/private/tmp/worldfabric-v367-browser-contract.log`。

```sh
make studio-build
WF_STUDIO_PRODUCTION_CONTROL=1 go test -count=1 -timeout=4m ./tests/distributed   -run '^TestProductionManagementCancelsDurableTopologyBeforeAuthorityChanges$' -v
```

## V368 持久 Mesh 与实验工作空间

2026-12-04，同 V367 冻结树及工具链。持久 Mesh 的浏览器例行组通过 11 项。区域 Ghost 用例依赖专门拓扑，独立在 V344 实际通过。Chaos 浏览器工作区全组 10 项通过。用例执行正式事件链、独立 Gateway、真实存储故障、Worker 接管、诊断与迁移。同一 Sandbox 中真实运行多个 Worker，浏览器观察 Mesh Load Lab 进度、报告导出、历史重开、取消与实际进程回收。各组逐项和汇总独立核对。

```sh
make studio-mesh-e2e
make studio-chaos-e2e
```

日志 `/private/tmp/worldfabric-v368-workspace-{mesh,chaos}.log`。12 个工作空间的模式和来源范围见 [能力矩阵](capabilities.md)，每种错误及权限状态按验收矩阵单独跟踪。


## V370 WebGL 着色器与纹理监听器保留

2026-12-04，Apple M4、macOS 26.5、Chromium 159 headless shell、真实 Sandbox MMO Runtime。V357 以未补 WebGL 依赖修正的源码运行 600 秒。独立 CDP 驱动只使用 Page、Runtime、Memory 和 HeapProfiler，真实连接接收 Snapshot 后关闭，随后重新观察真实移动 Delta，校验录制 SHA-256 并卸载地图。242 个释放样本全部回到零开放观察 WebSocket、零地图 Canvas 和一个页面文档。DevTools 网络历史节点在两份堆快照均为零。两个 Pixi 地图标签缓存各保留一个键。此时同一个 Graphics Shader 和全屏三角形 Shader 的源缓存分别从 50 增至 235。全局 WHITE Texture 的 change 监听器从 51 增至 236。

绑定链显示每个新 WebGL Context 的后缓冲着色器保留 BindGroup 监听器。Pixi 8.23.0 也以带重复调试编号的 GLSL 构造全局着色器键。Studio 锁定现有版本，安装时对这两条内部着色器使用固定调试名，并在后缓冲销毁时回收其着色器监听。补丁同时覆盖 ESM 和 CommonJS。源码变动或依赖升级时需重新核对这两处生命周期。 [PixiJS 着色器缓存说明](https://github.com/pixijs/pixijs/issues/12213) · [后缓冲销毁修复](https://github.com/pixijs/pixijs/pull/12309)

V370 启用上述修正后按同一脚本运行 183.005 秒，76 个释放样本全部满足原资源检查。四个被追踪的文字及着色器键均各保留一个，WHITE 的 change 监听器早晚各为一个。对相同的第 30 到第 70 轮计算 GC 后堆增长，V357 为 496404 B，V370 为 211392 B。两项增长和检查点数用 Python 和 jq 独立复核。浏览器代码、运行时编译和性能条目的其余保留继续由完整半小时试验测量。本案为本机 Chromium，不能替代其它浏览器及 GPU 的实际行为。受关注的保留源和退出状态见 [对照 JSON](evidence/browser-webgl-retention-comparison.json)。原始报告、堆及驱动日志分别在 `/private/tmp/worldfabric-v357-chromium-direct-600/` 和 `/private/tmp/worldfabric-v370-chromium-direct-180/`，独立驱动 `/private/tmp/worldfabric-v356-native-chromium.mjs`。

```sh
make studio-build
WF_STUDIO_BROWSER_HEAP_DIR=/tmp/worldfabric-browser-heaps WF_STUDIO_BROWSER_STABILITY_REPORT=/tmp/worldfabric-browser-stability.json   make studio-browser-stability WF_STUDIO_BROWSER_STABILITY_SECONDS=1800
python3 -B tools/studio_browser_heap_review.py /tmp/worldfabric-browser-heaps/early.heapsnapshot   /tmp/worldfabric-browser-heaps/late.heapsnapshot --label EAST --label WEST --verify-webgl
```


## V374 工作流所定义的真实 Linux 报告

2026-12-04，OrbStack Linux arm64 容器，Go 1.23.0，固定 etcd 3.7.1，冻结树 `6d72695639f74074e92ec65caa4ab95cd7e82a59`。从 `.github/workflows/go-ci.yml` 的 Studio 作业直接提取五条 wfctl 验收命令，在断网容器运行。依赖从只读 Go 模块缓存取得并通过 `go mod verify`。真实本地场景、工作区性能冒烟、隔离双 Worker 命令链路恢复、持久移交和原 Gateway 会话恢复全部退出 0。

生成的十个文件与工作流上传路径逐一匹配。JUnit 70 项，全部通过且无跳过。独立 Ruby 与 Python 统计一致，Python 另按实际场景 ID 和步骤 ID 逐项与 JSON 对照。首轮本机提取器使用系统 Ruby 未提供的数组方法，在容器启动前退出，随后使用该 Ruby 支持的接口复验。工作流保持相同的命令。普通和手工扩展工作流的 YAML 均可解析。托管调度及 GitHub artifact 服务未执行，本案中的 CI 集成证据来自实际工作流命令、所产报告及上传路径。本机运行只访问隔离资源。 [汇总 JSON](evidence/linux-ci-scenario-report-summary.json)

复现命令见 V241，当前工作流路径和原始输出位于 `/private/tmp/worldfabric-v374-linux-ci/`。手工扩展的实际 Linux 百万实体对照见 V320，独立半小时 Go 和 Chromium 入口见 V322、V331 及 V370 的复现命令。

## V376 验收矩阵结构与证据复核

2026-12-04，Apple M4、macOS 26.5。对当前实际矩阵运行契约锚点验证、字段和状态验证、证据索引和局部段落链接验证，回归测试八项通过。独立 awk 与验证器计算同一清单，两者同意清单分母和各项状态。完整契约与保留的原稿逐字节相同。逐条证据的环境、命令、退出状态、实际结果、报告位置及边界按适用范围链接。例如 V336 提供冻结引擎、正式测试和执行结果，V363 与 V367 提供实际浏览器和失败修复过程，V370 提供堆结构和可读报告，V374 提供真实 Linux 机器报告。验收矩阵保留未完成状态并单独判定每个强制需求。

```sh
python3 -B tools/studio_acceptance.py
python3 -B -m unittest discover -s tools -p studio_acceptance_test.py
git diff --check
```


## V378 真实桌面和窄屏布局

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1 和 Chromium 159，冻结树 `81e71df16493ae79f347fa82851a3d169e16c025`。从干净依赖构建启动真实 Sandbox。独立浏览器核对实际视口 Snapshot 含真实实体、稳定同步、桌面可用的键盘尺寸控制和窄屏继续显示地图。检查实际桌面及窄屏截图中的地图、Inspector、运行状态、原生事件视图、布局换行及图层可用性。浏览器无 pageerror。原始日志和图片 `/private/tmp/worldfabric-v378-browser-visual/{browser.log,desktop.png,narrow.png}`。正式交互复现见 `make studio-e2e` 中的独立 Runtime 、地图手势及键盘尺寸用例。

## V379 真实模拟重放的范围复核

2026-12-04，同 V378 冻结树。固定 Tick 真实 Runtime 执行同一种子及同输入顺序，核对权威切换、计时器的确定顺序、状态摘要、业务结果和首个差异。非支持的 Runtime 数据由验证器拒绝。三轮聚焦 Race 退出 0。V374 在独立环境再执行实际持久场景验证回执、状态与原生阶段。持久场景的复现方式按 Input Re-execution 说明，固定 Tick 的确定性证明限于实际归档契约。原始日志 `/private/tmp/worldfabric-v379-deterministic-replay.log`。复现命令如下。

```sh
go test -race -count=3 -v ./recording ./internal/studio -run 'Test(Simulation|SandboxReplay|Inspect)'
```

## V381 SLG 路线及计时器地图图层

2026-12-04，同 V378 冻结树和 Chromium。加载 `slg-sticky` 后选中实际部队，提交有限速度的真实行军命令。等待正式 SLG Profile 返回实际路径点，Inspector 同时读取实际待处理的计划计时器。分别观察图层打开和关闭时的真实地图。行军轨迹和橙色计时器在关闭各自图层后消失，实际权威仍为 West。原始日志和图像 `/private/tmp/worldfabric-v381-slg-map/{browser.log,layers-on.png,layers-off.png}`。空间 Cell 与权威跨边界的独立自动用例见 V363 的真实 SLG 测试。V342 及 V374 提供兼容环境和同一个 Profile 执行器的正式验收。


## V373 十分钟配对着色器和浏览器保留

2026-12-04，Apple M4、macOS 26.5、Chromium 159 headless shell，依赖补丁配对按 V370。关闭 CDP 的 Network 域运行同一实际 Sandbox 创建、移动、重连、录像和卸载。修复版 247 轮全部释放 WebSocket 和 Canvas，仅有一个页面文档。两个标签、两个 Shader 键和 WHITE 监听器在各自早晚快照中都各保持一个。未修复基线 V357 同口径 242 轮，Shader 键和监听器重复留存。两组 DevTools Network 节点均为零。

按相同时间窗比较 GC 后 JS 堆，基线的三个中位数分别为 8,925,716、9,723,416 和 10,126,044 B，修复版为 8,366,856、8,563,988 和 8,762,026 B。检查点经运行器及独立 JSON 计数核对，堆中位数用统计库和排序中点分别计算。已用两种方式验证。修复版早晚堆快照仍有增长。最大增加项为 V8 InstructionStream、TrustedByteArray 与 ProtectedFixedArray，另有 Chromium Performance 的限量条目。未修复案中的重复全局 GLSL 字符串在修复版已降为稳定键。半小时 Chromium 继续独立验证。 [配对原始采样摘要](evidence/browser-webgl-retention-600.json)

原始比较脚本、日志与堆见 `/private/tmp/worldfabric-v373-chromium-direct-600/`、`/private/tmp/worldfabric-v373-diff.log` 和 V370。复现命令与正式浏览器入口见 V370。

## V384 Development 授权调试访问

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1，冻结树 `81e71df16493ae79f347fa82851a3d169e16c025`。使用单独临时 CA、客户端证书及 Developer 凭据在 loopback 启动 Development 的实际 worldd。正式 Management 诊断与独立 wfctl 进程都读取真实 simulation.tick。无 Bearer 返回 401，超范围 World 和浏览器模式无关的控制请求返回 403。Development Studio 的观测、Profiler 和录制由其实际本地入口另行验证。调试读访问受授权，Runtime 写入仍使用 Production 显式动作。初次夹具将实际 JSON 的 metrics.samples 当成一级数组，检查器退出 5。修正报告路径后同一程序和独立 JSON 校验退出 0。原始日志 `/private/tmp/worldfabric-v383-development-mtls.log`、`/private/tmp/worldfabric-v384-development-mtls.log`，机器报告 `/private/tmp/worldfabric-v384-dev-diagnostics-report.json`。启动和认证配置见 [安全与运行模式](security.md)。

```sh
worldd -management-listen 127.0.0.1:8594 -management-mode development   -management-access-file access.json -management-cert-file server.pem   -management-key-file server-key.pem -management-client-ca-file client-ca.pem
wfctl diagnostics report -runtime https://127.0.0.1:8594 -token-file developer.token   -ca-file server-ca.pem -client-cert-file client.pem -client-key-file client-key.pem
```


## V380 最新 Studio 自动化验收

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Node 26.12.0、Chromium 159。当前代码冻结树 `81e71df16493ae79f347fa82851a3d169e16c025`。`make studio-build` 从干净 npm 依赖构建，实际运行锁定的 Pixi WebGL 补丁和正式 Web 构建。V377 在多个 Chromium 实验并行运行时，性能冒烟的 Runtime Only 实际记录 16 Tick，P95 为 109070459 ns，当时的预算要求至少 19 Tick，周期 50 ms。命令退出 2，输出保留。调整包测试调度且另外两组独立浏览器结束后，按完全相同的场景及性能阈值重跑。V380 的 `make studio-test` 和本地 Chromium 全组退出 0。正式 Vitest 7 项，Chromium 22 项，通过数依照案例和汇总独立核对。

```sh
make studio-build
GOMAXPROCS=2 GOFLAGS=-p=1 make studio-test
WF_STUDIO_SANDBOX_PORT=8287 WF_STUDIO_ATTACHED_PORT=8288 WF_STUDIO_RUNTIME_PORT=8289   npm --prefix web/studio run e2e -- --output /tmp/worldfabric-local-candidate-artifacts
```

原始日志分别为 `/private/tmp/worldfabric-v377-final-{build,test}.log` 和 `/private/tmp/worldfabric-v380-final-{test-isolated,ui}.log`。全仓普通 multi-process 测试另在冻结 Go 源码 `f3e1e3333cfea21521a96996ad3cebd929c58d58` 中通过，实际分布式包运行 1733.553 秒。该冻结树的全仓 Race 仍独立运行，已有早一冻结引擎 V336 的完整普通及 Race 证据。

## V387 构建一致性和文档内链

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1 与 Node 26.12.0。分别对 V371 与 V380 的独立冻结工作区比较实际构建产物。Web 的 22 个产物逐文件 SHA-256 与逐文件比较一致。两份 studiod 均用相同 `go build -trimpath -o DEST ./cmd/studiod`，二进制 `cmp` 与 SHA-256 均一致，摘要为 `c81dc17dfad44daf1bb075e36c56cda8d1513702274ab3799beb17f67730f75d`。初比不同是 V371 浏览器测试曾单独构建无 trimpath 的诊断二进制，Go BuildSettings 确认差异后重新使用正式构建参数完成比对，无原构建参数修改。正式 `make studio-build` 和实际重复部署见 V184，以及 V380 最新兼容构建。

独立 Markdown 核对中英文入口、实际部署、性能、扩展与 ADR 的 32 份文档，检查 448 条本地链接和 213 个锚点，退出 0。按工具结果和检出文件列表对照。原 Goal 契约与原稿的字节比对继续一致。局部复现使用 `python3 -B tools/studio_acceptance.py`，文档的独立检查和相应清单另见 V342 与 V376。

## V389 工程约束与回归复核

2026-12-04，Apple M4、macOS 26.5。依赖图检查、契约逐行比对和真实用例相互独立。运行前复核现有工作区规范及 Git；工程按实际差异分别使用单进程和持久多节点。对正常读、原生事件、权威状态、诊断、故障和回放使用实际 Runtime，验证报告记录实际退出、不同场景的范围并保留失败。主机上的实验仅运行本次创建的隔离进程及证书。生产模式的验收运行在同样受控的范围。正式权限及写入走引擎动作，初始权限、作用域和持久结果由测试交叉核对，详见 V352、V360 与 V367。

仓库保留目标契约、当前阶段、命令、报告、失败、复验和下一项条件。跟踪内容继续更新。分离的资料和验证入口见 V315、V339、V376。核心编译依赖及正式事件去锁定行为分别见 V350、V360、V171。候选优化是否采用依据实际预算，因果和阈值失败继续保留，例如 V185 与 V380。当前本地分支头仍为 `3cb9204b39c683e220f9a1665dce8cea3fe1dc1d`，操作期间 Git 暂存区为空。没有发布或更新远端分支。


## V386 Chromium 引擎保留诊断

2026-12-04，Apple M4、macOS 26.5，Chromium 159.0.8154.6。V354 完整 1800 秒组使用冻结源码 `2ef60f419b50cabc577e72c5622c64d270213dff`，377 轮全部重连并释放地图与观察连接，有 1131 个实际 Snapshot、1245 个 Delta，录制达到 240 帧。资源释放校验退出 0，着色器检查明确退出 1。配对的 graphics 和 big-triangle 键各增加 363，白纹理变更监听器增加 363。后 GC 堆三个分窗中位数为 11545526、12727796、13666468 B。原始报告、日志及两份堆样本在 `/private/tmp/worldfabric-v354-browser-1800.{json,log}` 和 `/private/tmp/worldfabric-v354-browser-heaps/`。

V386 保持已修复的地图、真实 Sandbox 和 150 轮 Snapshot、Delta、移动输入及重连和录制卸载。仅诊断 Chromium 使用 `--js-flags=--jitless`，同时禁用 DevTools 的网络日志域。四分钟后地图、连接、标签、着色器键和白纹理监听器均通过释放与堆结构校验。带脚本扩展区域的堆样本自有大小相差 63764 B，主要增加项为 Chromium 原生 Performance 时间线。正式运行仍使用默认 JIT。JITless 结果只用于定位剩余主堆增长来源，性能预算使用默认 Chromium。原始诊断为 `/private/tmp/worldfabric-v386-native-jitless-240/`，可检索的结果见 [对照摘要](evidence/browser-retention-diagnostic.json)。地图热点的有无增长同时用默认 Chromium 的 V357 与 V373 独立核对。

```sh
python3 -B tools/studio_stability_review.py browser /tmp/worldfabric-v354-browser-1800.json --seconds 1800
python3 -B tools/studio_browser_heap_review.py /tmp/early.heapsnapshot /tmp/late.heapsnapshot --label EAST --label WEST --verify-webgl
```


## V391 Chaos 浏览器状态及时效

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium。真实 `worldd`、`etcd`、Coordinator 及 Gateway 的隔离实验在实际 Worker 停止、恢复和权威检查的同时，浏览器单独中断进度 HTTP 读取。已收到的历史记录有过期提示，恢复后清除提示，真实最终报告与服务端审计一致。再次仅中断审计读取，浏览器显示明确错误和重试，实际数据恢复时自动显示通过记录。将同一用例放在先前冻结树 `81e71df16493ae79f347fa82851a3d169e16c025` 的浏览器产物，未出现过期提示而失败，退出 1。修复树 `19fe93b908605f1f7132f3282a306403b1166c76` 工程路径所用同源代码通过专项一次，退出 0。原日志 `/private/tmp/worldfabric-v393-chaos-before-fix/probe.log` 与 `/private/tmp/worldfabric-v391-chaos-workspace/probe.log`。浏览器传输条件由检测驱动控制，实验状态、持久化、回执及权威始终走真实 Runtime 和唯一沙盒实例。

```sh
make studio-build studio-chaos-binaries
WF_STUDIO_CHAOS_E2E=1 WF_STUDIO_CHAOS_PORT=8587 \
  WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" \
  npm --prefix web/studio run e2e -- --grep 'crashes and restarts'
```


## V371 正式 Chromium 半小时资源验收

2026-12-04，21:02 至 21:32，Apple M4、macOS 26.5、Go 1.27.1、Chromium 159.0.8154.6。Web 固定树 `794ae31161d050765c7c2eaa88624ea9b26a9ddc` 使用 V370 WebGL 修正，锁定的相同依赖编译工件与 V387 独立比较一致。复验期间，同一标签页打开由真实 Runtime 提供的世界，反复对已经收到基线的流断开并重新建立真实观察，执行实际移动，检查录制摘要并卸载地图。Chromium 退出 0。Playwright 工件路径保留了原始报告，并复制到仓库证据。

共 451 个释放检查点，真实 Snapshot 1350 个，Delta 1278 个，录制到达原有 240 帧限额，最后检查为 1800304 ms。每轮释放后的观察连接及地图 Canvas 均为 0，活动 Document 为 1。Playwright 的独立计数与 Python、jq 的原始记录检查一致。堆工具退出 0。EAST、WEST 单一标签缓存、graphics 与 big-triangle 的唯一着色器键、白纹理的单一变更监听器在早晚快照不变。原失败、修复前半小时与关闭 DevTools Network 的同比均单独保留。

默认 Chromium 后 GC 堆三个同口径窗口中位数为 10786660、11163392 与 11354016 B。DevTools Network 历史对象由 418 增至 9824。全部 1689 个晚样本原生 DOMException 均从 DevTools 控制台的全局句柄访问，早样本为 35。合计快照差分的其他主项包括 V8 指令流和编译对象。十分钟独立默认 JIT 对照没有上述 Network 历史和 DOMException，四分钟 JITless 诊断分离了编译器执行缓存。报告仍保留全部已采集的控制台消息、运行时间和堆增长。勘查方法、默认浏览器以及无 JIT 的试验范围不同，原设备的工作负载边界详见性能预算。Go 竞态版本的半小时释放见 V322。持久双 Worker 长时间只读、读写、配额与文件驻留分别见 V199、V232 和 V261。

```sh
WF_STUDIO_SANDBOX_PORT=8887 WF_STUDIO_BROWSER_STABILITY_SECONDS=1800 \
  WF_STUDIO_BROWSER_HEAP_DIR=/tmp/worldfabric-studio-heaps \
  WF_STUDIO_BROWSER_STABILITY_REPORT=/tmp/worldfabric-browser-1800.json make studio-browser-stability
python3 -B tools/studio_stability_review.py browser /tmp/worldfabric-browser-1800.json --seconds 1800
python3 -B tools/studio_browser_heap_review.py /tmp/worldfabric-studio-heaps/early.heapsnapshot /tmp/worldfabric-studio-heaps/late.heapsnapshot --label EAST --label WEST --verify-webgl
```

日志位于 `/private/tmp/worldfabric-v371-browser-1800.log`，堆样本位于 `/private/tmp/worldfabric-v371-browser-heaps/`。报告 SHA-256 为 `ff0761b317bd8f20a3993955a2a9020bdc8b12d6f7a66542dead41757d7a6135`。 [原始报告](evidence/browser-stability-webgl-1800.json) · [着色器、纹理与诊断对象](evidence/browser-stability-webgl-heap.json)

## V397 固定 Tick 外部输入归档

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1。wfctl 从文件或标准输入读取有界、字段受限的 JSON 输入计划，通过已有固定逻辑时钟和真正的 Runtime Record/Verify 路径。原有 `-seed` 使用同一默认预设。提供 `-plan` 时，输入的实际实体位置、顺序、Tick、计时器截止与输入值由档案保留。在固定 Tick 支持范围内，通过真实初始状态、事务结果及有序原生事件验收。包含新字段、额外 JSON、多余大小或相冲突的选项会被拒绝。真实 Go Race 测试重复三次，退出 0。聚焦 vet 通过。

独立编译的 CLI 从标准输入归档外部值，使用已归档六步重新跑出相同摘要 `c2c7ed22d167e4354f319907372f54eabf3ee7228bc49d68eaec0c4487c1d120`。随后仅改第二个同截止时间的指令值，实际 Runtime 在第 5 步执行计时器时返回 `state_digest` 差异，退出 1。Go 断言、jq 与 Python 对正式结构化结果独立检查。初版测试修改了先执行并在同 Tick 内随后被覆盖的第一个分量值，按 Tick 比较的结果一致；该观察保留为跨微步骤中间态的范围限制。保留具名场景的输入重执行，分布式调度仍标记为 Input Re-execution。日志及结果位于 `/private/tmp/worldfabric-v397-replay-input-race.log` 和 `/private/tmp/worldfabric-v397-external-*.json`。

```sh
go test -race -count=3 ./recording ./cmd/wfctl -run 'Simulation|Replay' -v
go vet ./recording ./cmd/wfctl
go run ./cmd/wfctl replay record -seed 1729 | jq '.plan' > /tmp/worldfabric-plan.json
go run ./cmd/wfctl replay record -plan /tmp/worldfabric-plan.json > /tmp/worldfabric-simulation.json
go run ./cmd/wfctl replay verify -file /tmp/worldfabric-simulation.json
```


## V394 最新真实隔离环境全组

2026-12-04，Apple M4、macOS 26.5、冻结树 `19fe93b908605f1f7132f3282a306403b1166c76`。从锁定依赖进行正式构建。Chrome 连接三个不同本机端口的 Sandbox、Studio 与独立 Runtime。运行本地 22 项和隔离持久 Chaos 10 项，实际两组均退出 0。错配和旧节点的详细负向路径，以及故障后原生事件与回执，按每组原始记录可检索。Chaos 使用独立进程 bundle 与 etcd 目录。原始日志和 Playwright 产物位于 `/private/tmp/worldfabric-v394-postfix-browsers/`。复现参照 V380 和 V391 的命令，Chaos 去掉 `--grep` 即运行完整组。

## V399 固定 Tick 捕获外部随机输入

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1。用实际 OpenSSL 随机源产生一个不从计划种子推导的外部数据值，归一化为受支持的定时器指令值。CLI 真实归档该值。两个独立 wfctl Runtime 进程从同一档案重放，结果逐字节一致。在同一档案仅替换被执行的外部值，实际执行到第 5 步返回首个状态摘要差异和退出 1。独立 jq、Python、字节比较一致。实际执行产物位于 `/private/tmp/worldfabric-v399-replay-captured-entropy/`。该检查针对固定 Tick Replay 契约。网络顺序、工作节点租约和存储故障的多进程实验仍为 Input Re-execution。

```sh
go build -trimpath -o /tmp/wfctl ./cmd/wfctl
/tmp/wfctl replay record -seed 2991 | \
  jq --arg fixture "$(openssl rand -hex 12)" '.plan | .inputs[1].value = $fixture' > /tmp/replay-plan.json
/tmp/wfctl replay record -plan /tmp/replay-plan.json > /tmp/replay-archive.json
/tmp/wfctl replay verify -file /tmp/replay-archive.json > /tmp/replay-first.json
/tmp/wfctl replay verify -file /tmp/replay-archive.json > /tmp/replay-second.json
cmp /tmp/replay-first.json /tmp/replay-second.json
```

## V401 Production 连接目录重新读取

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、固定的 Chromium。三个真实 Production Runtime 均为独立进程，分别签发 mTLS 和管理凭据。真实独立 Python Management 消费者首先验证作用域匹配以及跨实例凭据拒绝。用浏览器断开首次目录读取时，当前 Runtime 的观察流仍可获得最新基线；恢复网络后的目录重试显式显示等待，直到返回真实可访问连接。之后依次读取两个真实实例，继续验证身份和作用域变化。完整 Production Chromium 10 项通过，退出 0。旧构建使用同一用例未出现恢复入口，退出 1。旧日志位于 `/private/tmp/worldfabric-v402-directory-before-fix/browser.log`。通过日志位于 `/private/tmp/worldfabric-v401-directory-production/browser.log`。

```sh
WF_STUDIO_PRODUCTION_ALPHA_PORT=8594 WF_STUDIO_PRODUCTION_BETA_PORT=8595 \
  WF_STUDIO_PRODUCTION_PORT=8596 WF_STUDIO_PRODUCTION_GAMMA_PORT=8597 make studio-production-e2e
```

## V403 逐条验收百分比校验

2026-12-04，Apple M4、macOS 26.5。验收校验分别输出 CHK 清单和完整矩阵的比例，合同正文、来源行号、证据引用和退出语义保持兼容。测试在实际契约和矩阵副本独立改变清单状态与细项状态，验证对各分母及百分比的实际影响，覆盖原比例测试依赖至少存在一个 Partial 的假设。实际 9 项退出 0，独立 awk 及 Decimal 验证当前完整矩阵比例。当前 Goal 的逐条条件参照契约和矩阵状态。

```sh
python3 -B -m unittest discover -s tools -p studio_acceptance_test.py -v
python3 -B tools/studio_acceptance.py
```


## V400 全仓回归与最终 Go 增量

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd。冻结 Go 树 `f3e1e3333cfea21521a96996ad3cebd929c58d58` 运行 `make verify GO_TEST_TIMEOUT=30m`，普通、全仓 Race 和 vet 均通过，退出 0。真实分布式包在普通及 Race 分别运行 1733.553 和 1338.177 秒。原始日志 `/private/tmp/worldfabric-v358-latest-go-full.log`。逐文件用 SHA-256 将此冻结树的所有 Go 源、go.mod 及 go.sum 与最终冻结树 `854d44eb502d6b626d05b62b8e390869ed6ede39` 核对。唯一增量为 `cmd/wfctl/replay.go`、`cmd/wfctl/replay_test.go`、`recording/simulation.go`，引擎核心、存储、部署运行进程及 Management 协议源码相同。新冻结树全仓短 Race、vet、架构工具与矩阵校验通过。实际固定 Tick 命令行的三轮竞态和真实外部输入见 V397、V399，原始全仓短日志 `/private/tmp/worldfabric-v400-final-short-race.log`。

```sh
make verify GO_TEST_TIMEOUT=30m
GOMAXPROCS=2 GOFLAGS=-p=2 go test -race -short ./...
go vet ./...
python3 -B tools/studio_architecture.py
```

## V405 四 Worker 原预算复验

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、etcd 3.7.1。冻结工作区 `81e71df16493ae79f347fa82851a3d169e16c025`。等全仓竞态退出后，按 V222 的命令、固定负载、宽视口和原 500 ms 时隙执行两组逆序对照。每个阶段独立启动并验证真实四 Worker、独立 etcd、同一世界布局和真实 AOI 与移动输入。八个阶段均退出 0。每阶段完成 40 轮，1280 次输入和 320 次 AOI 查询，均成功且没有超时隙轮次。直接 v1 客户端独立轮询不同 Worker，比较完整视口实体集、实际状态变化和来源。Studio 观察分别收到实际 WebSocket 帧并核对无截断。用源报告独立复核轮次、结果和统计口径。保留早期并行情况下失败的 V222 数据，不改变原预算。原始回执、日志和逐臂报告 `/private/tmp/worldfabric-v388-layered-performance/*/mmo-4`。 [结构化原始指标摘要](evidence/four-worker-layered-rerun.json)

```sh
python3 tools/capacity.py --output /tmp/wf-layered-ARM --workers 4 --scenarios mmo \
  --entities 10000 --observers 8 --movers 32 --duration 20s --round-interval 500ms \
  --tick-hz 20 --tick-sample-ms 1000 --process-sample-ms 1000 --seed 42 --timeout 180 \
  --revisioned-work-index --durable-sticky-ownership --mmo-setup-spawn-batch \
  --replica-spatial-index --parallelism 32 --studio-observation PHASE OPTIONS
```

按 Runtime Only、Management 空闲、Management 主动轮询、Studio Live 及反顺序运行，各阶段的选项见 V222。

## V406 最终 文档与运行边界复核

2026-12-04，Apple M4、macOS 26.5。当前中英文 Studio 与根 README 的实际操作、协议、部署及决策文件逐项核对。候选 Markdown 本地链接和引用锚均可解析，Make 主入口均在仓库定义。正式部署与构建的重复实证见 V184、V387，最新本地、Chaos 与 Production 浏览器分别见 V394、V401。所记录的 Scope、Production 动作限制、当前生态工具、外部随机输入和性能预算均以实际 Program 和试验为依据。工程复核记录最初与现有数据源、回放种类、正式事件及安全语义。原验收矩阵的引用以 V403 工具检查。相关源仓库没有 Git 暂存操作，Git 身份为 hui。候选路径另外扫描私钥文件扩展和 PEM 私钥块，未发现匹配项。身份范围、凭据脱离浏览器及访问拒绝见 V360、V401。

退出、时间、环境、源码标识、复现命令、实际输出和限制的可复现记录分别在 V400、V405 和 V371。已知回归失败、复验及资源适用范围保留，包括 V222、V380、V391。核心 Runtime 与 Studio 依赖隔离，持久实验由固定沙盒编排。这里的工程约束审查是对候选版本和实际覆盖范围的核对。验收矩阵继续记录逐项结果。

```sh
python3 -B tools/studio_architecture.py
python3 -B tools/studio_acceptance.py
git diff --check
git diff --cached --quiet
git log -5 --format='%an %cn'
```


## V408 工作空间状态与来源

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium。对照真实连接说明、复验用例和 12 个工作空间的状态来源。当当前连接未建立或主体被拒时，外层切换到等待、断线或拒绝页，并在恢复后读取真实、独立基线。各工作空间的附加请求根据来源展示自己的空结果、超时、失联、过期、能力边界或操作结果。静态录制或完成报告明确显示采样和归档，实时可用性以当前来源为准。禁止运行的 Sandbox 能力由部署模式和服务端授权约束。状态覆盖及具体入口写入 [能力审计](capabilities.md#工作空间状态与证据)。

V407 专项保持实际地图包与原生事件 HTTP 请求独立延迟，等待时浏览器仍可观察真实实体并读取权威。Timeline 等待真实原生来源时只报告加载，成功收取正式结果后显示过滤无匹配。V404 的两类 Load Lab 独立使用真实本地 Runtime 和持久多进程 Mesh。采样已经出现在浏览器后，仅断开一次进度请求，保留最后样本并标记过期，真实进度新鲜后提示自动清除。运行 ID 和阶段结果仍与实际管理接口一致。三项分别退出 0，日志见 `/private/tmp/worldfabric-v407-timeline/local.log` 与 `/private/tmp/worldfabric-v404-load-freshness/{local,mesh}.log`。其他专项的真实拒绝、时间窗、节点失联、源恢复、留存、导入和操作信封分别见 V302、V323、V337、V346、V352、V363、V368、V391 与 V401。

```sh
make studio-build
npm --prefix web/studio run e2e -- --grep 'keeps genuine observation|measures a real local Runtime'
make studio-chaos-binaries
WF_STUDIO_CHAOS_E2E=1 WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" \
  npm --prefix web/studio run e2e -- --grep 'exports and reopens a real managed Mesh benchmark'
```


## V409 最终浏览器与场景候选

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium 159.0.8154.6、实际 etcd。冻结实现树 `719304e1b3ee5de1740f239e27583a1e8bf7f05c` 从锁定依赖重新构建，通过 `make studio-test` 及 7 个 Vitest。真实本地 Chromium 22 项、真实隔离 Chaos 10 项、普通持久 Mesh Chromium 11 项均退出 0。普通 Mesh 唯一条件跳过是专用边界 Ghost，用相同候选及适用区域副本设置独立执行，通过 1 项。实际用例行及各组汇总独立核对。原始产物 `/private/tmp/worldfabric-v409-final-browsers`。同一冻结树的 Production 第一轮在并发限额验证前得到 429，保存日志。诊断和修复后的完整通过见 V412。专用持久生产管理还另有 V352、V355、V367 的 mTLS、CLI、浏览器与持久审计证据。

```sh
make studio-build
GOMAXPROCS=2 GOFLAGS=-p=1 make studio-test
make studio-e2e
make studio-chaos-e2e
make studio-mesh-e2e
make studio-ghost-hotspots-e2e
```

## V410 最低 Go 版本与原引擎示例

2026-12-04，Apple M4、macOS 26.5、Go 1.23.12。对最终冻结 Go 源执行实际 `recording`、`cmd/wfctl`、`management/v1` 与 `scenario/standard`，均退出 0。使用相同最低工具链运行 `make demo`，默认 Runtime、MMO 与 SLG 的原入口均成功；实际 SLG 行军跨 Cell、更新 Epoch 和完成的输出保留。日志为 `/private/tmp/worldfabric-v410-final-min-go/{version,tests,demo}.log`。

```sh
env -u GOROOT GOTOOLCHAIN=go1.23.12 go test -count=1 -short ./recording ./cmd/wfctl ./management/v1 ./scenario/standard
env -u GOROOT GOTOOLCHAIN=go1.23.12 make demo
```

## V412 Production 额度夹具隔离

2026-12-04，Apple M4、macOS 26.5、Go 1.27.1、Chromium 159。V409 失败时，Playwright 实际 HTTPS 响应 trace 与正式服务审计均表明，按主体的生产限流在打开并发流前已经返回 429。较早用例的批量负向请求与该用例共用 Operator 主体。将并发额度测试改用独立 Operator 与 Viewer 的真实 mTLS 证书，分别使用正式权限；实际检查原并发上限、成功响应、已接入持续流、独立 Viewer、不合规视口和主动断开后的槽位恢复。服务端按正式配置运行。最新浏览器资产与冻结实现树逐个比较一致。独立重复两轮完整 Production 测试，每轮 10 项全部通过。两轮均有真实 Python Management 客户端及各进程的凭据作用域校验，日志为 `/private/tmp/worldfabric-v412-production-quota/pass-{1,2}.log`。V409 原始失败日志和 Playwright trace 保留。

```sh
WF_STUDIO_PRODUCTION_ALPHA_PORT=8594 WF_STUDIO_PRODUCTION_BETA_PORT=8595 \
  WF_STUDIO_PRODUCTION_PORT=8596 WF_STUDIO_PRODUCTION_GAMMA_PORT=8597 make studio-production-e2e
```

## V413 逐条完成及交付审查

2026-12-04。以完整契约、矩阵及熟悉的正式运行入口为依据，按 Stage 0 至 Stage 5 核对源码及实际产物。整体检查覆盖 Runtime 依赖、真实持久一致性和接管、Management v1 及权限、安全操作、CLI 与浏览器、场景及复现实验、录制和资源稳定性、形态可用性与实际部署。当前架构和 Go 结果见 V400，权限与显式模式见 V360、V412，性能见 V371、V405。完整客户端能力与真实差异状态见 V408、V409。共享工具和工作流的真实 Linux 验证见 V374，最低 Go 与既有 Demo 出口见 V410。冻结资产与可重复部署见 V184、V387，发现失败与重试按原测试预算保留。支持范围覆盖已记录的 Runtime 能力。外部托管工作流触发与上传按已验的 CI 定义和实际容器报告记录为未执行范围。

交付报告各节均具备实际运行证据及已知边界。验收矩阵机械核对逐字契约锚和独立证据来源，覆盖优先清单与逐项条目。所有强制验收按明确适用范围均通过。打开完整报告可导航至每个工作空间和对应原始证据。 [最终交付与限制](final-delivery-report.md)

```sh
python3 -B tools/studio_acceptance.py
python3 -B -m unittest discover -s tools -p 'studio_acceptance_test.py'
python3 -B tools/studio_architecture.py
git diff --check
```
