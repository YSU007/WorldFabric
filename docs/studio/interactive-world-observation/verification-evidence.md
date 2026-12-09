# 验证证据

## E01 修改前基线

2026-12-07，Apple M4、Darwin 25.5.0 arm64、Go 1.27.1。Git 修订 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，无修改运行。B1 退出 0。逐项范围见 [性能预算](performance-budget.md)。

```bash
# B1
go test -cpu=4 -run '^$' -bench '^(BenchmarkEntityMove|BenchmarkStableAOI|BenchmarkTick1024Movers|BenchmarkWideViewport)$' -benchmem -benchtime=300ms -count=3 ./engine/world ./management/local
# B2 工作区启用与停用对照，退出 0
go test -cpu=4 -run '^$' -bench '^BenchmarkTick1024Movers(WithSpatialTiles)?$' -benchmem -benchtime=300ms -count=3 ./engine/world
```

## E02 Runtime、HTTP 与安全

2026-12-07，同一配置，专项工作区基于 E01 修订。环境为临时进程及本机监听，包含真实 World / Space 与实体。

```bash
# T1 双 Cell 实体移动、边界 Ghost、拓扑版本和清理
go test -count=1 -run '^TestSpatialTilesTrackCanonicalPlacementAcrossCells$' ./engine/world

# T2 千实体及百万实体世界，真实 HTTP
WF_SPATIAL_TILE_MILLION=1 go test -count=1 -timeout=6m -v -run '^TestSpatialTilesCover' ./management/local

# T3 保护监听的权限、World 范围和审计
go test -count=1 -v -run '^TestProtectedManagementUsesTLSRolesScopesAndAudit$' ./internal/managementhttp
```

T1、T2、T3 退出 0。T2 参考对照逐一核验 256 个瓦片，根瓦片与完整瓦片页的逻辑实体总数分别为 1,000 与 1,000,000。地图 Bounds 横跨 1,000,000 × 250,000 世界单位，正负偏移分别为 1e12 与 −2e12。T3 通过真实 mTLS 验证 Viewer 拒绝、Developer 范围内读取、跨 World 拒绝和审计。

## E03 真实 worldd 和 wfctl

2026-12-07，于本地工作区编译、启动真实 `worldd`。T4 退出 0。运行时生成两条真实实体，CLI 的根、四个一级瓦片、独立 HTTP 根请求各自覆盖两条实体。三次查询使用相同实例。

```bash
builddir="$(mktemp -d)"
go build -o "$builddir/" ./cmd/worldd ./cmd/wfctl
"$builddir/worldd" -management-listen 127.0.0.1:17001
# 从另一个终端执行
"$builddir/wfctl" worlds overview -runtime http://127.0.0.1:17001 -world example -space overworld
"$builddir/wfctl" worlds tiles -runtime http://127.0.0.1:17001 -level 1 -tiles-wide 2 -tiles-high 2
curl -fsS 'http://127.0.0.1:17001/management/v1/spatial/tiles?world=example&space=overworld'
```

## E04 Studio 回归

2026-12-07，在含空间瓦片的隔离工作区运行 `make studio-e2e` 和 `make studio-test`，均退出 0。真实 Chromium 和 WorldFabric Runtime 跑通既有浏览器用例 22 项，其中包含原有地图缩放、框选、实体跟随和视口订阅。Studio 前端单元测试通过 7 项。新专项自动 LOD 与 AOI 编辑流程仍按 E2E-001 单独追踪。

## E05 Runtime Observer

2026-12-07，同一硬件，专项工作区保留真实多 Cell 世界与 Runtime 事件。开启竞态检测的专项用例退出 0。验证圆与矩形、迟滞、真实跨 Cell Reals 的 Membership、可见性策略、集合数量限制、提交冲突、回滚默认值、原生事件、Resync 和关闭释放配额。

```bash
# T5
go test -race -count=1 -run '^TestDebugObserver' ./engine/world
```

## E06 键盘地图交互

2026-12-07，隔离工作区运行 Chromium 并连接真实 Sandbox 和独立 Runtime。定向 E2E 退出 0，两个用例验证持续键盘平移、文本焦点隔离、Home、F、T 及工作台原有的地图工具和面板导航。首次运行发现 110 ms 的持续平移更新短于 140 ms 的订阅合并定时，连接反复被延迟。改为 330 ms 的连续视口发布后通过。前端单元测试 9 项通过。

```bash
# T6
make studio-build
npm --prefix web/studio run test
npm --prefix web/studio run e2e -- --grep 'pans, zooms|resizes the live workbench'
```

## E07 Observer 管理检查与引擎回归

2026-12-07，T7 退出 0。Runtime 创建调试观察者后提交配置，真实 HTTP 查询读取相同的实际配置修订与成员。事件带配置修订、调试范围和 Observer ID。关闭后查询返回未找到。真实 mTLS 验证 Viewer 和跨 World 查询被拒绝，Developer 可在许可范围读取。

```bash
# T7
go test -race -count=1 -run '^(TestDebugObserversExposeRuntimeMembershipAndConfigurationEvents|TestProtectedManagementUsesTLSRolesScopesAndAudit)$' ./management/local ./internal/managementhttp
```

同一阶段在目标仓库执行 `go test -race -short ./...` 和 `go vet ./...`，均退出 0。短模式不计入需要长时运行和多进程的专项验收。

## E08 Studio 自动 LOD

2026-12-07，Chromium 连接独立真实 `worldd`。T8 退出 0。测试自动启用远景瓦片，确认第 4 层 256 瓦片覆盖两条真实实体，详细实体列表退出。随后真实滚轮操作切至详细实体流并显示目标，按 Home 恢复服务端瓦片。首次运行缩放量在非正方形视口中尚未达到切换阈值，使用足以跨越阈值的滚轮增量后通过。单元验证覆盖大坐标、预算和切换滞回。

```bash
# T8
make studio-build
npm --prefix web/studio run e2e -- --grep 'Runtime spatial tiles|pans, zooms'
```

## E09 大坐标真实浏览器验收

2026-12-07，真实 `worldd` 的独立大地图配置，Apple M4，Chromium。T9 退出 0，单个真实浏览器用例覆盖全 Space 瓦片、画布中心缩至不足 100 世界单位的详细视口、检查实体、定位、地图命中及重新 Fit World。前端 14 个单元测试通过，包括大坐标往返、锚点与有限缩放。

```bash
# T9
make studio-build
WF_STUDIO_LARGE_COORDINATE_E2E=1 npm --prefix web/studio run e2e
```

## E10 分级查询与 CLI 读取

2026-12-07，T10、T11 退出 0。T10 分别对 1,000、100,000 和 1,000,000 个真实 Runtime 实体验证同一完整瓦片窗口。10 万及百万各采样 64 次 HTTP 响应体，实际字节和延迟见 [性能预算](performance-budget.md)。T11 测试真实 Runtime 创建的 Observer，通过 wfctl 匹配返回的 ID、修订及 Membership。

```bash
# T10
WF_SPATIAL_TILE_MILLION=1 go test -count=1 -timeout=6m -v -run '^TestSpatialTilesCover' ./management/local
# T11
go test -count=1 -run '^TestWfctlReadsActualDebugObservers$' ./cmd/wfctl
```

## E11 全量 Go 套件的时限

2026-12-07，目标仓库的 `make verify` 在第一步 `go test -timeout=20m ./...` 退出 2。`tests/distributed` 运行至套件时限，跟踪显示当时正在执行 `TestWorkerRestartsAfterConfirmedMembershipLeaseLoss`，该用例距启动 5 秒。退出后停止这次实验遗留的 Coordinator、Worker 和 etcd。该运行不能作为完整通过的证据。

单用例复现命令为 `go test -count=1 -timeout=3m -v -run '^TestWorkerRestartsAfterConfirmedMembershipLeaseLoss$' ./tests/distributed`。短模式竞态检查和 Go 静态检查分别记录，不继承完整套件结论。

单独复跑 E11 的 Worker 租约重启用例退出 0，测试实际耗时 4.86 秒。该结果可确认被套件总时限截断的用例单独通过。

## E12 合并工作区验收

2026-12-07，目标工作区的 `go test -race -short ./...` 和 `go vet ./...` 退出 0。隔离工作区同一实现的 `make studio-test` 退出 0，通过 14 项前端单元测试。默认 `make studio-e2e` 退出 0，通过 23 项真实浏览器用例，其中 Auto LOD 验证了远景关闭详细 WebSocket、近景重新建立连接。大坐标专项按 E09 单独执行。

```bash
python3 tools/studio_acceptance.py --interactive
python3 tools/studio_acceptance.py
python3 -m unittest discover -s tools -p studio_acceptance_test.py
```

专项矩阵校验、原 Developer Platform 矩阵校验及 10 项校验工具测试均退出 0。

## E13 受控 Runtime AOI 编辑

2026-12-07，于 Apple M4 本机隔离工作区运行，基点为 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 和已记录的交互式世界观测变更。

- T12 驱动真实 Runtime，验证同请求重复创建返回相同租约、参数冲突、配额耗尽、半径变化导致真实 Enter、过期修订拒绝关闭、默认值重置导致真实 Leave、到期回收及宿主取消回收。
- T12 在真实 mTLS Management Listener 验证 Operator 无授予时拒绝、超出 Space 时拒绝、正确授权后创建及审计记录。
- T13 通过 Chromium 浏览器的沙箱场景拖动真实地图手柄。读取正式 Management 投影确认拖动期间修订及有效半径不变，提交后半径、修订和成员变化同时可读。Escape 取消矩形草稿，恢复默认成员后关闭。
- T14 使用正式 `wfctl` 和真实 mTLS Management Listener 验证创建、完整配置、重新采样、重置及按修订关闭。

```bash
# T12
go test -race -count=1 -run '^(TestManagedDebugObserverLifetimeAndRevision|TestDebugObserverControlRequiresExplicitMutualTLSGrant)$' ./management/local ./internal/managementhttp
# T13
make studio-build
npm --prefix web/studio run e2e -- --grep 'real sandbox Debug Observer'
# T14
go test -race -count=1 -run '^TestWfctlControlsActualDebugObserverOverMutualTLS$' ./cmd/wfctl
```

基于同一变更组，`go test -race -short ./...`、`go vet ./...` 和 `npm --prefix web/studio run test` 均退出 0。单元测试 14 项。完整 `make studio-e2e` 在 Chromium 通过 24 项，包含新加的 AOI 场景。受控 CLI 测试独立加上 `-race -count=1` 复跑，退出 0。

最终版本同步到指定工作区后，按下列命令独立复验。Go 竞态、静态分析、前端构建及真实 Runtime Gizmo 场景均退出 0。

```bash
go test -race -short ./...
go vet ./...
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- --grep 'real sandbox Debug Observer'
```

## E14 Studio 键位与输入上下文

在 2026-12-07 的交互式观测工作区运行，基点为 `7641c56a1504be6f00226e99f5b2476d0e1605cb`。浏览器为本机 Chromium。连接真实独立 `worldd`、Studio Server 以及本机 Sandbox，前端从实际构建产物加载。

- T15 运行 Vitest，验证版本化预设、格式校验和版本迁移、显式取消绑定、上下文冲突、保留键、Ctrl/Cmd、AltGr、IME 及物理键和语义字符的区别。这一台机器并未运行 Windows 或 Linux 原生浏览器。
- T16 在独立 Runtime 的 Chromium 页面改绑框选和图层动作，拒绝保留键和重复操作，恢复默认，导入导出并复验刷新后的实际绑定。命令面板执行图层与工作区动作并显示无 Trace 能力时的原因。数值定位由真实 WebSocket 的视口中心 `(5, -3)` 验证。模态窗口、文本输入和地图分别测试，截图由用例保存为 `keymap-settings.png`。
- T17 在实际 Sandbox 用键盘打开 AOI 编辑、调整预览、提交和取消。独立读取确认预览阶段 Runtime 未变化，提交后修订和成员发生变化，过程中未发出 Gameplay 命令。真实录制使用 Space 和方向键验证播放、暂停和 Seek。原工作台分隔条快捷键与地图控件保留。

```bash
# T15
make studio-test
# T16
make studio-build
npm --prefix web/studio run e2e -- --grep 'configurable Studio'
# T17
npm --prefix web/studio run e2e -- --grep 'real sandbox Debug Observer|records an observation replay|resizes the live workbench'
```

静态、输入、Runtime 和浏览器验收分开记录。当前的键盘路由覆盖摄像机、工作区、图层、临时 Debug Observer 和观察回放。Player Control Mode、指针层完整统一和跨浏览器专项仍列入后续验收。

最终工作区执行 `make studio-e2e` 和 `make studio-test`，退出 0。Chromium 通过 25 项，Vitest 通过 18 项，架构依赖校验通过。已检查 Chromium 实际截图，设置对话框居中，关闭后恢复原焦点。专项和原平台验收矩阵均通过结构验证。

## E15 Worker 瓦片、部分覆盖和迁移

2026-12-07，基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，包含本阶段的空间索引与 Management API 变更。Apple M4，Go 1.27.1，本地 Chromium 和真实 etcd。

- T18 真实 Coordinator、West、East 和 Studio。完整固定归属 Space 归并为两个逻辑实体。真实 East 停止后，Management 与 Chromium 显示 West 的一个已观察实体和缺失的 East。重启时拒绝旧实例，新实例恢复全覆盖。计数按每个 Tile 的独立坐标校验。Chromium 验证地图、连接指示和底部状态栏都反映部分覆盖，底部显示当次聚合计数。已检查截图 `mesh-partial-coverage.png`，其中地图和底部状态栏均显示 256 个瓦片，底部记录本次聚合的采样时间。
- T19 真实持久化迁移。模拟的第一次 Ready 失败先中止，正式重试触发持久化提交。确认目标 Epoch 增长后 Worker 瓦片最终从 West=1、East=0 协调为 West=0、East=1。持久化组的无 Worker 合并查询返回不支持。另一真实双 Worker 用例确认 West 持有 East 的一个 Ghost 时，West 的权威投影瓦片总数为零。
- T20 正式 `wfctl worlds tiles -worker east` 查询真实持久化 Worker，输出有独立来源、修订和已发布计数。投影计数测试覆盖拒绝更新、替换、跨瓦片移动、移除与重复来源拒绝。
- T21 复跑 10 万和 100 万实体。全 Space 定义不变，沿用独立全量参考计算，逐个比较真实 HTTP 响应的 256 个瓦片。两组均通过。每组采用 64 次 loopback 采样，P50 分别为 171.75 µs 与 187.417 µs，完整响应分别为 35,381–35,382 与 35,639–35,640 字节。此结果仅涵盖单进程全 Space 查询。

```bash
# T18
make studio-ephemeral-mesh-e2e
# T19
go test -count=1 -v -run '^(TestStudioReportsFailedReadyAndDurableCommandRetry|TestNativeWorkerOwnsBoundaryGhostBeforeAnyObserver)$' ./tests/distributed
# T20
go test -count=1 -v -run '^TestWfctlReadsActualWorkerTopologyCommandReceiptAndTrace$' ./tests/distributed
go test -count=1 -race -run 'TestTileCountsFollowAcceptedFeedPublications|TestMergeFixedWorkerTilesRejectsDuplicateAndForeignSamples' ./internal/meshreplica ./management/v1
# T21
WF_SPATIAL_TILE_MILLION=1 go test -count=1 -v -run '^TestSpatialTilesCover(HundredThousand|Million)EntityWorld$' ./management/local
```

取样覆盖支持固定归属 Mesh 和单 Worker。可迁移权威的全局原子计数、失联处的迁移协调及全局 Tile Delta 需要进一步验收。

指定工作区复跑 `go test -race -short ./...`、`go vet ./...` 和 `make studio-test`，均退出 0。Studio 架构依赖校验通过，Vitest 通过 18 项。用 `make studio-ephemeral-mesh-e2e` 的产物运行 `npm --prefix web/studio run e2e`，最终代码通过 25 项默认 Chromium 用例，另有 T18 独立多进程 Chromium 用例。T19、T20 和 T21 均退出 0。Go 非短模式的完整验证另行跟踪。

## E16 瓦片订阅、增量和重连

2026-12-07，基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，指定 WorldFabric 工作区。Apple M4，Go 1.27.1，本机 Chromium。测试使用实际 Runtime 发布、可独立使用的 Management 监听和真实 Studio 进程。

- T22 单进程实际生成并移动实体。256 瓦片全览首帧后只发送两个变化瓦片，独立核对源瓦片清零、目标瓦片加一及总数不变。同一测试验证空闲帧、客户端取消、新代次重新同步及实际连接配额释放。
- T23 真实本机 TLS 和角色策略下验证匿名、Viewer、越界 World 和错误 Origin 被拒绝。被授予诊断权限的主体可读取首帧；独立测试主体已满两条订阅时第三条被拒绝，有限瓦片查询仍能执行。生产 Studio 路由检查覆盖同一诊断权限。
- T24 Chromium 调用真实独立 Runtime，验证开启聚合后关闭详细 WebSocket、拉近后关闭旧瓦片流、Home 回到聚合。浏览器注入一次传输断开，随后从真实服务器获取新基线。实际双 Worker Chromium 在同一条聚合流内接收 East 停止后的部分覆盖。
- T25 正式 `wfctl` 通过独立 HTTP 监听读取持久化 East Worker。按 NDJSON 逐帧核对首份实际投影和基于同一订阅代次的下一帧。
- T26 前端单元验证错序、其他代次、重复帧、重复瓦片和越界替换。被拒绝的帧不修改既有基线。

```bash
# T22、T23
go test -race -count=1 -v -run 'TestSpatialTileWatch|TestProtectedManagementUsesTLSRolesScopesAndAudit|TestProductionSpatialTilesRequireDiagnosticsScope' ./management/local ./internal/managementhttp ./internal/studio
# T24
make studio-ephemeral-mesh-e2e
npm --prefix web/studio run e2e -- --grep 'switches between Runtime spatial tiles'
# T25
go test -count=1 -v -run '^TestWfctlReadsActualWorkerTopologyCommandReceiptAndTrace$' ./tests/distributed
# T26
npm --prefix web/studio run test
```

以上专项通过。协议以有界权威采样为基础，当前支持独立聚合流和独立详细流。混合粒度、持久化 Mesh 全局去重、专门慢消费者稳定性及多消费者开销评估仍待验收。

本机移动样本的首份 256 瓦片 JSON 为 23,032 字节。两次复验的两个变化瓦片分别为 586 和 587 字节。这是协议帧尺寸，统计范围为 JSON 负载。

2026-12-07 至 2026-12-08，指定工作区通过 `go test -race -short ./...`、`go vet ./...`、`make studio-test` 和 `npm --prefix web/studio run e2e`。架构检查无违规，Vitest 通过 20 项，默认 Chromium 通过 25 项。T24 双 Worker 浏览器专项和下列真实大坐标浏览器专项各通过一项。

```bash
WF_STUDIO_LARGE_COORDINATE_E2E=1 npm --prefix web/studio run e2e
```

## E17 持久化权威瓦片

2026-12-08，指定仓库基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb`。Apple M4、Go 1.27.1、真实 etcd、两台实际 Worker、独立 Studio 进程及 Chromium。

- T27 启用 West 的权威采样，卡住真实目标准备响应，在权威 Store 的 `TARGET_READY` 修订对照西边瓦片。释放后核对目标 Epoch、存储修订、相同谱系及东边瓦片。两阶段均逐瓦片核对唯一个体。真实 East 退出且健康拓扑缓存过期后，同一个 Studio 连接继续取得更新的权威样本。正式 wfctl 读同一存储谱系和完整 Space 根瓦片。
- T28 实际 Sticky Motion Page 运行时让实体跨越 Cell。独立等修订读取证明实体的物理基础记录与权威仍位于西边，生效运动位置已经在东边。权威瓦片与生效位置一致。
- T29 Chromium 验证已提交 Space 计数。真正停止 East 后，浏览器显示连接断开、更新聚合采样时间并保留实体计数。已检查 `committed-count-with-worker-down.png`。事件时间线另行标出 East 事件源不可用。

```bash
# T27、T28
go test -count=1 -v -run '^TestCommittedSpatialTiles' ./tests/distributed
# T27–T29
make studio-committed-tiles-e2e
```

指定工作区上述专项通过。已提交全 Space 计数适用于采样 Worker 和权威 Store 可读的配置。灾备接管、配额下大规模压缩采样及提供者切换仍需专项验收。其设计预算见 ADR-021。

T30 在指定工作区通过 `go test -race -short ./...`、`go vet ./...`、`make studio-test` 和 `npm --prefix web/studio run e2e -- --output=/private/tmp/wf-committed-tiles-default-browser`。Go 架构依赖检查无违规，Vitest 通过 20 项。独立运行标准入口 `make studio-e2e` 也退出 0，两次默认 Chromium 各通过 25 项。显式权威瓦片竞态验收命令为 `go test -race -count=1 -timeout=4m -run '^TestCommittedSpatialTiles' ./tests/distributed -v`，两项均通过。竞态检测覆盖 Go 测试进程及其内部启动的 Studio HTTP 处理，外部 Worker 使用测试辅助工具构建的常规二进制。对较早的固定快照执行 `make verify GO_TEST_TIMEOUT=35m`，其完整常规测试、完整竞态测试及 Go 静态分析通过。执行日志为 `/private/tmp/wf-mesh-active-full-verify.log`。快照早于 E16 及后续改动。

## E18 Sandbox 玩家输入上下文与断线停止移动

2026-12-08，指定仓库基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb`。macOS arm64、Go 1.27.1、真实单进程 MMO Runtime、Studio 及 Chromium。

- T31 真实 Sandbox 单进程在竞态模式验证。非持有者及旧输入序号被拒绝，双方向归一化到服务端速度上限。控制停止续期后，实际 Runtime 移动停止，旧租约不能恢复移动。显式释放使速度归零，旧实例和 SLG 无法取得该能力。
- T32 标识相同源码的独立工作区中，真实浏览器连续两次通过。Explore 按 D 只改变观测视口。Player Control 按 D 或右方向键改变 Runtime 角色状态，两个别名按住时松开其中一个不会中断移动。持续按住超过单次租约的时长仍实际移动。松键、焦点切至文本控件、处理窗口 blur、Escape 均结束对应移动。通过 Chromium 切换浏览器上下文离线，观察真实速度归零，期间没有服务端接受的释放请求，联网后角色保持停止。跨来源返回 403，外接只读 Studio 返回 501。
- Window blur 在 Chromium 派发事件验证。文档隐藏、操作系统窗口切换及多浏览器实机交互另行覆盖。

```bash
# T31
go test -race -count=1 -run '^TestKeyboardMovementLeaseWithActualRuntime$' -v ./scenario/standard
# T32，先生成 Studio 构建产物
make studio-build
npm --prefix web/studio run e2e -- --grep 'isolates Player Control' --repeat-each=2 --workers=1
```

T33 指定仓库通过 `make studio-test`、`make studio-e2e`、`go test -race -short ./...` 及 `go vet ./...`。默认真实 Chromium 通过 26 项，包含 T32。Studio 架构依赖检查无违规，Vitest 通过 20 项。本机验证日志前缀为 `/private/tmp/wf-playercontrol-actual-`。基于含本轮代码的独立快照，`make verify GO_TEST_TIMEOUT=35m` 已退出 0。完整常规 Go、完整竞态和静态分析均通过，日志为 `/private/tmp/wf-playercontrol-full-verify.log`。此快照早于 E19。

## E19 摄像机导航与书签

2026-12-08，指定仓库基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb`。macOS arm64、Go 1.27.1、本机 Chromium。

- T34 专项 Vitest 验证负 Chunk、非正方形边界、大坐标转换、光标锚点、前后历史分支和有界保留。书签验证数据格式、上限、错作用域删除及新实例可用性。指定仓库的 `make studio-test` 通过，Vitest 共 26 项，Studio 架构检查无违规。
- T35 实际 Sandbox 浏览器核对经过真实 Runtime 确认的 WebSocket 视口快照。覆盖 Cell、负 Chunk、用户矩形区域、全图、单选及两实体框选、前后历史、缩略图及其键盘入口。真实场景中刷新恢复原 Chunk 视口，重启同名场景后新 Runtime 实例看不到旧书签。等源码独立工作区同时通过原有平移、滚轮、框选及跨 Cell 跟随的浏览器回归。已检查 `camera-bookmarks.png`。
- T36 指定工作区启动独立 Runtime 与 Studio，复验覆盖一个宽 1,000,000、高 250,000 世界单位的有符号偏移 Space。在 X=1e12、Y=−2e12 附近把 Landmark 近景保存后返回全图聚合。恢复后详细订阅边界与保存前一致，并再次命中真实实体。

```bash
# T34
make studio-test
# T35 和 T36 生成构建产物
make studio-build
# T35
npm --prefix web/studio run e2e -- --grep 'navigates real camera|pans, zooms, box selects' --workers=1
# T36
WF_STUDIO_LARGE_COORDINATE_E2E=1 npm --prefix web/studio run e2e -- --workers=1
```

T37 指定仓库以最终源码执行 `make studio-test`、`make studio-build` 和默认 Chromium，依次退出 0。默认套件通过 27 项，包含 T35 的实际双实体框选及适配。T36 独立浏览器专项通过。默认和大坐标日志分别为 `/private/tmp/wf-camera-navigation-final-browser.log`、`/private/tmp/wf-camera-navigation-final-large.log`。

## E20 同一 Space 的多 Debug Observer 对比

2026-12-08，指定仓库基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 加本轮工作树。macOS arm64、Go 1.27.1、本机 Chromium。

- T38 独立 Management HTTP 和 wfctl 从真实 Runtime 读取圆形及矩形游标。验证共有成员、各游标差集、配置修订、已保存采样时间、关闭后的读取、跨 Space 拒绝、读取超时及已到期租约。重同步后的未变集合记录 0 Enter 和 0 Leave，调整矩形偏移后记录 1 Enter 和 1 Leave。正式 mTLS 监听允许具有 diagnostics 权限的 Operator 读取，Viewer 读取返回 HTTP 403，并且发现响应隐藏比较能力。错误 Space 返回 HTTP 403，重复 Observer ID 返回 HTTP 400。CLI 拒绝重复 ID，退出码为 2。
- T39 真实 Sandbox 和 Chromium 使用 MMO 场景。对比两个 Debug Observer，核对成员 ID、运行时接受的形状和迟滞、地图叠加和重同步后的速率。切换 Player AOI 后叠加消失，游戏 Profile 返回的成员及页面列表在对比前后相同。
- T40 指定仓库通过 `make studio-test`、`make studio-e2e`、`go test -race -short ./...` 和 `go vet ./...`。默认浏览器通过 28 项，Vitest 通过 26 项。短模式竞态首次执行时受 macOS 沙箱的 `/bin/ps` 权限限制，允许进程查询后重跑退出 0。

```bash
# T38
go test -short -count=1 ./management/local ./cmd/wfctl ./internal/managementhttp -run 'TestDebugObserver|TestWfctlReadsActualDebugObservers'
# T39，预先运行 make studio-build
npm --prefix web/studio run e2e -- --grep 'compares real Debug Observers|edits a real sandbox Debug Observer' --workers=1 --output=/private/tmp/wf-observer-comparison-final
# T40
make studio-test
make studio-e2e
go test -race -short ./...
go vet ./...
```

本机日志位于 `/private/tmp/wf-observer-comparison-{api,studio-test,studio-e2e,race-retry,vet,final-e2e}.log`。T39 生成 `observer-comparison.png`。完整浏览器回归构建早于最后的租约读取调整。调整后的代码另外运行 T38、T39、短模式竞态和静态分析。对比结果基于分别保留的样本，覆盖单进程 Debug Observer。暂未验证 Player Observer 间的诊断比较或跨 Worker 网络同步开销。

## E21 原生 Observer 配置历史

2026-12-08，指定仓库基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 加本轮工作树。macOS arm64、Go 1.27.1、本机 Chromium。

- T41 在真实本地 Runtime 验证原生更改事件的 Observer ID、World、Space、配置修订、默认继承状态、前后生效值和游标推进。通过正式 HTTP 客户端检查其他 Observer ID 不会读到该转移，普通事件读取不包含新增配置明细。真实 mTLS 监听拒绝 Viewer 直接读取和订阅详细历史。Studio 生产角色判断复验 Viewer 与 Developer 的请求边界。wfctl 通过正式事件流返回指定游标的原生事件和退出码 0。
- T42 在真实 Sandbox 浏览器拖动 AOI、提交配置。从 Inspector 跳转 Timeline。打开真实 `observer.configuration.changed`，对照前后半径、修订和配置来源，再返回普通事件流。候选构建的选择器与 TypeScript 导出错误均已修正。浏览器专项复跑通过 3 项，截图为 `observer-configuration-history.png`。
- T43 指定仓库的 `make studio-test`、`make studio-e2e`、`go test -race -short ./...`、`go vet ./...` 均以 0 退出。默认 Chromium 通过 28 项，Vitest 通过 26 项。

```bash
# T41
go test -race -short -count=1 ./engine/world ./management/local ./internal/managementhttp ./internal/studio ./cmd/wfctl -run 'Test.*DebugObserver'
# T42，预先运行 make studio-build
npm --prefix web/studio run e2e -- --grep 'Debug Observer|authority, and resynchronizes' --workers=1
# T43
make studio-test
make studio-e2e
go test -race -short ./...
go vet ./...
```

本机日志为 `/private/tmp/wf-observer-history-final-{api,studio-test,e2e,race,vet}.log`。历史限于具备原生日志的本地 Debug Observer，保留期由 Runtime 有界事件流决定。配置历史和 Trace、录制及分布式游标的完整关联待实施。

## E22 共享 Debug Observer 回归场景

2026-12-08，指定仓库基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 加本轮工作树。macOS arm64、Go 1.27.1、本机 Chromium。

- T44 用 `scenario/standard` 竞态专项重复运行同一场景。真实 MMO 复验半径变更、圆形迟滞、成员配额、矩形与圆形对比、跨 Cell 成员、并发修订冲突、重同步和玩家隔离。目标实际开始移动后提交配置，随后核对实体保留身份、进入 East、权威与 Epoch 变化、原生权威事件以及重新采样结果。主动释放后管理端返回空 Debug Observer 注册表，执行器另行清理整个独立 Runtime。
- CLI 在指定仓库执行同一注册场景，退出 0。JSON 的 10 个通过步骤与 JUnit 中的 10 个 testcase 标识逐项一致。实际报告为 `/private/tmp/wf-observer-scenario-final.json` 和 `/private/tmp/wf-observer-scenario-final.junit.xml`。
- T45 在真实浏览器 Test Lab 执行同一场景，界面显示通过、真实 Observer 配置事件、本地权威变化及 JUnit 下载。首轮浏览器断言同时匹配摘要和原始 JSON，改为检查事件摘要后通过。
- T46 包含本场景的指定仓库执行 `make studio-test`、`make studio-e2e`、`go test -race -short ./...` 与 `go vet ./...`，均以 0 退出。默认 Chromium 通过 29 项，Vitest 通过 26 项。本机日志前缀为 `/private/tmp/wf-observer-scenario-final-`。

```bash
# T44
go test -race -short ./scenario/standard -run TestDebugObserverScenarioUsesSharedRunner -count=3
go run ./cmd/wfctl scenarios run -id debug-observer-configuration -junit /tmp/debug-observer-configuration.xml
# T45，预先运行 make studio-build
npm --prefix web/studio run e2e -- --grep 'shared Debug Observer configuration' --workers=1
# T46
make studio-test
make studio-e2e
go test -race -short ./...
go vet ./...
```

本场景覆盖单进程 MMO 的本地 Debug Observer。实际断线重连、Profile 可见性编辑以及跨 Worker handoff 有独立验收项。

## E23 真实 MMO 玩家 Observer 配置

2026-12-08 01:19–01:33 CST。指定 WorldFabric 工作区，基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 加本轮玩家 Observer 实现。Apple M4、Darwin arm64、Go 1.27.1，浏览器使用项目 Playwright Chromium 与 SwiftShader。Runtime 使用本机隔离 MMO Space，Management 安全验证使用独立本机 TLS 监听和测试证书。

- T47 真实 MMO 测试覆盖 Profile 默认值、字段继承、可见性策略、迟滞、预算及真实直接与共享帧成员。并发写入同一期望修订时恰有一个成功。测试暂停真实查询后修改设置，验证执行中的样本仍返回其实际旧修订。独立 Management 测试使用 wfctl 对真实 MMO Runtime 查询、写入、重置，并检查实际成员。分别验证 Viewer、Developer、仅有 Debug 控制授权的 Operator、默认只读监听、越界范围、过期修订和审计。
- T48 真实浏览器保存草稿前后独立查询 Runtime，应用后确认生效修订 `2`，并读取仅有玩家的实际成员集。取消后仍为修订 `2`。过期写入返回 409，跨来源写入返回 403。重置推进至修订 `3` 并恢复 Profile 默认投影。源码为 `web/studio/tests/live.spec.ts` 的 `applies revised Player Observer AOI to real MMO membership`。截图在 `web/studio/test-results/live-applies-revised-Playe-b4d59--AOI-to-real-MMO-membership/player-observer-configuration.png`，本机保留副本 `/private/tmp/wf-player-aoi-final-studio.png`。首次候选全量浏览器发现旧用例的部分名称同时匹配新的编辑按钮，改为精确选择模式按钮后在指定工作区复跑。
- T49 指定工作区的 `make studio-test`、`make studio-e2e`、`go test -race -short ./...` 和 `go vet ./...` 均以 0 退出。Vitest 通过 26 项，默认 Chromium 通过 30 项。本机日志前缀为 `/private/tmp/wf-player-aoi-final-`。
- T50 修改前后同机运行真实 MMO Profile 投影基准，分别测量 1,024 个 NPC 和一名玩家中的直接查询与共享帧投影。每个配置运行 5 次，退出 0。中位数、限制与原始日志见 [性能预算](performance-budget.md#玩家-observer-改造的-mmo-投影基准)。

```bash
# T47
go test -race -short ./profiles/mmo ./cmd/wfctl -run 'PlayerObserver' -count=1 -v

# T48，预先运行 make studio-build
npm --prefix web/studio run e2e -- --grep 'applies revised Player Observer AOI' --workers=1

# T49
make studio-test
make studio-e2e
go test -race -short ./...
go vet ./...

# T50
go test ./profiles/mmo -run '^$' -bench '^BenchmarkMMOPlayerObservation$' \
  -benchmem -benchtime=400ms -count=5
```

本证据覆盖单进程 MMO 玩家数值配置与授权。玩家专属原生配置事件、关联 Trace、地图 Gizmo、共享场景和多 Worker 管理写入有独立验收项。

## E24 原生玩家 Observer 配置事件

2026-12-08 01:38–01:42 CST。指定 WorldFabric 工作区，基点为 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，包含 E23 与本轮事件改动。Apple M4、Darwin arm64、Go 1.27.1，独立 Management 使用本机 mTLS，Studio 使用 Playwright Chromium 和 SwiftShader。

- T51 实际 MMO Profile 在 Runtime 原生流发布配置接受及拒绝事件。受 mTLS 保护的 CLI 读到修改、修订冲突和重置。具有相同数字 ID 的 Debug Observer 使用独立筛选。普通事件查询没有前后配置值。Viewer 直接查询专属历史返回禁止，Developer 可读取。消费后使用游标续读无重复。
- T52 真实浏览器从玩家 Inspector 打开限定玩家的事件历史，检查配置前后生效值和 Runtime 返回的修订冲突。保留截图 `/private/tmp/wf-player-observer-events-final-studio.png`。
- T53 指定工作区的 `make studio-test`、`make studio-e2e`、`go test -race -short ./...` 和 `go vet ./...` 均以 0 退出。Vitest 通过 26 项，默认 Chromium 通过 30 项。本机日志前缀为 `/private/tmp/wf-player-observer-events-final-`。

```bash
# T51
go test -race -short ./cmd/wfctl -run TestWfctlPlayerObserverManagementOverMutualTLS -count=1 -v
# T52，预先运行 make studio-build
npm --prefix web/studio run e2e -- --grep 'applies revised Player Observer AOI' --workers=1
# T53
make studio-test
make studio-e2e
go test -race -short ./...
go vet ./...
```

本证据覆盖单进程 MMO 配置历史。玩家成员变化的原生配置修订、Trace、跨 Worker 后续跟踪。

## E25 原生玩家成员、配置修订与重同步

2026-12-08 01:43–01:48 CST。指定 WorldFabric 工作区，基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 加 E23 至 E25 实现。Apple M4、Darwin arm64、Go 1.27.1，隔离单进程 MMO Runtime、本机 mTLS、Chromium 和 SwiftShader。

- T54 真实 MMO 玩家投影保留进入与退出边界之间的成员。缩小退出范围后离开，恢复默认值后再次进入。检查实际采样序号、配置修订、受监测玩家与受影响实体。重复改变真实配置和成员关系超过 512 条日志容量，旧游标报告记录覆盖。重新同步给出完整真实成员基线，重同步事件未伪造成 Enter。关闭释放会话的成员状态。独立 mTLS 验证 Developer 允许看到实际玩家成员，Viewer 的普通事件查询不泄露玩家成员关系。
- T55 Chromium 在真实 Studio 应用与重置玩家配置。从独立运行的 Runtime 查询原生事件，按修订逐个对比所有实际进入或离开的实体。验证采样序号和原生来源。截图保存至 `/private/tmp/wf-player-projection-final-studio.png`。
- T56 指定工作区执行 `make studio-e2e`、`go test -race -short ./...` 和 `go vet ./...`，均以 0 退出。默认 Chromium 通过 30 项。本机日志前缀为 `/private/tmp/wf-player-projection-final-`。

```bash
# T54
go test -race -short ./profiles/mmo ./cmd/wfctl ./internal/runtimeevents   -run 'TestPlayerObservation|TestWfctlPlayerObserver|Journal' -count=1 -v
# T55，预先运行 make studio-build
npm --prefix web/studio run e2e -- --grep 'applies revised Player Observer AOI' --workers=1
# T56
make studio-e2e
go test -race -short ./...
go vet ./...
```

覆盖单进程 MMO。跨 Worker 检查、真实浏览器断线期间的专属观察历史和地图进出标记沿各自验收项跟踪。

## E26 共享玩家 Observer 配置回归

2026-12-08 01:47–01:54 CST。指定 WorldFabric 工作区，基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 加 E23 至 E26。实测 Apple M4、Darwin arm64、Go 1.27.1，本机 Chromium 与 SwiftShader。

- T57 Go 竞态模式重复 5 次同一注册场景，全部通过。wfctl 退出 0，JSON 与 JUnit 的 8 个通过步骤标识逐项相同，JSON 包含 15 条真实原生事件。实际报告为 `/private/tmp/wf-player-observer-scenario-final.json` 和 `/private/tmp/wf-player-observer-scenario-final.junit.xml`。场景读取默认值、配置实际 Radius 和 Hysteresis、验证成员容量、提交并发更新、重置与核对原生成员事件，并检查清理所产生的关闭事件。
- T58 Test Lab 使用同一注册场景，显示真实通过状态、成员离开、配置冲突、关闭及 JUnit 下载。首轮浏览器发现执行注册表和展示目录不一致，复用同一场景清单后通过。保留截图 `/private/tmp/wf-player-observer-scenario-final-studio.png`。
- T59 指定工作区执行 `make studio-e2e`、`go test -race -short ./...` 和 `go vet ./...`，均以 0 退出。默认 Chromium 通过 31 项。本机日志前缀为 `/private/tmp/wf-player-observer-scenario-final-`。

```bash
# T57
go test -race -short ./scenario/standard -run TestPlayerObserverScenarioUsesSharedRunner -count=5 -v
go run ./cmd/wfctl scenarios run -id player-observer-configuration -junit /tmp/player-observer-configuration.xml
# T58，预先运行 make studio-build
npm --prefix web/studio run e2e -- --grep 'runs the shared Player Observer configuration scenario' --workers=1
# T59
make studio-e2e
go test -race -short ./...
go vet ./...
```

范围为单进程 MMO 的可信 Go 场景。通用声明式步骤、异步成员等待和跨 Worker 管理场景继续跟踪。

## E27 真实玩家 AOI Gizmo 与输入隔离

2026-12-08 01:57–02:03 CST。WorldFabric 工作区基点为 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，涵盖 E23 至 E27。Apple M4、Darwin arm64、Playwright Chromium。

- T60 浏览器从地图按 P 打开真实玩家 AOI 编辑。测试自定义半径步长、Shift 和 Alt 精细调整、Escape 取消、地图拖动和 Enter 提交。暂停转发实际请求时显示 Requested AOI，独立 Runtime 查询仍返回上一修订，重复 Enter 只产生一次请求。恢复转发后查询确认实际生效值和新修订。编辑与 Player Control 互斥，观察回放禁用编辑入口。实测截图 `/private/tmp/wf-player-gizmo-final-studio.png`。初次检查发现虚线弧段之间连线，修正路径后重新检查画布。
- T61 `make studio-test` 中 27 项 Vitest 通过，包含已有自定义物理 P 绑定优先的兼容性测试。
- T62 `make studio-e2e` 默认浏览器套件通过 32 项，`go test -race -short ./...` 和 `go vet ./...` 通过。随后补充等待确认及步长断言并通过 T60 再次定向验收。日志以 `/private/tmp/wf-player-gizmo-final-` 开头。

```bash
make studio-build
npm --prefix web/studio run e2e -- --grep 'drags and applies the real Player' --workers=1
make studio-test
make studio-e2e
go test -race -short ./...
go vet ./...
```

矩形 Gizmo、超大坐标拖动和系统窗口切换另行跟踪。

## E28 十万实体世界的万实体实时详细视口

2026-12-08 02:03 CST。相同 Apple M4 工作区，实际单进程 Runtime、Studio Server、独立 Chromium，聚集分布。T63 退出状态 0。Runtime 世界总数为 100,000，初始详细视口收到且渲染 10,000，测量窗口内收到 20 批移动增量。首个 WebSocket 快照为 2,272,914 字节。渲染提交 CPU P95 为 38.9 ms，渲染提交 29 次。Chromium 在约 5 秒软件渲染测量窗内有约 54.38 次帧回调每秒。显示帧率和硬件 GPU 时延未测；同主机另有回归测试运行，计时用于复验观察链路及提供参考，不设性能门槛。

```bash
WF_STUDIO_BROWSER_REPORT=/private/tmp/wf-exploration-wide-20261208.json   make studio-browser-benchmark WF_STUDIO_BENCH_ENTITIES=100000   WF_STUDIO_BENCH_MOVERS=10000 WF_STUDIO_BENCH_WIDE=1 WF_STUDIO_BENCH_LAYOUT=clustered
```

测试日志为 `/private/tmp/wf-exploration-wide-20261208.log`，原始报告为 `/private/tmp/wf-exploration-wide-20261208.json`。10,000 视口计数已由 Playwright 断言和独立报告解析核实。此运行单独覆盖详细视口。

## E29 瓦片和详细视口交接与全 Space 聚合复验

2026-12-08 02:08–02:12 CST。Apple M4、Darwin arm64、Playwright Chromium，基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 加 E23–E29。

- T64 通过真实 Runtime 和 Studio 在 Chromium 验证下一条瓦片 HTTP 请求和下一次详细 WebSocket 快照的延迟转发。等待期间保留同范围瓦片，标记过期及等待目标。接收详细快照后显示实际实体并隐藏旧瓦片，期间没有展示视口为空。默认浏览器套件仍验证旧瓦片流取消和重连。首次定向运行的 WebSocket 路由匹配了默认 Sandbox 地址，改为按实际请求路径后复跑通过。指定工作区 `make studio-test` 与 `make studio-e2e` 退出 0，前端单测 27 项，Chromium 33 项。日志 `/private/tmp/wf-lod-transitions-final-studio-e2e.log`。
- T65 对 100,000 和 1,000,000 个实体验证根级聚合及同一修订的 256 个全空间瓦片，每个瓦片都与独立参考计算核对。两组各取 64 次完整回环 HTTP 响应体样本。十万实体 P50/P95/P99 为 182.375/264.042/271.291 µs，响应为 35,381–35,382 字节。百万实体为 191.209/359.541/401.292 µs，35,639–35,640 字节。日志 `/private/tmp/wf-spatial-global-dec08.log`，退出 0。浏览器和分布式性能另行记录。

```bash
make studio-test
make studio-e2e
WF_SPATIAL_TILE_MILLION=1 go test ./management/local -run 'TestSpatialTilesCover(HundredThousandEntity|MillionEntity)World' -count=1 -v
```

缓存过期、切换权限和长期运行分别跟踪。

## E30 Chromium 验证百万实体的全 Space 聚合与连接状态

2026-12-08 02:13–02:18 CST。Apple M4、Darwin arm64、Playwright Chromium。指定 WorldFabric 工作区基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，E23–E30。

- T66 两组固定全图范围分别实测十万和百万实体。真实 Chromium 从 Studio 收到完整 256 个 Tile。每个 Tile 的计数和总数均用种子布局独立计算。聚合窗口中详细 WebSocket 为零。浏览器首个聚合流负载分别为 27,296 和 27,458 字节。最初完整聚合已正确绘制，画面顶栏仍显示早期详细订阅的错误。顶栏改从实际聚合源读取状态并复测。实际浏览器也复验了等待详细基线时顶栏和地图同时显示过期。退出 0，日志 `/private/tmp/wf-global-100k-browser-status.log`、`/private/tmp/wf-global-million-browser-status.log` 与 `/private/tmp/wf-global-status-viewport.log`。对照统计及限制见 [性能预算](performance-budget.md#e30-同范围的全世界瓦片浏览器对照)。原始报告和截图为 `/private/tmp/wf-global-100k-browser-final.{json,png}` 和 `/private/tmp/wf-global-million-browser-final.{json,png}`。
- T67 冻结在 E23 的玩家 AOI 工程快照通过 `make verify GO_TEST_TIMEOUT=35m`，退出 0。普通和竞态分布式包分别为 1,146.442 秒和 1,128.116 秒，`go vet` 通过。日志 `/private/tmp/wf-player-aoi-full-verify.log`。E30 最新 Go 工作区另通过 `go test -race -short ./...` 与 `go vet ./...`，日志 `/private/tmp/wf-hierarchical-final-go-race.log` 和 `/private/tmp/wf-hierarchical-final-go-vet.log`。最新冻结源码的完整回归续跑，单独保留状态。

```bash
WF_STUDIO_BROWSER_REPORT=/private/tmp/wf-global-100k-browser-final.json make studio-hierarchical-benchmark WF_STUDIO_BENCH_ENTITIES=100000 WF_STUDIO_BENCH_MOVERS=0
WF_STUDIO_BROWSER_REPORT=/private/tmp/wf-global-million-browser-final.json make studio-hierarchical-benchmark WF_STUDIO_BENCH_ENTITIES=1000000 WF_STUDIO_BENCH_MOVERS=0
go test -race -short ./...
go vet ./...
```

## E31 按真实密度和 Runtime 查询预算切换 LOD

2026-12-08 02:20–02:24 CST。Apple M4、Darwin arm64、Playwright Chromium，指定工作区基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 加 E23–E31。

- T68 在 100,000 个真实 Runtime 实体、`1,024,000 × 512,000` 的确定性 Space 内，从全图滚轮深入。在已越过几何近景阈值而密度仍超过 512 个详细实体预算时，Chrome 继续显示实际聚合并确认没有打开详细 WebSocket。深入一档后收到真正的 Runtime 扫描预算拒绝，自动恢复聚合并显示说明。继续缩小后收到并展示实际详细实体，视口没有被截断。第一版定向执行暴露独立的 Runtime 扫描预算，加入拒绝降级后复跑。两项真实浏览器通过，`make studio-test` 的 28 项 Vitest 通过。日志 `/private/tmp/wf-density-browser-final.log`、`/private/tmp/wf-density-final-studio-test.log`。
- T69 独立 `worldd` 真实稀疏 Space 在 `(+10^12, -2×10^12)` 偏移下实测 Home、55 次连续键盘放大、精确点击、聚焦、书签和实际详细查询。Chromium 退出 0，日志 `/private/tmp/wf-density-large-coordinates-final.log`。

```bash
make studio-test
make studio-hierarchical-benchmark WF_STUDIO_BENCH_ENTITIES=100000 WF_STUDIO_BENCH_MOVERS=0
WF_STUDIO_LARGE_COORDINATE_E2E=1 npm --prefix web/studio run e2e
```

## E32 实际画布像素决定瓦片窗口

2026-12-08 02:24–02:28 CST，Apple M4、Darwin arm64、Playwright Chromium，工作区基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 加 E23–E32。

- T70 真实 Chromium 连接独立 WorldFabric Runtime，1440×920 浏览器尺寸显示完整 LOD 4 的 256 个瓦片。改变浏览器尺寸至 470×780 后，真实画布更新并实际发出 LOD 3、8×8 的聚合订阅。两组全范围显示的 Runtime 实体数均为 2。还原浏览器尺寸后回到 LOD 4。单测限制最大 256、极小画布至少 1。工作区运行 `make studio-test` 通过 29 个 Vitest，`make studio-e2e` 通过 34 个真实 Chromium 用例，退出 0。日志 `/private/tmp/wf-screen-budget-actual-studio-test.log`、`/private/tmp/wf-screen-budget-actual-studio-e2e.log`。

```bash
make studio-test
make studio-e2e
```

## E33 矩形 Debug Gizmo 与实际生效配置

2026-12-08 02:28–02:30 CST，Apple M4、Darwin arm64、Playwright Chromium，基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 加 E23–E33。

- T71 真实 Sandbox MMO 浏览器中分别拖动矩形宽、高和偏移手柄。输入框显示约 40 × 28，偏移约 (5, 4)。在拖动时派发窗口 blur 事件，宽度草稿恢复到拖前 24。独立正式接口核对草稿期间仍为原圆形及修订，Enter 后返回新矩形、退出余量 2 与新修订，随后恢复默认并释放 Observer。过程中无 Game API 命令。复跑 Player 圆形与 Debug 共 2 项，退出 0，日志 `/private/tmp/wf-rectangle-gizmo-actual-e2e.log`。实际截图为 `/private/tmp/wf-rectangle-gizmo-actual-preview.png`，已检查预览边界、独立实效圆及三处矩形手柄。
- T72 引擎与 Management 定向 Go 测试退出 0，验证矩形退出范围、实际成员、事件及无效配置拒绝。日志 `/private/tmp/wf-rectangle-gizmo-runtime.log`。

```bash
go test ./engine/world ./management/local -run 'Test(DebugObserverReconcilesRuntimeMembershipAndConfiguration|DebugObserversExposeRuntimeMembershipAndConfigurationEvents)$' -count=1 -v
make studio-build
npm --prefix web/studio run e2e -- --grep 'keeps gizmo preview local|drags and applies the real Player' --workers=1
```

真实大坐标的 Gizmo 操作仍需专门的可编辑 Sandbox 配置和验收场景。

## E34 真实地图的中键与 Space 平移、组合点选

2026-12-08 02:30–02:34 CST，Apple M4、Darwin arm64、Playwright Chromium，工作区基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 加 E23–E34。

- T73 真实 Sandbox MMO 在 Select 状态分别通过中键及按住 Space 的左键拖动。对实际 WebSocket 基线验证摄像机请求的范围移动，测试临时平移后仍保留模式及真实地图框选。另以 Management 实体坐标点击画布，在浏览器验证单选、按 Shift 扩展，以及平台主修饰键移出实体。完整 Studio 回归还覆盖回放、键位、Player Control、权限和 AOI 编辑。工作区 `make studio-test` 通过 29 个 Vitest，`make studio-e2e` 通过 35 个真实 Chromium 用例，退出 0。日志 `/private/tmp/wf-pointer-controls-actual-studio-test.log` 和 `/private/tmp/wf-pointer-controls-actual-e2e.log`。

```bash
make studio-test
make studio-e2e
```

物理触控板、多个输入设备切换及系统失焦的独立测试仍然保留。

## E35 声明式玩家 AOI 和完整瓦片断言

2026-12-08 02:34–02:40 CST，Apple M4、Darwin arm64，基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 加 E23–E35。

- T74 真实共享 Go Sandbox 断言实际 MMO 配置修订、成员列表、根级瓦片总数及完整范围。错误预期 5 实体的场景实际失败，且正常清理。目录拒绝重复成员 ID、越界深度和负半径。最新版 `go test -race -short ./...` 与 `go vet ./...` 退出 0。
- T75 正式 wfctl 执行同一 `project-observer-and-tiles` 文件，JSON 与 JUnit 分别位于 `/private/tmp/wf-project-observation-final.json`、`/private/tmp/wf-project-observation-final.junit.xml`。真实运行修订依次为 2 和 3，成员由 1 恢复至 3，根 Tile 为 6，且清理通过。
- T76 Studio Test Lab 在真实 Chromium 执行同一项目目录，显示实际测量结果。完整 `make studio-test` 和 `make studio-e2e` 分别通过 29 项 Vitest 和 36 项 Chromium，退出 0。日志 `/private/tmp/wf-project-observation-final-studio-e2e.log`。

```bash
go test ./scenario/standard -run TestProjectCatalogChecksObserverAndWorldTiles -count=1 -v
go run ./cmd/wfctl scenarios run -catalog scenario/standard/testdata/project-catalog.json -id project-observer-and-tiles
make studio-test
make studio-e2e
```

## E36 保存并执行实际应用的 AOI 场景

2026-12-08 02:38–02:41 CST，同工作区基点加 E36。

- T77 真实 Chromium 拖动并提交玩家 AOI，确认生效后，通过 Inspector 下载场景。独立读回的 Runtime 配置与文件一致。把下载文件直接交给 wfctl 运行，实际配置命令、Profile 生效配置断言及清理均通过。将导出文件中的预期半径增加 0.1 后，用同一正式 CLI 重跑，实际配置断言失败，退出 1。定向 Chromium 2 项退出 0，日志 `/private/tmp/wf-export-aoi-final-e2e.log`。实际下载及结果为 `/private/tmp/wf-export-aoi-final-scene.json`、`/private/tmp/wf-export-aoi-final.json`、`/private/tmp/wf-export-aoi-final.junit.xml`、`/private/tmp/wf-export-aoi-negative-report.json`。

```bash
npm --prefix web/studio run e2e -- --grep 'drags and applies the real Player|runs declared AOI and tile assertions' --workers=1
go run ./cmd/wfctl scenarios run -catalog /private/tmp/wf-export-aoi-final-scene.json -id project-player-aoi
```

## E37 直接进入全地图聚合及观测稳定性

2026-12-08 02:42–02:44 CST，Apple M4、Darwin arm64，基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 加 E37。

- T78 指定工作区启动真实单进程 Runtime、Management 与 Studio，分别载入十万和百万实体。Chromium 不手动开 Auto LOD，直接验出整个 1,024,000 × 512,000 Space 的 256 个瓦片。独立计算每个瓦片的预期实体数，两个规模的全量均精确，启动至初帧没有详细实体 WebSocket。首个聚合流消息分别为 27,295 和 27,458 字节。十万实体用例还验证密集视口保持聚合，继续放大后回到详细实体。报告 `/private/tmp/wf-default-global-final-100k.json` 和 `/private/tmp/wf-default-global-final-million.json`。
- T79 指定工作区中的大坐标真实浏览器专项退出 0，保留大坐标交互及相机定位，且启动时自动使用聚合。日志 `/private/tmp/wf-default-global-final-coords.log`。Studio 单元测试为 30 项，见 `/private/tmp/wf-default-global-final-studio.log`。
- T80 实际执行 `make studio-stability WF_STUDIO_STABILITY_SECONDS=180`，真实 Runtime 和 Studio 详细观测运行 180 秒，采集 16 个检查点，goroutine 起末为 5，回收后活跃流为 0，堆样本由 1,321,032 至 1,479,352 字节。日志 `/private/tmp/wf-interactive-studio-stability-dec08.log`，退出 0。该实验不覆盖瓦片、Gizmo、键位及浏览器 GPU 的专项长时间负载。

```bash
make studio-test
make studio-hierarchical-benchmark WF_STUDIO_BENCH_ENTITIES=100000 WF_STUDIO_BENCH_MOVERS=0
make studio-hierarchical-benchmark WF_STUDIO_BENCH_ENTITIES=1000000 WF_STUDIO_BENCH_MOVERS=0
WF_STUDIO_LARGE_COORDINATE_E2E=1 npm --prefix web/studio run e2e
make studio-stability WF_STUDIO_STABILITY_SECONDS=180
```

## E38 连续 World Explorer 至玩家 AOI

2026-12-08 02:45 CST，Apple M4、Darwin arm64，基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 加 E38。

- T81 指定工作区真实 Chromium 运行同一标准 MMO Sandbox。Home 读到真实 256 个服务端瓦片及 6 个实体，滚轮后自动恢复详细实体；搜索玩家、F 和 T 后进入其 Player Observer 模式。草稿阶段实际修订保持为 1，Enter 后管理接口确认修订 2。独立读取的真实成员由初始 3 变为 1，Timeline 同屏有一次配置生效和两次离开。日志 `/private/tmp/wf-integrated-exploration-final-e2e.log`，所查看截图 `/private/tmp/wf-integrated-exploration-final.png`，退出 0。保留完整交互链的 Trace、开销比较和分布式联动验收。
- T82 审计及运行 Studio Go 与 Vitest，`make studio-test` 退出 0，共 30 项 Vitest，日志 `/private/tmp/wf-integrated-exploration-final-studio.log`。E37 完整 Chromium 36 项通过，见 `/private/tmp/wf-default-global-final-default.log`。

```bash
make studio-build
npm --prefix web/studio run e2e -- --grep 'explores one live world' --workers=1
make studio-test
```

## E39 声明式场景等待实际 AOI 成员

2026-12-08 02:47–02:49 CST，Apple M4、Darwin arm64，以 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 为基点，加 E38–E39。

- T83 指定工作区通过 `go test -race ./scenario/standard -run TestProjectCatalogChecksObserverAndWorldTiles -count=3 -v`。验证实际玩家狭小 AOI 先只有自身，随后真正移动进入边界，Sample 中确切出现玩家和守卫，不可达成员按时返回错误且清理，超预算等待在目录加载阶段被拒绝。日志 `/private/tmp/wf-project-membership-final-go.log`，退出 0。相同项目文件用 wfctl 得到 `await-guard.aoi.members=2`，JSON `/private/tmp/wf-project-membership-final.json`，JUnit `/private/tmp/wf-project-membership-final.junit.xml`，退出 0。
- T84 指定工作区的真实 Studio Chromium 验证 Test Lab 展示相同结果和实际清理。定向 Chromium 2 项及完整 Chromium 37 项退出 0。日志 `/private/tmp/wf-project-membership-final-targeted.log`、`/private/tmp/wf-project-membership-final-full-e2e.log`。

```bash
go test -race ./scenario/standard -run TestProjectCatalogChecksObserverAndWorldTiles -count=3 -v
go run ./cmd/wfctl scenarios run -catalog scenario/standard/testdata/project-catalog.json -id project-observer-and-tiles
npm --prefix web/studio run e2e
```

## E40 真实 Player Observer 配置 Trace

2026-12-08 02:49–02:52 CST，Apple M4、Darwin arm64，以 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 为基点，加 E40。

- T85 指定工作区真实 Chromium，从全图探索到修改玩家 AOI，再从原生配置事件进入 Trace Explorer。正式 Trace 接口返回实际 `mmo.observer.configure` span，与事件的 TraceID、SpanID、玩家和 Runtime 来源一致。针对另一个 Space 的请求返回 404。过期修订触发真实配置拒绝，事件引用相应错误 span。定向 Chromium 2 项退出 0，日志 `/private/tmp/wf-observer-trace-final-targeted.log`，截图 `/private/tmp/wf-observer-trace-final.png`。
- T86 指定工作区 Studio 构建及完整 37 项 Chromium 退出 0，日志 `/private/tmp/wf-observer-trace-final-{build,e2e}.log`。相同源码测试副本的 Engine Profile、Management 合约、Telemetry、Scenario 和 Studio 竞争套件退出 0，日志 `/private/tmp/wf-observer-trace-candidate-go.log`。

```bash
go test -race -short ./engine/profile ./profiles/mmo ./management/local ./management/v1 ./internal/telemetry ./scenario/standard ./internal/studio
make studio-build
npm --prefix web/studio run e2e -- --grep 'explores one live world|applies revised Player Observer AOI'
npm --prefix web/studio run e2e
```

## E41 实际空间聚合录制、回放和完整性验证

2026-12-08 02:56–03:00 CST，Apple M4、Darwin arm64，以 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 为基点，加 E41。

- T87 指定工作区真实 Chromium 从全图瓦片进入详细视口，再回全图；录制导出后重新导入，通过时间轴分别重建实际瓦片和详细实体。实际文件由 wfctl 独立审计，含 2 个瓦片快照、1 个瓦片增量、1 个实体快照，回放全 Space 256 瓦片与真实 6 个实体。定向 Chromium 2 项、完整 Chromium 38 项，退出 0。文件 `/private/tmp/wf-tile-replay-final-recording.json`、截图 `/private/tmp/wf-tile-replay-final.png`、CLI JSON `/private/tmp/wf-tile-replay-final-inspect.json`，日志 `/private/tmp/wf-tile-replay-final-{targeted,e2e}.log`。
- T88 对实际下载文件改变瓦片增量的前置序列并重新计算 SHA-256。真实 wfctl 仍拒绝该档案，退出 1，见 `/private/tmp/wf-tile-replay-final-negative.log`。浏览器与 Go 各自覆盖错误覆盖、瓦片计数、版本和增量精确回放。31 项 Vitest 在相同源码副本通过，日志 `/private/tmp/wf-tile-replay-candidate-test.log`。Go 归档、Management 和 wfctl 定向竞争测试见 `/private/tmp/wf-tile-replay-candidate-go-race.log`。
- T89 指定工作区 `go test -race -short ./...`、`go vet ./...` 退出 0，日志 `/private/tmp/wf-tile-replay-final-race.log`、`/private/tmp/wf-tile-replay-final-vet.log`。独立保存的 E30 源码快照运行 `make verify GO_TEST_TIMEOUT=35m` 退出 0，包括完整分布式常规和竞争测试。日志 `/private/tmp/wf-exploration-full-current.log`，源码快照路径记录在 `/private/tmp/wf-exploration-full-current.path`。最新归档变更另有上述 E41 回归证据。

```bash
go test -race ./management/v1 ./management/observationarchive ./cmd/wfctl
go test -race -short ./...
go vet ./...
make studio-build
npm --prefix web/studio run test
npm --prefix web/studio run e2e
go run ./cmd/wfctl recordings inspect -file /private/tmp/wf-tile-replay-final-recording.json
```

## E42 实际 Observer 配置与成员录制

2026-12-08 03:02–03:05 CST，Apple M4、Darwin arm64，以 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 为基点，加 E42。

- T90 指定工作区真实 Chromium 先验证录制默认关闭 Observer 专属通道，选定玩家后明确开启。使用真正的管理入口提交，读取了真实 Membership 与配置修订 2。档案中只有一项相应原生配置事件，带实际配置及 Trace 标识，另有两项实际成员离开。重新导入后从历史事件读回实际半径 2。独立 Runtime 在历史播放前后的修订相同。日志 `/private/tmp/wf-archive-observer-final-targeted.log`、实际录制 `/private/tmp/wf-archive-observer-final-recording.json`，截图 `/private/tmp/wf-archive-observer-final.png`，退出 0。
- T91 指定工作区完整 Chromium 39 项退出 0，日志 `/private/tmp/wf-archive-observer-final-e2e.log`。现有 wfctl 能读取该 v2 详细观测档案，识别 17 项原生事件和 1 条 Trace 引用，见 `/private/tmp/wf-archive-observer-final-inspect.json`。Debug Observer 使用同一授权查询，但其录制和历史轮廓应继续单独验收。

```bash
make studio-build
npm --prefix web/studio run e2e -- --grep 'records scoped Runtime Observer'
npm --prefix web/studio run e2e
go run ./cmd/wfctl recordings inspect -file /private/tmp/wf-archive-observer-final-recording.json
```

## E43 地图右键、键盘菜单和双击定位

2026-12-08 03:06–03:09 CST，Apple M4、Darwin arm64，以 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 为基点，加 E43。

- T92 指定工作区真实 Chromium 通过右键命中实际玩家标记，方向键移动焦点，Esc 恢复画布焦点，Shift+M 打开同一个菜单，Enter 选中并定位，双击实际标记也能定位。独立读取的 Runtime 玩家位置和 AOI 修订保持一致，玩家 AOI 观察模式不打开地图菜单。验收既有按键保留策略后采用 Shift+M。定向 Chromium 1 项退出 0，日志 `/private/tmp/wf-map-menu-final-targeted.log`，截图 `/private/tmp/wf-map-menu-final.png`。
- T93 指定工作区 Vitest 31 项及完整 Chromium 40 项退出 0，日志 `/private/tmp/wf-map-menu-final-{unit,e2e}.log`。

```bash
npm --prefix web/studio run test
make studio-build
npm --prefix web/studio run e2e -- --grep 'opens map actions'
npm --prefix web/studio run e2e
```

## E45 实时识别玩家 AOI 并发冲突

2026-12-08 03:11–03:13 CST，Apple M4、Darwin arm64，以 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 为基点，加 E45。

- T94 指定工作区真实 Chromium 用第一个客户端打开修订 1 的草稿并写入数值 7，第二个客户端经正式 Runtime 控制入口将实际配置更新到修订 2、半径 10。原客户端自动显示新修订，保留草稿，禁用 Apply。Enter 产生的浏览器控制请求数为 0。取消并重新编辑后，半径 8 实际进入修订 3。另一个真实原生冲突用例仍通过。定向 Chromium 2 项和完整 Chromium 41 项退出 0，日志 `/private/tmp/wf-concurrent-editor-final-{targeted,e2e}.log`。

```bash
make studio-build
npm --prefix web/studio run e2e -- --grep 'preserves the base revision|applies revised Player Observer AOI'
npm --prefix web/studio run e2e
```

## E44 Chromium 探索、Observer 和回放循环稳定性

2026-12-08 03:11–03:15 CST，Apple M4、Darwin arm64，以 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 为基点，加 E44–E45。Chromium 使用本地 Sandbox 和软件渲染。

- T95 指定工作区真实 Chromium 通过 242.019 秒试验，退出 0。61 轮各开启两条真实瓦片流、缩放切换 LOD、中键平移、创建实际 Debug Observer、用键盘预览并取消，随后移除 Observer 并核对运行时注册表。每轮修改键位预设、主动切断视口连接、重连取得新快照、发送真实移动、验证录制档案校验和、Seek，再卸载场景。61 个卸载采样都为 0 条视口 WebSocket、0 条瓦片流、0 个画布、1 个文档、133 个 DOM 节点和 185 个 JS 事件监听器。录制达到实际 240 帧容量。源报告 `/private/tmp/wf-exploration-browser-stability-final.json`，原始日志 `/private/tmp/wf-exploration-browser-stability-final.log`。
- T96 审查工具退出 0。三个时间窗口的回收后 JS Heap 中位数为 10,907,622、12,042,276、12,150,680 字节。节点和监听计数一致，但堆仍增长，尚需堆归因及更长重复验证。Chromium 报告一项 WebGPU 初始化警告，试验在软件渲染上继续。生产 GPU 内存、跨 World 和高规模组合保持待验证。

```bash
WF_STUDIO_BROWSER_STABILITY_EXPLORATION=1 WF_STUDIO_BROWSER_STABILITY_REPORT=/private/tmp/wf-exploration-browser-stability-final.json make studio-browser-stability WF_STUDIO_BROWSER_STABILITY_SECONDS=240
python3 tools/studio_stability_review.py browser /private/tmp/wf-exploration-browser-stability-final.json --seconds 240
```

## E46 玩家配置 Undo / Redo 经 Runtime 回写

2026-12-08 03:13–03:16 CST，Apple M4、Darwin arm64，以 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 为基点，加 E46。

- T97 指定工作区真实 Chromium 修改玩家半径后，在真实配置修订 2 执行 Undo 获得修订 3 与恢复的默认配置，Redo 获得修订 4 与半径 7。其他客户端随后在相同 Scope 将半径改为 8、修订 5，旧历史停止提供写入。定向 2 项和完整 Chromium 42 项退出 0。日志 `/private/tmp/wf-undo-observer-final-{targeted,e2e}.log`。

```bash
make studio-build
npm --prefix web/studio run e2e -- --grep 'undoes and redoes Player AOI|preserves the base revision'
npm --prefix web/studio run e2e
```

## E47 已执行的玩家 Observer 成员诊断

2026-12-08 03:20–03:24 CST，Apple M4、Darwin arm64，以 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 为基点，加 E47。

- T98 指定工作区真实 MMO Profile、生产模式独立 mTLS 监听和 wfctl。Developer 读到与原 Runtime 投影相同的两个成员、采样时间、修订和耗时。Viewer 无权限，能力发现也不返回该查询。提交后读请求仍显示上次真实采样，在下一次 Runtime 采样后返回一个成员及一次实际离开。Resync 返回同一成员基线和零次入退。三次定向竞争检测退出 0，日志 `/private/tmp/wf-player-membership-final-mtls.log`。
- T99 指定工作区真实 Chromium 验证 Studio 与同一实例、Space、玩家及投影的正式 Management 样本一致。实际缩小半径后，采样在修订 2 上只包含玩家，检查器显示 Runtime 投影用时。完整 42 项 Chromium、全仓短模式竞争检测及 Go vet 均退出 0，日志 `/private/tmp/wf-player-membership-final-{build,e2e,race,vet}.log`。

```bash
go test -race ./cmd/wfctl -run '^TestWfctlPlayerObserverManagementOverMutualTLS$' -count=3 -v
go test -race -short ./...
go vet ./...
make studio-build
npm --prefix web/studio run e2e
```

### E44 堆快照复验

- T100 同一 Apple M4 及 Chromium 159.0.8154.6，带前后堆快照的组合实验实际 242.527 秒，60 轮，独立退出 0。再次测得每轮卸载后连接、瓦片流及画布为 0，DOM 节点和 JS 监听器分别维持 133 和 185。报告 `/private/tmp/wf-exploration-browser-stability-heaps.json`，快照 `/private/tmp/wf-exploration-browser-heaps/{early,late}.heapsnapshot`。
- 两份堆快照中节点自身大小共增加 751,805 字节。按类型和名称统计，最大的两项是 Chromium `blink::NetworkResourcesData::ResourceData` 增加 346,912 字节及 V8 `system / InstructionStream` 增加 256,576 字节。找不到名称以 `Detached ` 开头的节点。类别统计用于归因排查，不能单独证明应用不存在泄漏，规模或时长不同的用例需要独立验证。

```bash
WF_STUDIO_BROWSER_STABILITY_EXPLORATION=1 WF_STUDIO_BROWSER_HEAP_DIR=/private/tmp/wf-exploration-browser-heaps WF_STUDIO_BROWSER_STABILITY_REPORT=/private/tmp/wf-exploration-browser-stability-heaps.json make studio-browser-stability WF_STUDIO_BROWSER_STABILITY_SECONDS=240
python3 tools/studio_stability_review.py browser /private/tmp/wf-exploration-browser-stability-heaps.json --seconds 240
```

## E48 随观测帧录制和重放实际相机范围

2026-12-08 03:26–03:30 CST，Apple M4、Darwin arm64，以 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 为基点，加 E48。

- T101 指定工作区真实 Chromium 可显式勾选 **Include map camera**。从全图瓦片到详细实体再 Fit World。实际档案每个被采录的帧带真实相机范围，导入后 Seek 到对应帧重建画面。默认未勾选。相机字段仅包含边界坐标。将实际档案的相机改为零宽、重算 SHA-256 后，浏览器仍拒绝导入。完整 Chromium 42 项退出 0。原始档案与截图位于 `/private/tmp/wf-camera-replay-final-artifacts`，日志 `/private/tmp/wf-camera-replay-final-e2e.log`。
- T102 实际档案经指定工作区 `wfctl recordings inspect` 返回完整性成功、2 个瓦片快照、1 个瓦片增量、1 个实体快照和 4 个相机样本，见 `/private/tmp/wf-camera-replay-final-inspect.json`。Go 归档竞争测试三次通过，包含负大坐标、零宽、缺字段、尺寸溢出及旧版档案。指令见下，日志 `/private/tmp/wf-camera-replay-final-archive.log`。指定工作区 `make studio-test` 有 31 项 Vitest 通过，日志 `/private/tmp/wf-camera-replay-final-studio-test.log`。

```bash
make studio-build
npm --prefix web/studio run e2e
go test -race ./management/observationarchive -count=3 -v
go run ./cmd/wfctl recordings inspect -file path/to/recorded-spatial-observation.json
```

## E49 真实 Player AOI 的进出地图标记

2026-12-08 03:29–03:33 CST，Apple M4、Darwin arm64，以 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 为基点，加 E49。

- T103 指定工作区真实 Chromium 调小玩家半径至 2、迟滞至 0、成员上限至 1。在真实 Revision 2 上管理样本只剩玩家，地图同时显示两处实际离开标记，定时消失。恢复默认后进入 Revision 3 并显示两处实际重新进入标记，切换 Admin 后全部清理。通过真实截图确认离开位置使用叉号，实际玩家由独立实体标记呈现。完整 Chromium 43 项退出 0。日志 `/private/tmp/wf-player-markers-final-e2e.log`，截图在 `/private/tmp/wf-player-markers-final-artifacts`。

```bash
make studio-build
npm --prefix web/studio run e2e -- --grep 'draws and expires actual Player AOI'
npm --prefix web/studio run e2e
```

## E50 按真实修订回放 Player 和 Debug AOI 边界

2026-12-08 03:34–03:40 CST，Apple M4、Darwin arm64，以 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 为基点，加 E50。

- T104 隔离 Chromium 的定向用例两项通过。随后从用户指定工作区取精确源码副本，在独立端口完整运行真实 Runtime 和 Chromium，共 44 项通过，退出 0。玩家用例实际改动半径、读取修订 2、真实离开及 Trace，导入后定位到实际圆形。Debug 用例退出只读回放工作区后用正式编辑入口将运行时圆形改为 20 × 10 矩形，在前后帧看到不同修订、生效几何和迟滞。日志 `/private/tmp/wf-observer-area-final-e2e.log`，副本路径 `/private/tmp/wf-e50-snapshot.path`，档案及截图位于 `/private/tmp/wf-observer-area-final-artifacts`。
- T105 wfctl 对实际导出的 v2 档案校验成功，分别读取 4 个 Debug 样本、9 个 Player 样本。Go 归档竞态测试验证矩形、非法玩家形状及重新计算校验和后跨 Observer 数据被拒绝。记录 `/private/tmp/wf-observer-area-final-inspect.jsonl` 与 `/private/tmp/wf-observer-area-candidate-archive.log`。

```bash
make studio-build
npm --prefix web/studio run e2e -- --grep 'records scoped Runtime Observer|records a real Debug Observer rectangle'
npm --prefix web/studio run e2e
go test -race ./management/observationarchive
go run ./cmd/wfctl recordings inspect -file path/to/recorded-debug-observer.json
```

### E44 十分钟 Chromium 探索稳定性复验

- T106 2026-12-08 03:34–03:45 CST，Apple M4、Darwin arm64、Chromium 159.0.8154.6 软件渲染。原 E44 方法在包含 E49 的指定工作区 Sandbox 完成 600.998 秒、177 轮。每轮取得两个真实瓦片订阅和一次实际重新同步，卸载后视口 WebSocket、瓦片流和画布均为 0。DOM 节点与 JS 事件监听分别为 133 和 185，实际录制达到 240 帧上限。测试退出 0。运行日志 `/private/tmp/wf-exploration-600s.log`，报告 `/private/tmp/wf-exploration-600s-report.json`，起止堆快照 `/private/tmp/wf-exploration-600s-heaps/{early,late}.heapsnapshot`。
- 本次三窗 JS 堆中位数为 12,089,804、12,320,376、12,380,734 字节。两个堆快照的节点自身大小共增加 1,843,682 字节。最大两项为 Chromium 网络资源记录增加 1,247,936 字节、V8 指令流增加 422,816 字节。没有名称以 `Detached ` 开头的节点。长时间测试覆盖一个实际小型 World 在同一浏览器反复挂载和卸载。独立生产 GPU 与大规模多消费者的稳定性保留待验收。

```bash
WF_STUDIO_BROWSER_STABILITY_EXPLORATION=1 WF_STUDIO_BROWSER_HEAP_DIR=/private/tmp/wf-exploration-600s-heaps WF_STUDIO_BROWSER_STABILITY_REPORT=/private/tmp/wf-exploration-600s-report.json make studio-browser-stability WF_STUDIO_BROWSER_STABILITY_SECONDS=600
python3 tools/studio_stability_review.py browser /private/tmp/wf-exploration-600s-report.json --seconds 600
```

## E51 服务端实体分类空间聚合

2026-12-08 03:36–03:47 CST，Apple M4、Darwin arm64，以 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 为基点，加 E51。

- T107 指定工作区实际 Runtime 与正式 v1 HTTP/NDJSON。独立生成 3 种实体，核对分类窗口、跨瓦片移动、删除和序列，确认未改变其他分类的修订。未配置与重复参数收到明确错误。正式生产安全模式的隔离 mTLS 测试中，Viewer 既无法查询，也无法发现分类。Developer 能读取准确结果，同 World 的另一个 Space 返回空，wfctl 的正式分类查询输出正确。两项定向竞态各运行三次，退出 0。全仓短模式竞态及 `go vet ./...` 退出 0。日志 `/private/tmp/wf-kind-tiles-final-{contract,race,vet}.log`。
- T108 从用户指定工作区取 E51 精确源码副本，完整 Chromium 45 项通过。实际切换全图、玩家和 NPC 瓦片，未建索引时进入详细视口。带不同分类的真实档案经 wfctl 校验包含两份有效快照。日志 `/private/tmp/wf-kind-tiles-final-e2e.log`，源码路径 `/private/tmp/wf-e51-snapshot.path`，档案与报告为 `/private/tmp/wf-kind-tiles-final-artifacts`、`/private/tmp/wf-kind-tiles-final-inspect.json`。
- T109 变更前先跑 1,024 移动实体固定微基准，之后按相同配置对照开启与关闭。中位 Tick 时间从当前关闭的 153,431 ns 增到开启后的 174,038 ns，约 13.43%，两组每次 Tick 17 次分配。详细范围、原始日志和限制见性能预算。

```bash
go test -race ./cmd/wfctl ./management/local -run 'TestWfctlPlayerObserverManagementOverMutualTLS|TestSpatialTilesFilterIndexedKinds' -count=3 -v
go test -race -short ./...
go vet ./...
npm --prefix web/studio run e2e
go test ./engine/world -run '^$' -bench '^BenchmarkTick1024MoversWithSpatial(Kind)?Tiles$' -benchmem -benchtime=350ms -count=5 -cpu=1
```

## E52 可复验的分类统计场景

- T110 2026-12-08 03:45–03:47 CST，同机同基点加 E52。指定工作区共享场景通过 Go 竞态三次、wfctl 及真实 Test Lab，核对全 Space 总数 6、玩家 1 和 NPC 5。错误分类计数必然使实际场景失败，随后释放 Sandbox。正式浏览器定向两项退出 0。验证 `/private/tmp/wf-kind-scenario-final-go.log`、`/private/tmp/wf-kind-scenario-final-browser.log`，实际报告 `/private/tmp/wf-kind-scenario-final.{json,junit.xml}`。
- 包含 E52 的指定工作区源码快照已启动完整 `make verify GO_TEST_TIMEOUT=35m`。结果继续核对，路径 `/private/tmp/wf-exploration-latest-full.path`，日志 `/private/tmp/wf-exploration-latest-full.log`。此时未将全量回归记作通过。

```bash
go test -race ./scenario/standard -run '^TestProjectCatalogChecksObserverAndWorldTiles$' -count=3 -v
go run ./cmd/wfctl scenarios run -catalog scenario/standard/testdata/project-catalog.json -id project-observer-and-tiles -junit /private/tmp/interactive-world-observation.junit.xml
npm --prefix web/studio run e2e -- --grep 'runs declared AOI and tile assertions|uses Runtime kind indexes'
```

## E53 Gateway 已提交玩家观察历史

- T111 2026-12-08 03:50–03:52 CST，Apple M4、Darwin arm64，同一基点加 E53。在用户指定工作区重复执行两轮真实双 Worker、etcd 和 Gateway 回归，再执行单进程 Gateway 回归。西 Cell 玩家确实收到东 Cell NPC 进入、重同步和离开，正式 `playerObserver` 查询返回与 Gateway 原始日志相同的事件 ID、样本序号和会话匿名引用。另一个实体没有该玩家的历史，续读游标没有重复。原始日志 `/private/tmp/wf-gateway-observer-scope-final.log`。
- 这项验证覆盖已经提交的玩家投影。配置修订字段仅在能够报告实际 Runtime 配置的本地投影上出现。

```bash
go test -race ./tests/distributed -run '^(TestGatewayProducesNativeAuthorizedAOIEvents|TestStandaloneGatewayPublishesCommittedPlayerAOI)$' -count=2 -timeout=3m -v
```

## E54 金属渲染后端的万实体详细视口验证

- T112 2026-12-08 03:51–03:53 CST，Apple M4、Darwin arm64、Chromium 159.0.8154.6，10 万实体真实 Runtime 与聚簇布局。正式 1 万活跃实体视口测量、索引 GPU 提交均通过，两个依赖其他负载配置的用例跳过。保留 1,000 活动实体的首次运行日志 `/private/tmp/wf-exploration-e54-metal.log`。首次运行的视口容量仍为 10,000，但每帧实际 1,000 条活动移动记录，触发当前宽视口基准的全量活跃断言。
- 正式运行确认 20 条有移动的帧、200,000 条压缩位置更新，视口中的 10,000 个实体全部活跃。5,006.5 ms 内取得 301 次动画回调，60.12 次每秒。Chromium 记录 30 次合成 DrawAndSwap，其 P95 为 108 μs，另有 30 次 GPU 进程 SwapBuffers，其 P95 为 188 μs。第二个五秒窗口的 Studio 地图绘制 CPU P95 为 9.30 ms。最大有实体的 WebGL 索引调用为 60,330，隐藏实体时为 36。实际连线为 ANGLE Apple M4 Metal，GPU 合成及 rasterization 均已开启。
- 传输和内存数据见性能预算。运行命令退出 0，终端输出 `/private/tmp/wf-exploration-e54-metal-full.log`，JSON `/private/tmp/wf-exploration-e54-metal-full.json`，WebGL 诊断 `/private/tmp/wf-exploration-e54-metal-full`。

```bash
WF_STUDIO_BENCH_GPU=metal WF_STUDIO_BENCH_COMPOSITOR=1 WF_STUDIO_BENCH_BATCHES=1 \
  WF_STUDIO_BENCH_WIDE=1 WF_STUDIO_BENCH_LAYOUT=clustered \
  make studio-browser-benchmark WF_STUDIO_BENCH_ENTITIES=100000 WF_STUDIO_BENCH_MOVERS=10000
```

## E55 浏览器主线程长任务

- T113 2026-12-08 04:00–04:02 CST，Apple M4、Darwin arm64、Chromium。指定工作区使用标准浏览器基准接入实际 1,000 实体和 100 活动移动实体的 World。三轮都通过正式 Profiler 和 JSON 下载，分别捕获 1 次、累计 80 ms、最大 80 ms 的主线程长任务。每轮也独立实际采到 20 个有移动的详细帧。通过浏览器定时器调度探针任务。普通基准无需探针。复验退出 0，日志 `/private/tmp/wf-e55-long-task-final.log`，JSON 在 `/private/tmp/wf-e55-long-task-final/*/browser-baseline.json`。
- 未使用稳定视口的初次试验触发原有视口切换终止逻辑。直接 CDP 脚本执行也没有进入浏览器 Long Tasks 序列。使用持续运动的真实 World 和浏览器任务队列后复验通过。保留初次日志 `/private/tmp/wf-e55-long-task-candidate{,2,3}.log`。

```bash
WF_STUDIO_BENCH_LONG_TASK_PROBE=1 make studio-browser-benchmark
```

## E56 Studio 中按玩家读取真实 Gateway 历史

- T114 2026-12-08 03:59–04:02 CST，指定工作区真实 Mesh 浏览器整套 12 通过、1 跳过。跳过的是需要另一种启动模式的 Worker 边界 Ghost 实验。测试实际接入 Gateway、两个 Worker、Coordinator 和 etcd。在同一 Space 接入两名真实玩家，从 Inspector 分别打开实际原生 Player Observer 历史。浏览器检查正式 `playerObserver` 请求只发至 Gateway，受选中对象限制的事件 ID 与浏览器导出一致。切换至第二名玩家后清空旧观察上下文。日志 `/private/tmp/wf-e56-gateway-history-final-browser.log`，导出见 `/private/tmp/wf-e56-gateway-history-final`。
- T115 同一指定工作区三轮真实 mTLS 与 Studio 诊断来源归属测试均通过。Viewer 无法读取玩家历史或发现诊断来源，Developer 可发现其实际 Space 的诊断来源。跨 World、Space 及 Worker 同名冲突复核通过。默认浏览器 45 项、短模式全仓竞态和 Go 静态分析均通过。日志 `/private/tmp/wf-e56-gateway-history-auth.log`、`/private/tmp/wf-e56-default-final-browser.log`、`/private/tmp/wf-e56-short-race.log`、`/private/tmp/wf-e56-vet.log`。

```bash
make studio-build
WF_STUDIO_MESH_E2E=1 npm --prefix web/studio run e2e
npm --prefix web/studio run e2e
go test -race ./cmd/wfctl ./internal/studio -run '^(TestWfctlPlayerObserverManagementOverMutualTLS|TestDiagnosticGroupBindsSameWorldSpaceAndDisjointIDs)$' -count=3 -v
```

## E57 Runtime Observer 诊断计数

- T116 2026-12-08 04:04–04:05 CST，指定工作区真实 Debug Observer、MMO 与 mTLS 三轮竞态测试通过。当前活跃 Debug 游标由 1 降到 0。实际成功改变一次，旧版本和无效配置各拒绝一次。重复提交相同配置不增加成功数。MMO Profile 拒绝和成功计数保留在绑定 Space，授权拒绝未写入 Runtime 计数。日志 `/private/tmp/wf-e57-observer-diagnostics-final-go.log`。
- T117 用户指定目录两项真实浏览器验收通过。Debug Observer 关闭后的 gauge 为 0，真实配置、改形状和重置获得 3 次生效更新。Player Observer 实际配置和重置累计 2 次，旧版本请求计 1 次拒绝。UI 显示来源 `profile.mmo`。日志 `/private/tmp/wf-e57-observer-diagnostics-final-browser.log`。

```bash
go test -race ./cmd/wfctl ./management/local ./engine/world -run 'TestWfctlPlayerObserverManagementOverMutualTLS|TestDebugObserversExposeRuntimeMembershipAndConfigurationEvents|TestDebugObserverConcurrentConfigurationRejectsStaleRevision' -count=3 -v
npm --prefix web/studio run e2e -- --grep 'edits a real sandbox Debug Observer|applies revised Player Observer'
```

## E58 Studio Server 负载字节与订阅指标

- T118 2026-12-08 04:08–04:09 CST，指定工作区三轮真实 Runtime、两个传输连接、独立客户端及竞态回归。标准 MMO 首个详细视口 JSON 为 1,315 字节，瓦片首条 NDJSON 为 506 字节，均与服务端计数一致。两条流的活跃计数分别为 1，关闭后均归零。三轮权限入口回归和全仓短模式竞态通过。日志 `/private/tmp/wf-e58-traffic-final-go.log`、`/private/tmp/wf-e58-short-race.log`。
- T119 同一实际工作区真实 Chromium 两轮通过。分别观察详细实体与全图瓦片，返回瓦片后详情视口计数为 0，瓦片活跃数为 1。Profiler 返回两个来源均为 `studio.server` 的实际数据字节计数。日志 `/private/tmp/wf-e58-traffic-final-browser.log`。
- 早期 E52 冻结源码的全量常规测试已通过，其中真实分布式包用时 1,126.313 秒。同一次执行的全仓竞态仍在运行，日志 `/private/tmp/wf-exploration-latest-full.log`。E53 之后的源码另有当轮定向及短模式证据。

```bash
go test -race ./internal/studio -run 'TestRealObservationTrafficTracksAcceptedPayloadsAndActiveStreams|TestProductionSpatialTilesRequireDiagnosticsScope' -count=3 -v
npm --prefix web/studio run e2e -- --grep 'switches between Runtime spatial tiles and real detailed observation' --repeat-each=2 --workers=1
go test -race -short ./...
```

## E59 地图导航偏好和滚动输入

- T120 2026-12-08 04:14–04:21 CST，独立 Runtime 和实际 Chromium。8 个 Vitest 文件共 34 项通过。正式浏览器两轮对照键盘高低速度、滚动双轴平移、修饰输入捏合、光标锚点、反向平移、平滑缩放、系统减少动态效果、偏好刷新恢复和零游戏命令。涉及旧快捷键集的独立用例同时两轮通过。日志 `/private/tmp/wf-e59-focus-final.log`，界面截图见 `/private/tmp/wf-e59-focus-final`。
- 首次完整浏览器在弹窗关闭后立即切换焦点的慢速键盘用例失败，另 45 项通过。处理弹窗关闭与焦点恢复的提交时序后，正式目录定向全通过。初次日志 `/private/tmp/wf-e59-navigation-final.log`，后续完整套件另行核对。正负方向及真实浏览器事件已验证。物理触控板需独立设备测试。

## E60 浏览器短期瓦片窗口缓存

- T121 2026-12-08 04:16–04:20 CST，真实独立 Runtime 与 Chromium 复验。实际 A 到 B 的查询已经获取实时结果，从 B 返回 A 时延迟转发真实请求。浏览器在新响应前展示原先 A 窗口的 256 格实际统计与明确过期提示。待真实 A 响应后恢复实时标记。详细视口到达前也继续保留旧地图。正式目录窗口切换和原有地图交互各通过两轮。日志 `/private/tmp/wf-e59-e60-browser-final.log`。同一复合命令中两条导航偏好失败由 E59 焦点修复独立验证。

## E61 真实 Gateway 玩家配置检查

- T122 2026-12-08 04:19–04:20 CST，正式目录真实 Gateway、两个 Worker、etcd 及单进程 Gateway 竞态测试各两轮通过。正式 v1 和实际 wfctl 返回同一世界、Space、玩家、Profile 生效半径及修订。不属于玩家的实体、错误 Space 和关闭会话均不能查询。能力未开放 Gateway 控制。日志 `/private/tmp/wf-e61-gateway-config-final.log`。

```bash
npm --prefix web/studio run test
npm --prefix web/studio run e2e -- --grep 'applies navigation preferences|routes configurable Studio shortcuts'
npm --prefix web/studio run e2e -- --grep 'keeps the last real tile frame visible'
go test -race ./tests/distributed -run '^(TestGatewayProducesNativeAuthorizedAOIEvents|TestStandaloneGatewayPublishesCommittedPlayerAOI)$' -count=2 -timeout=3m -v
```

## E62 Gateway 已提交成员和完整回归快照

- T123 2026-12-08 04:24–04:26 CST，两轮真实 Gateway、etcd 与双 Worker，加两轮单进程 Gateway 和 wfctl mTLS 使用竞态检测，通过正式端点读取已提交玩家成员。西 Cell 玩家在东 Cell NPC 进入和离开后看到匹配位置帧的实际成员集，查询不推进序列，重同步产生真实基线和零入退差值。事件及成员携带运行时使用的同一配置修订。日志 `/private/tmp/wf-e62-gateway-membership-final.log`。候选首次编译因缺少标准库导入失败，修复后真实用例连续两轮通过。
- T124 包含 E52 的冻结源码由 `make verify GO_TEST_TIMEOUT=35m` 完整执行，退出 0。真实分布式普通包用时 1,126.313 秒，竞态包用时 1,123.197 秒。标准仓库回归和 `go vet ./...` 同次执行通过。源码入口 `/private/tmp/wf-exploration-latest-full.path`，日志 `/private/tmp/wf-exploration-latest-full.log`。不将该快照外的改动记入此证据。
- T125 2026-12-08 04:23–04:25 CST，指定工作区实际 mmo Runtime、Studio 与 Chromium 默认套件 46 项全通过，退出 0。覆盖 E59 焦点修复与 E60 旧窗口瓦片过期和更新路径。日志 `/private/tmp/wf-e59-e60-full-reverify.log`。

```bash
go test -race ./tests/distributed ./cmd/wfctl -run 'TestGatewayProducesNativeAuthorizedAOIEvents|TestStandaloneGatewayPublishesCommittedPlayerAOI|TestWfctlPlayerObserverManagementOverMutualTLS' -count=2 -timeout=3m -v
make verify GO_TEST_TIMEOUT=35m
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- --output /private/tmp/wf-e59-e60-full-reverify
```

## E63 持久化双 Worker 玩家 AOI 授权控制

- T126 2026-12-08 04:34–04:35 CST，指定工作区真实双 Worker、Coordinator、etcd 和 Gateway 的生产模式双向 TLS 管理。竞态测试包含两轮控制、两轮原生事件和已提交成员、两轮单进程 Gateway 及两轮本地 wfctl mTLS。全部退出 0。日志 `/private/tmp/wf-e63-gateway-control-final.log`。
- 用 wfctl 将真实玩家半径由 Profile 的 18 缩至 1，配置修订由 1 升为 2。正常游戏投影下一次发布后，东 Worker 的原可见实体从成员集合退出。真实权威回执为 east、Epoch 2，保留配置修订 2。重置为修订 3 后，实际重同步再次包含该实体。同修订的两个并发请求恰有一个接受，另一个冲突，最后修订 4。原生配置事件三次成功、三次拒绝，真实 `mmo.observer.configure` Span 可由单独授权的 Developer 查阅。Viewer、错误 World、实例、Space、超限和关闭后的会话均拒绝。审计包含作用域、期望和生效修订。
- 初次运行识别出 Profile 默认外圈 21 不能用上限 16 启动。后续用 24 的显式策略，并验证 25 的请求被拒绝。跨实例测试改用非固定测试客户端，确认请求到达服务端且被拒绝。Trace 保持与控制独立授权，Operator 测试凭据补用单独 Developer 读取证据，原权限不变。

```bash
go test -race ./tests/distributed ./cmd/wfctl -run 'TestGatewayControlsActualCrossWorkerPlayerObserverOverMutualTLS|TestGatewayProducesNativeAuthorizedAOIEvents|TestStandaloneGatewayPublishesCommittedPlayerAOI|TestWfctlPlayerObserverManagementOverMutualTLS' -count=2 -timeout=3m -v
```

## E64 Studio 分布式 Player Observer Inspector

- T127 2026-12-08 04:38–04:41 CST，指定工作区真实持久化双 Worker、Gateway 和 Chromium。正式 Mesh 套件 12 项通过，另有 1 项专用于 Boundary Ghost Strip 运行模式而跳过；之后更新面板的作用域和权限提示，定向真实 Chromium 两次通过。实际玩家一和玩家二在相邻 Cell，依次从浏览器查看当前 Gateway 允许的成员及单源历史。直接请求错误 Worker、已过期 Gateway 代际或错误 Space 均返回 404。截图取自实际页面，显示成员集合、版本和 Observer 结果。日志 `/private/tmp/wf-e64-final-browser.log`、`/private/tmp/wf-e64-inspector-final.log`，截图 `/private/tmp/wf-e64-inspector-final/*/gateway-player-observer.png`。
- 开发验证先用正确的 Mesh 环境变量重新启动。随后重建 Go Studio 二进制，确保新的 Capability 与已编译前端一致。记录于 `/private/tmp/wf-e64-candidate-browser2.log`、`/private/tmp/wf-e64-candidate-browser3.log`。
- T128 指定工作区 `make studio-test` 退出 0，Runtime 与 Studio 依赖边界、Go 测试与 34 个前端单元用例通过。包含该版本的冻结工作区全量引擎验证另行运行。日志 `/private/tmp/wf-e64-studio-test.log`、`/private/tmp/wf-e64-full-regression.log`，冻结目录记录在 `/private/tmp/wf-e64-full-regression.path`。

```bash
make studio-build
WF_STUDIO_MESH_E2E=1 npm --prefix web/studio run e2e
WF_STUDIO_MESH_E2E=1 npm --prefix web/studio run e2e -- --grep 'inspects the selected Player Observer' --workers=1 --repeat-each=2
make studio-test
```

## E65 持久化瓦片提供者接管

- T129 2026-12-08 04:43–04:44 CST，正式目录连续两轮实际启动两个持久化 Worker、Coordinator 和 etcd。West 在原生 NDJSON 开始后被停止，East 从同一存储谱系返回同一连接上的新快照。两轮样本实际修订均为 7 → 7 → 8，跨接管保留 1 个逻辑实体，随后读取真实东部移动。定向竞态两轮通过。使用独立单元用例确认高修订的外部存储、低修订的同一存储均被拒绝，原选定提供者保持。日志 `/private/tmp/wf-e65-provider-failover-final.log`。
- T130 正式目录的 Chromium 执行实际正常持久化迁移和目标 Worker 下线，再执行独立的主聚合 Worker 停止、备用接管。两种浏览器场景均通过，地图保留 256 个瓦片和 1 个已提交逻辑实体。实际提供者分别为 West 或 East，页面连接真实报告失联，采样时间继续刷新。日志 `/private/tmp/wf-e65-browser-final.log`，真实截图 `/private/tmp/wf-e65-browser-final-artifacts`。预热测试有连续流证据。跨全部提供者冷启动或失联、高成本持久化重建仍需独立压力测试。

```bash
go test -race ./internal/studio ./tests/distributed -run 'TestCommittedSpatialTilesFailOverToSameStorageProvider|TestCommittedTilesRejectForeignStorageAndEarlierRevision' -count=2 -timeout=3m -v
make studio-build
WF_STUDIO_COMMITTED_TILES_E2E=1 WF_STUDIO_COMMITTED_TILES_ARTIFACTS=/private/tmp/wf-e65-browser-final-artifacts   go test -race ./tests/distributed -run '^TestCommittedSpatialTiles(FailOverToSameStorageProvider|KeepOneEntityAcrossHandoffAndOutage)$' -count=1 -timeout=4m -v
```

## E66 同世界 Runtime、索引和全局查询对照

- T131 2026-12-08 04:47–04:49 CST，指定工作区真实进程内 Runtime、独立 loopback Management、独立 loopback Studio。真实 Go 竞态用例包含原 WebSocket 性能测量和双消费者聚合，各通过。实际 wfctl 使用 1 万实体、1 千移动实体、1 千详细视口、每阶段 2,200 ms、HTTP 查询每 150 ms、种子 37 和 GOMAXPROCS=4。1 与 4 个消费者各 3 轮，共 6 份 JSON。每次全局请求复算完整第 4 层的 256 个瓦片、准确世界总数和实际坐标范围；最终检查真实世界 Tick 和至少一个移动实体的位置。每个消费者分别完成 15 次实际全局请求。1 千实体另生成实际 CSV，含独立瓦片样本数、索引深度和既有视口字段。
- 输出 `/private/tmp/wf-e66-load-10000-{1,4}-{1,2,3}.json`、`/private/tmp/wf-e66-load-final.csv`、`/private/tmp/wf-e66-final-load-test.log`。具体数据及限制见 [性能预算](performance-budget.md#e66-同世界全局聚合开销对照)。

```bash
go test -race ./internal/studio -run 'TestLoadBenchmark(ComparesActualWholeWorldTileReads|MeasuresActualStudioWebSocket)' -count=1 -timeout=45s -v
GOMAXPROCS=4 go run ./cmd/wfctl benchmark run -aggregate-phases -studio-stream   -entities 10000 -visible 1000 -movers 1000 -duration-ms 2200 -interval-ms 150 -consumers 4 -seed 37
```

## E67 真实 Studio 全局 NDJSON 性能对照

- T132 2026-12-08 04:52–04:54 CST，正式目录由实际 wfctl 启动 10 万实体、1 万移动实体和 4 个 Studio 消费者。每阶段 3,300 ms，查阅 1 千详细实体。三轮均在第 4 层 256 个瓦片中完整验证全世界计数。每轮取得 4 个实际快照与 12 个实际增量，载荷中位为 106,153 字节，吞吐中位 32,146 字节每秒。连续流的 P50/P95/P99 采样滞后各轮分位数的中位为 0.769 / 1.403 / 1.403 ms。字节包含真实 NDJSON 行分隔符，分别统计聚合和 WebSocket。
- 正式 Go 竞态保持 Management 独立流、取消、分类及上游 Studio WebSocket 用例通过；测试常规模式未执行另外已独立验收的 10 万/百万聚合正确性入口。1000 实体实际 CSV 也输出两个快照、四个增量、49,822 字节并保存其他字段。证据 `/private/tmp/wf-e67-final-stream-test.log`、`/private/tmp/wf-e67-load-100000-4-{1,2,3}.json` 与 `/private/tmp/wf-e67-load-final.csv`。

```bash
go test -race ./management/v1 ./management/local ./internal/studio -run 'TestLoadBenchmark(ComparesActualWholeWorldTileReads|MeasuresActualStudioWebSocket)|Test.*Tile' -count=1 -timeout=70s -v
GOMAXPROCS=4 go run ./cmd/wfctl benchmark run -aggregate-phases -studio-stream   -entities 100000 -visible 1000 -movers 10000 -duration-ms 3300 -interval-ms 300 -consumers 4 -seed 37
```

## E68 进程资源与 Tick 调度滞后

- T133 2026-12-08 04:54–04:56 CST，正式目录运行 Darwin arm64 Go 原生进程计数及竞态用例，通过。Darwin 实际驻留内存近邻采样与 `ps` 分别测 32,555,008 字节与 32,473,088 / 32,768,000 字节。实际九个 benchmark 阶段逐项核对 Tick 滞后样本数等于已执行 Tick 数，并记录 CPU、Go 分配、堆首尾、Goroutine 首尾、进程生命周期 RSS 峰值。
- 1 万实体、1 千移动者、4 个消费者、2,500 ms、300 ms 间隔。Runtime only 的 CPU 时间为 32.318 ms，分配 3,168 字节、28 对象，Goroutine 3→3，Tick 调度滞后 P95 2.059876 ms。实际详细 WebSocket 阶段分别为 471.993 ms、130,186,912 字节、123,965 对象、11→14、2.123792 ms。实际全局 NDJSON 阶段分别为 58.679 ms、3,753,408 字节、6,300 对象、11→11、2.069916 ms。这是一轮参考环境样本，阶段 CPU、堆及分配包含相同进程内的本阶段组件。单独实际运行 1 千实体 CSV，并解析检查九个阶段与资源列。
- 复现命令及原始结果 `/private/tmp/wf-e68-resource-final.log`、`/private/tmp/wf-e68-load-10000.json`、`/private/tmp/wf-e68-load-final.csv`。

```bash
go test -race ./management/internal/processmetrics ./scenario/load ./internal/studio -run 'Test.*(Resource|Process|LoadBenchmark|LoadMeasures)' -count=1 -timeout=90s -v
GOMAXPROCS=4 go run ./cmd/wfctl benchmark run -aggregate-phases -studio-stream   -entities 10000 -visible 1000 -movers 1000 -duration-ms 2500 -interval-ms 300 -consumers 4 -seed 37
```

## E69 实际 AOI 配置及成员更新开销

- T134 2026-12-08 04:59–05:00 CST。正式目录运行 Runtime AOI 基准、配置并发与资源清理竞态测试，通过。真实 wfctl 三次使用 1 万实体、1 千移动者、相同种子与输入，阶段均 2,500 ms，200 ms 采样。采样阶段三个轮次各 13 个真实快照及 0 次配置，活动配置阶段各 13 个真实快照、12 次配置成功、18 次 Enter、18 次 Leave。阶段核对每个已接受版本、配置范围、可见性策略、成员预算、集合差以及 Runtime 回收计数。
- 每轮分位数的中位，持续采样的成员重协调 P50/P95/P99 为 0.036208 / 0.106917 / 0.106917 ms，活动配置阶段为 0.027583 / 1.291416 / 1.291416 ms。活动配置调用端耗时各分位数中位为 0.028917 / 1.293125 / 1.293125 ms。CSV 独立实际运行 1 千实体，共六个采样、五次版本更新。小样本 P95 与 P99 取相同秩，分别按原始报告和排序再次核对。
- 环境 Darwin arm64；作用域为隔离世界中的单个受限 Debug Observer，使用开关版本控制和受控筛选。测量不涉及生产 Player 会话或跨 Worker RPC。原始日志 `/private/tmp/wf-e69-final-test.log`、`/private/tmp/wf-e69-load-10000-{1,2,3}.json`、`/private/tmp/wf-e69-load-final.csv`。

```bash
go test -race ./scenario/load ./engine/world ./cmd/wfctl -run 'TestLoadMeasures|TestLoadRejects|TestDebugObserver' -count=1 -timeout=70s -v
GOMAXPROCS=4 go run ./cmd/wfctl benchmark run -observer-phases -entities 10000   -visible 1000 -movers 1000 -duration-ms 2500 -interval-ms 200 -consumers 4 -seed 37
```

## E70 聚合地图中的独立精确实体观察

- T135 2026-12-08 05:02 CST。正式目录启动独立真实 WorldFabric Runtime、真实 Management、Studio 与 Chromium。聚合视图保持全世界两实体、256 瓦片，关闭详细 WebSocket。浏览器按 ID 打开真实 Rover，独立查询连续两次以上且请求携带 Instance、World、Space，地图用选中环叠加该实体，Inspector 显示实际 Authority Cell。注入一次网络故障后保留明确标识的旧 Inspector 数据，隐藏地图实时叠加，聚合正常更新。恢复后实体叠加自动出现。Escape 清除实体，没有新的详情请求，且全程未重新打开详细流。类型过滤、聚合与详情切换另两条真实用例通过。三个实际用例均通过。
- 日志 `/private/tmp/wf-e70-browser-final.log`，截图 `/private/tmp/wf-e70-browser-final/live-inspects-a-single-liv-5ed58-r-the-whole-world-aggregate/selected-entity-over-aggregates.png`。

```bash
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- tests/live.spec.ts -g 'inspects a single live Runtime entity|switches between Runtime spatial tiles|uses Runtime kind indexes' --workers=1
```

## E71 全局瓦片与局部实时详细观察

- T136 2026-12-08 05:07 CST，正式仓库 Vitest 35 个及实际 Chromium 4 条用例分别完整通过两次。独立 worldd 两实体 Space。启用 Auto LOD 后持续接收真实全图聚合，启用 Local detail 后只建立一个标准实体 WebSocket。该查询宽和高均小于原详细视口的三分之一，框选范围仅显示实际在局部的实体。全图依然为两个逻辑实体，图形将局部的密度填色裁开。鼠标中键实际平移后，旧 WebSocket 关闭，新的订阅范围经核对。关闭混合视图后 WebSocket 数回零，瓦片聚合继续。
- 录制继续使用经验证的聚合轨道，选中实体检查继续独立工作。局部详情能力须通过当前聚合完整覆盖、标准额度和原服务端权限。坐标单测验证负值、不等宽及大坐标偏移下的局部范围上限。本次浏览器验收范围为单进程。日志 `/private/tmp/wf-e71-final-unit.log`、`/private/tmp/wf-e71-browser-final.log`，真实截图 `/private/tmp/wf-e71-browser-final/*/bounded-live-detail-and-runtime-aggregates.png`。

```bash
npm --prefix web/studio run test
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- tests/live.spec.ts -g 'mixes a bounded local Runtime|switches between Runtime spatial tiles|inspects a single live Runtime|uses Runtime kind indexes' --workers=1 --repeat-each=2
```

## E72 实际摄像机导航的 Runtime 与浏览器对照

- T137 2026-12-08 05:11 CST，正式工作区实际独立 Runtime、Management、Studio、Chromium。100,000 实体和 10,000 移动者，每个浏览器交替静止与导航两次，共四组。每组导航 9 个实际手势，近等时长 2.19–2.26 秒。每个静止窗口 882 字节、0 打开、0 取消。导航各组实际打开 9/8/9/8 个聚合流、各取消 9 个请求（其中含开始时原连接），应用正文 147,879 / 120,583 / 120,584 / 120,581 字节。全部归位后持续收到全图 10 万正确计数，且仅保留一个实时聚合流。测试视口短暂触发每窗口 2–3 条详细协议错误帧，成功详情快照与正文均为 0。
- 静止各窗口完成 44 个 Runtime Tick，导航为 44–45 个。Runtime 进程实际 CPU 时间每窗口范围分别为 0.295860–0.425772 s 与 0.164223–0.240122 s；报告同时保留 RSS/Goroutine 始末、浏览器任务累计时长及 JS 堆读数。该短窗口中的 CPU 对比不能推导降低负载。原始 `/private/tmp/wf-e72-browser-final.log` 和 `/private/tmp/wf-e72-browser-final/*/camera-navigation-comparison.json`。

```bash
make studio-build
go build -o web/studio/.build/wfctl ./cmd/wfctl
WF_STUDIO_BENCH_NAVIGATION=1 WF_STUDIO_BROWSER_BENCHMARK=1 WF_STUDIO_BENCH_GLOBAL_TILES=1   WF_STUDIO_BENCH_ENTITIES=100000 WF_STUDIO_BENCH_MOVERS=10000 npm --prefix web/studio run e2e -- tests/spatial-benchmark.spec.ts -g 'measures continuous real camera' --workers=1 --repeat-each=2
```

## E73 瓦片查询资源上限及请求截止时间

- T138 2026-12-08 05:10–05:11 CST。正式工作区竞态测试通过。标准 Management 单请求的来源解析与 Runtime 读取共用两秒限额，父请求可以更短。测试命中默认 2.00 s 与父时限约 0.04 s，返回 504 及明确 timeout，并拒绝读取退出时的迟到成功结果。正式真实 Runtime 重测全 256 瓦片页、272 瓦片查询拒绝、Stream 取消释放、索引过滤与跨瓦片移动。实测单个 NDJSON 快照 23,032 字节，跨瓦片变化增量 587 字节。共享序列化保持 2 MiB 上限。原始 `/private/tmp/wf-e73-final-deadline.log`。

```bash
go test -race ./management/v1 ./management/local ./internal/managementhttp -run 'Test.*SpatialTile' -count=1 -timeout=80s -v
```

## E74 世界坐标区域和有界分页

- T139 2026-12-08 05:17 CST。正式 Go 竞态验证 Runtime + Management HTTP。实际世界将 49 个瓦片和 97 个逻辑实体完整遍历两次，3 瓦片限制分成 21 页，17 瓦片限制分成 4 页。独立计算既验证了 X/Y 索引，也逐个验证计数。输入坐标位于约 X = 10¹²、Y = −2×10¹² 的范围，验证闭合最大边界、Space 裁剪、超页拒绝、缺少续页拓扑及旧拓扑冲突。标准瓦片流拒绝有限分页参数。
- 在真正启用 mTLS 的生产模式本地测试中，Developer 可获取 4 瓦片页与下一偏移，Viewer、未授权世界及 Viewer 能力发现均保持隔离，Studio 生产瓦片权限用例也通过。在独立实际 `wfctl benchmark serve` 上，wfctl 按返回拓扑及位置遍历 25 个瓦片，共 5 页，区域总数 400，整个真实 Runtime 有 1,000 实体。日志 `/private/tmp/wf-e74-region-final.log`，实际 CLI 逐页 JSON `/private/tmp/wf-e74-cli-pages.json`。

```bash
go test -race ./engine/spatial ./management/local ./management/v1 ./internal/managementhttp ./cmd/wfctl ./internal/studio -run 'Test.*(SpatialTile|ProtectedManagementUsesTLSRolesScopesAndAudit|TileRegion)' -v -count=1 -timeout=85s
go run ./cmd/wfctl benchmark serve -spatial-tiles -entities 1000 -movers 0
go run ./cmd/wfctl worlds tiles -runtime http://127.0.0.1:8110 -world bench-world -space bench-space -level 4 -bounds 0,0,256000,128000 -tile-limit 8
```

## E75 Profile 可见性实际场景

- T140 2026-12-08 05:19–05:21 CST。共享 Runtime 执行器连续三轮重复 Debug Observer 和 Player Observer 真实场景，通过。将探针实体创建在实际玩家位置，由独立 Debug Observer 直接采样并确认真实成员。正式玩家 AOI 覆盖扩大半径后，MMO Profile 依然过滤掉探针，已允许的 NPC 仍在。浏览器 Test Lab 真启动 Runtime 并跑同一场景，两次通过。wfctl 的 JSON 和 JUnit 各包含 9 个通过步骤，实测 Debug 成员 2，Player 视野内探针 0。日志 `/private/tmp/wf-e75-visibility-final.log`、`/private/tmp/wf-e75-visibility-browser.log`，真实报告 `/private/tmp/wf-e75-visibility-final.json` 与 `/private/tmp/wf-e75-visibility-final.junit.xml`。
- T141 包含 E64 的完整冻结版本由 `make verify GO_TEST_TIMEOUT=35m` 执行退出 0。真实分布式普通包 1,103.502 秒，竞态包 1,097.759 秒，同次通过 `go vet ./...`。源码入口 `/private/tmp/wf-e64-full-regression.path`，原始日志 `/private/tmp/wf-e64-full-regression.log`。覆盖到 E75 的下一轮完整冻结源码回归已执行，记录所在 `/private/tmp/wf-e75-full-regression.path`、`/private/tmp/wf-e75-full-regression.log`。

```bash
go test -race ./scenario/standard -run 'Test(Player|Debug)ObserverScenarioUsesSharedRunner' -count=3 -v -timeout=70s
go run ./cmd/wfctl scenarios run -id player-observer-configuration -junit /tmp/wf-player-aoi.junit.xml
npm --prefix web/studio run e2e -- tests/live.spec.ts -g 'runs the shared Player Observer configuration scenario' --workers=1 --repeat-each=2
```

## E76 Observer 实体关联和搜索

- T142 2026-12-08 05:25 CST。正式路径 Runtime/Management/wfctl 竞态通过。真实同一目标有两个 Debug Observer，另外目标有一个。正式协议发现 `debug-observer-target`，仅查询目标关联游标并回显作用域，不混入无关游标；组合观察者明细和过滤条件返回错误。真实 wfctl 执行 `observers list -entity` 确认同一实体的两个 ID。正式 Chromium 两轮分别通过用户选中实体、实际三游标、服务端目标过滤、ID 搜索、有结果及无结果、读取实际配置，同时复验共享 Player Observer Test Lab，共四个通过。日志 `/private/tmp/wf-e76-go-final.log`、`/private/tmp/wf-e76-browser-final.log`，截图 `/private/tmp/wf-e76-browser-final/*/scoped-debug-observer-inspector.png`。

```bash
go test -race ./engine/world ./management/local ./internal/managementhttp ./cmd/wfctl -run 'TestDebugObserver|TestWfctlListsDebug|TestProtectedManagementUsesTLSRolesScopesAndAudit' -count=1 -v -timeout=85s
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- tests/live.spec.ts -g 'finds multiple real Debug Observers|runs the shared Player Observer configuration' --workers=1 --repeat-each=2
```

## E77 地图操作的非键盘入口

- T143 2026-12-08 05:28 CST，正式工作区前端 35 个 Vitest 通过，真实 Chromium 两轮分别执行可见 Map actions 与独立 Runtime 的混合视口，四个用例通过。仅使用鼠标打开同一地图操作注册表菜单，核对 Zoom in、Clear selection 的实时快捷键提示。点击 Zoom in 后实际 WebSocket 范围比已经发布的镜头范围收窄。选择两个实际已加载的实体、清除后画布重新获得焦点。混合模式中的选择可用性和实际网络范围继续受局部详细视口与最大选择数约束。原始 `/private/tmp/wf-e77-unit-final.log`、`/private/tmp/wf-e77-browser-final.log` 与 `/private/tmp/wf-e77-browser-final/*/map-actions-menu.png`。

```bash
npm --prefix web/studio run test
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- tests/live.spec.ts -g 'offers camera and selection actions|mixes a bounded local Runtime' --workers=1 --repeat-each=2
```

## E78 实际观察粒度转换计数

- T144 2026-12-08 05:30 CST，正式工作区前端单测和 TypeScript 构建通过。真实 Chromium 两轮各执行详细视口 → 聚合 → 详情 → 聚合，并在归位时触发首次真实连接失败及重新同步。Profiler 的 Browser rendering 读取计数准确为 3。进程渲染及网络基线、混合模式与可见地图菜单复验纳入同一命令，实际六个用例全部通过。统计在接受真实数据基线时更新，重复 Snapshot、丢失、恢复相同粒度及等待状态不计为新转换。样本报告额外按实际测量窗口记录发生的次数。原始 `/private/tmp/wf-e78-unit-final.log`、`/private/tmp/wf-e78-browser-final.log`。

```bash
npm --prefix web/studio run test
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- tests/live.spec.ts -g 'switches between Runtime spatial tiles|mixes a bounded local Runtime|offers camera and selection actions' --workers=1 --repeat-each=2
```

## E80 Studio 服务端实际观察查询取消

- T145 2026-12-08 05:33 CST，正式工作区竞态连续三次，真实 Runtime 每次产生实际详细 WebSocket JSON 及瓦片 NDJSON 基线，由独立客户端逐字节核对 1,315 和 506。测试在后续采样中受控阻塞已发起的 Runtime 读取，等待两种查询均在执行后断开，两个服务端计数分别由 0 变 1，打开流归零。记录仅统计已有真实来源基线的 World、Space、Instance。空闲流关闭和时间预算到期不按活动查询取消累计。三轮中实际诊断权限用例也通过。原始 `/private/tmp/wf-e80-final-go.log` 及定向 `/private/tmp/wf-e80-vet.log`。

```bash
go test -race ./internal/studio -run 'TestRealObservationTraffic|TestProductionSpatialTilesRequireDiagnosticsScope' -count=3 -timeout=75s -v
go vet ./management/v1 ./management/local ./internal/studio ./scenario/standard ./scenario/load ./cmd/wfctl
```

## E79 地图菜单实时键位和浏览器全量回归

- T146 2026-12-08 05:31–05:34 CST，正式目录 Vitest 35 项、生产构建及常规 Chromium E2E 50 项退出码 0。真实 Runtime 使用 Sandbox 与独立 Attached 拓扑。浏览器证明更改 Zoom in 后，地图菜单与同一 Action 实时显示新增快捷键 X 和原有绑定。其余测试覆盖焦点恢复、参考面板、命令面板、配置及 Esc 隔离。原始 `/private/tmp/wf-e79-full-browser.log`。此套件与真实多 Worker 专项入口独立。

```bash
npm --prefix web/studio run test
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- --workers=1
```

## E81 浏览器观察者查询重连和 Runtime 重同步

- T147 2026-12-08 05:35 CST，正式目录 Chromium 两轮通过。先配置真实 Debug Observer 到修订 2，独立 HTTP 读取得到实际有效半径和非空真实成员。浏览器网络只重置一次指定游标请求，界面撤下已检查结果并报告错误，独立路径仍能读取同一游标。恢复浏览器查询后点击 Resample，核验较新的 Runtime 采样、相同修订和成员、零入退值以及原生 `observer.resynced`。Sandbox 并未重启。日志 `/private/tmp/wf-e81-browser-verified.log`，截图 `/private/tmp/wf-e81-browser-verified/*/observer-reconnect-and-resync.png`。

```bash
npm --prefix web/studio run e2e -- tests/live.spec.ts -g 'reconnects to the same Debug Observer' --workers=1 --repeat-each=2
```

## E82 Worker 投影和已提交权威节点瓦片过滤

- T148 2026-12-08 05:40–05:41 CST，正式工作区，真实持久化双 Worker 和 etcd 的迁移、故障切换和压缩运动三项测试各两次。West Worker 发布 1，East Worker 的独立发布为 0。真实 Ready 状态的已提交计数 West=1、East=0，Commit 后 West=0、East=1，East 停止后 West 提供的已提交 East 计数仍为 1。HTTP 区域分页、NDJSON 快照和增量及 wfctl 也核对了权威选择器与提供者的区别。生产 mTLS 拒绝 Viewer、跨 World 和无证书，并拒绝重复或互斥的选择器。日志 `/private/tmp/wf-e82-final-distributed.log`、`/private/tmp/wf-e82-final-auth-race.log`。当前未测权限内超过现行记录上限的后台对账。

```bash
go test -race ./tests/distributed -run '^TestCommittedSpatialTiles(KeepOneEntityAcrossHandoffAndOutage|ReadEffectiveCompactMotion|FailOverToSameStorageProvider)$' -count=2 -timeout=7m -v
go test -race ./management/v1 ./internal/managementhttp ./internal/studio ./cmd/wfctl -run 'TestProtectedManagementUsesTLSRolesScopesAndAudit|TestSpatialTileHandler|TestRealObservationTraffic|TestProductionSpatialTilesRequireDiagnosticsScope' -count=2 -timeout=90s -v
```

## E83 Chromium 实际失焦

- T149 2026-12-08 05:49 CST，正式目录有界面 Chromium 两轮通过。保持 W/A/S/D 方向键时切换实际浏览器标签，确认浏览器产生可信 Window blur；回到地图且未抬键时，真实 Runtime 视口 WebSocket 中心不再变化。Player Control 中重复切换，Runtime 的独立实体读取显示速度回归零，权威端记录接受离开控制命令。默认无界面套件不具备真实标签焦点，启用独立运行入口。实验环境切标签时仍报告文档可见，单独的文档隐藏验收保留。原始 `/private/tmp/wf-e83-headed-observed.log`。

```bash
WF_STUDIO_NATIVE_FOCUS_E2E=1 npm --prefix web/studio run e2e -- tests/live.spec.ts -g 'stops held camera and Runtime movement' --headed --workers=1 --repeat-each=2
```

## E84 分布式权威分布与浏览器来源切换

- T150 2026-12-08 05:48–05:50 CST，正式目录三轮真实双 Worker 竞态检查。East 提供初始空 Space，West 在真实 Ready 修订首次物化，先得到 West=1，再于 Commit 后取得 East=1。停用 East 保留其提交状态，West 再创建独立实体后分布 East=1、West=1 且总数 2。初次测量复用了提前建立的 West 样本，遇到该后台刷新间隔和源 Ready RPC 的竞争。调整实验使空 Space 验证使用独立 East 样本，并保持实际 Ready 时限，三轮通过。
- 正式目录 Chromium 在被观察 Worker 下线和采样提供者切换两种拓扑中通过，等待新样本后仍显示 East 的 1 个真实实体，并独立显示实际提供者。压缩运动回归通过。日志 `/private/tmp/wf-e84-final-race-separated.log`、`/private/tmp/wf-e84-final-e2e-corrected.log`。实际浏览器截图 `/private/tmp/wf-e84-final-browser-corrected/`。

```bash
go test -race ./tests/distributed -run '^TestCommittedSpatialTilesKeepOneEntityAcrossHandoffAndOutage$' -count=3 -timeout=5m -v
make studio-committed-tiles-e2e
```

## E85 真实组合负载

- T151 2026-12-08 05:51–05:54 CST，正式工作区，macOS arm64，单进程 Runtime 和真实 Management、Studio 监听器。相同种子按阶段生成 10,000 实体、1,000 活跃移动实体、详细视口 1,000 实体。四个详细视口消费者、四个全图瓦片消费者、两个持续 AOI 观察者与一条真实 Debug Observer 共用同一个 Runtime。每个阶段实际运行约 3.2 秒，三个独立 JSON 实验和 CSV 第四轮通过。每轮组合阶段完成 64 Tick、48 次视口换代、52 个完整 WebSocket 基线、4 张瓦片快照和 12 个瓦片增量、12 次有效配置更新。每轮详细应用负载分别为 11,777,120、11,777,117、11,777,118 字节，瓦片为 103,802、103,803、103,799 字节。配置观察者和独立验证同时要求真实入退集合变化，基准结束检查无遗留观察者。
- Runtime-only 的 Tick 耗时 P95 中位数 1,463,750 ns，组合阶段 1,382,583 ns；组合阶段调度延迟 P95 中位数 2,043,917 ns。同期 OS 进程 CPU 中位数由 61,831,000 ns 变为 766,398,000 ns。CPU 覆盖同进程 Runtime、Management、Studio 和基准客户端。短窗口 Tick 耗时波动不用于宣称性能改进。WebSocket 窗口边界在同一已知实体群上切换以隔离重新订阅成本，完整导航的浏览器证据见 E72。指标已用 Python 和 jq 两种方式验证。原始报告 `/private/tmp/wf-e85-10000-{1,2,3}.json`、`/private/tmp/wf-e85-10000.csv`，实际竞态 `/private/tmp/wf-e85-final-race.log`。

```bash
go run ./cmd/wfctl benchmark run -studio-stream -combined-observation -entities 10000 -visible 1000 -movers 1000 -consumers 4 -observers 2 -aoi-radius 24 -duration-ms 3200 -interval-ms 250 -seed 1
go test -race ./internal/studio ./scenario/load ./cmd/wfctl -run 'TestLoadBenchmarkCombinesRealObservationWork|TestLoadMeasuresRuntimeDebugObserverConfiguration|TestLoadRejectsExcessResourcesAndHonorsCancellation' -timeout=100s -v
```

## E86 已提交 Authority 图层及档案

- T152 2026-12-08 05:55–05:56 CST，正式目录生产构建、前端测试、录制 Go 竞态通过。独立 Chromium 在真实 East Worker 停机及实际 West 瓦片提供者停机的两套双 Worker 拓扑中，从权威分布列表选择 East，验证真实服务端瓦片、已提交计数 1、画布焦点、独立详情禁用及颜色图层。清除筛选恢复完整 Space。两份浏览器档案分别保留未过滤权威分布及筛选样本。浏览器 Seek 后仍显示 East 1，正式 wfctl 独立通过两个 v3 档案的完整性与连续性校验，各有两份瓦片快照和一次增量。日志 `/private/tmp/wf-e86-final-vitest.log`、`/private/tmp/wf-e86-final-archive-race.log`、`/private/tmp/wf-e86-final-e2e.log`、`/private/tmp/wf-e86-final-archive-cli.log`。录像与截图位于 `/private/tmp/wf-e86-final-browser/`。

```bash
npm --prefix web/studio run test
go test -race ./management/observationarchive
make studio-committed-tiles-e2e
wfctl recordings inspect -file authority-observation.json
```

## E87 Management 区域缩放提示

- T153 2026-12-08 06:00 CST，正式目录真实 Scope 区域测试和 mTLS 权限竞态各两轮。缩放提示 0.001、0.3、0.5、64、10²⁰⁰ 在负轴偏移的真实进程中对应显式层级 0、3、4、8、8。比较实际瓦片和样本修订，有后续页时验证续页。同一接口拒绝零、负值、NaN、Infinity、重复参数和同时选固定层级。另启动独立 worldd 的 1,000,000 × 250,000 负轴大坐标例子，wfctl 两个提示返回层级 3 与 6，两次有界响应分别提供真实全 Space 计数 2。日志 `/private/tmp/wf-e87-final-race.log`，独立 CLI 原始页 `/private/tmp/wf-e87-page.001.json`、`/private/tmp/wf-e87-page.1.json`。

```bash
go test -race ./management/local ./management/v1 ./internal/managementhttp -run 'TestSpatialTileRegion|TestSpatialTileHandler|TestProtectedManagementUsesTLSRolesScopesAndAudit' -count=2 -timeout=75s -v
go run ./cmd/worldd -management-listen 127.0.0.1:18994 -example-large-map
wfctl worlds tiles -runtime http://127.0.0.1:18994 -bounds 1000000000000,-2000000000000,1000001000000,-1999999750000 -tile-limit 4 -zoom .001
```

## E88 多 World、Space 与复用坐标的瓦片隔离

- T154 2026-12-08 06:01 CST，正式目录竞态三轮通过。两个独立真实 Runtime 中共有三个 1,000,000 × 1,000,000 的稀疏 Space。两个 World 共用 Space 名、图层坐标及实体分类。独立象限参考值在三处分别核对，改动其中一处后另外两处真实计数和修订保持一致。Management 拒绝未知 Space、其他 World 和选错实例，实例错误通过原始 HTTP 状态独立确认。原始 `/private/tmp/wf-e88-final-race.log`。

```bash
go test -race ./management/local -run '^TestSpatialTilesKeepIndependentWorldAndSpaceScopes$' -count=3 -timeout=45s -v
```

## 全量引擎回归快照补充

- T155 2026-12-08 05:20–05:59 CST，基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 冻结至 E75 的源快照执行 `make verify GO_TEST_TIMEOUT=35m`，普通、竞态和 `go vet ./...` 全部退出 0。真实分布式包普通 1,115.458 秒，竞态 1,152.821 秒。源快照指针 `/private/tmp/wf-e75-full-regression.path`，命令日志 `/private/tmp/wf-e75-full-regression.log`。后续变更证据由对应专项和下一份冻结回归提供。

## E89 稀疏百万单位世界的真实 AOI 拖动

- T156 2026-12-08 06:04 CST，正式 wfctl `mmo-large-coordinate` 的 13 个真实断言通过，入退、Ghost 和权威迁移等使用标准执行器。Sandbox World 边界 1,000,000 × 1,000,000，世界原点偏移 X=10¹²、Y=−2×10¹²。正式目录 Chromium 两轮通过。从实际全景 6 个实体连续缩放进入详细视口，拖动真实圆形拉柄，将默认半径 12 预览到 1 与 3 之间。通过独立 Management 查询确认预览保留修订 1、真实成员及半径 12。应用后 Runtime 返回修订 2，同一大坐标中心仍精确匹配，实际成员撤出。已目视检查实际画布截图。日志 `/private/tmp/wf-e89-final-browser.log`、`/private/tmp/wf-e89-final-scenario.json`，截图位于 `/private/tmp/wf-e89-final-browser/`。最初测试将拉柄放大到屏幕外，调整镜头后使用真实视口范围定位拉柄。矩形拖动、框选和真实跨 Worker 大坐标另验。

```bash
wfctl scenarios run -id mmo-large-coordinate
npm --prefix web/studio run e2e -- tests/live.spec.ts -g 'preserves a real AOI drag' --workers=1 --repeat-each=2
```

## E90 大坐标矩形 AOI、框选和当前 Studio 回归

- T157 2026-12-08 06:06–06:09 CST，正式目录 Chromium 首轮的大坐标矩形编辑与框选两次通过，加入状态栏点位断言后再次两次通过。百万单位正方形 Sandbox 世界的两个轴分别位于 10¹² 和 −2×10¹² 的偏移处。宽、高和中心偏移的三个真实拉柄将矩形调整至约 6 × 4，锚点偏移约 (−5, +1)。独立请求确认预览仍保持修订 2 的圆形，应用为修订 3 后实际目标进入。框选实际两个实体，Esc 清除，多次测试均能点击命中守卫，坐标状态栏的世界坐标与独立差值一致。目视核对截图中的矩形内外边界、真实成员和坐标。日志 `/private/tmp/wf-e90-browser.log` 和 `/private/tmp/wf-e90-confirmed-browser.log`，截图 `/private/tmp/wf-e90-confirmed-browser/`。
- T158 2026-12-08 06:04–06:08 CST，E89 源范围的正式目录默认 Chromium 共 52 项通过，原生桌面失焦用例按环境开关跳过，其已在 E83 单独通过。35 项 Vitest 通过。日志 `/private/tmp/wf-e89-full-browser.log` 和 `/private/tmp/wf-e89-final-vitest.log`。E90 增补用例另见 T157。

```bash
npm --prefix web/studio run e2e -- tests/live.spec.ts -g 'preserves a real AOI drag' --workers=1 --repeat-each=2
npm --prefix web/studio run e2e -- --workers=1
npm --prefix web/studio test
```

## E92 十万实体世界双浏览器资源实验

- T159 2026-12-08 06:11–06:14 CST，正式构建后独立 Runtime、Studio Server 和两个 Chromium 会话在 100,000 实体、10,000 活跃移动实体条件下执行约 182 秒。实际完成 147 轮聚合、详细、全世界聚合，收到 147 份 WebSocket 详细基线。全景期间两个正式瓦片流，详细流逐轮归零，两个会话离开后服务端两类订阅均为零。对应 Studio 应用层计数分别为 4,429,308 与 154,944 字节。所有同阶段采样 Runtime Goroutine 为 26。Runtime RSS 范围 47,382,528 至 103,350,272 字节。回收后 Chromium JS 堆在初始 7,473,284 与收尾 12,075,104 字节之间增长，离开工作台后回到 921,072 字节。无浏览器脚本错误，Runtime tick 正常推进。候选 90 秒实验完成 71 轮，正式实验增加了缺失详细指标状态及释放后堆大小断言。正式日志 `/private/tmp/wf-e92-final-stability.log`。实际 JSON 由 Playwright 保存。测试命令以默认 180 秒或 60–600 秒范围运行。

```bash
make studio-hierarchical-stability
```

## E93 真实玩家和调试观察器成员对比

- T160 2026-12-08 06:14 CST，正式工作区的 Chromium 两次通过，对现有纯 Debug 对比、真实 Sandbox MMO Player + Debug 对比、源和修订确认及玩家隔离进行验证。使用独立 Management 查询计算期望的交集与差集。进入玩家视角后管理样本和叠加消失，玩家游戏投影仍返回相同成员。35 项 Vitest 通过。正式日志 `/private/tmp/wf-e93-final-browser.log` 和 `/private/tmp/wf-e93-final-vitest.log`，截图 `/private/tmp/wf-e93-final-browser/`。Gateway 与多 Worker 同时对比、玩家同采样坐标以及 Ghost 成本另验。

```bash
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- tests/live.spec.ts -g 'compares real Debug Observers' --workers=1 --repeat-each=2
npm --prefix web/studio test
```

## E94 真实 Gateway 观测正文开销

- T161 2026-12-08 06:14–06:17 CST，候选真实 Gateway 测试竞态两次通过。正式工作区 Management 与 MMO Profile 契约竞态通过，真实双 Worker Gateway 生命周期和跨 Worker mTLS 配置两项通过。原始 Game API HTTP 正文长度与管理样本同一投影首帧及重同步的 `payloadBytes` 一致，重复诊断查询保持不变。正式构建后的 Chromium 两轮独立读取原始 Game API 响应、Studio API 和 Inspector，三者相同。第一次浏览器尝试仅重建 Web，旧 Studio Go 二进制省略新增字段。完整重建后通过。日志 `/private/tmp/wf-e94-final-contract-race.log`、`/private/tmp/wf-e94-final-distributed.log`、`/private/tmp/wf-e94-official-browser.log`，截图 `/private/tmp/wf-e94-official-browser/`。

```bash
go test -race ./management/v1 ./profiles/mmo -short -count=1
go test -race ./tests/distributed -run '^TestGateway(ProducesNativeAuthorizedAOIEvents|ControlsActualCrossWorkerPlayerObserverOverMutualTLS)$' -count=1 -timeout=150s -v
make studio-build
WF_STUDIO_MESH_E2E=1 npm --prefix web/studio run e2e -- tests/mesh.spec.ts -g 'inspects the selected Player Observer' --workers=1 --repeat-each=2
```

## E95 真实多 Worker 玩家观察器并排对比

- T162 2026-12-08 06:18–06:19 CST，正式目录完整构建后 Chromium 两轮通过。启动真实 etcd、Coordinator、Gateway 和东西两个 Runtime Worker。分别加入位于西、东权威 Cell 的两个真实玩家，经各自会话触发游戏观察和两次独立管理查询。选择两份 Gateway 投影后，浏览器列表显示各自的投影 ID、真实正文大小和正好两个共同实体。原来的来源代际、错误 World/Space 范围检查及两玩家独立事件历史仍通过。原始日志 `/private/tmp/wf-e95-final-browser.log`，截图 `/private/tmp/wf-e95-final-browser/`。玩家视角本身保持的权限隔离另见 E93。

```bash
make studio-build
WF_STUDIO_MESH_E2E=1 npm --prefix web/studio run e2e -- tests/mesh.spec.ts -g 'inspects the selected Player Observer' --workers=1 --repeat-each=2
```

## E96 同修订瓦片页的精确实体分类

- T163 2026-12-08 06:23–06:25 CST，正式目录三轮竞态重复测试及相关 Go 包 vet 通过，覆盖真实大坐标 Runtime 生成、已配置零项与未配置类型、实际跨瓦片移动、World/区域双页、计数守恒、诊断权限和 mTLS wfctl。正式 Chromium 两轮使用实际 MMO Sandbox，核对分类总数、采样修订、圆整全视口及切换分类后的真实聚合和录制；保留原有非索引类型的详细查询。正式浏览器日志 `/private/tmp/wf-e96-final-browser.log`，竞态与 vet `/private/tmp/wf-e96-final-race.log`、`/private/tmp/wf-e96-final-vet.log`。首次候选构建使用了 API 响应断言校验浏览器 Response，改为核对真实 HTTP 状态后通过。已提交 Mesh 类型分类和分布式开销单独验收。

```bash
go test -race ./management/local ./cmd/wfctl -run '^Test(SpatialTileKindCountsShareTheReturnedWindowRevision|WfctlPlayerObserverManagementOverMutualTLS)$' -count=3 -timeout=60s -v
go vet ./engine/spatial ./engine/world ./management/v1 ./management/local ./management/worker ./internal/managementhttp ./internal/studio ./cmd/wfctl
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- tests/live.spec.ts -g 'uses Runtime kind indexes' --workers=1 --repeat-each=2
```

## E98 边界 Ghost 回归的读取就绪竞态

- T164 2026-12-08 06:29–06:31 CST。冻结至 E89 的全量 `make verify` 在普通测试的分布式包中退出失败，`TestNativeWorkerOwnsBoundaryGhostBeforeAnyObserver` 在已持有真实 Ghost 后的单次 Management 读返回 Unavailable，并未返回错误数量。冻结源码定向八次复现两次同样失败。Source 检查显示 Boundary hold Gauge 和正式瓦片发布通过独立的就绪、拓扑及 Worker 身份检查。将测试改为等待同 West Worker 实例的首份可读发布，仅重试明确的 Unavailable。任何可读发布包含权威实体或暴露错误身份均立即失败。完整正式用例在真实环境的五次竞态运行全部通过，Gateway、拓扑及 Ghost 生命周期检查保持。原始包失败见 `/private/tmp/wf-e89-full-regression.log`，冻结复现与定向回归见 `/private/tmp/wf-e89-boundary-reproduce.log`、`/private/tmp/wf-e98-final-boundary-race.log`。最新冻结全量日志 `/private/tmp/wf-e98-full-regression.log`。
- GitNexus 当前 MCP 索引未登记 WorldFabric，采用本地源码、调用链和可重复的真实多进程测试定位。

```bash
go test ./tests/distributed -run '^TestNativeWorkerOwnsBoundaryGhostBeforeAnyObserver$' -count=8 -timeout=100s -v
go test -race ./tests/distributed -run '^TestNativeWorkerOwnsBoundaryGhostBeforeAnyObserver$' -count=5 -timeout=120s -v
make verify GO_TEST_TIMEOUT=35m
```

## E97 持久化 Mesh 同修订实体分类

- T165 2026-12-08 06:29–06:34 CST，正式目录真实持久化双 Worker Go 竞态全组两轮通过，正式 CLI 读取同源配置分类。原始 Ready 及 Commit 均只计一次真实对象，实际节点失联仍保留已提交的分类，后来加入未配置类型只增加 other。两种真实节点下线和提供者切换的正式 Chromium 均通过，官方截图保存在 `/private/tmp/wf-e97-final-browser/`。独立压缩运动路径两轮竞态证明分类从旧物理 Base 跨界到新有效位置，同时权威留在 West。首次候选将存储端点强制要求在 Mesh JSON 中，影响使用启动参数的部署。把存储存在性保留在正式 Worker 已提交观察启动检查，重跑通过。日志 `/private/tmp/wf-e97-final-browser.log`、`/private/tmp/wf-e97-final-race.log`、`/private/tmp/wf-e97-final-compact-race.log`。

```bash
make studio-committed-tiles-e2e
go test -race ./tests/distributed -run '^TestCommittedSpatialTiles' -count=2 -timeout=160s -v
go test -race ./tests/distributed -run '^TestCommittedSpatialTilesReadEffectiveCompactMotion$' -count=2 -timeout=90s -v
```

## E99 世界概览的实际集群健康

- T166 2026-12-08 06:35–06:36 CST，正式工作区的完整 Chromium 双 Worker 观察成功。东西均就绪后分别在两次试验停止不同角色的 Worker。世界概览保持同一实体计数和分类，并列显示失联 Worker、其余 Worker 就绪、真实健康采样时间和部分状态。Scope 检查及取消逻辑与 Cluster Explorer 共用。正式日志 `/private/tmp/wf-e99-final-browser.log`、`/private/tmp/wf-e99-final-vitest.log`，35 项前端测试通过。两种故障产生真实截图 `/private/tmp/wf-e99-final-browser/`。候选首次构建的共享 hook 返回值推断过宽，明确类型后复验通过。

```bash
make studio-committed-tiles-e2e
npm --prefix web/studio test
```

## E100 真实 Gateway 投影的边界 Ghost 读取统计

- T167 2026-12-08 06:39–06:42 CST，指定工作区基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，执行 `go test -race ./protocol/mesh ./internal/profilemesh ./management/v1 ./internal/gateway -short -count=1` 和 `go test -race ./tests/distributed -run '^Test(NativeWorkerOwnsBoundaryGhostBeforeAnyObserver|GatewayControlsActualCrossWorkerPlayerObserverOverMutualTLS)$' -count=2 -timeout=135s -v`。均退出 0。真实 West Worker 在玩家观察之前持有 East 的边界副本，随后 Gateway 投影包含 East 实体。两次都报告 1 次有效边界贡献、1 个边界候选及 231 字节 Worker 响应正文。继续验证删除、拓扑隔离、重启、释放和真实跨 Worker mTLS 配置与权限。日志 `/private/tmp/wf-e100-final-boundary.log` 与 `/private/tmp/wf-e100-final-contract.log`。兼容测试涵盖旧节点、有效零副本、非法计数及溢出。
- T168 `make studio-build` 成功。执行 `WF_STUDIO_MESH_E2E=1 npm --prefix web/studio run e2e -- tests/mesh.spec.ts -g 'inspects the selected Player Observer' --workers=1 --repeat-each=2`，真实 Gateway、两个 Worker、Studio 与 Chromium 两次成功。工作台从独立授权 API 显示该投影的 Worker 候选响应正文、可见性过滤前边界候选及已提交游戏响应正文。比较面板按实际投影节点显示各自数据。日志和运行截图在 `/private/tmp/wf-e100-final-browser.log`、`/private/tmp/wf-e100-final-browser/`。候选阶段单测使用的测试上下文 API 超出 Go 1.23 契约，改为显式上下文后通过。
- 一般回归记录 `/private/tmp/wf-e99-studio-regression.log`，正式工作区默认 Chromium 套件通过 52 项，另 1 项 headed 用例由默认套件跳过，原生失焦另见 E83。下一版本的新增观察几何须继续运行相关套件。

## E101 同一真实投影的 AOI 锚点与实际边界

- T169 2026-12-08 06:46–06:49 CST，指定工作区基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，`go test -race ./profiles/mmo -run '^TestPlayerObserverSampleKeepsItsRevisionDuringUpdate$' -count=3 -timeout=45s -v` 和 `go test -race ./tests/distributed -run '^Test(GatewayControlsActualCrossWorkerPlayerObserverOverMutualTLS|NativeWorkerOwnsBoundaryGhostBeforeAnyObserver)$' -count=2 -timeout=125s -v` 均退出 0。核对旧成员修订保留旧几何，授权改动后新修订提供新内外边界，真实 Authority 从 West 迁移至 East 后锚点由 −1 移至 4，Reset 与 Resync 保留已用的新样本。Viewer 仍被拒绝，Ghost 诊断同时通过。日志 `/private/tmp/wf-e101-final-profile-race.log`、`/private/tmp/wf-e101-final-mtls-race.log`。
- T170 正式 `make studio-build` 后执行 `npm --prefix web/studio run e2e -- tests/live.spec.ts -g 'membership markers|compares real Debug Observers|drags and applies the real Player Observer' --workers=1 --repeat-each=2` 和 `WF_STUDIO_MESH_E2E=1 npm --prefix web/studio run e2e -- tests/mesh.spec.ts -g 'inspects the selected Player Observer' --workers=1 --repeat-each=2`。本地真实 MMO 6 项、真实双 Worker Gateway 2 项成功。浏览器核对投影和 Pixi 的同一几何，比较双玩家及混合 Player/Debug 实际区域，以颜色和 A–D 标签分辨。玩家视角清除管理对比；实际游戏成员不受影响。日志 `/private/tmp/wf-e101-final-live.log`、`/private/tmp/wf-e101-final-mesh.log`，真实截图所在目录 `/private/tmp/wf-e101-final-live/`、`/private/tmp/wf-e101-final-mesh/`。

- T171 实际截图复查发现 Mesh 的 AOI 图层在已可绘制时仍显示禁用。按授权 Observer 能力启用同一图层操作后，真实双 Worker Chromium 从 Layers 关闭和恢复两个实际 AOI 覆盖，重复两次退出 0。日志 `/private/tmp/wf-e101-visibility-browser.log`，修正后的截图 `/private/tmp/wf-e101-visibility-browser/`。

## E102 持久化 Mesh 的实体类型区域过滤

- T172 2026-12-08 06:54–06:56 CST，指定工作区基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，运行 `go test -race ./tests/distributed -run '^TestCommittedSpatialTiles(KeepOneEntityAcrossHandoffAndOutage|ReadEffectiveCompactMotion)$' -count=2 -timeout=165s -v` 退出 0。验证区域定位在真实 Ready 阶段返回原位置，实际权威迁移完成后返回新位置，再加入其他类型并停止源节点仍保持过滤总数 1。未出现的预配置分类返回精确 0。未预配置类型返回 Unsupported。正式 CLI、地域分页及同一存储谱系通过，压缩运动在不改变物理基底与权威节点时更新所选类型的瓦片。日志 `/private/tmp/wf-e102-final-race.log`。
- T173 `make studio-build` 后执行 `WF_STUDIO_COMMITTED_TILES_E2E=1 go test -count=1 -timeout=4m ./tests/distributed -run '^TestCommittedSpatialTiles' -v`，三个真实测试通过。两个分别停止权威 Worker 和材料提供者的 Chromium 试验验证预配置空类别、恢复无筛选、故障后实际有数据的分类、来源切换及该分类的录制回放。候选测试发现客户端聚合流仍限定单进程分类，补齐版本验证。分类切换后的折叠面板在测试中重新打开。正式日志及截图 `/private/tmp/wf-e102-final-browser.log` 和 `/private/tmp/wf-e102-final-browser/`。

## E103 地图标注真实覆盖及过期范围

- T174 同一工作区 `npm --prefix web/studio run e2e -- tests/live.spec.ts -g 'keeps the last real tile frame visible' --workers=1 --repeat-each=2` 两次成功。浏览器只延迟真实 Runtime 请求和帧，验证聚合切换及详细频道切换时用单斜线保留此前样本。五秒保留期限到期后收回旧范围和旧计数；恢复实时样本时撤掉过期标记。日志 `/private/tmp/wf-e103-final-live.log`，已复查截图 `/private/tmp/wf-e103-final-live/`。
- T175 `WF_STUDIO_EPHEMERAL_MESH=1 go test -count=1 -timeout=4m ./tests/distributed -run '^TestMeshProcessesRecoverAfterWorkerRestart$' -v` 退出 0。真实固定归属集群先返回两个逻辑实体，实际 East Worker 失联后仅 West 运回一个逻辑实体。地图仅在本次瓦片与 East 归属区的交集画交叉线，分别标识缺失与过期，真实 Worker 重启走已有实例隔离。日志 `/private/tmp/wf-e103-final-ephemeral.log`，已复查实际截图 `/private/tmp/wf-e103-final-ephemeral/mesh-partial-coverage.png`。
- T176 当前正式工作区 `make studio-test` 通过架构依赖、Management、空间引擎、Scenario 和 Studio 集成测试以及 35 项前端测试。日志 `/private/tmp/wf-e102-e103-final-studio-test.log`。完整冻结 E98 源码普通测试通过，实际分布式包 1,158.782 秒；同组竞态与 Vet 尚在运行。

## E104 回放实际观察成员及部分瓦片覆盖

- T177 2026-12-08 07:01–07:03 CST，指定工作区基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，执行 `make studio-build` 和 `npm --prefix web/studio run e2e -- tests/live.spec.ts -g 'records scoped Runtime Observer|records a real Debug Observer rectangle' --workers=1 --repeat-each=2`。四项真实 Sandbox Chromium 测试通过。Player 录制保存使用同一投影的锚点、修订与成员，修订 2 的实际成员只有玩家。Seek 回旧帧恢复原成员与地图标记。Debug 变更矩形后与正式 Runtime 查询核对实际成员及地图标记。日志和截图 `/private/tmp/wf-e104-final-live.log`、`/private/tmp/wf-e104-final-live/`。
- T178 正式 `WF_STUDIO_EPHEMERAL_MESH=1 go test -count=1 -timeout=4m ./tests/distributed -run '^TestMeshProcessesRecoverAfterWorkerRestart$' -v` 退出 0。对真实固定归属世界先记录完整瓦片，再实际停止 East Worker，后续收到部分覆盖。浏览器 Seek 前后分别显示完整和部分覆盖，旧档案选中时只有 East 缺失区绘制交叉线。日志和截图 `/private/tmp/wf-e104-final-ephemeral.log`、`/private/tmp/wf-e104-final-ephemeral/`。
- T179 使用正式 `go run ./cmd/wfctl recordings inspect -file <artifact>` 独立通过四份 Observer 档案及一份 Mesh 档案。Mesh 档案 1 个瓦片快照及 3 个增量，玩家档案各 9 个校验过的成员样本，Debug 档案各 3 个。真实 JSON 输出 `/private/tmp/wf-e104-final-archives.jsonl`。专项兼容测试明确拒绝重复、非递增、非十进制规范、溢出以及禁用 Observer 非空的成员数据。旧档案仍能读取。

## E105 真实观察写入限流及持久化类型权限

- T180 2026-12-08 07:04–07:05 CST，指定工作区基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，执行 `go test -race ./internal/studio -run '^TestSandboxObserverWritesShareBoundedAdmission$' -count=3 -timeout=30s -v` 退出 0。真实 MMO Sandbox 通过 HTTP 接受一次 Debug 创建与 11 次玩家配置。同一秒后续 Player 更新和 Debug 移除均返回 429，直接读取实际 Runtime 核对玩家修订、生效半径、调试游标均保持。窗口恢复后两个实际操作成功。日志 `/private/tmp/wf-e105-final-limits.log`。
- T181 `go test -race ./tests/distributed -run '^TestProductionCommittedKindTilesRequireScopedDiagnostics$' -count=2 -timeout=100s -v` 退出 0。真实持久化 Worker 的生产 mTLS Management 只向授权 World 的 Developer 暴露类型查询及索引策略。Viewer 和其他 World 的 Developer 的同一查询与流接入均被拒绝。日志 `/private/tmp/wf-e105-final-tls.log`。
- 另对本机有界面 Chromium 的独立文档可见性复验。使用同一窗口内两个真实页，禁用焦点模拟并移除后台限制启动参数，实测收到可信 `blur` 和 `focus`，`document.visibilityState` 仍为 visible。日志 `/private/tmp/wf-e105-visibility-capability.log`。当前 macOS Chromium 路径无法提供独立 `visibilitychange` 证据；该要求继续 Pending。

## E106 实际授权玩家投影的边界 Ghost 成员

- T182 2026-12-08 指定工作区基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，`go test -race ./protocol/mesh ./internal/profilemesh ./internal/gateway ./management/v1 -short -timeout=55s -count=1` 和 `go test -race ./tests/distributed -run '^Test(NativeWorkerOwnsBoundaryGhostBeforeAnyObserver|GatewayControlsActualCrossWorkerPlayerObserverOverMutualTLS)$' -count=2 -timeout=145s -v` 均退出 0。真实双 Worker 中相同边界副本是进入范围内玩家的实际成员，也是另一个玩家进入范围之外的候选。后一投影保留实际候选数 1，但授权成员归因为空。日志 `/private/tmp/wf-e106-final-contract.log`、`/private/tmp/wf-e106-final-boundary.log`。
- T183 `make studio-build` 后运行 `WF_STUDIO_BOUNDARY_ATTRIBUTION_BROWSER=1 go test ./tests/distributed -run '^TestNativeWorkerOwnsBoundaryGhostBeforeAnyObserver$' -count=2 -timeout=105s -v`。每轮独立创建真实 etcd、两个 Worker、Gateway 和 Studio。两轮 Chromium 都读到 1 名实际成员，其 ID 与真游戏投影一致，地图实际画出方框，Ghost 图层可关闭并恢复。日志 `/private/tmp/wf-e106-final-isolated.log`，实际截图 `/private/tmp/wf-e106-final-isolated/`。开发中固定端口夹具的多轮测试共享实体，且允许真实缓存回源。新增覆盖移入独立部署，每轮使用已经独立验证的同一实际 Gateway 投影。
- T184 冻结 E98 源码的 `make verify GO_TEST_TIMEOUT=35m` 完成。普通及竞态分布式包分别耗时 1158.782 秒、1141.854 秒，最后执行 Go Vet。完整输出 `/private/tmp/wf-e98-full-regression.log`，冻结路径记录 `/private/tmp/wf-e98-full-regression.path`。此轮范围截至 E98。

## E107 固定 Tick 的实际速度调度密度

- T185 2026-12-08 指定工作区基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，运行 `go test -race ./engine/world ./management/local ./management/v1 ./cmd/wfctl -run 'Test(SpatialMoverTiles|WfctlPlayerObserverManagementOverMutualTLS|SpatialTile)' -count=2 -timeout=70s -v`。正式 Runtime 先验证确有边界 Ghost，再以真实 Tick 跨 Cell，区域计数始终只有一个逻辑移动实体。动态速度发生启停、重新设速和删除，核对瓦片位置、总量及修订。正式 NDJSON 观察实际启停产生两个增量，区域查询随同生效。生产 mTLS Viewer 的能力元数据、有限读取和流均被拒绝，授权 CLI 读到确切一项，未启用的 Space 返回 Unsupported。日志 `/private/tmp/wf-e107-final-race.log`。录制解析全包竞态 `go test -race ./management/observationarchive -count=1 -timeout=35s` 退出 0，日志 `/private/tmp/wf-e107-final-archives.log`。
- T186 `make studio-build` 后运行 `npm --prefix web/studio run e2e -- tests/live.spec.ts -g '(shows density from the real fixed-tick mover index|uses Runtime kind indexes across aggregate scopes and recordings|switches between Runtime spatial tiles and real detailed observation)' --workers=1 --repeat-each=2`。六项 Chromium 实例全部通过。真实 MMO 在按下移动键时速度变为非零，Runtime 和地图均报告 1 个已调度移动实体，松开后为 0，退出筛选恢复 6 个世界逻辑实体。原类型录制与 LOD 流换代复验通过。候选第一次用例等待尚未启用的 Auto LOD 入口，修正为先从实际 UI 启用该模式。日志 `/private/tmp/wf-e107-final-live.log`、截图 `/private/tmp/wf-e107-final-live/`。
- T187 修改前在共享 Apple M4 上运行 `go test ./engine/world -run '^$' -bench '^BenchmarkTick1024Movers(WithSpatialTiles|WithSpatialKindTiles)?$' -benchmem -benchtime=450ms -count=5`。修改后加入 `WithSpatialMoverAndKindTiles`，同一二进制运行五次 550 ms 对照。日志 `/private/tmp/wf-e107-baseline.log`、`/private/tmp/wf-e107-candidate-bench.log`。范围及统计见 [性能预算](performance-budget.md#e107-固定-tick-移动实体瓦片)。

## E108 聚合覆盖、计数精度和新鲜度

- T188 2026-12-08 指定工作区基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，`make studio-build` 成功。执行 `npm --prefix web/studio run e2e -- tests/live.spec.ts -g 'keeps the last real tile frame visible' --workers=1 --repeat-each=2` 两次通过。检查真实 Runtime 的一次原子样本、两实体根计数、返回瓦片小计及采样时间。实际请求延迟后显示旧样本标记，缩小瓦片窗后取回当前样本，再验证有界留存清除。日志和截图 `/private/tmp/wf-e108-final-live.log`、`/private/tmp/wf-e108-final-live/`。
- T189 `WF_STUDIO_COMMITTED_TILES_E2E=1 go test ./tests/distributed -run '^TestCommittedSpatialTiles' -count=1 -timeout=4m -v` 通过三项。两次 Chromium 分别停止真实权威 Worker 与瓦片提供者，查看同一持久化修订定义下的精确计数、完整来源及独立的不完整节点健康。真实来源切换后继续显示同一存储谱系内实际数据。日志和截图 `/private/tmp/wf-e108-final-committed.log`、`/private/tmp/wf-e108-final-committed/`。
- T190 `WF_STUDIO_EPHEMERAL_MESH=1 go test ./tests/distributed -run '^TestMeshProcessesRecoverAfterWorkerRestart$' -count=1 -timeout=4m -v` 通过。真实固定归属 Worker 退出后 Chromium 以独立来源样本标记缺失 East，显示已知 Space 总数 1、瓦片小计 1 和缺失区域。确认后续真实 Worker 恢复及历史 Seek 保留部分覆盖。日志 `/private/tmp/wf-e108-final-ephemeral.log`。

## E109 真实 Worker 已持有边界区域的 Ghost 密度

- T191 2026-12-08 指定工作区基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，执行 `make studio-build` 及 `WF_STUDIO_BOUNDARY_ATTRIBUTION_BROWSER=1 go test ./tests/distributed -run '^TestNativeWorkerOwnsBoundaryGhostBeforeAnyObserver$' -count=2 -timeout=110s -v`。两轮独立 etcd、真实双 Worker、Gateway、Studio 和 Chromium 成功。West 的真实 East 边带计数为 1，同一 Worker 的逻辑瓦片计数为 0。实体离开副本范围后，边带接受真实零。浏览器开启 Ghost density 之后显示两个 Worker 的边带，关闭后移除地图覆盖。开发截图确认图例重叠，恢复地图图例定位并把密度移至左下独立位置后，正式截图核对两种图例均可读。日志 `/private/tmp/wf-e109-final-browser.log`，截图 `/private/tmp/wf-e109-final-browser/`。
- T192 `go test -race ./tests/distributed -run '^TestProductionCommittedKindTilesRequireScopedDiagnostics$' -count=2 -timeout=100s -v` 退出 0。授权生产 Developer 可通过 mTLS 读取真实边带计数。Viewer 和其他 World 的 Developer 均被拒绝。供应 East 实际停止后，West 的已知边带保持界址，计数缺省且来源标为部分样本。另执行 `go test -race ./management/v1 ./management/worker ./internal/studio ./internal/managementhttp ./internal/meshreplica -short -count=1 -timeout=60s` 退出 0。正式日志 `/private/tmp/wf-e109-final-security.log`、`/private/tmp/wf-e109-final-contract.log`。

## E110 真实 Worker 边界复制流量

- T193 2026-12-08 指定工作区基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，运行 `go test -race ./tests/distributed -run '^TestNativeWorkerOwnsBoundaryGhostBeforeAnyObserver$' -count=2 -timeout=95s -v`。两轮真实双 Worker 持久化环境通过。供应端独立写入拦截器与接收端指标均确认两条实际成功解码的响应正文共 347 字节。Management、Studio 和协议相关契约另通过。日志 `/private/tmp/wf-e110-final-bytes.log` 和 `/private/tmp/wf-e110-final-contract.log`。
- T194 `WF_STUDIO_BOUNDARY_PAYLOAD_BROWSER=1 go test ./tests/distributed -run '^TestNativeWorkerOwnsBoundaryGhostBeforeAnyObserver$' -count=3 -timeout=145s -v` 退出 0。真实 Chromium 三轮显示两个实际 Worker，并在有采集间隔后展示边界复制每秒速率。日志 `/private/tmp/wf-e110-independent-browser.log`，截图 `/private/tmp/wf-e110-independent-browser/`。首次组合测试的另一轮遇到 West 边带不可用，后续将独立的复制正文和边带展示检查各自运行。正文统计范围是 Worker 后台持有副本的成功响应，玩家投影、候选查询及 HTTP/TLS 传输开销各有独立语义。

## E111 真正的跨 Worker Debug Observer Runtime

- T195 2026-12-08 在同一工作区运行 `go test -race ./engine/world ./engine/profile ./tests/distributed -run 'Test(MeshRuntimeDebugProjectionAcrossActualWorkers|DebugObserver)' -count=2 -timeout=125s -v` 退出 0。本地 Debug Observer 回归与两轮实际持久化双 Worker 均通过。独立诊断过滤排除一实体，留存观察者与新观察者在同一迟滞边界得到不同的真实成员，扩大矩形产生实际 Enter，过期修订被拒绝。观察目标从 West 迁移至 East 并增加 Epoch 后，显式 Resync 通过真实跨节点读取重建成员。禁用、恢复默认和关闭也得到验证。日志 `/private/tmp/wf-e111-final-go.log`。本证据验证 Runtime 基础，Management 开放、Studio 编辑和场景执行仍需后续验收。

## E112 跨 Worker Debug Observer Management 和 wfctl

- T196 2026-12-08 指定工作区基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`。执行 `go test -race ./management/internal/debugobs ./tests/distributed -run 'Test(ExpiredLeaseReadAndComparisonWaitAreBounded|GatewayControlsActualCrossWorkerDebugObserversOverMutualTLS|GatewayControlsActualCrossWorkerPlayerObserverOverMutualTLS)' -count=2 -timeout=160s -v` 退出 0。每轮启动独立 etcd、两个真实 Worker 及 mTLS Gateway。Developer 可比较真实保留样本，缺少独立写权限、Viewer、其他 World 和错误实例被拒绝。Operator 创建的五分钟租约可幂等重试，超限区域被拒绝。wfctl 应用矩形并收到 East 成员的真实 Enter，旧修订被拒绝，比较结果取到真实交集。锚点迁移后 Resync 保持修订并跟随实际新位置。关闭后无法读取且可找到认证审计日志。单独读取游戏会话确认 Player Profile 生效配置及修订未改变。重跑已有双 Worker Player Observer 测试，并验证过期租约无法读取及排队取消。日志 `/private/tmp/wf-e112-final-transport.log`。专项此处验收直连 API 与 CLI。浏览器接入、原生 Mesh Debug 事件和更长租约稳定性分别验收。

## E113 真实 Studio mTLS 跨 Worker Debug Observer 检查和比较

- T197 2026-12-08 指定工作区基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`。`make studio-build` 成功。`WF_STUDIO_MESH_DEBUG_BROWSER=1 go test ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -count=2 -timeout=150s -v` 退出 0。两轮实际持久化双 Worker 的 Production Studio mTLS Chromium 验证，诊断身份选择 Gateway 的真实保留样本，检查矩形生效修订并比较两个样本的真实交集。截图确认矩形、圆形、颜色、字母及成员面板。错实例和错 Space 被拒绝，Viewer 无面板且直接读取失败。Developer 也不能用浏览器端点关闭租约，原租约仍可读取。首次开发复跑超时的原因是测试定位器使用了不存在的按钮标签，已修正。日志 `/private/tmp/wf-e113-final-browser.log`，截图 `/private/tmp/wf-e113-final-browser/`。

- T198 目标仓库 `make studio-test` 退出 0，包含架构依赖检查、Go 空间索引、Management、Scenario、Studio 合约以及 35 项前端测试。执行 `npm --prefix web/studio run e2e -- tests/live.spec.ts -g 'Debug Observer|AOI gizmo|compares actual' --workers=1`，七项真实 Sandbox Chromium 测试全部通过。日志 `/private/tmp/wf-e113-final-studio-test.log`、`/private/tmp/wf-e113-local-regression.log`。

## E114 跨 Worker Debug Observer 原生生命周期及 Trace

- T199 2026-12-08 指定工作区执行 `go test -race ./tests/distributed -run 'Test(GatewayControlsActualCrossWorkerDebugObserversOverMutualTLS|GatewayControlsActualCrossWorkerPlayerObserverOverMutualTLS|MeshRuntimeDebugProjectionAcrossActualWorkers)' -count=2 -timeout=160s -v` 退出 0。两轮实际双 Worker 的 Debug 权威迁移、矩形、失效修订、真实成员进入、重同步及关闭通过。调试配置提交事件带实际的新旧配置及修订。配置与东侧真实 Enter 具有同一 Trace 与 Span，正式 Trace API 返回该 Gateway Span。关闭事件可从先前游标续读。Viewer 读取受保护事件失败，不带观察者作用域的原生日志没有泄漏 Mesh Debug 成员。旧的 Player Observer 事件回归两轮通过。日志 `/private/tmp/wf-e114-final-events.log`。首次候选构建的独立日志代际违反了固定 128 位契约，随后用进程身份派生独立的 128 位代际。

## 冻结 E106 全量回归

- T200 冻结至 E106 的源码执行 `make verify GO_TEST_TIMEOUT=35m`，普通及竞态分布式包分别耗时 1125.906 秒和 1118.388 秒，最终执行 Go Vet，退出 0。原始日志 `/private/tmp/wf-e106-full-regression.log`，冻结路径记录于 `/private/tmp/wf-e106-full-regression.path`。后续改动使用各专项的真实测试证据。

## E115 Browser 从 Mesh Debug Observer 到原生事件及 Trace

- T201 2026-12-08 指定工作区 `make studio-build` 成功。两轮执行 `WF_STUDIO_MESH_DEBUG_BROWSER=1 go test ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -count=2 -timeout=150s -v`，退出 0。真实 mTLS Chromium 从保留的 Debug 样本跳转到原生配置事件，检查新旧 AOI，打开同一实际操作的 Gateway Trace，显示采样根 Span 及实际 HTTP 子 Span。独立 Management 以真实 CorrelationID 过滤，读取同一操作的远端 Enter。错代际、错 Space、Viewer 和越权写入仍被拒绝。首次开发 UI 调用使用了错误的事件行可访问角色，修正为实际时间线折叠条后通过。原始输出 `/private/tmp/wf-e115-final-browser.log`，各轮截图 `/private/tmp/wf-e115-final-browser/`。

- T202 执行 `make studio-e2e` 完成默认 Chromium 套件，退出 0。54 项中 53 项通过，原生标签页可见性测试 1 项按独立专项条件跳过，仍待验证独立 `visibilitychange`。见 `/private/tmp/wf-e115-final-studio-e2e.log`。

## E116 真实全 World 的多 Space 计数

- T203 2026-12-08 指定工作区执行 `go test -race ./tests/integration -run 'Test(ActualWorldPopulationAcrossSpaces|WorldPopulationReportsMissingSpaceAndRecoversAfterActualTick)' -count=4 -timeout=110s -v` 退出 0。四轮真实双 Space Runtime 与生产 mTLS 验证各 Space 独立基础状态、未索引 Space 计数以及真实实体新增后总量变化。真实东侧 Tile 根独立核对 600。Viewer、其他 World 或旧实例均被拒绝。实际 Step 占据指定 Space 的写锁时，服务端保留可用 Space 的计数和缺失 Space，释放后完整恢复。日志 `/private/tmp/wf-e116-final-integration.log`。
- T204 `make studio-build`；`WF_STUDIO_WORLD_POPULATION_BROWSER=1 go test ./tests/integration -run '^TestActualWorldPopulationAcrossSpaces$' -count=2 -timeout=130s -v`。两轮都通过。真实 mTLS Chromium 在只加载 512 个细节对象的地图中显示整个 World 的 1007 个逻辑实体。East 600、West 407，点击 West 打开实际 Space，重读总值一致。wfctl 在 Chromium 之前独立验证正式 Management 全 World 总量。日志 `/private/tmp/wf-e116-final-browser.log`，截图 `/private/tmp/wf-e116-final-browser/`。
- T205 `go test ./management/local -run '^$' -bench '^BenchmarkWorldPopulationAcrossSpaces$' -benchmem -benchtime=550ms -count=5` 退出 0。真实双 Space，逐次断言总量。Apple M4 上 1 千、1 万、10 万实体读取中位数分别为 785.6、727.5、917.8 ns/op，每次 1040 B、14 次分配。中位数由 Python 和 awk 排序独立复算。仅含进程内 Management 适配器计数，无 HTTP、浏览器及活跃移动负载。日志 `/private/tmp/wf-e116-final-scale.log`。

## E117 Mesh Debug Observer 的 Observation Replay

- T206 2026-12-08 指定工作区 `make studio-build`；`WF_STUDIO_MESH_DEBUG_BROWSER=1 go test -race ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -count=2 -timeout=160s -v`。两轮通过。实际 mTLS Chromium 读取经授权的独立 Gateway，录制真实调试游标的矩形、生效修订、实际成员、原生配置事件和 Trace 引用。页面展示录制来源并可重新导入。每轮用 wfctl 独立解析真实下载文件，核对来源作用域、成员样本、原生事件和 Trace 引用。另在真实档案中替换配置事件的 Gateway 实例并重新计算 SHA-256，浏览器与 wfctl 均拒绝作用域混用。日志 `/private/tmp/wf-e117-final-browser.log`，浏览器截图与档案 `/private/tmp/wf-e117-final-browser/`。本样本为固定实际成员基线，跨源切换时不会继承之前来源。

- T207 `go test -race ./management/observationarchive ./management/v1 ./internal/studio -short` 全部退出 0。正式 Chromium 定向执行现有 Sandbox 的 `records a real Debug Observer rectangle and its historical area`，实际创建、改变真实矩形、导出及历史区域测试退出 0。日志 `/private/tmp/wf-e117-final-contract.log` 与 `/private/tmp/wf-e117-final-recording-regression.log`。Player 及空间录制此前在冻结 E115 默认套件回归通过，E117 独立复验另行记录。

## E118 真实 Gateway 调试观察者指标

- T208 2026-12-08 指定工作区执行 `WF_STUDIO_MESH_DEBUG_BROWSER=1 go test -race ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -count=2 -timeout=140s -v`。两轮 Management 与真实 Chromium 均通过。正式 Management 测到活跃租约 0→2→1；同一 Gateway 对真实修改计 1 次，超限与旧修订共 2 次。授权被拒的调用未进入 Runtime 计数。开发者 Profiler 显示真实 Gateway 的 2、1、2，来源及单位和类型独立核对。Viewer 无法读取同一 Gateway 指标；Studio 按现有认证能力为 Viewer 隐藏 Profiler。日志 `/private/tmp/wf-e118-final-metrics.log`，截图 `/private/tmp/wf-e118-final-metrics/`。
- 初始候选浏览器找不到实际 Profiler 按钮，调整为读取完整可访问名称。随后候选发现目标生产诊断只向主 Worker 取样。加入可信 Gateway 的定向诊断合并并按进程身份校验后，候选及目标测试通过。两个失败单独保留 `/private/tmp/wf-e118-candidate-browser.log` 与 `/private/tmp/wf-e118-candidate-retake.log`。

## E119 活动空间瓦片指标

- T209 2026-12-08 指定工作区执行 `WF_STUDIO_COMMITTED_TILES_E2E=1 go test -race ./tests/distributed -run '^TestCommittedSpatialTilesKeepOneEntityAcrossHandoffAndOutage$' -count=2 -timeout=150s -v`。实际双 Worker、etcd、真实 Chromium 各两轮通过。空持久化样本得到 0，深度 4 的单个实体占用根节点及四层共 5 个格。实际权威由 West 迁移到 East 后，两个 Worker 的发布活跃瓦片读数交换，持久化采样仍为 5。Profiler 展示实际所有者发布和另一个实际进程的持久化采样，含独立进程作用域和来源，原有故障、覆盖、分类及回放继续通过。日志 `/private/tmp/wf-e119-final-tile-browser.log`，截图 `/private/tmp/wf-e119-final-tile-browser/`。
- T210 `WF_SPATIAL_TILE_MILLION=1 go test -race ./management/local -run 'TestSpatialTilesCover(LargeOffsetWorld|HundredThousandEntityWorld)$' -count=2 -timeout=115s -v` 退出 0。使用生成坐标按各层独立计算唯一 Tile 坐标，核对大偏移地图的 1 千和 10 万真实实体的整个空间占用。用于本验收的 Worker 指标另以权威迁移和正式指标读数相互验证。日志 `/private/tmp/wf-e119-final-local-tiles.log`。精确总量和活动格是独立指标。

## E120 真实可执行的 Debug AOI 项目场景与导出

- T211 2026-12-08 指定工作区执行 `go test -race ./scenario/standard ./cmd/wfctl -run 'TestProjectCatalog|TestWfctl.*Observer' -count=2 -v -timeout=100s` 退出 0。隔离的真实 MMO Sandbox 以 actor 为锚创建观察者，必须报告成员 1→2→1 并提供 Runtime 修订。故意要求实际不存在的成员时用例失败且 Sandbox 仍清理。非法尺寸、无效别名和非规范成员输入在解析时拒绝。既有 mTLS Player 与 Debug CLI 操作继续通过。日志 `/private/tmp/wf-e120-final-go.log`。
- T212 `make studio-build`；`npm --prefix web/studio run e2e -- tests/live.spec.ts --workers=1 --repeat-each=2 -g 'exports an accepted Debug AOI scenario|records and replays real spatial|records scoped Runtime Observer|records a real Debug Observer|finds multiple real Debug Observers'`。真实 Chromium 10 项通过。两轮实际把观察者从圆改为矩形，仅在生效后下载 JSON。wfctl 用下载的同一文件新建实际 Runtime，并输出真实修订、断言和清理 JUnit。Studio Test Lab 同时执行预加载项目的配置和成员测试。三项既有录制也各复验两轮。日志 `/private/tmp/wf-e120-final-browser.log`，下载、JUnit 与截图 `/private/tmp/wf-e120-final-browser/`。

## E121 AOI 导出命令与实际焦点复验

- T213 2026-12-08 指定工作区 `make studio-build`；`npm --prefix web/studio run e2e -- tests/live.spec.ts --workers=1 --repeat-each=2 -g 'exports an accepted Debug AOI scenario|configures.*Player|command palette|edits a real sandbox Debug Observer'`。两轮共四项通过。实际独立的 Inspector 和 Command Palette 共用 Action；浏览器通过命令查找导出，wfctl 复现下载内容。编辑草稿不可导出，原有 Sandbox Gizmo、配置、恢复和删除通过。日志 `/private/tmp/wf-e121-final-browser.log`。
- T214 `WF_STUDIO_NATIVE_FOCUS_E2E=1 npm --prefix web/studio run e2e -- tests/live.spec.ts --headed --workers=1 -g 'stops held camera and Runtime movement when Chromium switches tabs'` 退出 0。真实 Chromium 标签切换后，在没有 keyup 时已停止 World Explorer 平移和真实游戏实体的速度。独立的原生文档可见事件仍未获得证据。单独最小化自建 Chromium 窗口时，CDP 读回窗口状态确已 minimized，但该文档保持 visible。日志 `/private/tmp/wf-e121-final-native-focus.log` 和 `/private/tmp/wf-e121-trusted-visibility.log`。
- T215 冻结 E119 工作目录 `make studio-test` 退出 0，Go 套件和 35 项 Vitest 通过。原始日志 `/private/tmp/wf-e119-final-studio-test.log`。

## E122 千万实体全 Space 专项入口和实际实验

- T216 指定工作区 `go test -race ./scenario/load ./cmd/wfctl -run 'TestTenMillionFixture|TestLoadRejectsExcessResourcesAndHonorsCancellation' -count=3 -v` 退出 0。三轮验证普通配置拒绝、远程 JSON 无法表达 opt-in、仅静态分层夹具可用、禁用普通多阶段运行，以及提前取消退出 130。日志 `/private/tmp/wf-e122-final-guards.log`。
- T217 同一 Mac 的候选源码以既有入口运行十万和百万实体实际 Chromium。全图覆盖相同，固定 256 Tile。两组都按生成坐标逐格验证。十万和百万首个 NDJSON 聚合负载分别为 27296 与 27458 字节，独立 JSON 响应为 27207 与 27369 字节。十万还通过高密度时保持聚合以及缩放后启用详细观测。日志 `/private/tmp/wf-e122-candidate-100k.log` 与 `/private/tmp/wf-e122-candidate-million.log`。
- T218 2026-12-08 指定工作区 `make studio-ten-million-world-benchmark` 退出 0。实际 WorldFabric 固定 Tick 本地 Runtime 注册 10000000 个静态实体。Studio 从正式引擎接口获得同一完整 Space 的 256 个 LOD 4 瓦片；浏览器独立计算每格并核对合计，详细 WebSocket 为零。正式范围 1024000 × 512000 世界单位。NDJSON 首帧 27620 字节，独立 JSON 正文 27531 字节。进程树采样 RSS 峰值 4873519104 B，实际共 36.659 秒。峰值用 Python 与 awk 独立复算。三个较低规模专用或长时条件用例按配置跳过。日志 `/private/tmp/wf-e122-final-ten-million.log`，报告 `/private/tmp/wf-e122-final-ten-million-browser.json`、资源 `/private/tmp/wf-e122-final-ten-million.samples.jsonl`、截图 `/private/tmp/wf-e122-final-ten-million-browser.png`。静态本地全图验证，不涉及千万级连接玩家、跨 Worker 或实时详情。

## E123 实时观察、回放和独立 Runtime 执行

- T219 2026-12-08 指定工作区 `npm --prefix web/studio run e2e -- tests/live.spec.ts --workers=1 --repeat-each=2 -g 're-executes an actual fixed-Tick simulation|records and replays real spatial|drags and applies the real Player Observer'`。6 项通过，退出 0。实际 Chromium 切换观测回放和独立固定 Tick 执行，观察真实权威变化和计时器到期，故意改变输入后定位首次差异。使用独立实际 Manager 读回当前玩家配置，两次真实验证前后数据相同。记录到的写请求只限隔离模拟入口。连接远端的只读 Studio 对该入口明确返回 501 与 `unsupported`。日志 `/private/tmp/wf-e123-final-browser.log`。

## E124 Studio 瓦片查询耗时

- T220 指定工作区 `go test -race ./internal/studio -run 'Test(ActualSpatialQueryLatency|RealObservationTraffic|ProductionSpatialTiles)' -count=3 -timeout=70s -v`，三轮退出 0。各轮从真实 Runtime 完成两次聚合请求，按实际记录直方图累加和独立响应数核对。跨实例、非法页及 Viewer 路由受限，不计入成功样本。现有实时 WebSocket、NDJSON 和取消指标回归通过。日志 `/private/tmp/wf-e124-final-go.log`。
- T221 `npm --prefix web/studio run e2e -- tests/live.spec.ts --workers=1 --repeat-each=2 -g 'shows measured tile query latency|re-executes an actual fixed-Tick simulation'`，四项真实 Chromium 测试通过。浏览器通过正式诊断读取原始直方图，标签、采样数和区间独立核对相同。聚合耗时由 Studio 服务端度量，涵盖来源解析及 JSON 写入；观测网络和浏览器呈现另有指标。日志 `/private/tmp/wf-e124-final-browser.log`。

## E125 Debug Observer 成员协调耗时

- T222 2026-12-08 指定工作区 `make studio-build`；`WF_STUDIO_MESH_DEBUG_BROWSER=1 go test -race ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -count=2 -timeout=150s -v` 退出 0。两轮真实 Gateway 跨 Worker 选择及提交矩形，实际产生东侧进入。wfctl 原始诊断耗时大于零且不超过完整采样，真实 Chromium Inspector 同样读取协调耗时。日志 `/private/tmp/wf-e125-final-browser.log`。
- T223 `npm --prefix web/studio run e2e -- tests/live.spec.ts --workers=1 --repeat-each=2 -g 'exports an accepted Debug AOI scenario|compares real Debug Observers'`。4 项通过。真实本地 Debug Observer 修改和显示协调时间，保持双方样本对比、导出及玩家隔离。日志 `/private/tmp/wf-e125-final-sandbox.log`。

## E126 周期采样、清理与分布式成员

- T224 冻结 E115 工作区执行 `make verify GO_TEST_TIMEOUT=35m` 全程退出 0。普通及竞态分布式包分别耗时 1124.845 秒和 1145.765 秒，Go Vet 退出 0。原始记录 `/private/tmp/wf-e115-full-regression.log`、`/private/tmp/wf-e115-full-regression.status`。
- T225 指定工作区 `go test -race ./management/internal/debugobs ./management/local ./management/v1 ./engine/world ./scenario/standard ./internal/managementhttp -short -count=3` 退出 0。真实 World 游标验证周期槽、手动槽独立、修订冲突优先、停用归还容量、确有后续采样且租约到期回收。日志 `/private/tmp/wf-e126-final-contract.log`。
- T226 指定工作区运行 `WF_STUDIO_MESH_DEBUG_BROWSER=1 go test -race ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -count=2 -timeout=150s -v` 退出 0。两轮隔离 etcd 和真实双 Worker 改变权威 Epoch 与位置，mTLS 只读查询收到真正自动 Leave，原生历史包括生效间隔，停用后保留最终时间戳。两个配套 production Chromium 访问测试通过。日志 `/private/tmp/wf-e126-final-mesh.log`。
- T227 指定工作区 `npm --prefix web/studio run e2e -- tests/live.spec.ts --workers=1 --repeat-each=2 -g 'actual periodic Debug Observer|exports an accepted Debug AOI scenario'`。实际 Sandbox 实验验证预览手动状态、应用后版本与真实时间推进、重置，浏览器只发配置与重置写操作。日志 `/private/tmp/wf-e126-final-browser.log`。

## E127 共享场景等待实际 Debug 成员变化

- T228 指定工作区 `go test -race ./scenario/standard -run '^TestProjectCatalog(AwaitsRealPeriodicDebugMembership|ReconcilesRealDebugObserver)$' -count=3 -timeout=90s` 退出 0。真实跨 Cell 移动后留存集合归空，永不可能满足的断言在规定时间结束，正常清理 Sandbox。目录拒绝超界间隔及缺少成员集。日志 `/private/tmp/wf-e127-final-go.log`。
- T229 `go run ./cmd/wfctl scenarios run -catalog scenario/standard/testdata/project-catalog.json -id project-periodic-debug-observer -junit /private/tmp/wf-e127-final.xml` 退出 0。真实诊断报告记录 1 → 0 个成员、等待类型、跨 Cell 和资源清理。见 `/private/tmp/wf-e127-final-cli.log` 和 `/private/tmp/wf-e127-final.xml`。
- T230 指定工作区 Chromium 两轮 `npm --prefix web/studio run e2e -- tests/live.spec.ts --workers=1 --repeat-each=2 -g 'periodic Debug Observer membership in Test Lab'` 均通过。Test Lab 从真实执行器显示初始及最终成员和清理结果。见 `/private/tmp/wf-e127-final-browser.log`。

## E129 共享场景核对瓦片页修订

- T231 指定工作区 `go test -race ./scenario/standard -run '^TestProjectCatalog(VerifiesActualTileRevision|ChecksObserverAndWorldTiles|AwaitsRealPeriodicDebugMembership)$' -count=3` 退出 0。真实静态世界不能通过修订变化断言，声明式目录拒绝缺失或不同分类的基线。日志 `/private/tmp/wf-e129-final-go.log`。
- T232 `go run ./cmd/wfctl scenarios run -catalog scenario/standard/testdata/project-catalog.json -id project-tile-revision -junit /private/tmp/wf-e129-final.xml` 退出 0。记录同一 Space 中 Level 1 的玩家分类瓦片页，实际跨 Cell 后修订从 2 增至 3，全世界分类总数仍为 1。原始 `/private/tmp/wf-e129-final-cli.log`、`/private/tmp/wf-e129-final.xml`。
- T233 指定工作区 `npm --prefix web/studio run e2e -- tests/live.spec.ts --output=/private/tmp/wf-e129-final-browser-results --workers=1 --repeat-each=2 -g 'actual tile publication revision'` 退出 0。两轮真实浏览器 Test Lab 执行并显示修订和全世界逻辑总数。日志 `/private/tmp/wf-e129-final-browser.log`。

T234 指定工作区独占报告目录执行 `make studio-e2e`，退出 0。默认套件 57 项通过，1 项原生焦点按专用模式跳过。前一轮两个并行 Playwright 进程共用报告目录，两个测试在生成追踪文件时报告 ENOENT。独占复跑复验了相同测试，均通过。日志 `/private/tmp/wf-e126-final-full-studio-e2e.log`、`/private/tmp/wf-e127-final-full-studio-e2e.log`。

## E128 Linux 原生 Chromium 焦点

- T235 Debian Linux arm64、Chromium 156.0.8078.129、Xvfb + Openbox，真实隔离 Studio 与 MMO Runtime。用 X11 控制同一 Chromium 窗口的标签页，两轮各收到可信 Window blur，实际按 Ctrl 打开命令面板。核对摄像机停留，以及不发送 keyup 的情况下真实玩家移动停止且回到前台保持停止。退出 0，日志 `/private/tmp/wf-e128-linux-blur-retry.log`；输入脚本、截图与 JSON 证据的位置记录于 `/private/tmp/wf-e128-linux.path`。
- 单独抑制 Window blur 的路径，两轮 Chromium 启动方式及最小化实验仍只获得可信 blur，原页面失焦但其文档报告 `visible`，另一标签获得真实焦点。独立 `document.hidden` 分支继续保留未验证。见 `/private/tmp/wf-e128-linux-focus-{minimize,tabs,raw-retry}.log`。

## E131 采样超时、保留及恢复

- T236 指定工作区 `go test -race ./tests/integration -run '^TestPeriodicDebugObserverReportsTimeoutAndRealRecovery$' -count=3 -timeout=35s -v` 全部退出 0。真实 Runtime 的活动 Tick 暂时持有 Space 写锁，周期读实际超时。HTTP 查询读到超时状态、旧采样时间及原来一个真实成员。放行真实 Tick 后成员移动出 AOI，后续留存读取返回成功、新时间及空集合，配置修订保持。日志 `/private/tmp/wf-e131-final-integration.log`。
- T237 指定工作区 `go test -race ./management/internal/debugobs ./management/local ./management/v1 ./management/observationarchive ./internal/studio -short`、`make studio-build` 退出 0。Chromium 独立输出目录 `npm --prefix web/studio run e2e -- tests/live.spec.ts --output=/private/tmp/wf-e131-final-browser-results --workers=1 --repeat-each=2 -g 'refreshes actual periodic Debug Observer|records a real Debug Observer'` 的 4 项通过。真实 Inspector 展示采样成功及时间，手动和重置后关闭状态显示，矩形录制继续可重放。实际错误分支由 T236 的真实 HTTP 验证。日志 `/private/tmp/wf-e131-final-{contract,build,browser}.log`。
- Linux Firefox 两次试验中，分别尝试原生操作和真实另页选中，两个页面均保持 `visible`。独立文档隐藏继续待验收，日志 `/private/tmp/wf-e128-linux-firefox{,-retry}.log`。解除条件是可产生独立原生 `document.hidden` 的浏览器运行环境。

## E132 真正的 TargetReady 配置窗口

- T238 指定工作区 `WF_STUDIO_MESH_DEBUG_BROWSER=1 go test -race ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -count=3 -timeout=165s -v` 退出 0。三轮持久化 etcd、两个真实 Worker 及 mTLS Gateway 在同一迁移 ID 的 TargetReady 内接受固定区域 Debug AOI 的禁用和矩形配置。前后核对同阶段、相同权威和 Fencing。实际 Commit 后新权威成为 East，保留同一配置修订，启用新区域后读到真实转移实体，并回收游标。每轮原有 Production Chromium 读取验证通过。见 `/private/tmp/wf-e132-final-mesh-retry.log`。
- 最初尝试实体锚定 Observer 在阶段内同时读取，部分请求随权威转换后返回。另一个试验把同阶段存储修订前进当作失败。最终验收用真实迁移 ID 与状态机判断阶段并保持权威、Fencing 和实体状态一致。日志 `/private/tmp/wf-e132-candidate-mesh-retry.log`、`/private/tmp/wf-e132-final-mesh.log`。实体锚定的活动配置与共享分布式场景保留独立边界。

## E133 真实 Management 周期租约开销

- T239 指定工作区 `go test -race ./scenario/load -run '^TestLoadMeasures(RealManagementScheduledDebugObserver|RuntimeDebugObserverConfiguration)$' -count=2 -timeout=45s -v`，退出 0。核对真实基线和租约周期、留存成员时序、计量与 CSV，原主动配置实验不回归。日志 `/private/tmp/wf-e133-final-go.log`。
- T240 `wfctl benchmark run -entities 100000 -visible 1000 -movers 1000 -consumers 1 -duration-ms 2500 -interval-ms 250 -managed-observer-phase` 正式路径三轮均退出 0，真实样本、阶段和波动在性能预算。另运行 `wfctl benchmark run -entities 1000 -visible 100 -movers 100 -duration-ms 1100 -interval-ms 250 -managed-observer-phase -format csv` 退出 0。证据 `/private/tmp/wf-e133-final-100k-{1,2,3}.json` 及 `/private/tmp/wf-e133-final-1000.csv`。

## E134 Runtime 空间聚合维护计量

- T241 指定工作区 `go test -race -short ./engine/world ./management/local ./management/v1 ./scenario/standard ./cmd/worldd` 退出 0，真实 Management HTTP 双 Space 对照检查创建、同叶移动、跨叶移动、开始与停止运动、删除及未启用 Space 不出样本。`/private/tmp/wf-e134-final-go.log`。
- T242 `GOMAXPROCS=4 go test ./engine/world -run '^$' -bench '^BenchmarkTick1024MoversWith(SpatialMoverAndKindTiles|MeasuredTileMaintenance)$' -benchmem -benchtime=500ms -count=5` 退出 0。变更前日志 `/private/tmp/wf-e134-baseline.log`，配对日志 `/private/tmp/wf-e134-final-bench.log`。
- T243 指定工作区 `make studio-test` 退出 0，前端 35 例。`make studio-build` 退出 0。真实 Chromium `playwright test tests/live.spec.ts -g 'actual Runtime tile maintenance|shows measured tile query latency'` 2 例通过。Studio 与 Runtime 实际启动。移动正式 Sandbox 玩家后，Profiler 中实际维护次数和累计纳秒均增长，同时既有服务端查询直方图回归通过。记录 `/private/tmp/wf-e134-final-{studio-test,build,browser}.log`。

## E241 冻结全量引擎回归最终结果

- T244 `make verify GO_TEST_TIMEOUT=35m`，冻结工作树 `/private/tmp/worldfabric-e126-regression.jg8pMaLR`，退出 0。普通真实分布式包 1202.123 s，竞态真实分布式包 1174.062 s，最后 `go vet ./...` 通过。`/private/tmp/wf-e126-full-regression.{log,path,status}`。后续功能仍按其新版本单独复验。

## E135 Production Studio 调试租约写入

- T245 指定工作区 `make studio-build` 及 `WF_STUDIO_MESH_DEBUG_BROWSER=1 go test -race ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -count=1 -timeout=5m -v` 跟随 E136 合并执行，退出 0。真实 etcd、双 Worker、Gateway、Studio 和两类 mTLS 浏览器验证。原诊断对照和授权写两项 Chromium 均通过；真实草稿期间为修订 1、半径 12，应用后为修订 2、半径 8。早期代际 404、来源拒绝与缺授权 403、过期修订 409、取消关闭 200 留存、确认关闭后读 404。Production 文件关闭后重新打开成功，World Administration 显示操作者、Gateway、调试租约和修订。日志 `/private/tmp/wf-e135-e136-final-mesh.log`，浏览器制品 `/private/tmp/wf-e135-final-mtls-chromium`。初次测试夹具读取响应及统计口径的失败与修正保存在 `/private/tmp/wf-e135-candidate-mesh*.log`。

## E136 已提交瓦片缓存诊断

- T246 指定工作区 `go test -race ./tests/distributed -run '^Test(CommittedSpatialTilesKeepOneEntityAcrossHandoffAndOutage|ProductionCommittedKindTilesRequireScopedDiagnostics)$' -count=1 -timeout=5m -v` 跟随 E135 合并执行，退出 0。真实冷物化前无延迟，首次读取为一次缺失；随后相同修订的真实查询为一次命中，得到 635,708 ns 的最后物化样本。测试继续完成真实 Ready、提交、East 停止和合法授权区分。Viewer 和错 World 用户在授权缓存已热时读不到瓦片或订阅帧。日志 `/private/tmp/wf-e135-e136-final-mesh.log`。

## E139 Mesh 世界总量接口

- T247 指定工作区 `go test -race ./tests/distributed -run '^Test(MeshProcessesRecoverAfterWorkerRestart|CommittedSpatialTilesKeepOneEntityAcrossHandoffAndOutage|ProductionCommittedKindTilesRequireScopedDiagnostics)$' -count=1 -timeout=4m -v` 退出 0。固定 Mesh 完整 2 个逻辑实体，East 停止后区域瓦片显式部分覆盖，World 概览将其所在 Space 标为缺失。持久化 Mesh 在 East 失联后仍有完整的 1 个实体以及真实修订 14。实际 wfctl 的 `worlds overview -all-spaces` 和旧有 `-committed` 均检查真实样本。日志 `/private/tmp/wf-e139-final-rt.log`。
- T248 从同源码候选树运行真实 Chromium 及 2 个 Runtime 套件，退出 0。持久 Worker 失联前后在 World population 读取同一个真实计数，继续显示实际 Worker 健康。日志 `/private/tmp/wf-e139-candidate-mesh.log`。正式工作区浏览器复跑独立保存。

## E141 十分钟真实浏览器生命周期

- T249 冻结候选工作树 `/private/tmp/wf-e141-browser-stability.path`。运行 `WF_STUDIO_BROWSER_STABILITY_EXPLORATION=1 make studio-browser-stability WF_STUDIO_BROWSER_STABILITY_SECONDS=600`，真实 Chromium 159.0.8154.6 报告 1 项通过，实际 600,208 ms、84 个 Runtime 加载和卸载循环，168 条聚合流，84 次详细流强制切断及重同步，录制达到 240 帧上限。每轮卸载后 WebSocket、瓦片流和画布均归零。DOM 137–138，监听 185–187，两个十样本区间的监听中位数均 185。强制回收后 JS Heap 从前十次中位数 12,720,074 B 变化到后十次 13,896,184 B。中位数经独立脚本核算。日志 `/private/tmp/wf-e141-browser-stability.log`，指标 `/private/tmp/wf-e141-browser-stability.json`。测试完毕后，外层 Zsh 对只读状态变量的赋值失败，因此无独立退出码文件，Playwright 的通过输出完整。日志包含 14 项 404 浏览器报告及两项软件 WebGL 告警，继续定位路径与运行阶段。浏览器库及应用堆和 GPU 内存单独验收。

## E142 真实 Mesh 大坐标及浏览器命中

- T250 指定工作区 `WF_STUDIO_LARGE_MESH_E2E=1 go test -race ./tests/distributed -run '^TestDurableMeshPreservesLargeCoordinatesAcrossHandoff$' -count=1 -timeout=5m -v` 及 E139 浏览器场景合并运行，退出 0。两个 Worker 和真实 etcd。真实权威交接后检查 Epoch、东部权威、双精度坐标、0.25 世界单位详细视口、两个相邻瓦片独立计数和 Chromium 定位点击。在 Chromium 中读到 14.78125 世界单位宽的详细视口。这一视口中用精确世界坐标恢复画布中心，并清除选择后实际点击同一实体。日志 `/private/tmp/wf-e139-e142-final-chromium.log`，全图和精确选择截图 `/private/tmp/wf-e142-final-chromium`。两次候选调试运行曾使用过窄的画布宽度断言和仅在聚合标记存在的属性，保留原始日志 `/private/tmp/wf-e142-candidate-browser*.log`。

## E137 统一地图指针路由

- T251 指定工作区 `make studio-test` 验证 36 项 JS 测试及 Studio 后端，实际 Playwright 同次复跑的地图上下文菜单和 Pointer Capture 两项通过。真实右键和键盘调用同一动作，打开真实 Command Palette 后浏览器报告原 pointer ID 已释放，地图订阅无意外变化。日志 `/private/tmp/wf-e143-final-studio-test.log`、`/private/tmp/wf-e143-final-e2e.log`，此前独立验收 `/private/tmp/wf-e137-candidate-pointer-focus.log`。

## E138 Inspector 与 Timeline 焦点域

- T252 指定工作区 `make studio-e2e` 的独立键盘上下文用例通过，在真实实体移动及事件后，验证 Enter 将焦点送到选中实体，Inspector F 与 Timeline F 分别交给本面板筛选，Timeline 方向键选择实际事件且不改变已确认的 Runtime 摄像机视口。先前套件失败原因是测试基线仍收到选择时的异步视口，改为等待已知实际实体中心后读取基线。测试还验证已有自定义 Enter 等键位升级后不会因新增默认项冲突而丢失。日志 `/private/tmp/wf-e137-e138-final-e2e.log`、`/private/tmp/wf-e143-final-e2e.log`。

## E143 Runtime Debug Observer 真实撤销、重做与修订冲突

- T253 指定工作区 `make studio-e2e` 的 Debug、Player 两条专项通过。Debug 初始半径 12，应用 16 后以真实修订 3 撤销为 12，修订 4 重做为 16。独立正式 API 将修订改为 5、半径 9，随后老修订操作被拒绝，检查器重读修订及半径并禁用旧历史。日志 `/private/tmp/wf-e143-final-e2e.log`，另有候选 Chromium 四条独立复验 `/private/tmp/wf-e143-candidate-browser.log`。

## E140 显式 Production 多 Space 概览

- T254 指定工作区真实四 Worker、两套独立 etcd 和两个 mTLS Chromium 上下文。用同一逻辑 World 中的两个持久 Space 核对 1 + 2 个逻辑实体，Full principal 在浏览器实读总量 3，切换 Space 后用相同数值 EntityID 查到另一真实实体标记。受限证书实读其授权 Space 总量 1，浏览器和接口都没有另一 Space，越权接口响应 403。错误的起始实例返回 404。停止 caverns 的受管进程时报告 partial，已知总量 1；重启后的新真实实例恢复总量 3。实际 `make studio-build`、`WF_STUDIO_WORLD_ROSTER_E2E=1 go test -race ./tests/distributed -run '^TestProductionWorldRosterCombinesDistinctDurableSpaces$' -count=1 -timeout=4m -v` 退出 0。日志 `/private/tmp/wf-e140-final-runtime.log`、`/private/tmp/wf-e140-final-chromium.log`，截图 `/private/tmp/wf-e140-final-chromium`。

## E144 堆快照及生命周期 HTTP 状态复测

- T255 冻结候选 `/private/tmp/wf-e144-stability.path`，Chromium 专项 422.186 秒和 55 轮，独立退出 0。卸载后流和画布始终归零，三个窗口的监听中位数均为 185。两个堆快照存在，节点自身大小升高 2,268,992 B；较大的两个名称为 V8 InstructionStream 增加 999,904 B、Chromium NetworkResourcesData 增加 487,808 B，两个快照均无名称以 Detached 空格起始的节点。仍未完成应用或 GPU 内存的长期归因。Studio API 报告 6 次 `GET /studio/v1/player-view` 404，均为旧 Sandbox 播放视图在切换或卸载过程的传输状态，安排在确认关闭前中止旧轮询。浏览器还捕获了故意断线过程中单次尚未升级的 WebSocket 关闭。复现配置 `WF_STUDIO_BROWSER_STABILITY_EXPLORATION=1 WF_STUDIO_BROWSER_HEAP_DIR=/private/tmp/wf-e144-browser-heap make studio-browser-stability WF_STUDIO_BROWSER_STABILITY_SECONDS=420`。日志和报告 `/private/tmp/wf-e144-stability.{log,json,exit}`。

## E145 导航订阅时序修复与完整 Chromium 回归

- T256 指定工作区 `make studio-e2e` 实际通过 62、按设计跳过 1，退出 0，日志 `/private/tmp/wf-e145-final-e2e.log`。独立定向 4 次全部通过，日志 `/private/tmp/wf-e145-corrected-navigation-rerun.log`。原全量在旧视口仅完成初始滚轮时提前取样，错误比较下一次平移前坐标，留存原始 `/private/tmp/wf-e143-navigation-failed-trace.zip`。更新测试在镜头正式视口上等待实际组合平移完成，并用真实滚轮指针的局部坐标独立校验缩放不漂移。跳过项需启用平台特定的可信页面可见性测试。

## E146 Test Lab 和 wfctl 的真实跨 Worker AOI 场景

- T257 指定工作区在独立 etcd、Coordinator、Gateway、双 Worker 上运行 `WF_STUDIO_CHAOS_BINARIES=<managed-bin-dir> go test -race ./scenario/sandbox ./internal/managementhttp ./internal/transporttls -run '^Test(ManagedObserverHandoff|DebugObserverControlRequiresExplicitMutualTLSGrant|.*TLS)' -count=1 -v`，退出 0。用同一受管执行器经 `wfctl scenarios run -sandbox-binaries <managed-bin-dir> -id debug-observer-cross-worker-handoff -junit <report.xml>` 获得 9 个通过步骤、13 条原生事件、1 份实际 Gateway 配置 Trace，实际最终配置修订 3、逻辑成员 1、Epoch 2。Developer 的写请求被拒绝，临时凭据与五个受管进程都已清理。日志 `/private/tmp/wf-e146-final-runtime.log`，结果 `/private/tmp/wf-e146-final-observer-handoff.{json,xml}`。
- T258 指定工作区 `WF_STUDIO_CHAOS_E2E=1 WF_STUDIO_CHAOS_BINARIES=<managed-bin-dir> npm --prefix web/studio run e2e -- --grep 'verifies an actual Debug Observer configuration across Worker handoff' --workers=1` 通过 1 项，实际在 Test Lab 确认权限边界、运行、原生 Enter、配置、关闭事件与审计 JSON 导出。日志 `/private/tmp/wf-e146-final-browser.log`，截图 `/private/tmp/wf-e146-final-browser`。

## E148 单进程全 Space 的空间分布及权威分布

- T259 候选快照 `/private/tmp/wf-e148-local.path` 的真实 Chromium 中执行 Sticky Authority 的实际 SLG 行军。独立 Inspector 确认实体从 West 移到 East，权威仍在 West、Epoch 1。World Population 通过实际 Management 返回东空间 3、东权威 2、西空间 1、西权威 2，逻辑总量 4。提交、成功的浏览器验收及后续卸载均保留在 `/private/tmp/wf-e148-local-browser.log`。相同候选 Go 验证移动、Ghost 排除、独立转权、拓扑替换与删除。
- T260 指定工作区 `go test -race -short ./engine/world ./management/local ./management/v1 ./internal/studio` 退出 0，日志 `/private/tmp/wf-e148-local-final-go.log`。同一查询在 64 个 Cell 或更少时返回有界的完整双计数，其他情况省略分布并保留全 Space 计数。逐实体变化成功后才更新运行计数，观测路径不遍历实体。
- T261 同一参考主机以 500 次固定迭代、3 次独立重复比较。双 Space 读取分配从 1,328 B、16 项变为 1,552 B、20 项，三种实体规模分配一致。十万实体延迟中位数从 2,339 ns 变为 2,084 ns，最高样本为 74,037 ns，运行期间有其他验证任务。计时仅用于回归排查。初次动态迭代中总数仍准确报告部分覆盖，但基准预期完整覆盖而失败，保留 `/private/tmp/wf-e148-local-population-baseline.log`。两份完整固定迭代日志 `/private/tmp/wf-e148-bounded-{baseline,with-census}.log`。中位数通过 Python 和 Shell 分别核对。

## E147 Sandbox 切换与卸载期间的旧 Player View 请求

- T262 指定工作区 `make studio-build`、`npm --prefix web/studio run e2e -- --grep 'cancels old player observation|shows SLG routing and independent sticky authority' --repeat-each=2 --workers=1` 退出 0，共 4 项。实际请求停止 Sandbox Runtime，浏览器延迟接收成功响应，保留 1,200 ms 的窗口，核对旧 Player View 没有继续发送请求。随后收到真实卸载响应并退出活动世界。另两轮验收 E148 Sticky 权威双计数。见 `/private/tmp/wf-e147-e148-final-{build2,browser}.log`。初次类型检查混用了浏览器事件 Response 和 APIResponse 类型，失败日志 `/private/tmp/wf-e147-e148-final-build.log`。

## E149 持久 Space 的空间与权威 Cell 分布

- T263 指定工作区 `make studio-build` 的可执行文件构建步骤后，`WF_STUDIO_COMMITTED_TILES_E2E=1 go test -race ./tests/distributed -run '^TestCommittedSpatialTiles' -count=1 -timeout=6m -v` 退出 0。三项真实测试包括两次 Chromium。Ready 时单一记录在 West 空间和 West 权威各 1，Commit 后 East 各 1，East Worker 停机后已提交计数仍为 1。真实源 Worker 故障测试切换到同储存谱系的备用提供者。紧凑运动在原基础驻留记录继续位于 West 的情况下给出 East 空间 1 和 West 权威 1。日志 `/private/tmp/wf-e149-final-mesh.log`，截图与浏览器工件 `/private/tmp/wf-e149-final-browser`。
- 候选快照首轮复验没有生成 Studio 可执行文件，两项浏览器在启动阶段失败，同轮紧凑运动 Go 实验通过。重新构建后 3 项均通过。日志 `/private/tmp/wf-e149-candidate-mesh{,2}.log`，快照位置 `/private/tmp/wf-e149-durable.path`。

## E151 浏览器键盘焦点、标签语义和对话框隔离

- T264 指定工作区 `npm --prefix web/studio run e2e -- --grep 'exposes visible keyboard focus' --repeat-each=2 --workers=1` 退出 0，两轮实际 Sandbox Runtime 与 Chromium。原生 Tab 从选择工具进入 Fit 和画布，焦点具备实际 2px 轮廓。键盘打开 Command Palette 后，浏览器可访问树公开命名组合框和活动选项，排除后方表单，脚本尝试聚焦后方元素也保持对话框焦点。通过 Tab 及 Shift+Tab 审核搜索和关闭按钮，Escape 恢复至画布或原命令按钮。日志 `/private/tmp/wf-e151-final-browser.log`，截图 `/private/tmp/wf-e151-final-browser`。
- 候选第一轮假设 Hit Fit 后自动聚焦画布，与现有保留按钮焦点约定不符。第二轮按名称查找被对话框排除在可访问树之外的背景输入而超时。最终用原生 Tab 进入画布，独立从 DOM 尝试背景聚焦并验证可访问树不可见。保留 `/private/tmp/wf-e151-candidate-browser{,2}.log` 及对应 Trace。
- T265 指定工作区 `go test -race -short ./...` 和 `go vet ./...` 退出 0，覆盖 E149 新增的直接 Management mTLS 诊断角色、跨 World 隔离和无效分组参数测试。CI 更新通过 YAML 与实际 shell 语法解析，未触发新的远端执行。日志 `/private/tmp/wf-e149-final-{short,vet,workflow}.log`。

## E150、E153 Explorer 长时复测及 Observer 创建竞态

- T266 E147 修复后，在指定工作区启动 `WF_STUDIO_BROWSER_STABILITY=1 WF_STUDIO_BROWSER_STABILITY_SECONDS=420 WF_STUDIO_BROWSER_STABILITY_EXPLORATION=1 npm --prefix web/studio run e2e -- --workers=1`。到 309.567 s 提前退出，状态 1。已经完成 54 次场景及录制循环、启动 108 次聚合，54 个卸载后的检查都得到零活动 WebSocket、零聚合流和零 Canvas。整段报告未收到 HTTP 错误。最后一轮 Observer 创建未发出实际请求，Inspector 在打开折叠控件到列表初始化期间曾瞬时显示可用按钮。见 `/private/tmp/wf-e150-stability.{log,json,status}`，失败浏览器状态在 `/private/tmp/wf-e150-stability-browser`。
- T267 新回归转发真实 Observer 列表 HTTP 响应并延后送达，核验加载阶段创建按钮不可用，允许列表后创建返回真实修订 1，关闭后归零。和实际 Sandbox 卸载回归一起运行 `npm --prefix web/studio run e2e -- --grep 'waits for the scoped Observer catalog|cancels old player observation' --repeat-each=2 --workers=1`，候选 4 项通过，见 `/private/tmp/wf-e153-candidate-browser2.log`。重跑同一 420 s 实验的命令与数据在 `/private/tmp/wf-e153-stability.{log,json,status}`。

## E152 全 Space Worker 分布

- T268 指定工作区 `make studio-build` 与 `WF_STUDIO_COMMITTED_TILES_E2E=1 go test -race ./tests/distributed -run '^TestCommittedSpatialTiles' -count=1 -timeout=6m -v` 退出 0。真实持久双 Worker 的两次 Chromium 分别验证实际 Worker 停机和同谱系提供者切换，检查 Worker 分布仍独立呈现 East 空间 1、East 权威 1，West 两项 0，外加实际节点健康状态。实际紧凑运动使 East 空间为 1、West 权威为 1。完整结果日志 `/private/tmp/wf-e152-final-mesh.log`，独立 Chromium 工件 `/private/tmp/wf-e152-final-browser`。只采样同一个持久修订的完整 Cell 名册。

## E153 420 秒稳定性复验

- T269 指定工作区使用同一实际 Studio、Chromium 159.0.8154.6、真实 Sandbox Runtime 和 Explorer 稳定性入口，`WF_STUDIO_BROWSER_STABILITY_SECONDS=420`、`WF_STUDIO_BROWSER_STABILITY_EXPLORATION=1`。运行 423.366 s，退出 0。完成 64 次实际场景、Observer 创建和关闭、配置预览取消、摄像机、录制、回放、键位、强制重连和卸载，启动 128 次聚合流。每次卸载后的 Canvas、WebSocket 和聚合流均为零。浏览器报告没有 HTTP 错误。报告和日志 `/private/tmp/wf-e153-stability.{json,log,status}`。
- 强制 GC 后首末 JS 堆分别为 12,384,268 B 和 13,907,216 B，增加 1,522,948 B。Chrome 堆取样仍能看到 V8 编译代码与 Chromium 网络记录的增长，没有标记为 detached 的节点。未单独验证 GPU 内存、宿主内存和更长时段增长。Heap 文件见 `/private/tmp/wf-e153-browser-heap/`。资源结论保留 Partial。

## E154 单进程 Runtime 定时队列热点

- T270 `go test -race ./engine/world -run '^Test(PositionedTimers|CellPopulation|PlanAtomic)' -count=3` 退出 0。真实队列验证单次计划、取消、替换、到期跨 Cell 移动、Sticky Authority 保留、拓扑改变、实体删除和残留无目标队列清理。计数跟随实际目标的空间 Cell，Ghost 不计，未放置命令仍保留原调度语义。见 `/private/tmp/wf-e154-timer-runtime.log`。
- T271 隔离快照 `/private/tmp/wf-e154-final.path` 取自指定工作区。`npm --prefix web/studio run build` 退出 0。`npm --prefix web/studio run e2e -- --grep 'shows the live SLG timer hotspots|shows SLG routing and independent sticky authority|waits for the scoped Observer catalog' --repeat-each=2 --workers=1` 6 项通过。真实 SLG 行军后用独立 HTTP 解析同一 Management 样本，核对各 Cell 定时队列合计、画布区域和最终归零。核验打开、更新和关闭层。日志 `/private/tmp/wf-e154-final-browser.log`，实际截图 `/private/tmp/wf-e154-final-browser`。
- T272 `go test -race ./internal/managementhttp -run '^TestProtectedManagementUsesTLSRolesScopesAndAudit$' -count=3 -v` 候选 3 轮退出 0。实际创建一个调度命令，受授权 Developer 读取真实样本，Viewer 缺少能力授权，跨 World 访问被拒绝。首次响应断言误以为 Runtime 的标签是实例 ID，随后使用真实 Capability 的实例 ID。日志 `/private/tmp/wf-e154-timer-protected{,2}.log`。

## E243 最新 Studio 和回归验证

- T273 指定工作区 `make studio-test` 退出 0，架构边界、Management、Scenario 与 Studio 服务端检查通过，前端 Vitest 36 项通过。实际 `go test -race -short ./...`、`go vet ./...` 退出 0。日志 `/private/tmp/wf-e154-final-{studio-test,short,vet}.log`。
- T274 同一源码的冻结工作区正式前端构建后运行 `npm --prefix web/studio run e2e -- --workers=1`，退出 0。真实 Chromium 66 项通过，单一原生浏览器焦点用例按配置跳过。日志与驱动退出状态 `/private/tmp/wf-e154-full-browser.{log,status}`。
- T275 Apple M4、Darwin arm64。单 CPU 比较冻结 E149/E154 的实际 `BenchmarkEntityMove` 与 `BenchmarkTick1024MoversWithSpatialTiles`，每轮 700 ms，前后三轮交错。中位延迟分别为 136.8→185.4 ns、477,296→613,798 ns，分配数保持 0 与 17。主机并行运行真实 Chromium 和引擎测试，前后样本区间重叠。该实验未满足独立性能预算条件。早期 300 固定循环对照里未改变的 Queue 微基准也出现 37,724→63,813 ns 的波动。原始 `/private/tmp/wf-e154-timer-{prebaseline,postbaseline,paired}.log`。

## E155 单进程已生效 Debug Observer 密度

- T276 指定工作区真实 `npm --prefix web/studio run build`，及 `npm --prefix web/studio run e2e -- --grep 'shows real retained Debug Observer density|shows the live SLG timer hotspots' --repeat-each=2 --workers=1`，退出 0。实际 Sandbox 场景在同一画布确认空世界观察者总量、创建后 East 计数 1、草稿不变、实际修订 2 后 West 计数 1、修订 3 禁用后零与清理。独立真实 HTTP 核对两列 Cell 计数，并拒绝与单体查询组合及错误 World。真实 Chromium 4 项通过，见 `/private/tmp/wf-e155-final-browser.log`，截图 `/private/tmp/wf-e155-final-browser`。
- T277 候选 `go test -race ./management/local ./internal/managementhttp -run '^Test(DebugObserversExposeRuntimeMembershipAndConfigurationEvents|ProtectedManagementUsesTLSRolesScopesAndAudit)$' -count=3 -v` 退出 0。真实 Runtime 核对密度报告的原采样时间和计数，真实 mTLS 核对 Viewer 无能力及读取权限、Developer 只查询授权 World，见 `/private/tmp/wf-e155-density-protected.log`。

## E157 CLI 的 Debug Observer 密度

- T278 指定工作区运行 `go test -race ./cmd/wfctl ./management/local ./internal/managementhttp -run '^Test(WfctlReadsActualDebugObservers|WfctlControlsActualDebugObserverOverMutualTLS|DebugObserversExposeRuntimeMembershipAndConfigurationEvents|ProtectedManagementUsesTLSRolesScopesAndAudit)$' -count=2 -v`，退出 0。CLI 对真实 Runtime 的两个已启用 Debug Observer 查询报告 `core=2`、`unassigned=0`，与独立配置及索引读取一致。实际本地 Runtime、v1 HTTP 和 mTLS 角色安全回归通过，见 `/private/tmp/wf-e157-final-cli.log`。

## E156 跨 World 的真实 Chromium 资源生命周期

- T279 2026-12-08 Apple M4、Darwin arm64、Chromium 159.0.8154.6。冻结指定工作区 `npm --prefix web/studio run build` 后用 `WF_STUDIO_BROWSER_STABILITY=1 WF_STUDIO_BROWSER_STABILITY_SECONDS=420 WF_STUDIO_BROWSER_STABILITY_EXPLORATION=1 WF_STUDIO_BROWSER_STABILITY_WORLD_SWITCH=1 WF_STUDIO_BROWSER_RESOURCE_METRICS=1 npm --prefix web/studio run e2e -- --workers=1`，退出 0。422.403 s 内交替验证 35 个 `mmo-seamless` 和 34 个 `mmo-aoi-ghost` 真实世界实例。同一页完成 69 次断线重连、AOI 租约创建和关闭、记录与卸载。70 次聚合订阅均来自具备瓦片能力的 World。69 个卸载样本的地图 Canvas、活动地图 WebGL、WebSocket 和聚合流均为零。浏览器派发 69 个可信地图 WebGL 丢失事件，还有一个持续非地图 context。记录达到实际 240 帧限制。无 HTTP 错误。两个 Chromium 警告均为同一 ReadPixels stall。Markdown 数据用 Python 和 Node 两次独立核对。日志、JSON、退出状态在 `/private/tmp/wf-e156-resource-stability.{log,json,status}`。
- 强制 GC 后 JavaScript 堆先后为 12,435,304 和 14,023,244 字节。独立 Chromium GPU 子进程 RSS 由 269,467,648 增到 358,793,216 字节，中间最高 430,358,528 字节。DOM 文档、节点和监听器首末分别为 1、138、186。WebGL 上下文释放与进程 RSS 表示不同资源层。当前实验尚无法归因或证明 GPU 进程已经到达稳定平台，也未测量独显 VRAM。

- T281 45 秒短复验以 T279 相同入口执行地图资源硬断言。实际 10 次交替循环，地图 WebGL、Canvas、WebSocket 和聚合流每次卸载为零，Chromium 派发 10 个可信地图 WebGL 丢失事件。退出 0。原始 `/private/tmp/wf-e156-asserted-stability-final.log` 和 `/private/tmp/wf-e156-asserted-stability.json`。该采样不替代 420 秒对照。

## E158 浏览器层的聚合字节边界

- T280 2026-12-08 冻结指定工作区 `npm --prefix web/studio run test -- spatialObservation` 全部 12 项通过，`npm --prefix web/studio run build` 退出 0。受控字节夹具验证跨 TCP 数据块等效切分时 UTF-8 字符解析、连续 Snapshot 与 Delta、UTF-16 字符数低于限制实际字节超限、有限页恰好达到 2 MiB、超过 1 字节及窗口不匹配。真实 Chromium `npm --prefix web/studio run e2e -- --grep 'switches between Runtime spatial tiles|keeps the last real tile frame|mixes a bounded local Runtime viewport|records and replays real spatial coverage|uses Runtime kind indexes' --workers=1`，5 项通过，退出 0。覆盖真实 Runtime 过渡、已有缓存保留与到期、重连、混合详情、范围筛选与回放。原始 `/private/tmp/wf-e158-tile-final-{unit,build,browser}.log`。

## E159 浏览器的实体、空间与键鼠交互时间

- T282 2026-12-08 Apple M4 Darwin arm64，Chromium 159.0.8154.6，真实 Sandbox `mmo-seamless`。冻结指定工作区 `npm --prefix web/studio run build` 和 `npm --prefix web/studio run e2e -- --grep 'measures actual map updates and trusted input' --workers=1 --repeat-each=3`，退出 0，三次正常构建通过。五秒报告均包含真实 Auto LOD 两次迁移、非空详细视口的实体状态发布、真实瓦片基线处理、信任的键鼠事件与 AOI 拖柄草稿。退出草稿后实际租约保持修订 1。首次试验发现普通小 World 需打开 Auto LOD，第二轮暴露旧 Profiler 误把过渡当断线，之后通过真实可用时间计量修复。使用当前视口状态验证非空详情。报告 `/private/tmp/wf-e159-metrics-browser5/*/live-browser-operation-metrics.json`，日志 `/private/tmp/wf-e159-metrics-browser5.log`。
- 三轮各识别一次实体和瓦片基线、一次键盘平移、一次滚轮、四次 AOI 拖柄输入。活跃数据时长 4,744.0–4,753.4 ms。普通构建实测 P95 范围，实体状态发布 0–0.1 ms，瓦片解析和应用 0.5–0.9 ms，键盘至提交 55.4–98.4 ms，滚轮至提交 77.1–115.0 ms，Gizmo 至提交 74.6–174.8 ms。采用 Python/Node 核对。小样本用于校验采集及单位。浏览器常规时钟对于很短操作可报告 0。CPU 提交与硬件显示分开。

## E160 React Profiling 模式

- T283 同一 Apple M4 和真实 Chromium。冻结指定工作区先运行 `npm --prefix web/studio run build -- --mode studio-profile`，然后 `WF_STUDIO_EXPECT_REACT_PROFILE=1 npm --prefix web/studio run e2e -- --grep 'measures actual map updates and trusted input' --workers=1 --repeat-each=2`，退出 0。真实 React Profiler 在两轮分别记录 41 和 43 次根提交，渲染 CPU P95 分别为 1.300 和 1.800 ms。首末提交偏移均位于五秒窗口。普通构建的同一报告未出现 React 提交字段。Python 与 Node 对原报告复算一致。原始 JSON `/private/tmp/wf-e160-react-profile-browser/*/live-browser-operation-metrics.json`，构建和浏览器日志 `/private/tmp/wf-e160-react-profile-build2.log`、`/private/tmp/wf-e160-react-profile-browser.log`。CPU 渲染工作和提交次数由 React 回调提供。该测量不包含独立 DOM 提交阶段的耗时。

## E242 冻结引擎全量回归

- T284 2026-12-08，基于 Git 工作区 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 上冻结的 E149 代码运行 `make verify`，实际命令 `go test -timeout=35m ./...`、`go test -timeout=35m -race ./...`、`go vet ./...`，整体退出 0。真实分布式包普通模式 1,210.217 秒，竞态模式 1,282.086 秒。其余兼容测试包同时通过。日志、冻结目录与退出状态 `/private/tmp/wf-e149-full.{log,path,status}`。更晚的 Runtime 源码继续按独立冻结轮和专项真实集成测试验证。

## E244 默认版本全量浏览器回归

- T285 2026-12-08 从指定工作区冻结正式源码，运行 `npm --prefix web/studio run test`（39 项），`npm --prefix web/studio run build`，以及 `npm --prefix web/studio run e2e -- --workers=1`。实际 Chromium 68 通过，1 项原生窗口焦点条件用例跳过。专用窗口测试见 T243。浏览器复测实际键盘输入、AOI、聚合、回放和默认构建省略 React 专用采样。日志 `/private/tmp/wf-e160-actual-{unit,build,browser}.log`。冻结工作目录标识 `/private/tmp/wf-e160-accept.path`。

## E161 持久化计时器的空间热点

- T286 2026-12-08 冻结指定工作区，`npm --prefix web/studio run build` 及 `WF_STUDIO_COMMITTED_TILES_E2E=1 go test -race -count=1 -timeout=7m ./tests/distributed -run '^TestCommittedSpatialTiles(KeepOneEntityAcrossHandoffAndOutage|FailOverToSameStorageProvider|ReadEffectiveCompactMotion)$' -v` 退出 0。3 项真实 Go 集成和其中 2 项 Chromium。实际 West Runtime 调度持久计时器，`TargetReady` 时计在 West，实际提交时计在 East。同一 etcd 修订的 `wfctl worlds overview -all-spaces`、正式 HTTP 和地图同读，停掉 East Runtime 后 West 观测保持 East 1。真实备用来源切换保持零样本的语义。紧凑运动测试在固化记录位于 West、真实空间落点位于 East 时核对计时器，实际执行写入业务组件后归零。原始 `/private/tmp/wf-e161-final-{build,e2e}.log`。
- T287 同一源码 `go test -race ./management/v1 -run '^TestWorldPersistentTimerPopulationRequiresTheCommittedCellRoster$' -count=2 -v`，退出 0。通过旧版省略字段、完整统计及拒绝缺 Cell、重排、总数不符或混用本地队列语义的契约检查。日志 `/private/tmp/wf-e161-final-contract.log`。
- T288 Apple M4 Darwin arm64。实现前后分别以 `go test ./internal/authority -run '^$' -bench '^BenchmarkCommittedCellCensusChurn$' -benchmem -cpu=1 -benchtime=500ms -count=3` 对照 16,384 行真实放置与计数操作，每八行携带两个计时器。基线各轮 1,081,402、1,588,210、1,000,873 ns，候选各轮 1,277,725、1,621,361、2,455,299 ns。每轮测得 0 B 和 0 分配。主机正在运行浏览器回归，结果用于发现候选开销。原始 `/private/tmp/wf-e161-durable-timers-{baseline,after}.log`。未采用这些数据设定新的性能阈值。

## E162 已授权的 Observer 命令入口

- T289 2026-12-08 指定工作区冻结版 `npm --prefix web/studio run build`，以及 `WF_STUDIO_MESH_DEBUG_BROWSER=1 go test -race ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -count=1 -timeout=5m -v`，退出 0。两项真实 Chromium 验证固定来源、真正独立的 mTLS Principal 和服务端审计。未获授的诊断用户收到直接写入 403，真实地图 E 和用户绑定 X 未产生控制请求，命令面板拒绝关闭，原租约继续可读。授权用户从同一面板创建临时观察者，执行关闭时实际弹出带目标的确认框。拒绝确认后正式读取仍返回 200，确认后返回 404，真实审计同时验证固有版本冲突和执行结果。日志 `/private/tmp/wf-e162-final-mtls.log`。
- T290 同一冻结版 `npm --prefix web/studio run e2e -- --grep 'keeps gizmo preview local|waits for the scoped Observer catalog|measures actual map updates|retained Debug Observer density' --workers=1`，退出 0。4 项真实 Sandbox 与 Chromium 定向回归。对共享动作验证未知目录时禁用 Create、草稿、事件、独立真实计数、关闭和浏览器交互计量。原始 `/private/tmp/wf-e162-final-local.log`。

## E163 详细观测的 UTF-8 边界

- T291 2026-12-08 冻结指定工作区 `npm --prefix web/studio run test -- observationPayload spatialObservation`，20 项退出 0。对照 TextEncoder 验证实际 Unicode 字节、代理对、低于旧字符计数的超限及标准 2 MiB 与宽视口 8 MiB 上限。正式前端构建与真实 Chromium 的按 LOD 切换、聚合过渡、混合窗口和交互采样四项通过，退出 0。原始 `/private/tmp/wf-e163-message-budget-{unit,build,e2e}.log`。


## E246 万实体详细视口复验

T292 在 2026-12-08 对 E163 工作区构建执行 `WF_STUDIO_BROWSER_BENCHMARK=1 WF_STUDIO_BENCH_WIDE=1 WF_STUDIO_BENCH_LAYOUT=clustered WF_STUDIO_BENCH_ENTITIES=100000 WF_STUDIO_BENCH_MOVERS=10000 npm --prefix web/studio run e2e -- --grep 'records Chromium frame cadence and heap' --workers=1` 对应宽视口用例。真实 Runtime 有 100,000 个实体，浏览器快照包含 10,000 个实体，随后收到 21 条移动增量和 210,000 项紧凑移动。Chromium 由软件渲染。退出 0。报告和日志在 `/private/tmp/wf-e163-wide-observation-final.json` 与 `/private/tmp/wf-e163-wide-observation-final.log`。同场景首次用默认布局执行，Runtime 按查询预算拒绝，退出非零。将布局显式设回已有基准的 clustered 配置后复验通过。

## E164 按 Cell 归属显示 Worker Tick Lag

T293 在 2026-12-08 用真实持久双 Worker 和 Chromium 执行 `WF_STUDIO_COMMITTED_TILES_E2E=1 go test ./tests/distributed -run '^TestCommittedSpatialTiles(KeepOneEntityAcrossHandoffAndOutage|FailOverToSameStorageProvider)$' -count=1 -v` 所对应的两个持久聚合浏览器用例。浏览器使用独立 HTTP 读出的 `meshnode.worker` 源时间戳和 Tick Lag 核对界面，检查 Worker 掉线后的缺测、材质化来源切换，以及关闭图层后的清理。实际 `go test` 与两次内部浏览器用例均为退出 0，Go 套件用时 52.453 s。Node 构建日志 `/private/tmp/wf-e164-final-build.log`，测试日志 `/private/tmp/wf-e164-final-e2e.log`。Worker gauge 按配置归属投影到 Cell，来源缺失或不就绪视为缺测。


## E165 本地 Player Observer 的保留中心密度

T294 在 2026-12-08 执行 `go test -race ./profiles/mmo -run '^TestPlayerObserverCenters' -count=3 -v` 和 `go test -race ./cmd/wfctl -run '^TestWfctlPlayerObserverManagementOverMutualTLS$' -count=2 -v`。退出 0。真实 Runtime 打开 129 个投影，首次采样前均列为未采样，128 个注册中心按真实坐标计数。覆盖重复关闭、玩家离开及取消查询。正式 HTTPS 端点与 CLI 返回一致，Viewer 无法发现或读取该能力，过期实例读取得到 403。日志在 `/private/tmp/wf-e165-player-density-center-race2.log` 和 `/private/tmp/wf-e165-player-density-candidate-mtls3.log`。首次用例遗漏 Profile 正数 AOI 上限而失败，CLI 首次验证按既有作用域 403 和实际证书参数更正后通过。

T295 同日用 E165 冻结工作区运行 `npm --prefix web/studio run build`、`npm --prefix web/studio run test`、`npm --prefix web/studio run e2e -- --grep 'draws actual retained Player Observer centers|shows real retained Debug Observer density' --workers=1 --repeat-each=2`。退出 0，47 项 Vitest 和 4 项真实 Chromium 测试通过。玩家真实移动后 Center 从 West 转到 East，画布、文本和独立 Management 报告一致。玩家视角移除管理图层和画布状态。日志 `/private/tmp/wf-e165-player-density-{build-final,vitest-final,candidate-browser-final}.log`，截图位于该次 Playwright 输出 `/private/tmp/wf-e165-player-density-browser-final`。

同日 Darwin arm64 Apple M4 执行 `go test ./profiles/mmo -run '^$' -bench '^BenchmarkLocalPlayerObserverCapture$' -benchmem -cpu=1 -benchtime=500ms -count=3`。基线 1,174、1,430、1,346 ns/op，候选 822.2、991.4、910.4 ns/op，两组均为 1,440 B/op 和 14 allocs/op。日志 `/private/tmp/wf-e165-player-density-{baseline,post}.log`。测量覆盖捕获热路径。两组 CPU 时间与同时执行的其他任务受系统负载影响，仅用来核对分配情况。


## E166 独立 Gateway 的 Debug Observer 中心密度

T296 在 2026-12-08 对冻结工作区运行 `go test -count=1 -timeout=4m ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -v`。测试使用真实双 Worker、持久 etcd 与 Gateway 的生产 mTLS。两个已采样中心初始分别位于 East 和 West。完成真实权威交接且重同步后两个中心均位于 East，移除租约后 East 为一。独立 wfctl 输出与 Management 返回相符。Viewer 与无 World 授权的主体无法读取。退出 0，日志 `/private/tmp/wf-e166-gateway-density-backend.log`。

T297 用相同命令设置 `WF_STUDIO_MESH_DEBUG_BROWSER=1` 并使用已构建前端。真实 Chromium 运行两个生产 mTLS 场景并退出 0。图层显示指定 Gateway 的两个 East 中心，使用独立 HTTP 核对源实例、拓扑修订和 Cell 明细，关闭后画布标记清理。Viewer 访问同一直接端点得到 403，界面也缺少动作入口。日志 `/private/tmp/wf-e166-gateway-density-browser.log`。当前报告仅归属被选 Gateway 和观察者类型，时间戳为独立保留样本。


## E167 独立 Gateway 的 Player Observer 中心密度

T298 在 2026-12-08 执行 `go test -count=1 -timeout=4m ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerPlayerObserverOverMutualTLS$' -v`。真实生产配置 Gateway 连双 Worker 及持久 etcd。新会话尚未观察时报告未采样。真实游戏端开始观察后样本归属 West。实体迁移到 East 后保留原样本至下一次实际游戏观测，随后报告 East 且时间戳与实际投影一致。离开后会话和中心都消失。测试同时覆盖 Viewer 拒绝、Profile 上限、过期修订和跨 Worker 重同步。退出 0，日志 `/private/tmp/wf-e167-gateway-player-backend.log`。

T299 同日先构建 Studio，再运行 `WF_STUDIO_MESH_DEBUG_BROWSER=1 go test -count=1 -timeout=4m ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -v`。真实 Chromium 通过两项 mTLS Studio 测试。两个 Debug 中心显示在 East，独立 Player 中心显示在 West。通过独立的 Management 读核对实例、拓扑和数量，Viewer 同一路径为 403，旧 Gateway 实例为 404。退出 0，日志 `/private/tmp/wf-e167-gateway-player-{build-final,browser}.log`。


## E168 同 World 的两个 Gateway 与玩家视角隔离

T300 在 2026-12-08 执行 `WF_STUDIO_MESH_DEBUG_BROWSER=1 WF_STUDIO_MESH_DEBUG_BROWSER_ARTIFACTS=/private/tmp/wf-e168-gateway-isolation-artifacts2 go test -count=1 -timeout=4m ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -v`。真实持久双 Worker、两个实际 Gateway 和生产 mTLS Studio。两 Gateway 各有相同数字 ID 的独立 Debug 租约，浏览器切换源时地图显示各自的 Cell。Player 保留中心也随实际选中来源在 West 和 East 之间切换。交叉搭配来源 ID 与另一 Gateway 实例，API 返回 404。相机移到新坐标产生新的视口 WebSocket Bounds，独立玩家配置与保留游戏投影保持一致。实际 Chromium 两项通过，Go 套件退出 0，用时 29.444 s。日志 `/private/tmp/wf-e168-gateway-isolation-browser2.log`，真实地图截图和录制位于该次 artifacts 目录。


## E169 区域 Observer 中心统计

T301 在 2026-12-08 执行 `go test -race ./management/v1 -run 'Test(RegionalObserverDensity|ObserverDensityRejects)' -count=2 -v` 和 `go test -race -count=1 ./cmd/wfctl -run '^TestWfctlPlayerObserverManagementOverMutualTLS$' -v`。两命令退出 0。旧客户端全 Space 报告仍相容。区域请求校验返回范围，拒绝重复参数、NaN、Infinity 及倒置边界。真实本地 CLI、Player 与 Debug Management 样本验证范围内、范围外和未采样含义，Viewer 无诊断权限。日志 `/private/tmp/wf-e169-observer-region-{contract-final,cli}.log`。

T302 同日执行 `go test -count=1 -timeout=4m ./tests/distributed -run '^TestGatewayControlsActualCrossWorker(Debug|Player)Observer(s)?OverMutualTLS$' -v`。真实双 Worker、持久 etcd 和 Gateway 在实体交接前后验证明确的 Region，以及独立保留时间和计数。退出 0，日志 `/private/tmp/wf-e169-observer-region-mesh2.log`。初次跑两个用例用原有角色叠加诊断而触发既有限流。改用有独立凭据的测试诊断主体，保留原有服务器限流及用户角色范围。

T303 在同日进行真实 Runtime Chromium 验证。运行 `WF_STUDIO_MESH_DEBUG_BROWSER=1 go test -count=1 -timeout=4m ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -v` 及 `npm --prefix web/studio run e2e -- --grep 'draws actual retained Player Observer centers|shows real retained Debug Observer density' --workers=1`。分别两项通过。Mesh 页面使用实际视口请求，缩放后实体中心转为区域外，真实玩家观察配置和保留投影保持一致。初次浏览用例的单次轮滚未使实际视口排除该中心。复验先用视口边界验证缩放，再断言运行结果。日志 `/private/tmp/wf-e169-observer-region-{browser2,local-browser}.log`，Mesh 辅助证据 `/private/tmp/wf-e169-observer-region-artifacts2`。


## E245 冻结引擎全量复验

T304 在 2026-12-08 对 E161 冻结工作区运行 `make verify`，包含普通测试、全量竞态和 `go vet ./...`，退出 0。真实分布式包普通阶段 1,122.347 s，竞态阶段 1,180.027 s。日志与退出状态 `/private/tmp/wf-e161-full-verify.log`、`/private/tmp/wf-e161-full-verify.status`。冻结目录保留在 `/private/tmp/wf-e161-accept.path`，之后的变更仍需独立全量复验。

## E170 大坐标 AOI 用例定位

T305 在 2026-12-08 对 E167 冻结工作区执行默认 Chromium 全量回归，68 项通过，1 项跳过，1 项失败。失败为百万单位、正负大偏移下圆形拖动未命中，Runtime 半径仍为 12。旧用例采用异步 WebSocket 含超量查询边距的视口来计算屏幕命中点。保留原失败跟踪 `/private/tmp/wf-e167-regression-browser` 和 `/private/tmp/wf-e167-regression-browser.log`。

T306 同日以当前实际画布状态计算测点，AOI 模式切换后重新校准并保留圆形、矩形、移位、预览不写入真实 Runtime、真实成员变化、框选及精确命中的全部断言。执行 `npm --prefix web/studio run e2e -- --grep 'preserves a real AOI drag in a million-unit world' --workers=1 --repeat-each=6`。全部 6 次通过，退出 0。日志 `/private/tmp/wf-e170-large-coordinate-drag-browser3.log` 以及对应同名目录中的实际截图。第一次尝试在首个指针事件之前等待坐标，第二次在布局未稳定时采样，均保留独立失败日志。当前冻结版本仍需完成全量 Chromium 回归。


## E171 Observer 宿主与锚点权威

T307 在 2026-12-08 构建 Studio 后执行 `npm --prefix web/studio run e2e -- --grep 'edits a real sandbox Debug Observer|undoes and redoes Player AOI' --workers=1`。真实本地 Runtime 两个用例通过，固定锚点显示本地宿主，无实体锚点条目，玩家配置显示实际 World 和 Space。日志 `/private/tmp/wf-e171-observer-host-browser.log`。

T308 同日执行 `WF_STUDIO_MESH_DEBUG_BROWSER=1 go test -count=1 -timeout=4m ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -v`。实际生产 mTLS Chromium 两个用例通过，真实 Player Observer 由指定 Gateway 承载，当前实体 Inspector 返回实际 West 权威 Worker。Debug 面板也显示其独立 Gateway。退出 0，日志 `/private/tmp/wf-e171-observer-host-mesh.log`。


## E247 完整 Studio 回归

T309 在 2026-12-08 对 E169 区域密度及 E170 拖动用例的冻结版本执行 `make studio-test`、`npm --prefix web/studio run build` 和 `npm --prefix web/studio run e2e -- --workers=1`，退出 0。Chromium 69 项通过，1 项需要平台独立运行的原生窗口用例跳过。此轮原大坐标用例通过。Go、前端、构建和浏览器日志 `/private/tmp/wf-e170-studio-regression-{test,build,browser}.log`，最终退出状态在 `/private/tmp/wf-e170-studio-regression.status`。

## E172 独立生产 Player AOI 授权

T310 在 2026-12-08 构建 Studio 后执行 `WF_STUDIO_MESH_DEBUG_BROWSER=1 go test -count=1 -timeout=4m ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -v`。真实持久双 Worker 和两个 Gateway 使用 mTLS。三个 Chromium 场景均通过。独立授权的 Player 操作员可通过 Enter 确认后提交已验证的 Profile 更新，并通过正式入口重置。取消确认无请求，缺少或不匹配的确认返回 400，旧 Gateway 实例返回 404，旧修订返回 409。Developer 和只拥有 Debug 写入授权的 Operator 直接调用均为 403。操作审计按 Player 和 Debug 授权隔离，只包含目标、操作、修订和结果。测试还重启读取生产审计记录。退出 0，日志 `/private/tmp/wf-e172-player-control-browser.log`，截图与操作记录位于 `/private/tmp/wf-e172-player-control-artifacts`。

T311 同日执行 `go test -short ./internal/studio ./management/v1` 和 `npm --prefix web/studio run e2e -- --grep 'undoes and redoes Player AOI|drags and applies the real Player Observer AOI|starts a real Studio observation' --workers=1`。退出 0。本地 Sandbox 的拖动、提交、撤销、重做和隔离验证两个 Chromium 用例均通过。日志 `/private/tmp/wf-e172-player-control-{short,local}.log`。


## E174 Management 分层观测协议回归

T312 于 2026-12-08 执行 `go test -race -count=2 -v ./management/local -run '^TestSpatialTile(Watch|Client)'`，退出 0，每个选定测试运行两次。用实际本地 Runtime + HTTP 接口捕获两个订阅代次的未修改帧。测试在传输边界分别移除中间帧、重送旧代次的增量及复送当前代次的增量。Go 客户端拒绝每类无效帧，已接受的前缀保持完整。实际实体跨瓦片移动后，新代次使用序列 1 的快照重建成员密度。日志 `/private/tmp/wf-e174-live-tile-client.log`。

T313 同日执行 `go test -race ./engine/spatial ./management/local ./management/v1 ./internal/managementhttp ./cmd/wfctl ./internal/studio -run 'Test.*(SpatialTile|ProtectedManagementUsesTLSRolesScopesAndAudit|TileRegion)' -v -count=1 -timeout=100s`，退出 0。覆盖真实区域分页、续页拓扑版本、无重叠瓦片遍历、拒绝超额请求、取消、鉴权及新旧代次。CLI 符合历史 T139 独立运行证据，本轮该包的筛选无结果。日志 `/private/tmp/wf-e174-management-contract.log`。


## E175 生产玩家实际 Membership 的实时检查

T314 于 2026-12-08 构建 Studio，执行 `WF_STUDIO_MESH_DEBUG_BROWSER=1 go test -count=1 -timeout=4m ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -v`，退出 0。真实双 Worker、双 Gateway、etcd 和 mTLS Chromium。通过确认的配置写入后，检查器等待同修订的游戏投影。独立游戏客户端请求真实投影后，检查器自动呈现远处实体实际离开。重置 Profile 后独立游戏客户端再次观察，同一实体重新进入。授权写入、修订、成员及 Enter / Leave 均读取实际 Runtime。关闭检查器后在超过一个采样周期内观察到零后台 Player 读取。三项 Chromium 用例均通过。测试进程只通过本地标记协调游戏客户端，未向浏览器提供游戏凭据或测试路由。日志 `/private/tmp/wf-e175-observer-live-mtls3.log`，产物 `/private/tmp/wf-e175-observer-live-artifacts3`。


## E177 紧凑运动 Timer 的结算修订

T315 冻结 E169 工作区执行 `make verify GO_TEST_TIMEOUT=35m`，退出 2。完整普通分布式测试用时 1,243.859 秒，仅 `TestCommittedSpatialTilesReadEffectiveCompactMotion` 的 Timer 聚合等待超时。竞态和 vet 因 Make 的失败依赖尚未启动。原始日志 `/private/tmp/wf-e169-full-verify.log` 和退出状态 `/private/tmp/wf-e169-full-verify.status`。

T316 测试先从真实持久 Runtime 固定一次已证明的 Timer 结算修订，再要求聚合样本达到该修订并真实清空每个 Cell 的计数。后续移动继续推进权威修订，验收针对固定的 Timer 结算证据。执行 `go test -race -count=4 -timeout=3m ./tests/distributed -run '^TestCommittedSpatialTilesReadEffectiveCompactMotion$' -v`，退出 0，四轮均通过。日志 `/private/tmp/wf-e177-compact-timer-stable-revision.log`。标准全量验收另行重跑。


## E173 持久双 Worker 的全 Space 基线

T317 于 2026-12-08 使用两独立 Worker、真实 Coordinator 和单个本机 etcd，固定 World / Space、负坐标与 1,024,000 × 512,000 全图。每档通过正式授信的 Runtime 批量创建入口建立实际冷静态权威记录。核验每个瓦片的独立期望、256 个瓦片总和、两个权威 Worker 的计数、来源存储集群、修订、防重复和覆盖。1,000 和 100,000 实体档退出 0。十万档聚合等待 4.804988708 秒，应用 JSON 27,874 字节。日志 `/private/tmp/wf-e173-durable-spatial-smoke3.log` 和 `/private/tmp/wf-e173-durable-spatial-100000.log`。

T318 同一入口在 9 分 22.091 秒实际持久创建 1,000,000 实体，最终持久修订 41676。12 秒聚合等待内未产生可接受的完整页，退出 1。该结果保留为百万持久冷聚合失败基线。普通本地百万实体的独立浏览器证据保持原有适用范围。日志 `/private/tmp/wf-e173-durable-spatial-1000000.log`、`/private/tmp/wf-e173-durable-spatial-1000000.status`。后续 E176 保持相同查询条件复测。

```sh
export GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod"
WF_STUDIO_DURABLE_AGGREGATE_ENTITIES=100000 go test -count=1 -timeout=36m ./tests/distributed -run '^TestLargeCommittedSpatialTilesCoverPersistentSpace$' -v
WF_STUDIO_DURABLE_AGGREGATE_ENTITIES=1000000 go test -count=1 -timeout=36m ./tests/distributed -run '^TestLargeCommittedSpatialTilesCoverPersistentSpace$' -v
```


## E178 Studio 命令及键位搜索

T319 于 2026-12-08 启动实际附接 Runtime 和 Studio 的 Chromium，用 `npm --prefix web/studio run e2e -- --grep 'routes configurable Studio shortcuts across maps' --workers=1 --repeat-each=2` 复验两轮，退出 0。Command Palette 分别使用分类与名称组合及别名查找实际操作。Keymap 设置对同一已存在按键的 Action 再绑定 Shift+J，使用绑定文本搜索，再验证导入、重载、已保存键位和实际图层切换。日志 `/private/tmp/wf-e178-keymap-search-browser.log`，截图及浏览器产物 `/private/tmp/wf-e178-keymap-search-artifacts`。


## E179 生产玩家 AOI 并发草稿

T320 于 2026-12-08 执行 `WF_STUDIO_MESH_DEBUG_BROWSER=1 go test -count=1 -timeout=4m ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -v`，退出 0。一个生产 mTLS 浏览器保持半径 8 的预览。另一独立会话经正式授权写入半径 9。同一个实际 Gateway 的修订变化被原检查器读取，保留预览并禁用提交。Escape 取消后显示真实半径 9，重新授权重置验证 Profile 默认恢复。原有真实浏览器三项通过。日志 `/private/tmp/wf-e179-player-conflict-mtls.log`。


## E180 生产 Gateway 玩家 AOI 录制与只读回放

T321 在 2026-12-08 构建 Studio 并运行 `WF_STUDIO_MESH_DEBUG_BROWSER=1 go test -count=1 -timeout=4m ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -v`，退出 0。双 Worker、真实 Gateway、etcd 和 Chromium 通过三项用例。Browser 录制受授权的 Player AOI 后，在回放显示同修订的边界、成员及实际来源，归档成员与 Gateway 保留的真实投影一致。原生 Enter 事件来自对应 Gateway。浏览器和独立 `wfctl recordings inspect` 均能读取有效归档，也均拒绝校验和重新计算后仍有错误来源实例的归档。Viewer 直接请求玩家事件返回 403，旧 Gateway 实例返回 404。初次浏览器失败定位到生产 Capability 及显式路由缺少 Player 原生事件，补齐后全流程通过。日志 `/private/tmp/wf-e180-remote-player-archive-mtls{,3}.log`，截图与真实归档 `/private/tmp/wf-e180-remote-player-archive-artifacts3`。

T322 执行 `npm --prefix web/studio run e2e -- --grep 'records scoped Runtime Observer events|records a real Debug Observer rectangle|records and replays real spatial coverage' --workers=1`，退出 0，真实本地 Runtime 三项通过。日志 `/private/tmp/wf-e180-remote-player-archive-local.log`。

## E176 原生快照分页性能对照

T323 在相同地图和正式 setup 下复验 E173。十万实体的候选冷查询等待 1.472134417 秒，JSON 与基线同为 27,874 字节。百万实体达到修订 41676 并真实写入整体规模，原聚合期限内仍未发布合格完整页，保留退出 1。原生 etcd 的竞态双轮测试验证同一修订的分页、同步插入和更新隔离、未来修订拒绝、压缩后的错误语义。日志 `/private/tmp/wf-e176-snapshot-100000.log`、`/private/tmp/wf-e176-snapshot-1000000.log`、`/private/tmp/wf-e176-snapshot-native-cursor2.log`。E181 继续对照有界预取和同一验收期限。


## E182 Chromium 输入法组合与命令隔离

T324 2026-12-08 启动真实 Runtime、Management 和 Studio。运行 `npm --prefix web/studio run e2e -- --grep 'keeps native Chromium IME composition' --workers=1 --repeat-each=2`，退出 0。由 CDP 启动 Chromium 实际组合输入，核对 Enter 事件同时具有 isTrusted 和 isComposing。匹配的命令保持待选，提交组合文本后再次 Enter 才打开对应工作台动作。另有 T15 的输入上下文单元测试。该证据覆盖浏览器内核路径，Windows/Linux 系统输入法仍按各平台跟踪。日志 `/private/tmp/wf-e182-composition-browser.log`。


## E183 Gateway 来源切换与延迟成员响应

T325 2026-12-08 使用真实双 Gateway、持久双 Worker、mTLS 与 Chromium。测试传输层保留一次旧 Gateway 的真实响应，切换到另一 Gateway 并收到其实际 404。放行旧响应后，新检查器继续保持 404，无旧来源的修订或成员。切回原 Gateway 后显示与当时实际投影修订一致的状态。执行 `WF_STUDIO_MESH_DEBUG_BROWSER=1 go test -count=1 -timeout=4m ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -v`，生产四项均通过。保留服务端限流，测试客户端只对 429 有界等待。日志 `/private/tmp/wf-e183-player-gateway-switch-mtls4.log`。


## E184 附接 Studio 的 Gateway 玩家历史回归

T326 2026-12-08 执行 `make studio-test` 通过，Vitest 9 文件、47 测试。附接 Sandbox 的 Chromium 执行 `WF_STUDIO_MESH_E2E=1 npm --prefix web/studio run e2e -- --grep 'inspects the selected Player Observer and its exact history' --workers=1` 通过。用真实 Gateway 玩家检查修订、观测载荷、中心、成员、只读权限、精确事件过滤与导出。更新较旧的标签断言以验证现有可见 Gateway 主机信息。日志 `/private/tmp/wf-e184-archive-studio-regression2.log`、`/private/tmp/wf-e184-attached-player-history2.log`，浏览器证据 `/private/tmp/wf-e184-attached-player-history2`。


## E186 键位提示和实际回放交互

T327 2026-12-08 在当前源码执行 `npm --prefix web/studio run build` 退出 0。真实 Runtime Chromium 执行 `npm --prefix web/studio run e2e -- --grep 'seeks a recorded Runtime delta|routes configurable Studio shortcuts|IME composition' --workers=1`，三项通过。检查回放双向 Seek 和播放提示，修改图层双绑定后验证提示、实际图层变更和刷新恢复。输入法真实事件隔离在新构建中复验。日志 `/private/tmp/wf-e186-shortcut-hints-build2.log`、`/private/tmp/wf-e186-shortcut-hints3.log`。


## E187 矩形进入和迟滞退出

T328 2026-12-08 执行 `go test -race ./management/local -count=3 -run '^TestRectangularDebugObserverUsesIndependentClosedExitMargins$' -v`，三轮通过。真实 Space 和独立 Management HTTP 验证 8×2 矩形的已知实体位置：既有成员与新候选同时处在闭合外角 (6,3) 时只有既有成员保留，分别越过 y 和 x 边界后收到真实离开；新候选移动到入口角点才进入。正式事件日志包含两次进入和两次离开，实体 ID 和来源准确。日志 `/private/tmp/wf-e187-rectangle-hysteresis4.log`。


## E190 wfctl 真实观测的作用域、超时和取消

T329 2026-12-08 使用可运行的本地 MMO Runtime 和官方 Management HTTP 执行 `go test -race ./cmd/wfctl -count=3 -run '^TestWfctlSpatialObservationScopeAndExitStatus$' -v`，三轮通过。实际观测发布已绑定 World、Space 和 Runtime 实例的非空瓦片初始帧。验证有限成功退出、非法用法与作用域拒绝、查询范围错误、连接后的整体超时，以及收到初始帧后主动取消的退出码 130。HTTP 请求结束后服务端实际停止对应订阅。日志 `/private/tmp/wf-e190-cli-scope-timeout.log`。


## E185 分离持久化 Worker 投影就绪与冷聚合

T330 2026-12-08 在 Apple M4 / Darwin arm64、Go 1.27.1、etcd 3.7.1 的隔离 E181 候选运行。设定 `GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod"`、`WF_STUDIO_DURABLE_PROJECTION_READY=1` 和 `WF_STUDIO_DURABLE_AGGREGATE_ENTITIES=1000000`，运行 `go test -count=1 -timeout=36m ./tests/distributed -run '^TestLargeCommittedSpatialTilesCoverPersistentSpace$' -v`。真实 etcd 接受 1,000,000 行，最终写入修订 41676。两个 Worker 的原生投影状态在写入完成后 26.16566 秒到达相同修订。之后首次聚合仍未在原 12 秒或扩展诊断 45 秒内返回完整全图，退出非零。相同诊断方法在 1,000 行通过，16×16 完整瓦片。日志 `/private/tmp/wf-e185-scope-ready-smoke3.log`、`/private/tmp/wf-e185-scope-ready-million.log`。E185 提交到工作区的变化限于可复现诊断夹具。原生分页候选暂未进入生产代码。


## E188 Studio 全量默认浏览器回归

T331 2026-12-08 从当前源码在隔离工作区执行 `make studio-e2e` 并指定独立本地端口。正式构建和 Chromium 测试成功退出。通过 70 项，原生焦点专用用例依照默认条件跳过 1 项。由真实本地 Runtime、Studio 和浏览器执行，包含新原生 IME、生产方案相关本地 API 兼容、Replay、AOI 和分层地图交互。日志 `/private/tmp/wf-e188-full-studio-e2e.log`。附接 Mesh 及生产 mTLS 由 T325、T326 单独佐证。


## E192 Chromium 原生标签切换取消鼠标捕获

T332 2026-12-08 有界面 Chromium、真实本地 Studio 和 Sandbox MMO。执行 `WF_STUDIO_NATIVE_FOCUS_E2E=1 npm --prefix web/studio run e2e -- --grep 'stops held camera and Runtime movement when Chromium switches tabs' --headed --repeat-each=2 --workers=1`，两轮通过。用原生 Event 的可信标志验证真实失焦。鼠标中键仍按住时，切换标签使已捕获指针释放，返回后旧拖动不再改变实际视口。真实按键控制下，摄像机和玩家也停止并保持停止。日志 `/private/tmp/wf-e192-native-pointer-focus.log`。原生文档可见性和物理触控板分别跟踪。


## E189 百万冷查读取专用取证

2026-12-08 冻结原生候选，仅加本地测试日志，按 T330 参数复跑。真实 etcd 持久化 1,000,000 行，两个 Worker 投影达到修订 41676 后启动首次读取。两次完整耗尽 15 秒内部期限的扫描分别读取 317,440 和 292,864 条，随后从头重试。用户查询未在 12 秒及 45 秒诊断窗口内读取完整结果。日志 `/private/tmp/wf-e189-cold-telemetry-million.log`，候选目录指针 `/private/tmp/wf-e189-cold-telemetry.path`。工程方向保留同修订、原完整性条件及原期限。

## E194 持久双 Worker 一万实体

T333 2026-12-08 指定工作区按 T330 命令运行，实体档位为 10000，通过。独立计数验证完整 16×16 瓦片、权威 Worker 分布、修订 426 和存储谱系。首次全图 89.748791 毫秒，JSON 27,613 字节。日志 `/private/tmp/wf-e194-tile-matrix-10000-worktree.log`。

## E195 wfctl 观察配置验证

T334 2026-12-08 执行 `go test -race ./cmd/wfctl -count=3 -run '^TestWfctlControlsActualDebugObserverOverMutualTLS$' -v`，三轮通过。CLI 拒绝越界采样周期，真实 mTLS 管理服务拒绝无效矩形及冲突修订。每次拒绝后从实际 Runtime 重同步，确认已有配置、修订和成员一致。随后通过同一入口执行正确配置与清理。日志 `/private/tmp/wf-e195-cli-aoi-validation2.log`。


## E193 全量引擎复验

T335 2026-12-08 运行冻结的 E177 工作区 `make verify GO_TEST_TIMEOUT=35m`，退出 0。通过全量普通模式、全量竞态模式及 Go Vet。真实分布式包两轮分别结束于 1172.705 秒、1186.079 秒。工作区复验 `go test -race -short ./...` 及 `go vet ./...` 均退出 0。日志 `/private/tmp/wf-e177-full-verify.log`、`/private/tmp/wf-e193-worktree-short-race.log`，全量退出证据 `/private/tmp/wf-e177-full-verify.status`。隔离性能候选不属于该工作区结果。


## E197 回放滑块键位焦点

T336 2026-12-08 执行实际 Studio 构建和 Vitest，通过。真实 Chromium 执行 `npm --prefix web/studio run e2e -- --grep 'seeks a recorded Runtime delta|records and replays real spatial coverage|routes configurable Studio shortcuts' --repeat-each=2 --workers=1`，六项通过。再单独复跑真实回放完整键位两轮，通过。滑块获得焦点时，左右各跳一帧，Shift 左右跳十帧并钳位，Space 播放或暂停，Home 保留原生跳到首帧。放回实际回放末帧可读取真实已发生的权威跨 Cell，关联导入和完整性测试继续通过。日志 `/private/tmp/wf-e197-replay-range{,-directions,-build,-unit}.log`。


## E196 固定修订的有界并行冷扫描

T337 2026-12-08 Apple M4 / Darwin arm64、Go 1.27.1、真实 etcd 3.7.1、真实双 Worker。沿用 T330 命令，确保 Worker 已到达修订后保留原 12 秒首次查询要求。100,000 行冷查询 242.264667 毫秒，1,000,000 行冷查询 2.212329875 秒。百万全 Space 在存储修订 41676 发布 256 个瓦片及完整 Authority 分布，逐瓦片和独立总数校验通过，响应 28,136 字节。同次真实阶段记录创建 6 分 9.767099625 秒、Worker 就绪 10.853924916 秒。实际日志 `/private/tmp/wf-e196-parallel-range-{100000,million}.log`。这是静态全范围测量。从写入完成立即发起查询的对照继续运行。

T338 2026-12-08 执行有界窗口的真实 etcd 固定修订契约和取消竞态路径。相邻窗口恰好分界的已提交 Key 只归入一个窗口，较晚提交的 Key 不计入旧修订。测试同时验证无效区间、错误存储谱系、压缩后取消和全部读取退出。实际 Worker 测试通过权威迁移、真实失联、同谱系接管和生效 motion 及 Timer 聚合。日志 `/private/tmp/wf-e196-parallel-range-{boundary,cancellation,mesh}.log`。

### 指定工作区即时查询复验

T343 2026-12-08 在指定工作区启用 `GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod"`，执行 `WF_STUDIO_DURABLE_AGGREGATE_ENTITIES=1000000 go test -count=1 -timeout=36m ./tests/distributed -run '^TestLargeCommittedSpatialTilesCoverPersistentSpace$' -v`。未启用投影等待。百万行在存储确认修订 41676 后立即读取，4.632078583 秒取得完整 256 瓦片和独立校验的全 Space 计数，JSON 28,133 字节。原 12 秒冷查门槛通过。日志 `/private/tmp/wf-e196-worktree-original-million.log`。

## E198 完整附接模式浏览器回归

T339 2026-12-08 启动真实 Studio、Gateway、Coordinator 和两台 Worker。执行 `WF_STUDIO_MESH_E2E=1 npm --prefix web/studio run e2e -- --workers=1`，通过 12 项。按环境跳过 1 项边界 Ghost 专用夹具。日志 `/private/tmp/wf-e198-full-attached-mesh.log`。

## E199 托管 AOI 与分布式空间聚合复归

T340 2026-12-08 同一场景启动真实 etcd、Coordinator、mTLS Gateway、两台 Worker。执行 `WF_STUDIO_CHAOS_BINARIES=<managed-bin-dir> go test -race ./scenario/sandbox -count=5 -run '^TestManagedObserverHandoffPreservesRuntimeConfiguration$' -v`，五次通过。通过已绑定存储谱系的真实 Management 查询对照迁移前后的全部 4 个瓦片，确认逻辑总数保持 1、权威由 West 切换至 East。原先在 TargetReady 暂停时加聚合查询，有一次扰动了既有同时配置窗口，保留原始失败日志。正式场景将源侧聚合取样放到迁移开始前，实际 TargetReady 和 AOI 断言保持。

T341 2026-12-08 使用同一执行器运行 `wfctl scenarios run -sandbox-binaries <managed-bin-dir> -id debug-observer-cross-worker-handoff -junit <report.xml>` 和真实 Chromium Test Lab，均通过。JSON 及 JUnit 验证真实迁移和两个聚合断言，浏览器 JSON 同样包含两侧权威统计。日志 `/private/tmp/wf-e199-managed-tiles{,2,-cli,-browser}.log`，报告 `/private/tmp/wf-e199-managed-tiles.{json,xml}`，截图 `/private/tmp/wf-e199-managed-tiles-browser`。


## E203 契约与验收矩阵追踪完整性

T342 2026-12-08 在指定工作区执行 `python3 tools/studio_acceptance.py`、`python3 tools/studio_acceptance.py --interactive` 和 `python3 tools/studio_acceptance_test.py -v`，均退出 0。另复制契约、矩阵和证据到临时目录，在独立样本中删除检查项、删除逐条需求、重复稳定 ID 或替换为不存在的证据。四种异常均被验证工具拒绝。此结果验证需求清单及追踪结构的完整性。各需求的实际实现与运行证据继续使用各自行状态。单测日志 `/private/tmp/wf-e203-acceptance-traceability-test.log`。

## E202 玩家请求采样与 SLG 能力隔离

T344 2026-12-08 执行 `go test -race -short ./profiles/mmo ./management/... ./internal/gateway` 和 `npm --prefix web/studio run build`，退出 0。真实 MMO Profile 配置、成员和跨 Management 响应使用可选 `samplingMode`。候选工作区日志 `/private/tmp/wf-e202-player-sampling-contract.log`。

T345 2026-12-08 使用 Chromium 和真实进程内 Runtime 执行 `npm --prefix web/studio run e2e -- --grep 'shows SLG routing and independent sticky authority|explores one live world from global tiles to a Player Observer revision' --workers=1`。两个测试通过。SLG 的真实实体关联界面仅提供 Debug Observer 并成功创建和关闭，仍完成原有行军。MMO 整合用例在生效配置与成员旁显示按游戏请求采样。日志 `/private/tmp/wf-e202-player-sampling-browser.log`。

T346 2026-12-08 重新构建 `go build -o web/studio/.build/studiod ./cmd/studiod`，运行 `WF_STUDIO_MESH_E2E=1 npm --prefix web/studio run e2e -- --grep 'inspects the selected Player Observer and its exact history' --repeat-each=2 --workers=1`。真实双 Worker Gateway 和 Studio 的源实例、同修订成员及新字段通过。首次候选曾复用老的 Studio 二进制，在 JSON 解码转发时丢失新字段。重新构建后两轮通过。日志 `/private/tmp/wf-e202-player-sampling-mesh{,2}.log`。


## E205 快速缩放的实际资源占用

T347 2026-12-08，Apple M4、Darwin arm64、真实独立 Runtime、Studio 与 Chromium。构建 Go 的 `wfctl` 和 `studiod` 及 Studio Web，执行 `WF_STUDIO_BROWSER_BENCHMARK=1 WF_STUDIO_BENCH_GLOBAL_TILES=1 WF_STUDIO_BENCH_NAVIGATION=1 WF_STUDIO_BENCH_ENTITIES=100000 WF_STUDIO_BENCH_MOVERS=10000 npm --prefix web/studio run e2e -- --grep 'continuous real camera navigation' --workers=1`，退出 0。覆盖常规导航产生的实际订阅换代与取消，另用 12 轮连续拉近和拉远向浏览器送达 192 个可信滚轮事件。快速操作窗口 6.410 秒，聚合请求峰值 1，新增 0，详细 WebSocket 峰值 0。Runtime Tick 从 263 到 391，Goroutine 保持 25，实体总数始终为 100,000，Home 后仍显示完整全图。日志 `/private/tmp/wf-e205-real-rapid-zoom2.log`，保留 [原始运行报告](evidence/rapid-zoom-comparison.json)。数值描述本次参考负载。


## E206 最新持久实现的权限回归

T348 2026-12-08，在指定工作区使用 `GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod"` 执行 `go test -race -count=1 -timeout=6m ./tests/distributed -run '^Test(ProductionCommittedKindTilesRequireScopedDiagnostics|GatewayControlsActualCrossWorkerDebugObserversOverMutualTLS)$' -v`，退出 0。真实 mTLS 双 Worker 持久环境里，授权 Developer 读取对应世界的类型汇总，未授权身份无法收到初始帧或增量数据。断开跨 Worker 副本提供者后实际数据转为不可用。另一独立用例验证 Debug 租约、拒绝边界、对照以及权威迁移后成员清理。日志 `/private/tmp/wf-e206-production-security.log`。

## E207 中英文入口与操作说明

T349 2026-12-08 核对仓库与 Studio 的中英文入口，逐一解析专项文档的相对链接并验证文件存在，执行 `git diff --check` 和 `python3 tools/studio_acceptance.py --interactive`。中英文用户流程、相机与 Keymap、Observer 权限和 CLI、能力与架构、性能实验和证据均有对应入口。功能内容复用 T65–T66、T225–T227、T289 和 T344–T347 测得的适用范围。最终交付报告待总体审查。


## E204 AOI 数值输入中取消当前草稿

T350 2026-12-08 在真实 Sandbox Chromium 复现 Debug 和 MMO Player 两条路径。焦点在数值框时，Escape 留在编辑模式，两项测试均失败。修复统一输入路由后，执行 `npm --prefix web/studio run build`、`npm --prefix web/studio test` 和 `npm --prefix web/studio run e2e -- --grep 'keeps gizmo preview local|gizmo with isolated shortcuts|routes configurable Studio shortcuts|routes scoped Inspector and Timeline keys|seeks a recorded Runtime delta' --workers=1 --repeat-each=2`。47 项单元测试和 10 项浏览器测试通过。两个 AOI 路径从数值框取消后真实 Runtime 修订和配置保持一致，焦点回到地图，现有 Inspector 和事件区域继续打开。命令面板模态、Inspector 和 Timeline 局部键位、实际录制回放也复验通过。日志 `/private/tmp/wf-e204-regression0.log`、`/private/tmp/wf-e204-fixed-{build,unit,regression}.log`。


## E201 持久百万全 Space 的实际浏览器验收

T351 2026-12-08，Apple M4、Darwin arm64、Go 1.27.1、真实 etcd 3.7.1、Coordinator、两台持久 Worker、独立 Studio 与 Chromium。前置 `npm --prefix web/studio ci`、`npm --prefix web/studio run build`，使用 `GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod"`。执行 `WF_STUDIO_DURABLE_AGGREGATE_ENTITIES=1000000 WF_STUDIO_DURABLE_AGGREGATE_BROWSER=1 WF_STUDIO_DURABLE_AGGREGATE_ARTIFACTS=/tmp/committed-browser go test -count=1 -timeout=36m ./tests/distributed -run '^TestLargeCommittedSpatialTilesCoverPersistentSpace$' -v`。Go 和 Chromium 均退出 0。在持久提交修订 41676 下，最后一批写入确认后首次全图查询 4.321659708 秒，低于原验收期限 12 秒。浏览器读取整个 1,024,000 × 512,000 Space，独立核算逐块计数，全部 256 瓦片一致。浏览器同谱系快照 28,135 字节，观测聚合流正文 30,455 字节。整个浏览器用例没有开启详细实体 WebSocket。日志 `/private/tmp/wf-e201-durable-browser-million2.log`，保留 [Chromium 截图](evidence/durable-million-tiles.png) 和 [机器报告](evidence/durable-million-tiles.json)。首次运行在相同真实聚合完成后缺失 Playwright，现有可选夹具在启动任何 Worker 前会检查依赖。

## E208 可信文档不可见及正式玩家输入释放

T352 2026-12-08 执行 `npm --prefix web/studio run build` 和 `npm --prefix web/studio run e2e -- --grep 'trusted document hiding|isolates Player Control' --workers=1 --repeat-each=3`，退出 0。Chromium 实际导航让旧页面收到可信 `visibilitychange`，当时 `document.hidden === true` 而 `document.hasFocus() === true`。没有先收到 Window blur。真实玩家按键获得正速度，旧文档向正常 Studio 端点发出释放请求。同批三次实际浏览器验证分别记录释放请求，独立服务端日志均记录 `keyboard-leave accepted=true`。实际 Runtime 实体速度归零。浏览器销毁旧导航加载器时不提供常规 Playwright 响应回调。采用真实发送记录及独立 Runtime、服务端证据，不改变应用行为。日志 `/private/tmp/wf-e208-real-hidden2.log`。早期原生标签页切换仍用 T235、T332 独立证明可信焦点变化。

T356 同一真实 Chromium 文档隐藏用例连续三轮通过，并保存 `navigation-visibility.json`。通过独立匹配浏览器记录的请求与实例 ID，三个请求均对应服务端已接受的实际释放。浏览器证据 `/private/tmp/wf-e208-real-hidden-proof/*/navigation-visibility.json`，服务端日志 `/private/tmp/wf-e208-real-hidden-proof.log`。

## E209 正式 CLI 世界规模分级

T353 2026-12-08 在指定工作区构建 `go build -o /tmp/wfctl ./cmd/wfctl`，运行 `/tmp/wfctl benchmark run -aggregate-phases -entities N -visible 100 -movers 100 -consumers 1 -duration-ms 2000 -interval-ms 250 -seed 1`，设 N 为 1000、10000、100000、1000000。百万档加 `-allow-million-entities`。四次实际命令均退出 0。专用空间瓦片阶段各取 8 次真实 Management 聚合读样本，共 32 次。报告 `/private/tmp/wf-e209-cli-tier-{1000,10000,100000,1000000}.json`。负载是本地时长受限的同种子比较。持久式与真实浏览器的规模证据分别独立记录。


## E210 共享场景校验固定 Mesh 的部分覆盖

T354 2026-12-08 使用 `make studio-chaos-binaries` 构建隔离进程包，执行 `WF_STUDIO_CHAOS_BINARIES=<bundle> go test -race ./scenario/sandbox -run '^TestManagedFixedMeshVerifiesActualPartialCoverage$' -count=3 -v`，三轮退出 0。实际进程依次确认完整 2 个、East 停止后部分 1 个、East 新代际重新填充后完整 2 个逻辑实体。只在部分阶段报告 East 缺失。核对两个 Worker 的实际页面各有一个源、主机和实例来源正确，逐 Tile 计数准确，事后四个进程实例均退出且数据目录清除。日志 `/private/tmp/wf-e210-fixed-coverage-go.log`。

T355 同一共享执行器使用 `go run ./cmd/wfctl scenarios run -sandbox-binaries <bundle> -id fixed-mesh-spatial-coverage -junit <report.xml>` 通过，保留 [正式 JSON 报告](evidence/fixed-mesh-coverage.json) 和 [JUnit 报告](evidence/fixed-mesh-coverage.junit.xml)。在真实 Chromium Test Lab 中，以 `WF_STUDIO_CHAOS_E2E=1 WF_STUDIO_CHAOS_BINARIES=<bundle> npm --prefix web/studio run e2e -- --grep 'actual fixed Mesh coverage|actual Debug Observer configuration across Worker handoff' --repeat-each=2 --workers=1` 实际验证新场景和已有持久权威迁移，四项通过。日志 `/private/tmp/wf-e210-fixed-coverage-browser.log`。


T357 2026-12-08 在指定工作区执行 `WF_STUDIO_CHAOS_BINARIES=<bundle> go test -race -count=1 -timeout=12m ./cmd/wfctl ./scenario/...`，正式 CLI、场景框架、负载、隔离真实进程场景以及标准场景均退出 0。日志 `/private/tmp/wf-e210-command-scenario-full-race.log`。分级、mTLS 和浏览器场景的端到端证据分别见 T334、T341、T348、T353、T355。


## E211 完整浏览器回归与可信按键重复

T358 2026-12-08，从冻结工作区执行 `make studio-build`、`make studio-test` 和 `npm --prefix web/studio run e2e -- --workers=1`。真实 Chromium 默认套件 71 项通过，按设计跳过的有界面原生焦点用例另见 T332。47 项 Vitest 及 Go Studio 套件通过。真实浏览器在地图发出同一物理键的 down/repeat/repeat/up，采集到可信的 `false,true,true` 重复状态。Keymap 自定义图层动作只切换一次，命令面板调用同一动作再次切换。日志 `/private/tmp/wf-e211-full-browser{,-build}.log`、`/private/tmp/wf-e211-full-studio-test.log`。

T359 使用 T351 的相同实际浏览器夹具及万实体档复验持久双 Worker 的全图采样，正式 Runtime 能力里的各 Worker Tick 在地图标题明确标明。全图仍显示 256 瓦片和 10,000 实体，浏览器无详细实体连接。日志 `/private/tmp/wf-e211-durable-cadence.log`。


## E213 持久双 Worker 双浏览器持续观测

T360 2026-12-08，在 T351 持久夹具上改用 10,000 个静态实体并设置 `WF_STUDIO_DURABLE_AGGREGATE_STABILITY_SECONDS=120`。两个真实 Chromium 页中，一个保持聚合，另一个往返全图与真实详细实体。实际报告 121.996 秒、65 次切换、65 个含实体的详细基线、零详细协议错误。两个页面退出后，Studio 实际遥测的聚合与详细连接均归零。两个 Worker 的持续阶段各推进 2,420 个 Tick，报告中 Tick 失败数始终为 0。最后 West/East 的 Goroutine 均为 42。Worker CPU、RSS、Tick 耗时和 Tick Lag 以原始值保留。有约 15 秒同一进程的无 Studio 消费者对照。这个样本覆盖静态实体与客户端换代。日志 `/private/tmp/wf-e213-durable-stability.log`；见 [原始数据](evidence/durable-observation-stability-10k.json)。


## E214 真实工作台跨输入域回归

T361 2026-12-08 执行 `npm --prefix web/studio run e2e -- --grep 'routes configurable Studio shortcuts|gizmo with isolated shortcuts|seeks a recorded Runtime delta' --workers=1 --repeat-each=2`，通过 6 项。真实地图实体过滤框输入 WASD，实际视口保持原中心。坐标模态打开后底层地图动作及绑定图层动作不响应。Player AOI 数值框按住 D 时无场景指令，独立实际实体速度保持为零。真实录制的事件搜索框接收 Space，暂停状态和帧位置不变；焦点转到滑块时 Space 正常切换。日志 `/private/tmp/wf-e214-context.log`。


## E200 固定修订并行扫描后的引擎全量回归

T362 2026-12-08 使用包含 E196 并行固定修订扫描的冻结工作区，执行 `make verify GO_TEST_TIMEOUT=35m`，退出 0。普通全量 Go 测试、竞态全量和 `go vet ./...` 均通过。真实多进程分布式包用时分别为 1169.038 秒和 1106.205 秒。日志 `/private/tmp/wf-e200-post-shard-full-verify.log`。后续共享场景变更另有 T357 的真实进程竞态验证。最新默认浏览器回归见 T358。


## E215 生产 Player AOI Trace 的来源回链

T363 2026-12-08，候选工作区执行 `WF_STUDIO_MESH_DEBUG_BROWSER=1 go test -race -count=1 -timeout=6m ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -v`，退出 0。实际 etcd、两个 Worker、两个启用 Trace 的 Gateway、生产模式 Studio 和 Chromium 通过四个用例。玩家操作员提交收缩后，从同一修订的真实游戏观察结果核对成员和观测正文。当前部署未返回 Worker 候选正文，界面显示 Unavailable。获得 Trace 诊断权限的 Developer 打开同一 Gateway 来源的真实配置事件，进入相同 TraceID 的 `mmo.observer.configure` Span，并回到同一玩家和来源过滤的事件列表。玩家操作员的 Trace 直连仍获 403。原始结果 `/private/tmp/wf-e215-player-aoi-trace2.log`，浏览器产物 `/private/tmp/wf-e215-player-aoi-trace-artifacts2`。


## E216 同一 Sandbox 世界连续观察、编辑、重连和复验

T364 2026-12-08，Apple M4 / Chromium，在使用实际 MMO Runtime、Studio 和独立 Management 请求的候选工作区，先执行 `npm --prefix web/studio run build`，再于 `web/studio` 执行 `./node_modules/.bin/playwright test live.spec.ts -g 'explores one live world' --repeat-each=2 --workers=1`。两个通过，退出 0。真实动作包括 Home 和全图 256 块、转进详情、查找、F、T、预览不修改运行时、配置修订 1→2、可见集合变为玩家本身、Native Leave 及 Trace。读取改前改后 Runtime 投影耗时，主动关闭一次真实代理观察流，随后从真实上游重新建立并保留修订 2，取消新的编辑且未写入。导出实际已接受配置，交由独立 wfctl 运行同一声明并输出 [JUnit](evidence/world-exploration-scenario.junit.xml)。最后卸载，浏览器移除画布，原实例 Player 读返回 404。单进程未提供 Worker Ghost 与跨 Worker 字节数据。真实跨 Worker 比较与生产 Trace 有独立回归。

[AOI 画面](evidence/world-exploration-aoi.png) · [Trace 画面](evidence/world-exploration-trace.png) · [导出场景](evidence/world-exploration-scenario.json)。原始浏览器结果 `/private/tmp/wf-e216-integrated.log`。


## E219 十万实体真实持久集群五分钟观测

T365 先在未启用 `replica_spatial_index` 的隔离双 Worker 原生 etcd 夹具复现。十万实体全图 256 瓦片通过。切换到较窄详情时，Worker 无索引路径按全投影人口扣费，返回 `budget_exceeded`。原始负向证据 `/private/tmp/wf-e213-durable-stability-100k.log`。在该测试的持续详情模式复用现有 Worker 副本空间索引，保持实体、瓦片及请求上限。采用：

```bash
GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" \
  WF_STUDIO_DURABLE_AGGREGATE_ENTITIES=100000 WF_STUDIO_DURABLE_AGGREGATE_BROWSER=1 \
  WF_STUDIO_DURABLE_AGGREGATE_STABILITY_SECONDS=300 \
  go test -count=1 -timeout=14m ./tests/distributed -run '^TestLargeCommittedSpatialTilesCoverPersistentSpace$' -v
```

Apple M4、Darwin arm64、Go 1.27.1、真实 etcd、Studio 和 Chromium，退出 0。全图基准覆盖 100,000 实体、256 瓦片，瓦片 JSON 27,875 B。持续样本 302.461 秒，两浏览器，139 次真实聚合和详情切换，139 份非空详情基线，流错误 0，结束时两类服务端连接均为 0。每个 Worker 在观察起止间完成 401 次 Tick，计数失败 0。RSS 在起止之间由 179,257,344→183,975,936 B（West）与 157,712,384→160,940,032 B（East），采样起止 goroutine 分别保持 41 和 39。该布置为静态密集点且 Worker 基线 Tick 已饱和，15 秒空载窗口和完整观察窗口不能建立生产吞吐阈值。日志 `/private/tmp/wf-e213-durable-stability-100k-indexed.log`，[完整样本](evidence/durable-observation-stability-100k.json)。


## E217 Action Registry 的执行策略与权限提示

T366 2026-12-08，候选工作区执行 `npm --prefix web/studio run build` 和 `npm --prefix web/studio test`，退出 0，48 项 Vitest 通过。真实 Chromium 运行 `./node_modules/.bin/playwright test live.spec.ts -g 'routes configurable Studio shortcuts|Player Control|drags and applies the real Player Observer' --workers=1`，四项均通过。确认动态加载的快捷键、生产玩家 AOI 确认提示、真正的按键 repeat 只切换一次图层、按住及释放实际 Sandbox 玩家控制，以及 Runtime AOI 提交。第一次同候选额外验证真实指针 Modal 释放，共五项通过。来源权限仍走原控制入口，生产实际权限、直连拒绝和确认见 T348、T363。日志 `/private/tmp/wf-e217-action-contracts2.log`、`/private/tmp/wf-e217-action-contracts-unit2.log`。


## E218 真实 Apple Metal 的 Studio 生命周期

T367 2026-12-08，Apple M4、Chromium 159.0.8154.6。运行 `WF_STUDIO_STABILITY_GPU=metal WF_STUDIO_BROWSER_STABILITY_EXPLORATION=1 WF_STUDIO_BROWSER_STABILITY_WORLD_SWITCH=1 make studio-browser-stability WF_STUDIO_BROWSER_STABILITY_SECONDS=300` 所含构建和单浏览器用例，退出 0。CDP 同时确认 Apple 驱动、Metal canvas、GPU 合成与光栅化启用。实际 Runtime 环境 302.299 秒，87 次重连和工作区卸载，轮换两个真实场景，验证全图与详情、平移、Debug Observer 操作、Keymap、记录、回放和释放。记录达到 240 帧上限。每轮结束真实地图 WebGL context、画布及两种流均为 0，浏览器监听数均为 186。观测到 87 个可信地图 context-lost，采样池无丢失。三个 29 样本窗口的 GPU 进程 RSS 中位数分别为 106,283,008、88,653,824、86,278,144 B。浏览器 JS 清理后的堆中位数分别为 13,578,648、13,976,252、14,037,740 B。窗口内堆增量逐段放缓。GPU 进程 RSS 属于浏览器进程，未单独归因至显存分配。原始浏览器结果 `/private/tmp/wf-e218-metal-stability.log`，[完整 CDP、OS、运行时报告](evidence/browser-metal-stability.json)。


## E222 独立实体标签和服务端瓦片边界

T368 2026-12-08，候选工作区 `npm --prefix web/studio run build` 后在 `web/studio` 执行 `./node_modules/.bin/playwright test live.spec.ts -g 'toggles bounded labels' --repeat-each=2 --workers=1`。运行真实 Sandbox Runtime 和 Chromium，两轮通过，退出 0。详情地图图层绘制六个真实实体 ID，关闭后全部隐藏。全图通过 Action Registry 的 Command Palette 开启边界，绘制真实采样的 256 块边界，包括空块。关闭后仍保留同一服务端全图统计。Pixi 文本池最多保留 32 个标签，密集视口只显示已选中实体的标签。原始结果 `/private/tmp/wf-e222-map-layers.log`，[实体标签](evidence/runtime-entity-labels.png) · [瓦片边界](evidence/runtime-tile-boundaries.png)。


## E223 可复现证据归档和 CI 校验

T369 在 2026-12-08 的候选及指定工作区运行 `python3 tools/studio_acceptance.py --interactive --verify-artifacts`、`python3 tools/studio_acceptance.py` 及 `python3 -m unittest discover -s tools -p studio_acceptance_test.py -v`。专项与既有契约各通过，11 项验证器测试通过。候选验收 12 个归档，指定工作区加入真实图层截图后校验 14 个。文件关联真实验收段落，SHA-256 验证归档内容。自动化负向验证篡改和相对路径逃逸均被拒绝。保守保留暂存目录日志作为现场补充，主要报告、截图与场景工件放在仓库。持续验收名单以正式文档及矩阵中真实测试命令为准。

[证据清单](evidence-manifest.json)


## E225 万实体详细视口中的标签预算与 Metal 批次

T370 2026-12-08，候选工作区使用既有 `studio-browser-benchmark` 构建入口，设置 `WF_STUDIO_BROWSER_BENCHMARK=1 WF_STUDIO_BENCH_ENTITIES=100000 WF_STUDIO_BENCH_WIDE=1 WF_STUDIO_BENCH_LAYOUT=clustered WF_STUDIO_BENCH_MOVERS=10000 WF_STUDIO_BENCH_BATCHES=1 WF_STUDIO_BENCH_GPU=metal`，运行 `playwright test --grep 'submits visible live entities' --workers=1`。真实独立 Runtime、Studio 和 Chromium，退出 0。真实万实体宽视口启用标签时只绘制已选中的一个实体标签，清除后无标签。实际 Metal 三角索引指令仍达到 60,036 项，关闭实体后同探针最大 36 项。CDP 未截断渲染工作，GPU 内部耗时由独立指标解释。日志 `/private/tmp/wf-e225-wide-label.log`，[实际 WebGL 批次](evidence/wide-viewport-metal-submissions.json)。


## E228 验收引用唯一性

T371 2026-12-08，运行 `python3 tools/studio_acceptance.py --interactive --verify-artifacts`、原契约 `python3 tools/studio_acceptance.py` 和 `python3 -m unittest discover -s tools -p studio_acceptance_test.py`。修正有歧义的历史证据编号，保持实际命令、现场输出和需求状态。完全相同的 T278 记录保留一份。新增重复编号的负向测试。两个矩阵及 12 个验证器测试通过。


## E226 大坐标 Camera 和 Cursor 的读数

T372 2026-12-08，候选工作区执行 `npm --prefix web/studio run build`，再于 `web/studio` 执行 `WF_STUDIO_LARGE_COORDINATE_E2E=1 ./node_modules/.bin/playwright test --repeat-each=3 --workers=1`。启动真实独立 worldd 大偏移 Space、Studio 和 Chromium，三轮通过，退出 0。相机读数为 `1000000500000, -1999999875000`，在实际实体重新聚焦后为 `1000000500000, -1999999874999`。验证键盘缩放后的真实读数、鼠标映射、移出后清空、真实标记命中及书签恢复。早期冷启动与渲染交接等待不足的现场证据保留于前两份日志。最终用例在真实订阅、相机状态及渲染帧就绪后点击，未增加运行时重试或减少断言。最终日志 `/private/tmp/wf-e226-coordinate-readout3.log`。


## E224 十万持久实体的成对观察成本

T373 2026-12-08，在使用自然运行的真实 worldd 两 Worker、原生 etcd、Studio 和 Chromium 的候选工作区运行 T365 命令，另加 `WF_STUDIO_DURABLE_AGGREGATE_PAIRED_BASELINE=1`，持续观察改为 `WF_STUDIO_DURABLE_AGGREGATE_STABILITY_SECONDS=90`，Go 测试超时 12 分钟。测试退出 0。每个 Worker 在空载 / 活跃 / 清理后三阶段分别完成 124 / 57 / 124 次 Tick。实际墙钟窗各约 90 / 92 / 90 秒，约 1.38 / 0.62 / 1.38 Tick/s。两个真实浏览器运行 32 次详细快照及全图切换，0 错误，最后两类流归零。观察前和之后 Runtime 执行环境一致。保留 [成对原始报告](evidence/durable-observation-paired-baseline.json)，日志 `/private/tmp/wf-e224-indexed-paired.log`。该次数据揭示开销，未用作已通过的吞吐预算。

T374 同日尝试复用现有固定模式修订 Hint 与 Marker Watch 选项。浏览器功能断言通过，但十万档每 Worker 仍约 0.56 Tick/s，且不同窗口间波动明显。仅隔离试验启用这些选项，未调整交付配置。日志 `/private/tmp/wf-e220-marker-watch2.log`。

T375 同日真实 Worker 的现有 loopback ops 采样，分别记录四秒 CPU 样本与完整 Tick 阶段指标。可复现命令使用 T365 的原生 etcd 夹具，在 Worker 启用 `-ops-listen 127.0.0.1:<port> -pprof`，用独立诊断客户端读取 `/metrics` 和 `/debug/pprof/profile?seconds=4`。最终隔离测试退出 0。West 181 次采样累计 41.377990617 秒，发布累计 0.415263248 秒。East 188 次采样累计 45.131419627 秒，发布累计 0.384703623 秒。使用 Go 自带源码入口 `go run cmd/pprof -top -cum -nodecount=20 <profile>` 解码两份真实 CPU 样本。Worker `WorkIndex.ListForTick` 累计 CPU 样本 West 550 ms、East 510 ms，分别占各样本约 24.12% 和 23.72%。阶段墙钟结果仍以 Runtime 指标为准。[西 Worker CPU](evidence/worker-tick-west.cpu.pb.gz) · [东 Worker CPU](evidence/worker-tick-east.cpu.pb.gz)。日志 `/private/tmp/wf-e227-worker-profile2.log`。


## E230 默认地图键位和有限选择

T376 2026-12-08，启动真实 Sandbox Runtime 和 Chromium，执行 `playwright test live.spec.ts -g 'applies the default camera keys' --repeat-each=3 --workers=1`，三次通过，退出 0。使用相机世界坐标核对物理 W、方向键、Shift 加速、Alt+W 精细调节、等号及减号缩放、Home、G 定位、按当前平台的 Cmd/Ctrl+A 选择加载的六个实体，Escape 清除，问号显示快捷键帮助。修饰键比较按实际帧隔归一化。浏览器保留 Alt+D 地址栏规则。原始结果 `/private/tmp/wf-e230-default-navigation3.log`。


## E229 持久聚合修订复用实验

T377 2026-12-08，Darwin arm64、M4、etcd 3.7.1 原生 gRPC。候选版在范围观察前读取线性一致拓扑修订，同一存储修订复用保留采样。按 T373 流程使用真实十万实体、两持久 Worker 和两 Chromium 执行三段约 90 秒的成对负载。整体退出 0。每 Worker 的尝试次数为 171 / 43 / 124 次，活跃段完成 28 次全局与细节切换，细节错误为 0，关闭后两类流都为 0。活跃段 0.469 tick/s，低于 T373 的 0.622 tick/s。本实验未证实系统整体吞吐改善，候选代码留在隔离工作区。原始结果 [修订复用成对观察原始数据](evidence/durable-observation-revision-reuse-candidate.json)。

## E233 现有紧凑持久化浏览器试验

T378 2026-12-08，环境沿用 T377，候选夹具使用已有的紧凑页、页保护与带戳冷清单重用，十万实体、两 Worker，使用 60 秒观测窗口。全范围聚合返回 256 Tile、27,874 JSON 字节，首次查询 2.800989625 秒，真实 Chromium 全范围与零细节流测试通过。第二个真实浏览器实验放大到已知坐标后，5 秒内未收到包含实体的细节基线，`TestLargeCommittedSpatialTilesCoverPersistentSpace` 退出 1，成对性能数据不可用。原始输出 `/private/tmp/wf-e233-compact-observation.log`。保持门槛，候选配置未进入项目。复现时在大规模持久化测试夹具启用 `StickyMotionPages`、`StickyMotionMarkerDelta`、`StickyMotionBaseHints`、`StickyMotionPageGuards`、`StickyMotionPageWireV2`、`StickyMotionLargePageGuardBatch`、`StickyMotionWidePages`、`StickyMotionRosterStamp`、`StickyMotionShardedColdRoster`、`StickyMotionGuardReuse`、`StickyMotionScalarColdInventory`、`StickyMotionStampedColdReuse` 和 `StickyMotionStampedScopeReuse`，按 T373 执行，`WF_STUDIO_DURABLE_AGGREGATE_STABILITY_SECONDS=60`。


## E234 当前选择集合框选定位

T379 2026-12-08，Darwin arm64，`npm --prefix web/studio run test` 49/49，`npm --prefix web/studio run build` 退出 0。真实 Sandbox 和 Chromium 用 `npm --prefix web/studio run e2e -- --grep 'applies the default camera keys' --repeat-each=3 --workers=1` 三次通过。工具栏和 Shift+F 为同一作用，六个实际实体产生相同的相机中心和缩放。单独按 F 保留当前缩放，已有占用 Shift+F 的版本化用户改绑继续生效。输出 `/private/tmp/wf-e234-group-fit-{unit,build,browser}.log`。


## E236 聚合与详细视口全选预算

T380 2026-12-08，Apple M4、Darwin arm64。使用 E122 的百万静态单 Runtime 配置和真实 Chromium，`--grep 'observes every tile of a real large Runtime' --workers=1` 退出 0。全图包含 256 瓦片，按平台主修饰键+A 未产生选择、实体详情请求或详细 WebSocket。在 E225 的十万聚簇世界和一万实时实体宽视口中，实际 Metal Chromium 使用相同快捷键，界面选择 512 个实体，浏览器仅请求一个不同实体的精确详情。Escape 清除集合。两次宽视口测试均退出 0，最后一次附原始计数。产物 [百万聚合](evidence/million-world-aggregate-selection.json)、[万实体详情](evidence/wide-viewport-bounded-selection.json)。


## E235 默认完整浏览器回归

T381 2026-12-08，冻结工作区以 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 为基础，含 E234 选择集合定位及其浏览器测试。Darwin arm64、真实独立 Runtime、Sandbox 及 Chromium。执行 `WF_STUDIO_SANDBOX_PORT=18947 WF_STUDIO_ATTACHED_PORT=18948 WF_STUDIO_RUNTIME_PORT=18949 make studio-e2e`，退出 0，73 项通过，1 项为独立 headed 双窗口焦点验收入口，见 E192、E208。日志 `/private/tmp/wf-e235-full-browser.log`，独立退出值 `/private/tmp/wf-e235-full-browser.code`。

## E238 当前地图层级状态

T382 2026-12-08，执行产品构建和 `npm --prefix web/studio run e2e -- --grep 'toggles bounded labels and real Runtime tile boundaries' --workers=1 --repeat-each=2`，构建退出 0，真实 Sandbox 浏览器两次通过。状态栏通过可访问名称定位。在详细图层展示实际加载的六个实体和 Explore 模式，切换聚合后显示真实第 4 层和 256 个瓦片，并移除详细实体计数。初次用例把工作区内页脚当成顶层 contentinfo，定位失败。最终用例按新增的可访问分组定位。日志 `/private/tmp/wf-e238-map-lod-status2.log`。


## E248 仓库、能力审计和矩阵契约复核

T383 2026-12-08，冻结基线 Git 修订为 `7641c56a1504be6f00226e99f5b2476d0e1605cb`。在指定工作区检查 `git status --porcelain=v1`、`rg --files -g AGENTS.md`、根约定、中英文 README、原 Studio 架构、契约、交付报告、性能与历史证据，核对 ADR 018–025、Runtime World/Space 和 Profile、Management 适配器、Studio Server、Load Lab 与浏览器实际入口。界面输入按真实 E18、E216、E235 对照。审计结论和未验范围见 [能力审计](capability-audit.md)。这是审计过程验收，各功能测试独立追踪。

T384 同日执行 `python3 tools/studio_acceptance.py`、`python3 tools/studio_acceptance.py --interactive --verify-artifacts`、`PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tools -p 'studio_acceptance_test.py'` 和 `git diff --quiet HEAD -- docs/studio/acceptance-matrix.md`。全部退出 0，12 项工具测试通过。校验强制需求原文锚点、唯一编号、结构列、七种合法状态、证据编号、证据摘要与独立原矩阵。日志 `/private/tmp/wf-e248-acceptance-tooling.log`，原矩阵结果 `/private/tmp/wf-e248-original-matrix.json`。


## E237 十万持久实体静态双浏览器对照

T385 2026-12-08，按 T373 的原生 etcd 两 Worker 夹具和十万实体实验，增加 `WF_STUDIO_DURABLE_AGGREGATE_OBSERVATION=aggregate-only`。Baseline、两个静态全图 Chromium 和释放后窗口均约 90 秒。整体退出 0。每 Worker 的 Tick 尝试次数分别为 143、114、150，对应约 1.588、1.267、1.666 tick/s。两个浏览器在活跃窗口共同保持两个瓦片流，累计详细连接、详情失败和采样帧均为 0。释放后瓦片流计数为 0，详情流遥测未生成。端点差、采样区间差加总和独立 jq 核算一致。基线与活跃窗口的 Tick 频率下降约 20.3%，T373 的连续切换为另一次真实运行，降幅更大。结论仍限该参考主机与单次成对窗口。首次静态试验错误地要求不存在的详情遥测为 0，退出 1。复验读取原生缺测并同时从两个真实浏览器强制断言细节连接为 0。原始记录 [静态全图成对对照](evidence/durable-observation-stationary-aggregate.json)。


## E239 命令面板备用键及真实图层动作

T386 2026-12-08，执行 `npm --prefix web/studio run test` 50 项通过，`npm --prefix web/studio run build` 退出 0。实际 Studio、附接 Runtime、Sandbox 和 Chromium 中检查 Ctrl/Cmd+K 与 F2、焦点恢复、Shift+Escape 取消真实 AOI 草稿或释放玩家控制。MMO 的 AOI、Cell、Chunk、Authority、Ghost、Density 及 SLG 的路线分别通过命令面板和可发现的图层控件。真实浏览器四个用例全部通过。保留浏览器的 Ctrl/Cmd+Shift+P，旧 F2 用户绑定保留，Ctrl/Cmd+K 的冲突检验继续生效。日志 `/private/tmp/wf-e239-f2-{unit3,build2,browser}.log`。


## E240 原生 Observer 配置操作标识

T387 2026-12-08，按 `go test -race -short -count=1 ./engine/world ./engine/profile ./profiles/mmo ./management/local ./management/gateway ./management/v1 ./internal/runtimeevents` 执行，退出 0。实际本地 Runtime 与 HTTP 读出同一配置及 Enter 的同一操作标识，独立的冲突和非法参数拒绝使用不同标识，未限定 Observer 的通用查询省略该字段。日志 `/private/tmp/wf-e240-observer-operation-race.log`。

T388 同日执行 `WF_STUDIO_MESH_DEBUG_BROWSER=1 go test -count=1 -timeout=5m ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS$' -v`，退出 0。真实持久双 Worker、双 Gateway、etcd、mTLS 和四项 Chromium 场景通过。Gateway Debug 配置与同次采样的 Enter 共享操作标识，独立拒绝各自可区分，未授权调用仍无历史。生产 MMO Player 配置原生事件、HTTP 与浏览器事件详情展示同一标识，并保留 Trace 回链。早期两轮分别观察到 UA 地图最后视口仍覆盖边界和实际 HTTP 429。最终夹具加足缩放，以原渲染范围验证实际成员，同时保持原权限、确认和状态码规则。负向 HTTP 探针仅在收到明确 429 时等候并重试。实际 Reset 保留单次用户操作、确认及 HTTP 200 硬断言。日志 `/private/tmp/wf-e240-observer-operation-mtls3.log`。语义见 [ADR 026](../decisions/ADR-026-observer-operation-correlation.md)。


## E250 真实原生 watch 方案的静态对照

T389 2026-12-08，候选保留同一修订短路；存储有新修订时使用有界原生 watch 读取变动并由拓扑点证明，不支持的历史退回原读取。按 T385 的真实十万实体、两持久化 Worker 及两 Chromium 测试，三个阶段均约 90 秒。全图和持续观测两个浏览器测试通过，集成退出 0。每 Worker 在空载、静态聚合、释放后尝试 190、148、110 次 Tick。活跃阶段约 1.642 tick/s，相对本次初始约 2.111 tick/s 低 22.2%。恢复段约为 1.222 tick/s。与 T385 的 1.588、1.267、1.666 tick/s 比较，空载基线在不同方向波动，无法将差异归因于候选。记录全部窗口，保持原门槛，候选留在隔离工作区。命令同 T385，日志 `/private/tmp/wf-e250-spatial-watch.log`，[原始报告](evidence/durable-observation-watch-candidate.json)。


## E254 原生瓦片流慢读与重同步

T390 2026-12-08，`go test -race -count=3 ./management/local -run '^TestStalledManagement(EventTransportDoesNotPauseLiveSimulation|TileTransportKeepsRuntimeLive)$' -v` 退出 0。每项三次。真实 HTTP 管理处理器通过无缓冲传输接收瓦片起始快照，测试客户端停止读取。原生写截止在约两秒触发，期间实际 Space 仍推进约 100 Tick。真实实体在阻塞期间跨瓦片移动，随后独立 HTTP 新订阅收到新代次、序号 1 和正确的新位置。共用传输验证同样保留现有原生事件慢读与日志缺口测试。日志 `/private/tmp/wf-e254-stalled-tile2.log`。


## E251 紧凑持久化的详情故障分层诊断

T391 2026-12-08, Darwin arm64、etcd 原生 gRPC、真实双 Worker。用 E233 的紧凑候选夹具启用 `WF_STUDIO_DURABLE_PROJECTION_READY=1`，确认两个 Worker 投影到达已封存权威修订，随后在真实 Management API 查询内部已有参考坐标附近的有界详情。执行 `go test -count=1 -timeout=6m ./tests/distributed -run '^TestLargeCommittedSpatialTilesCoverPersistentSpace$' -v`，分别设置 `WF_STUDIO_DURABLE_AGGREGATE_ENTITIES` 及 `WF_STUDIO_DURABLE_AGGREGATE_COMPACT=1`。两个档位退出 0。千实体返回 4 条详情，West 投影计数 501。十万实体返回 391 条详情，West 投影计数 50,000。两档全图统计仍与参考瓦片分别核对。已确认紧凑 Runtime 在投影就绪后的直接详情正确。E233 的浏览器切换问题与成对性能仍需分别复验。日志 `/private/tmp/wf-e251-compact-projection-{1000b,100000b}.log`。


## E252 缓存瓦片范围与详情预算

T392 2026-12-08，`npm --prefix web/studio run test` 与构建退出 0。相同数据和作用域内使用最近、仍保留且完整覆盖当前视口的真实聚合页作预算上界；页面无完整覆盖时由 Runtime 继续按现有详情预算拒绝超额查询。比较完全、局部和最新恰为空的情况。真实 Chromium 的小窗口与延后实际 Tile 响应、保留样本五秒到期及恢复测试均通过。日志 `/private/tmp/wf-e252-cached-viewport-{unit,build,browser}.log`。

T393 同日按 T380 的单机 Runtime 构建。参数为 `WF_STUDIO_BROWSER_BENCHMARK=1 WF_STUDIO_BENCH_GLOBAL_TILES=1 WF_STUDIO_BENCH_ENTITIES=100000 WF_STUDIO_BENCH_MOVERS=0`。运行 `playwright test --grep 'keeps dense viewports aggregated' --workers=1 --repeat-each=2`，退出 0。真实 Runtime 先返回过密的聚合结果，再实际拒绝过大的详细视口，缩小到真实密集区域后显示正确的实体。初试鼠标的亚像素位置在全图倍率下将视口偏出真实实体带，最终用已知 Runtime 坐标居中并使用浏览器原生中心缩放保持观测目标。原预算与非空实体检查保留。原始输出见 [dense-viewport-cached-lod.log](evidence/dense-viewport-cached-lod.log)。

## E253 大坐标的原生亚像素滚轮

T394 2026-12-08，构建真实独立大坐标 Runtime 和 Studio，运行 `WF_STUDIO_LARGE_COORDINATE_E2E=1 npm --prefix web/studio run e2e -- --grep 'explores a real sparse Space' --workers=1 --repeat-each=3`，三次通过退出 0。实际 Chromium 派送 `isTrusted`、deltaY 为 0.75 且以 CSS 像素计的向外缩放，在万亿坐标下验证相机移动、指针下世界坐标误差小于 0.002 世界单位。用例并复验布局切换、原生命中、书签、选择和移动指针离开后的坐标回收。在放大上限时测试允许的缩小方向。迹线有了相机实际数值，避免读取两位指数显示文本的舍入。原始输出见 [large-coordinate-fractional-wheel.log](evidence/large-coordinate-fractional-wheel.log)。触控板实机另列。


## E255 应用当前原生观察器与浏览器交互后的先行回归

T395 2026-12-08，源码以基线 `7641c56a` 加 E254 块后工作区冻结，Go 1.27.1、Darwin arm64。执行 `make studio-test`、`go test -short -count=1 ./...`、`go test -race -short -count=1 ./...` 和 `go vet ./...`，四个命令退出 0。原始输出在 `/private/tmp/wf-e255-{studio-test,go-short,go-race-short,go-vet}.log`。冻结点早于 E252 和后续补测的合入，最新端到端复验另列。

## E258 稀疏与密集 World 的跨层级独立计数对照

T396 2026-12-08 在真实 `world.Space` 运行 `go test -race -count=3 -v ./engine/world -run '^TestSpatialTilePyramidMatchesIndependentReferenceAcrossSpaceShapes$'`，三次退出 0。测试覆盖 128 × 32 的负坐标稠密图（1,000 个实体）和 1,048,576 × 524,288 的稀疏非正方形图（37 个实体）。独立整数法直接计算五层每格逻辑与配置类型计数，不使用 Runtime 计算的瓦片边界、实体集或 Count 接口作预期。先验证真实生成，再验证移除与大距离同时跨越 Cell 及多级瓦片，核对实际 Authority 变更。根计数、每个瓦片以及类型计数均匹配。日志见 [tile-reference-race.log](evidence/tile-reference-race.log)。[设计决策](../decisions/ADR-019-space-relative-spatial-tiles.md) 给出五种备选与读锁边界。


## E257 持久化聚合的已知存储修订滞后

T397 2026-12-08，Go 1.27.1、Darwin arm64、etcd 3.7.1，使用 `GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod"`，`go test -race -count=1 ./internal/authority ./management/worker ./management/v1` 与内部定向竞态均退出 0。启动真实 etcd、两个 Worker 和 Management，执行 `go test -count=1 -v -timeout=12m ./tests/distributed -run '^TestCommittedSpatialTilesKeepOneEntityAcrossHandoffAndOutage$'`，退出 0。真实 West 源发布移交后修订才验证该源的聚合滞后已追平；同时保留 Ready、Commit、East 失联、权威过滤和 Cell Census 的原先断言。测试隔离已验证无快照、七个修订差、追平和过期。日志 `/private/tmp/wf-e257-revision-lag-{unit,race,mesh}.log`。

`spatial.tiles.committed.revision_lag` 的单位是同 Store 谱系的已知修订差，来源为 authority 观察器。度量从同一次原有授权读取确定下一修订，在 Runtime 仿真线程之外维护。样本老化、查询失败或缺少首次发布时，诊断省略 Gauge。即使已知差为零，Store 仍可能接受后续提交。端到端事件发生至可见的墙钟延迟目前仍单独跟踪。


## E256 紧凑持久化的两浏览器混合观测对照

T398 2026-12-08，Darwin arm64、Apple M4、etcd 3.7.1、Go 1.27.1 原生 gRPC、压缩运动页、两个真实 Worker 和两浏览器。独立构建 Studio 资产及可执行文件后，以 `WF_STUDIO_DURABLE_PROJECTION_READY=1 WF_STUDIO_DURABLE_AGGREGATE_COMPACT=1 WF_STUDIO_DURABLE_AGGREGATE_ENTITIES=100000 WF_STUDIO_DURABLE_AGGREGATE_BROWSER=1 WF_STUDIO_DURABLE_AGGREGATE_PAIRED_BASELINE=1 WF_STUDIO_DURABLE_AGGREGATE_STABILITY_SECONDS=90 go test -count=1 -v -timeout=20m ./tests/distributed -run '^TestLargeCommittedSpatialTilesCoverPersistentSpace$'` 执行，退出 0。构建配置还需与 T351 相同的 `GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod"`。

已提交全图在冷查询 3.119 秒内返回 256 块瓦片及 100,000 个实体，Management 的真实详细视口在西区目标覆盖 391 个实体。首次全图无详细实体网络流量。持续混合观测的 33 次真实切换均获得非空详情基线，缺失基线和失败均为 0，退出后两个订阅计数归零。实验使用 Canvas 的实际中心与指针读数补偿全图时轮输入的 CSS 像素量化。`/private/tmp/wf-e256-compact-mixed.log` 与 [原始双 Worker 和双浏览器记录](evidence/durable-compact-mixed-stability.json)。

每个 Worker 三阶段 Tick 尝试增量分别为 114、52、147，三个窗口无 Tick 失败。按两个端点的实际采样时间，约 1.266、0.574、1.633 次/秒，活动窗口比第一窗口下降约 54.7%。用 Python 时间间隔计算与 jq 对原始端点计数复算。测试期间同宿主运行了隔离的 Go 验证和一次短时分布式测试，空闲段本身也存在波动，因此本次证据用于功能和开销诊断，保持持续性能门槛为未验收。


## E260 真实权威 Commit 事件到 Management 瓦片客户端

T399 2026-12-08，使用真实双 Worker、原生 gRPC etcd 3.7.1、Go 1.27.1 以及正式 Management NDJSON 客户端。执行 `go test -count=3 -v -timeout=12m ./tests/distributed -run '^TestCommittedSpatialTilesKeepOneEntityAcrossHandoffAndOutage$'`，三轮均退出 0。订阅在迁移前先观察到西区源实体，真实 COMMITTED 事件按 World、Space、Entity、Epoch 和原生 Migration ID 核对。数据从同一订阅中以两个瓦片替换交付，读取者恢复东区的唯一实体。三个 Commit 原生事件到客户端收到增量分别约为 965.0、924.4、955.2 毫秒。单机同钟比较包含真实约一秒的流采样节奏，可用于该夹具的交付时延测量。源冷启动时允许流先返回真实的空基线，等待观察到源实体才触发迁移。完整记录见 [committed-event-to-client.log](evidence/committed-event-to-client.log)。

## E259 浏览器套件与场景切换同步

T400 2026-12-08，真实 Sandbox 浏览器从旧 MMO Playground 直接在卸载过渡期选 SLG 时，完整套件发现状态重建会将旧表单值恢复。等待 Studio 的「No active world」状态，再选择 SLG、读取正式请求回执并校验返回场景 ID。保持 March route 命令与图层状态双向断言。定向 Chromium 五遍通过，退出 0，见 `/private/tmp/wf-e259-layer-retry2.log`。该修复前的全套 `/private/tmp/wf-e259-browser.log` 另有一次共享 Playwright 输出目录导致的迹线文件缺失，完整复验使用独立冻结目录。


## E262 场景同步修复后的默认全量浏览器回归

T401 2026-12-08，含 E252 至 E260 的已合入源码冻结，Go 1.27.1、Darwin arm64、Chromium 及真实 Sandbox 和独立 Runtime。执行 `make studio-e2e`，真实 74 项通过，单独的原生窗口用例按设计跳过，退出 0。该跳过项的有头环境证据见 E208、E214 和 E192。命令面板加载 SLG、密集与过期瓦片、双 AOI 配置及实际 Observer 热点均在这一回归通过。原始证据 [default-browser-final.log](evidence/default-browser-final.log)。该冻结版本早于后续 E264 档位实验。

## E264 四档真实方形世界坐标和稀疏成本

T402 2026-12-08，使用真实独立 worldd、正式 Management、Studio 及 Chromium，四个 Runtime 分别使用 `WF_STUDIO_EXAMPLE_MAP_SIZE=1000、10000、100000、1000000`，配合 `WF_STUDIO_LARGE_COORDINATE_E2E=1 npm --prefix web/studio run e2e -- --grep 'full coordinate range' --workers=1`。四个浏览器试验均通过退出 0。读取正式 Capability 并核对确切正负 Bounds，实际 Home、最小缩放、中键平移、拒绝超范围输入、Go to、连续放大与点中真实 landmark。返回全图仍取得实际逻辑总量。独立 `go test -race -count=1 ./cmd/worldd` 退出 0。记录 [square-space-browser.log](evidence/square-space-browser.log)。

T403 同日 Go 1.27.1、Apple M4 Darwin arm64。固定每张地图 128 个真实权威实体、同一稀疏分布规则、瓦片深度与查询页，执行 `go test ./engine/world -run '^$' -bench '^BenchmarkSparseTileCostByMapSize$' -cpu=1 -benchmem -benchtime=100ms -count=3`，退出 0。每个尺寸三份分配实测相同，建图并写入 143,360 B/op、611 次分配，读取所有 256 块 Tile 为 12,288 B/op、一次分配。用 Python 对 Go 原始报告的各尺寸分组，并用 awk 独立复算。耗时波动按原报告保留，不作为隔离门槛。记录 [sparse-map-size-benchmark.log](evidence/sparse-map-size-benchmark.log)。


## E261 浏览器实际 CPU 负载反馈驱动 Runtime 瓦片预算

T404 2026-12-08，Chromium 及独立十万实体真实 Runtime。固定真实世界、图层和全图观察，使用 Chromium 限制 CPU 和持续可信中键平移，真实 Management 瓦片请求从四级 256 块切到三级 64 块。解除限速并经过恢复窗口后回到四级 256 块，完整世界仍是十万实体。运行 `WF_STUDIO_TILE_RENDER_PRESSURE=1 WF_STUDIO_BROWSER_BENCHMARK=1 WF_STUDIO_BENCH_GLOBAL_TILES=1 WF_STUDIO_BENCH_ENTITIES=100000 WF_STUDIO_BENCH_MOVERS=0 npm --prefix web/studio run e2e -- --grep 'coarsens live Runtime tiles' --workers=1 --repeat-each=3`，三轮退出 0。原始 [三轮实测查询窗口](evidence/renderer-pressure-real-tile-windows.json)，日志 `/private/tmp/wf-e261-tiles-render-isolated-browser.log`。前期两轮出现限速后没有形成连续压力的复现条件，最终使用有界连续导航并在真实查询降级后停止施压。保持同一交付预算和实际全量数据。

T405 采用相同的 Runtime 启动和浏览器，关闭限速，执行 `npm --prefix web/studio run e2e -- --grep 'observes every tile|keeps dense viewports' --workers=1 --repeat-each=2`。完整全图和密集详情四项通过退出 0。全图逐瓦片核对和自动按密度缩放的历史要求保持。Studio 构建及 Vitest 52 个测试通过，含进入、短时离焦、滞回退出。原始 `/private/tmp/wf-e261-tiles-render-{final-build,unit2,normal}.log`。CPU 提交耗时由 Canvas 实际绘制测得；动画回调、设备显示帧与 GPU 执行时延单独记录。


## E265 浏览器真实 WebGL 绘制耗时

T406 2026-12-08，Apple M4、真实 Chromium Apple Metal 后端、真实 Sandbox MMO。构建及 Vitest 通过；`WF_STUDIO_GPU_TIMING_E2E=1 npm --prefix web/studio run e2e -- --grep 'measures actual map updates and trusted input' --workers=1 --repeat-each=2` 退出 0，原生后端名包含 Metal。两轮各 31 个真实 GPU 计时结果，测得 P95 分别 0.519249 和 1.318749 毫秒。相同真实通过默认 SwiftShader 后端 33 个查询样本，P95 为 22.91175 毫秒。jq 与 Python 从独立原文件提取值并核对。数据来自相同 Live Sandbox 流程，硬件和软件分别记录。两轮 Metal 之外的浏览器默认结果保留其软件后端语义。原始 [完整浏览器测量](evidence/webgl-elapsed-rendering-samples.json) 和 `/private/tmp/wf-e265-{metal-final,default-render}.log`。

计时覆盖 Pixi 的 WebGL 绘制命令。未取得扩展或无有效样本时 UI 显示 Unavailable。活动期间最多保留八个异步查询，仅收集已就绪结果。失焦取消或地图卸载回收查询，WebGL clock disjoint 时丢弃受影响数据。CPU 提交、GPU 执行、动画回调和物理显示分属不同测量口径。


## E267 持久化增量的实际脏叶瓦片诊断

T407 2026-12-08，Go 1.27.1、etcd 3.7.1、原生 gRPC、两台真实 Worker。执行 `go test -count=3 -v -timeout=12m ./tests/distributed -run '^TestCommittedSpatialTilesKeepOneEntityAcrossHandoffAndOutage$'` 三轮通过。最终能力检查的竞态命令 `go test -race -count=1 -v -timeout=12m ./tests/distributed -run '^TestCommittedSpatialTiles(KeepOneEntityAcrossHandoffAndOutage|ReadEffectiveCompactMotion)$'` 退出 0。原版存储真实权威迁移只涉及起点和终点两个最细层瓦片。正式 Management Diagnostics 的 Gauge、实际时间、Worker、实例和 Capability 一致。紧凑运动页走完整重建，能力发现省略增量叶指标。两种路径仍通过逻辑实体、移动、权威及停机的原有断言。记录 [committed-dirty-leaf-diagnostics.log](evidence/committed-dirty-leaf-diagnostics.log) 及 `/private/tmp/wf-e267-dirty-leaves-mesh.log`。


## E268 真实摄像机平移的瓦片预取

T408 2026-12-08，真实 Sandbox MMO，正式已登记 Fixed Tick 移动群体瓦片与 Chromium。执行 `npm --prefix web/studio run e2e -- --grep 'prefetches the next live tile window|keeps the last real tile frame|chooses a smaller full-world tile window|mixes a bounded local Runtime' --workers=1`，四项退出 0。取实际视口比例与当前已授权瓦片边缘。摄像机移动到仍有预留区域的位置时，未发出新请求，越过四分之一瓦片的预取线后，同等级下一份真实样本提前加载。重验缩小画布、延迟接管、旧样本过期和详细视口叠加。全套单元 53 项通过。测试副本最初保留更大的历史窗口，旧窗口过期验收发现缩放后需要新范围，最终仅复用不超过当前请求面积与上限的窗口。日志 `/private/tmp/wf-e268-prefetch-{build2,unit2,final}.log`。

## E266 最新冻结默认浏览器及 Studio 回归

T409 2026-12-08，Apple M4 Darwin arm64、Go 1.27.1、Chromium，包含 E261 瓦片查询预算、E264 启动参数与 E265 WebGL 计时的候选冻结。实际执行 `make studio-e2e` 与 `make studio-test`，分别退出 0。默认完整浏览器回归 74 项通过、原生桌面焦点专项单独验证。Studio Vitest 52 项和其余 Go 检查通过。实际原生焦点见 E192、E208、E214。该轮冻结早于 E267 和 E268。命令与原始结果摘录见 [浏览器与 Studio 回归](evidence/browser-and-studio-regression-e266.log)。

## E269 浏览器 GPU 计时查询的真实生命周期

T410 2026-12-08，Apple M4，Chromium Apple Metal 和真实 Sandbox MMO。执行 `WF_STUDIO_GPU_TIMING_E2E=1 npm --prefix web/studio run e2e -- --grep 'releases actual GPU profiler queries' --workers=1 --repeat-each=2`，两轮退出 0。探针仅记录浏览器真实 WebGL2 BeginQuery 与 DeleteQuery 调用。确认自然完成与下一轮实际 Runtime 卸载后，计时查询的申请和删除数相等，未保留任何计时查询。并发上限为八，无需改变浏览器渲染代码。运行结果见 [查询生命周期](evidence/webgl-query-lifecycle.json)。

## E270 同修订的区域权威分布

T411 2026-12-08，两个原生持久 Worker、Coordinator、gRPC etcd 3.7.1、正式 Management 客户端、Studio 与实际 Chromium。在专项构建后执行 `WF_STUDIO_COMMITTED_TILES_E2E=1 go test -count=1 -v -timeout=12m ./tests/distributed -run '^TestCommittedSpatialTiles(KeepOneEntityAcrossHandoffAndOutage|FailOverToSameStorageProvider)$'`，退出 0。两个真实浏览器用例通过。Workload 历经真实 Ready、Commit、服务提供方切换和 East 进程停止。正式查询以同一已提交修订给出 East 窗口 east=1、空窗口 0、全 Space 2，并核对解析为 world bounds 的有限区域请求与 Studio 带实例标识的 HTTP 转发。wfctl 读取两半窗口的结果。客户端拒绝将有限区域统计放进增量订阅。见 [原始结果](evidence/regional-authority-real-workers.log)。已提交权威与区域内当前 Cell 配置 Worker 的独立统计分别定义。后者的任意窗口联合统计仍待实现。

## E271 当前浏览器收到的地图观察载荷

T412 2026-12-08，真实 Sandbox MMO Runtime、正式 Studio WebSocket 和 NDJSON、Chromium。运行 `npm --prefix web/studio run build`、`npm --prefix web/studio run test` 和 `npm --prefix web/studio run e2e -- --grep 'reports actual scoped observation payload rates' --workers=1 --repeat-each=3`，均退出 0。独立 TextEncoder 校验拆分在多字节字符里的真实字节计数。三个实际浏览器分别看到详细流样本、真实聚合响应及随后更新的聚合速率；切换至 Player AOI 后旧观察速率不再显示。速率按当前 World/Space 会话窗口的接收载荷计算，包含有效 NDJSON 分隔符，排除底层链路开销。参见 [Chromium 采样](evidence/scoped-observation-payload.json)。

## E272 同修订的区域空间 Worker 与实际权威

T413 2026-12-08，Go 1.27.1、Apple M4 Darwin arm64、原生 etcd 3.7.1、两个实际 Worker。执行 `GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" go test -race -count=1 -v -timeout=10m ./tests/distributed -run '^TestCommittedSpatialTiles(KeepOneEntityAcrossHandoffAndOutage|ReadEffectiveCompactMotion)$'`，退出 0。紧凑持久运行时实体实际移动到 East，East 配置 Worker 计数为 1，West 黏性权威计数为 1。两个分布共享同一个瓦片窗口、来源和已提交修订。固定归属路径经真正 Worker 迁移并在真实 Chromium 同时展示两个分布，`WF_STUDIO_COMMITTED_TILES_E2E=1 go test -count=1 -v -timeout=10m ./tests/distributed -run '^TestCommittedSpatialTilesKeepOneEntityAcrossHandoffAndOutage$'` 退出 0。独立 `go test -race -short -count=1 ./internal/authority ./management/v1 ./internal/studio` 退出 0，包含跨瓦片增量及空计数器释放。记录见 [区域双分布](evidence/regional-spatial-worker-distribution.log)。

## E263 全量引擎普通、竞态和静态检查

T414 2026-12-08，Apple M4、Go 1.27.1、原生 etcd。在通过 E260 的冻结源码上执行 `make verify GO_TEST_TIMEOUT=35m`，退出 0。覆盖 `go test -timeout=35m ./...`、`go test -timeout=35m -race ./...`、`go vet ./...`。真实分布式测试普通和竞态两轮分别为 1,289.175 秒和 1,127.139 秒。E272 的后续变化另有实际双 Worker 竞态及管理契约验证。见 [全量引擎检查](evidence/full-engine-regression-e263.log)。

## E273 合并区域 API 与状态栏测速后的默认 Studio 回归

T415 2026-12-08，实际独立 Runtime、Sandbox 和 Chromium。使用合入 E271 的独立冻结执行 `make studio-e2e` 与 `make studio-test`，均退出 0。通过 76 项默认 Chromium E2E 和 53 项 Vitest。两项非默认原生专项的跳过由 E208、E214、E269 的独立证据覆盖。标准工作台重新验证区域瓦片预算、预取、真实玩家配置、回放、并发导航和当前连接载荷。E272 的持久双 Worker 浏览器验证见 T413。原始结果摘录见 [默认 Studio 回归](evidence/default-browser-and-studio-regression-e273.log)。

## E274 状态栏呈现实际授权 World 总量

T416 2026-12-08，真实多 Space 本地 Runtime，及独立持久化 Space 集群，生产 Studio、mTLS 和 Chromium。执行 `WF_STUDIO_WORLD_POPULATION_BROWSER=1 go test -count=1 -v -timeout=8m ./tests/integration -run '^TestActualWorldPopulationAcrossSpaces$'` 与 `WF_STUDIO_WORLD_ROSTER_E2E=1 go test -count=1 -v -timeout=8m ./tests/distributed -run '^TestProductionWorldRosterCombinesDistinctDurableSpaces$'`，两个退出 0。跨 Sandbox 之外的多 Space 工具栏复用正式 World 概览读请求。Chromium 验证真实总数随 Space 切换保持 1,007。持久集群获完整范围者读取 3，限制为 surface 的身份读取 1。状态栏标为 Authorized World total。首次浏览器在连接选择器挂载完成前超过 5 秒，独立复验使用 15 秒连接就绪等待，未改变服务端性能预算。见 [两类真实浏览器](evidence/world-population-in-authorized-footer.log)。

## E275 区域 Worker 统计的权限与能力发现

T417 2026-12-08，真实双 Worker、原生 etcd、生产 Management mTLS。运行 `GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" go test -race -count=2 -v -timeout=10m ./tests/distributed -run '^TestProductionCommittedKindTilesRequireScopedDiagnostics$'`，退出 0。初版 Viewer 发现结果误列区域查询能力，HTTP 端点沿用诊断权限。修正正式 Management 能力过滤后，范围内 Developer 获得同修订两组数据，Viewer 能力列表不公布查询，Viewer 和仅获其他 World 的 Developer 均获拒绝。见 [生产权限负向验证](evidence/regional-sample-authentication.log)。

## E277 已提交待执行定时器的区域统计

T418 2026-12-08，Go 1.27.1、原生 etcd 3.7.1、实际持久双 Worker 和 Chromium。构建后执行 `WF_STUDIO_COMMITTED_TILES_E2E=1 go test -count=1 -v -timeout=10m ./tests/distributed -run '^TestCommittedSpatialTiles(KeepOneEntityAcrossHandoffAndOutage|ReadEffectiveCompactMotion)$'`，退出 0。CLI 与实际 Chromium 得到已提交的待执行定时器。紧凑模式真实待执行定时器位于已移动到 East 的目标实体，East 窗口为 1，West 为 0。Runtime 执行定时器业务命令后，新的提交修订中 East 窗口归零。执行 `go test -race -short -count=1 ./engine/spatial ./internal/authority ./internal/managementhttp ./management/v1`，退出 0。加权计数的独立测试覆盖同瓦片多个待执行任务、移动与完全删除。原始结果见 [定时器统计](evidence/committed-timers-by-tile-window.log)。

## E278 真实生产模式地图的 World 统计布局

T419 2026-12-08，真实双 Space Runtime、生产 mTLS、Chromium。运行 `WF_STUDIO_WORLD_POPULATION_BROWSER=1 go test -count=1 -v -timeout=8m ./tests/integration -run '^TestActualWorldPopulationAcrossSpaces$'`，退出 0。在实际渲染中核对列标题和行语义、首列间距、表头单行、两个 Space 与状态栏的授权聚合。浏览器实际同步后截图。[世界统计与状态栏](evidence/authorized-world-population-layout.png)。

## E276 紧凑持久化的等长静态和频繁导航对照

T420 2026-12-08，Go 1.27.1、Darwin arm64、Apple M4、GOMAXPROCS=4、原生 etcd 3.7.1、双 Worker 和真实 Chromium。运行 `GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" WF_STUDIO_DURABLE_PROJECTION_READY=1 WF_STUDIO_DURABLE_AGGREGATE_COMPACT=1 WF_STUDIO_DURABLE_AGGREGATE_ENTITIES=100000 WF_STUDIO_DURABLE_AGGREGATE_BROWSER=1 WF_STUDIO_DURABLE_AGGREGATE_PAIRED_BASELINE=1 WF_STUDIO_DURABLE_AGGREGATE_STABILITY_SECONDS=120 WF_STUDIO_DURABLE_AGGREGATE_OBSERVATION=aggregate-only go test -count=1 -v -timeout=15m ./tests/distributed -run '^TestLargeCommittedSpatialTilesCoverPersistentSpace$'`。再用同一冻结二进制和相同地图重新创建隔离集群，改为 `WF_STUDIO_DURABLE_AGGREGATE_OBSERVATION=navigation`。两次 Go 与 Chromium 均退出 0。各次先独立核对全图 256 瓦片和十万真实实体，然后比较等长无观察、两浏览器观察和释放后。导航完成 49 次新的非空详情帧，两个流回收，Tick 失败数均为零。使用实际样本端点的时间差和尝试计数，Python Decimal 与 Node 分别核算。静态活动相对首段平均速率降幅为 7.702%，相对释放后为 1.073%。频繁导航分别为 38.513% 与 52.602%。宿主负载在各阶段有明显差值，不能将差异全部归因于 Studio。保留原性能验收阈值。见 [静态](evidence/compact-observation-120s-aggregate-only.json) 与 [导航](evidence/compact-observation-120s-navigation.json)。

## E280 Windows 原生 Chromium 的 Studio 键位验收

T421 2026-12-08，真实 Windows 10 AMD64 主机，Chrome 158.0.8127.90，Node 24.14.0 和 Playwright 1.65.2。进程平台返回 `win32`，浏览器报告 `Win32`。同一冻结源码编译 `GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -trimpath` 的 Windows Studio 和 WorldFabric 可执行文件，启动真实 Sandbox 和独立 Runtime。运行 `node.exe node_modules/@playwright/test/cli.js test live.spec.ts --grep 'routes configurable Studio shortcuts|applies the default camera keys|isolates Player Control from camera keys' --workers=1 --reporter=list`，退出 0。3 项实际用例通过。覆盖 Ctrl 命令面板、自定义绑定、实体选择、Shift 加速、Alt 微调、真实玩家与地图输入隔离。由于隔离目录内 npm 下载连接被重置，改用已锁定跨平台 Playwright 文件和测试机已有 Chrome 渠道。正式 CI 入口保留。见 [原生 Windows 结果](evidence/windows-native-studio-input-e280.log)。

## E279 双 Management 直连消费者对照

T422 2026-12-08，Go 1.27.1、Darwin arm64、原生 etcd 3.7.1、紧凑持久双 Worker、十万实体。复用 T420 的全部固定条件，将 `WF_STUDIO_DURABLE_AGGREGATE_OBSERVATION` 设为 `management-only` 后运行 `go test -count=1 -v -timeout=15m ./tests/distributed -run '^TestLargeCommittedSpatialTilesCoverPersistentSpace$'`，退出 0。先通过独立 Chromium 大图正确性。随后三段各约 120 秒，活动段使用两个直接连接真实 Management 的客户端，无 Studio 观察订阅和浏览器渲染。两个客户端各核对 121 个完整解码帧，各连接两次。首轮失败是 Management 保持的 90 秒单流寿命，最终客户端在 75 秒以同一窗口主动换代并验证完整基线，既有超时保持。Python 与 Node 独立核算。两个 Worker 的平均尝试速率依次为 1.99963、1.49152、1.29835 次每秒，三个窗口均零 Tick 失败。宿主一分钟负载随窗口上升，无法因果归属或设定生产阈值。见 [实际直连窗口](evidence/compact-observation-120s-direct-management.json)。

## E283 状态栏的地图绘制速率

T423 2026-12-08，真实 Sandbox MMO、Studio 和 Chromium。在 `npm --prefix web/studio run build` 后执行 `npm --prefix web/studio run e2e -- --grep 'reports actual scoped observation payload rates' --workers=1 --repeat-each=2`，两轮退出 0。状态栏每两秒读取实际成功 Pixi 绘制累积值，与解析后的网络观测载荷分别显示。实际 Canvas 在切换 Player AOI 时保持，旧的非玩家作用域数据及时隐藏。计数以按需地图绘制为准，显示器刷新、Runtime Tick 及 GPU 执行耗时采用各自的计量。见 [真实浏览器采样](evidence/browser-actual-map-draw-rates.json)。

## E285 Runtime、Management 与 Studio 的依赖方向审查

T424 2026-12-08，在合入 E283 后的工作区执行 `go list -deps ./engine/... ./profiles/... ./internal/meshnode ./internal/gateway ./cmd/worldd` 和 `go list -deps ./management/v1 ./management/local ./management/worker`，退出 0。Python 与 awk 独立检查两个实际 Go 传递闭包，对应 37 和 28 个项目包，无 Studio 或 Scenario 反向依赖。区域 AOI、事件及空间观测复用能力的真实外部结果另见 E216、E272、E277 和 E279。执行 `python3 tools/studio_acceptance.py` 与 `git diff --quiet HEAD -- docs/studio/acceptance-matrix.md`，均退出 0。见 [实际依赖清单](evidence/runtime-and-management-dependency-review.log)。

## E284 捕获快捷键时区分实际字符和物理键

T425 2026-12-08，真实 Chromium、Studio、Sandbox MMO。执行 `npm --prefix web/studio run build`、`npm --prefix web/studio run test` 与 `npm --prefix web/studio run e2e -- --grep 'rejects a shortcut when|routes configurable Studio shortcuts' --workers=1 --repeat-each=2`，均退出 0。四个浏览器用例通过。Chromium 收到受信任的物理 KeyA、字符 q 组合后，Keymap 设置报告与实际 Pan left 绑定冲突。摄像机仍正确接收物理方向按键。已验证非 US 映射的浏览器事件输入，实际操作系统的键盘布局切换独立留待验证。见 [实际浏览器事件](evidence/keymap-layout-conflict-chromium.json)。

## E281 真实 Mac 触控板的平移与捏合

T426 2026-12-08，Mac、真实有头 Chromium 159.0.8154.6、Studio 与 Sandbox MMO。按用户确认打开验收窗口并由用户实际操作 Mac 触控板。执行 `WF_STUDIO_NATIVE_TRACKPAD_E2E=1 npm --prefix web/studio run e2e -- tests/native-trackpad.spec.ts --headed --workers=1 --reporter=list`，退出 0。测试在初始 Home 后只等待用户输入，不生成滚轮手势。实际记录 161 个触控板横向输入和 30 个捏合输入；平移改变摄像机中心且缩放保持 1.00×，捏合后缩放为 1.05×。样本事件由 Chromium 标记为可信，摄像机值来自实际地图。用 Python 和 jq 分别核对。[实际手势数据](evidence/physical-trackpad-live-map.json) · [地图截图](evidence/physical-trackpad-live-map.png)。

## E282 真机 Metal 的十万实体近远场导航对照

T427 2026-12-08，Apple M4，Go 1.27.1，原生 etcd 3.7.1，双 Worker 与两个独立 Chromium 上下文。复用 T420 的十万实体紧凑配置，同时设置 `WF_STUDIO_GPU_TIMING_E2E=1 WF_STUDIO_DURABLE_AGGREGATE_NAVIGATION_INPUT=keyboard WF_STUDIO_DURABLE_AGGREGATE_OBSERVATION=navigation go test -count=1 -v -timeout=15m ./tests/distributed -run '^TestLargeCommittedSpatialTilesCoverPersistentSpace$'`，退出 0。在两个真实地图 Canvas 分别确认 Apple M4 的 ANGLE Metal 后端。全图和详情往返 23 轮，共收到 88 个实际非空详情基线。失败数为零，退出后两类流均为零。Python 与 Node 复算前段、观测和释放后每 Worker 平均尝试率分别为 1.86628、1.06909、1.29976 次/秒。复验改为键盘以消除无头 Metal 光标校准失败。T420 的滚轮与该输入路线会产生不同的真实请求轨迹，两次运行共享宿主负载也不同。见 [实际导航数据](evidence/compact-observation-120s-metal-keyboard.json)。

## E286 十万实体四轮交叉开销对照

T428 2026-12-08，Darwin arm64、Apple M4、Go 1.27.1，冻结工作区至 E285。固定 100,000 实体、10,000 活跃移动者、16 个 Runtime AOI、目标详情 1,000，种子 37。按 1、4、4、1 个消费者顺序运行同一个二进制。各次退出 0，每轮 13 个阶段。Python 与 jq 分别核对阶段样本及 Tick 指标。各窗口实测 299 至 300 Tick。组合负载中所有轮次均收到实际详细视口替换、瓦片快照及增量、Observer 配置与真实 Enter/Leave。应用负载与进程分配、CPU、最高 RSS 和阶段首尾 Goroutine 独立采集。

```bash
GOCACHE=/private/tmp/worldfabric-studio-gocache go build -trimpath -o /tmp/wfctl-overhead ./cmd/wfctl
run=0
for consumers in 1 4 4 1; do
  run=$((run + 1))
  /tmp/wfctl-overhead benchmark run -entities 100000 -visible 1000 -movers 10000 \
    -observers 16 -aoi-radius 24 -duration-ms 15000 -interval-ms 200 -seed 37 \
    -studio-stream -aggregate-phases -observer-phases -managed-observer-phase \
    -combined-observation -consumers "$consumers" > "/tmp/runtime-overhead-$run.json" || exit
done
```

[第一轮](evidence/runtime-overhead-abba-1.json)、[第二轮](evidence/runtime-overhead-abba-2.json)、[第三轮](evidence/runtime-overhead-abba-3.json)、[第四轮](evidence/runtime-overhead-abba-4.json)、[宿主采样](evidence/runtime-overhead-abba-host.log)。进程 CPU 含同进程服务、测试客户端和 Runtime。该四轮为本地对照，持久多进程和实际浏览器对照分别见 T420、T422、T427。

## E287 持久双 Worker 移动者瓦片、订阅和回放

T429 2026-12-08，Go 1.27.1、Darwin arm64、原生 etcd 3.7.1、两个真实持久 Worker 和 Chromium。实时记录以固定存储修订读取实际有效记录。初始为零，实际速度命令后，该实体跨到 East 空间 Worker，采用 sticky authority 继续归 West，区域移动者计数为一。真实停止指令后，该区域通过 NDJSON 看到 1→0，修订为 273。测试同时执行正式 CLI 检查。生产 mTLS 仅允许有对应 World 范围的 Developer 读取，Viewer 和其他 World 的 Developer 均被拒绝。Chromium 在真实持久 Space 切换移动者图层，从实际流记录并回放该筛选视图，随后验证普通统计和 Worker 失联路径。

```bash
npm --prefix web/studio run build
go build -trimpath -o web/studio/.build/studiod ./cmd/studiod
GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" WF_STUDIO_COMMITTED_TILES_E2E=1 \
  go test -count=1 -race -v -timeout=15m ./tests/distributed \
  -run '^Test(CommittedSpatialTiles(KeepOneEntityAcrossHandoffAndOutage|ReadEffectiveCompactMotion)|ProductionCommittedKindTilesRequireScopedDiagnostics)$'
```

退出 0。[实际日志](evidence/committed-movers-stream-and-replay.log)。指标表示持久记录的非零速度。无非零速度记录的事件驱动路线不纳入该统计。

## E289 真实拖动阈值、按键释放和 AOI 长按提交

T430 2026-12-08，Darwin arm64、Chromium、真实 MMO Sandbox Runtime。通过浏览器生成可信拖动、普通和重复键盘事件。阈值内移动未改变摄像机与实际详细订阅范围，超过阈值后平移并获取新视口。相同方向上的两枚游戏键逐一释放，首枚释放后角色继续移动，末枚释放后 Runtime 实际速度归零。AOI 拖动预览进入真实请求等待状态时，采集连续三次可信 Enter 键事件，后两次为原生 repeat。请求未释放时修订保持，释放后仅接收一次请求，Runtime 修订从 1 变成 2。

```bash
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- --workers 1 --repeat-each 2 \
  --grep 'pans, zooms, box selects|drags and applies the real Player Observer AOI|isolates Player Control from camera keys'
```

退出 0，两个串行重复组，共六次通过。初次用两个并行 Playwright worker 重复同一套共享 Sandbox 用例，触发场景替换竞争。复验以单 worker 独立串行执行。[正式运行日志](evidence/browser-interaction-holds-e289.log)。

## E288 Studio 默认套件冻结回归

T431 2026-12-08，Apple M4、Darwin arm64、Go 1.27.1、真实 Chromium 和两个本地 Studio 进程。冻结源码含 E287，执行 `make studio-test` 及 `make studio-e2e`，均退出 0。Studio 架构检查无依赖违规，Go Studio 套件和 54 项 Vitest 通过，默认真实 Chromium 通过 77 项。默认跳过的实际触控板、有头换标签和 GPU Profiler 清理分别由 T426、T332、T410 验证。 [全量运行日志](evidence/studio-regression-e288.log)

## E290 独立 Worker 采样窗口与持久计数标签

T432 2026-12-08，Go 1.27.1、Darwin arm64，实际 Chromium、两个固定归属 Worker，以及独立原生 etcd 3.7.1 持久双 Worker。正式页面以源样本的最早及最晚时间显示独立采样窗口，保留完整 RFC3339 时间供检查。实际 East 进程停止后，页面显示缺失 East、仅保留 West 贡献，采样区间的两个端点一致。测试保留原覆盖、实体计数和 Replay 检验。另在实际持久 Space 中确认非零速度筛选使用 Committed mover density 标签，且整图和回放保留同一来源语义。

```bash
npm --prefix web/studio run build
go build -trimpath -o web/studio/.build/studiod ./cmd/studiod
WF_STUDIO_EPHEMERAL_MESH=1 go test -count=1 -v -timeout=15m ./tests/distributed \
  -run '^TestMeshProcessesRecoverAfterWorkerRestart$'
GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" WF_STUDIO_COMMITTED_TILES_E2E=1 \
  go test -count=1 -v -timeout=15m ./tests/distributed \
  -run '^TestCommittedSpatialTilesKeepOneEntityAcrossHandoffAndOutage$'
```

构建和两个进程测试均退出 0。固定归属的时间来自各 Worker 发布，持久归属继续报告同一已提交存储修订的时间。 [实际运行日志](evidence/worker-sample-window-e290.log)

## E291 已提交移动者图层和世界统计面板

T433 2026-12-08，Darwin arm64、Go 1.27.1、etcd 3.7.1、真实持久双 Worker 和 Chromium。打开移动者时，页面停止显示全体实体对应的区域权威分组和定时器统计。恢复完整统计后，两组照常读取。真实 East Worker 停止后，仍可读取当前世界统计，Escape 关闭抽屉并将焦点还给同一按钮。实际 Chromium 继续验证地图分组、回放和已提交计数。命令复用 T432 的持久双 Worker 浏览器入口，退出 0。 [正式运行日志](evidence/committed-movers-controls-e291.log)

## E292 真实 Expanded Viewport

T434 2026-12-08，Apple M4、Darwin arm64、Go 1.27.1、Studio、独立真实 Runtime 和 Chromium。执行 `WF_STUDIO_BROWSER_REPORT=/tmp/expanded-worldfabric.json make studio-browser-benchmark WF_STUDIO_BENCH_ENTITIES=1000 WF_STUDIO_BENCH_MOVERS=100 WF_STUDIO_BENCH_EXPANDED=1`，退出 0。通过原生浏览器选择 Expanded，捕获带 `expanded=1` 的真实详细 WebSocket 基线，读取全部 1,000 个实体并在实际采样窗口得到 20 份运动增量。CLI 真实录制导入也在同轮通过，宽视口和特定 GPU 用例按各自条件跳过。共享宿主同期运行 Go 回归，本条用于功能验收。 [JSON 数据](evidence/expanded-viewport-e292.json) · [实际日志](evidence/expanded-viewport-e292.log)

## E294 观测路径和输入范围追踪审查

T435 2026-12-08，指定工作区含 E292，执行 `python3 tools/studio_architecture.py --go go` 和 `git diff --check`，均退出 0。依赖检查无反向依赖。核对 `internal/authority/spatial_observation.go` 的单槽 demand、按需构建与保留样本边界，及 `web/studio/src/spatialObservation.ts` 的摄像机范围换算、层级选择、已授权能力和订阅代次。实际整图数据回指百万持久实体 Chromium T351，复用的冷样本命中回指 T429，连续摄像机回指 T347、T393、T427，独立 Worker 时间窗回指 T432，真实触控板回指 T426。审查范围及限制对应专项矩阵，不扩展到未验收的持续性能阈值。

## E293 SLG 全图聚合下的真实实体检查

T436 2026-12-08，Darwin arm64、Go 1.27.1、真实 Chromium 和事件驱动 SLG Sandbox。首次验收在默认场景未发现瓦片能力，源码确认仅固定 Tick MMO 与专用大坐标场景默认启用。将既有 Runtime 空间瓦片和 city、troop 类型索引启用于标准 SLG 场景，继续保留显式场景深度。复验在服务端聚合视图用真实 ID 检查部队，确认位置所属 Cell、权威与 Epoch，并在正式 March 前后检查公开路线组件。观察到真实 Runtime 的待执行计划定时器、世界热区归零、及检查器跳转后同一实体的原生 timer.fired。原有粘性权威跨 Cell 断言依然通过。

```bash
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- --workers 1 --repeat-each 2 \
  --grep 'shows the live SLG timer hotspots|shows SLG routing and independent sticky authority'
go test -race -count=1 ./scenario/standard ./internal/studio
```

Chromium 四次通过，Go 竞态测试退出 0。[实际运行日志](evidence/slg-aggregate-entity-inspection-e293.log)。

## E295 含 SLG 聚合的全量 Studio 回归

T437 2026-12-08，Darwin arm64、Go 1.27.1、真实 Chromium、真实单进程 Sandbox 和独立 Runtime。冻结源码同时包含 E291 和 E293。执行 `make studio-test` 和 `make studio-e2e`，均退出 0。54 项 Vitest 和默认 77 项 Chromium 通过，触控板、原生前后台焦点和选定 GPU 路径的三个用例按配置跳过，分别见 T426、T332、T410。 [实际日志](evidence/studio-regression-e295.log)

## E296 聚合视图中的指令回执及原生 Trace

T438 2026-12-08，Darwin arm64、Go 1.27.1、真实 Chromium、本地 MMO、真实持久双 Worker 和原生 etcd 3.7.1。构建后在 MMO 实际配置一次 Player AOI，再 Fit World 返回聚合。由同一实体的检查器查到真实 Trace ID 并打开原生 mmo.observer.configure Span。持久测试比较正式 Management 回执与浏览器 Inspector 的持久业务事件 ID，同时核对目标权威与 Epoch。过程中地图保持服务端聚合。真实停掉 Worker 后依然验证已提交计数、分组和回放。两个最终测试退出 0。初次运行卡在共享宿主上的浏览器连接，第二次扩展流程触及 30 秒全用例超时，最终通过各段条件并将该扩展用例窗口设为 60 秒。

```bash
npm --prefix web/studio run build
go build -trimpath -o web/studio/.build/studiod ./cmd/studiod
go build -trimpath -o web/studio/.build/wfctl ./cmd/wfctl
npm --prefix web/studio run e2e -- --workers 1 --grep 'explores one live world from global tiles'
GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" WF_STUDIO_COMMITTED_TILES_E2E=1 \
  go test -count=1 -v -timeout=15m ./tests/distributed \
  -run '^TestCommittedSpatialTilesKeepOneEntityAcrossHandoffAndOutage$'
```

[实际日志](evidence/precise-trace-and-receipt-e296.log)。

## E297 Management 资源上界复验

T439 2026-12-08，Darwin arm64、Go 1.27.1。对有限瓦片查询的父级取消和默认截止、宽视口槽位释放、扩展和宽视口单次 Runtime 读取、慢消费传输及真实 Runtime 持续运行各重复两次。竞态执行出口均为零。按当前协议逐行编码，保留有界读缓冲和单次写截止。实际持久运行的聚合推送采样见 T422，千实体 Expanded 和万实体 Wide 浏览器基线见 T434 与 T370。

```bash
go test -race -count=2 -v ./management/v1 ./management/local ./internal/studio \
  -run '^Test(StalledManagementTileTransportKeepsRuntimeLive|SpatialTileHandlerEnforcesFiniteQueryDeadline|WideViewportAdmissionIsBoundedAndReleasesOnCancel|ExpandedViewportUsesOneRuntimeTickAndKeepsNormalPagesBounded|WideViewportCapturesOneTickAndPreservesLegacyBounds|SlowConsumerWriteStopsAtDeadline)$'
```

[实际日志](evidence/observation-resource-boundaries-e297.log)。

## E299 冻结合入版本的引擎普通、竞态和 vet 全量回归

T440 2026-12-08，Darwin arm64、Apple M4、Go 1.27.1。使用包含 E287 持久化移动者的 E288 冻结工作区，执行 `make verify GO_TEST_TIMEOUT=35m`，退出 0。命令实际调用 `go test -timeout=35m ./...`、`go test -timeout=35m -race ./...` 和 `go vet ./...`。普通及竞态分布式套件均通过。后续标准 SLG 默认配置已另行运行实际 Chromium 及 Go 竞态，见 T436、T437；此处仅报告本次冻结版本。 [实际全量日志](evidence/engine-full-regression-e299.log)

## E298 事件驱动的计划移动者瓦片与回放

T441 2026-12-08，Darwin arm64、Go 1.27.1、真实事件驱动 SLG、Chromium 和隔离的真实 mTLS 管理监听器。两个计划位置指令只计同一个活目标。真实取消、跨 Cell 提交、队列耗尽和实体删除更新瓦片。真实 wfctl 读取 0→1→0，分别对应初始、March 和 Pause。真实 Chromium 也观察到 0→1→0 的聚合，使用正式解码器验证归档 SHA-256 与筛选字段，回放显示 Planned movers。生产 Viewer 和其他 World 的 Developer 均收到 403，有当前 World 诊断权限的 Developer 读取到队列真实计数。

```bash
go test -race -count=2 ./engine/world -run 'TestSpatial(PlanMover|Mover|Tiles)'
go test -race -count=2 ./cmd/wfctl -run '^TestWfctlReadsActualSLGPlannedMoverTiles$'
go test -race -count=2 ./internal/managementhttp -run '^TestProtectedManagementRestrictsPlannedMoverTiles$'
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- --workers 1 --repeat-each 2 --grep 'shows the live SLG timer hotspots'
```

以上命令与涉及包的 Go 短测试均退出 0。录制脚本最初直接读取归档外层。最终版本使用正式归档解码器，保留完整性和实际三阶段统计断言。 [实际日志](evidence/slg-planned-movers-e298.log)

T442 同机单 CPU 运行 `go test -run '^$' -bench '^BenchmarkScheduledPositionMoverIndex' -benchtime=300ms -count=5 -cpu=1 -benchmem ./engine/world`。先在 E293 基线中加入同一基准的关闭索引分支，再执行当前版的关闭与开启分支，均退出 0。Python Decimal 中位数和 awk 排序分别复得 116.0、119.6、221.9 ns/op，各组为 160 B/op、1 次分配。启用与关闭相差 102.3 ns/op。这个边界微基准反复创建首个计划目标并移除最后一个计划目标。 [原始结果及宿主采样](evidence/slg-planned-movers-cost-e298.log)

## E300 含事件驱动本地移动者的冻结回归

T443 2026-12-08，真实 Studio 两个服务、真实 Chromium、Darwin arm64、Go 1.27.1。在包含 E298 的冻结工作区执行 `make studio-test`、`make studio-e2e`、`go test -race -short -count=1 ./...` 和 `go vet ./...`，均退出 0。默认 77 项 Chromium 及 54 项 Vitest 通过。触控板、原生焦点与 GPU 条件用例见 T426、T332、T410。 [实际运行日志](evidence/studio-regression-e300.log)

## E301 真实持久 SLG 计划移动者

T444 2026-12-08，Darwin arm64、Go 1.27.1、原生 etcd 3.7.1、Coordinator、持久 `worldd` 双 Worker、Studio 与 Chromium。两个已提交位置定时器只计一个实体。持续正本 NDJSON 按实际存储修订依次观测空、West 一个、East 一个、空。修订分别为 11、12、13，实际权威保持 West。wfctl 对同一存储谱系读取精确统计。Chromium 发起实际 SLG 命令触发隔离实验，确认精确密度和状态栏从零到一再归零。原有 FixedTick 紧凑运动与定时器测试通过，并验证此模式不公布事件驱动的计划移动者接口。第一次长流被有限请求客户端提前截止，最终按独立流上下文设置总截止。

```bash
npm --prefix web/studio run build
go build -trimpath -o web/studio/.build/studiod ./cmd/studiod
GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" WF_STUDIO_COMMITTED_PLAN_TILES_BROWSER=1 \
  go test -race -count=1 -v -timeout=15m ./tests/distributed \
  -run '^Test(CommittedSpatialTilesReadEffectiveCompactMotion|CommittedPlanMoverTilesFollowDurableSLG)$'
```

构建与真实多进程测试退出 0。指标统计有排队位置指令的活逻辑实体，独立于实时速度估计和 Worker 拓扑。 [实际运行日志](evidence/committed-plan-movers-e301.log) · [现场 Chromium 图像](evidence/committed-slg-plan-moving.png)

## E302 瓦片响应字节预算和局部层级审查

T445 2026-12-08，Darwin arm64、Go 1.27.1。执行 `go test -race -count=2 -v ./management/v1 -run '^TestSpatialTileHandlerEnforcesFinite(ResponseBudget|QueryDeadline)$'`，退出 0。隔离的 HTTP 契约测试在恰好 2 MiB 时读取完整 JSON，多一个字节时收到有界的 budget_exceeded 错误。测试包括多字节 UTF-8，并测默认截止及更短的父级截止。实际 Runtime 响应与资源行为分开核对 T351、T390、T404 和 T427。局部聚合的五级精确性见 T396，Ghost 排除见 T27–T29、T351。 [实际日志](evidence/tile-response-budget-contract-e302.log)

## E303 已测聚合帧预算驱动地图粒度

T446 2026-12-08，Darwin arm64、Go 1.27.1、Studio、独立真实十万实体 Runtime 和 Chromium。两轮使用同一真实世界范围。独立读取首帧的实际 NDJSON 字节，256 个瓦片为 27,296 字节。通过导航设置选择 8 KiB 后，Studio 按已测份量降低下一次真实订阅的上限，64 个瓦片为 7,192 字节。世界总数保持 100,000，重新选择 256 KiB 后恢复完整的 256 瓦片。两轮通过，正式构建和前端测试退出 0。

```bash
npm --prefix web/studio run build
go build -trimpath -o web/studio/.build/studiod ./cmd/studiod
go build -trimpath -o web/studio/.build/wfctl ./cmd/wfctl
WF_STUDIO_BROWSER_BENCHMARK=1 WF_STUDIO_BENCH_GLOBAL_TILES=1 WF_STUDIO_BENCH_ENTITIES=100000 \
  WF_STUDIO_BENCH_MOVERS=0 WF_STUDIO_TILE_NETWORK_BUDGET=1 \
  npm --prefix web/studio run e2e -- --workers 1 --repeat-each 2 --grep 'uses measured aggregate frame bytes'
```

每个观察作用域由实际基线测量形成目标。服务器硬字节上界继续生效。 [独立字节记录](evidence/measured-frame-budget-e303.json) · [实际日志](evidence/measured-frame-budget-e303.log)

## E305 并发玩家观察帧与实际配置写入限流

T447 2026-12-08 19:05 CST，Darwin arm64、Go 1.27.1，工作区基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`。通过同步门控制一次实际 Runtime 读的顺序。正式游戏观察会话在查询开始后仍发布序号 1、配置修订 1、原进入范围和完整成员基线。查询期间正式 MMO Profile 接受修订 2。下一个真实帧发布序号 2、新生效范围，并恰好报告一个原成员离开。并发的相同修订写入只接受一个。禁用玩家配置的独立 Profile 拒绝写入。真实 Sandbox HTTP 接受 Debug 创建和 11 次玩家配置，后续玩家配置与 Debug 移除均收 429，实际 Profile 和 Runtime 保持原修订，额度窗口恢复后两个实际写入成功。

```bash
GOMAXPROCS=2 go test -p=1 -race -count=2 -v ./profiles/mmo ./internal/studio \
  -run '^Test(PlayerObserver(PolicyAndMembershipInActualMMO|SampleKeepsItsRevisionDuringUpdate|ConcurrentWritersRequireSameRevision)|SandboxObserverWritesShareBoundedAdmission)$'
```

四项各执行两次，退出 0。首次增强用例将外部测试包的帧类型写成了无包限定名，编译失败，限定为 `mmo.PlayerObservationFrame` 后复验。 [实际日志](evidence/observer-pending-frame-and-admission-e305.log)

## E304 双浏览器瓦片帧目标的等时对照

T448 2026-12-08 19:01–19:12 CST，Apple M4、Go 1.27.1、原生 gRPC etcd 3.7.1、紧凑持久化、两个实际 Worker 和两路真实软件 Chromium。两次独立世界相同为 100,000 个实体，两个 Worker 均达到已封存的持久化修订 4176。各轮真实检查 West 发布 50,000 个实体、参考详情窗 391 个实体和全范围 256 瓦片，冷查询分别 1.677 和 1.768 秒。两个持续观察窗口分别使用默认 256 KiB 和 8 KiB 目标。每轮记录约 90 秒的空载、活跃与释放后窗口，两轮实际浏览器测试及 Go 集成均退出 0。

```bash
npm --prefix web/studio run build
go build -trimpath -o web/studio/.build/studiod ./cmd/studiod
for target in 256 8; do
  GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" GOMAXPROCS=4 \
    WF_STUDIO_DURABLE_PROJECTION_READY=1 WF_STUDIO_DURABLE_AGGREGATE_COMPACT=1 \
    WF_STUDIO_DURABLE_AGGREGATE_ENTITIES=100000 WF_STUDIO_DURABLE_AGGREGATE_BROWSER=1 \
    WF_STUDIO_DURABLE_AGGREGATE_PAIRED_BASELINE=1 WF_STUDIO_DURABLE_AGGREGATE_STABILITY_SECONDS=90 \
    WF_STUDIO_DURABLE_AGGREGATE_OBSERVATION=aggregate-only WF_STUDIO_DURABLE_AGGREGATE_TARGET_KIB="$target" \
    WF_STUDIO_DURABLE_AGGREGATE_ARTIFACTS="/tmp/wf-frame-budget-$target" \
    go test -count=1 -v -timeout=20m ./tests/distributed -run '^TestLargeCommittedSpatialTilesCoverPersistentSpace$'
done
```

默认配置两浏览器各见 256 个瓦片。8 KiB 两浏览器各见 64 个瓦片。两组实际显示完整的 100,000 个实体，未建立详情连接，关闭后活动瓦片流为零。服务端活跃窗口实际应用正文从 188,124 B 变为 148,654 B，按各自窗口归一化从 2,088.83 B/s 到 1,648.54 B/s，下降 21.08%。缩小瓦片前用于测量的基线使初次连接应用正文从 61,856 B 增至 72,410 B。两组活跃 Worker 每秒 Tick 尝试均约 1.69 次，已记录的 Tick 错误增量为 0。字节、窗口和差值分别用 Python Decimal/时间差与 Node 独立计算。宿主负载非恒定，当前没有可归因的 Tick 改善。

首轮未配置封存修订等待。West 只发布了部分索引，真实参考范围仅返回 352 个实体，未达到实际 391。该轮退出非零，修正测试启动条件后复跑；不用于结果。

[默认预算原始报告](evidence/durable-aggregate-budget-256kib-e304.json) · [8 KiB 原始报告](evidence/durable-aggregate-budget-8kib-e304.json) · [实际日志](evidence/durable-aggregate-budget-e304.log)

## E306 真实 Runtime 瓦片密度和合成画布

T449 2026-12-08 19:14 CST，Apple M4、真实独立 Runtime 和 Chromium。完整 1,024,000 × 512,000 Space 内有 100,000 个静止逻辑实体。从独立正式 Management 请求核对三块相邻瓦片分别有 0、600、700 个实体，然后从 Studio 实际画布截图读取各瓦片内部的 RGBA。每种渲染后端独立两轮，实测绿色通道依次为 36、148、150。两轮实际 WebGL2 自报 Apple Metal，另外两轮实际自报 SwiftShader。四份用例通过，退出 0。系统沙箱内的首次启动被 macOS 拒绝分配 Chromium 本机 Mach 端口，使用独立授权复验。

```bash
npm --prefix web/studio run build
go build -trimpath -o web/studio/.build/studiod ./cmd/studiod
go build -trimpath -o web/studio/.build/wfctl ./cmd/wfctl
for renderer in metal swiftshader; do
  WF_STUDIO_BROWSER_BENCHMARK=1 WF_STUDIO_BENCH_GLOBAL_TILES=1 WF_STUDIO_BENCH_ENTITIES=100000 \
    WF_STUDIO_BENCH_MOVERS=0 WF_STUDIO_BENCH_GPU="$renderer" \
    npm --prefix web/studio run e2e -- --workers 1 --repeat-each 2 --grep 'paints actual aggregate density'
done
```

[四份像素报告](evidence/rendered-spatial-density-e306.json) · [实际画布](evidence/rendered-spatial-density-e306.png) · [原始日志](evidence/rendered-spatial-density-e306.log)

## E308 历史瓦片预算和真实相机指针

T450 2026-12-08 19:18–19:34 CST，Apple M4、Go 1.27.1、实际 Chromium、隔离 MMO Sandbox 与独立 Runtime。初次冻结的 `make studio-e2e` 通过 75 项，跳过 3 项独立原生专项，有 2 项失败，退出 2。相机测试过早读取尚未由渲染器填充的 DOM 文本。百万单位 Space 的 AOI 测试从旁路光标读数回推拖柄，在部分试验中与本次实际绘制坐标相差约 33.5 CSS 像素。用可读相机状态和实际已绘制的拖柄坐标等待真实输入就绪。指针只在实际开始地图动作或命中拖柄时被捕获，聚焦避免滚动改写已命中的坐标。三个串行组各通过相机键位、普通地图指针、Player AOI、百万单位 Space 的圆形与矩形测试，共 12 项实际通过。该组当时还有 3 项独立的瓦片测试失败，定位为打开的详情覆盖滚轮落点，以及后续定位偏离目标。移动正常滚轮落点并在进入窄视口时收起详情后，最终瓦片组九项全部通过，退出 0。

旧完整聚合页换代时以实际 UTF-8 编码计入 2 MiB 总预算。页面显示已留存的历史窗口和正文等效字节。独立测试精确命中多字节容量边界，换作用域、过期和超过窗口数均被释放。真实 Chromium 检查旧页等待替换时的标记、收到新页后的非零历史量和五秒后归零，并最终获得包含真实 landmark 的详细视口。55 项 Vitest 和正式构建通过。该计量表示编码正文，浏览器进程 JS 堆与 GPU 生命周期见 T367、T410。

```bash
npm --prefix web/studio run build
npm --prefix web/studio test
npm --prefix web/studio run e2e -- --workers 1 --repeat-each 3 \
  --grep 'keeps the last real tile frame|prefetches the next live tile window|chooses a smaller full-world tile window'
npm --prefix web/studio run e2e -- --workers 1 --repeat-each 3 \
  --grep 'preserves a real AOI drag|applies the default camera keys|pans, zooms, box selects|drags and applies the real Player Observer AOI'
```

[实际初轮和专项复验日志](evidence/historical-tile-budget-and-native-input-e308.log)

## E309 带请求标识的真实玩家 Observer 配置重试

T452 2026-12-08 19:34–19:40 CST，Darwin arm64、Go 1.27.1，工作区基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`。两路真实 MMO Profile 并发提交同键和同一修订，只产生一次生效事件，两个调用都收到修订 2，其中一个是重试结果。相同键改用其他半径返回冲突并保留生效状态。带键重置只恢复一次，旧请求无法覆盖更新的修订。不同玩家可独立使用相同键。实际生产模式 mTLS 下，正式 wfctl 重发同一请求文件取得同一回执，Viewer 重发仍拒绝，独立历史和计数检查仅有一次变更，访问日志标记重试。原生 etcd 和真实双 Worker 运行同一 Gateway Profile，经过正式 CLI、实际玩家成员、配置修订、授权拒绝、真实权威迁移和退出清理。两次本地竞态复验及一次持久双 Worker 竞态退出 0。

```bash
GOMAXPROCS=3 go test -race -p=1 -count=2 -v ./profiles/mmo ./cmd/wfctl ./internal/managementhttp ./internal/studio \
  -run '^Test(PlayerObserverRetriesUseOneActualConfigurationDecision|WfctlPlayerObserverManagementOverMutualTLS|SandboxObserverWritesShareBoundedAdmission)$'
GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" GOMAXPROCS=3 \
  go test -race -count=1 -v -timeout=8m ./tests/distributed \
  -run '^TestGatewayControlsActualCrossWorkerPlayerObserverOverMutualTLS$'
```

扩展 CLI 的首轮在事件查询时实际触发限流。复验等待独立历史检查所需的下一次真实额度窗口，继续使用原权限和限流入口。单份回执只关联玩家会话的当前配置。 [本地与双 Worker 实际日志](evidence/player-observer-request-retry-e309.log)

## E311 冻结 Studio 浏览器回归和工程边界复核

T453 2026-12-08，Apple M4、Go 1.27.1、正式 Studio 和 Chromium。冻结源码包含 E308 历史瓦片字节预算及鼠标定位改动，以独立 Web 服务端口执行 `make studio-e2e`，退出 0。77 项默认浏览器通过，三个条件专项由 T426、T332、T410 分别验证。单元和构建见 E308。此冻结早于 E309 玩家请求重试，带键重试的生产 mTLS 和真实 Gateway 验收见 T452。 [实际浏览器及 Vitest 日志](evidence/studio-input-and-cache-regression-e311.log)

T454 2026-12-08，在指定工作区执行 `python3 -B tools/studio_architecture.py`、`python3 tools/studio_acceptance.py`、`python3 tools/studio_acceptance.py --interactive --verify-artifacts`、`python3 -m unittest discover -s tools -p studio_acceptance_test.py` 及 `git diff --check`。依赖分析未发现 Runtime 反向依赖，原契约检查清单 81/81、明细 1,414/1,414，12 个验证器测试通过。用 `git diff --name-only -- docs/studio/acceptance-matrix.md docs/studio/COMPLETION_GOAL.md` 核对两份原契约文件在当前工作区没有差异。对真实 AOI 预览、权威转移、来源健康、独立观察和负载证据补齐专项追踪。 [阶段工程复核](architecture.md#工程复核与交付边界)

## E310 紧凑持久化冷读候选对照

T455 2026-12-08 19:48–20:00 CST，Apple M4、Go 1.27.1、原生 etcd 3.7.1。隔离候选在已锁定的持久修订内复用跨分页的同一运动页，由两次竞态运行比较只当前页和跨边界页。读取计数由 8 变为 4，1,024 个隔离测试构造的有效持久记录由两条正式解码路径逐一核对。真实双 Worker 继续验证物理 Cell 与权威独立、真实运动位置与计时器、已提交移动者停止增量。独立真实十万实体试验成功定版在修订 4176，两 Worker 追上该修订且 391 条参考详情、256 个全图瓦片正确。

随后 A/B/B/A 在各自创建的真实双 Worker 与同拓扑 Space 中，固定同负载与 `GOMAXPROCS=3`。四轮均退出 0。基线 A 冷读为 5.399614083、8.910158750 秒，候选 B 为 10.209185417、10.364923417 秒。两组中值为 7.1548864165 和 10.2870544170 秒，Python Decimal 与 awk 独立核算。候选窗口的宿主一分钟负载由 7.38 至 10.80，趋势不同。当前读路径改动未提交到指定工作区，保留真实性能结果、原门槛与独立范围正确性。

```bash
go test -race -p=1 -count=2 -v ./internal/authority -run '^Test(CompactSpatialScan|CommittedSpatialScan|CommittedSpatialWindows)'
GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" GOMAXPROCS=3 \
  WF_STUDIO_DURABLE_PROJECTION_READY=1 WF_STUDIO_DURABLE_AGGREGATE_COMPACT=1 WF_STUDIO_DURABLE_AGGREGATE_ENTITIES=100000 \
  go test -count=1 -v -timeout=12m ./tests/distributed -run '^Test(LargeCommittedSpatialTilesCoverPersistentSpace|CommittedSpatialTilesReadEffectiveCompactMotion)$'
```

交叉轮只选 `TestLargeCommittedSpatialTilesCoverPersistentSpace`，同一参数按 A/B/B/A 执行并分别记录宿主负载。 [实际竞态、持久集成和四次运行日志](evidence/compact-cold-comparison-e310.log)

## E312 SLG 玩家雾区的真实范围

T456 2026-12-08 19:58–19:59 CST，Apple M4、Chromium、实际 SLG Sticky Authority Sandbox。浏览器独立读取 `/studio/v1/player-view` 的真实响应，同一采样序号的地图阴影边界与 Runtime 范围逐轮一致。实际 March 后真实相机区域移动，中立资源进入，已知友方据点离开，对方城市保持不可见。Event Timeline 显示同一运行时 Observer 引用的真实 Enter 和 Leave。切回 Admin 释放玩家雾区覆盖。正式构建、55 项 Vitest 和三轮 Chromium 均通过。检查了实际截图的边界、遮罩与玩家可见栏。

```bash
npm --prefix web/studio run build
npm --prefix web/studio test
npm --prefix web/studio run e2e -- --workers 1 --repeat-each 3 --grep 'renders the SLG troop fog view'
```

[实际地图](evidence/slg-authorized-fog-e312.png) · [实际浏览器日志](evidence/slg-authorized-fog-e312.log)

## E313 玩家 Observer 连续采样速率

T457 2026-12-08 20:01–20:05 CST，Darwin arm64、Apple M4、Chromium、Go 1.27.1、etcd 3.7.1。以 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 工作树为基准，冻结本段列出的改动。Sandbox 使用真实 MMO Player Observer，实际缩小半径和成员上限，以独立 Management 响应核对相同投影实际 Leave 及相邻时间，再核对对比面板所示速率。三轮浏览器、55 项 Vitest、正式构建、本地 Go race 两轮及双 Worker Gateway mTLS race 分别退出 0。重同步仅提供基线。速率代表实际相邻区间。用 Decimal 与 JavaScript 分别复算三份浏览器产物。

```sh
go test -p=1 -race -count=2 -v ./profiles/mmo ./cmd/wfctl ./management/v1 -run 'Test(WfctlPlayerObserverManagementOverMutualTLS|PlayerObservation|PlayerObserverRetries)'
GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" GOMAXPROCS=3 go test -race -count=1 -v -timeout=8m ./tests/distributed -run '^TestGatewayControlsActualCrossWorkerPlayerObserverOverMutualTLS$'
cd web/studio
npm run build
npm test
npx playwright test tests/live.spec.ts --grep 'compares real Debug Observers and isolates the player view' --repeat-each=3 --workers=1
```

[实际观察区间与浏览器结果](evidence/player-observer-rate-e313.json) · [原始运行日志](evidence/player-observer-rate-e313.log)

## E307 完整引擎回归

T451 2026-12-08 19:26–20:09 CST，Apple M4、Darwin arm64、Go 1.27.1、本机独立 etcd。冻结工作区基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，包含 E301、E303、E305、E306。执行 `make verify GO_TEST_TIMEOUT=35m`，退出 0。完整分布式包普通测试耗时 1268.702 秒，竞态耗时 1224.701 秒，随后 `go vet ./...` 完成。E308 之后前端与 Observer 更改使用后续冻结执行。 [原始日志](evidence/engine-regression-e307.log)

## E314 四 Worker 原固定时隙复验

T458 2026-12-08 20:10–20:15 CST，Apple M4、Darwin arm64、Go 1.27.1、本地原生 etcd 3.7.1。冻结工作区基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，包含 E312 与 E313。完整引擎竞态退出后，按 [原预算 V405](../verification-evidence.md#v405-四-worker-原预算复验) 执行 Runtime only、Management idle、Management active、Studio live，再反向执行。所有阶段完整执行 40 轮、1,280 次输入、320 次 AOI 观察，无业务错误。两次 Studio 实际流无截断。七个阶段通过；A 组 Management active 有五轮超过原 500 ms 时隙，退出 1。原起始宿主负载和各 Worker 样本保留，无充分证据归因于单一子系统。首次编排变量名称与 zsh 内置选项重名，参数解析拒绝且没有启动 Runtime。下列实际场景仍使用原阈值。

```sh
python3 tools/capacity.py --output /tmp/wf-e314-ARM --workers 4 --scenarios mmo \
  --entities 10000 --observers 8 --movers 32 --duration 20s --round-interval 500ms \
  --tick-hz 20 --tick-sample-ms 1000 --process-sample-ms 1000 --seed 42 --timeout 180 \
  --revisioned-work-index --durable-sticky-ownership --mmo-setup-spawn-batch \
  --replica-spatial-index --parallelism 32 --studio-observation PHASE OPTIONS
go run ./cmd/wfctl scenarios run -id performance-regression -junit /tmp/wf-e314-smoke.xml
```

非 Runtime only 阶段的 OPTIONS 为 `--studio-collection off`，Studio live 追加 `--studio-viewport wide`。每阶段独立设置输出。CLI 短回归退出 0，三个进程内阶段各完成 20 个 Tick。实际活动 Management 完成四个视口，响应 P95 为 1.314 ms。两套独立计算核对时隙故障和业务计数。原始目录 `/private/tmp/worldfabric-e314-performance.02pnrAfU`。 [机器可读结果](evidence/layered-performance-e314.json)

## E315 真实 SLG 行军路线图层

T459 2026-12-08 20:15–20:17 CST，Apple M4、Chromium、Go 1.27.1。冻结工作树基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，包含 E312/E313。真实 SLG Sticky Authority Sandbox 由浏览器发送 March。使用实际 `/studio/v1/troop` 返回的路点和相机坐标定位近景截图中段，核对路线图层启用、关闭与恢复。浏览器仅对独立场景历史读取注入断线。Runtime、路线接口及其实际响应保持真实。三个路线用例和三个真实计划定时器用例通过。检查图像中的实际紫色折线、边界和当前部队位置。该路线来自场景已授权的 SLG 部队。独立轮询在卸载和视角切换时走同一个取消作用域。

```sh
npm --prefix web/studio run build
cd web/studio
npm run e2e -- --grep 'draws the actual SLG march route|shows the live SLG timer hotspots' --repeat-each=3 --workers=1
```

[Chromium 图像](evidence/actual-slg-march-route-e315.png) · [实际路点及像素核对](evidence/actual-slg-march-route-e315.json) · [运行日志](evidence/actual-slg-march-route-e315.log)

## E316 既有真实验收的逐项追踪复核

T460 2026-12-08，Darwin arm64。根据原契约复核空间查询、Studio 传输和资源成本、浏览器堆与 GPU、聚合图中的所选实体，以及实际浏览器验收的路径和适用范围。专项矩阵补录已有证据。Runtime 持续开销仍为 Partial，对应 E314 的超期仍保留。以 `python3 tools/studio_acceptance.py --interactive --verify-artifacts` 复核条目、证据摘要和契约锚点，再用独立 awk 逐行复算状态。两种检查退出 0。未修改旧 Completion Goal 验收记录。

## E318 含路线修复的 Studio 回归

T461 2026-12-08 20:19–20:29 CST，Apple M4、Darwin arm64、Go 1.27.1、真实 Chromium、真实 Sandbox 和独立 Runtime。冻结工作区基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，含 E312、E313 与 E315 代码。依次运行 `make studio-test`、`make studio-e2e`、`go test -race -short -count=1 ./...` 与 `go vet ./...`，均退出 0。55 项 Vitest 和 78 项默认 Chromium 通过，3 项条件用例由 E281、E192、E269 的真实原生专项独立验收。架构检查无反向依赖违规。带此次后续 Observer 活动计数的版本单列。 [原始命令结果](evidence/studio-final-regression-e318.log)

## E317 全世界观察面板的真实移动者

T462 2026-12-08 20:23–20:30 CST，Apple M4、Darwin arm64、Go 1.27.1、原生 etcd 3.7.1、实际 Chromium。基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 的隔离工作树，包含 E315。Go 真实事件队列与边界契约两轮通过。实际 SLG Sandbox 三次执行真实 March，在 World population 与瓦片图层独立看到 0→1→0。持久双 Worker 以两个已提交位置指令对同一部队只计一个。实际根视图修订 11 核对逻辑总量与移动数，之后区域流记录 West 到 East，最后归零。独立持久紧凑移动用例确认全图非零速度人口与已提交位置、所属 Cell 和权威来自同一份根样本。真实 Chromium 读取持久 EventDriven 场景，查看全图计划移动者 0→1→0。两套 Runtime 竞态和浏览器子测均退出 0。核对真实截图中的计划移动者、逻辑总量、空间位置及独立权威列。

```sh
go test -p=1 -race -count=2 -v ./engine/world ./management/v1 -run 'Test(SpatialPlanMoverTilesFollowRealEventQueue|WorldOverviewRequiresBoundedMoverCounts)'
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- --grep 'shows the live SLG timer hotspots' --repeat-each=3 --workers=1
GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" WF_STUDIO_COMMITTED_PLAN_TILES_BROWSER=1 \
  go test -p=1 -race -count=1 -v -timeout=15m ./tests/distributed \
  -run '^Test(CommittedSpatialTilesReadEffectiveCompactMotion|CommittedPlanMoverTilesFollowDurableSLG)$'
```

[实际日志](evidence/whole-world-movers-e317.log) · [真机浏览器截图](evidence/whole-world-movers-e317.png)

## E321 工程约束回链复核

T463 2026-12-08，Darwin arm64，Git 基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb`。结合最近完整引擎及 Studio 回归、持久集群故障、受控 Production mTLS、索引 ADR 和资源证据，逐项补录工程约束。批量读取基点跟踪测试并比较当前同路径同名测试，基点的 1,295 个 Go 测试及 90 个浏览器用例仍在。Git 模式检索独立复核两个基点数量。范围限于测试路径及名称，覆盖率变化保留单独验收。搜索前端全局 keydown 有一处注册，在统一 Input Router。当前旧 Completion Goal 和旧验收矩阵无差异，暂存区为空。工程最终门槛和待验模式继续按矩阵跟踪。

```sh
git grep -E -h '^func Test[A-Za-z0-9_]+\(' HEAD -- '*_test.go'
git grep -E -h "test(\.(only|skip))?\([[:space:]]*['\"]" HEAD -- 'web/studio/tests/*.spec.ts'
git diff --cached --name-only
git diff --name-only -- docs/studio/COMPLETION_GOAL.md docs/studio/acceptance-matrix.md
python3 tools/studio_acceptance.py
python3 tools/studio_acceptance.py --interactive --verify-artifacts
```

## E319 主动 Management 的 Worker 并发上限对照

T464 2026-12-08 20:31–20:33 CST，Apple M4、Go 1.27.1、原生 etcd 3.7.1，真实四 Worker。沿用 E314 冻结和原 `management-active` 命令，依次按默认、`--worker-gomaxprocs 2`、`--worker-gomaxprocs 2`、默认运行。首个编排在 Bash 3 的空参数数组检查失败，未启动任何 Runtime。修复后四组均退出 0，使用同一未变的 500 ms 时隙。默认组的实际 Management P95 分别为 21.468666 和 25.884333 ms，限流组分别为 31.064666 和 25.516500 ms。四组无业务错误及超期时隙。对照保留实际宿主负载。数据未支持采用此 Worker 并发上限。 [实际机器报告](evidence/four-worker-thread-cap-e319.json)

## E320 当前冻结完整四 Worker 对照

T465 2026-12-08 20:33–20:37 CST，Apple M4、Darwin arm64、Go 1.27.1、原生 etcd 3.7.1，工作区基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，包含 E317 的全图移动者。按 E314 完整命令与正反顺序，再测四个阶段。两轮 Management active 和 Studio live 均退出 0。A 组纯 Runtime 出现一个超时隙，退出 1。全部八组均完成 40 轮、1,280 次输入、320 次 AOI 查询，无业务错误。该次失败发生在无任何观察消费者的基线。仍需在资源明确的参考环境复验。原始阶段文件 `/private/tmp/worldfabric-e320-performance.4Uf6rtmS`。 [实际机器报告](evidence/four-worker-layered-e320.json)

## E322 隔离 ARM64 Linux 四 Worker 对照

T466 2026-12-08 20:41–20:46 CST，OrbStack Linux aarch64，Go 1.23.0，Python 3.11.2，原生 arm64 etcd 3.7.1。冻结范围含 E317。以 `golang:1.23.0-bookworm` 启动无外网的临时容器，设置 `--cpuset-cpus 0-7 --memory 8g`。本地仓库的固定 etcd 镜像摘要用于提取 arm64 二进制。使用 E314 同一容量命令、原时间窗口和正反顺序。八个实际阶段均完成 40 轮及全部输入和观察。两个 Studio Live 均通过。反序组的直接 Management 主动读取有四个原定时隙超期，其余阶段退出 0。保留环境、退出和实际资源采样。原始脚本和数据 `/private/tmp/worldfabric-e322-linux.TAlQPmA3`。 [机器可读结果](evidence/four-worker-linux-e322.json)

## E324 Worker 宽视口分配候选

T467 2026-12-08 20:49–20:53 CST。以 E322 同一 ARM64 Linux 参考环境固定原主动 Management 工况。候选只缩小按请求最大容量预分配的中间数组，并在得到实际候选数量后分配响应记录。以 A、B、B、A 顺序采集。两个 A 组通过，两个 B 组有一个超期时隙。所有阶段请求规模和状态正确性保持，全部完成 40 轮。真实进程的综合累计分配在 A 组约 11.17、7.65 GB，B 组约 10.30、9.96 GB，样本不足以支持整机分配或持续时隙改善。保留候选隔离。Go 短竞态随后通过。初次短竞态因检查默认 macOS Go 缓存权限未进入测试，改用已隔离缓存后通过。独立双 Worker 与真实 etcd 的宽视口契约通过，West 返回同一拓扑下的 10,000 个已投影实体，真实总量为 10,001。保留排序、截断、来源和取消语义。

```sh
GOCACHE=/private/tmp/worldfabric-studio-gocache go test -race -short -count=1 ./internal/meshnode ./internal/meshreplica ./management/worker ./management/v1
GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" go test -p=1 -count=1 -v -timeout=10m ./tests/distributed -run '^TestPersistentWorkerProvidesOneWideProjectionSample$'
```

性能组在 E322 的容器规格上复用 E314 的 `management-active` 选项，原始数据 `/private/tmp/worldfabric-e324-linux.Pft9hcQI`。 [交叉实验](evidence/wide-viewport-allocation-abba-e324.json) · [实际宽视口与竞态](evidence/wide-viewport-allocation-compat-e324.log)

## E325 有符号 Chunk 的真实实体统计

T468 2026-12-08 20:54–21:09 CST，Apple M4、Go 1.27.1、Chromium。冻结工作树包含 E317，基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb`。真实本地 Space 使用横跨两个 Cell 的 Chunk。通过负坐标、紧邻边界的可表示坐标、实际跨 Cell 移动及另一 Space 的相同坐标复核实体数，正式 Management 返回实际计数，未保存地图记录的空 Chunk 返回零。TLS 管理测试验证 Viewer 禁用、开发者允许以及跨 World 拒绝。生产路由测试验证诊断权限和禁止写入。真正的 wfctl 两轮读取实时非空 Chunk。三个 Chromium 用例通过，从正式响应独立核对实际 Chunk 边界和空 Chunk 计数，同时复验 Region、Cell、相机历史和书签。初试夹具的重复 Cell ID 和浏览器响应断言类型已修正。实际截图已检查。精确批量 Chunk 订阅与持久多 Worker 能力尚未验收。

```sh
go test -race -count=2 -p=1 -v ./management/local ./internal/managementhttp ./internal/studio \
  -run 'Test(Chunk|ProtectedManagementUsesTLSRolesScopesAndAudit|ProductionSpatialTilesRequireDiagnosticsScope)'
go test -race -count=2 -v ./cmd/wfctl -run '^TestWfctlSpatialObservationScopeAndExitStatus$'
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- --grep 'navigates real camera destinations' --repeat-each=3 --workers=1
```

[实际 Chromium 截图](evidence/local-chunk-population-e325.png) · [实际响应](evidence/local-chunk-population-e325.json) · [运行日志](evidence/local-chunk-population-e325.log)

## E326 真实批量 Chunk 密度图层

T469 2026-12-08 21:12–21:24 CST，Apple M4、Go 1.27.1、真实 MMO Sandbox Runtime 和 Chromium。基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb` 的冻结源码，含 E325。真实 Management 在同一 Space 拓扑一次读取相邻物理 Chunk。测试复验跨 Cell、移动后计数、过宽窗口拒绝、mTLS Viewer 拒绝、授权采样及 Production 权限。初次授权回归沿用同一测试账户而触及真实限流，增加同权限独立夹具账户后两轮通过，限流保持。首个浏览器组四项通过。截图复核发现 AOI 图例盖住计数图例，布局修正后实际 Chromium 再通过两轮。两轮均从 Runtime 返回 60 个 Chunk，其中 5 个有实际实体。关闭图层移除相应密度。55 项 Vitest 通过。持久 Worker 不声明物理 Chunk 窗口能力。

```sh
go test -p=1 -race -count=2 -v ./management/local ./internal/managementhttp ./internal/studio \
  -run 'Test(Chunk|ProtectedManagementUsesTLSRolesScopesAndAudit|ProductionSpatialTilesRequireDiagnosticsScope)'
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- --grep 'paints bounded Runtime Chunk density' --repeat-each=2 --workers=1
```

[实际密度图像](evidence/chunk-density-window-e326.png) · [真实响应](evidence/chunk-density-window-e326.json) · [运行日志](evidence/chunk-density-window-e326.log)

## E328 含单 Chunk 查询的 Studio 及引擎回归

T470 2026-12-08 21:11–21:23 CST，Apple M4、Darwin arm64、Go 1.27.1，实际 Chromium、真实 Sandbox 与独立 Runtime。冻结范围含 E325 的正式 Chunk 和 wfctl。执行 `make studio-test`、`make studio-e2e`、`go test -race -short -count=1 ./...` 及 `go vet ./...`，均退出 0。默认 Chromium 78 项通过，Vitest 55 项通过。三个条件用例各有 E281、E192、E269 的真实原生证据。E326 的批量与密度更新单列。 [原始回归](evidence/studio-go-regression-e328.log)

## E327 Chromium 展示反馈

T471 2026-12-08 21:27–21:31 CST，Apple M4、Darwin arm64，真实有头 Chromium 159.0.8154.6 和 ANGLE Apple Metal，真实独立 WorldFabric Runtime 与 Studio。冻结源码包含 E326，Git 基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb`。常驻负载以真实十万实体、万活跃移动者与万详细视口执行。Chromium CDP 通过 `Display::FrameDisplayed` 采集合成器的展示反馈。该事件位于 Chromium 的展示回执处理路径，macOS 后端提供 Core Animation 相关的时间和反馈。 [Chromium 合成器](https://chromium.googlesource.com/chromium/src/+/HEAD/components/viz/service/display/display.cc) · [macOS 后端](https://chromium.googlesource.com/chromium/src/+/HEAD/ui/accelerated_widget_mac/ca_layer_tree_coordinator.mm)

正式三轮各收到 21 条实际移动增量和 301 次帧回调，展示反馈为 35、30、30 条。按首末反馈的时间差，分别为 7.158、6.084、6.084 次每秒，反馈间隔 P95 为 266,661、266,662、266,664 微秒。原始时间戳通过 Python 和 jq 独立复算。观察时相机保持静止。展示反馈、应用绘制和动画回调分别计量，未以反馈推出屏幕物理刷新率。首次实测一轮通过，另一轮因实际缩放超出预定窗口只接收 5,400 个详细实体。以键盘固定真实摄像机倍率后，保留万实体校验，三轮全部通过。

```sh
npm --prefix web/studio run build
go build -trimpath -o web/studio/.build/studiod ./cmd/studiod
go build -trimpath -o web/studio/.build/wfctl ./cmd/wfctl
WF_STUDIO_BROWSER_BENCHMARK=1 WF_STUDIO_BENCH_ENTITIES=100000 WF_STUDIO_BENCH_MOVERS=10000 \
  WF_STUDIO_BENCH_WIDE=1 WF_STUDIO_BENCH_LAYOUT=clustered WF_STUDIO_BENCH_GPU=metal WF_STUDIO_BENCH_PRESENTATION=1 \
  npm --prefix web/studio run e2e -- --grep 'records Chromium frame cadence and heap' --headed --repeat-each=3 --workers=1
```

[实际展示反馈、回调和后端资料](evidence/chromium-presentation-feedback-e327.json) · [完整运行日志](evidence/chromium-presentation-feedback-e327.log)

## E329 持久化物理 Chunk

T472 2026-12-08 21:40–21:49 CST，Apple M4、Darwin arm64、Go 1.27.1、本地 etcd 3.7.1、真实双 Worker 和原生 Chromium。冻结源码基于 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，包含 E327。真实 TargetReady 期间原权威位置的 Chunk (-1, 0) 持有唯一计数。确认提交后 Chunk (1, 0) 持有唯一计数。Chromium 两条测试分别停止被观测 Worker 与当前聚合提供方，在同一存储谱系上读取断线前后的 64 个 Chunk。每次恰好一个 Chunk 有实体，计数为 1。Python、jq 独立核对实际 JSON。图层开关控制真实绘制，图例标明已提交采样。真实健康连接拒绝错误实例，节点离线时错误实例不获得持久数据。首次浏览器定位把图层复选框限定在地图区，第二轮实际浏览器通过，但测试误将失联的错误实例响应 503 限定为 404。最后修正测试后，全部正式双 Worker 用例通过。边界、偏移、缩放深度、陈旧实例和不匹配几何的 Go 契约以竞态模式跑两轮通过。

```sh
GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" make studio-committed-tiles-e2e
go test -race -count=2 ./management/v1 -run 'TestCommittedChunkGrid|TestReadCommittedChunks'
```

[真实浏览器图层](evidence/committed-physical-chunks-e329.png) · [断线前后响应](evidence/committed-physical-chunks-e329.json) · [完整运行日志](evidence/committed-physical-chunks-e329.log)

## E330 原时隙的四 Worker CPU 画像

T473 2026-12-08 21:50–21:52 CST，Apple M4、Darwin arm64、Go 1.27.1、原生 etcd 3.7.1。冻结源码截至 E329。复用 E314 的 20 秒和 500 ms 时隙，顺序为 Runtime only、Management active、Management active、Runtime only。每阶段真实完成 40 轮、1,280 次输入和 320 次 AOI。无业务错误和超期。Worker 0 CPU 画像只覆盖各自负载中的真实 12 秒，未采集其他 Worker。主动 Management 的真实 P95 分别为 34.938 和 45.151 ms。样本主要落在系统调用、线程调度、投影维护、垃圾回收及 JSON 解码。两轮 Management 的目标栈在采样中一次未见，另一次约 10 ms，不能据此归因此前的阶段超期。原失败、时间窗及预算保持。Python 和 jq 分别校验报告输入、窗口及超期。

复现时按 E314 参数指定各阶段，同时附加 `--profile-worker 0 --profile-seconds 12`。使用 `go tool pprof -top worker-0-cpu.pprof` 可检查采集到的实际用户态栈。

[原始容量报告](evidence/four-worker-cpu-observation-e330.json) · [四组原始 pprof 及元数据](evidence/four-worker-cpu-profiles-e330.zip)

## E331 半径校验和工程追踪复查

T474 2026-12-08 21:53 CST，Apple M4、Go 1.27.1，截至 E329 的冻结源码。复跑真正的 MMO Profile 与本地 Runtime Debug Observer 的既有半径回归，两轮 Go 竞态均通过。覆盖负半径、NaN、超过 Profile 上限及拒绝后的现有成员和配置不被重写。整合真实 Runtime、权限、浏览器、性能和归档证据后补录矩阵中的工程约束。 [测试日志](evidence/observer-radius-race-e331.log)

```sh
go test -race -count=2 ./profiles/mmo ./management/local \
  -run 'TestPlayerObserverPolicyAndMembershipInActualMMO|TestDebugObserversExposeRuntimeMembershipAndConfigurationEvents'
```

## E332 非美式实机键位尝试

2026-12-08 21:59–22:06 CST，真实有头 Chromium 和独立 Sandbox。按用户确认开启验收，浏览器记录物理键 `KeyA → a` 与 `KeyQ → q`，没有收到预期的 AZERTY 字符组合，窗口两次等待超时。地图确实响应了实机按键。该尝试不能验收操作系统非美式布局。条件为在真实浏览器窗口刚获得焦点时，使用已启用的非美式系统布局。已有浏览器事件语义见 E284，物理平台测试仍保留 Partial。临时使用 `WF_STUDIO_NATIVE_KEYBOARD_LAYOUT_E2E=1 npm --prefix web/studio run e2e -- tests/native-keyboard-layout.spec.ts --headed --workers=1`。夹具基于 E329 冻结源码，路径见 `/private/tmp/wf-e332-candidate.path`，退出和受限按键采样见 `/private/tmp/wf-e332-native-keyboard{,-final}.log`。

## E333 Observation 样本与 Gizmo 计量同步

T475 2026-12-08 22:08–22:10 CST，Apple M4、Go 1.27.1、真实 Chromium 与 Sandbox。E329 初轮默认浏览器回归 77 项通过、2 项时序断言失败、3 项条件性跳过。对比用例原先从独立 HTTP 读取过渡帧，然后期待浏览器稍后读取的另一个样本具有相同速率。修订后，用匹配实际 UI 请求与显示的 Projection 序号复算速率，并独立核对真实 Native Leave。原渲染用例在同一五秒窗口先等网络 LOD 再启动拖柄，慢轮次的 Gizmo 未进入窗口。修订后导航与拖柄分别使用真实五秒浏览器采样，保持原采样上限和实际场景。三轮各有两个原生 Leave，比较表都匹配本次实际采样。三个独立拖柄窗口均有真实提交时延，取消保留原生效修订。六项定向验证退出 0。 [实际测量](evidence/browser-observer-and-gizmo-window-e333.json) · [失败及复验日志](evidence/browser-observer-and-gizmo-window-e333.log)

```sh
npm --prefix web/studio run e2e -- \
  --grep 'compares real Debug Observers|measures actual map updates and trusted input' --repeat-each=3 --workers=1
```

## E334 原生玩家 AOI 关联观测 Worker

T476 2026-12-08 22:13–22:20 CST，Apple M4、Darwin arm64、Go 1.27.1、真实双 Worker、原生 etcd 3.7.1、Gateway 和 Chromium。冻结基点 `7641c56a1504be6f00226e99f5b2476d0e1605cb`，包含 E333。Gateway 的 Scoped Player Observer 历史在实际创建、进入、重同步和离开事件中记录真正提供查询的 `west`。Gateway 仍是这些事件的原生发布源，未限定 Observer 的历史不提供该附加字段。Chromium 核验 Inspector 中的实际观测 Worker 是 West。同一个可见边界实体的复制来源是 East。实际 Management 同时返回候选正文和过滤后的有效成员。旧协议和无效附加头在竞态测试中保留普通游戏响应。范围限定为受支持的保留候选查询。

```sh
go test -race -count=2 ./protocol/mesh -run 'TestObservedDiagnostics|TestObservedWorkerIdentity'
npm --prefix web/studio run build
go build -trimpath -o web/studio/.build/studiod ./cmd/studiod
GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" WF_STUDIO_BOUNDARY_ATTRIBUTION_BROWSER=1 \
  go test -count=1 -v -timeout=5m ./tests/distributed \
  -run '^Test(NativeWorkerOwnsBoundaryGhostBeforeAnyObserver|GatewayProducesNativeAuthorizedAOIEvents)$'
```

[实际浏览器 Inspector](evidence/player-observation-worker-e334.png) · [实际响应](evidence/player-observation-worker-e334.json) · [原始日志](evidence/player-observation-worker-e334.log)

## E335 自动 LOD 切换时保持手柄位置

T477 2026-12-08 22:25–22:29 CST，真实 Chromium、macOS 和 Sandbox MMO。冻结范围含 E334。对 E333 全量浏览器回归中的百万坐标拖动偶发失败做六轮真实重放。失败的一轮捕获到工具栏在移动与按下之间动态换行，Canvas 上边界从 167 移至 200.5 CSS 像素。重新绘制后点击相对于当前半径手柄偏移约 (15.19, −16.50) 像素，实际事件落在 Canvas 内但未取得指针捕获。Python 和 jq 独立核算偏移。将 Local detail 控件在 Auto LOD 的聚合和细节两种状态中保持同一布局位置，细节状态禁用该控件。修复后的八轮真实 Chromium 均在缩放前后验证相同的 Canvas 上边界，并继续拖动圆形半径和矩形三种手柄。预览置换未修改 Runtime，明确提交后实际配置与成员按预期变化。

```sh
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- --grep 'preserves a real AOI drag in a million-unit world' --repeat-each=8 --workers=1
```

[失败的实际指针事件](evidence/large-coordinate-gizmo-stable-toolbar-e335.json) · [修复后的真实预览](evidence/large-coordinate-gizmo-stable-toolbar-e335.png) · [复验日志](evidence/large-coordinate-gizmo-stable-toolbar-e335.log)

## E336 玩家配置的加入生命周期

T478 2026-12-08 22:32 CST，Apple M4、Go 1.27.1，使用含 E334 的真实本地 MMO Runtime。设置较窄的真实半径后，实际成员只保留玩家本身。离开释放旧 Observer。同名重新加入具有新的实体身份和独立修订 1，实际成员按 Profile 默认值恢复。重复竞态三轮通过。首次测试夹具的默认最大成员数超过配置策略上限，Runtime 在开始测试前正确拒绝；修正夹具并保留拒绝日志。 [前后运行日志](evidence/player-observer-join-lifecycle-e336.log)

```sh
go test -race -count=3 -v ./profiles/mmo -run '^TestPlayerObserverOverrideEndsWithJoinedPlayer$'
```

## E337 生产观测来源授权和全量浏览器复验

T479 2026-12-08 22:36–22:37 CST，Apple M4、Go 1.27.1、真实 etcd、两个 Worker 和 Production Gateway mTLS。测试使用隔离的本地世界。实体权威迁入 East 后，实际请求仍由 West 回答。获诊断授权的 Operator 读到精确的 Worker；Viewer 可读一般时间线，但不能获得限定 Observer 的诊断字段。授权范围指向另一 World 的身份被拒绝。实际命令、配置修订冲突及 Trace 回归同次通过。 [生产 mTLS 实际日志](evidence/player-observer-worker-mtls-e337.log)

```sh
GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" go test -race -count=1 -v -timeout=7m ./tests/distributed \
  -run '^TestGatewayControlsActualCrossWorkerPlayerObserverOverMutualTLS$'
```

T480 2026-12-08 22:30–22:36 CST，冻结源码含 E334 和 E335。执行 `npm --prefix web/studio run build` 后，`npm --prefix web/studio run e2e -- --workers=1 --reporter=list` 退出 0。79 项实际 Chromium 用例通过，三个独立原生环境条件见 E192、E269、E281。已在全量中复验正确使用相同 Observer 样本的比较视图、Gizmo 分窗计时和不随自动 LOD 跳位的百万坐标地图。E332 的操作系统非美式物理键盘仍保留独立状态。 [完整 Chromium 日志](evidence/studio-browser-regression-e337.log)

## E338 实际玩家观测的前台副本响应量

T482 2026-12-08 22:42–22:49 CST，Apple M4、Go 1.27.1、真实双 Worker、原生 etcd 3.7.1、Gateway 和 Chromium。持久双 Worker 真实直接读在本次投影收到 226 字节前台副本响应。另一个同样真实的受控场景命中保留的边界副本，前台响应为 0。该次采样的 Worker 候选响应为 231 字节，浏览器正常显示这些独立字段。后台共享边界复制由 Worker 指标另行报告。竞态协议测试校验已接受分页响应按实际正文求和，排除释放确认。旧 Worker 缺省结果和测得零值在统一接口可区分。 [实际观察 JSON](evidence/player-foreground-replica-bytes-e338.json) · [Inspector 截图](evidence/player-foreground-replica-bytes-e338.png) · [原始日志](evidence/player-foreground-replica-bytes-e338.log)

```sh
go test -race -short -count=1 ./protocol/mesh ./internal/meshnode ./management/v1
go test -race -count=3 ./protocol/mesh -run 'TestMeasuredObservation|TestObservationReplicaResponseBytes'
npm --prefix web/studio run build
go build -trimpath -o web/studio/.build/studiod ./cmd/studiod
GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" WF_STUDIO_BOUNDARY_ATTRIBUTION_BROWSER=1 \
  go test -count=1 -v -timeout=5m ./tests/distributed \
  -run '^Test(NativeWorkerOwnsBoundaryGhostBeforeAnyObserver|GatewayProducesNativeAuthorizedAOIEvents)$'
```

## E339 Go 全量和最新冻结回归

T481 2026-12-08 22:39–22:41 CST，包含 E334–E337 的冻结源码。依次执行 `go test -race -short -count=1 ./...`、`go vet ./...` 和 `python3 tools/studio_architecture.py`，均退出 0。当前 Go 架构检查无反向依赖。 [最新 Go 日志](evidence/latest-go-regression-e339.log)

T483 2026-12-08 22:06–22:47 CST，Go 1.27.1、Darwin arm64、原生 etcd。以包含 E329 的独立冻结运行 `make verify GO_TEST_TIMEOUT=35m`，完整普通模式、竞态和静态分析退出 0。实际分布式套件分别用时 1,261.324 秒和 1,165.934 秒。此前同一编排中的浏览器失败另见 E333、E335，修复后的完整 Chromium 证据见 E337。E329 后续源码使用其版本对应的真实双 Worker、Chromium、短竞态和协议测试证据。 [全量真实引擎日志](evidence/full-engine-regression-e339.log)

## E340 两个真实 Gateway Player Observer 的 Ghost 和同步成本

T484 2026-12-08 22:53–23:00 CST，Apple M4、Go 1.27.1、真实持久双 Worker、Gateway、etcd 3.7.1 和 Chromium。先启动一个实际近边界玩家，验证单 Observer 的授权 Ghost 和源 Worker。随后加入第二个真实玩家，超出 Worker 保留边带，运行独立的浏览器对比。对比面板的两行分别匹配对应实际 Management 返回的成员和前台副本字节。同一轮命中保留边界时前台为 0 B，直接向邻 Worker 读取时为 436 B。两份投影实际归因到边界 Ghost 的成员数为 1 和 0，共有成员为 2。使用 jq 和 Python 独立复核数据。一次正式运行和两次重复运行共通过六个真实浏览器用例。早期将第二个玩家加入同一个单 Observer 图层测试，导致边界条带采样范围变化，保留新旧夹具并分别核验。后台共享流量仍按 Worker 计量。Enter / Leave 速率和采样时序另见 E333。

```sh
npm --prefix web/studio run build
go build -trimpath -o web/studio/.build/studiod ./cmd/studiod
GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" WF_STUDIO_BOUNDARY_ATTRIBUTION_BROWSER=1 \
  go test -count=2 -v -timeout=5m ./tests/distributed -run '^TestNativeWorkerOwnsBoundaryGhostBeforeAnyObserver$'
```

[真实样本](evidence/player-replica-comparison-e340.json) · [对比截图](evidence/player-replica-comparison-e340.png) · [实际运行日志](evidence/player-replica-comparison-e340.log)

## E341 Linux 原生 AZERTY 物理与字符键位

T485 2026-12-08 23:02–23:12 CST，Apple M4 上的隔离 ARM64 Debian 12、Chromium 156.0.8078.129、Node 22.22.1。通过 Xvfb、Openbox 和 XKB 启用真实 OS 布局 `fr`，XTEST 在隔离 X11 显示器送出按键。运行真实 MMO Sandbox。在三次独立 Chromium 会话中，默认物理键 `KeyA → q` 持续向左。导入字符 `A` 后，`KeyQ → a` 向左，`KeyA → q` 仍产生可信事件且不再平移。均核对两次移动的 X 坐标递减、缩放保持、释放及重绑后的坐标。物理键位是浏览器的 `KeyboardEvent.code`，硬件注入由 X11 实现；本次没有人工敲击主机键盘。初期真实证据暴露需要预加载场景和按住直到首个实际相机帧，入口已按此复验。macOS 的输入源保持由用户管理。使用 jq 和 Python 独立核对三份报告。 [运行步骤](interaction-system.md#系统键盘布局验收--system-keyboard-layout) · [可信事件和坐标](evidence/native-azerty-e341.json) · [实际截图](evidence/native-azerty-e341.png) · [执行日志](evidence/native-azerty-e341.log)

## E342 当前冻结的 Studio 全回归

T486 2026-12-08 23:01–23:09 CST，Apple M4、Darwin arm64、Go 1.27.1 和真实 Chromium。含 E340 代码的冻结工作树运行 `make studio-test` 和 `make studio-e2e`，都退出 0。生产构建及依赖边界通过，Vitest 55 项，默认浏览器通过 79 项。三条需要原生触控板和 GPU 等环境的条件用例保留独立验证。开始执行同一冻结源码的 `make verify GO_TEST_TIMEOUT=35m`，完整引擎状态单独归档。 [验证日志](evidence/studio-regression-e342.log)

## E343 高频 AOI 预览及持久空间定期收敛

T487 2026-12-08 23:15–23:17 CST，Apple M4、Chromium、真实 MMO Sandbox 和正式 Management。三轮各驱动 48 次带按键的可信地图拖动事件。每轮实测 48 次拖动至 Pixi 提交，P95 为 35.5–40.3 ms。观察者预览半径达到 20 世界单位，Runtime 有效半径保持 12、修订仍为 1。提交计数为零，取消后再次读取同一状态。通过 Python 与 jq 独立复核。这些是当前主机上实际浏览器路径的样本，未设为硬件通用阈值。

T488 同一冻结源码在真实持久双 Worker 和原生 etcd 3.7.1 上复跑两轮紧凑运动。唯一逻辑实体实际移入 East，保留 West 权威，East 区域已提交定时器计数从 1 变为 0。Management 客户端收到活动移动者基线并等待同一流的增量。权威 Worker 接收真实停止命令，观察流没有客户端额外轮询，定期向前 reconciliation 后收到精确 0 和更高修订。两轮退出 0。普通持久采样间隔 1 秒，紧凑运动物化间隔 3 秒，按有效查询需求运行，独立于模拟线程。

```sh
npm --prefix web/studio run e2e -- \
  --grep 'measures actual map updates and trusted input' --workers=1 --repeat-each=3
GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" go test -count=2 -v -timeout=6m ./tests/distributed \
  -run '^TestCommittedSpatialTilesReadEffectiveCompactMotion$'
```

[实际浏览器预览与渲染数据](evidence/rapid-aoi-preview-reconciliation-e343.json) · [浏览器与真实双 Worker 日志](evidence/rapid-aoi-preview-reconciliation-e343.log)

## E345 Forwarding 阶段的真实持久聚合

T489 2026-12-08 23:23–23:25 CST，Apple M4、Go 1.27.1、真实 etcd 3.7.1 和两个真实 Worker。正式命令跨越两个 Worker，保持同一 MigrationID 并等待目标 Worker 实际进入 Forwarding。在新权威 Epoch 中读取同谱系且覆盖该修订的 Management 瓦片。两轮只统计一个逻辑实体，已提交权威均为 East。此前的 TargetReady、两块瓦片替换及真实故障期间保留精确结果的断言仍通过。 [实际日志](evidence/durable-forwarding-spatial-count-e345.log)

```sh
GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" go test -count=2 -v -timeout=6m ./tests/distributed \
  -run '^TestCommittedSpatialTilesKeepOneEntityAcrossHandoffAndOutage$'
```

## E346 MMO 投影的实际排除候选统计

T490 2026-12-08 23:29–23:36 CST，Apple M4、Go 1.27.1、正式 MMO Runtime、两个真实 Worker、原生 etcd 3.7.1、实际 Gateway 和 Chromium。单进程竞态两轮在同一样本验证 Profile 拒绝一个候选，容量再排除一个通过策略的候选，保留真实玩家成员。真实 Gateway 的校验确认更远的边界 Ghost 被真实进入区域规则排除，诊断返回 1、0、0，浏览器从正式 Management 读取并在地图标注同一组值。游戏观察响应不包含排除统计。Production mTLS 拒绝 Viewer 和其他 World，授权角色读取实际统计。只公开候选数量。初次构建补全浏览器测试的 PointerEvent 类型守卫及 Go 测试导入之后，生产构建、两个 Runtime 集成、三条 Chromium 用例通过。 [实际响应](evidence/actual-player-observer-exclusions-e346.json) · [真实地图](evidence/actual-player-observer-exclusions-e346.png) · [复验日志](evidence/actual-player-observer-exclusions-e346.log)

```sh
go test -race -count=2 -v ./profiles/mmo -run '^TestPlayerObserverPolicyAndMembershipInActualMMO$'
npm --prefix web/studio run build
go build -trimpath -o web/studio/.build/studiod ./cmd/studiod
GOFLAGS="-tags=etcdgrpc -modfile=$PWD/etcdgrpc.mod" WF_STUDIO_BOUNDARY_ATTRIBUTION_BROWSER=1 \
  go test -count=1 -v -timeout=7m ./tests/distributed \
  -run '^Test(NativeWorkerOwnsBoundaryGhostBeforeAnyObserver|GatewayControlsActualCrossWorkerPlayerObserverOverMutualTLS)$'
```

## E347 输入重执行与确定性校验独立入口

T491 2026-12-08 23:39–23:43 CST，Apple M4、Go 1.27.1 和真实 Chromium。CLI 及 Studio 提供独立的输入重执行。正式计划来自真实固定 Tick 归档。改动第 3 条移动输入后，重执行仍完成全部 6 条实际输入，最终摘要改变。相同改动的确定性校验在第 3 条报告分歧并退出 1。正式 CLI 的输入重执行返回实测摘要和执行数量。两条 Go 竞态测试各通过两轮。真实 Chromium 三轮在同一真实连接中运行两个入口，并独立查询运行中 Observer 的修订、有效值和覆盖保持。附件式 Studio 拒绝调用两种 Sandbox 模拟入口。用于分布式的共享场景再次运行路径继续使用真实隔离集群的回执和断言；它没有逐 Tick 确定性声明。 [实际输出](evidence/input-reexecution-e347.json) · [Go 与真实浏览器日志](evidence/input-reexecution-e347.log)

```sh
go test -race -count=2 -v ./internal/studio ./cmd/wfctl -run 'Test(SandboxReplay|WfctlReplay)'
go run ./cmd/wfctl replay record -seed 1729 > /tmp/worldfabric-e347-recording.json
jq '.plan' /tmp/worldfabric-e347-recording.json | go run ./cmd/wfctl replay execute -plan -
go run ./cmd/wfctl replay verify -file /tmp/worldfabric-e347-recording.json
npm --prefix web/studio run e2e -- --grep 're-executes an actual fixed-Tick simulation' --workers=1 --repeat-each=3
```

## E349 最新冻结的完整引擎与 Studio 回归

T492 2026-12-08 23:09–23:46 CST，Apple M4、原生 etcd 3.7.1、Go 1.27.1。复用含 E340 的冻结工作树运行 `make verify GO_TEST_TIMEOUT=35m`。真实分布式包普通及竞态分别用时 1,055.811 秒、1,101.869 秒，`go vet ./...` 完成，整体退出 0。 [完整引擎日志](evidence/full-engine-regression-e349.log)

T493 2026-12-08 23:36–23:44 CST，含 E346 的冻结源码。Go 短竞态、vet、Studio 依赖和构建、Vitest 与真实 Chromium 都退出 0。默认 Chromium 79 项通过，需原生触控板或 Metal 的三个条件用例分别有独立证据。E347 后续 Replay 独立复验见 T491。 [最新 Studio 和 Go 短竞态回归](evidence/current-studio-regression-e349.log)

## E344 四 Worker 启用现有增量工作索引的对照

T494 2026-12-08 23:45–23:48 CST，Apple M4 上隔离 Linux aarch64，Go 1.23.0、原生 etcd 3.7.1、限制 8 GiB 与 CPU 0–7、禁用外网。等完整 Go 回归结束后运行相同基线。复核 E322 的已留存失败，最初超期窗口内 etcd 报告了四个工作索引范围读取，每次实际返回 2,048 行。该时间关系用于选择候选，存储耗时不足以单独解释所有超期。

复用 E314 的 `management-active` 调用和原 500 ms 时隙，运行 A/B/B/A。B 附加既有的 `--fused-work-tick-read --revision-hinted-work-tick-read --sticky-motion-marker-delta --sticky-motion-marker-prefetch`。无功能负载变化。四次各完成 40 轮、1,280 个实际输入和 320 次 AOI 读，退出 0。四 Worker 的整次试验全量标记行计数增量按运行顺序分别为 4,267,895、8,354、8,337 和 4,229,281。两次 B 证明读取分别为 1,632 和 1,636 次，实际成功。Management P95 没有单一方向变化。两种算法复核实际输入、超期及计数。 [结构化实际数据](evidence/work-marker-proof-capacity-e344.json)

## E350 原 500 ms 的四 Worker 分层预算复验

T495 2026-12-08 23:50–23:54 CST，同 E344 的隔离 Linux 参考环境和原生 etcd。含 E348 候选代码的冻结工作树，正式 Runtime、Management、Studio Server。按 Runtime Only、Management 空闲、Management 主动轮询、Studio Live 以及反向顺序执行。所有八次均完成 40 轮、1,280 个真实移动输入、320 次 AOI 查询，原 500 ms 窗口没有超期，全部退出 0。两轮实际 Studio 使用宽视口，各取得 79 个变化增量和零部分帧，应用流正文分别为 568,269 和 568,281 B。独立 Management 请求 P95 分别为 13.113799 和 15.383337 ms。jq 与 Python 独立复核。资源、持续时间与实际波动保留在逐阶段原始摘要。

```sh
python3 tools/capacity.py --output /tmp/wf-e350-STAGE --workers 4 --scenarios mmo \
  --entities 10000 --observers 8 --movers 32 --duration 20s --round-interval 500ms \
  --tick-hz 20 --tick-sample-ms 1000 --process-sample-ms 1000 --seed 42 --timeout 180 \
  --revisioned-work-index --durable-sticky-ownership --mmo-setup-spawn-batch \
  --replica-spatial-index --parallelism 32 --fused-work-tick-read \
  --revision-hinted-work-tick-read --sticky-motion-marker-delta --sticky-motion-marker-prefetch \
  --studio-observation STAGE OPTIONS
```

STAGE 依次为 `runtime-only`、`management-idle`、`management-active`、`studio-live`，再按相反顺序。非 `runtime-only` 附加 `--studio-collection off`，`studio-live` 追加 `--studio-viewport wide`。此门槛覆盖上述固定负载和配置，较长稳定性见 E276 等独立观测。E314、E320、E322 的原配置超期保留。 [八阶段实测数据](evidence/isolated-four-worker-layered-e350.json)

## E351 指针坐标的 React 提交对照

T496 2026-12-08 23:49–23:55 CST，Apple M4、真实 Chromium 与真实 MMO Sandbox。正常构建用同一只真实画布验证地图和状态栏读数一致，指针离开后状态栏隐藏旧坐标。两项专项各重复两次，共四项通过。指针坐标从渲染器共用的帧回调更新，React 状态中去除了逐事件游标字段。地图的视口订阅、选择、Gizmo 和既有提交仍走原入口。

用 `npm --prefix web/studio run build -- --mode studio-profile` 构建优化前后两个冻结源码，在 StatusBar 外包同一个 React Profiler 计数。指针在画布宽度 40% 和 60% 间真实移动，60 次往返指令各分两步，记录 120 个可信 pointermove。随后等待同等时长，测空闲提交。执行顺序为旧、新、新、旧。移动阶段的真实提交数依序为 143、23、23、142，四个空闲窗口均为 20。两套读数在四轮中完全一致。jq 与 Python 独立复算。提交计量覆盖 StatusBar 子树，在约三秒的参考负载中采样。 [真实计量](evidence/cursor-status-commit-profiling-e351.json) · [实际浏览器日志](evidence/cursor-status-commit-profiling-e351.log)

```sh
npm --prefix web/studio run e2e -- \
  --grep 'keeps both live cursor readouts|measures actual map updates and trusted input' --workers=1 --repeat-each=2
```

## E353 交付资料和范围复核

T497 2026-12-09 CST，指定工作树基点为 7641c56a1504be6f00226e99f5b2476d0e1605cb。执行原验收工具和专项产物验证，核对两套合同及范围。核对实际源码中的瓦片最大深度、单页数量、物理 Chunk 窗口、宽视口实体与帧上限，并对照 E122、E142、E201、E329、E346、E350 和 E351。明确记录试验配置、实际规模与条件性能力。独立检查新交付报告内相对文件路径、Git 未暂存改动、原验收契约和矩阵与基点的差异，以及测试文件无删除项。正在执行冻结版本的最新完整回归。 [交付报告](final-delivery-report.md)

```sh
python3 tools/studio_acceptance.py
python3 tools/studio_acceptance.py --interactive --verify-artifacts
git diff --check
git diff --cached --quiet
git diff --name-only -- docs/studio/COMPLETION_GOAL.md docs/studio/acceptance-matrix.md
git diff --name-status -- ':(glob)**/*test*'
```

## E355 同一真实地图的输入切换及命令隔离

T498 2026-12-09 00:12–00:13 CST，Apple M4、真实 Chromium 与 MMO、SLG Sandbox。两轮在同一地图连续使用鼠标中键拖动、横向滚轮的平移通道和键盘缩放，检查坐标、缩放和最后清理。SLG 真实右键打开菜单并产生零游戏命令。随后经 Playground 的正式 March 发出一个实际命令，Runtime 返回路点，地图菜单不出现。MMO 实际进入 Player Control 后，摄像机和玩家移动保持各自上下文，断线时停机。六项真实浏览器通过，TypeScript 与生产构建通过。实体触控板的独立硬件验收见 E281。 [日志](evidence/input-context-final-e355.log)

```sh
npm --prefix web/studio run build
npm --prefix web/studio run e2e -- --workers=1 --repeat-each=2 \
  --grep 'keeps both live cursor readouts|draws the actual SLG march route|isolates Player Control from camera keys'
```

## E356 Studio 完整浏览器及工程范围复核

T499 2026-12-09 00:00–00:15 CST，Apple M4，Go 1.27.1，最新冻结产品源码包含 E346、E347、E351。适用 Studio 后端测试、依赖脚本、55 项 Vitest 及 80 项默认 Chromium 通过。工程审查逐项核对实际发布、Runtime 样本、源版本权限、输入与渲染，并引用真实分布式、浏览器和开销证据。最终最新全引擎回归另行记入。 [复核日志](evidence/studio-review-e356.log) · [逐项审查](architecture.md#工程复核结果--engineering-review)

## E352 最终冻结源码的完整 Go 回归

T500 2026-12-09，Apple M4、macOS、Go 1.27.1、etcd 3.7.1。基于工作树基准 `7641c56a` 的冻结候选包括 E346 的玩家观察统计、E347 的回放重执行及 E351 的地图坐标变更。正式 `make verify GO_TEST_TIMEOUT=35m` 退出 0。真实多进程 `tests/distributed` 的普通执行耗时 1057.267 s，竞态执行耗时 1053.758 s。两次均通过。完整 Go 静态分析通过。应用源码同期的 Studio 后端、55 项 Vitest 和 80 项默认 Chromium 在 E356 单列。 [原始日志与退出状态](evidence/engine-final-regression-e352.log)

```sh
make verify GO_TEST_TIMEOUT=35m
```

## E354 隔离 25,000 实体详细视口实验

T501 2026-12-09 00:41–00:44 CST，Apple M4、macOS 26.5 (25F71)、Go 1.27.1，Chromium 159.0.8154.6，ANGLE Metal、WebGL、1440 × 920。真实单进程 WorldFabric 的 100,000 实体中，25,000 实体在同一视口持续移动。正式工作树保持 10,000 实体 Wide 上限。实验候选调整 Runtime、Management、Web 的实体上限及实验布局，原 8 MiB 正文上限和并发额度不变。测试按三轮独立启动测量，三轮均通过。每轮首帧及地图都核对 25,000 个实体，运动流的每一增量包含全部 25,000 个紧凑实体更新。Profiler 和网络采样为同一轮中的不同五秒窗口。 [原始报告](evidence/wide-viewport-experiment-e354.json) · [日志](evidence/wide-viewport-experiment-e354.log) · [隔离复现补丁](evidence/wide-viewport-fixture-e354.patch)

| 试次 | 首帧正文 B | 运动增量 | 运动更新 | 正文 MB/s | 帧回调/s | 提交/s | CPU 绘制 P95 ms | GPU 提交采样 P95 ms | JS Heap B |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 5,708,362 | 21 | 525,000 | 11.28 | 56.93 | 6.15 | 20.70 | 10.16 | 162,561,048 |
| 2 | 5,708,464 | 20 | 500,000 | 10.69 | 57.54 | 6.00 | 22.20 | 10.71 | 180,097,928 |
| 3 | 5,758,505 | 21 | 525,000 | 11.34 | 56.64 | 5.80 | 18.80 | 10.70 | 174,232,968 |

正文为应用层 WebSocket UTF-8 字节。帧回调率与提交率为不同测量，不代表物理屏幕刷新。默认夹具维持 Runtime 的 50 ms 配置，表中的运动帧为浏览器实收，未将其代换为 Tick。该试验测量隔离容量，正式系统保留已单独验证的十万世界、万实体 Wide 工作点。Gizmos、生产远端、同规模多消费者和 50,000 实体不在本实验样本内。

在当前专项源码的独立副本根目录运行。补丁只用于实验副本。

```sh
git apply --check --unidiff-zero docs/studio/interactive-world-observation/evidence/wide-viewport-fixture-e354.patch
git apply --unidiff-zero docs/studio/interactive-world-observation/evidence/wide-viewport-fixture-e354.patch
npm --prefix web/studio ci
npm --prefix web/studio run build
mkdir -p web/studio/.build
go build -trimpath -o web/studio/.build/studiod ./cmd/studiod
go build -trimpath -o web/studio/.build/wfctl ./cmd/wfctl
(cd web/studio && npx playwright install chromium)
WF_STUDIO_BROWSER_BENCHMARK=1 WF_STUDIO_BENCH_WIDE=1 \
  WF_STUDIO_BENCH_LAYOUT=clustered WF_STUDIO_BENCH_ENTITIES=100000 WF_STUDIO_BENCH_MOVERS=25000 \
  WF_STUDIO_PROFILE_BROWSER=1 WF_STUDIO_BENCH_GPU=metal WF_STUDIO_BENCH_COMPOSITOR=1 \
  npm --prefix web/studio run e2e -- --grep 'records Chromium frame cadence' --workers=1 --repeat-each=3
```
