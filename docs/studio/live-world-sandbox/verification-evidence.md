# Live World Sandbox 验证证据

## BASE-001 现有隔离 Mesh 基线

- 基线 Git Revision 为 `54585ba3f2fba5479fe6be604e1530c180fdafb4`。在基线归档上运行，无源码改动。
- 记录于 2026-12-09 16:43 UTC，macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1。
- `make studio-chaos-binaries` 退出 0。
- `WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" go test -v ./scenario/sandbox -run 'TestManagedObserverHandoffPreservesRuntimeConfiguration|TestManagedGatewayRecoversSameSessionThroughFreshConnection'` 退出 0。两个真实进程集成测试均通过。
- `go run ./cmd/wfctl benchmark mesh -sandbox-binaries "$PWD/web/studio/.build/chaos"` 退出 0。基线为两个 Worker，1,000 实体，其中 8 个活跃移动 Player，处理 2 个观察者，完成 8 个 workload round。64 次 Input 和 8 次 Observation Frame 无错误。输入 P95 为 31,173,125 ns，帧操作 P95 为 20,047,833 ns。
- 基线日志和 JSON 位于此环境的 `/private/tmp/worldfabric-live-world.K4ECPyoU`，文件为 `baseline-go.log` 和 `baseline-mesh-load.json`。该短时混合实体基准使用 Sticky Ownership，适用于比较已有工具入口和测量来源。

## LIVE-001 真实 MMO Player 加入、稳定身份与移动

- 在上述基线加 Live 启动器与行为驱动的工作区运行，环境同 BASE-001。
- `WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" go test -v -count=1 ./scenario/sandbox -run 'TestLiveWorldConfigLimits|TestManagedLiveWorldSpawnsContinuouslyMovingMMOPlayers'` 退出 0。
- 两个真实 Worker、真实读取 Management Snapshot。全部 100 个 Entity 都是有有效 Epoch 的 MMO Player。同一组 ID 在后续轮次全部发生 Runtime 坐标变化。Stop 后测试临时目录为空。
- 初次执行退出 1，测试查询省略了 Bounds，导致读取零面积范围。传入真实负原点矩形 Bounds 后复跑通过。日志分别为 `live-world-go.log` 和 `live-world-go-rerun.log`。
- 实验使用服务器端行为驱动。尚未测量协议连接或真实 Player Observer 容量，也未验证浏览器操作链。

## LIVE-002 真实持久化权威迁移

- 与 BASE-001 同环境和基线，加入 Live Cross-cell Traffic 预设。
- `WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" go test -v ./scenario/sandbox -run '^TestManagedLiveWorldMovesPlayerAcrossPersistentAuthority$'` 退出 0。
- Player 2 通过真实 MMO Input 和 Runtime Tick 从 cell-0 进入 cell-1，目标权威为 node-1，Epoch 为 2。Worker Management 返回同一 Player ID 的原生迁移事件。原始日志为 `handoff-test.log`，启用 Player Observer 后复跑日志为 `live-world-runtime-aoigo.log`。

## LIVE-003 Chromium 启动与重连

- 2026-12-09 16:56 UTC。macOS arm64、Playwright Chromium 159.0.8154.6、真实本地 Studio、etcd、Coordinator 和两个 Worker。
- `make studio-live-world-e2e` 的等效入口为 `WF_STUDIO_LIVE_WORLD_E2E=1 WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" npm --prefix web/studio run e2e`。此前执行 `npm --prefix web/studio run build` 和 `make studio-chaos-binaries`。
- 浏览器选中 Open World，通过 Launcher 创建世界，World Explorer 可交互，服务端全世界 Overview 返回 complete 和 100 个逻辑实体。刷新后 Session ID 与集群实例 ID 保持一致，真实 input round 继续增加。Stop 后回到 Launcher。原始日志为 `live-world-browser-native.log`。
- 默认执行沙箱限制 Chromium 使用 macOS Mach IPC。允许本机浏览器验收后该测试通过。第二轮扩展验收发现 Studio 重启无法识别新增的持久审计记录，已增加对 Live World 记录的格式支持及重开回归测试。原始失败日志为 `live-aoi-browser.log`。

## LIVE-004 Chromium Player AOI、跟随与负载暂停

- 环境与 LIVE-003 相同。应用审计兼容性修复后，沿同一个真实世界执行 Playwright 扩展验收，退出 0，1 个测试通过。原始日志为 `live-aoi-browser-rerun.log`。
- 从全世界聚合模式按 ID 查找任意实际 Player 7，启用 Follow，切换到实际 Player AOI。浏览器显示该 Player 的 Observer 帧，Management 读取的同一 Player 实际样本序号持续推进。回到 Global View 后正常刷新，再执行 Pause Bot Movement、Resume Bot Movement 和 Stop。
- `go test -count=1 ./internal/studio -run '^TestSandboxAuditReopensAfterLiveWorldStop$'` 退出 0，验证受控 Sandbox 审计记录能在 Studio 重启后再次打开。
- 该浏览器测试未强制使 Player 7 跨 Worker。实际 Enter/Leave、权威迁移时的 AOI 重同步、跨模式 Membership 对照、权限负向验证和高密度场景仍需专项证据。

## LIVE-005 1,000 Player 持续世界实验

- 2026-12-09 17:02 UTC、macOS arm64、Go 1.27.1、etcd 3.7.1，基线加当前 Live 实现。
- `WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" WF_LIVE_WORLD_PLAYERS=1000 go test -v -count=1 -timeout=12m ./scenario/sandbox -run '^TestManagedLiveWorldCapacity$'` 退出 0，测试耗时 27.78 秒。
- 四 Worker 网格、10,000 × 10,000 世界单位、1,000 个真实 MMO Player 约 8.20 秒创建完成。真实 Runtime 接收两轮共 2,000 次移动指令。两次服务端 committed 全世界查询都返回 complete 与精确的 1,000 个逻辑实体，实测两次均有 998 个 committed movers。当前运行实际打开 100 个 Player Observer。两次根查询耗时分别为 13.18 ms 与 0.47 ms。
- 原始日志位于 `live-capacity-1000.log`。该次实验验证服务器端 1,000 Player 和有界 Observer 负载。没有测量 1,000 个连续活跃 Observer 或 1,000 个 Gateway 连接。

## LIVE-006 10,000 Player 实验与瓶颈

- `WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" WF_LIVE_WORLD_PLAYERS=10000 WF_LIVE_WORLD_OBSERVERS=256 go test -v -count=1 -timeout=14m ./scenario/sandbox -run '^TestManagedLiveWorldCapacity$'`。
- 四 Worker、默认 50 ms Runtime Tick。实际创建 10,000 个 MMO Player 和打开 256 个 Player Observer，启动用时 91.62 秒。总时长 550.34 秒后测试退出 1，未完成第一轮全部 10,000 次输入。当前证据只支持创建规模。
- 原始日志 `live-capacity-10000.log`。需继续复跑带独立 Tick 预算的真实非 Sticky Handoff 方案，验证完整移动和全世界聚合规模。

## LIVE-007 实际 Gateway Bot

- `WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" go test -v -count=1 ./scenario/sandbox -run '^TestManagedLiveWorldProtocolBotConsumesActualGatewayAOI$'` 退出 0。
- 两 Worker 和实际 Gateway，由两名服务器端 MMO Player 加一个协议 Bot 组成。真实 Gateway 返回认证会话与 Player 3。该 Bot 发送正式输入，收到移动后的实际 AOI 位置帧。样本序号 5，与同一 Gateway 的 Management Membership 交叉核查。镜像没有加入不在该协议样本内的实体。日志为 `live-protocol-bots.log`。
- 协议 Bot 模式尚未验证大规模并发连接或 Gateway AOI 编辑。

## LIVE-008 同一浏览器选择期间的权威迁移与实际 AOI 配置

- 在独立工作区快照 `continuity` 运行 Chromium 159.0.8154.6、真实 Studio、etcd、Coordinator 和两个 Worker。
- `WF_STUDIO_LIVE_WORLD_E2E=1 WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" npm --prefix web/studio run e2e -- --grep 'durable authority migration'` 退出 0。原始日志 `live-continuity-browser-directed.log`。
- 浏览器从 Cross-cell Traffic 会话选择 Player 7，打开 Follow 和实际 Player AOI。在不重新选择的情况下，通过独立 Management Entity 验证同一 ID 的 Spatial Cell、Authority Worker 与 Epoch 都变化。浏览器恢复真实 Observer 帧，Follow 保持启用。
- 浏览器进入既有 AOI 编辑流程。预览保留 revision 1，Apply 后 Runtime 确认 revision 2，实际 Player AOI 采样返回新的半径 32。
- 初次迁移用例使用了依赖随机速度的往返方向，30 秒内未验证到预期的再次穿越。改为以实际 Runtime 位置反馈的受控边界路线后复跑通过。

## LIVE-009 原生 AOI Enter / Leave

- `WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" go test -v -count=1 ./scenario/sandbox -run '^TestManagedLiveWorldObserverEditsPublishNativeMembershipChanges$'` 退出 0。原始日志 `live-native-aoi-events.log`。
- 在真实两 Worker MMO 压力场景，先收到实际 Player 3 的大范围 Membership，随后使用正式 Profile 接口缩小和重置半径。旁路 Native Event 游标读取到 9 个原生 Leave、9 个原生 Enter 与对应配置事件。
- 该用例验证由真实 Profile 配置变更产生的成员语义，普通持续移动期间的事件速率另行验收。

## LIVE-010 500 ms Tick 万级复跑

- 保持四 Worker、10,000 个 MMO Player、256 个 Player Observer 与非 Sticky 权威。显式设置 `WF_LIVE_WORLD_TICK_MS=500` 并开启现有持久化运动写优化后复跑 LIVE-006。
- 97.90 秒创建 10,000 个 Player，第一轮 9,076 个输入确认成功。474.23 秒时测试因完整输入轮次存在错误而退出 1。未获得全员持续移动验收。日志 `live-capacity-10000-tuned.log`。

## LIVE-011 wfctl 生命周期与同会话 Test Lab

- 在 macOS 使用与 LIVE-003 相同的工作区基线及进程。执行 `wfctl sessions start -studio http://127.0.0.1:18196 -config preset.json`，再对相同 Studio 地址运行 `sessions inspect`、`sessions reset -confirm` 和 `sessions stop`。成功启动 5 个服务器端 Player、1 个真实 Gateway Bot 和 2 个 Worker。Reset 异步受理，下一次列表读取返回新 ID，旧 ID 无法继续查询。Stop 报告 0 个 Gateway Session。测试目录 `cli`。
- Chromium Live World 专项退出 0，2 个测试通过。在真实会话中查到 100 个 committed Player，并通过 Test Lab 对同一世界的实际 Player Count 执行观察性断言，随后刷新并重连。同一套件还独立验证了持久化迁移和实际 AOI 配置。日志 `live-browser-latest.log`，截图目录 `live-world-latest-browser-output`。

## LIVE-012 Chromium AOI 取景、缩放和跟随

- 同 LIVE-003 环境运行 Live World 专项，退出 0，2 个真实 Chromium 用例通过。进入实际 Player AOI 后取景显示真实边界。滚轮放大时 Follow 持续开启。通过同一 Management 样本核查观察者 ID 和实际观察序号。日志 `live-browser-aoi-corrected.log`。
- 初次测试错误地在现有地图 canvas 内定位另一个 canvas，修正定位器后通过。
- [Global View 截图](evidence/live-world-global.png) · [Player AOI 截图](evidence/live-world-player-aoi.png)

## LIVE-013 取消启动、资源回收和回归

- `WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" go test -v -count=1 ./scenario/sandbox -run '^TestManagedLiveWorldCancelledDuringSpawnCleansAllProcesses$'` 退出 0。首个真实 MMO Join 确认后取消。真实子进程日志记录 etcd、Coordinator 和两个 Worker 均退出，临时目录为空。日志 `live-startup-cancel.log`。
- 在同一原生 macOS 环境运行 `make studio-test` 和 `go test -race -short ./...` 各退出 0。Studio 前端 10 个文件、55 个测试。日志 `live-studio-test-latest.log`、`live-race-latest.log`。
- 较早的 `make verify` 在 20 分钟超时后退出 1，日志 `live-verify-native.log`。现有耗时套件尚需独立复跑。

## LIVE-014 持续写入的存储配额

- 首次 30 分钟 Chromium 实验保留了 33 次样本，最后一次取样在 1,811,835 ms。到第 507 轮累计确认 50,700 个输入，此后停止增长。前端构建在这次实验中变更，末尾的 Stop 流程也未通过。保留为诊断证据，日志 `live-stability-30m.log`，样本 `stability-browser-output`。
- 1,000 ms Tick 万级实验创建 10,000 个实际 MMO Player，打开 256 个 Observer。首个服务端 committed 样本覆盖全世界、其中 9,500 个 committed movers。首轮 3,413 个输入确认，容量测试退出 1。查询该次隔离 etcd 的 `POST /v3/maintenance/alarm` 返回 `NOSPACE`。日志 `live-capacity-10000-moving-extended.log`。
- 仅在 Live World 的临时 etcd 启用 30 秒周期历史压缩，保留默认配额。执行 `WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" WF_LIVE_WORLD_STORAGE_E2E=1 go test -v -count=1 ./scenario/sandbox -run '^TestManagedLiveWorldCompactsStorageWhilePlayersMove$'` 退出 0。真实压缩后，确认输入从 1,300 增至 1,400。日志 `live-compaction-runtime.log`。冻结前端构建的 30 分钟复跑和四 Worker 万级复跑单独执行。

## LIVE-015 局内 Timeline、Trace、Profiler 与真实 Player AOI 录制

- Chromium 在同一持续世界使用 F、T 获取并持续跟随 Player。事件时间线按同一 ID 显示原生 `authority.handoff.stage · COMMITTED`，Trace Explorer 打开原生事件关联的实际 Trace。切换 Profiler 后回到 World Explorer 保持跟随。日志 `live-product-full.log`。该次扩展用例之后在 Worker 重启环节失败，单独作为诊断证据。
- 同一套件的另一个浏览器用例通过。以同一实际 MMO Observer 录制、回放并导出。使用 `go run ./cmd/wfctl recordings inspect -file live-world-player-aoi.json` 校验包含 4 个真实 Player AOI 帧、4 个摄像机样本与零管理视口帧。 [Trace 截图](evidence/live-world-migration-trace.png) · [CLI 检查结果](evidence/player-aoi-recording-summary.json)
- `go test -count=1 ./management/observationarchive ./cmd/wfctl` 退出 0。归档验证拒绝未标注断档、其他 Player 和重复成员。日志 `live-recording-cli-test.log`。

## LIVE-016 隔离 Worker 重启和有界真实 Observer 租约

- `WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" go test -race -v -count=1 -timeout=2m ./scenario/sandbox -run '^TestManagedLiveWorld(LeasesARealObserverForAnUnobservedPlayer|RestartsOnlyOwnedWorkerAndKeepsPlayerObservation)$'` 退出 0。真实 node-0 重启前后，同一 Player 1 的 MMO Observer 样本从 1 推进到 2。额外租用 4 个真实 MMO Observer 后请求第 5 个被预算拒绝，已租用察看的 Player 5 得到实际帧。原始日志 `live-observer-leases-race.log`。
- 两次 Browser 复跑在 Worker 代际更换后发现 Workspace 重建分别丢失原 Player 选择和 Chaos Lab 结果。改为按 Live Session、World、Space 保留工作区导航，并重建新代际数据基线。完整复跑单独留证。

## LIVE-017 Browser 恢复连续性与同世界工具

- `make studio-live-world-e2e` 的 Chromium 运行入口复跑 2 个用例，退出 0，均连接真实 Studio、etcd、Coordinator 和两个 Worker。日志 `live-measure-browser.log`。
- 使用同一 Player ID 观察原生跨 Cell、跨 Worker 权威迁移与 Epoch 变化。切换 Profiler，保留跟随。随后从 Chaos Lab 重启当前权威 Worker。重新进入 Player AOI 后，原 Player、Follow 和原 Session 继续工作。重启前没有常驻 Player Observer 的用例由实际租用路径覆盖。
- 同一个 100 Player、双 Worker 世界内完成配置文件导出和导入、实际 AOI 录制、Load Lab 诊断采样以及命令面板暂停地图。地图暂停期间 Runtime 仍增加真实已确认输入数。
- `make studio-live-world-test` 退出 0，包含真实持久化 Runtime 专项的 Go race 测试。日志 `live-make-specialized.log`。新增 GitHub Actions dispatch 配置通过本机 YAML 解析，远端尚未运行。
- 更换配置后的真实 Gateway Bot 通过新编译的 gatewayd 复验，确认 Runtime 生效入口半径 24、退出边界 29 和成员上限 32。日志 `live-rebuilt-gateway-test.log`。

## LIVE-018 持续运行、场景注册和 Studio 回归

- 基于 `54585ba3` 及 Live World 工作区修改，在 macOS arm64、Chromium 159.0.8154.6、etcd 3.7.1 使用 `WF_STUDIO_LIVE_WORLD_E2E=1 WF_STUDIO_LIVE_STABILITY_MINUTES=30` 运行 `npm --prefix web/studio run e2e -- tests/live-world.spec.ts --grep 'launches and reconnects'`。固定构建通过，33 次采样，末次距首次操作 1,830,103 ms。两个 Worker 全程运行，100 个 MMO Player 与 100 个实际 Player Observer，接受 67,300 个自动移动输入，拒绝 0。期间交替选择、跟随、切换 AOI、缩放和刷新；退出时完成停止。采样摘要见 [stability-100-summary.json](evidence/stability-100-summary.json)。原始证据为 `live-compaction-stability.log` 与其 Playwright 输出 `live-world-stability.json`。此运行使用键盘接管合入前的固定构建。
- `go test -v -count=1 ./scenario/sandbox -run '^TestManagedLiveWorldPresetsRunOnRealCompatibleMaps$'` 六组通过，覆盖五个地图预设及负原点矩形，实际运行 10 个 MMO Player，各组完成 20 个真实移动输入。AOI Stress 组使用真实坐标边界 X [-750000,250000]、Y [250000,890000]。原始证据 `live-six-presets.log`。
- `make -o studio-build studio-e2e` 使用已编译工作区资源完成原有 Studio Chromium 回归，80 个通过，4 个显式按环境条件跳过。原始证据 `live-studio-regression-e2e.log`。专项浏览器复跑 `live-human-browser.log` 验证两个 Cell 和两个 Worker 各自统计总数等于 100，随机选择返回真实 Player；首次运行等待地图中心悬停时超时，滚轮转换由后续专项复跑覆盖。
- `go test -race -count=1 ./scenario/sandbox -run '^TestManagedLiveWorldKeyboardLeaseExcludesBotInputAndExpires$'` 使用实际 Worker 通过。专项真实 Chromium 证明玩家跨 Worker 后可以通过共享控制模式发送实际移动指令，Runtime 速度为 (8, 0)，退出后释放控制租约。原始证据 `live-human-race-runtime.log`、`live-human-browser.log` 第二用例。

## LIVE-019 同一个真实世界的 LOD、跟随与隔离权限

- 2026-12-09 18:12 UTC，在同一 macOS 工作区和真实持久化 Mesh，以 `WF_STUDIO_LIVE_WORLD_E2E=1 WF_STUDIO_CHAOS_BINARIES="$PWD/web/studio/.build/chaos" npm --prefix web/studio run e2e -- tests/live-world.spec.ts` 运行两个专项用例，退出 0，共 46.1 秒。Chromium 滚轮从 100 Player 全局 committed aggregate 进入详细观测，Inspector 继续读取同一个 Player 后续坐标。Home 返回全局模式后，Player #7 保持选中。另一用例验证同一逻辑 Player 在真实迁移和受管 Worker 重启后保持 Follow 和实际 AOI。
- `go test -race -count=1 -timeout=5m ./scenario/sandbox ./internal/studio -run 'Test(ManagedLiveWorldProcessesStayIsolated|LiveWorldRecordRemovalRequiresStoppedOwnedSession|LiveWorldRequiresSandboxOriginAndExplicitHighLoad)$'` 通过，真实终止一套 Worker、Coordinator 和 etcd 后，其余会话仍完成实际 MMO Input 并返回独立六 Player committed population。API 层拒绝外部 Origin、Production 连接、越界资源预算、未确认高负载、删除别的会话或删除尚未释放资源的会话。
- 日志为 `live-lod-fixed-browser.log` 与 `live-isolation-current.log`。

## LIVE-020 四 Worker、10,000 个 MMO Player

- 2026-12-09 18:10–18:18 UTC，macOS arm64，使用真实 etcd 3.7.1、Worker、Coordinator 和本机 Go 构建。命令为 `WF_LIVE_WORLD_PLAYERS=10000 WF_LIVE_WORLD_OBSERVERS=256 WF_LIVE_WORLD_TICK_MS=1000 WF_LIVE_WORLD_START_MOVING=1 go test -v -count=1 -timeout=40m ./scenario/sandbox -run '^TestManagedLiveWorldCapacity$'`，退出 0，测试耗时 434.97 秒。
- Open World 10,000 × 10,000，四 Worker、四 Cell，真实 MMO Profile 正式 Join 10,000 个 Player。两轮通过 Game API 分别获得 10,000 和 20,000 累计接受输入，无拒绝。独立服务端 committed aggregate 三次核对逻辑 Player 都为 10,000，Coverage 为 complete。对应采样时刻实际正在移动的 Player 为 9,447、9,372、9,334。两个后续全世界聚合请求分别耗时 181.05575 ms 和 85.436917 ms。退出验证临时目录清空。
- 本次打开 256 个 Player Observer，证明了此观察预算下的真实移动和全局聚合。万 Player 全员实际采样和万 Player 浏览器操作保留为独立验收。原始日志为 `live-capacity-10000-final-retries.log`。此前同级负载在较短 deadline 下接受 9,996 个输入，4 次超时，可复查 `live-capacity-10000-rpc-pool.log`。

## LIVE-021 实际高密度 Player AOI 和七阶段观察对照

- 2026-12-09 18:22–18:24 UTC，命令 `WF_STUDIO_LIVE_WORLD_E2E=1 WF_STUDIO_LIVE_OVERHEAD=1 npm --prefix web/studio run e2e -- --output /tmp/live-browser-result`，使用同一类真实进程和 Chromium，4 个测试通过。高密度场景实际加入 48 个 Player，开始运行 8 个 Player Observer。浏览器对照同一实际 Observer sequence 下的 Management membership 与场景快照 ID，验证一个持续可见实体的 Runtime state version 增加。
- 浏览器 AOI 调整由 Profile 执行，先验证真实 64/67 世界单位进入与退出边界，再调整为 1/1 并验证实际可见成员缩减，以及视图范围内仍仅显示成员。全局独立聚合保持 48。受授权的管理事件历史显示实际 `aoi.leave`，扩大配置后显示实际 `aoi.enter`。
- 第四用例对同一实际世界依次执行无浏览器、全局聚合、详细视口、独立跟踪、实际 AOI、AOI 录制及两个消费者七阶段。每阶段从真实 Worker/Studio 采样 5 次。原始日志为 `live-browser-all.log`，原始 JSON 为 Playwright `live-world-observation-overhead.json`。 [七阶段摘要](evidence/observation-overhead-summary.json)
- 2026-12-09 18:21 UTC另一次终端实验 `WF_LIVE_WORLD_PLAYERS=1000 WF_LIVE_WORLD_WORKERS=8 WF_LIVE_WORLD_OBSERVERS=1000 WF_LIVE_WORLD_TICK_MS=250 WF_LIVE_WORLD_START_MOVING=1 WF_LIVE_WORLD_DURATION=60s go test -v -count=1 ./scenario/sandbox -run '^TestManagedLiveWorldCapacity$'` 通过，耗时 88.71 秒。实际 1,000 个 MMO Player 与 1,000 个 Player Observer 均完成至少一次实际采样，最后 5 秒内有 251 个采样。十轮移动共 10,000 个接受输入，0 次拒绝，八 Worker committed aggregate 持续返回 1,000 个 Player。日志为 `live-capacity-observers-1000.log`。

## LIVE-022 启动进度、Player 统计隔离、观察非破坏性与浏览器重新同步

- 2026-12-09 18:28 UTC，`go test -race -count=1 -v ./scenario/sandbox -run '^TestManagedLiveWorld(SpawnsContinuouslyMovingMMOPlayers|ProtocolBotConsumesActualGatewayAOI|CountsPlayersSeparatelyFromRuntimeNPC)$'` 通过。真实 2 Worker 分别发出已就绪进度，100 次真实 MMO Join 各自发出创建进度。另一个真实世界同时包含 4 个 Player 和 1 个 Runtime NPC，过滤聚合与 Player roster 均返回 4，未过滤逻辑人口返回 5。
- 真实 Gateway Bot 在两个同时进行的旁路读者存在时继续消费游戏协议。同 sequence 下，独立 Gateway 管理样本与 Studio 样本的实际成员完全一致。两个旁路读者均观察到协议序号推进。原始日志 `live-provenance-race.log`。
- Chromium 在真实 Player AOI 活跃时断开一次观察请求。之后以同一个 Player 的实际完整成员样本重新同步，并保留 Camera Follow。相关专项命令见 LIVE-019，加入 `--grep 'launches and reconnects'`。原始日志 `live-resync-browser.log`，单测试通过。
- 八 Worker 第二轮千 Player 实验在打开 1,000 个实际 Observer 的同时，使用有界优先调度跟踪 Player #1000。全部 1,000 个已成功采样，最近五秒 923 个有新样本，指定 Player 最新样本序号 80、样本年龄 656.378 ms。八轮全部输入成功，真实测试耗时 72.82 秒。命令见 LIVE-021，将 `WF_LIVE_WORLD_DURATION` 改为 `45s`。原始日志 `live-observers-focused-1000.log`。

## LIVE-023 共享会话操作和真实 CLI Player roster

- 2026-12-09 18:35 UTC，`WF_STUDIO_LIVE_WORLD_E2E=1 npm --prefix web/studio run e2e -- --grep 'uses shared commands'` 使用真实持久化 Runtime 和 Chromium 退出 0。统一 Command Palette 的暂停、恢复和停止进入同一 Sandbox 会话服务。浏览器核对暂停标志和恢复之后的真实输入轮次。停止之后 Restart 创建新会话 ID，Reset 再创建新 ID，两个新会话均按起始配置加入 8 个真实 Player，最后清理会话记录。原始日志 `live-shared-actions-final.log`。
- 实际 `wfctl players list -limit 7 "$session"`、`wfctl players list -offset 7 "$session"`、`wfctl players inspect "$session" "$entity"` 提供正确的两页真实 MMO 身份、实际协议客户端身份和权威实体详情。通过同一 CLI 停止及移除会话后，列表显示无受管会话。 [CLI 测试摘要](evidence/roster-proof.json)

## LIVE-024 单一 100 Player 浏览器产品纵切

- 2026-12-09 18:41 UTC，在真实 Chromium、Studio Server、两个持久化 Worker、Coordinator 和 etcd 中，`WF_STUDIO_LIVE_WORLD_E2E=1 npm --prefix web/studio run e2e -- --grep 'keeps one selected Player'` 通过，持续 34.8 秒。固定场景为 Small Arena 的 Cross-cell Traffic，100 个真实 MMO Player、50 个 movers、16 个初始 Observer。源节点和目标节点都参与首次实际权威切换。相同会话贯穿全局 LOD、滚轮详细观测、Player #7 选择和跟随、实际 AOI、原生 Enter/Leave、配置预览与应用、迁移 Timeline/Trace、Profiler、受管 Worker 重启、键盘接管、浏览器刷新、地图点击选择 Player #75、暂停、恢复和停止。
- 此纵切采用正式可重复的 Cross-cell Traffic 预设触发确定边界路线。Random Walk 的原生移动及持续互动另见 LIVE-018、LIVE-019。原始测试输出为 `live-combined-pointer-browser.log`。复现时可用 `WF_STUDIO_CHAOS_AUDIT` 及 `WF_STUDIO_CHAOS_PORT` 指定独立测试实例。
- 当前版本运行 `make studio-live-world-test` 通过，真实进程的 race 检查、有限历史压缩、隔离会话、原生事件及配额回收全部通过。原始日志为 `live-make-final-specialized.log`。Studio 测试通过 55 个前端用例，以及 Go 架构和 Management 测试。原始日志 `live-current-studio-test.log`。

## LIVE-025 10,000 Player 浏览器观察

- 2026-12-09 18:47 UTC，`WF_STUDIO_LIVE_WORLD_E2E=1 WF_STUDIO_LIVE_LARGE=1 npm --prefix web/studio run e2e -- --grep 'explores a live 10,000'`，退出码 0，Chromium 完成 4.3 分钟。四个独立持久化 Worker，在 Open World 的 10,000 × 10,000 世界单位中完成 10,000 个 MMO Player admission。独立 Runtime World Overview 返回完整覆盖、10,000 个逻辑 Player 和采样时 9,142 个已提交 movers。
- 浏览器全地图渲染了 Runtime 生成的 256 个聚合 Tiles。使用任意逻辑身份 #2048 跨 LOD 查找后，选中并切换到真实 MMO Observer。记录 256 个已打开实际 Observer，其中 224 个处于最近五秒有采样的窗口。选中 Player 的视角响应来源为其自己 Observer 的首个完整样本。场景通过 UI 停止。
- 原始结果在 `live-large-coverage-browser.log`，核验摘要与真实截图在 [容量摘要](evidence/live-10000-summary.json)、[全世界聚合](evidence/live-10000-global.png)及 [Player AOI](evidence/live-10000-player-aoi.png)。此规模同时运行 256 个 Player Observer，开启全部 10,000 个 Observer 的容量不在该结果内。

## LIVE-026 完整 Go 回归和最终交互复测

- `make verify GO_TEST_TIMEOUT=30m` 在 2026-12-09 18:57 UTC 完成，退出码 0。执行 `go test -timeout=30m ./...`、`go test -timeout=30m -race ./...`、`go vet ./...`。真实分布式包常规与 race 分别用时 1277.158 秒、1594.338 秒。基线为 `54585ba3` 与 Live World 工作树，使用 macOS arm64 和 Go 1.27.1。原始日志 `live-full-verify-30m.log`。首次使用 20 分钟包超时未完成；复跑只延长包时间上限。
- 边界测试在命令行提供最短五分钟租期，全程未连接浏览器。临时双 Worker 沙盘在约 301 秒退出，记录 10 个 Player、10 个实际 Observer、1,450 个已接受输入、0 个拒绝。期限到达后状态为 `stopped`、0 个就绪 Worker，暴露实际租约结束原因。复现是在真实 Sandbox 提交 `POST /studio/v1/live-world`，配置覆盖 `leaseMinutes: 5, players: 10, movers: 10, observers: 10`，轮询 `GET /studio/v1/live-world`。 [租约实测](evidence/lease-expiry-summary.json)
- `WF_STUDIO_LIVE_WORLD_E2E=1 npm --prefix web/studio run e2e` 最新复测通过 4 项，两个预设关闭的资源实验此前分别执行。日志 `live-resync-final-e2e.log`。新的断线断言等实际失败请求，再检查诊断面板的会话内重同步计数。点选测试确认收到合法的真实 viewport 玩家，容许不同实体标记重叠。恢复后的连续浏览器流程及 native Timeline、AOI、Worker 重启通过。
- `make studio-test` 在相同工作树通过，架构依赖检查无逆依赖，前端 55 项通过。最新实机导出的 v4 AOI 归档通过 `wfctl recordings inspect -file live-world-player-aoi.json`，读回地图 Open World、Random Walk、seed 42 与两 Worker 设置。日志 `live-resync-studio-test.log`。真实附加 Runtime 和缺失 Sandbox Runtime 二进制时的依赖提示，浏览器共 2 项通过，见 `live-preflight-retry.log`。
- Go 1.23.0 Linux/arm64 在只读源码挂载、无网络的本机容器执行 `go vet ./...; go test -short ./...` 退出码 0，见 `live-linux-go123-final.log`。扩展工作流 YAML 以及同一 `make studio-live-world-e2e` 入口的命令已校验。托管 Actions 结果保持未验证。

- `make -o studio-build studio-e2e` 在构建后完成旧 Studio 浏览器回归，80 项通过、4 项显式硬件或开关用例跳过，用时 9.3 分钟，日志 `live-final-regression-e2e.log`。
- `make -o studio-build studio STUDIO_LISTEN=127.0.0.1:18248` 使用已构建静态包与本机 etcd，启动实际两个 Worker、10 个移动 MMO Player，停止并确认清理，退出码 0，日志 `live-make-studio-smoke.log`。


## LIVE-027 专项矩阵自动核验

- `python3 -B tools/studio_acceptance.py --live-world` 从契约第 23 节读取每一条强制验收，验证 96 个稳定 ID、要求原文、契约行、状态和证据引用。不同阶段的统计随矩阵更新。原有 Developer Platform 和 Interactive World Observation 模式继续使用各自的契约和验收记录。


## LIVE-028 万 Player 全局复测和 Linux 真实进程

- 2026-12-09 19:09 UTC 前，万 Player 浏览器用例再次通过，用时 5.2 分钟。复跑聚合覆盖完整，界面显示 10,000 个 Player、256 个 Tiles、9,005 个已提交 movers、256 个已打开 Observer 中 240 个在五秒内采样，仍可以选择 Player #2048 的实际 AOI。当前全局及 AOI 截图来自此次复跑。原始日志 `live-final-capacity-browser.log`。同批旧 UI 筛选断言另有失败，最终修订的 100 Player 流程使用独立浏览器复跑。
- Go 1.23.0 Linux/arm64 以本地无网络容器执行 `make studio-live-world-test`，退出码 0。工作流固定 etcd 3.7.1 镜像中的 `/usr/local/bin/etcd` 经实际提取，在隔离容器中运行真实进程。Sandbox 原生集成及 race 测试用时 102.692 秒，Studio 服务端 race 用时 1.139 秒。原始日志 `live-linux-mesh-verify.log`。
- 原有模式和新增 Live World 模式共 13 个 `tools.studio_acceptance_test` 用例通过，包括校验错误证据引用的负向测试。

## LIVE-029 最终 Studio 浏览器构建

- 2026-12-09 19:09 UTC，真实 Chromium 专项默认四个用例全部通过，用时 1.7 分钟。此次复跑包含实际 Open World 配置历史恢复、地图点选、带正式标签的 Cell 筛选、32 条上限且最多四条并发的权威移动采样、边界 Player 选择、Drop 后的 AOI 重同步、实际跨 Worker 和同一沙盘重连。原始日志 `live-complete-product-browser.log`。
- Viewport Players 使用已有管理详细投影展示当前载入玩家。Worker 详细视口流本身省略 Velocity。显式采样按钮通过同一 Management 精确实体接口查询当前页，并按各自的请求返回显示移动状态。样本的时间和作用范围独立显示。
- 当前最新构建保留原有 Studio Web 测试。用户可通过浏览器管理入口启动、浏览、选中、暂停、恢复和停止进行中的双 Worker 世界。100 Player 和万 Player 截图分别来自独立实测。


## LIVE-030 60 分钟实际运行与最终回归

- 2026-12-09 19:20 UTC，真实 Chromium、两个持久化 Worker、Coordinator 和 etcd 完成 `WF_STUDIO_LIVE_STABILITY_MINUTES=60` 测试，退出码 0。量测时间为 60 分钟 36.124 秒，64 个样本，同一 Session 持续保有 100 个 MMO Player 和 100 个实际 Observer，146,500 次已接受移动输入、0 次拒绝。反复选择、跟随、切换实际 Player AOI、缩放与刷新，随后暂停、恢复并停止。持久化审计记录两个 Worker、Coordinator 和 etcd 全部退出。测试固定使用启动时构建的版本。 [资源摘要](evidence/stability-60-summary.json) [采样数据](evidence/stability-60-samples.json)
- Worker RSS 实测范围为 38,305,792–40,337,408 和 33,685,504–36,175,872 字节。浏览器 JS Heap 采样为 27,817,472–71,885,232 字节，采样跨多次页面刷新。两个 Worker 的已报告 Tick 失败计数均为 0。该长期窗口持续启用全局 Tile 观察，详细视口、受管 Worker 恢复、万级和七路开销对照各有独立真实运行证据。原始日志 `live-stability-60.log`。
- 最新 Studio 构建的额外五分钟复跑实际量测 353.632 秒，7 个采样，15,300 次已接受输入、0 次拒绝。两个 Worker、Coordinator 和 etcd 均退出。原始日志 `live-build-smoke-stability.log`。 [最终构建复跑摘要](evidence/stability-final-build-summary.json)
- 同一最新网页包的 `make -o studio-build studio-e2e` 退出码 0，81 项通过、4 项按硬件或环境开关跳过，用时 7.8 分钟。原始日志 `live-current-final-regression.log`。
