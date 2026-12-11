# WorldFabric Studio

Studio 对接 WorldFabric Management API，用于观察运行中的世界、检查实体权威和执行隔离场景。支持进程内 Runtime、独立连接、多个 Worker 和受保护的生产接入。 [English guide](README.en.md) · [最终交付与验收报告](final-delivery-report.md)

使用 Ctrl/Cmd+K 或顶栏 **Commands** 搜索地图、图层及工作区操作。**Shortcuts** 可查阅和自定义键位。[地图输入与键位参考](interactive-world-observation/interaction-system.md)

## 启动

安装 `etcd` 后运行 `make studio`。在 Studio 首页选择 **创建实时世界**，按顺序选择地图、场景和规模，检查资源后启动隔离世界。在世界浏览器中选择玩家，再使用 **跟随** 和 **玩家兴趣区域（AOI）**。 [配置、CLI 与验收范围](live-world-sandbox/world-session.md)

使用顶栏语言菜单切换简体中文和英文。语言切换不会改变运行中的会话和当前观察视角。导航、双语覆盖及浏览器验收进度见 [工作空间实施状态](ux-architecture/implementation-status.md)。

各运行模式、正式部署和复现命令见 [Studio 部署](deployment.md)。

依赖 Go 1.23 或更高版本及 Node 22.12+、24 或 26。使用发行版本对应的 npm。

```sh
make studio
```

浏览器访问 `http://127.0.0.1:8090`。要体验进程内 MMO 场景，请在 **实验 → 场景沙盘** 加载 MMO Seamless，然后点击 East 后观察实体跨越 X = 0。检查器中的 Spatial Cell、Authority Cell 和 Epoch 分别反映空间归属和权威。用 Stop movement 停止移动。Player AOI 显示 Profile 实际返回的玩家可见集合。 在本地 MMO Sandbox 可从检查器修改当前玩家的圆形 AOI 半径、迟滞和成员上限，提交后可核对实际生效修订及成员变化。[玩家 Observer 配置](interactive-world-observation/observer-configuration.md#玩家-observer)重置或卸载会结束场景运行。

在 Playground 中可加载 Living Strategy World 或 Spatial vs Authority。以 March 向东发起服务端规划的行军。检查器分别展示运行时存储锚点和 SLG Profile 的实时位置投影。Sticky 场景中的部队跨越边界时仍由原 Cell 持有权威。可暂停、恢复、改道和变速。

## 连接已运行实例

在独立终端启动启用了管理监听器的 Runtime。

```sh
go run ./cmd/worldd -management-listen 127.0.0.1:8092
```

另开终端。

```sh
make studio-build
web/studio/.build/studiod -runtime http://127.0.0.1:8092
```

此模式提供独立连接和只读观测。其他嵌入 World 的 Go 程序可用 `management/local.New` 和 `management/v1.Handler` 在单独监听器上公开同一接口。管理协议可由 CLI 和测试直接使用。 [Management API](../management-api/README.md)

## 多 Worker

依赖本机 `etcd`、`curl` 和 `nc`。该命令创建临时持久化目录，启动 Coordinator、两个 Worker、Gateway 和 Studio。退出时清理本次启动的进程与临时目录。

```sh
make studio-mesh
```

Studio 使用 `http://127.0.0.1:8090`，玩家 Gateway 使用 `http://127.0.0.1:8270`。可设置 `STUDIO_MESH_PORT` 更改 Studio 端口。独立连接时，为每个 Worker 启用自己的 `-management-listen` 并向 studiod 重复传入 `-runtime`。Cluster Explorer 列出 Cell 分配、Worker 角色、实例版本和就绪采样，允许从节点打开地图、事件或指标。持久 Worker 的 Authority 分布使用已发布的权威工作盘点，保留各节点独立采样时间及拓扑版本。单个 Worker 失联时继续显示剩余节点的实际状态。已验证连接的 Event Timeline 和 Trace Explorer 可继续查询可核对到该连接的幸存 Worker，失联来源单独显示。Profiler 比较已连接节点的指标，可查看 Go 进程 CPU 类估计、内存、Goroutine、GC 周期及暂停直方图。Worker pressure 表按最新可信样本排序，可查看 Tick 调度滞后、持久待执行 Timer、跨 Cell 权威路由调用、编码副本发送速率和缓存条目。选择单元格打开对应指标和该 Worker 的事件时间窗口。两个速率通过同一 Worker 代际中的实际计数差和采样间隔计算。副本发送只统计应用响应编码字节。不可用或已过期的样本不会参与排序。Profiler 可按作用域查看打开的嵌入式观察游标、Mesh 已保留观察者、引用数和共享区域数。持久移交的提交和中止计数来自真实持久协议的确认点，可在 Profiler 单独筛选。两者按确认写入的 Worker 和进程代际归属。 [移交指标契约](decisions/ADR-007-acknowledged-handoff-outcomes.md)部分 Worker 失联时，Profiler 会显示可验证的幸存 Worker 数据和缺失来源。持久实体及定时器盘点保留 Runtime 的采样时间。持久 Worker 的 Timeline 从管理接口读取已确认的迁移阶段，标记来源和事件历史缺口。出现缺口后，可使用 **Resync viewport** 重新采样当前权威状态。结果确认新 Snapshot 已送达，历史缺口提示继续保留。时间线可按指定标识符精确筛选，区分 Runtime 事件和样本推导，并显示发生、采集及浏览器接收时间。严重程度是 Studio 根据明确事件类型给出的展示分类。拒绝原因直接读取 Runtime 负载。从事件可定位同一实体、来源节点和 Trace。同一固定连接内重启 Worker 时，Timeline 保留上次观察到的来源代际，并在新视口建立后显示 Runtime 报告的代际缺口。可运行 `make studio-worker-recovery-e2e` 在独立的本机 etcd、双 Worker、Studio 和 Chromium 中复验。批量与定时移交的端到端验收使用 `make studio-optimized-handoff-e2e`，事件阶段取自实际成功写入。跨节点整体验证见 [Studio 持久 Worker 测试](../../tests/distributed/studio_management_test.go)。

通过 `WF_STUDIO_MANAGEMENT_TRACES=1 make studio-mesh` 为本机持久 Worker 和 Gateway 启用有界 Trace 保留。打开 Timeline 中真实迁移事件的 **Inspect trace**，或在 Trace Explorer 中按 Trace ID、命令、迁移、实体查询。工作台按来源显示 Span 和耗时，支持父子跳转和返回关联事件，并标记可能缺失的父级及跨节点时钟偏差。Trace 仅覆盖启用了对应追踪的来源。来源可确认匹配 Span 超过保留时间时，Trace Explorer 明确标记过期。复现实验使用 `make studio-trace-retention-e2e`。 [保留和采样语义](../management-api/README.md#trace-查询)

本机 Mesh 启动脚本也连接 Gateway 与 Coordinator。手工连接时向 studiod 增加 `-gateway-management http://127.0.0.1:8263` 和 `-coordinator-management http://127.0.0.1:8264`。Cluster Explorer 可查看 Gateway 的玩家 AOI 和会话指标，以及 Coordinator 的目录就绪和注册关系。持久模式还会显示实际配置的 etcd 客户端端点，并区分可响应与暂时不可用。

使用 `make studio-trace-clock-e2e` 可验证真实的跨 Worker 时钟偏移提示。需要 ARM64 Docker 引擎、Chromium 和对固定镜像及 Debian 软件包源的访问。复现入口运行临时 QEMU Worker，使用独立客体时钟、真实 etcd 和本机 Chromium，退出时清理实验进程并保留报告。

## 场景断言与回放

Sandbox 的 Test Lab 启动独立场景，可查看初始化、命令、等待、断言和清理的结果并导出 v1 JSON。命令行与工作台共用验证器。标准场景依赖进程内 Runtime，可脱离浏览器运行。Go 工具可调用 `scenario/standard.Verify` 运行同一场景，或用 `scenario.NewRegistry` 注册自己的受信 Go 场景。选择 `performance-regression` 可验证实际 Tick 时隙及完整 Management 视口读，与 wfctl 和 CI 使用相同场景。本地回归套件还验证玩家 AOI 进入与离开、Ghost 复制及同 ID 命令仅提交一次。Playground 的 Idempotent Command 提供同一 MMO 测试世界。自定义步骤需遵守 context 截止时间并释放自身资源。

```sh
web/studio/.build/studiod -verify-scenario mmo-seamless
web/studio/.build/studiod -verify-scenario slg-sticky
web/studio/.build/studiod -verify-suite local-regressions
```

Test Lab 按步骤接收实时进度，支持取消及导出同次执行的 JSON 和 JUnit。标准套件按顺序启动独立世界，单项失败后继续执行其余场景。Sandbox 通过 `make studio-chaos` 启动后，Test Lab 也列出真实分布式场景。确认后可在新建的 etcd 和双 Worker 环境中执行。Worker 链路恢复会在报告中保留原生命令事件、关联的实际 Trace 和失败 RPC，环境清理后仍可从结果或 JSON 查阅。未配置 Sandbox 进程时，服务端返回明确的 Unsupported。最近 12 次执行保存在进程内，Studio 重启时清除。CI 配置分别生成标准套件和分布式用例报告。

```sh
make studio-chaos-binaries
go run ./cmd/wfctl scenarios list -sandbox-binaries web/studio/.build/chaos
go run ./cmd/wfctl scenarios run -sandbox-binaries web/studio/.build/chaos -id worker-link-recovery -junit /tmp/worker-link-recovery.xml > /tmp/worker-link-recovery.json
```

Replay 使用实际视口 Snapshot 和 Delta 重建历史帧。支持暂停、继续、速度、实体选择和按衍生事件定位。v2 JSON 存档以 SHA-256 核对原始内容，继续支持读取 v1 Snapshot 存档。录制保存 Management 原生事件页、实际指标、采集时间、来源缺口及可用 Trace 引用。事件页的初始窗口单独标记，保留事件发生时间。录制达到大小或帧数上限时停止。观察回放重建已采集状态。可从同一工作区打开独立的 Simulation re-execution。

Sandbox 和 Development 的 `Saved recordings` 可把已停止的录像保存到此浏览器。每个站点最多保留四份、合计 16 MiB，每份从保存起最多七天。超额时清理最早保存项。再次查看、打开或保存时删除已过期的元数据和文件。打开时重新校验完整性。Production 工作区提供手动导出和导入。 [留存验收](verification-evidence.md#v92-观测录制留存)

Playground 的 **AOI and Ghost** 预设复用真实 MMO Profile 及标准场景执行器。**Large Scale World** 在 Load Lab 启动单独的受管世界。已配置受信实验包时，**Worker Failure and Recovery** 进入同一 Chaos Lab 故障确认入口。

## 确定性模拟重放

Sandbox 中可重新执行真实固定 Tick 进程内场景。日志保存种子、初始状态、按顺序的输入、实际 Runtime 生命周期事件及逐步骤 SHA-256 状态摘要。浏览器和 CLI 共用同一执行器，报告首个有差异的输入。

```sh
go run ./cmd/wfctl replay record -seed 1729 > /tmp/worldfabric-simulation.json
go run ./cmd/wfctl replay verify -file /tmp/worldfabric-simulation.json
jq '.plan' /tmp/worldfabric-simulation.json | go run ./cmd/wfctl replay execute -plan -
```

`Execute` 仅接受受限输入计划，在独立本地 Runtime 执行并报告实际步数和摘要。`Verify` 用归档的检查点比较每步结果。Studio 分别提供 **Re-execute inputs** 和 **Verify determinism**。

已验范围为通用 Profile v1 的跨 Cell 移动、权威切换与同截止时间定时器。真实多 Worker 测试套件的重复执行属于 Input Re-execution，会重新检查回执、权威与事件。分布式网络调度、外部输入和故障交错仍需独立的确定性证明。 [重放架构](decisions/ADR-004-deterministic-local-replay.md)

使用 `wfctl replay record -plan PATH` 归档固定 Tick 已捕获的外部输入。计划可从预设报告的 `.plan` 提取，再在支持的输入类型内修改。使用 `-plan -` 从标准输入读取。 [输入计划验收](verification-evidence.md#v397-固定-tick-外部输入归档)


## Chaos Lab

本机安装 etcd 后，运行 `make studio-chaos` 启用隔离故障实验。打开 Chaos Lab，确认停止本次实验新建的 West Worker。实验启动真实 etcd、Coordinator 和两台 Worker，停止 West 后测量故障检测与恢复，并检查 East 仍就绪、已提交数据与回执、Epoch 及原生恢复事件。West 停止期间，East 通过正式命令入口重放已提交命令，重启后的 West 验证之前持久化的定时器执行。执行中显示真实受管子进程的启动与退出。每次启动有独立实验内编号，可核对同一 Worker 的前后代际。结束、取消或超时后清理临时进程和数据。Sandbox 可从 `/studio/v1/chaos/status` 查询本进程中最近一次隔离实验，JSON 报告也保存有界进程记录。默认实验期限为 35 秒。Chaos Lab 和 Test Lab 在启动进程前写入确认记录。Chaos Lab 的 Sandbox audit 与 `GET /studio/v1/chaos/audit` 可查询最近 16 次确认及实际结果；默认文件位于二进制目录，`-chaos-audit-file` 可配置私有路径。Studio 恢复后只记录已知结果，未写入终态的实验显示结果未知。实验拓扑保存故障前、故障中和验证恢复后的实际 Worker、Coordinator 与存储采样。持久 Cell 分配不可读或不一致时显示相应情况。实例变化、进程退出、管理连接与 Worker 就绪各有独立字段。故障至验证恢复是本实验特定能力的观测区间，包含采样和探针间隔。 含受管 `gatewayd` 时，可运行 MMO Gateway 会话实验。主 Worker 故障后，原 Gateway 和玩家会话继续处理输入与观察，新客户端 HTTP 连接仍可用原会话读取序列。报告保存实际位置序列、HTTP 错误和持久回执数量。Gateway 进程自身重启属于不同故障边界。 Worker 重启实验分别核对原生事件流实际断开、旧游标提示 generation_changed 以及同一实体的新 Snapshot；Gateway 场景另核对原玩家会话主动提交 Resync 后收到新的可靠基线。

```sh
make studio-chaos-test
make studio-chaos-e2e
web/studio/.build/studiod -verify-chaos worker-crash-recovery -chaos-binaries web/studio/.build/chaos
web/studio/.build/studiod -verify-chaos standby-authority-takeover -chaos-binaries web/studio/.build/chaos
```

Standby 实验启动带真实成员租约的备用节点，停止原 West Worker 后验证备用节点接管同一实体和 Cell、拓扑事件以及旧写入拒绝。Gateway 会话、迁移中断和网络故障有独立验收项。 [实验边界](decisions/ADR-003-sandbox-managed-processes.md)

存储实验停止本次运行创建的 etcd，观测实际端点失联和写入不可用。重启同一成员后检查原状态与回执，重试刚才未提交的命令，并核对实际提交及故障窗口中的事件缺口。

```sh
web/studio/.build/studiod -verify-chaos storage-outage-recovery -chaos-binaries web/studio/.build/chaos
```

迁移故障实验在 East 确认 Ready 后保留真实响应，停止同一 Sandbox 的 West Worker。报告核对 East 自主提交、持久回执、Epoch、原生事件和源 Worker 重启后的重同步。

```sh
web/studio/.build/studiod -verify-chaos migration-source-failure -chaos-binaries web/studio/.build/chaos
```

Worker 链路实验对本次 Sandbox 的 East 命令转发增加固定延迟后断开传输。验证两台 Worker 仍就绪、中断命令未写入、恢复后可重试并获得持久回执。Chaos Lab 展示实际失败 Trace。

```sh
web/studio/.build/studiod -verify-chaos worker-link-recovery -chaos-binaries web/studio/.build/chaos
```

## Load Lab

Sandbox 的 Load Lab 可运行隔离的进程内世界，对照 Runtime、空闲 Management 监听及活跃视口订阅。可设世界实体与视口规模、移动实体数、并发观察客户端、持续时间、采样间隔和种子。可以对每个对照阶段加上实际 Runtime AOI 观察者，并设置圆形兴趣区半径。报告分别记录 Runtime AOI 游标读取和外层 Management 或 Studio 视口。运行期间显示当前阶段、已完成的实际 Tick 与通过采样校验的视口数。取消通过请求上下文停止实验，保留取消前完成的阶段。最近 12 个结果可以在本次 Studio 进程中重新打开并导出 JSON 与 CSV。可脱离工作台运行相同观测。

```sh
make studio-benchmark
go run ./cmd/wfctl benchmark run -entities 100000 -visible 10000 -movers 1000 -consumers 2 -format csv
go run ./cmd/wfctl benchmark run -entities 100000 -visible 10000 -movers 10000 \
  -layout clustered -consumers 2 -studio-stream -format json
```

在 Load Lab 可为十万世界及一万可见实体选择 **Clustered wide viewport**。同一报告包括 Runtime、Management 空闲与活跃、Studio 连接与实时 WebSocket 五个隔离阶段。

实际测量包括 Runtime Tick、HTTP 分页延迟和 JSON 响应体字节数。另有单独的 Studio 传输、渲染和多 Worker 实验范围。 [测量方案和结果](performance-budget.md)

百万实体是显式启用的本机资源实验。该命令生成一百万个引擎实体、一个 Studio 连接和指定数量的 Runtime AOI 观察者。浏览器 Load Lab 沿用原有资源范围。[实测配置与资源](performance-budget.md#v239-可选百万实体本机对照)

```sh
go run ./cmd/wfctl benchmark run -allow-million-entities -entities 1000000 \
  -studio-stream -visible 100 -movers 100 -observers 2 -consumers 1 \
  -duration-ms 1500 -interval-ms 250 -seed 42
```

### 受管持久 Mesh

启动 Studio Sandbox 时配置受信的 `-chaos-binaries`，Load Lab 会显示 **Managed Mesh benchmark**。可选 1、2、4、8 个 Worker，1,000 或 10,000 个实体，横向或网格 Cell，移动分布、输入频率、AOI 半径和种子。报告记录真实持久拓扑、完成轮次、输入与 AOI 延迟，以及进程退出。可取消、从最近 12 项历史打开报告，或选取相同配置的已通过报告比较。Load、Chaos 和 Test Lab 共享一个服务端 Sandbox 执行槽。

```sh
make studio-chaos-binaries
go run ./cmd/wfctl benchmark mesh -sandbox-binaries web/studio/.build/chaos \
  -workers 4 -cell-layout grid -entities 1000 -movers 8 -observers 4 -aoi-radius 24 \
  -distribution hotspot -duration-ms 4000 -input-interval-ms 1000 -format json
```

The managed Mesh benchmark starts a disposable loopback cluster with its own etcd, Coordinator and Workers. Studio and wfctl share the workload runner. The Sandbox is the only Studio mode that exposes this benchmark. JSON contains readiness, operation timings and cleanup status. CSV groups the recorded operation timings by phase. [Evidence and limits](verification-evidence.md#v193-受管持久-mesh-load-lab)

### Chromium 地图基准

Profiler 的 **Browser rendering** 可以对当前 Live 地图采样 5 秒并导出 JSON。读数包括浏览器帧回调速率、地图绘制提交速率、绘制 CPU 耗时、峰值可见实体及浏览器提供的 JavaScript 堆估计。Runtime 指标仍独立展示。

```sh
WF_STUDIO_BROWSER_REPORT=/tmp/studio-browser.json make studio-browser-benchmark \
  WF_STUDIO_BENCH_ENTITIES=10000 WF_STUDIO_BENCH_MOVERS=100
```

该入口启动实际种子 World 和 Studio Server，使用 Chromium 观测实时地图及绘制报告。需要预先安装 Playwright Chromium。同一台机器可用不同规模重复运行并比较报告。嵌入式 Runtime 可在地图工具栏选择 1,024 项。源声明 `wide-viewport` 时，还可选择 10,000 项。地图绘制实际视口，侧边列表按页展示；视口达到工作上限时需缩小范围。录制支持不超过 1,024 项的视口。以下命令运行十万实体及一万可见实体的 Chromium 性能夹具。

```sh
make studio-browser-benchmark WF_STUDIO_BENCH_ENTITIES=100000 WF_STUDIO_BENCH_MOVERS=10000 \
  WF_STUDIO_BENCH_WIDE=1 WF_STUDIO_BENCH_LAYOUT=clustered
```

[测量口径](performance-budget.md#v141-十万世界中的万实体浏览器视口)

### 持续运行验证

`make studio-stability` 与 `make studio-browser-stability` 分别运行十分钟的 Go Race 观测和 Chromium 重连、录制及卸载实验。可通过 `WF_STUDIO_STABILITY_REPORT` 或 `WF_STUDIO_BROWSER_STABILITY_REPORT` 保存 JSON。对应的 `*_SECONDS` 可设置试验时长。 [稳定性实测](performance-budget.md)

## wfctl

本地命令行直接对接启用了 Management API 的 Runtime。程序用 JSON 返回查询和测试结果，原生事件按 NDJSON 输出，并从最后已成功输出的页游标恢复。多 Space 情况通过 `-space` 选择范围。Worker 列表返回该管理端点的节点和可验证拓扑。`wfctl diagnostics report -max-age 30s` 整理同一实例的指标新鲜度、节点拓扑和适用的存储检查，输出版本化 JSON。

```sh
go build -o /tmp/wfctl ./cmd/wfctl
/tmp/wfctl capabilities -runtime http://127.0.0.1:8099
/tmp/wfctl worlds list -runtime http://127.0.0.1:8099
/tmp/wfctl workers list -runtime http://127.0.0.1:8261
/tmp/wfctl events watch -runtime http://127.0.0.1:8261 -type authority.handoff.stage -pages 4
/tmp/wfctl scenarios run -id mmo-seamless
/tmp/wfctl tests run -suite local-regressions
/tmp/wfctl recordings capture -runtime http://127.0.0.1:8099 -bounds 0,0,32,16 \
  -frames 8 -interval 500ms > worldfabric-observation.json
/tmp/wfctl recordings inspect -file worldfabric-observation.json
```

可用 `wfctl traces search -worker west -command COMMAND_ID` 直接查询 Management 提供的原生 Trace 关联，续读使用事件来源的同一游标。

CLI 录制采样已授权视口，保存 Snapshot、Delta 和视口衍生事件。Recording & Replay 可用 Import JSON 打开相同的 SHA-256 归档。使用当前 World 和 Space 内的矩形。采样范围超过完整视口上限、实例换代或查询超时时，命令失败。

退出状态为 0（成功）、1（请求或执行失败）、2（参数错误）和 130（主动取消）。本地默认连接 loopback。远程查询使用已配置的 TLS 或 mTLS 和授权凭据。命令和追踪示例及复现见 [Management API](../management-api/README.md) 和 [验收记录](verification-evidence.md)。

## 开发和验证

```sh
make studio-dev
make studio-test
make studio-build
(cd web/studio && ./node_modules/.bin/playwright install chromium)
make studio-e2e
make studio-mesh-e2e
make studio-production-e2e
make studio-production-control-e2e
```

`make studio-dev` 为浏览器提供热更新入口 `http://127.0.0.1:5173`。独立二进制在 `web/studio/.build/studiod`，部署时通过 `-assets` 指定 `web/studio/dist`。单独保留 Web 产物以共用生产和开发入口。

地图支持拖动、滚轮缩放和点击实体。按住 Shift 拖动框选。地图获得焦点后，H 切换平移，V 切换框选，F 适配世界，Esc 清除选择。检查器可拖动调整宽度，或在分隔线聚焦时用方向键调整。图层根据连接能力启用。

## 当前边界

- 进程内权威主体是逻辑 Cell。Timeline 按类别呈现真实原生事件和相邻采样推导的变化，并保留采集覆盖缺口。
- 管理数据限公开组件，并按视口和工作预算裁剪。过密视口可缩小范围或用 Cell 过滤。地图上的 Chunk 密度基于当前载入实体。
- Production Studio 支持带证书接入、实例切换和默认只读管理。显式授权的管理动作包括暂存拓扑取消、已审阅的持久拓扑发布、权威卸载、Worker 准入、退役、安全排空、精确实体移除、限时 Trace 采集及有界 Worker 视口录制。浏览器已保留的录制仅在当前授权连接、World、Space 和 Runtime 实例显示。启用动态几何的 Sticky 和非 Sticky 持久 Worker 分别使用各自的正式协议。Worker 准入预留 Worker、Cell 和可选故障域。部署流程按该预留启动实际进程。部署、权限和当前边界见 [安全](security.md)。

[架构](architecture.md) · [能力审计](capabilities.md) · [安全](security.md) · [实施状态](implementation-status.md) · [排障](troubleshooting.md)

后续范围见 [完整契约](COMPLETION_GOAL.md) 和 [验收矩阵](acceptance-matrix.md)。

项目场景文件和独立执行入口见 [扩展指南](extension-guide.md)。

Test Lab 支持下载同一运行的 JSON 与 JUnit。CLI 同次执行可生成两个文件，失败仍返回非零状态。

```sh
go run ./cmd/wfctl tests run -suite local-regressions -junit /tmp/studio-results.xml \
  > /tmp/studio-results.json
```

## 交互式世界观测专项

[专项架构 / Architecture](interactive-world-observation/architecture.md) · [交付报告](interactive-world-observation/final-delivery-report.md)。

单进程 Runtime 支持全 Space 实体计数。单进程和受支持的 Mesh 连接均可订阅有界多级瓦片，经由 Management API 或 Studio 接收快照与增量。持久化 Mesh 可在指定 Worker 上启用 `-management-committed-tiles`，以同一存储修订观察全 Space 的已提交实体。适用范围与当前验收见 [专项矩阵](interactive-world-observation/acceptance-matrix.md) 和 [空间聚合说明](interactive-world-observation/spatial-aggregation.md)。

持久化 Mesh 可以配置使用同一存储谱系的备用瓦片提供者，地图标明当前来源、采样时间和连接状态。挂接支持诊断的 Gateway 时，检查器可按实际来源查看玩家的生效 AOI、真实成员和原生历史。Gateway 自身的管理入口支持显式授权配置。 [玩家 Observer 配置](interactive-world-observation/observer-configuration.md)


打开地图工具栏的 **World population** 查看独立于滚动视口的全世界或全 Space 计数。支持双计数的 Space 同时列出实际位置的 Spatial Cell 与 Authority Cell，并按 Runtime 模式提供已调度、已计划或已提交的移动者数量。备用提供者的同谱系持久样本标明源和采样时间。

Open **World population** in the map toolbar to view full-space counts independently of the current viewport. A supported Space lists the Spatial Cell determined by position and the Authority Cell determined by Runtime ownership in two columns.

在内建 Sandbox 从 Inspector 或命令面板导出已生效的 AOI 配置，再用 wfctl 场景执行器复现。可选的大规模本地入口 `make studio-ten-million-world-benchmark` 使用一千万静态逻辑实体验证全 Space 的瓦片观测。[观察者配置](interactive-world-observation/observer-configuration.md) · [性能范围与证据](interactive-world-observation/performance-budget.md)

In a built-in Sandbox, export accepted AOI configuration from the Inspector or Command Palette to reproduce it with wfctl. The optional `make studio-ten-million-world-benchmark` command verifies whole-Space tiles for ten million stationary entities in one local Runtime. [Implementation and verification map](interactive-world-observation/implementation-plan.md)


在内建 MMO Sandbox 聚焦地图后按 **Home** 查看整个 Space。滚轮拉近可逐级进入详细视口。选中实体后按 **F** 聚焦，按 **T** 切换跟随。图层及工具栏标明采样来源、数据过期与部分覆盖。检查器可以创建独立 Debug Observer 或打开受支持的玩家观察者。拖动手柄及编辑数值只改变预览，Apply 才提交配置。提交后依据 Runtime 修订和实际成员验证结果。MMO 玩家按游戏请求采样，周期调试采样使用独立租约。生产读写取决于当前来源、服务端授权及操作确认。[观察者操作、权限与 CLI](interactive-world-observation/observer-configuration.md)

从顶栏 **Commands** 执行动作，或经由 **Shortcuts** 打开 Keymap，修改、导入和导出绑定。玩家控制是显式 Sandbox 模式。地图与检查器提供鼠标操作入口。[键位与输入模式](interactive-world-observation/interaction-system.md) · [摄像机与坐标精度](interactive-world-observation/camera-and-coordinate-system.md) · [可复现验收](interactive-world-observation/verification-evidence.md)
