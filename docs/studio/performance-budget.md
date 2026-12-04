# Studio 性能基线与预算

基线创建于 2026-12-03，工作区基准提交为 `3cb9204b39c683e220f9a1665dce8cea3fe1dc1d`。环境为 macOS 26.5、Apple M4 arm64、32 GB RAM、Go 1.27.1。微基准使用单个进程、一个 Go CPU、两个逻辑成员和内存权威存储，反复移交同一实体，核对最终 Epoch。开启采集时另验证容量、事件序列和无并发情况下的采集完整性。

## 修改前

```sh
go test ./internal/authority -run '^$' -bench '^BenchmarkFencedHandoff$' \
  -benchmem -cpu=1 -count=5 -benchtime=250ms
```

实际样本为 94346、97336、108552、129783、112615 ns/op。中位数 108552 ns/op，51327 B/op，384 allocs/op，退出状态 0。

## 修改后同期对照

```sh
go test ./internal/authority -run '^$' -bench '^BenchmarkFencedHandoff(Events)?$' \
  -benchmem -cpu=1 -count=5 -benchtime=400ms
```

| 对照 | 样本 ns/op | 中位数 ns/op | 中位数 B/op | 中位数 allocs/op |
| --- | --- | ---: | ---: | ---: |
| 事件关闭 | 89282, 88310, 87038, 86034, 85725 | 87038 | 51320 | 384 |
| 事件开启，无消费者 | 87174, 86943, 90735, 90012, 86082 | 87174 | 51327 | 384 |

退出状态 0。同期中位数差为 0.16%，已用两种方式验证。两组样本范围重叠。修改前与同期关闭样本的测量窗口、机器负载不同，跨轮样本变动需纳入后续基线。该实验测量进程内原生迁移事件采集。

## 当前可复验预算

下表引用已用于真实实验的门槛。每个预算适用其配置、主机和工作量。记录测量时间、运行次数与波动，测试失败仍保留。变更硬件或负载时重新建立同环境对照并记录差异。

| 工况 | 门槛及正确性 | 观测与证据 |
| --- | --- | --- |
| 进程内短回归 | 50 ms 固定 Tick。每秒至少 19 个完整 Tick，执行 P95 低于 50 ms。活跃 HTTP 至少完成 3 个包含 100 个实体的完整视口，响应 P95 低于 250 ms。 | V201 的三套独立 Runtime，`wfctl scenarios run -id performance-regression` |
| 八 Worker、十万实体 | 固定 500 ms。每轮完成 32 真实输入及 8 个 AOI 观察，无漏轮或中断。双 Studio 保留两个客户端的完整视口和时序。 | V195 已建立 AOI 的两组复验、冷启动失败与 V197 冷启动两套通过 |
| 双 Worker、千实体长期调度 | 固定 2 s。每轮 32 个输入及 8 个观察操作，两条完整视口与实际存储资源独立采样。 | V191 与 V199 的 30、45 分钟输入、双视口及资源样本；etcd 稳态驻留预算继续验收 |
| 浏览器完整宽视口 | 完整接收 10,000 实体。每条位置 Delta 含 10,000 次真实更新，检查时窗内持续交换。浏览器开销按主线程和合成器阶段分别统计。 | V141、V143、V192、V205。Chromium 实测间隔、堆、CPU 绘制与独立合成阶段 |
| 录制 | 录制采样范围有界，原始归档摘要须可复算。长期实验到达 240 帧上限后停止。 | V53、V146 的 Chromium 资源生命周期和配对录制开销 |

查询阈值、存储波动、各阶段开销和重试范围在下文分别复现。渲染的稳定 FPS、硬件 GPU 时间、物理网络及可选百万实体覆盖在对应验收项目跟踪。

## 持久实体事件写入路径

本机用独立 etcd 3.7.1 实例，绑定临时 loopback 端口，使用独立数据目录。参照 [持久部署入口](../../deployments/authority/README.md) 启动后，将其端点传给包内基准。对照中诊断采集关闭，测量常规写入路径和请求数量。

```sh
DWE_BENCH_ETCD=http://127.0.0.1:8239 \
  go test ./internal/authority -run '^$' -bench '^BenchmarkNative(CreateGuards|CommandCommit)$' \
  -benchmem -cpu=1 -count=3 -benchtime=200ms
```

| 操作 | 修改前 ns/op，三轮 | 修改后 ns/op，三轮 | 请求计数 |
| --- | --- | --- | --- |
| 命令提交 | 6924376, 9497047, 11251822 | 4961558, 4483113, 4729684 | 每轮两次事务 HTTP |
| 创建，逐键读 | 7049807, 7479292, 7669066 | 4911926, 5495412, 4967540 | 每轮四次读和一次事务 |
| 创建，批量读 | 6844424, 8332429, 5064938 | 4574211, 7756184, 7189077 | 每轮一次读和两次事务 |

两次命令的退出状态均为 0。两轮本机采样同时有其他测试运行，延迟样本波动，不能用于建立回归预算。待在独立主机复测，并加入采集开启与读者竞争的对照。

## 进程内采集改动前的基线

```sh
go test ./engine/world -run '^$' -bench '^Benchmark(EntityMove|LocalCellHandoff|StableAOI)$' \
  -benchmem -cpu=1 -count=3 -benchtime=300ms
```

在引入原生进程内事件之前，三例的中位数分别为 36.27、434.2、30532 ns/op，分配数分别为 0、6、11 allocs/op。初版进程内适配器引入后，在采集仍关闭的同一命令中测得 36.26、442.0、31190 ns/op，分配数一致。中位数已用两种方式验证。启用后的运行时及渲染成本仍需用包含活动观察者、Ghost 和权限范围的可复现实验收口。

### 权威事务计时开销

2026-12-04 在 Apple M4、Darwin arm64、Go 1.27.1 上执行 `go test ./internal/authority -run '^$' -bench '^BenchmarkFencedHandoff(StorageTiming)?$' -benchmem -cpu=1 -count=5 -benchtime=400ms`。内部使用内存 KV，所有轮次验证了真实权威迁移后的 Epoch。加入计时前的关闭采集基线中位数为 85,989 ns/op。配对测试的关闭组中位数 87,961 ns/op，范围 85,760–88,419 ns/op。开启组中位数 88,148 ns/op，范围 86,433–89,057 ns/op。中位数差为 0.21%，已用两种方式验证。两组范围重叠。真实 etcd 的指标正确性见 [V26](verification-evidence.md)。该微基准未测量实际集群负载和最终回归预算。

## 进程内 Runtime 与 Management HTTP 对照

2026-12-04 在 Apple M4、10 个逻辑 CPU、32 GiB 内存、macOS 26.5、Go 1.27.1 darwin/arm64 上执行。每项运行使用全新 World，按 Runtime only、Management idle、Active viewport 顺序测量。每阶段目标为 3 秒，Runtime 以 50 ms 逻辑周期运行。固定种子 1，两名 Management 消费者每 250 ms 请求分页视口。每页上限 512 项。基准逐页核对实体 ID、完整视口数量与权威，结束时核对 Runtime 总量、逻辑 Tick 和移动实体轨迹。

```sh
go build -o /tmp/wfctl ./cmd/wfctl
for repetition in 1 2 3; do
  /tmp/wfctl benchmark run -entities 1000 -visible 100 -movers 100 -consumers 2 -duration-ms 3000 -interval-ms 250 -seed 1 > "/tmp/studio-1k-$repetition.json"
  /tmp/wfctl benchmark run -entities 10000 -visible 1000 -movers 1000 -consumers 2 -duration-ms 3000 -interval-ms 250 -seed 1 > "/tmp/studio-10k-$repetition.json"
  /tmp/wfctl benchmark run -entities 100000 -visible 10000 -movers 10000 -consumers 2 -duration-ms 3000 -interval-ms 250 -seed 1 > "/tmp/studio-100k-$repetition.json"
done
```

下表的耗时采用每轮百分位数的中位数，单位为毫秒。括号给出三轮的最小与最大值。实体数、观察集合、样本量、中位数及配对差异已用两种方式验证。

| 世界实体 / 可见 / 活跃 | Runtime Tick P95 | 空闲 Management Tick P95 | 活跃 Management Tick P95 | 活跃 API P50 / P95 / P99 | 活跃阶段 JSON 响应体字节数 |
| --- | --- | --- | --- | --- | --- |
| 1,000 / 100 / 100 | 0.154 (0.152–0.168) | 0.171 (0.169–0.175) | 0.176 (0.168–0.222) | 1.800 / 2.602 / 2.873 | 549,437 |
| 10,000 / 1,000 / 1,000 | 1.269 (1.231–1.299) | 1.280 (1.235–1.289) | 1.360 (1.346–1.364) | 5.258 / 8.271 / 8.560 | 5,441,716 |
| 100,000 / 10,000 / 10,000 | 13.993 (13.626–14.413) | 13.982 (13.756–14.202) | 13.519 (13.460–13.549) | 1.944 / 7.022 / 18.102 | 54,617,494 |

三档每轮均完成 24 次完整视口采样，分别有 24、48、480 个成功分页请求。活跃观测相对同轮 Runtime only 的 Tick P95 差异中位数依次为 +15.54%、+7.43%、−3.39%。三档差异范围依次为 +9.14%～+32.03%、+3.60%～+10.47%、−6.61%～−0.56%。本机短实验固定了执行顺序。第三档的负差值保留为实际观测，后续采用分离进程和交错顺序重测。JSON 输出含每阶段实际 Tick、开始/结束 Go Heap 字节数、采样耗时和成功页数。字节数统计 HTTP 响应体，包含能力查询响应。测量范围限本机进程内 Runtime 和 Management 接口。Studio WebSocket、GPU、分布式 Runtime、CPU 和长时间稳定性仍需各自的试验与预算。

## Gateway 观察 Span Link 微基准

使用同一 Apple M4、arm64、Go 1.27.1 环境执行以下命令，在本机共享环境保留原始三轮样本。夹具只为隔离 Gateway 投影和记录路径使用固定 Profile 视图，真实 Mesh 正确性由 V49 验证。

```sh
go test ./internal/gateway -run '^$' -bench '^BenchmarkObservationProjection$' \
  -benchmem -cpu=1 -benchtime=250ms -count=3
```

| 模式 | 改动前 ns/op | 改动后 ns/op | 中位数变化 | 分配前后 |
| --- | --- | --- | ---: | --- |
| 仅指标 | 5133, 5029, 5049 | 5082, 5048, 5072 | 0.46% | 66 → 66 allocs/op |
| 保留 Span | 6389, 6378, 6402 | 6917, 6934, 7107 | 8.53% | 75 → 83 allocs/op |

两轮退出状态均为 0。中位数和比例已用两种方式验证。保留追踪增加一个真实投影 Span 和一个接入 Link。本项只测本机 Gateway 的固定观测请求，未建立负载回归阈值。

## Studio WebSocket 与 Runtime 开销对照

2026-12-04，Apple M4、macOS、Go 1.27.1 darwin/arm64。每次用新 World，按 Runtime only、Management idle、Management viewport、Studio connected、Studio WebSocket 顺序测量。活动阶段使用两个客户端、固定种子及同一空间视口，Scope 验证通过后才纳入样本。Studio 通过独立 loopback 监听访问 Management，两个实际 WebSocket 消费者分别还原 Snapshot 和 Delta。每阶段目标 3 秒，Runtime 以 50 ms 逻辑周期运行，视口更新目标间隔为 250 ms。

```sh
go build -o /tmp/wfctl ./cmd/wfctl
for size in 1000 10000 100000; do
  for repeat in 1 2 3; do
    /tmp/wfctl benchmark run -studio-stream -entities "$size" -visible 100 \
      -movers "$((size / 10))" -consumers 2 -duration-ms 3000 -interval-ms 250 -seed 1 \
      > "/tmp/studio-stream-$size-$repeat.json"
  done
done
```

| World 实体 | Runtime only | Management idle | Management viewport | Studio connected | Studio WebSocket | Studio WebSocket 样本延迟 P95 ns | WebSocket 应用负载 B/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 118250 | 76542 | 156292 | 129334 | 122667 | 1757000 | 182117 |
| 10,000 | 1424792 | 1194375 | 1275334 | 1286250 | 1275625 | 3802000 | 182105 |
| 100,000 | 13496584 | 13598125 | 13620208 | 12727250 | 13737000 | 1925000 | 182130 |

中间五列为三轮 Runtime Tick P95 的中位数，单位 ns。Studio WebSocket 相对 Runtime only 的 Tick P95 中位数变化依次为 3.74%、−10.47%、1.78%。Studio WebSocket 的 Tick P95 原始样本依次为 `122667,69167,221000`、`1275625,1240875,1313500`、`13839000,12495792,13737000` ns。各运行均有 24 个通过校验的 WebSocket 视口样本。计算和帧数量已用两种方式验证。

样本延迟从 Runtime 采样到客户端通过帧校验。速率按 WebSocket JSON 应用负载计算，另有 Management 响应字节数。短时共享主机结果保留实际波动。浏览器渲染、网络层报文、多 Worker、录制和长期回归预算仍需专门测量。大于协议单快照上限的视口仍可做 HTTP 分页对照，报告说明 WebSocket 阶段的适用边界。原始本机样本位于 `/private/tmp/worldfabric-studio-stream-benchmark/`。 [V50](verification-evidence.md)

## Chromium 地图渲染基线

2026-12-04，Apple M4、macOS、Chromium 159.0.8154.6、Headless。三档 World 均使用固定种子 1、100 个移动实体、真实独立 Runtime 与 Studio Server。每档各运行三次。Playwright 定位真实实体并移动地图视口。已接收带移动实体的 WebSocket Delta 后，由浏览器独立采集约 5 秒的 `requestAnimationFrame` 时间戳和 CDP 进程内 JavaScript 堆及主线程任务指标。随后通过 Profiler 采集另一个约 5 秒的地图窗口。

```sh
for size in 1000 10000 100000; do
  for repeat in 1 2 3; do
    WF_STUDIO_BROWSER_REPORT="/tmp/studio-browser-$size-$repeat.json" \
      make studio-browser-benchmark WF_STUDIO_BENCH_ENTITIES="$size" WF_STUDIO_BENCH_MOVERS=100
  done
done
```

| World 总实体 | WebSocket 实体 / 峰值绘制 | 基线帧回调/s | 基线 CDP 堆读数 B | 基线主线程任务 ms | 地图提交/s | 地图绘制 CPU P95 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 405 / 393 | 60.002 | 44,152,860 | 216.732 | 5.999 | 4.600 |
| 10,000 | 450 / 437 | 60.002 | 23,025,820 | 321.047 | 5.998 | 4.700 |
| 100,000 | 512 / 512 | 60.002 | 47,807,516 | 254.192 | 6.198 | 5.600 |

各列按三轮中位数汇总。地图绘制 CPU P95 三轮范围分别为 3.200–5.000、3.800–5.400、5.300–5.600 ms。外部时间戳差与逐帧间隔和等价，中位数和样本量已用两种方式验证。采集前的独立浏览器窗口每轮均收到 20 个移动 Delta。启用 Profiler 的每个完整测试运行共观察到 45 个移动 Delta。100,000 实体 World 的当前视口达到 512 项订阅上限。

帧回调速率反映浏览器的动画帧节奏。地图提交计量 Pixi Renderer 的实际调用，耗时覆盖 JavaScript 构建和绘制提交，GPU 完成时间和合成器呈帧另待测量。CDP 堆采用采样窗口结束读数，受 GC 周期影响，浏览器驻留内存及 GPU 资源尚未纳入。此基线用于后续回归对照。长时范围、多个浏览器上下文及更大可见集仍需独立试验。原始本机样本位于 `/private/tmp/worldfabric-studio-render-baseline/` 和 `/private/tmp/worldfabric-studio-render-measured/`。 [V51](verification-evidence.md)

## 千实体扩展视口

2026-12-04 在同一 Apple M4、macOS 与 Chromium 环境，使用种子 1 和实际进程内 Runtime。1 万和 10 万实体 World 各运行三轮。每轮通过正式扩展 WebSocket 快照收到 1000 个真实实体，Chrome 地图峰值绘制均为 1000。首档地图 CPU P95 为 6.8、5.1、6.5 ms，中位数 6.5 ms。次档为 5.9、5.7、5.9 ms，中位数 5.9 ms。中位数、样本量和帧速率已用两种方式验证。

```sh
for size in 10000 100000; do
  for repeat in 1 2 3; do
    WF_STUDIO_BROWSER_REPORT="/tmp/studio-expanded-$size-$repeat.json" \
      make studio-browser-benchmark WF_STUDIO_BENCH_ENTITIES="$size" WF_STUDIO_BENCH_EXPANDED=1
  done
done
go run ./cmd/wfctl benchmark run -studio-stream -entities 10000 -visible 1000 \
  -movers 100 -duration-ms 1200 -interval-ms 250 -consumers 2 -seed 1
```

实际 CLI 结束时共验证 10 个视口样本，由 2 个 Snapshot 和 8 个 Delta 组成。浏览器与 CLI 原始本机报告分别位于 `/private/tmp/worldfabric-studio-render-expanded/` 及 `/private/tmp/worldfabric-studio-wfctl-expanded-10000.json`。Map CPU 是浏览器绘制提交窗口的读数，环境有并行 Go 验证任务。上述数据未建立回归阈值。浏览器和 WebSocket 的一万可见实体验收仍未完成。 [V52](verification-evidence.md)

## 持续连接和浏览器资源稳定性

2026-12-04，Apple M4、macOS、Go 1.27.1 darwin/arm64、Chromium 159.0.8154.6。独立执行以下两个十分钟实验。所有 Runtime 和故障操作位于本机隔离环境。

```sh
WF_STUDIO_STABILITY_REPORT=/tmp/studio-go-stability.json make studio-stability
WF_STUDIO_BROWSER_STABILITY_REPORT=/tmp/studio-chromium-stability.json make studio-browser-stability
```

Go Race 实验在 600.015 秒时完成 12,000 个实际 Tick。两个独立消费者共核对 4,790 个 Snapshot/Delta 帧。51 个采样点均有 5 个 Goroutine，连接结束后均释放 WebSocket 槽位。覆盖 95,583 条历史事件后，旧游标得到明确的 `overwritten` 标记。GC 后堆从 1,030,528 B 到 1,307,160 B，最高 1,310,592 B，增长 276,632 B（26.84%）。

Chromium 在同一标签页持续 600.873 秒，完成 221 次加载、真实链路中断重连、录制校验和世界卸载。每个检查点均无活动 WebSocket 和地图 Canvas，文档数固定为 1，DOM 节点 112–113，JS 事件监听器 161–163。一次连续录制到达 240 帧上限并停止，SHA-256 校验通过。GC 后 JavaScript 堆从 8,623,860 B 到 11,947,116 B，增长 3,323,256 B（38.54%）。每个检查点采样和统计已用两种方式验证。

现阶段证据覆盖单机十分钟窗口。仍需定位堆增长来源并建立长期内存阈值，继续验证多个浏览器、生产距离和持久多 Worker。原始可读报告位于 `/private/tmp/worldfabric-studio-observation-stability-600.json` 和 `/private/tmp/worldfabric-studio-browser-stability-600.json`。 [V53](verification-evidence.md)

## 标量状态事件微基准

2026-12-04，Apple M4、Go 1.27.1，使用 Authority Store 的内存后端测量真实标量事务代码。每轮核对实际状态版本递增。变更前后分别执行三个样本。

```sh
go test ./internal/authority -run '^$' -bench '^BenchmarkDurableStatePublication$' \
  -benchmem -cpu=1 -benchtime=400ms -count=3
```

| 采集状态 | 变更前 ns/op | 变更后 ns/op | 分配 |
| --- | --- | --- | --- |
| 关闭 | 6010、6104、6145 | 5917、5829、5823 | 4312 B/op、36 allocs/op |
| 开启 | 6234、5977、6430 | 5944、5974、5936 | 4312 B/op、36 allocs/op |

中位数和变化量已用两种方式验证。采集关闭的中位数从 6104 到 5829 ns/op，开启从 6234 到 5944 ns/op。共享主机短时结果保留观察值，真实 etcd 验收用于确认正确性和事务对应，持久规模化开销另测。原始基线和变更后日志分别为 `/private/tmp/worldfabric-platform-state-publication-baseline.log` 和 `/private/tmp/worldfabric-platform-state-publication-final-measured.log`。 [V57](verification-evidence.md)

## 真实 etcd 的批量空间事件成本

在本机 Apple M4 / darwin arm64 / etcd 3.7.1 单节点，固定 12 实体批量。官方 Go 基准计时集中在实际权威事务及后续见证。创建和接入夹具的开销在计时外。为两个实验分别运行以下命令，使用刚启动的隔离 etcd 端点，采集关闭与开启分别传入 `DWE_BENCH_NATIVE_EVENTS=0` 与 `1`。

```bash
DWE_BENCH_ETCD=http://127.0.0.1:18495 DWE_BENCH_NATIVE_EVENTS=1 \
  go test ./internal/authority -run '^$' \
    -bench '^BenchmarkNativeTickHandoffCommit$/^width-12$/^bytes-32$/^value-cas$' \
    -benchmem -cpu=1 -benchtime=200ms -count=3
DWE_BENCH_ETCD=http://127.0.0.1:18495 DWE_BENCH_NATIVE_EVENTS=1 \
  go test ./internal/authority -run '^$' \
    -bench '^BenchmarkNativeTargetFinalize$/^entities_12$/^target_commit$' \
    -benchmem -cpu=1 -benchtime=200ms -count=3
```

| 路径 | 变更前采集关闭 ns/op | 变更后采集关闭 ns/op | 变更后采集开启 ns/op | 变更后中位 B/op，关闭 / 开启 |
| --- | --- | --- | --- | --- |
| 源按值比较提交 | 12,229,759 / 10,098,092 / 9,058,923 | 8,109,996 / 11,171,212 / 10,156,585 | 10,588,851 / 7,423,591 / 8,770,894 | 450,794 / 456,936 |
| 目标委托提交及见证 | 15,457,620 / 14,542,686 / 24,255,224 | 13,503,052 / 13,547,962 / 14,528,893 | 17,299,260 / 17,072,395 / 21,544,277 | 871,324 / 875,779 |

原始计时与中位值已用两种方式验证。三轮样本来自共享开发机，部分时段运行其他真实回归，保留波动。批量源按值比较仍执行一次事务，目标委托及见证仍执行四次事务。开启组包含所有原生事件记录，计时未包含浏览器、事件订阅和分布式网络。当前结果用于界定单节点存储路径，不足以确定完整观测的开销预算。原始日志位于 `/private/tmp/worldfabric-platform-optimized-spatial-baseline.log`、`/private/tmp/worldfabric-platform-optimized-spatial-final-capture-0.log` 和 `/private/tmp/worldfabric-platform-optimized-spatial-final-capture-1.log`。

## V65 固定容量原生事件环

Apple M4 / darwin arm64 上以同一 Go 基准采集三轮，每轮至少 300 ms，单 Go CPU。发布为无查询的连续发布，过滤读取为 512 槽全扫描且无匹配项。运行 `go test ./internal/runtimeevents -run '^$' -bench '^BenchmarkJournal' -benchmem -cpu=1 -benchtime=300ms -count=3`。

| 路径 | 变更前 ns/op | 变更后 ns/op | 分配 |
| --- | --- | --- | --- |
| 原生事件发布 | 18.28 / 18.40 / 18.33 | 19.01 / 19.00 / 19.01 | 0 B/op、0 allocs/op |
| 全环保留窗口过滤 | 10,033 / 9,763 / 9,763 | 10,077 / 10,057 / 10,082 | 0 B/op、0 allocs/op |

中位数已用两种方式验证。发布从 18.33 到 19.01 ns/op，过滤读取从 9,763 到 10,077 ns/op。基准未测并发浏览器或网络；旧版本实际竞争和持久 Worker 观测另行验证。日志位于 `/private/tmp/worldfabric-platform-journal-race-baseline.log` 与 `/private/tmp/worldfabric-platform-journal-race-after.log`。

## V69 Worker cadence 采样微基准

2026-12-04，Apple M4、darwin arm64、Go 1.27.1。每组执行五轮、每轮目标时长 200 ms。`BenchmarkStudioCadenceSampling` 覆盖调度滞后写入、读取完成时间、计算耗时和发布 cadence 计数。修改前在相同工作区通过临时 Go overlay 使用同一测试函数，原调用替换为 `counters.finishCadence(true, false, time.Since(started), nil)`。

| 版本 | 中位耗时 | 观察范围 | 分配 |
|---|---:|---:|---:|
| 新增已完成 Tick 样本之前 | 18.46 ns/op | 18.02–18.59 ns/op | 0 B/op，0 allocs/op |
| 新增已完成 Tick 样本之后 | 41.44 ns/op | 39.96–47.45 ns/op | 0 B/op，0 allocs/op |

中位数增加 22.98 ns/op。中位数和范围用排序取值及统计函数两种方式验证。这只测量计数与采样发布，不用于推断完整 Tick 或 Studio 的性能预算。


## V76 Sticky 分页事件对照

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、独立 etcd 3.7.1。两 Cell 布局、64 个在同一 Cell 内运动的实体。对照四组按固定种子交错，各运行五轮，每轮 25 个 Tick。包内 `BenchmarkStudioStickyMotionCapture` 核对实际实体位置、版本和权威。`DWE_BENCH_ETCD` 指向专用 etcd，`WF_STUDIO_BENCH_MOTION_EVENTS` 控制原生采集。基准提交使用临时 Go overlay 运行同一个基准函数。

| 版本 | 原生采集 | 中位 Tick（ms） | 运行区间（ms） |
|---|---|---:|---:|
| 改动前 | 关闭 | 9.252 | 8.151–11.350 |
| 改动前 | 开启 | 10.278 | 7.187–10.968 |
| 改动后 | 关闭 | 9.792 | 6.508–10.591 |
| 改动后 | 开启 | 10.054 | 8.508–12.237 |

统计函数和独立排序取中间值一致。区间重叠，无法从该实验分离采集改动的细小开销。该负载仅测 Cell 内运动，不代表批量集中越界或 Studio 总体预算。日志保存在 `/private/tmp/worldfabric-platform-sticky-motion-compare-*.log`。

## V81 持久 Mesh 观测对照

2026-12-04，Apple M4、macOS、Go 1.27.1、真实 etcd 3.7.1。现有 Bot 从同一个种子创建 1,000 实体，使用 32 个移动实体和 8 个玩家观察者。固定节奏要求每轮投放间隔 500 ms，共 12 轮。默认中央视口的边长为世界的一半。Studio 实测使用两个并行 WebSocket 消费者。Management 空闲组只开启 Worker Management 监听，Studio 空闲组完成正式连接但不开启视口请求。进程采样每秒一次，Worker 计数每 250 ms 读取一次。Studio 的 JSON 保留两个消费窗口的帧数、可见实体峰值、应用负载字节及采样延迟。

```sh
for mode in runtime-only management-idle studio-idle studio-live; do
  python3 tools/capacity.py --output "/tmp/studio-mesh-$mode" \
    --workers 1 2 4 8 --scenarios mmo --entities 1000 --observers 8 --movers 32 \
    --samples 12 --round-interval 500ms --tick-hz 20 --tick-sample-ms 250 \
    --process-sample-ms 1000 --seed 42 --revisioned-work-index \
    --durable-sticky-ownership --mmo-setup-spawn-batch \
    --studio-observation "$mode" --studio-consumers 2
done
```

| Worker | 配置 | 超出时隙的轮数 | Bot 输入 P95（ms） | 最低 Worker 成功 Tick/s | Studio 应用负载（B/s） |
|---:|---|---:|---:|---:|---:|
| 1 | Runtime Only | 0 | 25.649 | 20.08 | — |
| 1 | Management Idle | 0 | 23.322 | 19.93 | — |
| 1 | Studio Idle | 0 | 23.997 | 19.99 | — |
| 1 | Studio Live | 0 | 26.520 | 19.96 | 25,513 |
| 2 | Runtime Only | 0 | 26.512 | 20.06 | — |
| 2 | Management Idle | 0 | 24.434 | 19.92 | — |
| 2 | Studio Idle | 0 | 22.282 | 20.08 | — |
| 2 | Studio Live | 0 | 23.567 | 20.07 | 25,856 |
| 4 | Runtime Only / Management Idle / Studio Idle / Studio Live | 3 / 0 / 3 / 4 | 26.420 / 24.633 / 24.861 / 25.188 | 19.96 / 20.11 / 19.95 / 19.93 | 25,093 |
| 8 | Runtime Only / Management Idle / Studio Idle / Studio Live | 12 / 12 / 12 / 11 | 24.851 / 26.309 / 30.158 / 28.620 | 19.88 / 19.85 / 20.00 / 19.84 | 24,724 |

Worker 数由 Bot 报告和独立 Worker 日志交叉核对。时隙超出数来自原始轮次和正式调度报告。Studio 速率以两个持续连接的负载字节总和除以实际测量窗，由十进制和有理数运算两种方式验证。该速率按应用层 JSON 字节计量。

先前无固定时隙的短时推送试跑在四种规模均通过。两消费者均实际收到变更 Delta，峰值可见 233 项。固定节奏第一次仅运行 Runtime 对照，四、八 Worker 分别有 1 和 12 轮超过时隙。第二次按原始参数执行全部四个模式，保留上表失败。单 Worker 使用 Studio Live 的输入 P95 从 25.649 ms 到 26.520 ms，双 Worker 单轮对照从 26.512 ms 到 23.567 ms。样本不足以估计稳定开销。时隙保持 500 ms。性能预算和失败配置仍待进一步验收。原始证据位于 `/private/tmp/worldfabric-platform-mesh-capacity-{baseline,studio-smoke,paired-1-*,paired-2-*}`，包括工作负载报告、进程采样、Worker Tick、实测推送和失败日志。

## V84 并行派发与较大实体规模

保持 V81 的 12 轮、500 ms 间隔、32 个移动实体、8 个玩家观察者及种子 42。增加 Bot 派发并行度 `--parallelism 4`，测试 Runtime Only 与 Studio Live 两个模式。四、八 Worker 两组均通过，每个运行完成 384 次正式输入，无轮次超时。Studio Live 的两消费者各观察到 22 条变更 Delta，峰值可见 233 个实体。原串行结果仍保留。输入数、轮次超时和 Worker 数由调度报告与原始 Bot 数据交叉核对。

在同样的固定节奏下，将规模增至 10,000 实体。双、四 Worker 使用世界边长 20% 的视口，实际各有 365 个可见实体，采样期间可见集无变更。四 Worker 将边长扩大至 50% 后，两消费者各收到 22 条变更 Delta，峰值可见 512 个实体。该视口达到当前帧实体限制，记录中保留 Partial。全部 10,000 实体确已创建，未将世界总实体视为浏览器可见实体。

100,000 实体、四 Worker 的未索引运行完成实体创建，宽视口和针对真实实体的 10% 视口均返回 `budget_exceeded`。固定节奏同轮仍超出 Bot 时隙。使用 `--studio-center-entity 1` 时，探针从正式实体查询取得起始位置，视口在该位置取样。启用已有的 `--replica-spatial-index` 后，保持同样的 100,000 实体、四 Worker 与 10% 实体中心视口，两消费者均收到 1 条 Snapshot、126 条 Delta，其中 60 条为实际变更，峰值可见 512 项。两连接合计约 8,387 B/s 的应用负载，两个 P95 采样延迟分别约 5.186 ms 与 5.355 ms。报告校验预算内有界视口；所有帧均标记为 Partial，12 轮固定节奏仍全部超出时隙。新增参数只改变空间索引与实际已验能力的可见范围。

复现以 V81 命令为基础，增加 `--parallelism 4`，按试验改变 `--entities`、`--workers`、`--studio-viewport-fraction` 和可选 `--studio-center-entity`。正式负载和结果原件位于 `/private/tmp/worldfabric-platform-mesh-capacity-{parallel4-*,studio-10k,moving-*,100k-wide,100k-actor,100k-indexed}`。

## V87 标量移交成功路径

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、本地独立 etcd 3.7.1。基线为 V86 工作树。以相同程序 `DWE_BENCH_ETCD=http://127.0.0.1:<port> go test -run '^$' -bench '^BenchmarkNativeObservedHandoff$' -benchtime=25x -count=1 ./internal/authority` 交替运行变更前后各三轮。保留真实跨 Cell 权威推进和定时器一致性检查。

| 版本 | 各轮 ms/移交 | 中位数 ms | etcd HTTP/移交 |
| --- | --- | --- | --- |
| V86 | 49.808 / 52.326 / 44.287 | 49.808 | 14 |
| V87 | 62.714 / 54.452 / 41.356 | 54.452 | 14 |

两个围绕中位数的样本范围重叠。同机回归进程运行期间的轮次存在波动。这次基准只衡量直接持久成功路径，失败与重试使用独立正确性夹具。不据此估算失败路径的采集开销。

### 已确认移交终态计数

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、独立 etcd 3.7.1。基线为 V106，比较 V107，在相关浏览器和 Race 回归退出后使用相同本机测试命令运行。使用固定 25 次移交与四轮采样，验证实际持久移交和 Epoch，原生事件保持开启。

```sh
DWE_BENCH_ETCD=http://127.0.0.1:PORT DWE_BENCH_NATIVE_EVENTS=1   go test ./internal/authority -run '^$' -bench '^BenchmarkNativeObservedHandoff$' -benchtime=25x -count=4 -benchmem
```

基线中位数 53.9209 ms、范围 48.8558–54.3648 ms。新增计数中位数 53.6178 ms、范围 48.8509–54.0847 ms。每次移交均为 14 次实际 etcd HTTP 事务请求。已用两种方式验证。区间交叠，未据此调整性能预算。 [V107](verification-evidence.md#v107-移交已确认终态的计数)

### 已接收 Runtime TCP 连接的采样开销

V118 使用 darwin arm64 Apple M4、Go 1.27.1 在 loopback 持久 HTTP 连接上交换双向各 1024 字节。实现前的五次未装载字节计数基线为 27.321–31.769 µs/op，中位数 29.201 µs/op。在同一实现中比较，未启用为 28.105–30.718 µs/op，中位数 29.373 µs/op。启用为 31.024–39.064 µs/op，中位数 31.376 µs/op。两组均为 79 allocs/op。测量并行存在引擎回归负载，保留区间和单样本值。该数据覆盖 loopback 端到端往返，长期预算继续采用既有真实 Runtime 负载指标。复现见 [V118](verification-evidence.md)。

### 已确认本地 Tick 移动诊断基准

V128 在 darwin arm64 Apple M4、Go 1.27.1 的内存事务基准，固定 16 个移动体。每组五次。实现前 82.124–83.320 µs/op，中位数 82.589。相同工作区关闭诊断为 85.160–107.385 µs/op，中位数 86.634。打开诊断为 86.777–100.282 µs/op，中位数 96.167。两次实现后对照的分配次数区间分别为 623–625 和 623–627。测试与全仓回归存在并发负载，保留原始结果及区间。Studio 的默认采集配置和既有回归阈值沿用原值。

## V132 进程内 Profile 指令事件

`GOMAXPROCS=2 go test ./engine/profile -run '^$' -bench '^BenchmarkLocalCommandAdmission$' -benchmem -benchtime=300000x -count=5`。Go 1.27.1、darwin arm64、Apple M4。基线用 V131 实际引擎的 Go overlay 加入同一个基准文件，两个测试二进制按相反顺序交错执行五次。每次向真实 Space 提交带真实版本推进的命令，核对最终版本和速度。测试只测实际准入及单个状态变化。周期性创建新的有界回执对象的时间从测量窗口中排除。

| 代码 | 采集 | 中位数 ns/op | 范围 ns/op |
| --- | --- | ---: | ---: |
| V131 | 关闭 | 239.4 | 238.8–254.9 |
| V131 | 启用 | 319.4 | 308.3–332.7 |
| V132 | 关闭 | 253.9 | 238.1–315.7 |
| V132 | 启用 | 445.1 | 442.5–455.8 |

各组每次均为 310 B 和一次分配。统计中位数与独立排序复核一致。开启采集包括两次命令日志发布，测量范围不包含 Studio 或跨进程持久化。

## V134 分级观察者与 AOI

本机 Apple M4、darwin arm64、Go 1.27.1。每档从同一固定种子生成实际世界，Runtime AOI 游标使用真实实体的初始位置与固定圆形区域，依次读取真实兴趣区变化。两个外部视口消费者通过 Management 或 Studio 与 Runtime 游标同时工作。各负载模式的测量阶段为 1800 ms，观测间隔 250 ms。真实 Cursor 帧逐项核对实体、版本、圆形区域及变化类型，并由 Runtime 诊断确认所有游标释放。

| 世界实体 | 活跃移动 | 视口实体 | 游标数 | 半径 | 每阶段 AOI 读取 | 分页请求 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 100 | 100 | 1 | 8 | 8 | 16 |
| 10,000 | 1,000 | 1,000 | 8 | 24 | 64 | 32 |
| 100,000 | 10,000 | 10,000 | 32 | 64 | 256 | 320 |

JSON 与独立 CSV 执行复核游标规模和读取数。分页数也按每完整视口的页数乘以实际视口样本核对。100,000 实体的 Runtime Only 实测 2,453 次进入、2,148 次更新及 6 次离开；进入含初始基线。前两档有五个阶段。十万实体世界的一万可见视口使用了 Management 分页并报告 WebSocket 当前上限，其四个阶段继续提供真实 AOI 样本。本轮为宿主机仍有其他任务时的功能及规模验证，保持此前性能预算。

```sh
go run ./cmd/wfctl benchmark run -entities 1000 -visible 100 -movers 100 -observers 1 -aoi-radius 8 -consumers 2 -duration-ms 1800 -interval-ms 250 -seed 1 -studio-stream
go run ./cmd/wfctl benchmark run -entities 10000 -visible 1000 -movers 1000 -observers 8 -aoi-radius 24 -consumers 2 -duration-ms 1800 -interval-ms 250 -seed 1 -studio-stream
go run ./cmd/wfctl benchmark run -entities 100000 -visible 10000 -movers 10000 -observers 32 -aoi-radius 64 -consumers 2 -duration-ms 1800 -interval-ms 250 -seed 1 -studio-stream
```

## V137 进程内调度与执行

2026-12-04，Apple M4、darwin arm64、Go 1.27.1。使用真实进程内 Profile 与 Space。每次迭代先准入并排入一个定时器，再推进一固定 Tick 实际执行，收据与状态检查保持启用。运行 `GOMAXPROCS=2 go test ./engine/profile -run '^$' -bench '^BenchmarkLocalScheduleAndFire$' -benchmem -benchtime=20000x -count=5`。基线在 V136 树以 `go test -overlay` 挂载同一基准文件。

| 工作树 | 采集 | 中位数 ns/op | 范围 ns/op | B/op | allocs/op |
| --- | --- | --- | --- | --- | --- |
| V136 | 关闭 | 662.5 | 464.4–1,067 | 448 | 5 |
| V137 | 关闭 | 514.8 | 491.0–1,075 | 464 | 5 |
| V136 | 启用 | 606.0 | 592.7–615.1 | 456 | 6 |
| V137 | 启用 | 803.6 | 774.7–1,018 | 480 | 7 |

启用后增加事件和定时器标识成本。关闭时保持分配次数，事件队列项携带额外字段。短时同机样本存在波动，关闭组区间重叠。只适用于这条进程内单定时器路径。原始结果为 `/private/tmp/worldfabric-platform-timer-chain-{baseline,after}.log`。

## V140 进程内 Management 宽视口

2026-12-04，Apple M4、darwin arm64、Go 1.27.1。在进程内世界放入 100,000 个真实实体，使用独立的 HTTP 请求执行并校验视口。常规千实体视口的对照沿用原有入口。宽视口各请求采集同一个 Tick，多段均来自同一个投影。每组四轮，每轮 25 次，命令见 [V140](verification-evidence.md#v140-单次采样的-management-宽视口)。

| 接口 | 可见实体 | 中位数 ns/op | 范围 ns/op | 中位数 B/op |
| --- | ---: | ---: | ---: | ---: |
| Management 扩展视口 | 1,000 | 1,625,754.5 | 1,553,113–1,647,002 | 1,437,220.5 |
| Management 宽视口 | 1,000 | 1,553,227 | 1,542,623–1,564,007 | 1,194,840 |
| Management 宽视口 | 10,000 | 14,815,807.5 | 14,626,155–15,191,118 | 9,527,019.5 |

分配字节数为 Go 基准的分配统计。该数据包含同宿主 HTTP 编解码，不代表浏览器开销或整轮 Runtime Tick 的性能损失。数据按中位数函数和独立排序核对，未调整既有性能阈值。

## V141 十万世界中的万实体浏览器视口

使用相同十万实体种子和真实活跃视口，在 Apple M4 macOS arm64 上执行 Chromium 159.0.8154.6，Playwright 使用 SwiftShader。每轮绘制均观察到 10,000 个实际可见实体。首轮使用逐实体几何描边，实际 CPU 绘制提交 P95 为 529.1 ms。复用同尺寸描边纹理及 Sprite 池后，三轮的 CPU 绘制提交 P95 为 8.7、7.8、8.2 ms，中位数 8.2 ms。默认图层与实际实体范围保持相同。

| 复用描边后的指标 | 三轮结果 |
| --- | --- |
| 帧请求回调 / 秒 | 59.09–59.39 |
| 地图实际绘制提交 / 秒 | 5.99–6.20 |
| 五秒观测窗内的有效移动 Delta | 每轮 20 |
| 视口初始应用负载字节 | 2,272,861–2,272,987 |
| 观测窗 WebSocket 应用负载 / 秒 | 9,120,848–9,137,582 B/s |
| 观测窗结束时 CDP JavaScript 堆 | 104,320,004–106,862,112 B |

指标从原始 JSON 复算，并按中位数函数和独立排序核对。帧请求回调与地图绘制提交是独立指标。WebSocket 字节按实际应用负载，未包含 TCP/TLS。CPU 提交时间不包含 GPU 完成或合成器实际呈帧。实验为单消费者、宽视口短时实测，保留大视口传输及资源稳定性后续范围。复现命令及版本在 [V141](verification-evidence.md#v141-chromium-宽视口和权威环复用)。

## V142 双消费者宽视口对照

真实 100,000 世界、10,000 活跃且可见实体、32 个 Runtime AOI 观察者，每个阶段 2 秒。分别以 JSON 和 CSV 执行同一官方 CLI。两轮都用了 320 个真实 HTTP 分页覆盖 16 个完整样本，每个样本 20 页；WebSocket 有两个初始快照和 14 个有效 Delta，应用负载分别为 18,120,017 和 18,140,634 B/s。各阶段在两轮均执行 39 次逻辑 Tick。此对照使用短时共享主机，保留每次实测波动。

| 阶段 | JSON Tick P95（ms） | CSV Tick P95（ms） |
| --- | ---: | ---: |
| Runtime only | 4.907 | 5.962 |
| Management idle | 8.375 | 6.189 |
| Management live | 7.545 | 6.717 |
| Studio idle | 6.363 | 8.901 |
| Studio WebSocket，双宽视口 | 6.476 | 5.573 |

两个并发消费者均经过独立 WebSocket；依次读取同源 Management 中的原子宽视口。总应用负载包含初始快照，不包含网络层和浏览器 GPU。先前条带布局仍保留大视口 Management 分页，密集布局另有针对性的宽视口测量。持久 Mesh 的宽视口、多浏览器并行绘制及端到端长时预算仍待验证。 [复现](verification-evidence.md#v142-load-lab-双万实体消费者)

## V143 同负载的移动 Delta 负载对照

复用 V141 的种子、十万世界、一万实际可见和移动实体、绘制图层以及 Chromium 观测窗。在首个完整 Snapshot 后，只更新位置和相关版本的记录使用紧凑编码。三轮的移动 Delta 数分别为 21、20、20，每帧确认为 10,000 条位置更新。

| 指标 | V141 普通宽视口，三轮中位数 | V143 紧凑宽视口，三轮中位数 |
| --- | ---: | ---: |
| WebSocket 应用负载（B/s） | 9,127,592 | 4,259,377 |
| CPU 绘制提交 P95（ms） | 8.2 | 8.8 |
| 窗口结束时 CDP JS 堆（B） | 106,755,716 | 71,035,984 |

应用负载中位数降低 53.34%。根据实际样本字节数与观测时长复算，并按独立排序和中位数函数核对。五秒窗与峰值、长期堆不能互换；第二轮紧凑编码的 CPU 绘制提交 P95 为 12.3 ms。未测网络协议头、TLS、GPU 时间或 Compositor FPS。 [V143](verification-evidence.md#v143-宽视口紧凑移动-delta)

## V145 持久 Worker 采集成本

固定真实 MMO 工作负载为 1,000 实体、16 移动实体、4 个 AOI 观察者、每 750 ms 一轮及两个 Worker。每组两轮，并保持空闲 Management 监听、实际存储、诊断采样和命令负载相同。原生事件与 Trace 由共用的有界保留机制处理，负载窗内没有外层事件或 Trace 消费者。

| 原生采集 | 两轮输入请求 P95（ms） | 两轮 Worker Go 用户 CPU 合计（秒） | Worker 成功 Tick（Hz） |
| --- | ---: | ---: | ---: |
| 关闭 | 32.214、39.896 | 3.434、4.090 | 19.629–20.002 |
| 事件 | 28.286、39.636 | 2.862、4.161 | 19.853–19.941 |
| 事件与 Trace | 49.150、28.788 | 4.340、2.660 | 19.794–20.098 |

每轮 192 条实际输入，按操作记录和轮次乘积核对。各 Worker 成功 Tick 率从覆盖时长和成功次数独立复算，采样覆盖率不低于 95%。当前短样本波动重叠，不能据此给出稳定的百分比开销。继续保留 250 ms 调度的失败样本，且本结果不包含网络订阅、远程 Trace 导出和高密度长时观测。 [复现](verification-evidence.md#v145-原生事件和-trace-同负载对照)

## V146 浏览器录制成本

种子世界 10,000 实体，活跃视口保持 1,000 个移动实体。每组三次独立 Chromium 测量都使用同一 Replay 工作空间和三秒观测窗，两组每次都接收 12 条真实移动 Delta。仅在录制开启组实际生成归档。

| 指标 | 停止录制，中位数 | 活跃录制，中位数 |
| --- | ---: | ---: |
| 主线程任务时间（ms） | 150.326 | 156.914 |
| 观测周期收到的浏览器帧请求回调（Hz） | 58.641 | 60.271 |
| 周期结束时 CDP JS 堆（B） | 22,186,216 | 17,716,548 |

用排序和中位数函数核对，按实际帧数与时长独立复算。导出的三份活跃录制为 3,506,335–3,516,530 B。浏览器 JS 堆受 GC 时序影响，单样本无法证明录制减少内存。另一次五秒窗口中，录制在 4,073 ms 停在已验证的归档边界，输出 4,869,092 B。上述是浏览器端录制与短时上下文的成本；未单独测量额外指标采样对多节点 Runtime、远程 Trace 或长期存储的影响。 [复现](verification-evidence.md#v146-千可见实体录制对照)

## V153 持久 Mesh 宽视口和 TCP 应用负载

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、etcd 3.7.1。沿用 V84 的 32 个移动实体、8 个实际 AOI 观察者、派发并行度 4、12 轮、500 ms 时隙及种子 42。下列命令运行双 Worker 的 10,000 实体紧凑宽视口。

```sh
python3 tools/capacity.py --output /tmp/wf-wide-10k --workers 2 --scenarios mmo \
  --entities 10000 --observers 8 --movers 32 --samples 12 --round-interval 500ms \
  --tick-hz 20 --tick-sample-ms 250 --process-sample-ms 1000 --seed 42 \
  --revisioned-work-index --durable-sticky-ownership --mmo-setup-spawn-batch \
  --replica-spatial-index --parallelism 4 --studio-observation studio-live \
  --studio-viewport wide-motion --studio-viewport-fraction 0.5 --studio-consumers 2
```

完整 Delta 模式将 `--studio-viewport` 改为 `wide`。无活跃观察的模式使用 `runtime-only`、`management-idle` 或 `studio-idle`，省略 `--studio-viewport`。十万实体使用 `--workers 2` 或 `--workers 4`、`--entities 100000 --studio-viewport-fraction 0.31 --studio-center-entity 1`，保持其他条件。

| 世界实体 | Worker | 连接 | 每连接峰值实体 | 每连接变化 Delta | Bot 超时轮次 | 输入轮次 P95 |
| ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 10,000 | 2 | Runtime Only | — | — | 4/12 | 645.199 ms |
| 10,000 | 2 | Management Idle | — | — | 7/12 | 663.974 ms |
| 10,000 | 2 | Studio Idle | — | — | 1/12 | 551.155 ms |
| 10,000 | 2 | 双完整宽视口 | 2,431 | 22 | 0/12 | 258.746 ms |
| 10,000 | 2 | 双紧凑宽视口 | 2,431 | 23 | 0/12 | 429.823 ms |
| 100,000 | 2 | Runtime Only | — | — | 12/12 | 7,052.854 ms |
| 100,000 | 2 | 双紧凑宽视口 | 9,577 | 70 | 12/12 | 8,576.148 ms |
| 100,000 | 4 | Runtime Only | — | — | 12/12 | 3,801.197 ms |
| 100,000 | 4 | 双紧凑宽视口 | 9,577 | 59 | 12/12 | 4,548.826 ms |

所有模式均检查实际 384 个输入，对照记录原固定时隙失败。`studio-stream.json` 以实际连接窗口报告每客户端快照、Delta、样本时延、应用字节及 socket 读写字节。两个万实体紧凑连接分别收到 479,187 和 479,200 个应用字节，TCP 接收分别为 479,513 和 479,526 B。十万实体的双 Worker 连接各应用接收约 1.93 MB，应用采样延迟 P95 为 40.307 和 40.206 ms。四 Worker 分别为 46.738 和 47.271 ms。TCP 读写包括升级及 WebSocket 帧，测量层位于 TCP 应用负载。两档负载均未验证 TLS 字节或网络包头。十万实体中的 Bot 输入和调度仍未达标。波动较大且两种编码收到帧数不同，未用这些单轮数据估算开启 Studio 的开销比例。 [V153](verification-evidence.md#v153-持久宽视口的应用与-tcp-负载)

## V156 持久双 Worker 持续资源采样

真实双持久 Worker、独立 etcd 和两个 WebSocket 消费者运行 444.194 秒。记录 426 个有效进程样本。CPU 以采样窗口内进程 CPU 累计差除以单调间隔，RSS 为进程驻留内存。

| 进程 | 首分钟 RSS 中位数 MiB | 末分钟 RSS 中位数 MiB | RSS 峰值 MiB | 平均活跃 CPU 核 |
| --- | ---: | ---: | ---: | ---: |
| Worker 0 | 36.562 | 39.219 | 39.734 | 0.137 |
| Worker 1 | 37.234 | 37.797 | 38.984 | 0.121 |
| Studio | 21.961 | 20.539 | 22.203 | 0.014 |
| etcd | 103.625 | 348.688 | 362.000 | 0.279 |

用统计库与排序复算首末窗口中位数，累计差与逐段相加检查 CPU。平均活跃 CPU 核是进程用量，未建立本机到正式部署的资源阈值。etcd 持续增长，实验使用默认历史保留配置，需另外测定压缩及长期驻留。Studio 和 Worker 的长期堆保留需在同一预热条件下进一步测量。 [V156](verification-evidence.md#v156-持久双-worker-持续观察)

## V160 四 Worker 十万实体紧凑持久写入复验

使用 V153 的负载、采样环境和时隙，两组均启用三 etcd 成员与相同紧凑持久写入选项。以下命令在 `MODE=runtime-only` 时去掉 Studio 视口参数。

```sh
MODE=studio-live
python3 tools/capacity.py --output "/tmp/wf-v160-$MODE" --workers 4 --scenarios mmo \
  --entities 100000 --observers 8 --movers 32 --samples 12 --round-interval 500ms \
  --tick-hz 20 --tick-sample-ms 250 --process-sample-ms 1000 --seed 42 --timeout 540 \
  --compare-motion-pages --etcd-members 3 --durable-sticky-ownership --revisioned-work-index \
  --replica-spatial-index --mmo-setup-spawn-batch --parallelism 4 --durable-motion-ack-velocity \
  --sticky-motion-pages --sticky-motion-marker-delta --sticky-motion-base-hints \
  --sticky-motion-page-guards --sticky-motion-page-wire-v2 --sticky-motion-guard-reuse \
  --sticky-motion-tick-velocity --sticky-motion-guard-reuse-rebase --sticky-motion-guarded-route-hint \
  --studio-observation "$MODE" --studio-viewport wide-motion --studio-viewport-fraction 0.31 \
  --studio-center-entity 1 --studio-consumers 2
```

| 配置 | 完成轮次 | 超出时隙 | 输入轮次 P95 |
| --- | ---: | ---: | ---: |
| Runtime Only | 12 | 12 | 3,627.537 ms |
| 双 Studio 宽视口消费者 | 12 | 12 | 4,460.843 ms |

两组均达到实际 100,000 实体与 384 个输入尝试，原调度门槛失败并退出 1。两个 Studio 消费者分别收到 165 条 Delta，其中 61 条包含 355 项紧凑移动更新，峰值各 9,577 个可见实体，零截断。应用接收分别为 1,889,995 和 1,889,998 B。测试保留原输入门槛，后续需测定负载饱和点并复跑同规格对照。 [V160](verification-evidence.md#v160-四-worker-十万实体紧凑持久写入复验)

## V168 与 V170 十万实体已校验布局复用

2026-12-04，Apple M4、darwin arm64、Go 1.27.1、etcd 3.7.1。保留四 Worker、三投票 etcd、十万实体、32 个移动者、8 个观察者、种子 42、12 轮和 500 ms 固定时隙。在 V160 的 V2 紧凑持久写入上启用现有的已校验冷实体布局复用、稀疏投影和已确认存储路由。V168 保留派发并行度 4。V170 为两组同设并行度 8。下列参数追加到 V160 原命令，并在重复参数时按上述工况取值。

```text
--work-cache-rows 32768 --sticky-motion-marker-watch --durable-sparse-projection
--sticky-motion-large-page-guard-batch --sticky-motion-wide-pages --sticky-motion-roster-stamp
--sticky-motion-roster-watch-floor --sticky-motion-ack-roster-stamp --sticky-motion-sharded-cold-roster
--sticky-motion-scalar-cold-inventory --sticky-motion-stamped-cold-reuse --sticky-motion-stamped-scope-reuse
--sticky-motion-cold-velocity-batch --sticky-motion-cold-guard-rebase --sticky-motion-guarded-stop-batch
--sticky-motion-fuse-cold-velocity --etcd-leader-read-preference --etcd-leader-write-preference
```

| 工况 | 超出固定时隙 | 输入轮次 P95 | 观察轮次 P95 | Worker 成功 Tick/s 范围 |
| --- | ---: | ---: | ---: | ---: |
| V168 Runtime Only | 5/12 | 353.366 ms | 241.735 ms | 19.959–20.150 |
| V168 双 Studio | 0/12 | 359.149 ms | 51.521 ms | 19.974–20.148 |
| V170 Runtime Only | 0/12 | 242.841 ms | 54.744 ms | 20.015–20.027 |
| V170 双 Studio | 0/12 | 228.236 ms | 86.578 ms | 20.015–20.018 |

每组均执行 384 次真实输入。V168 的每 Worker 规范读取平均为 0.014–0.092 ms 和 0.076–0.238 ms，V160 未启用布局复用时分别为 510.996–527.451 ms 和 587.386–597.832 ms。V168 的四 Worker 分别累计复用 12,271,068 和 11,896,322 个冷实体槽位。V170 双 Studio 均达到 9,577 个可见实体，各包含 22 条实际变化 Delta、132 项紧凑移动、零截断，采样延迟 P95 分别为 33.945、36.159 ms。两组 Worker 没有失败 Tick。数值采用采样计数与前后计数器核对，单位换算用十进制和有理数复核。单轮对照包含热身、同机资源波动和分组条件，保留原始测量供后续重复，当前不从单轮估计 Studio 的开关开销比例。

## V172 八 Worker 十万实体扩档

复用 V170 的两种配置和参数，将 Worker 数改为 8，其余负载与时隙保持。两组都创建 100,000 个实体，实际完成 12 轮和 384 个输入。纯 Runtime 和双 Studio 两组都因 12 轮超出 500 ms 时隙退出 1。纯 Runtime 输入 P95 为 328.324 ms，观察 P95 为 669.463 ms。双 Studio 输入 P95 为 301.537 ms，观察 P95 为 619.570 ms。双 Studio 各收到 38 条实际变化 Delta、完整 9,577 个峰值可见实体，零截断。当前真实八 Worker 沙箱观测链能工作，整体输入加观察门槛尚未通过。当前单机四 Worker 和八 Worker 分别按实际工况记录。

## V173 双 Worker 十二分钟及测量窗口缺口

持久 Sticky Worker 两台、1000 个实体、32 个移动者、8 个观察者、种子 42、轮次间隔 2 s、Worker 20 Hz、etcd 历史窗口 180 s、双 Studio 宽视口。Runtime 完成 360 轮、11,520 次真实输入，零错过、零中断、零超时。两 Worker Tick 约 19.97 Hz，零 Tick 错误。两条 Studio 连接各收到 2048 条实际变化 Delta，均因原探针样本上限在 512.012710 s 结束，整个实验退出 1。

真实过程资源每两秒计划采样，全部五个进程各有 351 个有效观测。首末各 30 个样本取 RSS 中位数。排序中点与统计库复算一致。已用两种方式验证。

| 进程 | 首窗 RSS MiB | 末窗 RSS MiB | 全窗峰值 RSS MiB |
| --- | ---: | ---: | ---: |
| Worker 0 | 37.703 | 39.977 | 42.062 |
| Worker 1 | 39.062 | 37.812 | 41.438 |
| Studio | 21.383 | 21.297 | 22.641 |
| etcd | 103.008 | 338.578 | 342.438 |

后两次实际存储压缩完成时，逻辑已用空间为 96,714,752 B 和 99,074,048 B，线上的 RSS 仍在增长。Studio 的末窗在两条观测流均已提前关闭后取得。实验不能判定连续双观察下的长期资源表现。 [V173](verification-evidence.md#v173-双-studio-测量窗口缺口)

## V176 十二分钟真实双视口复验

V173 同规格复验，追加 `--etcd-sample-ms 5000`。修正探针按有界时限存储精确延迟样本，并核对探针结束晚于 Bot 实际终点。真实输入 11,520 次和 360 轮均完成。双视口启动延迟 26.951 ms，观测窗口持续 720.025778 s，各收到一个 Snapshot。两路分别得到 2879 和 2880 条实际变化 Delta，峰值可见实体各为 237，均未截断。Worker 成功 Tick 分别为 19.9761 和 19.9762 Hz，零失败。Bot 的原始输入汇总与轮数乘移动者数一致，探针时间与有效帧周期复算一致。已用两种方式验证。

| 进程 | 首窗 RSS MiB | 末窗 RSS MiB | 全窗峰值 RSS MiB |
| --- | ---: | ---: | ---: |
| Worker 0 | 38.125 | 41.516 | 42.156 |
| Worker 1 | 38.062 | 40.969 | 40.969 |
| Studio | 21.281 | 21.312 | 21.875 |
| etcd | 101.328 | 338.625 | 342.484 |

各进程有 352 个有效样本，另有 144 个 etcd 指标样本，零采集错误。RSS 首末各取 30 个样本，统计库中位数与人工选择排序中点一致。已用两种方式验证。后两次实际压缩完成时，etcd 的逻辑已用空间分别为 95,895,552 B 与 99,041,280 B。RSS 在该窗口仍增加，Worker 的等预热堆及更长时间下的存储驻留预算继续跟踪。 [V176](verification-evidence.md#v176-真实持久双视口完成十二分钟)

## V179 八 Worker 十万实体共享 AOI 对照

在 V172 相同实体数、Worker、三 etcd、输入数、种子与 500 ms 轮距下，两组 MMO Bot 均额外使用 `--batch-aoi --replica-supplier-snapshot --replica-supplier-snapshot-delta`。保留最初的完整供应端观测并执行后续真实增量。两组都完成 12 轮、384 次输入和每轮共享 AOI，报告各有 8 个初始供应端重置、88 帧增量、352 项变更和零回退。固定时隙两组均未通过。

| 工况 | 轮次超时 | 输入 P95 | 观察 P95 |
| --- | ---: | ---: | ---: |
| 纯 Runtime | 12/12 | 410.174 ms | 578.245 ms |
| 双 Studio | 12/12 | 311.420 ms | 613.999 ms |

两条 Studio 流各实际收到一个 Snapshot 和 32 条变化 Delta，峰值各为 9,577 个可见实体，零截断。观察窗口持续至 Bot 实际结束。输入数以实际汇总与轮数乘移动者复核，轮次与分位数以明细和汇总复核。已用两种方式验证。当前 8 Worker 的输入与观察叠加仍超预算；高频界面观测保持完整。 [V179](verification-evidence.md#v179-八-worker-十万实体共享-aoi)


## V183 分段定位

共享 AOI 模式的负载报告记录实际供应清单、供应端拉取、本地组装及最终清单校验的独立时延。优化前的八 Worker / 三成员 etcd 诊断显示供应端拉取占观察阶段主要耗时。在真实 V179 十万实体两组中，索引内单个观察者选择的 P95 均低于 0.1 ms。后续优化保留真实输入、完整帧确认、旧权威拒绝和原固定时隙。 [V183](verification-evidence.md#v183-八-worker-观察分段诊断)


## V186 供应端围栏合并

在供应端首次页的真实编码前后分别通过单次线性化读取核对拓扑和成员。现有全体供应清单确认与旧代际拒绝继续执行。八 Worker 十万实体运行中的双 Studio 时隙失败降为 3/12，纯 Runtime 仍为 12/12。首轮包含冷供应端重置和首次索引构建。报告保留实际首轮耗时、累积落后和完整视口，500 ms 门槛保持。 [V186](verification-evidence.md#v186-原子供应端页面围栏)


## V189 冷观察与已建立 AOI

相同拓扑下分别测量固定六秒的冷启动和已建立 AOI。完整预建帧仍保留真实行数、存储修订、响应字节和耗时。正式首轮使用各供应端增量，无重置。四组均未通过原 500 ms 时隙。已建立观测的双 Studio 组首轮输入阶段长于采集阶段，后续继续核对输入分派和持久写入。 [V189](verification-evidence.md#v189-八-worker-冷观察与已建立-aoi)


## V191 持久堆和驻留对照方法

沿用 V176 的双 Worker、单 etcd、双 Studio 消费者和真实固定负载。将运行窗口改为 `--duration 30m --timeout 2040`，追加 `--worker-runtime-sample-ms 5000`。保留 V176 的原时隙与输入校验。实际采样从同一起点取值，记录部署和全仓测试同机重叠。

相对负载起点，预热后选取 [600, 720) 秒和 [1680, 1800] 秒，间隔为六个 180 秒存储历史窗口。Worker 记录上一次 GC 的 live heap、映射和已释放堆、Goroutine 及 GC 周期。etcd 独立记录堆、存储压缩与逻辑占用。进程 RSS 单独比较，包含映射文件和其他非堆资源。采样前已固定比较窗口。三十分钟运行完成原 2 秒时隙，900 轮及 28,800 次输入全部通过。两个客户端各收到 7,199 条完整变化 Delta。

| 资源 | [600, 720) 秒中位数 | [1680, 1800] 秒中位数 |
| --- | ---: | ---: |
| Worker 0 存活堆 | 6.201 MiB | 6.551 MiB |
| Worker 1 存活堆 | 6.227 MiB | 6.178 MiB |
| Worker 0 RSS | 39.844 MiB | 40.781 MiB |
| Worker 1 RSS | 40.328 MiB | 40.016 MiB |
| Studio RSS | 20.719 MiB | 20.875 MiB |
| etcd 正在使用的堆 | 97.316 MiB | 112.504 MiB |
| etcd 逻辑占用 | 144.312 MiB | 163.156 MiB |
| etcd DB 文件大小 | 167.281 MiB | 185.953 MiB |
| etcd RSS | 333.781 MiB | 366.828 MiB |

等长窗口分别包含 24 次 Worker 或 etcd 指标采样和 59 次系统进程采样。两台 Worker 映射堆中位数保持 35.616 与 35.549 MiB，Goroutine 中位数为 73→73、62→61，etcd 为 63→63。etcd 两窗已完成压缩计数中位数由 3 增至 9，逻辑库和 RSS 在这段时间仍增长。输入结果用排程汇总及独立工作负载计数核对；中位数使用统计函数和实际排序位置核对。已用两种方式验证。当前数据作为持久存储和进程驻留下次复验的基线。 [V191](verification-evidence.md#v191-真实持久堆和驻留采样)

### V192 缩放密度概览

宽视口在真实 Chunk 层可用、缩放低于初始适配倍率的 75% 且绘制候选达到 2,048 时启用区块密度。绘制格根据实际 Chunk 合并至至少 12 CSS 像素，统计来自当前可见且通过图层过滤的实际实体。应用保留完整实体列表、框选和权威状态，选定实体仍保留实体标记。点击概览会放大至可绘制单实体的级别。后端采样上限以及已制定的 Runtime 和浏览器阈值保持现行值。

同一条带、一万实体视口的单轮参考 P95 为 6.8 ms，三轮候选为 2.5、2.8、3.5 ms，中位数 2.8 ms。此数据仅反映该缩放工况的主线程绘制。执行步骤和原始报告位置见 [V192](verification-evidence.md#v192-万实体缩放密度概览)。

### V195 八 Worker 的固定时隙

使用 [V179 八 Worker 配方](#v179-八-worker-十万实体共享-aoi-对照)，调整 `--parallelism 16 --duration 6s`，其他负载保持一致。分别启停 Studio。已建立 AOI 工况加 `--mmo-established-aoi`，两套独立对照均达到 500 ms 门槛。该参数将建档阶段移到已记录的预热区间。冷启动工况不使用它，纯 Runtime 通过，双 Studio 首轮超出 3.010 ms，继续使用原门槛。双 Studio 的实际传输、初始投影与任务排程保留逐组报告。 [V195](verification-evidence.md#v195-八-worker-十万实体原时隙复验)

### V197 双 Studio 冷启动对照

沿用同一八 Worker、三成员 etcd、十万实体和固定 500 ms 时隙，冷启动将 Bot 并行派发从 16 调至 32。两套纯 Runtime 与双 Studio 对照均完成输入和可见性断言。并发配置按实测场景记录，帧初始构建仍计入冷启动。16 并发的冷启动失败保持原结果。样本只用于声明所测负载下的对照和各阶段时延。 [V197](verification-evidence.md#v197-八-worker-冷启动两套原时隙对照)

### V205 Chromium 合成阶段

同 V143 的十万总实体、一万实际活跃与可见实体及 Clustered 配置，使用 CDP Tracing 的实际 Chromium 事件。每次从连续五秒的活跃宽视口接收开始，附加的 Chromium trace buffer 上限为 8 MiB，三轮均报告无数据丢失。捕获过程与真实双 Worker 和 etcd 长时采样同机。

| 观测 | 第 1 轮 | 第 2 轮 | 第 3 轮 |
| --- | ---: | ---: | ---: |
| 完整可见实体 | 10,000 | 10,000 | 10,000 |
| 移动 Delta | 21 | 21 | 20 |
| 主线程地图提交 P95（ms） | 11.5 | 16.1 | 14.9 |
| Viz DrawAndSwap P95（µs） | 288 | 267 | 286 |
| RasterTask P95（µs） | 241 | 207 | 263 |
| Skia GPU 进程 SwapBuffers P95（ms） | 24.108 | 35.179 | 52.103 |
| rAF 回调计数 | 242 | 158 | 39 |

CPU 地图提交使用独立的 Profiler 窗口，合成、光栅和 GPU 进程交换来自跟踪窗。进程跨度包含排队和等待，无法换算为硬件 GPU 工作时长。rAF 计数在同机采样中波动，保留全部数值。三次报告附逐事件耗时，P95 用排序位置和独立秩约束验证，已用两种方式验证。 [复现](verification-evidence.md#v205-chromium-合成阶段采样)


## V199 四十五分钟持久资源

按相同的 180 秒压缩周期预先固定比较窗口。样本在各自窗口内开始及完成后才纳入统计。每窗有 24 次 Worker 和 etcd 指标采样，进程分别为 59、59、59、58 次。各值为窗口中位数，单位 MiB。

| 进程资源 | [600, 720) s | [1680, 1800) s | [2400, 2520) s | [2580, 2700) s |
| --- | ---: | ---: | ---: | ---: |
| Worker 0 存活堆 | 6.334 | 6.423 | 6.560 | 6.340 |
| Worker 1 存活堆 | 6.204 | 6.199 | 6.220 | 6.282 |
| Worker 0 RSS | 39.625 | 40.531 | 40.453 | 39.836 |
| Worker 1 RSS | 38.641 | 38.984 | 39.312 | 39.062 |
| Studio RSS | 20.703 | 20.719 | 21.219 | 20.734 |
| etcd 已分配 Go 堆 | 94.292 | 96.588 | 96.420 | 95.289 |
| etcd 逻辑已用空间 | 144.523 | 163.312 | 173.648 | 175.992 |
| etcd DB 文件大小 | 167.438 | 185.984 | 196.781 | 198.453 |
| etcd RSS | 333.547 | 360.719 | 382.203 | 383.125 |

etcd 完成压缩的中位数 3→9→13→14，堆的窗口中位数趋近，而持久数据和进程 RSS 在整个窗口继续增长。有独立的持久回执保留契约，旧业务回执保留至命名空间结束。本次未直接量化回执对增长的贡献，当前数据不足以宣告存储稳态或放宽门槛。两个 Worker 的 Goroutine 中位数分别为 73→73 和 62→64，etcd 为 62→62。见 [V199](verification-evidence.md#v199-持久双-worker-四十五分钟) 与 [持久回执保留契约](../architecture/persistence-recovery.md)。

V213 的配对实验确认真实回执按成功的唯一输入留存。原始逻辑键值在四分钟占 2,088,849 B，八分钟占 4,179,679 B。规范实体数量恒为 1,000 个。八分钟的实际 etcd 压缩删除历史版本，但全部业务回执仍在当前修订中。 V199 的 RSS 增量包含其他进程资源及可能的文件映射，当前有直接证据的是业务键值增长。 [V213](verification-evidence.md#v213-持久回执和压缩历史对照)

## V218 持久后端文件映射

从实际负载起点计算固定窗口。只统计在各自窗口内开始并结束的有效样本，值为中位数，单位 MiB。页数按实测系统页大小 16,384 B 换算，并与进程映射地址跨度核对。

| 指标 | [60,120) s | [420,480) s | [600,660) s |
| --- | ---: | ---: | ---: |
| etcd 文件映射驻留 | 36.719 | 145.453 | 158.094 |
| etcd 文件映射脏页 | 0 | 0 | 0 |
| etcd 数据库文件大小 | 36.734 | 145.531 | 158.172 |
| etcd 逻辑已用空间 | 36.734 | 121.219 | 120.211 |
| etcd 已分配 Go 堆 | 59.234 | 89.334 | 79.109 |
| etcd RSS | 174.477 | 305.156 | 306.789 |
| Worker 0 RSS | 39.344 | 40.672 | 36.945 |
| Worker 1 RSS | 40.062 | 40.297 | 36.195 |
| Studio RSS | 20.984 | 20.500 | 20.016 |

文件采样依次取得 5、6、5 个样本。期间数据库映射驻留增长，后两窗的 Go 堆和逻辑已用空间回落。进程 RSS 还包含其他映射和分配。试验中两个 Studio 流中断，无法证明整个窗口稳定。长期门槛维持原值。[V218](verification-evidence.md#v218-真实-etcd-文件映射)

## V222 四 Worker 逐层隔离

两组各运行相同的负载，顺序互逆。每组独立启动持久 Runtime。Management 对照只更换监听、查询或 Studio 连接行为。事件和 Trace 留存为关闭状态。下表的输入及 AOI 耗时是 Bot 的端到端 P95，单位 ms。

| 组别 | 运行状态 | 输入 P95 | AOI P95 | 超时隙轮数 |
| --- | --- | ---: | ---: | ---: |
| A | Runtime | 81.81 | 77.30 | 0 |
| A | 空闲 Management | 113.08 | 103.18 | 0 |
| A | 独立宽视口轮询 | 95.16 | 106.41 | 0 |
| A | Studio WebSocket | 169.75 | 225.42 | 3 |
| B | Studio WebSocket | 120.01 | 104.33 | 0 |
| B | 独立宽视口轮询 | 102.76 | 93.97 | 0 |
| B | 空闲 Management | 67.57 | 91.29 | 0 |
| B | Runtime | 100.06 | 78.88 | 0 |

直接轮询每组完成 80 轮，峰值 2,431 个完整实体。A 与 B 每轮查询端到端 P95 分别为 32.620 与 39.529 ms，应用 NDJSON 响应总量分别为 37,079,835 与 37,079,852 B。Studio 观察客户端接收快照及增量，A 与 B 的 WebSocket 应用数据分别为 569,315 与 566,854 B。Socket 读数为 569,869 与 567,404 B，发送均为 370 B。数据粒度随协议而变。Studio 进程的窗口内一核等价 CPU 分别为 5.078% 与 4.402%，RSS 峰值分别为 22.406 与 22.750 MiB。两组观察均无截断。第一组 Studio 时隙预算失败，继续跟踪。[V222](verification-evidence.md#v222-持久-management-与-studio-分层)

## V226 宽视口 Production mTLS 的实际字节

同一万实体真实持久 World 和四 Worker，按正反顺序运行普通连接和 Production mTLS。每臂 40 轮，实际输入和 AOI 全部成功，固定 500 ms 时隙无超期。峰值均为 2,431 个完整实体。读写计数位于客户端 TCP 连接，分别包含 WebSocket 升级和帧开销。mTLS 另含证书握手和 TLS 记录。以下延迟单位为 ms。

| 组别 | 变化 Delta | 应用接收 B | TCP 接收 B | TCP 发送 B | 接收超出应用 B | Connect 和 Upgrade | 样本延迟 P95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A 普通 | 80 | 569,392 | 569,946 | 370 | 554 | 0.429 | 12.068 |
| A mTLS | 79 | 568,058 | 572,067 | 1,345 | 4,009 | 1.450 | 7.687 |
| B mTLS | 79 | 568,049 | 572,060 | 1,348 | 4,011 | 2.399 | 10.535 |
| B 普通 | 80 | 569,374 | 569,928 | 370 | 554 | 1.053 | 6.610 |

普通连接相对应用的接收差额约 0.0973%，mTLS 为 0.7057% 和 0.7061%。计数包含首次连接，不能直接外推长期握手频率或 WAN 时延。报告保留原始字节并分别核对应用与 TCP 读写。各值来自本机进程间连接，链路层报头和 TCP 重传未采集。事件与 Trace 留存均关闭并由独立 Management 核对。这次四臂按原时隙完成，V222 中的超期也保留。[V226](verification-evidence.md#v226-生产-mtls-真实宽视口)

## V229 Chromium 实际 Metal 与内存

以下为同主机两组反向顺序的末次对照。每臂 100,000 个 Runtime 实体，其中 10,000 个可见实体、每条变化 Delta 具备 10,000 个真实移动更新。四臂分别见到 21 条变化 Delta。Chromium 的回调窗口与 Studio Profiler 的 CPU 绘制窗口分开采集。交换耗时为 Chromium GPU 进程实际记录的合成阶段。驻留列按 Chromium CDP 列出的实际 PID 从系统读取观察末值，单位 MiB。

| 组别 | 浏览器回调/s | 地图 CPU 提交 P95 ms | 合成 DrawAndSwap P95 μs | GPU 进程 SwapBuffers P95 μs | 渲染进程 RSS | GPU 进程 RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A SwiftShader | 59.095 | 15.50 | 197 | 14,854 | 305.859 | 361.656 |
| A Metal | 59.972 | 9.40 | 127 | 226 | 324.422 | 97.844 |
| B Metal | 60.118 | 14.30 | 114 | 273 | 290.328 | 82.938 |
| B SwiftShader | 47.578 | 12.60 | 228 | 24,261 | 318.531 | 355.922 |

CDP 的实际 WebGL 设备和 Studio Canvas 共同报告 Apple M4 Metal。独立合成记录和系统进程 RSS 属于不同测量层。GPU 进程 RSS 可能含共享页。合成阶段计时无法代表 GPU 命令逐批完成时间或外接显示器刷新。保留同机测试的波动和四组原始证据。[V229](verification-evidence.md#v229-真实-metal-渲染与进程驻留)

## V231 四 Worker 实际资源与网络

V226 中相同的实际宽视口 mTLS 负载，增加独立的每 Worker 运行时读数。使用工作量窗口内累计 CPU 时间差除以单调取样间隔，以单核为 100%。RSS 是该窗口内同一个 PID 的取样峰值。Go 活堆取正式 Management 序列的中位数。服务连接是 Worker 主监听器接受的连接，统计这类连接的实际写入与读取；副本列是实际已发送应用负载的独立计数。已用两种方式验证。

| Worker | CPU 单核 % | RSS 峰值 MiB | Go 活堆中位数 MiB | 服务连接接收 B/s | 服务连接发送 B/s | 副本负载发送 B/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| node-0 | 16.902 | 51.500 | 10.674 | 16,581.436 | 15,099.318 | 0.000 |
| node-1 | 15.775 | 45.578 | 8.940 | 14,899.963 | 9,537.593 | 3,838.636 |
| node-2 | 15.980 | 46.312 | 9.473 | 15,963.464 | 10,123.233 | 3,930.269 |
| node-3 | 16.032 | 45.953 | 9.936 | 14,906.341 | 8,148.911 | 2,445.958 |

管理监听器和 Worker 主动连接存储的流量，以及链路层报头与重传均在此测量之外。副本应用负载可位于服务发送之中，两者不可相加。零值为连续有效样本中的实测增量。发生重置时保留缺失状态。[V231](verification-evidence.md#v231-四-worker-网络与进程实测)

## V239 可选百万实体本机对照

手动 CLI 明确选择百万实体，使用单进程真实 World，配置 100 个移动实体、两个 Runtime AOI、一个 Studio 连接和最多 100 个可见实体。每个阶段重新建立同种子的实际 World。以下是 Apple M4 本机相同配置的两轮结果，伴随单独的全仓回归。内存列为整个独立 wfctl 进程的最大 RSS。已用两种方式验证。

| 试验 | 完整五阶段墙钟时间 s | 最大 RSS MiB | Runtime Tick P95 ms | 实际 Studio 观察阶段 Tick P95 ms |
| --- | ---: | ---: | ---: | ---: |
| 首轮 | 11.60 | 842.344 | 0.154 | 0.219 |
| 复跑 | 11.69 | 984.641 | 0.605 | 0.493 |

正式视口校验的完整 Snapshot 包含 100 个实体，总量字段为 1,000,000，后续只应用该视口内的 Delta。数据规模表示生成的 Runtime 实体。短时实验的配置与驻留属于此处的隔离本机采样，真实在线连接、持久 Mesh、浏览器 GPU 和长期容量分别验收。普通 CI 和浏览器 Load Lab 沿用各自资源限额。[V239](verification-evidence.md#v239-百万实体与真实-studio-视口)

## V232 持久只读对照的资源曲线

采用预先设定的相对开始时间窗口 [600,720)、[1320,1440)、[1860,1980) 秒，每个窗口只收录首尾时间皆在窗口内的样本。表格是窗口中位数。其中前四列为进程 RSS。单位为 MiB 的各指标使用原始字节计算。已用两种方式验证。

| 窗口 s | Studio RSS | Worker 0 RSS | Worker 1 RSS | etcd RSS | etcd Go 堆 | etcd 数据库文件大小 | etcd 有效占用 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 600–720 | 20.641 | 33.578 | 32.078 | 56.469 | 13.797 | 1.188 | 0.891 |
| 1320–1440 | 20.891 | 33.828 | 32.406 | 56.969 | 14.669 | 1.188 | 0.891 |
| 1860–1980 | 18.781 | 32.328 | 31.273 | 58.023 | 13.357 | 1.188 | 0.891 |

三个窗口中 etcd 的累计 KV Put 均为 2,100。等长窗口内进程采样数依次为 59、59、58，etcd 采样均为 24。三个 `ps` 超时发生在分析窗口之外，完整资源报告保留部分采集状态。两条 Studio 流和所有固定时隙均通过。只读观察下数据库物理大小和有效占用保持原有读数。持续写入的回执大小与文件驻留另见 [V213](verification-evidence.md#v213-持久回执和压缩历史对照)、[V218](verification-evidence.md#v218-真实-etcd-文件映射)。[V232 复现与原始记录](verification-evidence.md#v232-持久双-worker-只读稳态)

## V261 原负载的存储映射复验

沿用 V218 的固定输入和采样预算。下列完整窗口只收录在各自区间内开始并完成的记录。单位为 MiB，数值为各窗口中位数。采集完整，两个观察流连续。

| 指标 | [60,120) s | [420,480) s | [600,660) s |
| --- | ---: | ---: | ---: |
| etcd 文件映射驻留 | 36.672 | 147.531 | 156.281 |
| etcd 数据库文件大小 | 36.719 | 147.625 | 156.281 |
| etcd 有效占用 | 36.719 | 121.055 | 122.547 |
| etcd 已分配 Go 堆 | 61.977 | 74.410 | 85.576 |
| etcd RSS | 177.188 | 296.438 | 314.219 |
| Studio RSS | 20.188 | 20.312 | 20.281 |
| Worker 0 RSS | 40.188 | 40.531 | 41.703 |
| Worker 1 RSS | 39.703 | 39.438 | 41.297 |

各窗口有 27 次进程 RSS 采样，映射依次有 5、5、6 次，etcd 状态 11、10、11 次。文件映射驻留随 实际数据库文件增长，Studio 的进程驻留同期在所列范围。短窗仍无法证明存储持续写入后的稳态上限。保留 V199 的 45 分钟写入对照、V232 的只读对照和 V257 的数据库配额行为。沿已宣布的预算判断各负载，保留 V218 的中断。 [V261 复现](verification-evidence.md#v261-双-worker-持续写入和映射复验)


## V322 Go 半小时释放检查

基于真实进程内 World、Management 和 Studio WebSocket 在 Go Race 下运行。预先固定的三个相对时间窗口都包含 25 个释放样本。堆中位数分别由库和独立有序选择计算。已用两种方式验证。

| 相对时间窗口 s | GC 后堆分配中位数 B | Goroutine 中位数 | 开放流中位数 |
| --- | ---: | ---: | ---: |
| 300 至 600 | 1,371,656 | 5 | 0 |
| 900 至 1200 | 1,427,504 | 5 | 0 |
| 1500 至 1800 | 1,509,944 | 5 | 0 |

最后检查的模拟 Tick 为 35,891，报告 286,718 个已覆盖原生事件，并通过真实缺口和重新同步断言。Go 堆在上述窗口上升，进程内资源结论限于测试持续时间和隔离负载。持久数据库文件与 Chromium 的资源证据另按实际运行模式记录。 [实际日志与范围](verification-evidence.md#v322-真实-observation-半小时竞态测试)


## V331 Chromium 半小时释放与堆采样

Chromium 在同一标签页对真实 Sandbox 执行世界重建、WebSocket 重连、移动、录像验证和卸载。553 个释放检查点中每次均合法关闭连接及 Canvas。最后检查在 1,802,645 ms，录像限额试验保存 240 帧。时间段在执行前固定。中位数由独立排序和统计库复核，轮数由 Playwright 与原始样本交叉核对。已用两种方式验证。

| 相对时间窗口 s | 实际释放样本 | GC 后 JS 堆中位数 B | DOM 节点中位数 | JS 事件监听中位数 |
| --- | ---: | ---: | ---: | ---: |
| 300 至 600 | 98 | 11,991,406 | 119 | 161 |
| 900 至 1200 | 122 | 13,896,624 | 119 | 161 |
| 1500 至 1800 | 85 | 15,510,340 | 118 | 161 |

上述窗口表明释放检查通过，JS 堆仅读数仍在增长。该轮发现并保留后续修复前的实际增长。修复后及独立归因见 V371。浏览器 JS 堆、系统驻留和 GPU 资源各使用独立测量入口。[V331 复现与原始采样](verification-evidence.md#v331-chromium-半小时实际生命周期)


## V351 地图标签缓存对照

使用同机真实 Sandbox，按相同相对时间采集 Chrome GC 后堆快照。根保留链定位到 Pixi 公共 `CanvasTextMetrics` 的内部有界 LRU。原来每个新建地图重复分配等价的文字样式，样式身份参与缓存键。现在地图标签按固定色板复用样式，地图关闭仍正常解除监听及销毁视图。相同世界重新渲染时，EAST 与 WEST 各保持相同缓存键。真实页面耗时、浏览器 JIT 与 DevTools 网络诊断记录单独计量。 [成对实验及原始范围](verification-evidence.md#v351-地图标签堆保留链)


## V370 WebGL Shader 资源回收

移除采集工具网络缓存后，原环境仍在同一进程反复开关地图时保留重复 GLSL 键和后缓冲着色器绑定。对 Pixi 8.23.0 的两处补丁复用稳定的内置信息，并释放后缓冲 Shader。复验同轮次 GC 后堆增量减小。短时配对报告记录容器释放及真实行为，独立保留 30 分钟浏览器、Go 及持久后端验收的判定范围。扩展 CI 生成结构化 着色器键及纹理监听检查结果。 [V370](verification-evidence.md#v370-webgl-着色器与纹理监听器保留)


## V371 修正后正式半小时

实际 Chromium 个体、默认 JavaScript 执行、真实 MMO Runtime。451 轮的连接、地图和录制释放均达到实验判定，窗口同修复前。Playwright、原始报告和堆对象引用交叉核对。已用两种方式验证。

| 时间窗口 s | 样本 | 后 GC JS 堆中位数 B | DOM 节点中位数 | JS 事件监听中位数 |
| --- | ---: | ---: | ---: | ---: |
| 300 至 600 | 58 | 10,786,660 | 124 | 161 |
| 900 至 1200 | 87 | 11,163,392 | 124 | 161 |
| 1500 至 1800 | 97 | 11,354,016 | 124 | 161 |

两份堆解析中各类选定的着色器键、地图标签键和 PIXI 白纹理变更监听器均各为一。Chromium 的 DevTools 网络历史、控制台原生对象和 V8 代码保留单独计量。保留默认浏览器堆的增长读数及诊断对照，结论限定于已执行的单标签页、持续时间及测试设备。真实 etcd 写入的物理文件占用和较长观察结果见 V199、V232、V261，适用的持久写入限额保持。 [V371](verification-evidence.md#v371-正式-chromium-半小时资源验收) · [V386](verification-evidence.md#v386-chromium-引擎保留诊断)


## V405 四 Worker 原时隙复验

仍用 V222 的固定负载和 500 ms 时隙，先让本机全仓竞态结束，再依相反顺序各运行四臂。端到端输入和 AOI 耗时单位 ms。八个阶段各完成 40 轮、1280 次实际移动命令及 320 次 AOI 查询，既定预算全部满足。原始阶段退出、应用计数和报告校验交叉核对，已用两种方式验证。

| 组别 | 阶段 | 输入 P95 | AOI P95 | 超时隙轮数 |
| --- | --- | ---: | ---: | ---: |
| A | runtime-only | 92.25 | 87.65 | 0 |
| A | management-idle | 21.29 | 16.03 | 0 |
| A | management-active | 20.24 | 17.41 | 0 |
| A | studio-live | 34.54 | 27.13 | 0 |
| B | studio-live | 54.96 | 31.78 | 0 |
| B | management-active | 20.33 | 22.38 | 0 |
| B | management-idle | 19.97 | 16.09 | 0 |
| B | runtime-only | 56.28 | 22.42 | 0 |

独立 Management 主动轮询的 P95 为 13.115 与 9.999 ms。两个 Studio 实验的 WebSocket 应用数据为 569378 和 568043 B。采样区间内 Studio 的单核等价 CPU 分别为 2.509% 和 2.404%。响应时延的正反顺序有实测波动，使用固定轮次、实际吞吐及原实验阈值作复验判断。V222 的并行干扰样本与失败仍保留。 [运行方法与实际报告](verification-evidence.md#v405-四-worker-原预算复验)
