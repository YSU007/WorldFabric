# 性能基线与预算

冻结基点为 `7641c56a1504be6f00226e99f5b2476d0e1605cb`。测试环境为 Apple M4、32 GiB RAM、Darwin 25.5.0 arm64、Go 1.27.1。基准使用 4 个逻辑执行线程，每组运行 3 次，每次指定 300 ms。表中为独立运行的中位数及范围。

| 修改前场景 | 中位数 | 范围 |
|---|---:|---:|
| 单实体移动 | 36.67 ns/op | 36.64–36.88 ns/op |
| 1,024 实体，稳定 AOI | 25,998 ns/op | 25,844–26,124 ns/op |
| 1,024 实体移动 Tick | 110,226 ns/op | 109,441–110,458 ns/op |
| 100,000 实体世界，10,000 实体宽视口 HTTP | 13,741,025 ns/op | 13,568,454–14,336,929 ns/op |

## 聚合配置对照

同一工作区、同一移动负载，分别配置 `SpatialTileDepth: 0` 和 `SpatialTileDepth: 6`。

| 配置 | 三次 Tick ns/op | 分配 |
|---|---|---|
| 停用聚合 | 110,097 / 112,506 / 108,318 | 17 allocs/op |
| 启用聚合 | 137,700 / 138,088 / 139,137 | 17 allocs/op |

中位数差异为 27,991 ns/op，增幅约 25.42%。这是 1,024 个实体每 Tick 移动的微基准，没有聚合客户端。初版逐次计算分割边界，同一基准观察到 167,825 ns/op 的启用中位数。当前实现预计算两个坐标轴的一维分割边界，并使用整数瓦片键。百万实体集成验证运行约一秒，覆盖建世界、生成数据、全覆盖参考及 HTTP 断言。它不能用于推导 Tick、查询延时或浏览器端的吞吐分位数。

## 当前资源预算

每个请求最多 256 个瓦片。启用的 Space 深度上限为 10，只为占用瓦片保存计数。保护部署复用 Management 的请求时限、并发槽位、身份和请求速率约束。每次快照只读取请求瓦片的计数。跨叶更新成本与分叉路径相关。

尚未制定适用于生产部署的 Tick 回归阈值。需以实际世界分布、活跃移动比、观察消费者及地图层级的对照数据确定。浏览器、多人协作、长时和 Mesh 采样预算仍待测量。

完整命令见 [验证证据](verification-evidence.md)。

## 同一瓦片窗口的响应体及本机延迟

在目标仓库使用 256 个第 4 层瓦片覆盖同一个 1,000,000 × 250,000 世界单位 Space。每组 64 次连续 loopback HTTP 请求，延迟包含 HTTP 和读取完整响应体，不包含实体初始化。实际数量由独立参考逐瓦片核对。

| 世界实体数 | 响应体字节范围 | P50 | P95 | P99 |
|---:|---:|---:|---:|---:|
| 100,000 | 35,381–35,382 | 330.959 µs | 936.208 µs | 3.010125 ms |
| 1,000,000 | 35,638–35,640 | 313.083 µs | 539.083 µs | 1.5845 ms |

同层级覆盖增加十倍实体时，响应仍为 256 个瓦片。上表是单次实验的样本分布，主机同期运行其他验证。延迟差异没有经过隔离重复测量，不能作为性能改善依据。真实流量、长时查询与浏览器资源预算继续跟踪。

## Mesh Worker 聚合改动前的投影发布基线

2026-12-07，Apple M4、Darwin arm64、Go 1.27.1。本条仅测已有 Worker 发布路径，输入为隔离构造的权威投影记录。每个用例固定执行 32 次并重复三轮，CPU 参数固定为 1。计时之外验证实体总数、末尾实体和发布序列。退出状态为 0。

```bash
go test -run '^$' -bench '^BenchmarkInstallFreshProjection$' -benchtime=32x -count=3 -cpu=1 -benchmem ./internal/meshnode
```

| 初始实体 | 路径 | 三轮 ns/op | 中位 ns/op | B/op | allocations/op |
|---:|---|---|---:|---:|---:|
| 1,375 | full | 619,927 / 529,195 / 519,798 | 529,195.0 | 313,024 | 19 |
| 1,375 | append | 618.5 / 606.8 / 674.5 | 618.5 | 6,224 | 12 |
| 13,750 | full | 4,949,086 / 5,265,926 / 5,286,419 | 5,265,926.0 | 2,681,073 | 47 |
| 13,750 | append | 7,829 / 7,900 / 2,673 | 7,829.0 | 44,880 | 12 |

此数据用于比较后续 Worker 投影写入开销。该微基准没有网络、持久化集群或聚合消费者，跨 Worker 采样、迁移和可用性须另行实测。

### Worker 投影瓦片开关对照

同机重新运行相同基准，每轮固定 64 次，五轮取中位。使能组启用深度 4，计时外验证计数与 Feed 发布序号。两组均退出 0。这个微基准测量发布操作，完整 Runtime Tick、持续移动和多消费者仍需单独测量。

```bash
go test -run '^$' -bench '^BenchmarkInstallFreshProjection$' -benchtime=64x -count=5 -cpu=1 -benchmem ./internal/meshnode
WF_STUDIO_BENCH_WORKER_TILES=1 go test -run '^$' -bench '^BenchmarkInstallFreshProjection$' -benchtime=64x -count=5 -cpu=1 -benchmem ./internal/meshnode
```

| 初始实体 | 路径 | 关闭中位 ns/op | 开启中位 ns/op | 两组中位 B/op | 两组中位 allocations/op |
|---:|---|---:|---:|---:|---:|
| 1,375 | full | 587,646 | 567,171 | 313,792 | 19 |
| 1,375 | append | 867.2 | 968.8 | 3,792 | 12 |
| 13,750 | full | 6,052,597 | 6,035,413 | 2,681,072 | 47 |
| 13,750 | append | 3,613 | 6,217 | 23,120 | 12 |

## 玩家 Observer 改造的 MMO 投影基准

2026-12-08，Apple M4、Darwin arm64、Go 1.27.1。相同地图、1,024 个 NPC 和一名玩家，使用默认 Profile 并限制成员上限为 48。直接查询和共享帧投影分别重复 5 次，每次指定 400 ms。建世界和共享帧准备在计时之外。退出状态均为 0。

| Profile 投影 | 改动前中位数 | 改动后中位数 | 分配次数前 → 后 |
|---|---:|---:|---:|
| 直接查询 | 223,537 ns/op | 226,862 ns/op | 3,208 → 3,208 allocs/op |
| 从已准备的共享帧投影 | 16,803 ns/op | 16,750 ns/op | 206 → 205 allocs/op |

本机原始输出为 `/private/tmp/wf-player-aoi-before-mmo.log` 和 `/private/tmp/wf-player-aoi-after-mmo.log`。通过 Python 统计函数及排序取中值复核。该实验衡量旧调用路径，这些样本用于观测本次改动的基线波动。主动配置期间的开销、共享帧建立成本和端到端延迟继续单独验收。

```bash
go test ./profiles/mmo -run '^$' -bench '^BenchmarkMMOPlayerObservation$' \
  -benchmem -benchtime=400ms -count=5
```

## E30 同范围的全世界瓦片浏览器对照

Apple M4、Darwin arm64、Playwright Chromium 软件渲染。两个真实 Runtime 分别启动，使用确定性种子和相同 `1,024,000 × 512,000` 世界单位 Bounds、1440 × 920 浏览器视口、LOD 4 的完整 16 × 16 窗口。两组移动实体配置均为零。Playwright 驱动真实 Studio，独立计算并检查每个 Tile、总数、Coverage、实际聚合流及无详细 WebSocket。

| 实体总数 | HTTP 快照字节 | 首个聚合流负载字节 | 后续约三秒流负载字节 | 帧回调数 | JS Heap 字节 |
|---:|---:|---:|---:|---:|---:|
| 100,000 | 27,207 | 27,296 | 1,322 | 181 | 12,053,744 |
| 1,000,000 | 27,369 | 27,458 | 1,328 | 181 | 11,774,268 |

初始聚合流负载增幅为 0.59%。流指标来自 Chromium DevTools 的响应体数据事件，按解码后负载统计。两组现场观测窗分别为 3,001.6 和 3,008.3 毫秒，帧回调只用于报告浏览器调度。本次独立 HTTP 请求及响应体耗时分别为 2.1 和 1.9 毫秒。短时单次数据用于正确性与固定瓦片预算对照。真实 GPU、运动负载、长期稳定性和 Runtime overhead 对照分别验收。

## E44 Chromium 探索组合稳定性

2026-12-08，Apple M4、Darwin arm64，软件渲染 Chromium，标准 MMO Sandbox。实际用时 242.019 秒，61 轮。各轮经过真实 LOD 订阅、摄像机、Observer、键位、录制、重连和回放。最后一次卸载后与其他采样一致，视口连接、瓦片流和画布各为 0。DOM 节点为 133，事件监听器 185。

| 回收后采样窗口 | JS Heap 中位字节 | 样本数 |
|---|---:|---:|
| 40–80 秒 | 10,907,622 | 6 |
| 120–160 秒 | 12,042,276 | 13 |
| 200–240 秒 | 12,150,680 | 14 |

该试验验证连接和受测 DOM 资源释放，JS 堆仍增长。保留堆快照复验及归因、实际 GPU 资源测量、多 World 和大规模组合稳定性。原始数据、命令及限制见 [E44](verification-evidence.md#e44-chromium-探索observer-和回放循环稳定性)。

十分钟复验实际历时 600.998 秒。177 轮均释放所测连接与画布。100–200 秒、300–400 秒、500–600 秒窗口的回收后堆中位数为 12,089,804、12,320,376、12,380,734 字节，DOM 节点及监听数在整个试验中一致。堆快照及限制见 [T106](verification-evidence.md#e44-十分钟-chromium-探索稳定性复验)。

## E51 分类索引维护基线

2026-12-08，Apple M4、Darwin arm64，单 CPU 基准，1,024 个持续移动实体，深度 6，每组运行五次并取中位。每轮重复真实 Tick，计时外检查无运动错误，分类使能组另检查实际数目为 1,024。未添加观察客户端。两种方式校验中位数。

| 路径 | 中位 ns/Tick | allocs/Tick |
|---|---:|---:|
| 变更前全 Space 瓦片 | 151,546 | 17 |
| 变更后关闭分类 | 153,431 | 17 |
| 变更后开启分类，其中所有移动实体归属所登记一类 | 174,038 | 17 |

同版开启比关闭增加约 13.43%。原始证据 `/private/tmp/wf-kind-tiles-{before,after}.log`。单进程专用配置默认关闭。此组微基准不能证明更大移动负载、分类内存或网络开销达到目标。复现命令及范围见 [E51](verification-evidence.md#e51-服务端实体分类空间聚合)。

## 真实 Metal 的万实体详细视口

E54 在 Apple M4、32 GiB、Darwin 25.5.0、Chromium 159.0.8154.6、1440 × 920 浏览器窗口执行。100,000 实体聚簇世界，当前详细视口包含 10,000 个活跃移动实体。Chrome 明确报告 Apple Metal、GPU 合成和光栅化开启。单次性能样本，与性能回归阈值独立。

| 测量 | 结果 |
|---|---:|
| 动画回调窗口 | 301 次 / 5,006.5 ms |
| Chromium 页面合成 DrawAndSwap | 30 次，P95 108 μs |
| GPU 进程 SwapBuffers | 30 次，P95 188 μs |
| Studio 地图绘制 CPU P95 | 9.30 ms |
| WebSocket 初始化快照 | 2,272,802 字节 |
| WebSocket 窗口应用层载荷 | 21,195,783 字节，4,233,653 字节/秒 |
| CDP JS Heap | 49,230,328 → 66,280,112 字节 |
| Chrome GPU 进程 RSS | 106,233,856 → 98,271,232 字节 |

合成、交换缓冲区及动画回调均来自实际 Chromium。CPU 绘制样本与 CDP 采样是相邻的两个窗口。物理显示刷新、GPU 内部执行时间和大规模长期堆增长需采用对应测量。

Profiler 现在按 Studio、Runtime Instance、World 和 Space 采样聚合与详细流量，计数的来源是 `studio.server`。瓦片统计为 NDJSON 正文及换行实际接受的写入字节，详细视图统计为成功写入的 WebSocket JSON 数据消息字节。未计入 HTTP、TLS 和 WebSocket 帧开销。独立指标表示已开始传送真实数据的连接数。只保留最多 16 个已观察作用域，活跃作用域不会因容量清理而丢弃。历史作用域回收时计数到新样本重新开始。无实际样本时省略相应指标。

## E66 同世界全局聚合开销对照

Apple M4、32 GiB、Darwin 25.5 arm64、Go 1.27.1，GOMAXPROCS=4。每次运行创建新的实际 Runtime，1 万实体、1 千活跃移动者、1 千详细视口、种子 37，每阶段 2,200 ms。聚合使用深度 8，全部 256 个第 4 层瓦片为每次实际请求的完整全局覆盖。启动后保持同一地图和初始位置，按运行配置比较无索引与启用索引。每组 3 轮，以下为各次 P95 或对应分位数的中位。已用两种方式验证。

| 消费者 | Runtime only Tick P95 | 启用聚合索引 Tick P95 | Management 全图查询 P50 / P95 / P99 | Studio 全图查询 P50 / P95 / P99 |
|---:|---:|---:|---:|---:|
| 1 | 1.242417 ms | 1.313666 ms | 2.980292 / 4.366000 / 4.366000 ms | 4.446625 / 5.989208 / 5.989208 ms |
| 4 | 1.399958 ms | 1.453625 ms | 1.887250 / 4.122417 / 4.425792 ms | 2.688625 / 5.550250 / 5.823417 ms |

累计每个聚合阶段分别得到 15 或 60 份正确完整页。耗时包含真实 loopback HTTP、解析和必要的响应范围验证。运行在共享主机，短样本及各阶段先后顺序可能影响分位数。数据用于复算实际负载与配置成本，尚不能推导 4 个消费者会降低延迟，也不据此建立生产性能阈值。实际持续聚合流、浏览器和大规模组合负载分别验证。

### E67 十万实体实际聚合流

相同硬件与 Go 环境，10 万实体、1 万移动实体、四个真实 Studio 消费者，3,300 ms 测量阶段。三轮均收到四个 256 瓦片的初始快照和十二个增量，客户端逐帧验证全部瓦片、来源、序号和完整实体合计。载荷分别为 106,153 / 106,152 / 106,154 字节。以三个实际窗口分别计算吞吐，再取中位，得到 32,146 字节每秒。每个阶段使用实际墙钟时间。该结果统计 NDJSON 正文，包括行终止符，HTTP/TCP/TLS 新增字节由网络测量另计。当前配置主要跨 Tick 读取稀疏瓦片变更，连续高频跨瓦片迁移需结合更广泛的移动场景复验。

### E68 进程与调度开销的测量边界

可选对照同时输出 OS 所测进程 CPU、Go 堆首尾、累计分配及 Goroutine 首尾。OS 进程 CPU 为阶段边界上的用户态和内核态计数差，观测客户端和服务随基准位于同进程时均包含。进程 RSS 峰值为整个进程生命周期最大值，未来每阶段独立进程对照使用当前 RSS。Tick 调度滞后是交付的 Tick 定时器时刻至实际 Step 开始的单调时钟差值，执行耗时独立报告。E68 是一次基础采样，后续多轮才用于设置硬回归阈值。

### E69 AOI 对照入口

`wfctl benchmark run -observer-phases` 在相同有移动的 Runtime 上增加持续成员采样和主动配置变更。配置阶段交替缩小到上限为 1 的观察区，再恢复默认。测试核对实际 Runtime 成员集合差并检查释放计数。时长须超过两个采样间隔。报告区分 Runtime 的成员重协调和调用端总耗时，并记录两阶段的进程与 Tick 开销。连续采样各轮 P95 为 0.071042 / 0.106917 / 1.370875 ms，当前将差异保留为参考样本。

### E72 导航对照

稳定聚合视口和连续导航窗口均测量特定浏览器消费者及独立 Runtime 原生进程。实测连续导航 9 手势导致每约 2.2 秒 8–9 个新聚合流，需要重新接收 121–148 KB（按千字节量级记）。静止只接收窗口中两条 882 字节合计的增量。覆盖保留且无并发累积。短序列流量主要受新窗口基线大小影响，后续长时测试须包括持续导航；原始数据保留完整字节和时长。

## 组合观测

`wfctl benchmark run -studio-stream -combined-observation` 增加真实 NDJSON、WebSocket 视口换代、Runtime AOI 与配置的组合窗口，并自动保留同种子独立阶段。JSON 和 CSV 分离两类传输的应用负载字节、快照、增量及采样延迟，记录视口换代数和 Observer 配置计数。参考记录见 [E85](verification-evidence.md#e85-真实组合负载)。环境中每轮四个详情流和四个瓦片流连续通过。该窗口所测 CPU 覆盖同进程基准客户端，应用负载字节不含 HTTP、WebSocket 和 TCP 开销。性能门槛沿用已有指标，暂不为跨环境组合 CPU 开销声明通用阈值。

### 十万实体独立 Runtime 的持续双会话观察

E92 在参考 macOS Chromium 的 SwiftShader 环境使用 100,000 实体及 10,000 移动实体，180 秒配置执行 147 次真实详细观测与全局聚合往返。每轮恢复两条聚合订阅，关闭后两类订阅归零。持续观测的浏览器堆缓慢上升，关闭后降至初始以下。该实验提供 180 秒资源参照，长时间持续渲染的堆平台与 GPU 此后仍须单独验证。使用 `make studio-hierarchical-stability` 重现。

### E107 固定 Tick 移动实体瓦片

固定 1,024 个速度调度实体、深度 6、相同种子和实际 Tick。修改前各五次，普通 Tick、逻辑瓦片和带类型瓦片的中位数为 130,627、194,894、180,835 ns/op。共享主机负载有波动，跨时间的绝对值作前置基线留档。

修改后的同一二进制中，类型索引中位 161,023 ns/op，增加移动索引后 181,593 ns/op，高 12.77%。两组各 17 allocs/op。移动索引仅在启用的固定 Tick Space 中记录非零速度调度成员，更新发生在启停、实体删除或跨最细瓦片时。此对照反映 1,024 个实体全部受速度调度的局部内核开销，继续使用可选配置，当前无生产回归阈值。

## E116 World 计数读路径

Apple M4、macOS arm64。实际同一进程两个 Space，各放入一半固定逻辑实体，未启用 Tile 索引。五轮、每轮目标 550 ms。每次查询断言包括全部实际实体。1 千、1 万、10 万的中位数为 785.6、727.5、917.8 ns/op，范围为 716.2–911.4、670.0–1045、674.2–1031 ns/op。三组均为 1040 B/op 与 14 allocs/op，已用两种方式验证。计数读取通过现有空间同步边界，每个 Space 允许等待最多 20 ms，最多采样 64 个 Space。这次测量是同进程调用的小型基线。浏览器、网络延迟、活动移动和跨持久化 Worker 的开销需使用各自指标。

### E122 同视口十万、百万与千万静态实体

2026-12-08，Mac Apple Silicon、34359738368 B 物理内存，Playwright Chromium，软件渲染配置。相同坐标范围 1024000 × 512000，LOD 4，256 个完整瓦片。无移动和详细订阅。三次实测各自仅一次运行，用于可复现容量证据，延迟无需作为独立性能阈值。

| 实体 | 聚合首帧正文 B | 独立 JSON 正文 B | 作用域 |
|---:|---:|---:|---|
| 100000 | 27296 | 27207 | 完整 Space |
| 1000000 | 27458 | 27369 | 完整 Space |
| 10000000 | 27620 | 27531 | 完整 Space |

千万实际启动和浏览器运行的整体进程树 RSS 峰值为 4873519104 B，每 250 ms 左右通过系统 RSS 采样。包含构建或测试期间的进程，可能包含共享映射。浏览器回调频率和单次请求延迟属于各自的测量数据，参见 T218 原始报告。执行监测设置 9663676416 B 与 180 秒上限，未触发。此实验不覆盖同规模长时负载和多 Worker。

## E133 正式调试租约的对照

Apple M4、Darwin arm64、Go 1.27.1。固定 10 万实体、1,000 个移动者、1,000 实体视口预算及种子 1，三次运行各独立重建相同世界。各阶段测量 2,500 ms。定时观察使用单个正式调试租约、250 ms 周期，通过受限只读 Management Go 接口核对每次成功留存的修订和完整成员变化。每轮实际验证 9 次周期样本。

| 阶段 | Tick P95 中位数，ns | 三次 Tick P95，ns |
|---|---:|---|
| Runtime Only | 1,507,667 | 442,709 / 1,840,833 / 1,507,667 |
| Management Idle | 1,499,125 | 292,750 / 1,782,334 / 1,499,125 |
| Management Live | 1,547,291 | 1,436,375 / 1,812,333 / 1,547,291 |
| Runtime + Managed Debug Observer | 1,708,917 | 1,964,292 / 1,686,208 / 1,708,917 |

周期阶段实际成员协调 P95 三次分别为 45,625、21,125、14,750 ns，中位数 21,125 ns。统计结果经独立排序和三值比较验证。共享主机和短时样本波动明显，数据用于可复现对照。该阶段涵盖周期调度和同进程留存读取。浏览器、HTTP、分布式查询及专用机长期门槛另测。

## E134 聚合维护计量与测量成本

Apple M4、Go 1.27.1、`GOMAXPROCS=4`。1,024 个真实移动者的固定 Tick 对照，每组 5 次，相同主层级、实体类型和活跃移动者索引。修改前同配置中位数 182,373 ns/Tick，当前计量关闭 182,034 ns/Tick，打开 198,521 ns/Tick。组内分别为 181,444–191,113 和 197,148–203,617 ns/Tick，两组均为 17 次分配/Tick。Python 中位数与排序后第三值分别核算。该实验仅用于量化功能开关，保持常规 Runtime 默认关闭。使用同一测试框架进行可复现对照，长时间与分布式物化成本单列。

## E154 定时目标 Cell 聚合

新增索引只为具备活跃待执行命令的实体保留记录，活跃记录数受既有调度队列限制。正常移动在跨 Cell 提交时转移该目标的计数。全 Space 观测读取有界 Cell 名册。没有按视口查询遍历整个调度队列。对照执行了既有 Runtime 移动和固定 Tick 基准，分配数保持，但共享主机上的延迟变化未完成因果隔离。验收证据 T275 保留所有原始数据。独立性能预算尚未建立。

The timer index is sparse and bounded by the existing scheduler. A cross-Cell move updates the current target count only after a successful placement. Runtime performance acceptance still needs isolated measurement on the reference host.

### Browser operation timings / 浏览器操作计量

Open **Profiler → Browser rendering** while the world map has accepted live Runtime data. Measure for five seconds and export the report. The report includes actual live observation time during LOD changes. Entity timings cover application of accepted snapshots or deltas to the Studio entity map. Tile timings cover frame or page decoding, parsing, validation, and application to the aggregate baseline, excluding streamed byte assembly. Pointer, keyboard pan, and gizmo timings run from trusted browser input timestamps until the CPU finishes the map render submission. Multiple equivalent inputs before one map frame share the earliest timestamp. Each operation retains up to 2,048 values, with the full sample count reported separately.

开发测量也可用 `npm --prefix web/studio run build -- --mode studio-profile` 构建专用前端。该模式追加 React 根提交次数、首末提交时间与渲染 CPU 分位数。默认构建沿用正式优化路径。浏览器数据不代替 Runtime Tick、GPU 执行或屏幕显示时间，专项小样本尚不用于设定交互性能上限。复现和原始数据见 E159–E160。


## E173 持久双 Worker 全 Space 冷聚合基线

2026-12-08，Apple M4 / darwin arm64、Go 1.27.1、单成员 etcd 3.7.1。本地双 Worker 同次启动，地图 1,024,000 × 512,000，Level 4，全 256 Tile，固定有符号世界边界，通过正式持久化输入创建静态实体。十万档 setup 34.316583583 秒，冷查询等待 4.804988708 秒，序列化应用 JSON 27,874 字节。此外一千档通过。百万档 setup 562.0909155 秒，聚合等待达到本测试 12 秒期限。完整百万全图冷聚合保持未验收。此处从请求触发到成功页的时间包含查询重试。JSON 字节取自响应对象的编码，不代表 TCP 或 TLS 字节。 [验收证据](verification-evidence.md#e173-持久双-worker-的全-space-基线)


E185 将真实持久化投影等待与冷聚合分开。使用既有大世界夹具加 `WF_STUDIO_DURABLE_PROJECTION_READY=1` 可复现。独立 Gateway 和浏览器大型观察的既有验收范围不变。持久双 Worker 的百万实体达到写入和两个 Worker 的投影目标修订。此后 12 秒验收和 45 秒诊断均未获得完整瓦片，不能制定已通过的持久化百万冷预算。[E185 实际证据](verification-evidence.md#e185-分离持久化-worker-投影就绪与冷聚合)


### 有界并行持久化冷扫描

同一真实双 Worker 和存储的 1,024,000 × 512,000 世界，固定全 Space 16×16。持久化 100,000 行的冷查询 242.264667 毫秒，1,000,000 行为 2.212329875 秒。首次完整读取的预算仍为 Worker 已就绪之后 12 秒。百万行 JSON 28,136 字节。另计存储写入和双 Worker 投影等待。样本使用原生 etcd、静态实体和完整已提交空间。压缩运动及写入结束立刻查询采用独立验证条件。[T337 实测](verification-evidence.md#e196-固定修订的有界并行冷扫描)

T343 在指定工作区取消可选的 Worker 就绪等待。百万行写入确认后立即查询，4.632078583 秒发布完整 256 瓦片。通过原 12 秒门槛。这是同规模真实重复验证，Active Movers 及长期组合运行仍另行测试。[即时查询复验](verification-evidence.md#指定工作区即时查询复验)


### 持久双 Worker 的双浏览器稳定性

T360 将同一万实体持久 World 的无 Studio 消费者阶段与双浏览器阶段比较。一个浏览器保留全图聚合，另一个交替查看详细实体。参与阶段按各自样本时间归一化 CPU，保留两个 Worker 的实际运行时指标。真实报告可重做相同比较。详情见 [验收证据](verification-evidence.md#e213-持久双-worker-双浏览器持续观测)。


## 十万持久实体持续详情与聚合

T365 两浏览器持续 302.461 秒，139 次打开实际索引详情并返回全图。保持原查询限制。未启用 Worker 副本空间索引时，详情按该 Worker 的全部投影记录扣费，超过扫描预算会明确拒绝。复用索引允许空间查询按照覆盖的桶及实体扣费。两类流释放后活跃数归零。观察窗口内每个 Worker 完成 401 次 Tick。无观察的 15 秒基线各完成 32 次，环境为实际持久双 Worker，静态密集点，采样窗口相差显著。该差异保留为性能调查依据，未用作回归预算或归因于 Studio。[T365 原始记录](verification-evidence.md#e219-十万实体真实持久集群五分钟观测)


## Apple Metal 资源持续性

T367 五分钟真机 Chromium 录制、切换和回收，87 轮全部释放活跃地图 context 和流。GPU 进程 RSS 三个 29 样本窗口的中位数为 106,283,008 → 88,653,824 → 86,278,144 B。JS GC 后堆中位数为 13,578,648 → 13,976,252 → 14,037,740 B。上述为参考设备的短时工作台生命周期范围。结合 T365 的十万持久双 Worker 稳定性，覆盖浏览器资源及分布式 Runtime 资源两个独立维度。[真实采样和边界](verification-evidence.md#e218-真实-apple-metal-的-studio-生命周期)


## 双浏览器静态全图观测对照

十万持久实体、两个真实 Worker。等长窗口测得每 Worker 143、114、150 次 Tick 尝试，对应空载、两个静态聚合消费者和释放后。静态窗口约 1.267 tick/s，空载约 1.588 tick/s，未打开详细流。频繁切换、静态聚合及无观察的成本仍需独立划分。结果与既有原始门槛一起保留，不用于制定放宽后的回归门槛。 [真实数据与测试命令](verification-evidence.md#e237-十万持久实体静态双浏览器对照)


### 紧凑持久化混合观察对照

E256 固定十万已提交实体与同一地图，对真实双 Worker 比较空闲、两浏览器持续观测和浏览器释放。浏览器完成 33 次真实非空详情切换并回收两个流，真实全图固定 256 个聚合 Tile。每 Worker 的活动窗口 Tick 尝试率较首段降低约 54.7%，释放后达到约 1.633 次/秒。由于阶段之间同时出现宿主负载及基线差异，继续保持持续性能门槛的验收状态。见 [E256](verification-evidence.md#e256-紧凑持久化的两浏览器混合观测对照)。


### 稀疏地图随面积变化的分配对照

在每张地图固定布置 128 个权威实体，比较边长 1,000、10,000、100,000 和 1,000,000 的 Space。Go Benchmark 测量每次初始化并插入实体的分配成本，另测量相同的 256 瓦片全图固定页。四档的分配分别保持 143,360 B/op 与 12,288 B/op。该对照衡量地图面积变化，独立于实体总量、网络流与浏览器内存。见 [E264](verification-evidence.md#e264-四档真实方形世界坐标和稀疏成本)。


### 真实 WebGL 异步绘制计时

Profiler 在用户点击 **Measure browser rendering** 时，使用现有 WebGL2 Context 的 `EXT_disjoint_timer_query_webgl2` 计时。报告分别提供 WebGL 绘制耗时与 CPU 提交分位数。已在实际 Apple Metal 取得两组样本，默认 SwiftShader 软件栈单独测量。样本覆盖参考 Sandbox 交互，未设为万实体或生产门槛。物理显示节奏仍需作用于实际显示链的验收。见 [E265](verification-evidence.md#e265-浏览器真实-webgl-绘制耗时)。

When WebGL2 timer queries are available, the browser report includes elapsed draw time in milliseconds. Studio polls completed queries asynchronously, and the measurement owns at most eight pending queries. The metric covers the active WebGL execution backend. The Apple Metal and SwiftShader runs remain separate in the evidence.

### 等长静态与频繁导航窗口

E276 在同一冻结版本、十万实体持久双 Worker、两个浏览器下执行。每组设定三个 120 秒窗口。以下是按每 Worker 实际端点采样时间计算后取两 Worker 的算术平均，单位为 Tick 尝试每秒。

| 工作负载 | 观察前 | 观察期间 | 释放后 | 新非空详细帧 |
|---|---:|---:|---:|---:|
| 两个静态全图浏览器 | 1.36634 | 1.26111 | 1.27478 | 0 |
| 全图加频繁导航 | 1.14986 | 0.70701 | 1.49166 | 49 |

两组记录浏览器退出、真实流清理、Worker CPU、RSS、Goroutine 和宿主负载。导航活动期入口和出口的宿主一分钟负载约为 9.95 与 18.29。本机结果尚不能隔离共享资源争用。导航吞吐按首段下降 38.513%，生产持续预算继续保留未验收。两种算法与复现命令见 [E276](verification-evidence.md#e276-紧凑持久化的等长静态和频繁导航对照)。

### Management 直连的端到端对照

T422 在相同双 Worker 大小、实际数据与窗口下运行两个直接连接 Management 的客户端。三阶段平均 Worker Tick 尝试率分别为 1.99963、1.49152、1.29835 次/秒。两个请求组均验证了真实完整 Space 和换代后的基线。原始报告中首末宿主一分钟负载从 3.62 上升至 11.27，后阶段性能继续降低。保留共享宿主的变动范围，和真实浏览器及 Metal 采样共同用于后续隔离实验。 [命令和机器可读结果](verification-evidence.md#e279-双-management-直连消费者对照)

### Metal 硬件渲染下的真实键盘导航

T427 验证两个 Chromium 上下文使用 Apple Metal。十万实体、持久双 Worker，键盘导航窗口内完成 23 轮真实近远场切换和 88 个非空详情基线，通过整图计数、详情和清理断言。窗口前、观测中和释放后的平均 Worker 尝试率分别为 1.86628、1.06909、1.29976 次/秒。该入口采用实际键盘缩放，软件渲染对照采用滚轮。两次采样用于记录各自包含的观测开销。 [可复现命令和数据](verification-evidence.md#e282-真机-metal-的十万实体近远场导航对照)

## 十万实体、四轮交叉重复的本地开销对照

T428 在 Apple M4 上固定十万实体、一万移动者、十六个 AOI 观察者、同一随机种子。以一个、四个、四个、一个消费者的顺序运行，各阶段 15 秒。下表 P95 是同组两次运行各自 Tick P95 的平均，CPU 指所测阶段内整个进程的 CPU 秒数平均。Python 和 jq 分别复算，全部测量窗口执行 299 至 300 Tick。

| 阶段 | 一消费者 Tick P95（毫秒） | 四消费者 Tick P95（毫秒） | 一消费者 CPU（秒） | 四消费者 CPU（秒） |
| --- | ---: | ---: | ---: | ---: |
| Runtime 基线 | 12.359 | 13.715 | 2.878 | 2.927 |
| Management 分页 | 13.082 | 13.193 | 3.277 | 5.174 |
| Studio 详情流 | 12.763 | 13.622 | 3.430 | 6.133 |
| Studio 全图瓦片流 | 12.730 | 13.510 | 2.394 | 2.867 |
| 详情、瓦片、AOI 配置组合 | 13.527 | 13.277 | 4.159 | 6.495 |

各轮原始报告另含调度滞后、P99、应用正文、Go 分配与堆、Goroutine，以及 RSS 峰值。当前原有资源门槛继续生效。持续性能门槛待按持久多进程数据及目标宿主复验。 [命令和数据](verification-evidence.md#e286-十万实体四轮交叉开销对照)

## 事件驱动计划移动目标索引

同机单 CPU 的首个加入与最后一个移除对照为改动前 116.0 ns/op、当前关闭 119.6 ns/op、当前启用 221.9 ns/op。分配保持每次 160 字节及 1 个对象。专项索引只为存在待执行位置指令的活实体保留条目。固定 Tick 与持久权威的计数继续使用各自的来源。该数据用于局部维护成本，压力运行仍以实际持续观察的预算验收为准。 [可复现对照](verification-evidence.md#e298-事件驱动的计划移动者瓦片与回放)

## 聚合帧目标参与 LOD

Studio 导航设置中的 Aggregate frame target 作用于应用层基线正文。完整帧实测超出目标后，客户端向 Runtime 重新请求更少的瓦片，并保留过渡期间的覆盖和新鲜度提示。这个目标需要先测量基线，服务端另执行固定响应上限。十万实体全图的两轮结果为 256 瓦片时 27,296 字节，选择 8 KiB 后 64 瓦片时 7,192 字节，完整世界计数保持一致。 [T446](verification-evidence.md#e303-已测聚合帧预算驱动地图粒度)

## 真实持久化静态浏览器的帧目标对照

紧凑持久化的同布局十万实体，两真实 Worker、两 SwiftShader Chromium，同一应用构建。两组世界全范围准确计数，活动详情流为零。以两个 Worker 的实际观察起止时间归一化正文计数。启动字节从两个受测浏览器开始连接计到活动窗口开始。

| 瓦片帧目标 | 活跃瓦片数/浏览器 | 活跃时间 | 稳态正文 | 启动正文 | West / East 活跃 Tick/s |
|---:|---:|---:|---:|---:|---:|
| 256 KiB | 256 | 90.062 s | 2,088.83 B/s | 61,856 B | 1.68773 / 1.68773 |
| 8 KiB | 64 | 90.173 s | 1,648.54 B/s | 72,410 B | 1.68565 / 1.69676 |

较小配置降低了实际稳定应用正文，初次测量和重设粒度增加了启动正文。样本量为每种配置一轮，宿主负载变化，未观察到可归因的 Tick 改善。本章保留旧预算。 [真实复现方法与原始报告](verification-evidence.md#e304-双浏览器瓦片帧目标的等时对照)

## 浏览器历史瓦片预算

活跃聚合每帧仍执行 2 MiB 正文限制。视图换代后最多保留三个最近的历史瓦片窗口，全部历史页的完整 UTF-8 JSON 编码累计最多 2 MiB，最多保留五秒。新旧范围相同的流刷新只保留最新页。过大或不满足作用域的历史页不能加入缓存。同一页只在转为历史时计算完整编码，实现避免把小增量误当作已重建的整页所占成本。地图样本详情显示当前持有的历史窗口和编码字节。V8 对象及 GPU 内存按实际浏览器环境另测。 [实际替换与到期](verification-evidence.md#e308-历史瓦片预算和真实相机指针)

## 紧凑持久化冷读取证

同一十万实体 Space 和真实双 Worker 做 A/B/B/A。候选在单一存储修订内复用跨页的当前运动页，隔离测试降低读次数。真实冷读四轮先后是 5.400、10.209、10.365、8.910 秒，按组比较没有观察到可采用的延迟改善。测试同时测得宿主一分钟负载 5.64 至 10.80，保留原生产实现及冷读门槛。 [复现和结果](verification-evidence.md#e310-紧凑持久化冷读候选对照)

## 四 Worker 同一 500 ms 时隙复验

E314 在最后一轮全量引擎竞态退出后，根据原 V405 固定 500 ms 时隙运行四种观测阶段并反向复验。每阶段的全部实际输入和 AOI 操作均成功。两个 Studio Live 阶段使用真实宽视口，无部分帧。主动独立 Management 轮询的首轮出现五个超期时隙，反向对照通过。CLI 的独立进程内性能门槛仍通过。保留持续门槛及失败样本。 [复现命令与证据](verification-evidence.md#e314-四-worker-原固定时隙复验)

E319 比较 Worker 线程上限，四次实际主动 Management 复验均守住原时隙。现有默认值保持。E320 使用含全图移动者的冻结代码，Studio 与主动 Management 两个方向均通过，纯 Runtime 一个窗口超时隙。生产持续预算状态保留。 [两阶段的复现和结果](verification-evidence.md#e319-主动-management-的-worker-并发上限对照)

## Chromium 展示反馈 / Chromium display feedback

E327 通过真机有头 Chromium 的合成器展示事件测量静止摄像机下的万实体详细观察。测试分别报告实际展示反馈、帧回调、合成耗时和 Runtime 运动增量。反馈间隔是浏览器呈现路径度量，屏幕物理刷新不在当前测量内。 [环境与复现](verification-evidence.md#e327-chromium-展示反馈)

A headed Chromium run on Apple Metal records compositor presentation feedback and animation callbacks separately while observing 10,000 detailed entities in motion. The report retains feedback timestamps, intervals, collection scope, and browser build.

### 四 Worker 的参考配置 / Four-Worker reference configuration

保留 500 ms 原时隙。对于四个持久 Worker、10,000 实体、32 移动者、8 观察者和固定 20 秒窗口，隔离 Linux 上显式启用 Runtime 现有的融合读取、修订提示、运动标记增量及预读。八阶段正反序均符合原时隙。两次 Studio Live 都有真实宽视口流入，并保持零部分帧。参考主机、容器资源、阶段命令和实际数据见 [E350](verification-evidence.md#e350-原-500-ms-的四-worker-分层预算复验)。已有配置默认值和此前超期的数据保留。启用增量的独立 A/B 验证见 [E344](verification-evidence.md#e344-四-worker-启用现有增量工作索引的对照)。

The four-Worker reference budget uses the original 500 ms slot with the documented durable work-marker proof settings. Both run orders passed on the isolated Linux reference host. Each fixed-duration trial retains completed business counts, native telemetry, and the observation transfer budget.

## 25,000 实体详细视口扩展实验 / 25,000-entity detailed viewport experiment

在十万实体的同一布局中，用隔离真机 Chromium 执行三轮。每次收到完整 25,000 实体首帧，应用正文为 10.69–11.34 MB/s，渲染提交率为 5.80–6.15 次/s。原协议 8 MiB 上限与一次并发采样预算保持。运行只测了一位观察消费者的短窗口。当前生产 Wide 的配置预算继续采用 10,000。 [完整测量、硬件和复现](verification-evidence.md#e354-隔离-25000-实体详细视口实验)

Three short trials measured 25,000 moving entities with the same payload and concurrency budgets. The production Wide limit remains 10,000. The JSON includes first-frame bytes, frame callbacks, compositor activity, CPU and GPU timings, heap, and process RSS.
