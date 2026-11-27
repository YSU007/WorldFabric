# Phase 9 · 批量观测与移动提交

Apple M4、32 GiB、macOS 26.5 arm64、Go 1.27.1，持久样本使用 etcd 3.7.1。本轮基线为 `0b3604e`，新样本在其上应用本轮改动后采集。进程内和回环样本串行运行，均为同一物理主机。计数与中位数已用 Python 和 jq 两种方式验证。[原始场景样本](phase-9-batch-workloads.json)

## 进程内观测

对照在同一工作树中用开关切换。每组各串行采样三次，取中位数。场景配置为 8 个 Cell、4096 × 4096 的二维地图、Chunk 边长 16、模拟间隔 50 ms、固定种子 42、`GOMAXPROCS=4` 和 `GOMEMLIMIT=3GiB`。墙钟耗时覆盖完整模拟回合，创建实体单独计量。观察 P99 排除共享帧构建，该成本在同一行单列。

| 场景 | 路径 | 回合耗时 | 观察 P99 | 帧构建耗时 | 返回项 | 到达数 |
|---|---|---:|---:|---:|---:|---:|
| MMO 热点，10,000 实体、250 观察者、250 移动 | 逐个观测 | 711.383 ms | 3.854 ms | | 128,000 | |
| 同一 MMO 热点 | 共享空间帧 | 79.759 ms | 0.438 ms | 13.682 ms | 128,000 | |
| SLG 批量到达，110,000 实体、64 摄像机、10,000 行军 | 逐个观测 | 2,541.547 ms | 43.650 ms | | 319 | 10,000 |
| 同一 SLG 批量到达 | 共享摄像机快照 | 127.252 ms | 0.013 ms | 51.409 ms | 319 | 10,000 |

MMO 两条对照路径都设置每人最多 512 项并返回相同可见项数量。SLG 对照均无剩余待处理行军。每个场景增加一次共享帧构建，其他操作计数不变，操作错误为零。组件授权、滞回、Chunk、LOD 和返回状态隔离另有逐观察者等价性测试。

以下为单次扩大规模采样，均完成一轮且操作错误为零。前两行使用每观察者 512 项上限。第三行包含 10,000 次行军到达且没有待处理行军。百万实体样本将 Go 堆软限制设为 6 GiB，回合末 HeapInUse 为 3,121,274,880 字节。

| 场景 | 实体 | 观察者 | 回合耗时 | 观察 P99 | 帧构建耗时 | 返回项 |
|---|---:|---:|---:|---:|---:|---:|
| MMO 热点 | 100,000 | 5,000 | 2.118 s | 0.739 ms | 206.649 ms | 2,560,000 |
| MMO 热点 | 1,000,000 | 10,000 | 8.789 s | 0.887 ms | 3,204.642 ms | 5,120,000 |
| SLG 批量到达 | 110,000 | 5,000 | 0.143 s | 0.007 ms | 50.767 ms | 24,235 |

百万实体回合用于验证本地内存和查询路径。整轮超过配置的模拟间隔，且只测一轮模型投影，不含每客户端编码、发送、回执或长时稳态。上轮中断的无限制热点负载与本次 512 项上限覆盖不同的输出量。SLG 活跃轨迹的等价性和空间索引另有[微基准样本](phase-9-batch-slg.txt)。

## 持久移动

单 Cell 微基准测量完整 Worker Tick，包括权威列表读取、移动写入与复制投影。三次运行中位数如下。回环 etcd 每组五次 Tick 迭代，内存每组运行 200 ms。

| 存储 | 移动实体 | 逐条 | 批量 |
|---|---:|---:|---:|
| etcd | 16 | 140.938 ms | 11.534 ms |
| etcd | 128 | 1,180.079 ms | 41.202 ms |
| Memory | 16 | 200.893 µs | 108.560 µs |
| Memory | 128 | 1,674.223 µs | 880.270 µs |

[etcd 改动前](phase-9-batch-motion-native-before.txt) · [etcd 改动后](phase-9-batch-motion-native-after.txt) · [Memory 改动前](phase-9-batch-motion-memory-before.txt) · [Memory 改动后](phase-9-batch-motion-memory-after.txt)

双向跨区负载每个 Worker 数各运行三次，取中位数。每轮保留原生 20 Hz 节拍。每个样本完成 20 回合和 340 项 bot 操作，操作错误为零。Worker 内部失败是独立计数，日志包含权威修订冲突。不同样本的实际移交数量随服务时间和拓扑而变化。

| Worker 数 | 回合总耗时 前 → 后 | 输入 P99 前 → 后 | 观察 P99 前 → 后 | Worker Tick 失败数 前 → 后 | 节拍滞后 P99 前 → 后 |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 21.600 s → 1.745 s | 198.190 ms → 20.398 ms | 15.557 ms → 9.270 ms | 0 → 0 | 19.539 s → 0.706 s |
| 2 | 19.921 s → 3.474 s | 288.077 ms → 295.443 ms | 21.269 ms → 10.627 ms | 9 → 4 | 17.862 s → 2.419 s |

批量事务节省了同 Cell 持久移动的提交次数。跨 Cell 输入 P99 在本次样本中没有下降。双 Worker 仍受移交、独立 Tick 与输入争用影响。每个 Worker 仍扫描权威空间的记录前缀。持久 MMO 在本次跨区样本中未达到墙钟节拍。

## 复现

```sh
go build -o /tmp/dwe-bot ./cmd/bot
GOMAXPROCS=4 GOMEMLIMIT=3GiB /tmp/dwe-bot -scenario mmo -distribution hotspot \
  -entities 10000 -observers 250 -movers 250 -cells 8 -size 4096 \
  -chunk-size 16 -tick-hz 20 -samples 1 -seed 42 -aoi-limit 512 -batch-aoi
GOMAXPROCS=4 GOMEMLIMIT=3GiB /tmp/dwe-bot -scenario slg -distribution arrivals \
  -entities 110000 -observers 64 -movers 10000 -cells 8 -size 4096 \
  -chunk-size 16 -tick-hz 20 -samples 1 -seed 42 -batch-aoi
GOMAXPROCS=4 tools/capacity.py --output /tmp/dwe-cross-trial --workers 1 2 \
  --scenarios mmo --entities 48 --observers 8 --movers 8 --duration 0s \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --mmo-distribution cross --seed 42 --timeout 180
go test ./internal/meshnode -run '^$' -bench '^BenchmarkDurableLocalTick$' -benchtime=200ms -count=3
go test ./profiles/slg -run '^$' -bench '^BenchmarkCameraObservation$' -benchmem -benchtime=2x -count=3
```

删除 `-batch-aoi` 重现逐个观察对照。将权威微基准的 `DWE_BENCH_ETCD` 指向专用的回环 etcd，再用 `-benchtime=5x` 复测。每次容量脚本使用新文件夹。原始基线的 Tick fixture 与新版本相同，实现在基线源码上加同一测试文件后执行。
