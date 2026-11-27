# Phase 9 · 目标只读激活和直接提交

Apple M4、32 GB、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1，GOMAXPROCS=4。节点间连接使用回环。本次权威行为更改基于提交 `0242434`。纯运动批次在持久 Ready 后直接提交。目标的批激活只读取权威和发布投影。源收到激活确认时，目标已经完成本地投影处理。

## 固定移交流量

与此前的受控 Worker 基准相同。每次 Tick 固定 12 次边界移交，开启 V2 工作索引、Worker 并行度 8。前后分别测三轮，每轮十次 Tick。表中耗时取每轮均值的中位数。逐实体行保留作为本机对照。

| 构建与运行方式 | ms/Tick | etcd HTTP/Tick | 节点间 HTTP/Tick |
|---|---:|---:|---:|
| e70d92f 逐实体 | 237.000 | 255 | 24 |
| 0242434 逐实体 | 238.406 | 255 | 24 |
| e70d92f 合批 | 73.139 | 20 | 2 |
| 0242434 合批 | 47.151 | 17 | 2 |

合批减少两次提交阶段的存储请求和一次目标激活写入。新样本的一轮均值是 50.041 ms。固定流量基准的中位数低于 20 Hz 对应的 50 ms 单 Tick 周期。持续负载还有双向并行模拟、应用输入及 AOI 查询。数值已用 Python 中位数和 Shell 数值排序两种方式核算。 [原始输出](phase-9-readonly-activation-native.txt) · [基线原始输出](phase-9-controlled-handoff-tick.txt)

## 故障与可见性

单元测试持有目标的运动写锁直到源完成 Tick，并验证目标投影已发布、源投影已撤出与旧源持久写入被拒绝。权威层确认一批记录只读取一次且不增加存储修订。混合 Ready 状态拒绝全批提交。真实进程分别注入丢失 Ready 应答、旧接口和丢激活通知，后者由工作索引恢复目标投影。

## MMO 持续负载和短复测

与现有回环场景同配置，固定种子 42，两个受压 Cell 共享边界。1,000 实体、128 移动者、128 观察者，20 Hz 配置，应用并行度 16，Worker 慢任务并行度 8，V2 工作索引及批量 AOI。所有 Worker 的成功 Tick 频率门槛是 18 Hz。

| 构建 | Worker / 时长 | 完成 / 计划回合 | 应用操作 / 错误 | 窗口 Tick 失败 | 各 Worker 成功 Hz |
|---|---|---:|---:|---:|---|
| 1402f0a 合批 | 2 / 60 s | 140 / 1,200 | 36,120 / 0 | 0 | 13.528 / 11.882 |
| 0242434 合批 | 2 / 60 s | 143 / 1,200 | 36,894 / 0 | 0 | 19.768 / 17.419 |
| 1402f0a 合批 | 4 / 15 s | 33 / 300 | 8,514 / 0 | 0 | 14.583 / 9.432 / 20.001 / 20.000 |
| 0242434 合批 | 4 / 15 s | 36 / 300 | 9,288 / 0 | 0 | 18.883 / 12.970 / 20.026 / 20.026 |

本轮两个样本均低于频率门槛。在含准备阶段的前后抓取区间，两 Worker 样本处理 75 批，其中 522 个跨区实体进入合批，四 Worker 样本处理 61 批和 504 个实体。两次都没有批恢复。实际移交量受成功 Tick 与位移积分影响。固定流量对照提供相同移交量下的独立证据。

| 样本 | 准备 ms/次 | 冻结与传输 ms/次 | Ready RPC ms/次 | 权威提交 ms/次 | 激活 RPC ms/次 |
|---|---:|---:|---:|---:|---:|
| 双 Worker | 24.103 | 24.430 | 13.599 | 13.476 | 5.859 |
| 四 Worker | 22.064 | 27.611 | 16.602 | 15.856 | 5.723 |

各阶段使用所有 Worker 累计耗时增量除以同一阶段次数增量。准备统计包括已知拒绝后逐实体执行的批候选。操作计数和频率已用 Python 和 JavaScript 两种方式复核。合批继续使用显式开关。 [本轮原始采样](phase-9-readonly-activation-data.json) · [基线采样](phase-9-cross-handoff-data.json)

## 复现

仅在隔离实例执行 native 基准。从 `0242434` 运行以下命令。以相同参数检出 `e70d92f` 复现固定流量基线。四 Worker 运行改用 `--workers 4 --duration 15s` 及新输出目录。

```sh
DWE_BENCH_ETCD=http://127.0.0.1:2379 GOMAXPROCS=4   go test ./internal/meshnode -run '^$'   -bench '^BenchmarkDurableHandoffTick$/^parallelism=8$'   -benchtime=10x -count=3 -benchmem

GOMAXPROCS=4 tools/capacity.py --output /tmp/dwe-activation-new --workers 2   --scenarios mmo --entities 1000 --observers 128 --movers 128 --duration 60s   --world-size 4096 --chunk-size 16 --tick-hz 20 --mmo-distribution cross   --seed 42 --batch-aoi --aoi-limit 512 --parallelism 16   --tick-sample-ms 250 --min-worker-tick-hz 18   --revisioned-work-index --durable-tick-parallelism 8 --durable-handoff-batch
```
