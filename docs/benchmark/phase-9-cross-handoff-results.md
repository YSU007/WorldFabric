# Phase 9 · 纯运动移交合批

Apple M4、32 GB、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1。Worker、客户端与 etcd 均在同一物理主机独立运行，使用回环。应用配对样本使用同一干净提交 `1402f0a`，两组均开启 V2 工作索引。

## 原生 etcd 权威交接

12 个不携带业务回执的移动实体在同一对节点之间往返。每次依次执行 Begin、Frozen、Transferring、TargetReady、Committing、Committed 和 Forwarding。组对组比较相同的状态写入，含权威索引更新，不含 Worker 间 RPC。每个配置 5 轮，每轮交接 10 组，报告每轮每组均值的中位数。

| 模式 | ms/组 | etcd HTTP 请求/组 | 响应字节/实体 |
|---|---:|---:|---:|
| 逐实体 | 484.026 | 168 | 21,503 |
| 按阶段合批 | 55.648 | 14 | 11,249 |

请求数通过协议的读取与提交计数，以及原生 HTTP 计数独立验证。耗时与响应字节由 Python 中位数与 Shell 数值排序独立核算。 [原始基准](phase-9-cross-handoff-native.txt) · [协议](../protocols/authority-handoff.md)

## 同 Cell 运动提交

以同一微基准和同一机器比较同进程权威存储，GOMAXPROCS=2。每次写入的权威记录保留已解析状态用于后续批写，调用方仍得到独立副本。各版本分别运行五轮、每轮 100 次，报告各轮中位数。耗时、字节和分配次数已用 Python 和 Shell 数值排序两种方式核算。

| 移动实体 | 耗时 ns/op，改动前 → 后 | B/op，改动前 → 后 | allocs/op，改动前 → 后 |
|---:|---:|---:|---:|
| 16 | 134,129 → 111,545 | 130,292 → 119,274 | 826 → 699 |
| 128 | 987,073 → 683,946 | 1,033,175 → 943,956 | 6,685 → 5,620 |

[改动前原始样本](phase-9-motion-provenance-before.txt) · [改动后原始样本](phase-9-motion-provenance-after.txt)

## MMO 回环热点

场景含 1,000 实体、128 移动者、128 观察者，配置 20 Hz。移动者集中在共享边界，随机种子 42，客户端并行度 16，批量 AOI，Worker 慢任务并行度 8。每 250 ms 记录抓取时间与累计 Tick 指标。成功门槛为负载窗口内所有 Worker 至少 18 Hz。

| Worker / 时长 | 合批 | 完成 / 计划回合 | 应用操作 / 错误 | 窗口 Tick 失败 | 各 Worker 成功 Hz | 输入 P99 ms |
|---|---|---:|---:|---:|---|---:|
| 4 / 15 s | 关 | 32 / 300 | 8,256 / 0 | 0 | 12.133 / 17.093 / 19.974 / 19.973 | 125.165 |
| 4 / 15 s | 开 | 33 / 300 | 8,514 / 0 | 0 | 14.583 / 9.432 / 20.001 / 20.000 | 118.285 |
| 2 / 60 s | 关 | 140 / 1,200 | 36,120 / 0 | 0 | 16.589 / 19.052 | 93.539 |
| 2 / 60 s | 开 | 140 / 1,200 | 36,120 / 0 | 0 | 13.528 / 11.882 | 103.275 |

四次均未通过频率门槛。前后 Prometheus 采样区间还包含准备和收尾。四 Worker 的移交计数从 101 变为 571，其中开启时有 556 个实体分布在 79 批中。双 Worker 从 154 变为 1,047，其中开启时有 944 个实体分布在 232 批中。两个开启样本均无批恢复。实际跨区次数受各 Worker 的成功 Tick 和位移积分次数影响。相同种子和应用操作数下，配对结果同时包含移交流量的变化。

四 Worker 开启样本中，node-1 处理 42 个批激活请求，15 个超过 50 ms。相同节点处理 42 个批 Ready 请求，均在 50 ms 内。源已提交权威后仍同步等待目标激活。后续应固定移交次数并分别度量 Ready、权威提交、目标运动锁等待与投影可见性。合批保留显式启用。

负载计数和频率已用 Python 分数运算和 JavaScript 独立复算。 [原始应用报表、Worker 抓取和指标](phase-9-cross-handoff-data.json)

## 固定跨区次数的 Worker Tick

同一机器和 etcd 构建，两个 Worker 实例使用真实 HTTP 监听并共享一个权威键空间。每次仅驱动源的一次完整 Tick，固定 12 个实体越过同一边界，下一次反向运行。目标在计时阶段响应 Ready 和激活。每轮验证权威、Epoch、Fence、投影可见性和计时外的状态复位。各配置三轮，每轮十次 Tick，下表为各轮均值的中位数。

| Worker 并行度 | 模式 | ms/Tick | etcd HTTP/Tick | 节点间 HTTP/Tick | 实际移交/Tick |
|---:|---|---:|---:|---:|---:|
| 1 | 逐实体 | 632.476 | 255 | 24 | 12 |
| 1 | 按阶段合批 | 70.061 | 20 | 2 | 12 |
| 8 | 逐实体 | 237.000 | 255 | 24 | 12 |
| 8 | 按阶段合批 | 73.139 | 20 | 2 | 12 |

该实验固定实际移交次数。相同并行度下，批模式的存储请求和 Tick 耗时都降低。批模式中位耗时仍超过配置 20 Hz 对应的 50 ms。目标 HTTP 处理参与计时，目标的独立周期 Tick、应用输入与持续 AOI 压力不参与本实验。中位数已用 Python 和 Shell 数值排序两种方式验证。 [原始基准](phase-9-controlled-handoff-tick.txt)

## 复现

仅在隔离的 etcd 实例运行持久交接基准。以下命令关闭合批，第二次运行时使用新的输出目录并添加 `--durable-handoff-batch`。四 Worker 短样本使用 `--workers 4 --duration 15s`。

```sh
DWE_BENCH_ETCD=http://127.0.0.1:2379 GOMAXPROCS=4   go test ./internal/authority -run '^$' -bench '^BenchmarkNativeMotionHandoffGroup$'   -benchtime=10x -count=5 -benchmem

DWE_BENCH_ETCD=http://127.0.0.1:2379 GOMAXPROCS=4 \
  go test ./internal/meshnode -run '^$' -bench '^BenchmarkDurableHandoffTick$' \
  -benchtime=10x -count=3 -benchmem

GOMAXPROCS=2 go test ./internal/meshnode -run '^$' -bench '^BenchmarkDurableLocalTick$'   -benchtime=100x -count=5 -benchmem

GOMAXPROCS=4 tools/capacity.py --output /tmp/dwe-handoff-off --workers 2   --scenarios mmo --entities 1000 --observers 128 --movers 128 --duration 60s   --world-size 4096 --chunk-size 16 --tick-hz 20 --mmo-distribution cross   --seed 42 --batch-aoi --aoi-limit 512 --parallelism 16   --tick-sample-ms 250 --min-worker-tick-hz 18   --revisioned-work-index --durable-tick-parallelism 8
```
