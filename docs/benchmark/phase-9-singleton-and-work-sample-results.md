# Phase 9 · 单实体运动移交与 V2 采样

A/B 在 Apple M4、macOS 26.5 arm64、Go 1.27.1、单成员 etcd 3.7.1 上运行。微基准每个条件运行三次，每次十个测量 Tick。耗时中位数用 Python 和排序分别核对。 [原始微基准](phase-9-singleton-and-work-sample-native.txt)

| 固定流量观测 | 对照 | 优化后 |
|---|---:|---:|
| 单实体跨区，每 Tick 的 KV HTTP 请求 | 25 | 11 |
| 单实体跨区，Tick 耗时中位数 | 57.774 ms | 18.752 ms |
| V2 固定工作集，每 Tick 的 KV HTTP 请求 | 7 | 6 |
| V2 固定工作集，采样阶段平均耗时的中位数 | 8.107 ms | 7.415 ms |
| V2 固定工作集，Tick 耗时中位数 | 28.909 ms | 26.570 ms |

单实体对照使用同一版本的标量和合批开关。两个条件都完成每 Tick 一次交接，共用相同的地形与进程内 Peer HTTP，各发送两次 Peer 请求。V2 对照固定 128 个活跃实体和 872 个冷实体，先预热缓存再开始采样。请求计数与受控测试中观察到的调用分组相符。V2 基线为代码提交 `5f23fff` 加相同基准文件。持续负载的单项版本可由 `5f23fff` 单独应用 `f0d8d7d` 的单实体更改复现。 [原始输出及版本](phase-9-singleton-and-work-sample-native.txt)

```sh
GOMAXPROCS=4 DWE_BENCH_ETCD=http://127.0.0.1:2379 go test ./internal/meshnode \
  -run '^$' -bench '^BenchmarkDurableHandoffTick$/^parallelism=8$/^singleton-(scalar|batch)$' -benchtime=10x -count=3 -benchmem
GOMAXPROCS=4 DWE_BENCH_ETCD=http://127.0.0.1:2379 go test ./internal/meshnode \
  -run '^$' -bench '^BenchmarkDurableWorkTick$' -benchtime=10x -count=3 -benchmem
```

## 持续跨区负载

两次样本各 60 秒，配置为双 Worker、1,000 实体和每 Worker 18 Hz 的发布门槛。复用上一轮的场景命令，保留正式负载窗口、首尾计数、各阶段指标与延迟分位数。频率用 Python 十进制和 JavaScript 整数分别核对。 [原始计数与报告](phase-9-singleton-and-work-sample-mmo.json) · [复现命令](phase-9-atomic-motion-results.md#持续跨区负载)

| 版本 | 完成 / 计划回合 | 应用操作 / 错误 | Worker 成功 Tick Hz |
|---|---:|---:|---:|
| 单实体优化 | 162 / 1,200 | 41,796 / 0 | 18.943 / 17.592 |
| 单实体优化与 V2 采样 | 165 / 1,200 | 42,570 / 0 | 18.513 / 14.790 |

两轮均未通过发布门槛。正式窗口无失败 Tick。组合版本前后抓取区间内观察到更多运动交接，样本的实际运动跨区次数不同。后续容量对照需要固定跨区轨迹或重复运行，才能把节拍波动与单项更改关联。

## 构建与回归

组合代码通过 `make verify`、`make demo`、Go 1.23 全包短测试、Python 工具测试和 `FuzzHandoffHistory`。定向测试覆盖单条重查、旧版 Ready 回退、准备 ACK 丢失、到期计时器、业务命令、V2 末批超限、成员替换及同版本冻结后的拓扑围栏。 [验证输出](phase-9-singleton-and-work-sample-verification.txt)

原生补充用例让真实目标写入整批 Ready，暂扣响应并阻止提前提交。源进程终止且租约失效后解除门控，同一在线目标通过实际 Tick 恢复原迁移 ID。测试验证权威 Epoch、新 Fence、单次公开位移和计时器保留，迟到消息与旧源写入未改变状态。同一业务命令重试及重放只产生一条持久回执。Ready 前源宕机、Ready 后源宕机、Commit 后目标宕机三个用例在测试提交 `8fc770b` 共同通过竞态执行。 [原生回归输出](phase-9-singleton-and-work-sample-verification.txt)
