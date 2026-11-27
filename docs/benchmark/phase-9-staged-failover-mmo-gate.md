# Phase 9 · 分批接管更新后的 MMO 持续节拍

代码采样提交 `9b4a799c5b9fbe4ca82de474c7cf712ff55e01ff`。Apple M4，macOS 26.5 arm64，Go 1.27.1，原生 etcd 3.7.1。两个 Worker 和负载程序在同一主机的回环网络。该次为正常运行负载。

场景沿用已记录的集中跨区负载。1,000 实体，128 个移动者和 128 个观察者，20 Hz 目标 Tick，60 秒负载，Worker 并行度 8，客户端并行度 16。启用 V2 索引、批量 AOI 和纯运动交接合批。 [前次持续负载](phase-9-fused-preparation-results.md#持续负载)

| 观测 | 结果 |
|---|---:|
| 完成 / 计划回合 | 151 / 1,200 |
| 应用操作 / 错误 | 38,958 / 0 |
| Worker 成功 Tick Hz | 19.681 / 16.853 |
| 负载窗口内 Worker Tick 失败 | 0 / 0 |

两个 Worker 的成功 Tick 频率需分别达到 18 Hz。该次运行的第二个 Worker 为 16.853 Hz，门槛未通过。应用统计以各操作分组和每回合固定操作数分别核对。频率用 Python 十进制核算，并用 JavaScript 按原始首尾样本的抓取时间中点独立计算。原始报告另含延迟分位数及采样覆盖率。 [报告、节拍和计数器首尾样本](phase-9-staged-failover-mmo-gate.json)

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-staged-ha-mmo --workers 2 \
  --scenarios mmo --entities 1000 --observers 128 --movers 128 --duration 60s \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --mmo-distribution cross \
  --seed 42 --batch-aoi --aoi-limit 512 --parallelism 16 \
  --tick-sample-ms 250 --min-worker-tick-hz 18 \
  --revisioned-work-index --durable-tick-parallelism 8 --durable-handoff-batch
```
