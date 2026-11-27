# Phase 9 · 分批几何拓扑后的 MMO 持续负载

运行提交 `2825a12adcedac31795467727ab9cab672645077`。本机 Apple M4、macOS 26.5 arm64、Go 1.27.1、原生单成员 etcd 3.7.1、两个回环 Worker。对照为相同参数的上一轮样本。负载期间没有执行拓扑变更。 [上一轮结果](phase-9-staged-failover-mmo-gate.md)

| 观测 | 本轮 |
|---|---:|
| 完成 / 计划回合 | 133 / 1,200 |
| 应用操作 / 错误 | 34,314 / 0 |
| Worker 成功 Tick Hz | 19.144 / 15.689 |
| 负载窗口内 Worker Tick 失败 | 0 / 0 |

要求每个 Worker 达到 18 Hz。第二个 Worker 未通过。两次样本的调度结果、跨区频次和系统状态可能影响频率，暂无单变量对照将变化归因到某个优化。应用计数按操作分组与每回合操作数核对。成功频率分别用 Python 十进制与 JavaScript 对原始首尾采样计算。结果还保留延迟分位数和批量移交各阶段前后计数。 [报告与计数器](phase-9-bounded-geometry-mmo-gate.json)

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-bounded-geometry-mmo --workers 2 \
  --scenarios mmo --entities 1000 --observers 128 --movers 128 --duration 60s \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --mmo-distribution cross \
  --seed 42 --batch-aoi --aoi-limit 512 --parallelism 16 \
  --tick-sample-ms 250 --min-worker-tick-hz 18 \
  --revisioned-work-index --durable-tick-parallelism 8 --durable-handoff-batch
```
