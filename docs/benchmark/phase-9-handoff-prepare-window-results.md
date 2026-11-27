# Phase 9 · 移交 Prepare 和 Worker 矩阵

## Prepare 持锁分解

候选 `fef7941` 在 Apple M4、macOS 26.5 arm64、Go 1.27.1、原生单成员 etcd 3.7.1 上执行。两个测试分别使用四、八个本机 Worker，5,000 个实体、256 个活动移动实体和 256 个观察者。逻辑地图 4,096 × 4,096，Chunk 边长 16，目标 Tick 20 Hz，多边界分布，负载 60 秒。工具在相同采样窗中输出分段锁等待、锁内存储工作和已有的批次阶段。数值以 Python 十进制和 JavaScript 整数两种方式复核。 [原始窗口与计数](phase-9-handoff-prepare-window.json)

| Worker 数 | 最慢 Worker 成功 Tick Hz | 逐实体任务均值 ms | Prepare 锁等待均值 ms | Prepare 锁内存储均值 ms | Ready / Commit / Activate 均值 ms |
|---:|---:|---:|---:|---:|---:|
| 4 | 13.090 | 25.716 | 3.293 | 14.258 | 14.373 / 14.802 / 7.005 |
| 8 | 12.070 | 40.918 | 2.729 | 15.567 | 16.631 / 16.369 / 7.799 |

表中各行选逐实体任务均值最高的 Worker。两个样本的源 Prepare 锁等待/锁内存储拥有分别为 371 和 539 次的同一分母。Ready、Commit、Activate 属于各自的实际阶段尝试，事件次数与 Prepare 不同。锁内存储包括请求构造、同步后端调用和结果处理。样本均低于每节点 18 Hz 的测试门槛。

阻塞注入验证 Prepare 各自的计时边界。采样工具旧格式回放及缺少可选指标的测试通过。 [定向验证](phase-9-handoff-prepare-window-verification.txt)

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-handoff-prepare --workers 4 8 \
  --scenarios mmo --entities 5000 --observers 256 --movers 256 --duration 60s \
  --batch-aoi --revisioned-work-index --durable-tick-parallelism 8 --durable-handoff-batch \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 --min-worker-tick-hz 18 \
  --seed 42 --timeout 300 --mmo-distribution cross-all --parallelism 16 --aoi-limit 512
```

## 单 Worker 与 SLG 对照

使用相同的 5,000 实体、256 个运动实体、256 个观察者和目标 20 Hz。单 Worker 多边界分布退化为世界中心虚拟边，能够验证同 Cell 模拟。它的源 Worker 外移计数为零。与多 Worker 对照时，同时使用回合完成度及每 Worker Tick 数据。

| 场景 | Worker 数 | 完成 / 计划回合 | 应用操作 / 错误 | Worker 成功 Tick Hz | 测试门槛 |
|---|---:|---:|---:|---|---|
| MMO 多边界 | 1 | 74 / 1,200 | 38,036 / 0 | 19.505 | 通过 |
| SLG 相机平移 | 1 | 794 / 1,200 | 407,698 / 0 | 19.997 | 通过 |
| SLG 相机平移 | 8 | 607 / 1,200 | 311,769 / 0 | 19.990–20.007 | 通过 |

一、八 Worker 的 SLG 窗口各确认 122 次抵达，退出时分别有 254、256 支部队在途。摄像机负载包含视野快照和抵达轮询。对应的两、四 Worker SLG 样本使用较早的提交。这里的 Worker 数量覆盖来自不同提交，适用于回环功能与负载验收，跨版本结果仅供定位。 [单 Worker 与八 Worker 原始计数](phase-9-handoff-prepare-profile-matrix.json) · [两、四 Worker 结果](phase-9-motion-journal-scale-results.md)

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-slg-pan --workers 1 8 \
  --scenarios slg --entities 5000 --observers 256 --movers 256 --duration 60s \
  --batch-aoi --revisioned-work-index --durable-tick-parallelism 8 --slg-distribution pan \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 --min-worker-tick-hz 18 \
  --seed 42 --timeout 300
```
