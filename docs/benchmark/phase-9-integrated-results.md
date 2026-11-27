# Phase 9 · 集成复测

Apple M4、32 GiB、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1。回环测试使用最终实现 `0b7a3c7`，各案例部署独立 Worker 进程和一个独立的本机 etcd。在 4096 × 4096 地图内放置 48 个实体、8 个观察者和 8 个 movers，Chunk 边长 16，模拟节拍 20 Hz，发压窗口 3 秒，种子 42。每个场景采集一次，本机 `GOMAXPROCS=4`。

## 持久 Mesh

启用作用域索引和批量观察。MMO 跨 Cell 移动，观察上限为 512 项。SLG 使用摄像机平移。回合按墙钟发起，已经开始的回合继续到结束。

| 场景 | Worker 数 | 完成回合 / 计划回合 | 成功操作 | 操作错误 |
|---|---:|---:|---:|---:|
| MMO | 1 | 36 / 60 | 648 | 0 |
| MMO | 2 | 24 / 60 | 432 | 0 |
| MMO | 4 | 8 / 60 | 144 | 0 |
| MMO | 8 | 14 / 60 | 252 | 0 |
| SLG | 1 | 60 / 60 | 1,028 | 0 |
| SLG | 2 | 60 / 60 | 1,028 | 0 |
| SLG | 4 | 60 / 60 | 1,028 | 0 |
| SLG | 8 | 60 / 60 | 1,028 | 0 |

首次 4 Worker MMO 样本有一次 `entity not found`，来自跨 Cell 观察帧缺少迁移中的观察者。代码随后增加活动会话的权威查询回退，并以相同配置复测完整矩阵。操作数、帧构建、失败前样本和每操作分位数保留在原始报告。MMO 在当前配置和串行发压器下未达到 20 Hz。这些结果覆盖单主机的独立进程。

```sh
GOMAXPROCS=4 tools/capacity.py --output /tmp/dwe-scoped-retake --workers 1 2 4 8 \
  --scenarios mmo slg --entities 48 --observers 8 --movers 8 --duration 3s \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --mmo-distribution cross \
  --slg-distribution pan --seed 42 --timeout 180 --batch-aoi --aoi-limit 512 --scoped-work-index
```

## 本地持续负载

相同版本用 8 个进程内 Cell 运行 10,000 个实体、1,000 个 MMO 观察者及 1,000 个 movers 的行走场景。20 Hz、1 分钟窗口内完成计划中的 1,200 回合，实际 59.969 秒，累计 2,401,200 项成功操作，错误为零。观察 P99 为 0.023 ms，Profile Tick P99 为 1.898 ms，节拍滞后 P99 为 2.091 ms。观察按独立查询，每个观察者最多返回 512 项。

```sh
GOMAXPROCS=4 go run ./cmd/bot -scenario mmo -distribution walk   -entities 10000 -observers 1000 -movers 1000 -cells 8 -size 4096   -chunk-size 16 -tick-hz 20 -duration 1m -seed 42 -aoi-limit 512
```

整个矩阵和持续负载的操作计数已用 Python 和 jq 两种方式验证。

[原始样本](phase-9-integrated-run.json)
