# 持久 Tick 与速度输入的分段计量

2026-11-27，Apple M4、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1。测量源码为本地 `research/durable-tick-attribution` 的 `794628560efcc19cd8ea18c144ad959b6f8578cb`。仅增加有界阶段计量，沿用 V4 移交。定向竞态通过，覆盖工作索引融合读取、超限拆读、冷缓存、读取失败、幂等命令和未知结果。工具测试通过。

同一机器运行四个独立 Worker 和三个 etcd 投票成员。使用 5,000 实体、256 个运动玩家和 256 个观察者，申请时长 60 秒，目标频率 20 Hz。使用线性一致工作索引、批量观察和多边界移动。正式窗口应用操作为 10,794 次，错误为零。最慢 Worker 为 node-1，实际成功节拍 3.602 Hz。成员、正式窗口、计数与阶段均值已用两种方式验证。

| Worker | 成功 Tick Hz | 索引范围读 ms | 权威行批读 ms | 解码与合并 ms | 速度输入等锁 ms | 速度输入存储 ms | 速度输入发布 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| node-0 | 4.973 | 29.524 | 22.814 | 2.250 | 70.292 | 65.719 | 0.630 |
| node-1 | 3.602 | 29.566 | 26.907 | 2.090 | 34.268 | 65.821 | 1.131 |
| node-2 | 3.745 | 31.033 | 24.793 | 2.501 | 59.087 | 64.736 | 0.807 |
| node-3 | 4.494 | 33.374 | 27.194 | 2.796 | 103.470 | 69.102 | 0.124 |

各列为正式窗口内各自阶段的均值。范围读和权威读以存储适配器边界计时，包含存储等待、传输、分页及适配器处理。速度输入等锁同时包含实体锁和运动读锁。存储阶段包含权威决策、持久提交尝试与返回处理，发布只统计已确认且首次发布的命令。原始记录保留每阶段样本数。

node-1 的 226 次工作索引采样中，两项存储读取合计平均 56.474 ms，解码与合并另占 2.090 ms。18 Hz 的单 Tick 周期预算约 55.556 ms。该单机样本表明，仅降低应用层解码成本无法使同一输入窗达到门槛。后续需要比较减少索引读取与速度命令写入排队的成本，同时保留线性一致性、Epoch 和拓扑修订证据。 [正式窗口和投票成员证据](phase-9-tick-attribution-window.json)

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-tick-attribution \
  --scenarios mmo --workers 4 --etcd-members 3 --entities 5000 \
  --observers 256 --movers 256 --duration 60s --batch-aoi \
  --revisioned-work-index --durable-tick-parallelism 8 --world-size 4096 \
  --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 --min-worker-tick-hz 18 \
  --seed 42 --timeout 480 --mmo-distribution cross-all --parallelism 16 \
  --aoi-limit 512 --durable-handoff-batch --durable-target-commit
```
