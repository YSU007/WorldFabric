# Linux 标准 SLG 的期限调度与只读激活

实际构建 `4aedf2a1047d4d1bb7fd822565459539b845165c`。Apple M4 上的 OrbStack Linux arm64，八个 Worker、三个 etcd 3.7.1 投票成员和普通 Btrfs WAL、后端卷。地图为 4,096 × 4,096，Chunk 边长 16。四项既有设置为 V4 缓存、Watch、到期快速准备和锚点计划。本次增加期限索引和目标只读激活。

| 指标 | 前次 V4 组合 | 本次组合 |
|---|---:|---:|
| 确认建档 | 110,000 | 110,000 |
| 建档耗时 | 1,257.502 s | 583.986 s |
| 完成发压轮次 | 2/3 | 3/3 |
| 首轮确认提交 / 耗时 | 10,000 / 88.958 s | 10,000 / 45.436 s |
| 正式窗口行军提交尝试 / 确认 / 错误 | 15,014 / 15,006 / 8 | 14,043 / 14,043 / 0 |
| Bot 观测抵达 / 窗口结束在途 | 8,827 / 6,179 | 10,662 / 3,381 |
| 最慢 Worker 成功 Tick | 3.053658 Hz | 10.025759 Hz |
| Worker Tick 失败 | 0 | 9 |
| 窗口内逐实体移交 / 错误 | 9,298 / 0 | 10,536 / 15 |
| 逐实体移交均值 | 295.750 ms | 160.309 ms |

两次使用相同的正规场景和不同构建，实际行军供给及完成量有差异。当前轮次在计划时隙内全部完成，覆盖 30,000 次到达查询、各 LOD 5,000 次摄像机观测及三次世界摄像机批量快照。固定供给通过。最慢节拍和 Worker 错误使严格验收失败。数值已用两种方式验证。 [前次证据](phase-9-linux-slg-standard-v4-watch.md) · [本次摘要](phase-9-linux-slg-standard-deadline.json) · [独立核验](phase-9-linux-slg-standard-deadline-verify.txt)

| 新增调度指标 | 本次实测 |
|---|---:|
| 期限采样成功 | 14,877 |
| 期限标记 / 恢复标记 / 保留规范候选 | 12,188 / 2,432 / 14,015 |
| 完整投影刷新成功 | 1,253 |
| 已观察到期结算确认数 / 到期至确认均值 | 12,173 / 414.136 ms |
| 采样中最近有界页的最高最老期限 | 2,356.457 ms |
| Worker 轮次采样均值的中位数 | 9.985 ms |
| Worker 实体任务均值的中位数 | 51.785 ms |

Worker 日志中的正式窗口故障为标量 Ready 请求超时。正式窗口覆盖的计数按各 Worker 的采样首尾相减。尝试在轮次开始记录，成功在结束记录，两者可跨过不同采样边缘。移交失败按每实体统计，Tick 失败按轮次统计。Bot 的原业务入口未报错，窗口末仍有在途行军。 [中档同构建隔离对照](phase-9-event-deadline-linux.md)

## 复现

```sh
git switch --detach 4aedf2a1047d4d1bb7fd822565459539b845165c
python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
    --output "$test_dir/slg-standard-deadline" --mode durable-slg --slg-size standard \
    --work-cache-rows 16384 --event-work-marker-delta --event-work-marker-departures \
    --slg-troop-parallelism 8 --event-timer-work-cache --durable-event-timer-transfer \
    --event-settled-work-cache --event-work-marker-watch --event-anchored-plans \
    --event-deadline-work-index --durable-event-timer-activation
python3 -B tools/verify_slg_capacity.py "$test_dir/slg-standard-deadline" \
    "$test_dir/slg-standard-deadline-verified.json" --slg-size standard \
    --slg-troop-parallelism 8 --event-timer-work-cache --durable-event-timer-transfer \
    --event-settled-work-cache --event-work-marker-watch --event-anchored-plans \
    --event-deadline-work-index --durable-event-timer-activation
```
