# Linux 标准 SLG 的 V3 缓存与快速移交组合

实际构建 `6da1948b6f50b9b628859e7f9a91b20e7d1ef27f`。同一 Apple M4 的 OrbStack Linux arm64，八个 Worker、三个 etcd 3.7.1 投票成员，普通 Btrfs WAL 和后端卷。地图 4,096 × 4,096，Chunk 边长 16，Worker 目标 20 Hz，Bot 调度宽度 8。2026 年 11 月 28 日建档确认 50,000 个城池、50,000 个资源点和 10,000 支部队，耗时 1,899.488 秒。建档阶段与本机部分回归测试重叠。正式窗口独立运行。

| 正式窗口指标 | 实测 |
|---|---:|
| 窗口 / 供给轮次间隔 | 180 s / 60 s |
| 计划 / 启动 / 完成轮次 | 3 / 2 / 1 |
| 首轮用时 | 159.303 s |
| 首轮提交 / 抵达轮询 / 摄像机投影 | 10,000 / 10,000 / 5,000 |
| 正式窗口提交尝试 / 确认 / 错误 | 11,498 / 11,490 / 8 |
| Bot 观察到的抵达 / 结束时在途 | 6,119 / 5,371 |
| Bot 观察到超过截止时间的在途行军 | 37 |
| Worker 成功 Tick 范围 / 工程门槛 | 3.216–3.883 Hz / 18 Hz |
| Worker Tick 失败 | 0 |

首轮提交用时 140.614 秒，抵达轮询 16.137 秒，摄像机采集及投影 2.552 秒。第二轮启动滞后 99.303 秒，截止时记录 8 个行军提交错误。固定供给与成功节拍均未通过。

| Worker 工作采样 | 实测 |
|---|---:|
| 增量标记尝试 / 证明 / 全量回读 | 5,006 / 5,006 / 0 |
| 迁出探测 / 精确缺席证明 | 6,714 / 6,714 |
| 规范读取返回值，含控制值 | 735,518 |
| 终态、静止、无待办计时器的规范行读取次数 | 713,643 |
| 持久定时器行复用次数 | 1,661,202 |
| 标记读取均值范围 | 50.850–52.870 ms |
| 规范读取均值范围 | 31.548–43.139 ms |
| 整体采样均值范围 | 112.901–127.927 ms |
| 实体任务均值范围 | 124.716–165.003 ms |
| 逐实体移交尝试 / 错误 / 平均耗时 | 6,740 / 0 / 287.412 ms |

终态静止行占返回值的 97.0259%。计数的是读取事件，一个实体可以多次计入。总数、节拍、供给和比例已用两种方式验证。前一次独立构建记录 1,696,305 个规范读取键和最低 2.418 Hz，两次实际供给与负载时序有差异。当前到期任务成本及行军提交时长仍限制标准供给。 [前次运行](phase-9-linux-slg-standard-departures.md) · [本次测量摘要](phase-9-linux-slg-standard-combined.json) · [独立核验与原始摘要哈希](phase-9-linux-slg-standard-combined-verify.txt)

## 复现

~~~sh
git switch --detach 6da1948b6f50b9b628859e7f9a91b20e7d1ef27f
python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
    --output "$test_dir/slg-standard-combined" --mode durable-slg --slg-size standard \
    --work-cache-rows 16384 --event-work-marker-delta --event-work-marker-departures \
    --slg-troop-parallelism 8 --event-timer-work-cache --durable-event-timer-transfer
python3 -B tools/verify_slg_capacity.py "$test_dir/slg-standard-combined" \
    "$test_dir/slg-standard-combined-verified.json" --slg-size standard --slg-troop-parallelism 8 \
    --event-timer-work-cache --durable-event-timer-transfer
~~~
