# Linux 标准 SLG 的 V4、Watch 与锚点计划组合

实际构建 `7efe12bb0ef88337f56db2ec81bc57bbcaee45d5`。Apple M4 上的 OrbStack Linux arm64，八个 Worker、三个 etcd 3.7.1 投票成员，普通 Btrfs WAL 和后端卷。在 V3 定时器缓存和到期移交快速准备的基础上启用 V4、Watch 与锚点计划。地图 4,096 × 4,096，Chunk 边长 16，Worker 目标 20 Hz，Bot 调度宽度 8。建档阶段包含短时独立回归测试。正式发压窗口独占该测试夹具。

| 指标 | 前次 V3 与快速移交 | 本次组合 |
|---|---:|---:|
| 建档确认 | 110,000 | 110,000 |
| 建档耗时 | 1,899.488 s | 1,257.502 s |
| 正式窗口 / 轮次间隔 | 180 s / 60 s | 180 s / 60 s |
| 计划 / 启动 / 完成轮次 | 3 / 2 / 1 | 3 / 3 / 2 |
| 首轮确认提交 | 10,000 | 10,000 |
| 首轮提交耗时 | 140.614 s | 88.958 s |
| 全窗提交尝试 / 确认 / 错误 | 11,498 / 11,490 / 8 | 15,014 / 15,006 / 8 |
| Bot 观察到的抵达 / 结束时在途 | 6,119 / 5,371 | 8,827 / 6,179 |
| 最慢 Worker 成功 Tick | 3.215525 Hz | 3.053658 Hz |
| Worker Tick 失败 | 0 | 0 |

首轮等量提交耗时下降 36.736090%。本次首轮总耗时 107.232 秒，后续轮次最晚启动滞后 47.233 秒。第三轮仍在行军提交时到达窗口截止，记录 8 个应用错误。固定供给与 18 Hz 节拍均未通过。两次是不同构建的实测窗口，正式阶段处理的行军及移交量有差异。次数、时间、比例和节拍已用两种方式验证。 [前次窗口](phase-9-linux-slg-standard-combined.md) · [本次摘要](phase-9-linux-slg-standard-v4-watch.json)

| Worker 工作采样 | 本次组合 |
|---|---:|
| 规范键精确读取次数，含成员和拓扑 | 36,335 |
| 已结算静止行精确读取 / 复用次数 | 11,624 / 786,634 |
| 标记 Watch 尝试 / 证明 / 回退 | 583 / 345 / 238 |
| Watch 应用变更 / 删除 | 6,245 / 1,053 |
| 增量范围回退到全量 / 返回行数 | 3 / 41,243 |
| 标记读取阶段均值范围 | 58.447–64.156 ms |
| 规范读取阶段均值范围 | 12.851–14.251 ms |
| 整体采样阶段均值范围 | 99.591–108.012 ms |
| 实体任务阶段均值范围 | 148.355–194.715 ms |
| 逐实体移交尝试 / 错误 / 平均耗时 | 9,298 / 0 / 295.750 ms |

前次窗口记录 735,518 次规范键读取和 6,740 次逐实体移交。本次规范键读取计数下降 95.059944%，并执行更多逐实体移交。读取与复用计数按样本累积。Watch 在本次窗口发生回退，标记读取时间高于前次。实体任务阶段仍为最高的 Worker 均值。 [独立核验与原始摘要哈希](phase-9-linux-slg-standard-v4-watch-verify.txt)

## 复现

~~~sh
git switch --detach 7efe12bb0ef88337f56db2ec81bc57bbcaee45d5
python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
    --output "$test_dir/slg-standard-v4-watch" --mode durable-slg --slg-size standard \
    --work-cache-rows 16384 --event-work-marker-delta --event-work-marker-departures \
    --slg-troop-parallelism 8 --event-timer-work-cache --durable-event-timer-transfer \
    --event-settled-work-cache --event-work-marker-watch --event-anchored-plans
python3 -B tools/verify_slg_capacity.py "$test_dir/slg-standard-v4-watch" \
    "$test_dir/slg-standard-v4-watch-verified.json" --slg-size standard --slg-troop-parallelism 8 \
    --event-timer-work-cache --durable-event-timer-transfer --event-settled-work-cache \
    --event-work-marker-watch --event-anchored-plans
~~~
