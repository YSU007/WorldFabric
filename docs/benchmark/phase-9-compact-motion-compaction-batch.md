# 紧凑运动页的十分钟压缩批量对照

同一构建 `833610db539bb7dc5dbc3eb6a8323a1c1c78c387` 在本机 OrbStack Linux arm64 串行运行两组。每组使用八个 Worker、三个 etcd 3.7.1 投票成员、新建普通卷和 30 秒 MVCC 保留。工作负载为 10,000 实体、1,000 个运动者、1,000 个观察者、20 Hz 目标 Tick、5 秒发压时隙。均启用固定独立权威、紧凑运动页、工作标记增量和 leader 优先读。各投票成员实参确认两组按默认批量和 250 批量启动。 [复算、切片与采样摘要](phase-9-compact-motion-compaction-batch.json)

| 观测项 | 默认批量 1,000 | 批量 250 |
|---|---:|---:|
| 完成轮次 | 120/120 | 120/120 |
| 实发输入 | 120,000 | 120,000 |
| 应用错误／Worker Tick 失败 | 0／0 | 0／0 |
| 超出发压时隙的轮次 | 1 | 21 |
| 最大轮次启动延迟 | 513.123721 ms | 1,410.516947 ms |
| 最慢 Worker 全窗成功 Tick | 18.267550 Hz | 15.936688 Hz |
| 最后一分段最低成功 Tick | 17.457609 Hz | 14.598679 Hz |
| 输入 P99 | 118.404467 ms | 157.149066 ms |
| Leader 数据库压缩批次观测数 | 2,180 | 8,347 |
| Leader 数据库批次暂停 P99 桶 | (16, 32] ms | (16, 32] ms |
| Leader 数据库批次暂停累计 | 19,942 ms | 71,371 ms |
| Leader 数据库压缩总耗时累计 | 43,669 ms | 162,809 ms |
| 固定供给与全窗节拍联合门槛 | 未通过 | 未通过 |

默认批量组通过 18 Hz 全窗门槛，发压时隙验收失败。250 组同时触发时隙和节拍门槛。两组严格资格核验均返回失败，表中保留诊断结论。各组 Leader 的压缩总耗时各有 20 条样本。批量 250 组压缩批次更多，单批 P99 处于同一统计桶，整体数据库压缩耗时更高。同一固定诊断节点 `node-5`，最后一分钟 Tick 锁平均等待由默认组的 10.972610 ms 升至 250 组的 16.403261 ms。该结果覆盖一次本机串行对照。 [统计边界](methodology.md#区分本机进程与存储开销) · [etcd 批次循环](https://github.com/etcd-io/etcd/blob/v3.7.1/server/storage/mvcc/kvstore_compaction.go#L38-L89)

用 Bot 报告和调度记录对账供给，以首末差及相邻增量核对 Tick、观察计数及累积时间，用两种分位秩方法复算暂停桶。上述计算已用两种方式验证。输入 P99 采用 Bot 报告值。领导角色在每个样本内稳定。全窗结果和部分一分钟区间的波动需随本机发布判断保留。 [先前通过的窗口](phase-9-compact-velocity-capacity.md)

## 复现

在同一个干净检出中运行两次。每组使用新输出目录，第二次两个命令均追加 `--etcd-compaction-batch-limit 250`。

```sh
python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$etcd_linux_arm64" \
  --output "$trial_dir" --mode durable-cross-10k --mmo-duration-seconds 600 \
  --etcd-retention-seconds 30 --etcd-quota-backend-bytes 6442450944 \
  --etcd-leader-read-preference --durable-sticky-ownership --compare-motion-pages \
  --sticky-motion-pages --sticky-motion-marker-delta

python3 -B tools/verify_wal_media.py "$trial_dir" "$trial_dir/verified.json" A1 \
  --mode durable-cross-10k --mmo-duration-seconds 600 \
  --durable-sticky-ownership --compare-motion-pages --sticky-motion-pages \
  --sticky-motion-marker-delta
```

严格核验失败时，仍可从场景目录的 `worker-cadence.json`、`bot-schedule.json`、`worker-ticks.jsonl` 及 `resource-samples.jsonl` 提取带区间的诊断数据。
