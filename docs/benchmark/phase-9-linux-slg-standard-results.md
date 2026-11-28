# Linux 标准 SLG 建档与正式供给

构建 `3b6c3429cfba221e2a8fbb34340bd6b83c1a4a92`，Apple M4 上的 OrbStack Linux arm64。三个 etcd 投票成员分别使用普通 Btrfs WAL 和后端卷，八个 Worker 共用同一持久世界。地图 4,096 × 4,096，Chunk 边长 16，Worker 目标为 20 Hz。每个 Worker 的冷缓存上限为 16,384 行，启用事件增量工作标记。计划在 180 秒内每隔 60 秒运行一次完整轮次。 [仓库夹具](phase-9-linux-slg-capacity.md#复现)

## 建档

全部 50,000 个城池、50,000 个资源点和 10,000 支部队均已确认创建，耗时 2,053.500 秒。建档阶段启用原权威接口，Worker 持续运行。在投影从 33,648 增至 37,839 的 33.849 秒窗口内，5,412 次增量读取均证明键集完整，返回 4,191 条变更标记，全量回读为零。每个 Worker 的标记读取均值范围是 5.794–8.872 ms。首轮准备阶段的相近规模窗口记录 58.475–60.330 ms。两个窗口的采样边界及实际建档速率各自独立。 [首轮准备证据](phase-9-linux-slg-setup.md)

## 正式窗口

| 指标 | 观测 |
|---|---:|
| 固定窗口 | 180 秒 |
| 计划 / 发起 / 完整轮次 | 3 / 1 / 0 |
| 行军尝试 / 确认 / 错误 | 4,384 / 4,383 / 1 |
| 抵达轮询 / 摄像机采集 | 0 / 0 |
| 最慢与最快成功 Tick Hz | 1.240 / 7.052 |
| Worker Tick 失败 | 17,630 |
| 增量读取尝试 / 证明 / 全量回退 | 21,635 / 3,813 / 192 |
| 进程资源采样 | 12 个进程，各 90 条 |

首轮行军阶段达到窗口截止。该构建的增量验证同时出现键序缺陷。持久键使用可变宽度的十六进制文本，后端按字典序返回。增量处理当时按数值单调校验，遇到同轮包含不同位宽的 ID 会拒绝读取。记录的 Tick 警告均为索引校验错误。在相同取样窗内，增量尝试减去证明与回退恰好等于全部 Worker 的失败次数。该样本未通过节拍、业务错误及实际供给门槛。它记录了故障及完整建档，无法作为修复后的规模上限。

本地 CPU 和 RSS 使用容器进程采样，覆盖三个投票成员、八个 Worker 和 Bot。创建数、行军收支、每 Worker 节拍和关键范围计数已用两种方式验证。 [窗口和资源证据](phase-9-linux-slg-standard-results.json) · [独立核验](phase-9-linux-slg-standard-verify.txt)

## 修复

定时器回归在同一采样更新实体 `f` 和 `10` 的标记，修前复现相同索引错误。修后保留键格式和字典序校验，随后按数值 EntityID 排序并检验重复。修复在原生 etcd 和竞态测试下通过。 [测试记录](phase-9-linux-slg-standard-verify.txt)

排序修复后的 110,000 实体窗口完成首轮，完整供给和成功节拍仍低于门槛。 [修复复测](phase-9-linux-slg-standard-corrected.md)

## 复现测量过的构建

使用上面的构建和同一固定镜像执行。测试只写入临时世界。

~~~sh
python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
    --output "$test_dir/slg-standard" --mode durable-slg --slg-size standard \
    --work-cache-rows 16384 --event-work-marker-delta
python3 -B tools/verify_slg_capacity.py "$test_dir/slg-standard" \
    "$test_dir/slg-standard-verified.json" --slg-size standard
~~~
