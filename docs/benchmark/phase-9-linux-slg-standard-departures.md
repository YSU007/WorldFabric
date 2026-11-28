# Linux 标准 SLG 迁出证明复测

构建 d9fc1a34680b517fc5a5940c475f5bbb080cbb21。Apple M4 上的 OrbStack Linux arm64，八个 Worker、三个 etcd 3.7.1 投票成员和普通 Btrfs 卷。4,096 × 4,096 地图，Chunk 边长 16，Worker 目标 20 Hz，Bot 调度并发宽度 8。启用事件工作标记增量及同修订迁出探测。建档确认 50,000 个城池、50,000 个资源点和 10,000 支部队，耗时 2,152.729 秒。

| 正式窗口指标 | 实测 |
|---|---:|
| 窗口 / 供给轮次间隔 | 180 s / 60 s |
| 计划 / 启动 / 完成轮次 | 3 / 2 / 1 |
| 首轮开始延迟 / 用时 | 1.950 ms / 146.381 s |
| 首轮行军提交 / 抵达轮询 / 摄像机投影 | 10,000 / 10,000 / 5,000 |
| 正式窗口行军提交尝试 / 确认 / 错误 | 12,215 / 12,207 / 8 |
| Bot 观察到的抵达 / 结束时在途 | 5,781 / 6,426 |
| Bot 观察到已过截止但仍在途 | 40 |
| 成功 Tick 范围 / 工程门槛 | 2.418–2.829 Hz / 18 Hz |
| 正式窗口 Worker Tick 失败 | 0 |

首轮使用 128.282 秒提交行军、15.346 秒轮询抵达、2.752 秒采集并投影摄像机。第二轮启动落后计划 86.383 秒，提交阶段达到截止时记录 8 次失败。固定供给与成功节拍均未通过。

| Worker 工作采样 | 实测 |
|---|---:|
| 增量标记尝试 / 证明 / 全量回读 | 3,740 / 3,740 / 0 |
| 迁出探测 / 精确缺席证明 | 7,284 / 7,284 |
| 变更标记 / 全量标记 | 18,717 / 0 |
| 规范读取键，含控制键 | 1,696,305 |
| 标记读取均值范围 | 48.492–50.834 ms |
| 规范读取均值范围 | 83.604–93.319 ms |
| 整体工作采样均值范围 | 165.010–176.877 ms |
| 实体任务均值范围 | 166.697–215.152 ms |

上一次排序修复构建的标准场景有 1,015 次全量回读，最慢成功节拍为 1.837 Hz。两个样本使用不同构建。此次窗口内仍有大量规范记录读取和实体任务耗时。创建数、节拍、阶段计数和供给轮次已用两种方式验证。 [前次结果](phase-9-linux-slg-standard-corrected.md) · [本次测量摘要](phase-9-linux-slg-standard-departures.json) · [独立核验与原始摘要哈希](phase-9-linux-slg-standard-departures-verify.txt)

## 复现

使用构建记录中的源码、镜像与 etcd 版本，并在隔离的本机测试环境中执行。

~~~sh
python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
    --output "$test_dir/slg-standard-departures" --mode durable-slg --slg-size standard \
    --work-cache-rows 16384 --event-work-marker-delta --event-work-marker-departures \
    --slg-troop-parallelism 8
python3 -B tools/verify_slg_capacity.py "$test_dir/slg-standard-departures" \
    "$test_dir/slg-standard-departures-verified.json" --slg-size standard --slg-troop-parallelism 8
~~~
