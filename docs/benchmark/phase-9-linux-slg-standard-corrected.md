# Linux 标准 SLG 排序修复复测

构建 `7f82efa0bfc0bb43c124825e9d3bf802ab67f423`。同一台 Apple M4 和 OrbStack Linux arm64，三个 etcd 投票成员、普通 Btrfs 卷和八个 Worker。测试世界使用 4,096 × 4,096 地图、16 的 Chunk 边长和 20 Hz 目标。冷缓存为 16,384 行，启用增量标记，Bot 使用 8 个并发槽。建档确认 50,000 个城池、50,000 个资源点和 10,000 支部队，耗时 2,036.442 秒。

## 正式窗口

| 观测 | 结果 |
|---|---:|
| 固定供给窗口 / 轮次间隔 | 180 s / 60 s |
| 计划 / 启动 / 完成轮次 | 3 / 2 / 1 |
| 首轮开始延迟 / 用时 | 1.251 ms / 146.647 s |
| 首轮行军 / 抵达轮询 / 摄像机投影 | 10,000 / 10,000 / 5,000 |
| 首轮行军 / 轮询 / 采集和投影用时 | 129.048 / 15.030 / 2.568 s |
| 全窗行军尝试 / 确认 / 错误 | 12,180 / 12,172 / 8 |
| Bot 观测抵达 / 结束时本地在途 | 5,819 / 6,353 |
| 观测到已过截止但仍在途 | 72 |
| 成功 Tick 范围 / 门槛 | 1.837–2.338 Hz / 18 Hz |
| Worker Tick 失败 | 0 |

次轮在首轮后启动，开始已比计划晚 86.648 秒。它在提交第二批行军时达到窗口截止，记录 8 次错误。正式窗口内每个 Worker 的失败计数为零，日志中没有索引顺序错误。服务释放阶段记录了两条成员退出相关警告。固定供给及节拍门槛均未通过。旧窗口还使用不同的串行 Bot 设置，两个样本可分别证明问题及修复后现状。 [修复前证据](phase-9-linux-slg-standard-results.md)

## Worker 成本

| Worker 阶段 | 均值范围 ms |
|---|---:|
| 工作采样 | 209.523–233.804 |
| 工作标记读取 | 103.937–123.088 |
| 权威规范行读取 | 70.370–77.796 |
| 解码和合并 | 31.110–32.629 |
| 实体任务 | 201.030–288.585 |
| 发布 | 15.738–18.397 |

3,001 次增量尝试包含 1,986 次证明和 1,015 次回退，按两条路径共返回 17,983 条变更标记和 13,956,844 条全量标记。三个投票成员、八个 Worker 和 Bot 各有 90 条进程资源样本。创建数、节拍、阶段均值和运行计数已用两种方式验证。 [负载和进程摘要](phase-9-linux-slg-standard-corrected.json) · [独立核验输出](phase-9-linux-slg-standard-corrected-verify.txt)

## 复现

~~~sh
python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
    --output "$test_dir/slg-standard-corrected" --mode durable-slg --slg-size standard \
    --work-cache-rows 16384 --event-work-marker-delta --slg-troop-parallelism 8
python3 -B tools/verify_slg_capacity.py "$test_dir/slg-standard-corrected" \
    "$test_dir/slg-standard-corrected-verified.json" --slg-size standard --slg-troop-parallelism 8
~~~
