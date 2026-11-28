# 持久到期索引的本机对照

V5 按期限读取已到期实体及在途恢复候选。完整库存在独立循环验证范围、刷新投影及恢复旧进程权威。默认仍使用原工作采样。迁移未更改规范实体事务、原定时器 ID 或回执键。 [索引契约](../architecture/event-deadline-work-index.md)

## 中档

两组使用同一构建 `0a2823ff0735eae44cea4c430ab3ecda6475260c`。Apple M4 上的 OrbStack Linux arm64，八个 Worker、三个 etcd 3.7.1 投票成员和普通 Btrfs 卷。每组确认建档 11,000 实体，包含 1,000 个行军对象和 5,000 个摄像机。V4、Watch、锚点计划及到期移交快速准备均启用。两组只改变期限索引开关。正式窗口 180 秒。

| 指标 | 关闭 | 启用 |
|---|---:|---:|
| 完成轮次 | 3/3 | 3/3 |
| 行军提交 / 错误 | 1,427 / 0 | 1,427 / 0 |
| Bot 抵达 / 在途 | 956 / 471 | 956 / 471 |
| 最慢 Worker 成功 Tick | 19.974336 Hz | 19.959099 Hz |
| Worker Tick 失败 | 0 | 0 |
| Worker Tick 采样均值的中位数 | 2.802265 ms | 1.783714 ms |
| Worker 实体任务均值的中位数 | 1.116542 ms | 1.363391 ms |
| 正式窗口逐实体移交 / 错误 | 1,049 / 0 | 1,049 / 0 |
| 逐实体移交平均耗时 | 29.003905 ms | 35.546995 ms |
| 到期轮次尝试 / 成功 | — | 28,747 / 28,746 |
| 到期 / 恢复标记读取 | — | 1,200 / 89 |
| 保留的候选规范行 | — | 1,263 |
| 完整投影刷新尝试 / 成功 | — | 1,424 / 1,424 |
| 已观测到期结算确认 / 均值 | — | 1,200 / 61.815890 ms |

两组均通过固定供给和 18 Hz 门槛。启用组轮次采样均值的中位数下降 36.347432%，逐实体移交均值增加 22.559343%。最老到期计量来自最近有界页，观察值峰值 87.408276 ms。次数、比例和节拍已用两种方式验证。 [原始摘要](phase-9-event-deadline-linux-medium.json) · [核验记录](phase-9-event-deadline-linux-verify.txt)

## 原生故障

原生 etcd 与独立竞态 Worker 验证 V4 在线切换拒绝、停写升级、原期限与无定时器实体恢复、丢 Commit 应答后进程终止与重启。组合测试同时启用锚点计划、Watch、期限索引和目标只读激活，核对原回执和未变化的 Committed 修订。 [测试输出](phase-9-event-deadline-linux-verify.txt)

## 复现

```sh
git switch --detach 0a2823ff0735eae44cea4c430ab3ecda6475260c
for arm in off on; do
    set --
    if [ "$arm" = on ]; then set -- --event-deadline-work-index; fi
    python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
        --output "$test_dir/deadline-$arm" --mode durable-slg --slg-size intermediate \
        --work-cache-rows 16384 --event-work-marker-delta --event-work-marker-departures \
        --slg-troop-parallelism 8 --event-timer-work-cache --durable-event-timer-transfer \
        --event-settled-work-cache --event-work-marker-watch --event-anchored-plans "$@" || break
    python3 -B tools/verify_slg_capacity.py "$test_dir/deadline-$arm" "$test_dir/deadline-$arm-verified.json" \
        --slg-size intermediate --slg-troop-parallelism 8 --event-timer-work-cache \
        --durable-event-timer-transfer --event-settled-work-cache --event-work-marker-watch \
        --event-anchored-plans "$@" || break
done
```
