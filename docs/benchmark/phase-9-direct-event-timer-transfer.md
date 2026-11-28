# SLG 到期定时器直接准备移交

启用持久 EventDriven Worker 的 `durable_event_timer_transfer` 后，首次写入把已校验到期任务的移交准备为 `Transferring`。事务核对首个到期项、未结算回执、命令效果、所有者、目标与拓扑修订。权威归属仍在已有提交阶段切换。真实双 Worker 和 etcd 的竞态测试覆盖首次事务已应用及目标 Ready 已完成时的丢响应。测试读回唯一终态、业务回执与原定时器记录。 [协议](../protocols/authority-handoff.md) · [原生及容量核验](phase-9-direct-event-timer-transfer-verify.txt)

## Linux 中档对照

使用构建 a5a41461007bdd015de9fbe8fe56840725cb1aa6、本机 Apple M4 的 OrbStack Linux arm64、八个 Worker、三个 etcd 3.7.1 投票成员和普通 Btrfs 卷。两组各初始化 11,000 个实体，启用事件标记增量和迁出探测，Bot 并发宽度为 8，定时器缓存关闭。窗口 180 秒，间隔 60 秒，每轮观察 5,000 个摄像机。

| 窗口指标 | 经典路径 | 直接准备 |
|---|---:|---:|
| 计划 / 完成轮次 | 3 / 3 | 3 / 3 |
| 行军提交 / 错误 | 1,422 / 0 | 1,423 / 0 |
| Bot 观察到的抵达 | 958 | 958 |
| 最慢成功 Tick | 19.983 Hz | 19.975 Hz |
| 标量跨区移交尝试 / 错误 | 1,047 / 0 | 1,047 / 0 |
| 标量跨区移交均值 | 38.757 ms | 28.127 ms |
| 各 Worker 实体任务均值范围 | 1.238–1.738 ms | 0.937–1.292 ms |

两组均通过固定供给和节拍门槛，正式窗口 Worker Tick 失败为零。移交均值以各 Worker 的累计移交时长差之和除以尝试数差之和。已用轮询相邻差与端点独立核算。标准档和物理集群仍待复测。 [测量摘要](phase-9-direct-event-timer-transfer.json)

~~~sh
for arm in off on; do
    if [ "$arm" = on ]; then
        set -- --durable-event-timer-transfer
    else
        set --
    fi
    python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
        --output "$test_dir/timer-direct-$arm" --mode durable-slg --slg-size intermediate \
        --work-cache-rows 16384 --event-work-marker-delta --event-work-marker-departures \
        --slg-troop-parallelism 8 "$@" || break
    python3 -B tools/verify_slg_capacity.py "$test_dir/timer-direct-$arm" \
        "$test_dir/timer-direct-$arm-verified.json" --slg-size intermediate --slg-troop-parallelism 8 "$@" || break
done
~~~
