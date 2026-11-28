# 计时器移交从 Ready 直接提交

候选在 EventDriven Worker 中验证规范源记录、最早到期命令、回执键和目标状态，尝试从已持久化的 `TargetReady` 直接达到 `Committed`。原子成员、拓扑、规范行及回执围栏继续生效。真实 etcd 回归覆盖丢失提交响应与源租约到期时按同一 MigrationID 恢复。候选保留在研究分支。 [定向与原生结果](phase-9-event-timer-ready-contrast-verify.txt)

## Linux 中档对照

构建 `8ec8520640a1c4b6e4fd84d91ff156a6b2705c6f`。Apple M4 上的 OrbStack Linux arm64，八个 Worker、三个 etcd 3.7.1 投票成员、普通 Btrfs 卷，11,000 个实体、1,000 支部队和每轮 5,000 个摄像机。两组均启用 V3 定时器缓存、增量标记和到期移交快速准备。实验组增加 Ready 直接提交开关。每组运行固定 180 秒，间隔 60 秒，共三轮。

| 指标 | 原提交阶段 | Ready 直接提交 |
|---|---:|---:|
| 完整轮次 | 3 | 3 |
| Bot 行军尝试 / 错误 | 1,423 / 0 | 1,417 / 0 |
| Bot 观察到的抵达 | 958 | 958 |
| 逐实体移交尝试 / 错误 | 1,047 / 0 | 1,047 / 0 |
| 逐实体移交平均耗时 | 26.604 ms | 39.763 ms |
| 最慢 Worker 的成功 Tick | 19.996 Hz | 19.663 Hz |
| 首轮行军提交用时 | 2.451 s | 4.185 s |

两组均通过中档固定供给与 18 Hz 门槛。此次直接提交样本的移交耗时较长，首轮提交也变慢。计数、节拍与移交均值已用两种方式验证。 [对照摘要](phase-9-event-timer-ready-contrast.json)

## 复现

~~~sh
git switch --detach 8ec8520640a1c4b6e4fd84d91ff156a6b2705c6f
for arm in off on; do
    if [ "$arm" = on ]; then
        set -- --durable-event-timer-commit
    else
        set --
    fi
    python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
        --output "$test_dir/ready-$arm" --mode durable-slg --slg-size intermediate \
        --work-cache-rows 16384 --event-work-marker-delta --event-work-marker-departures \
        --slg-troop-parallelism 8 --event-timer-work-cache --durable-event-timer-transfer "$@" || break
    python3 -B tools/verify_slg_capacity.py "$test_dir/ready-$arm" "$test_dir/ready-$arm.json" \
        --slg-size intermediate --slg-troop-parallelism 8 \
        --event-timer-work-cache --durable-event-timer-transfer "$@" || break
done
~~~
