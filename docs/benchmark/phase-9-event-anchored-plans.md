# SLG 基于当前锚点提交行军计划

`event_anchored_plans` 为持久 EventDriven Worker 的本地计划入口。投影位置作为查找提示。一批精确读取核对规范实体、回执、成员与拓扑，按规范位置判断是否满足本 Cell 条件。提交比较相同围栏，并原子写入实体、定时器组及回执。旧位置、过期迁移或跨区命令由原入口处理。提交结果未知时，按原请求 ID 与摘要查询持久回执。开关默认关闭。 [Profile 契约](../architecture/slg-profile.md#锚点计划提交)

## Linux 中档固定供给

Apple M4 上的 OrbStack Linux arm64，八个 Worker、三个 etcd 3.7.1 投票成员及普通 Btrfs WAL 与后端卷。同一构建 `041172705c3e63595dfb2e97eb59ff1a8a533f2a`，每组建档 11,000 实体，每轮 5,000 个摄像机，三轮间隔 60 秒，正式窗口 180 秒。两组启用 V3 定时器缓存和到期移交快速准备，单独比较锚点入口。

| 指标 | 原计划入口 | 锚点计划入口 |
|---|---:|---:|
| 完整轮次 | 3 | 3 |
| 首轮确认计划 / 错误 | 1,000 / 0 | 1,000 / 0 |
| 首轮行军提交阶段 | 2.539 s | 1.894 s |
| 全窗行军尝试 / 错误 | 1,423 / 0 | 1,427 / 0 |
| Bot 观察到的抵达 | 958 | 956 |
| 行军提交 P50 | 21.314 ms | 14.899 ms |
| 行军提交 P99 | 37.053 ms | 39.605 ms |
| 最慢 Worker 成功 Tick | 19.997598 Hz | 19.993413 Hz |
| 锚点入口确认提交 / 回退 / 错误 | — | 1,427 / 0 / 0 |

首轮相同供给下提交阶段缩短 25.391270%。全窗实发行军量和抵达观察有小幅差异，两组均通过固定供给和 18 Hz。节拍、次数与首轮下降百分比已用两种方式验证。标准档仍需测量。 [摘要与原始证据哈希](phase-9-event-anchored-plans.json)

定向测试验证等效提交从三次精确读降到一次，继续执行一次原子写。竞态用例覆盖回执、陈旧锚点、冻结、定时器预算与并发成员或拓扑变更。真实 etcd 组合测试验证打开 V4、Watch 和快速准备后，锚点计划持久提交、到期跨 Worker 移交及来源标记删除。 [核验和测试输出](phase-9-event-anchored-plans-verify.txt)

## 复现

~~~sh
git switch --detach 041172705c3e63595dfb2e97eb59ff1a8a533f2a
for arm in off on; do
    if [ "$arm" = on ]; then
        set -- --event-anchored-plans
    else
        set --
    fi
    python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
        --output "$test_dir/anchored-$arm" --mode durable-slg --slg-size intermediate \
        --work-cache-rows 16384 --event-work-marker-delta --event-work-marker-departures \
        --slg-troop-parallelism 8 --event-timer-work-cache --durable-event-timer-transfer "$@" || break
    python3 -B tools/verify_slg_capacity.py "$test_dir/anchored-$arm" "$test_dir/anchored-$arm.json" \
        --slg-size intermediate --slg-troop-parallelism 8 \
        --event-timer-work-cache --durable-event-timer-transfer "$@" || break
done
~~~
