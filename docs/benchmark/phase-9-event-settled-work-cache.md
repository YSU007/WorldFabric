# V4 已结算实体工作缓存

持久 EventDriven Worker 可显式启用 `event_settled_work_cache`。先停全部旧写者，离线完成 V4 索引回填，再用 V4 配置启动 Worker。当前实例以完整标记集合和行修订复用已结算、静止且无定时器的规范记录。默认配置继续使用原有路径。 [升级顺序与采样契约](../architecture/durable-worker-index.md#版本-4-已结算实体工作缓存) · [设计决策](../adr/0024-settled-event-work-cache.md)

## Linux 中档固定供给

Apple M4 上的 OrbStack Linux arm64，八个 Worker、三个 etcd 3.7.1 投票成员和普通 Btrfs WAL 与后端卷。两组使用相同的 `1c50e227201a2ddd8e2246bb0f261e3521b94818` 构建，均建档 11,000 实体。每轮 5,000 个摄像机，三轮间隔 60 秒，正式窗口 180 秒。两组启用 V3 定时器缓存和到期移交快速准备。此对照沿用原范围标记读取。

| 指标 | V3 定时器缓存 | 加入 V4 结算缓存 |
|---|---:|---:|
| 完整轮次 | 3 | 3 |
| Bot 行军尝试 / 错误 | 1,423 / 0 | 1,423 / 0 |
| Bot 观察到的抵达 | 958 | 957 |
| 逐实体移交尝试 / 错误 | 1,047 / 0 | 1,047 / 0 |
| 最慢 Worker 成功 Tick | 19.985527 Hz | 19.991810 Hz |
| 规范批读取请求 | 30,061 | 1,727 |
| 规范键精确读取次数，含控制键 | 1,663,752 | 6,053 |
| 已结算静止行精确读取次数 | 1,609,398 | 1,109 |
| 已结算静止行复用次数 | 0 | 1,609,297 |
| 规范读取阶段八个 Worker 均值的中位数 | 2.713 ms | 0.110 ms |
| 整体采样阶段八个 Worker 均值的中位数 | 6.915 ms | 4.229 ms |

两组均通过固定供给和 18 Hz 门槛。规范键读取下降 99.636184%。行指标按每轮读取或复用累计。计数、节拍和下降比例已用两种方式验证。该结果覆盖中档工作集，标准档与真实物理节点仍待验收。 [摘要与原始证据哈希](phase-9-event-settled-work-cache.json)

原生进程竞态验证在线升级拒绝、V4 发布后拒绝 V3 准入、旧写者失去围栏、新实例复用原终态行及升级前的原计时器只结算一次。与 Watch 组合的竞态用例还确认源端看到该次迁出的标记删除。 [核验和测试输出](phase-9-event-settled-work-cache-verify.txt)

## 复现

~~~sh
git switch --detach 1c50e227201a2ddd8e2246bb0f261e3521b94818
for arm in off on; do
    if [ "$arm" = on ]; then
        set -- --event-settled-work-cache
    else
        set --
    fi
    python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
        --output "$test_dir/settled-$arm" --mode durable-slg --slg-size intermediate \
        --work-cache-rows 16384 --event-work-marker-delta --event-work-marker-departures \
        --slg-troop-parallelism 8 --event-timer-work-cache --durable-event-timer-transfer "$@" || break
    python3 -B tools/verify_slg_capacity.py "$test_dir/settled-$arm" "$test_dir/settled-$arm.json" \
        --slg-size intermediate --slg-troop-parallelism 8 \
        --event-timer-work-cache --durable-event-timer-transfer "$@" || break
done
~~~
