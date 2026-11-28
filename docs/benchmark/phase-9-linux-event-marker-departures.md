# 跨区迁出标记的缺席证明

源码构建 `a1b3c7764cb04100eacdfadf72646c5588e5f05f`。源节点确认权威移交后，将有限数量的旧工作标记作为下轮探测候选。在同一个事务中读取标记总数、变化范围、成员、拓扑及这些候选键。精确键缺席可从旧集合移除该标记，复入或仍存在的标记进入完整性校验。未知删除仍触发完整分页读取。配置开关为 `event_work_marker_departures`，需要事件增量标记模式。 [工作索引契约](../architecture/durable-worker-index.md#事件驱动工作标记增量)

真实双 Worker 和 etcd 的定向测试包含持久行军抵达时的跨区迁移。普通与竞态各观察到一次探测、一次缺席证明和零次全量回读。内存回归覆盖返回原区域、等量删除与插入，以及 92 个探测的上限。 [原始测试输出](phase-9-linux-event-marker-departures-verify.txt)

## Linux 中档固定供给

Apple M4 上的 OrbStack Linux arm64，八 Worker、三个 etcd 投票成员和普通 Btrfs 卷。每组建档 11,000 实体，包含 1,000 支部队和 5,000 个摄像机。180 秒窗口每 60 秒安排一轮。两组使用相同二进制和配置，开启组额外启用迁出缺席证明，按先关闭再开启的顺序运行。两组均完成全部三轮，应用错误为零。

| 正式窗口指标 | 关闭 | 启用 |
|---|---:|---:|
| 增量读取尝试 | 28,771 | 28,732 |
| 完整标记回读 | 1,030 | 0 |
| 全量回读的标记行 | 1,413,155 | 0 |
| 精确缺席探测 / 确认 | 0 / 0 | 1,047 / 1,047 |
| 精确规范记录键 | 3,404,281 | 3,404,361 |
| 计划 / 完成轮次 | 3 / 3 | 3 / 3 |
| 行军提交 | 1,422 | 1,423 |
| 最慢成功 Tick Hz | 19.981 | 19.989 |

窗口内去掉了本组的完整标记回读。精确规范记录键数量接近，实际行军请求相差一次。关键计数和节拍已用两种方式验证。精确探测只涵盖已知迁出，仍需在 110,000 实体和更多故障域中核验实际回退率和节拍。 [容量证据](phase-9-linux-event-marker-departures.json)

## 复现

~~~sh
for variant in off on; do
    if [ "$variant" = on ]; then
        set -- --event-work-marker-departures
    else
        set --
    fi
    python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
        --output "$test_dir/departure-$variant" --mode durable-slg --slg-size intermediate \
        --work-cache-rows 16384 --event-work-marker-delta --slg-troop-parallelism 8 "$@" || break
    python3 -B tools/verify_slg_capacity.py "$test_dir/departure-$variant" \
        "$test_dir/departure-$variant-verified.json" --slg-size intermediate --slg-troop-parallelism 8 || break
done
~~~
