# 持久 SLG 定时器工作缓存

版本 3 的 Marker 写入契约允许 Worker 从完整的标记快照复用定时器行。任意到期执行仍重新读取规范记录并在当前成员、拓扑、实体和回执围栏下提交。源节点保留迁出标记缺席探测。 [读取契约](../architecture/durable-worker-index.md#版本-3-定时器工作缓存)

实际双 Worker 和原生 etcd 测试覆盖 V3 新世界跨区抵达，以及正在行军的 V2 世界离线切换到 V3。切换后同 Cell 新实例恢复绝对定时器，Worker 指标观测到复用，随后单次跨区提交。普通和竞态均通过。内存回归覆盖回填响应丢失、旧 Worker 并发准入、同版本实体重排和取消定时器、运动停止、进行中与终态迁移，以及缓存拷贝。

## 原生微基准

Apple M4，darwin/arm64，Go 1.27.1，单进程原生 etcd 3.7.1。同一构建在两个隔离命名空间分别运行 V2 和 V3。每组有 1,250 条工作记录，其中 250 条持有未来定时器。每组执行三轮，每轮采样十次，取各轮均值的中位数。

| 指标 | V2 | V3 |
|---|---:|---:|
| 成功工作采样 ms/op | 17.243308 | 4.031688 |
| 规范读取键/op，含必要的控制键 | 252 | 0 |
| 复用定时器行/op | 0 | 250 |
| 后端事务/op | 4 | 1 |
| 响应 B/op | 762,920 | 1,267 |
| Go 堆分配 B/op | 5,608,945 | 2,851,570 |
| Go 堆分配次数/op | 9,694 | 6,698 |

V3 仍通过一个只读事务取得计数、增量标记和控制围栏。工作快照和到期授权保持同一个合并验证规则。中位数和请求数已用两种方式验证。 [原生基准输出](phase-9-event-timer-work-cache-native.txt)

~~~sh
DWE_BENCH_ETCD=http://127.0.0.1:2379 go test ./internal/authority -run '^$' \
    -bench '^BenchmarkNativeTimerWorkCache$' -benchtime=10x -count=3
~~~

## Linux 中档固定供给

两组使用构建 a64b3f21708d762f2007ce07603b31e12d3308bf、八个 Worker、三个 etcd 投票成员与本机 Btrfs 卷。每组初始化 11,000 个实体，每轮 5,000 个摄像机，窗口 180 秒，轮次间隔 60 秒。两组均使用事件标记增量和迁出探测。Bot 行军并发宽度为 8。

| 窗口指标 | 关闭缓存 | 启用缓存 |
|---|---:|---:|
| 计划 / 完成轮次 | 3 / 3 | 3 / 3 |
| 行军提交 / 错误 | 1,423 / 0 | 1,423 / 0 |
| 抵达轮询 / 摄像机投影 | 3,000 / 15,000 | 3,000 / 15,000 |
| 最慢成功 Tick | 19.989 Hz | 19.971 Hz |
| 规范读取键，含控制键 | 3,403,519 | 1,665,638 |
| 定时器行复用 | 0 | 1,737,043 |
| 迁出缺席证明 / 完整回读 | 1,047 / 0 | 1,047 / 0 |
| 各 Worker 规范读取均值范围 | 5.200–6.725 ms | 2.349–3.730 ms |
| 各 Worker 整体采样均值范围 | 9.767–11.806 ms | 6.426–9.248 ms |

正式窗口两组均通过 18 Hz 和固定供给门槛，Worker Tick 失败均为零。每组获得相同的 958 次已观测抵达。开启组的工作采样读取成本下降，实体任务与端到端容量需要标准档与物理节点复测。原始请求计数、节拍与轮次已用两种方式核验。 [容量摘要](phase-9-event-timer-work-cache.json) · [独立核验与原生测试](phase-9-event-timer-work-cache-verify.txt)

~~~sh
for arm in off on; do
    if [ "$arm" = on ]; then
        set -- --event-timer-work-cache
    else
        set --
    fi
    python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
        --output "$test_dir/timer-cache-$arm" --mode durable-slg --slg-size intermediate \
        --work-cache-rows 16384 --event-work-marker-delta --event-work-marker-departures \
        --slg-troop-parallelism 8 "$@" || break
    python3 -B tools/verify_slg_capacity.py "$test_dir/timer-cache-$arm" \
        "$test_dir/timer-cache-$arm-verified.json" --slg-size intermediate --slg-troop-parallelism 8 "$@" || break
done
~~~
