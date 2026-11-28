# 事件工作标记 Watch

以固定修订的完整集合、线性控制键及 Watch 显式进度证明同一个目标修订上的 PUT 和 DELETE。该实验保持原有标记格式、规范行读取和权威围栏。启用时仍保留范围计数和精确迁出检查作为回退。 [采样契约](../architecture/durable-worker-index.md#事件-watch-工作集)

## 本机微基准

Apple M4，Darwin arm64，Go 1.27.1 和一个本机 etcd 3.7.1 进程。两组每轮用同一形状的已提交事务替换两个标记并更新三个标记，保持前缀存量一致。计时包括对应的存储证明和响应校验。初次建档、触发更新和正式 Worker 工作不计入该测量。每组各三次测量，每次固定 32 个样本。

| 单前缀活跃标记 | 范围计数与返回变更的中位数 | 线性控制键与 Watch 证明的中位数 |
|---:|---:|---:|
| 1,375 | 2.040577 ms | 0.824766 ms |
| 13,750 | 12.748413 ms | 0.863745 ms |

中位数已用两种方式验证。定向普通、竞态和 Go 1.23 构建通过。原生进程验证同一事务的多条变更、安静前缀进度、压缩后重开、断连以及真实 SLG 跨 Worker 抵达时的迁出标记。三投票成员夹具在停止一个存储端点后，仍验证后续权威移交及其来源端标记删除。独立物理节点待验证。 [微基准原始输出](phase-9-event-marker-watch-native-bench.txt) · [定向测试输出](phase-9-event-marker-watch-native-test.txt)

## Linux 中档固定供给

Apple M4 上的 OrbStack Linux arm64，八个 Worker、三个 etcd 3.7.1 投票成员和普通 Btrfs WAL 与后端卷。构建 `c1d7eaf2fe1d9b96b1f0adc6dc7dea548c96ba1f`，两组二进制哈希相同。均建档 11,000 实体，每轮 5,000 个摄像机，三轮间隔 60 秒，正式窗口 180 秒。两组使用 V3 计时器缓存、迁出缺席证明和到期移交快速准备。

| 指标 | 原增量范围证明 | 优先 Watch 证明 |
|---|---:|---:|
| 完整轮次 | 3 | 3 |
| Bot 行军尝试 / 错误 | 1,423 / 0 | 1,424 / 0 |
| Bot 确认抵达 | 958 | 958 |
| 逐实体移交尝试 / 错误 | 1,047 / 0 | 1,047 / 0 |
| 最慢 Worker 成功 Tick | 19.992310 Hz | 19.992626 Hz |
| 标记阶段 Worker 均值范围 | 2.222–2.781 ms | 0.755–1.388 ms |
| 标记阶段八个 Worker 均值的中位数 | 2.578 ms | 1.274 ms |
| 完整采样阶段 Worker 均值范围 | 6.414–7.515 ms | 3.873–7.247 ms |
| Watch 尝试 / 证明 / 回退 | — | 28,181 / 28,180 / 1 |
| Watch 实际应用 PUT 与 DELETE / DELETE | — | 4,046 / 1,046 |

每个 Worker 的标记阶段均值均下降，中位数下降 50.586551%。两组均通过固定供给和 18 Hz 门槛。节拍、总计与中位数已用两种方式验证。该中档证据覆盖标记阶段与正常节拍，标准档全链路容量仍待验证。 [摘要与原始文件哈希](phase-9-event-marker-watch-window.json) · [独立核验](phase-9-event-marker-watch-window-verify.txt)

## 复现

使用独立的回环 etcd 测试进程。

~~~sh
DWE_BENCH_ETCD="$test_etcd_url" GOMAXPROCS=2 go test ./internal/authoritykv -run '^$' \
    -bench '^BenchmarkNativeMarkerWatch$' -benchtime=32x -count=3
go test -race ./internal/authoritykv -run '^TestEtcdPrefixWatch'
go test -race ./tests/distributed -run '^TestNativeSLG(ArrivalUsesCompleteWatchInventory|WatchRecoversAfterEtcdEndpointLoss)$'
~~~

固定供给对照使用同一历史构建及隔离的 Btrfs 测试卷。

~~~sh
git switch --detach c1d7eaf2fe1d9b96b1f0adc6dc7dea548c96ba1f
for arm in off on; do
    if [ "$arm" = on ]; then
        set -- --event-work-marker-watch
    else
        set --
    fi
    python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
        --output "$test_dir/watch-$arm" --mode durable-slg --slg-size intermediate \
        --work-cache-rows 16384 --event-work-marker-delta --event-work-marker-departures \
        --slg-troop-parallelism 8 --event-timer-work-cache --durable-event-timer-transfer "$@" || break
    python3 -B tools/verify_slg_capacity.py "$test_dir/watch-$arm" "$test_dir/watch-$arm.json" \
        --slg-size intermediate --slg-troop-parallelism 8 \
        --event-timer-work-cache --durable-event-timer-transfer "$@" || break
done
~~~
