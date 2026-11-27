# Phase 9 · 同 Cell 运动、回执回放与容量复测

## 原生运动基准

在 Apple M4、macOS 26.5 arm64、Go 1.27.1、原生单成员 etcd 3.7.1 上顺序运行。对照提交 `1830d51` 只添加阶段计量，运行时等同 `e1d44d3`。候选提交 `503a70f` 同时用于容量复测。每次运行包含 128 条活跃运动记录和 872 条有修订证明的冷记录。每组测三次，每次固定 10 轮。中位数已用 Python 十进制统计和 awk 最值剔除两种方式验证。 [原始基准与原生事务限制](phase-9-motion-journal-native.txt)

| 每 Tick 基准指标 | 对照中位数 | 候选中位数 |
|---|---:|---:|
| KV HTTP 请求 | 6 | 5 |
| 总耗时 | 25.263 ms | 20.770 ms |
| 运动提交阶段 | 17.647 ms | 13.529 ms |
| 分配字节 | 4,428,301 | 4,397,185 |
| 分配次数 | 16,093 | 15,949 |

同 Cell 的 128 次纯运动提交由 3 次写事务减为 2 次。事务比较与写入各自限制在 96 项，且检查编码字节预算。默认配置下每次最多合入 64 个实体。每个实体的原修订与拓扑、成员证明仍由同一事务比较。原生 etcd 使用 `--max-txn-ops=40` 时明确拒绝 64 行写入。Worker 将该事务拆为两批各 32 行，核对每实体版本只增长一次。通用拒绝和未知结果不触发拆批。

```sh
GOMAXPROCS=4 DWE_BENCH_ETCD=http://127.0.0.1:2379 go test ./internal/meshnode \
  -run '^$' -bench '^BenchmarkDurableWorkTick$' -benchtime=10x -count=3 -benchmem
```

## 5,000 实体持续回环

各运行用同一主机上的独立 Worker 进程和单成员 etcd。逻辑地图 4,096 × 4,096，Chunk 边长 16，256 个运动实体、256 个观察者，正式负载 60 秒，Worker 配置 20 Hz。门槛要求所有 Worker 的成功 Tick 至少 18 Hz，采样覆盖至少八成且正式窗内无采样错误。成功频率分别用 Python 十进制和 JavaScript 整数核对，应用操作数从操作分组与回合复核。 [原始报告与计数器](phase-9-motion-journal-scale-load.json)

| 场景 | Worker 数 | 完成 / 计划回合 | 操作 / 错误 | Worker 成功 Tick Hz | 门槛 |
|---|---:|---:|---:|---|---|
| MMO 集中跨区 | 2 | 75 / 1,200 | 38,550 / 0 | 19.802 / 14.261 | 未过 |
| MMO 集中跨区 | 4 | 76 / 1,200 | 39,064 / 0 | 19.699 / 14.791 / 20.000 / 20.017 | 未过 |
| SLG 摄像机平移 | 2 | 793 / 1,200 | 407,193 / 0 | 20.007 / 20.007 | 通过 |
| SLG 摄像机平移 | 4 | 700 / 1,200 | 359,480 / 0 | 19.993 / 19.993 / 20.010 / 20.010 | 通过 |

`cross` 把活跃玩家集中在首条最长公共 Cell 边，额外 Worker 分担其余 Cell 的背景实体。单次固定样本的 Worker Tick 频率和实际客户端回合分别报告。SLG 两 Worker 样本观察到 128 次抵达，四 Worker 样本观察到 124 次抵达。两者采样结束时各有 256 支部队在途。阶段计数器前后快照含准备阶段，正式负载的 Tick 结论使用时间窗内单独取样。

各取一个主要发压阶段。MMO 输入阶段含每轮分发和并发等待，SLG 摄像机快照阶段含共享取景。

| 场景 | Worker 数 | 阶段 | P50 ms | P95 ms | P99 ms | P99.9 ms |
|---|---:|---|---:|---:|---:|---:|
| MMO | 2 | 输入阶段 | 783.705 | 914.516 | 983.363 | 983.363 |
| MMO | 4 | 输入阶段 | 759.148 | 890.735 | 979.385 | 979.385 |
| SLG | 2 | 摄像机快照 | 13.880 | 16.909 | 21.283 | 31.125 |
| SLG | 4 | 摄像机快照 | 15.456 | 19.540 | 25.931 | 36.653 |

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-scale-mmo --workers 2 4 \
  --scenarios mmo --entities 5000 --observers 256 --movers 256 --duration 60s \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --mmo-distribution cross \
  --seed 42 --batch-aoi --aoi-limit 512 --parallelism 16 \
  --tick-sample-ms 250 --min-worker-tick-hz 18 \
  --revisioned-work-index --durable-tick-parallelism 8 --durable-handoff-batch

GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-scale-slg --workers 2 4 \
  --scenarios slg --entities 5000 --observers 256 --movers 256 --duration 60s \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --slg-distribution pan \
  --seed 42 --batch-aoi --tick-sample-ms 250 --min-worker-tick-hz 18 \
  --revisioned-work-index --durable-tick-parallelism 8
```

## 固定快照回执回放

`worldctl journal` 通过 HTTP 范围请求读取固定快照。用不同键顺序提交历史记录，验证归并后的提交顺序和游标。压缩、在快照期间新增提交、空续页、重复修订、文件权限、回调取消与磁盘目录故障分别覆盖。 [恢复契约](../architecture/persistence-recovery.md#同步提交与应用日志)

```sh
DWE_TEST_JOURNAL_ETCD=http://127.0.0.1:2379 go test -race -count=2 -v \
  ./internal/authority ./internal/authoritykv \
  -run '^(TestPagedJournal|TestJournalDoesNotDeliver|TestEtcdSnapshotPage|TestNativeJournalReadsStableSnapshotWhileNewReceiptCommits|TestNativeEtcdSnapshotPageReportsCompaction)'
DWE_TEST_JOURNAL_ETCD=http://127.0.0.1:2379 go test ./internal/authority \
  -run '^$' -bench '^BenchmarkNativeJournalReplay$' -benchtime=1x -count=1 -benchmem
```

原生 etcd 基准写入 8,192 条摘要回执，使键序与提交顺序相反。每个分支测量一次，准备写入排除在计时外。全量与尾部游标均确认完整的交付数量和最终修订。两者读取同一数量的页。分配字节是单次回放的累计分配量。 [原始基准输出](phase-9-motion-journal-native.txt)

| 样本 | 回放条数 | 页数 | 耗时 ms | 分配字节 |
|---|---:|---:|---:|---:|
| 全量 | 8,192 | 128 | 119.325 | 23,060,856 |
| 最后 128 条 | 128 | 128 | 51.319 | 10,676,096 |

Linux Compose 使用同提交构建的管理镜像、两个 Worker 和三个 etcd 成员。一个客户端命令把实体移到东 Cell，随后提交 65 次私有组件更新。具有独立可写暂存目录的只读管理容器导出 66 条回执。停止一个 etcd 成员后，保存的 revision 游标续读 3 条，内容与全量结果的末 3 条一致。Python 逐条比对与 jq 集合和前后顺序核对均通过。 [Linux Compose 验收记录](phase-9-journal-compose.txt)

## SLG 持久任务成批恢复

用真实单成员 etcd 和两个 Worker 安排 64 支部队的持久计划。逐条核对同一绝对截止时刻，终止现权威并在另一 Worker 仍就绪时确认已逾期的权威状态尚未消费。重新启动原节点后，以 25 ms 间隔线性读取权威快照。比较每条状态修订、Epoch、Fence、目标位置、计划与到期操作回执。再次重启，复核事务日志没有新增结算。采样数据含首次观察时的进程调度、快照读取和观察等待。量测用于本机恢复验收。

两次竞态运行均确认所有 64 条任务完成，放行前后每实体各一个计划回执和一个抵达回执。下表由原始观察数组及墙钟时间分别核对。P50、P95 和 P99 使用最近秩。 [原始故障与计时输出](phase-9-motion-journal-native.txt)

| 样本 | 停机时逾期 / 恢复后抵达 | 重启到首条确认 ms | 重启到末条确认 ms | 截止到观测 P50 / P95 / P99 ms |
|---|---:|---:|---:|---:|
| 1 | 64 / 64 | 119.571 | 361.632 | 309.224 / 436.476 / 456.096 |
| 2 | 64 / 64 | 122.916 | 386.810 | 319.140 / 459.837 / 459.837 |

```sh
go test -race -count=2 -v ./tests/distributed -run '^TestSLGOverdueCohortRecoversAfterWorkerRestart$'
```


## 构建与回归

候选 `fe5ccfe` 通过 `make verify`、`make demo`、Go 1.23 全包短测、Python 工具测试和 `FuzzHandoffHistory`。 [验证原始输出](phase-9-motion-journal-verification.txt)
