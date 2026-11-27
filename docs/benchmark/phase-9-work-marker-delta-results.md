# 持久工作索引的增量成员证明

2026-11-27，Apple M4、macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1。实验运行时源码 `62bfde3f79868d3f374eb9931ff02bef0c0a1859`，基于已接受的守卫路由重试版本。该候选保留 V2 工作索引模式及原权威写路径。

## 一致性契约

缓存持有某一次已完成采样的索引键和修订。后续一次线性一致 Range 读取沿用原前缀，收集此修订之后发生修改且目前仍存在的键，并取得同一读取的未过滤总数。etcd 返回的 total 包含未进入变化集合的键，截断状态针对过滤后的结果。删除键不会被这次 Range 枚举。 [etcd 协议](https://github.com/etcd-io/etcd/blob/v3.7.1/api/etcdserverpb/rpc.proto#L448-L474) · [原生 Range 实现](https://github.com/etcd-io/etcd/blob/v3.7.1/server/etcdserver/txn/range.go#L79-L150)

缓存和完整变化集合归并后是当前键集的超集。归并键数与当次全量数相等时，超集与当前键集相同，旧记录可以沿用原 marker 修订证明。同数量替换中的新键也纳入归并，因此能识别被删除的旧键。键数不等、截断或读取限额触发普通全量读取。其他故障传给 Tick，低于已观察修订的响应及畸形键均拒绝。误判或失败不推进缓存。成员缓存最多保留 8,192 个标记，单次变化查询最多 512 个键。

权威行读取、成员和拓扑比较、运动及迁移提交保持原协议。后端此模式仍扫描前缀再筛选，可以减少传输和客户端解码。 [原生适配器回归](phase-9-work-marker-delta-backend.txt) · [索引证明回归](phase-9-work-marker-delta-proof.txt)

## 原生微基准

固定客户端指向三个本机投票成员中的当选 Leader。各组合三次重复，每次测量八次采样。一个所属范围含 1,250 行，其中 64 行为需要精确取样的运动实体。替换场景在每次计量外原子移除一行并写入一个新键，保持总量。各次断言实际索引成员、权威行和读请求数。

| 工作集 | 路径 | ms/次 | Range 请求/次 | 精确读/次 | 响应正文 B/次 |
|---|---|---:|---:|---:|---:|
| 稳定成员 | 全量 | 5.381307 | 1 | 1 | 452,400 |
| 稳定成员 | 增量 | 3.298708 | 1 | 1 | 181,142 |
| 每次替换一行 | 全量 | 6.007771 | 1 | 1 | 457,935 |
| 每次替换一行 | 增量 | 6.623052 | 2 | 1 | 458,294 |

表内取各次均值的中位数，样本数、成员身份、耗时和 HTTP 正文已用两种方式验证。字节不包含 Raft 复制流量。 [原始输出](phase-9-work-marker-delta-native.txt) · [原生投票成员](phase-9-work-marker-delta-native-members.json)

在固定版本和隔离分支复现微基准。命令需要环境中已有独立的原生 etcd 实例。以当选 Leader 的客户端 URL 设置 `DWE_BENCH_ETCD`。压测工具每次创建独立回环测试环境。

```sh
git worktree add --detach /tmp/dwe-work-marker-delta 62bfde3f79868d3f374eb9931ff02bef0c0a1859
cd /tmp/dwe-work-marker-delta
go test -p 1 ./internal/authority -run '^$' \
  -bench '^BenchmarkNativeWorkMarkerChanges$' -benchmem -benchtime=8x -count=3 -v
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-work-marker-control \
  --scenarios mmo --workers 4 --etcd-members 3 --entities 5000 \
  --observers 256 --movers 256 --duration 60s --round-interval 5s \
  --max-bot-start-lag-ms 250 --batch-aoi --revisioned-work-index \
  --durable-tick-parallelism 8 --world-size 4096 --chunk-size 16 \
  --tick-hz 20 --tick-sample-ms 250 --min-worker-tick-hz 18 --seed 42 \
  --timeout 480 --mmo-distribution cross-all --parallelism 16 \
  --aoi-limit 512 --durable-handoff-batch --durable-target-commit
```

增量组需要独立输出目录并指定 `--work-marker-deltas`。

## 回环固定节奏跨区负载

本机时间 2026-11-27 至 2026-11-28。每组使用独立的三投票成员集群、四个 Worker 和 5,000 个实体，含 256 个运动实体及 256 个观察者。两组均从干净的同一源码提交构建。各运行 60 秒，每 5 秒发起一轮。两组都完成全部 12 轮，未失约、中断或超时隙。配置 20 Hz，按窗口内实际成功 Tick 计量，要求每个 Worker 达到 18 Hz。

| 指标 | 全量 | 增量 |
|---|---:|---:|
| 输入操作 | 3,072 | 3,072 |
| 应用操作 | 6,168 | 6,168 |
| 应用错误 | 0 | 0 |
| node-0 成功 Tick Hz | 15.656 | 16.737 |
| node-1 成功 Tick Hz | 7.300 | 7.166 |
| node-2 成功 Tick Hz | 7.535 | 7.400 |
| node-3 成功 Tick Hz | 7.936 | 7.800 |
| 输入 P95 ms | 290.435 | 296.482 |
| 输入 P99 ms | 345.483 | 351.045 |
| 最大轮次启动延迟 ms | 2.062 | 2.088 |

采集端记录输入延迟分位数。窗口、计数、毫秒换算、Worker 节拍及成员身份均已用两种方式验证。首尾抓取含准备阶段。期间增量尝试 8,702 次，证明成立 8,653 次，回退 49 次。该回退数只统计证明失败的查询，不能推断存储模式中任意标记修改的频率。node-1 至 node-3 的正式窗口运动批提交平均耗时为 54.850 至 57.056 ms（全量）及 58.705 至 61.100 ms（增量）。 [正式窗口](phase-9-work-marker-delta-window.json) · [发压计划](phase-9-work-marker-delta-schedules.json) · [真实投票成员](phase-9-work-marker-delta-capacity-members.json)

最慢 Worker 的节拍和输入分位数均未改善，两组均未达到发布门槛。增量实现和测试保留于 `research/work-marker-delta`。发布路径沿用 V2 全量读取，持久数据格式沿用现有契约。
