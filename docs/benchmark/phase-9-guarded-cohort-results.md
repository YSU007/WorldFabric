# 带回执的速度命令合批

2026-11-27，Apple M4、macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1。合批实验代码为本地 `research/guarded-velocity-cohort` 的 `fb5646226a780428610395c6d661b544a0811aa5`。使用三个独立本机投票成员。发布分支已提供共享提交修订的复合日志游标。 [日志恢复契约](../architecture/persistence-recovery.md#同步提交与应用日志)

## 提交语义

按 Worker 合并不同实体的已有守卫速度命令。由原权威逻辑针对一致读取的每个实体分别验证命令、业务守卫、回执、成员和所有权。事务对成员、拓扑、基行与每条新回执做原子比较，成功时保存原来各自的回执和工作索引。同一实体的后续请求留至后批。队列容量为 64，至多合并 8 个不同实体。无额外等待凑批，只有一条可执行请求时沿用逐条路径。

CAS 明确未提交或存储限额明确拒绝时，可以原 ID 逐条重试。未知结果交由原请求对账。队列满则在提交前拒绝。竞态测试覆盖回执丢失、确认未写、负载饱和、同一实体的顺序、已取消请求及实际的 Profile 输入路径。 [定向回归](phase-9-guarded-cohort-race.txt)

## 原生存储对照

固定客户端访问当选 Leader，存储仍由三投票成员复制。每档批宽和模式采样三次，每次计量十组。每组提交相同种类的 MMO 玩家速度命令，组内 EntityID 和操作 ID 各不相同。计量排除预备和持久状态回查。回查逐条验证实际实体状态及不可变回执，同批回执共享 revision。中位数、请求数及成员已用两种方式验证。

| 每组命令 | 逐条提交 ms/组 | 合批提交 ms/组 | 逐条 KV HTTP/组 | 合批 KV HTTP/组 |
|---:|---:|---:|---:|---:|
| 1 | 10.628342 | 8.841067 | 2 | 2 |
| 4 | 36.482696 | 8.509383 | 8 | 2 |
| 8 | 91.084383 | 11.351883 | 16 | 2 |

逐条基线在受控微基准中串行执行同一组命令。正式场景有并发输入，使用实验时才会由 Worker 排队。组宽和每组时延仅表征存储路径。 [原始基准](phase-9-guarded-cohort-native.txt) · [原生成员](phase-9-guarded-cohort-native-members.json)

```sh
git worktree add --detach /tmp/dwe-guarded-cohort-research fb5646226a780428610395c6d661b544a0811aa5
cd /tmp/dwe-guarded-cohort-research
DWE_BENCH_ETCD=http://127.0.0.1:12379 GOMAXPROCS=2 \
  go test -p 1 ./internal/authority -run '^$' \
  -bench '^BenchmarkNativeGuardedVelocityBatch$' -benchmem -benchtime=10x -count=3 -v
```

仅在独立测试世界中执行。端点应位于实际当选的 Leader 并检查前后 term 和成员清单。

## 首轮本机全链路

四个 Worker、三个 etcd 投票成员、5,000 实体、256 个跨多条 Cell 边界移动的玩家及 256 个观察者。两组各运行一个申请为 60 秒的窗口，Worker 目标 20 Hz，验收 18 Hz。原配置的权威路由提示保留 1 秒，远短于每轮派发完整的这批输入所用时间。Route hint 缺失时，历史路径读取公开状态，再通过普通命令端点提交。

两组各成功完成 5,376 次正式窗口输入。Worker 的首尾抓取中，逐条对照只记录 1 次守卫入口成功响应，实验组只记录 6 次。其中 4 次在同一批，另 2 次逐条派发。最慢 Worker 分别为 3.544 和 3.323 Hz。由于触发量不足，本轮用于定位实际路由覆盖，无法分离合批的全链路成本。成功输入数、守卫端点计数及节拍已用两种方式验证。 [首次正式窗口](phase-9-guarded-cohort-initial-window.json)

## 提高入口覆盖后的本机对照

在隔离分支提交 `c0f9cfbb3ed635b989202429ce0590b0e2d9df97` 上，两组都将路由提示有效期设为 10 秒。其余参数沿用首轮。唯一组间设置为是否启用 Worker 合批。各自启动新的三投票成员，保留工作负载起止、首尾 Tick 抓取和成员证据。

| 指标 | 逐条 | 合批 |
|---|---:|---:|
| 最慢 Worker 成功 Tick Hz | 3.839 | 5.254 |
| 正式窗口输入 | 5,376 | 4,608 |
| 正式窗口应用操作 | 10,794 | 9,252 |
| 正式窗口应用错误 | 0 | 0 |
| 输入 P95 ms | 309.965 | 356.452 |
| Cluster 首尾抓取守卫入口 2xx | 4,605 | 3,658 |
| Cluster 首尾抓取守卫入口 4xx | 515 | 694 |
| Cluster 首尾抓取多项合批尝试 | 0 | 1,141 |

合批尝试包含 3,738 个请求，平均每批 3.276 条。另有 614 条走队列单项派发。没有回退或队列饱和拒绝。首尾抓取包含负载准备，正式窗口计数仅来自 Bot 的负载阶段。成员、计数、成功节拍、批宽和输入 P95 已用两种方式验证。

Worker 节拍提高的样本同时完成了更少的输入，尾部输入延迟更高。Bot 按一轮输入和观察全部完成后再推进，两个样本的实际请求强度不同。两组均低于 18 Hz 验收线。常规 Worker 保留逐条提交路径，合批保存在隔离分支。后续应在固定发出输入速率下区分存储竞争和队列等待，并核对跨区业务守卫的完整覆盖。 [正式窗口](phase-9-guarded-cohort-routed-window.json) · [四组本机投票成员](phase-9-guarded-cohort-capacity-members.json)

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-guarded-routed-control \
  --scenarios mmo --workers 4 --etcd-members 3 --entities 5000 \
  --observers 256 --movers 256 --duration 60s --batch-aoi --revisioned-work-index \
  --durable-tick-parallelism 8 --world-size 4096 --chunk-size 16 \
  --tick-hz 20 --tick-sample-ms 250 --min-worker-tick-hz 18 --seed 42 \
  --timeout 480 --mmo-distribution cross-all --parallelism 16 --aoi-limit 512 \
  --durable-handoff-batch --durable-target-commit
```

在同一隔离提交使用独立输出目录并添加 `--durable-guarded-velocity-batch` 复测合批组。
