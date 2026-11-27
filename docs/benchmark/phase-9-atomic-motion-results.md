# Phase 9 · 固定 Tick 运动事务

基线代码为 `c31008289733efebabeac80b8a55d410fb88afc1`。仅合并跨 Cell 准备事务的版本为 `289e2e5ee68451d7a3c5a9d0572ede87d96a4c4b`。包含同 Cell 事务调整的版本为 `27a4ebd96b84c4e38cceadfe4ccd59023eac97f0`。两组微基准在 Apple M4、macOS 26.5 arm64、Go 1.27.1、原生单成员 etcd 3.7.1 上串行执行。每组运行五次，每次固定 12 轮。中位数通过 Python 与排序分别核对。 [原始基准与故障测试](phase-9-atomic-motion-native.txt)

| 观测 | 基线 | 调整后 |
|---|---:|---:|
| 跨 Cell 固定移交 Tick 中位耗时 | 45.897 ms | 32.010 ms |
| 跨 Cell 每轮成功交接 / KV HTTP / Peer HTTP | 12 / 15 / 2 | 12 / 11 / 2 |
| 同 Cell 128 运动实体 Tick 中位耗时 | 39.068 ms | 29.404 ms |
| 同 Cell 128 运动实体的写事务数 | 4 | 3 |

跨 Cell 基准比较基线和仅合并准备事务的版本。同 Cell 基准采用全量读取，隔离提交批量的变化。写事务数按每批上限计算，并由修订工作索引测试核对新版本实际写集合为 48、48、32。预算同时检查比较操作、权威写入、工作索引写入和编码载荷。每个已提交实体仍在同一事务验证成员、拓扑和原记录修订。

```sh
GOMAXPROCS=4 DWE_BENCH_ETCD=http://127.0.0.1:2379 go test ./internal/meshnode \
  -run '^$' -bench '^BenchmarkDurableHandoffTick$/^parallelism=8$/^batch$' -benchtime=12x -count=5 -benchmem
GOMAXPROCS=4 DWE_BENCH_ETCD=http://127.0.0.1:2379 go test ./internal/meshnode \
  -run '^$' -bench '^BenchmarkDurableLocalTick$/^movers=128$' -benchtime=12x -count=5 -benchmem
```

## 故障注入

原生 etcd 与独立 Worker 在同一准备 CAS 写入目标恢复包和 `Transferring` 后终止源进程。源租约到期后，目标拒绝记录 Ready，也拒绝激活和结算。以原 NodeID 重新注册的源在更高 Epoch 安全续跑，再由新迁移 ID 完成一次权威切换。测试逐条核对旧 Fence、计时器状态与 AOI 去重。回归同时覆盖原生准备 ACK 丢失、目标 Ready ACK 丢失、旧目标接口回退与激活通知丢失。

```sh
GOMAXPROCS=4 DWE_TEST_ETCD=http://127.0.0.1:2379 go test -race -v ./internal/meshnode ./tests/distributed \
  -run '^(TestTickHandoffPreparationLostACKReconcilesOriginalIDs|TestBatchMotionHandoffPeerFaults|TestAtomicMotionTransferSurvivesSourceDeathBeforeReady)$' -count=1
```

提交后故障用例于目标收到 Activate 前终止进程。租约失效期间原入口拒绝命令。以原 NodeID 启动目标后，实体保留迁移 ID、终态和定时器，当前权威提高 Epoch 并更换 Fence。迟到的 Activate 与旧写入被拒绝，原入口只看到一次公开位移。源与目标两类故障在同一测试提交上通过竞态模式。 [执行日志](phase-9-atomic-motion-native.txt)

另一原生用例以 `--max-txn-ops=40` 启动独立 etcd。在全量读取路径中，真实网关拒绝 48 行写入，随后两次各 24 行事务成功，每条实体记录只增加一个版本。使用全量读取是为了单独测试写入限额。过低的后端限额也会限制工作索引的批量读取。 [原生拒绝与测试日志](phase-9-atomic-motion-native.txt)

```sh
GOMAXPROCS=4 DWE_TEST_MOTION_LIMIT_ETCD=http://127.0.0.1:2379 go test -race -v ./internal/meshnode \
  -run '^TestDurableTickSplitsNativeMotionTransactionLimit$' -count=1
```

## 持续跨区负载

同一工作站串行执行三次 60 秒样本。每次运行两个独立回环 Worker 和原生单成员 etcd。场景包含 1,000 个实体、128 个观察者和 128 个运动实体。Worker 配置为 20 Hz，验收要求在负载窗口内每个 Worker 成功频率至少 18 Hz。退出码、正式负载窗口、首尾计数器及延迟分位数均保留。成功频率以 Python 十进制和 JavaScript 整数分别核对。应用操作由各操作分组和回合数核对。 [原始计数与报告](phase-9-atomic-motion-mmo.json)

| 样本 | 完成 / 计划回合 | 应用操作 / 错误 | Worker 成功 Tick Hz | 门槛 |
|---|---:|---:|---:|---|
| 基线 | 158 / 1,200 | 40,764 / 0 | 16.794 / 14.306 | 两个 Worker 未通过 |
| 调整后 1 | 163 / 1,200 | 42,054 / 0 | 17.263 / 18.429 | 一个 Worker 未通过 |
| 调整后 2 | 161 / 1,200 | 41,538 / 0 | 13.647 / 14.130 | 两个 Worker 未通过 |

三次运行的正式负载窗口均无失败 Tick。两次调整后样本的成功频率有差异。第二次中两个 Worker 的实体任务阶段耗时上升。逐实体交接由 30 / 41 次升至 114 / 112 次，计数器差额和对端 Ready 请求相符。上述两轮均无合批恢复或失败。采样与同 Cell 提交仍占用 Tick 预算。阶段指标使用前后抓取的计数差值，区间包含准备过程。微基准确定了固定交接的 HTTP 请求降幅。持续负载样本未证明 Worker 节拍提高，也未通过发布门槛。

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-atomic-motion-mmo --workers 2 \
  --scenarios mmo --entities 1000 --observers 128 --movers 128 --duration 60s \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --mmo-distribution cross \
  --seed 42 --batch-aoi --aoi-limit 512 --parallelism 16 \
  --tick-sample-ms 250 --min-worker-tick-hz 18 \
  --revisioned-work-index --durable-tick-parallelism 8 --durable-handoff-batch
```

## 构建与回归

运行时代码提交通过 `make verify`、`make demo`、Go 1.23 全包短测试、Python 工具测试和 `FuzzHandoffHistory`。验证源与目标宕机的测试提交另外通过这两个原生用例的竞态检查和分布式测试包的 `go vet`。 [构建与验证输出](phase-9-atomic-motion-verification.txt)
