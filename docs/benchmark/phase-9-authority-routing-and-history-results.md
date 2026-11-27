# Phase 9 · 速度入口、迁移终态与故障验收

受控基准和回环负载使用 Apple M4、macOS 26.5 arm64、Go 1.27.1 和原生 etcd 3.7.1。测得的延迟为三次基准均值的中位数，由 Python 和排序分别复核。权威入口测试验证请求总数、转发次数和原 CommandID 的幂等行为。基线和候选的提交号见各段原始输出。本地速度输入两臂的运行时代码可分别以 `6b21ce3` 和 `819b747` 复现。 [原始基准与故障日志](phase-9-authority-routing-and-history-native.txt)

| 固定场景 | 对照 | 调整后 |
|---|---:|---:|
| 本地速度输入，每条的 KV / Worker 请求 | 4 / 2 | 3 / 2 |
| 本地速度输入，耗时中位数 | 8.610 ms | 8.331 ms |
| 双入口远端实体，每条的 KV / Worker 请求 | 4 / 3 | 3 / 2 |
| 双入口远端实体，每条的 Worker 转发 | 1 | 0 |
| 双入口远端实体，耗时中位数 | 9.748 ms | 7.524 ms |
| 每 Tick 交接 12 个实体，KV / Peer 请求 | 10 / 2 | 10 / 2 |
| 每 Tick 交接 12 个实体，耗时中位数 | 35.961 ms | 36.471 ms |

双入口由相同版本的真实 HTTP Worker 服务，控制臂忽略可选权威端点响应头。末两行单独测量迁移终态写入。终态并入权威 CAS，每个实体多写一条既有迁移标记，延迟样本存在波动。

```sh
GOMAXPROCS=4 DWE_BENCH_ETCD=http://127.0.0.1:2379 go test ./internal/meshnode \
  -run '^$' -bench '^BenchmarkDurableMMOVelocityInput$/^(local|remote)$' -benchtime=15x -count=3 -benchmem
GOMAXPROCS=4 DWE_BENCH_ETCD=http://127.0.0.1:2379 go test ./internal/meshnode \
  -run '^$' -bench '^BenchmarkDurableMMOVelocityInput$/^remote-two-ingress-(control|hint)$' -benchtime=24x -count=3 -benchmem
GOMAXPROCS=4 DWE_BENCH_ETCD=http://127.0.0.1:2379 go test ./internal/meshnode \
  -run '^$' -bench '^BenchmarkDurableHandoffTick$/^parallelism=8$/^batch$' -benchtime=10x -count=3 -benchmem
```

## 真实故障验证

- 移交整批 Ready 后，测试等待真实三成员 etcd 报告 Commit 成功，再终止其中两个成员并丢弃源 Worker 的成功响应。存活投票成员拒绝线性读取，两个 Worker 的就绪检查均失败，原入口写入返回不可用。恢复原多数派与原进程后，迁移、Epoch、Fence、定时器和单次公开位移保留。终态修订与上游 Commit 响应相同。旧权威写入被拒绝，重试只产生一条业务回执。
- 真实 `worldctl inspect-migration` 可在实体回迁后读到首次移交的终态与原目标 Epoch。结果不包含原、新 Fence。
- 真实 MMO Gateway 在会话跨到目标 Worker 且源 Worker 停止后回收空闲会话。旧 token 失效，目标保留实体删除记录，留下单个删除回执，下一次 Join 可使用刚释放的会话槽位。

```sh
go test -race -v ./tests/distributed \
  -run '^(TestAtomicMotionTransferUnknownCommitSurvivesEtcdQuorumLoss|TestWorldctlInspectsHistoricalMigration|TestMMOGatewaySessionSurvivesRealWorkerHandoff)$' -count=1
```

## 回环持续负载

每次样本运行两个独立 Worker 和单成员 etcd。两个 Worker 的配置节拍为 20 Hz，同一场景要求每个 Worker 实际成功节拍至少 18 Hz。下表为 1,000 实体、128 个观察者与 128 个运动实体的 MMO 启动后负载窗口。通过 Python 十进制和 JavaScript 整数分别用窗口首尾计数验证成功频率。 [原始计数、耗时与配置](phase-9-authority-routing-and-history-load.json)

| 版本与时长 | 完成 / 计划回合 | 应用操作 / 错误 | Worker 成功 Tick Hz | 结论 |
|---|---:|---:|---:|---|
| 基线，60 秒 | 162 / 1,200 | 41,796 / 0 | 19.198 / 14.839 | 未过 |
| 本地解析 1，60 秒 | 171 / 1,200 | 44,118 / 0 | 15.147 / 19.193 | 未过 |
| 本地解析 2，60 秒 | 163 / 1,200 | 42,054 / 0 | 19.144 / 15.569 | 未过 |
| 双入口路由 1，60 秒 | 196 / 1,200 | 50,568 / 0 | 19.923 / 18.657 | 通过 |
| 双入口路由 2，60 秒 | 183 / 1,200 | 47,214 / 0 | 19.718 / 14.885 | 未过 |
| 整体验证版，120 秒 | 394 / 2,400 | 101,652 / 0 | 19.901 / 18.574 | 通过 |

以上样本的正式负载窗口均无失败 Tick。两个双入口样本中热点 Worker 最低节拍差异较大，同参数下实际经过的运动轮次和交接数也不同。整体验证版同时包含原子终态、会话回收与新增测试。长样本通过提供了当前回环条件的验收证据，仍需跨独立物理节点与重复长压验证。

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-authority-120s --workers 2 \
  --scenarios mmo --entities 1000 --observers 128 --movers 128 --duration 120s \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --mmo-distribution cross \
  --seed 42 --batch-aoi --aoi-limit 512 --parallelism 16 \
  --tick-sample-ms 250 --min-worker-tick-hz 18 \
  --revisioned-work-index --durable-tick-parallelism 8 --durable-handoff-batch
```

同一整体验证版的 SLG 事件驱动画面平移样本运行 60 秒。两个 Worker 各测得 19.923 Hz。1,200 次计划回合全部完成，记录 308,571 个应用操作，应用与 Worker Tick 均无失败。共启动 171 次行军，已观察 43 次抵达，采样结束时有 128 支在途部队。此样本验证双 Worker 下的观测和行军负载。 [原始数据](phase-9-authority-routing-and-history-load.json)

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-authority-slg-60s --workers 2 \
  --scenarios slg --entities 1000 --observers 128 --movers 128 --duration 60s \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --slg-distribution pan \
  --seed 42 --batch-aoi --tick-sample-ms 250 --min-worker-tick-hz 18 \
  --revisioned-work-index --durable-tick-parallelism 8
```

## 构建与回归

整体验证版通过 `make verify`、`make demo`、Go 1.23 全包短测、Python 工具测试及 `FuzzHandoffHistory`。Gateway 定向竞态覆盖 Join 响应遗失、同一会话的在途请求、超时与未知 Leave、默认关闭回收及退出取消。 [原始回归输出](phase-9-authority-routing-and-history-verification.txt)
