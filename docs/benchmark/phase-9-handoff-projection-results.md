# 固定移交序列和公开投影

2026-11-28，Apple M4、macOS 26.5 arm64、Go 1.27.1。移交对照基于 `703bfc2` 和 `adc1110`，均使用范围一致的测试夹具。公开投影对照基于 `703bfc2` 和 `9c69790` 中独立的投影改动。两组使用基线、候选、候选、基线的次序。

## 固定移交序列

两个独立 HTTP Worker 端点在同进程内轮流推进。每步固定转移 1、12 或 13 个实体，每组上限 12。13 实体分为 12 和 1 两个并行批。启用目标侧完成。Worker 访问本机 etcd 3.7.1 的同一个 Leader，集群由三个原生投票进程组成。测量前后成员、Leader 与任期一致。反向准备和校验在每步计时之外。校验两侧投影、权威 Epoch、Fence、位置、版本和持久终态。

每种分组和版本各取六个 25 Tick 样本，表中耗时为样本均值的中位数。每轮 KV 和 Peer 请求数在对应版本的各次样本一致。

| 固定跨界数 | KV HTTP/轮 | Peer HTTP/轮 | 源发布阶段 ms/轮 | 全轮 ms/轮 |
|---:|---:|---:|---:|---:|
| 1 | 9 → 8 | 1 → 1 | 0.685 → 0.005 | 24.397 → 26.008 |
| 12 | 9 → 8 | 1 → 1 | 1.046 → 0.014 | 37.620 → 36.715 |
| 13 | 15 → 14 | 2 → 2 | 1.140 → 0.013 | 54.519 → 55.350 |

各分组明确减少一次线性一致拓扑读取。完整轮次受 Prepare、目标确认和源见证阶段耗时影响，三个分组的耗时变化方向不同。并行任务的阶段耗时是各批持续时间之和，可能超过本轮墙钟时间。公开投影尚未进入本对照的候选二进制。

## 公开投影

每种版本和场景各取八个 `200ms` Go Benchmark 样本。公开字段相同，私有字段测试添加独立的 4 KiB 数据。每样本反复更新同一实体的公开版本，最终核对视图版本及载荷。表格为样本中位数。

| 组件 | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| 仅公开 | 782.2 → 491.1 | 2,584 → 2,008 | 16 → 12 |
| 公开与 4 KiB 私有 | 989.5 → 500.1 | 6,680 → 2,008 | 17 → 12 |

通过位于同一次读取的拓扑围栏，源端在每项慢任务均完成且确认同一采样拓扑时复用已读修订。丢失确认、标量回退、冻结与拓扑变化继续走原有验证与对账。公开投影在校验完整快照后只复制公开字段。两项改动沿用原权威存储格式。

请求数、投票成员及中位数已用两种方式验证。 [原始计时](phase-9-handoff-projection-controlled.txt) · [原生成员记录](phase-9-handoff-projection-controlled-members.json)

```sh
# DWE_BENCH_ETCD 指向三投票成员集群的 Leader。
GOMAXPROCS=2 go test ./internal/meshnode -run '^$' -bench '^BenchmarkDurableTargetHandoffTick$' \
  -benchmem -benchtime=25x -count=3
GOMAXPROCS=2 go test ./internal/meshnode -run '^$' -bench '^BenchmarkInstallChangedPublic$' \
  -benchmem -benchtime=200ms -count=4
```

## 八 Worker 等量发压

基线 `703bfc2`，合并候选 `9c69790`。每组重新启动八个 Worker 和三个本机原生 etcd 投票进程。运行 5,000 实体、256 运动实体与 256 观察者的多边界 MMO。固定 60 秒发压，间隔 5 秒，种子 42。V2 工作索引融合取样、目标侧移交和 94 行运动批的配置一致。各组完成 12 轮、3,072 次输入及 6,168 次应用操作。发压最大启动滞后不超过 2.088 ms，应用错误为零。

| 次序 | 版本 | 最慢 Worker Hz | 输入 P99 ms | 确认运动步数 | 热节点慢任务 ms/轮 | 热节点发布 ms/轮 |
|---|---|---:|---:|---:|---:|---:|
| 正序 | 基线 | 8.962 | 351.200 | 139,384 | 8.386 | 1.914 |
| 正序 | 候选 | 10.102 | 334.561 | 156,822 | 7.462 | 0.586 |
| 反序 | 候选 | 10.057 | 316.045 | 158,885 | 6.830 | 0.581 |
| 反序 | 基线 | 9.362 | 314.142 | 148,557 | 9.844 | 1.819 |

热节点阶段取节点 1–7 的窗口内观测，按阶段计数加权。最慢 Worker 两轮均提高，输入 P99 变化方向不同。四组均低于每 Worker 18 Hz 的工程目标。客户请求的发出量一致，调度得到的运动步数和移交序列随运行变化。固定序列的请求数变化单独在原生夹具验证。真实物理节点的容量和故障域仍待验收。

节拍、发压时间和计数、运动步数、阶段均值及输入 P99 已用两种方式验证。 [正式窗口](phase-9-handoff-projection-windows.json) · [发压记录](phase-9-handoff-projection-schedules.json) · [成员快照](phase-9-handoff-projection-capacity-members.json)

```sh
python3 tools/capacity.py --output /tmp/dwe-handoff-projection-capacity \
  --scenarios mmo --workers 8 --etcd-members 3 --entities 5000 --observers 256 \
  --movers 256 --duration 60s --round-interval 5s --max-bot-start-lag-ms 250 \
  --batch-aoi --revisioned-work-index --durable-tick-parallelism 8 --world-size 4096 \
  --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 --min-worker-tick-hz 18 --seed 42 \
  --timeout 540 --mmo-distribution cross-all --parallelism 16 --aoi-limit 512 \
  --durable-handoff-batch --durable-target-commit --durable-motion-batch-size 94 \
  --fused-work-tick-read
```

## Gateway 帧重传

使用 etcd、协调器、两个独立 Worker 和一个 Gateway。客户在西 Cell 取得原始可靠帧后保留 ACK。真实固定 Tick 将实体移交到东 Cell，权威 Epoch 增加。等待目标发布与持久记录一致的新视图后，客户使用原令牌重试观察。可靠帧保持原内容，位置流返回更高公开版本和新位置。确认可靠帧后，后续观察不再重传该帧，位置序列继续递增。

新增测试与原会话连续测试各通过三轮。测试程序及服务均用竞态检测构建，通过次数已用两种方式验证。首轮编译发现未使用的导入，已删除并重新执行。此用例验证正常跨区移交期间的会话重放语义。 [竞态回归输出](phase-9-gateway-handoff-replication-race.json) · [测试源码](../../tests/distributed/gateway_handoff_replication_test.go)

```sh
GOFLAGS=-race GORACE=halt_on_error=1 go test -race -p 1 ./tests/distributed \
  -run '^TestMMOGateway(ReplaysUnackedFrameAcrossWorkerHandoff|SessionSurvivesRealWorkerHandoff)$' -count=3
```

## 全库回归

`make verify`、World Kernel 和两个 Profile 示例、Go 1.23 短测、Linux arm64 与 amd64 构建、移交历史模糊测试及 Python 工具测试通过。 [执行日志](phase-9-handoff-projection-verify.txt)
