# Phase 8/9 · 持久 Join 预留与正式负载阶段采集

## Gateway 故障测试

真实 etcd、两个 Worker 和独立 Gateway 进程测试预留与领取。丢弃 Gateway 已成功返回的预留响应，停止原进程。新 Gateway 使用同一客户端恢复键和服务端密钥找回原实体与原期限。未领取 token 拒绝输入，领取后权威状态接收输入，并在相同事务撤销到期定时器。另一预留在所有 Gateway 停止后由 Worker 到期删除。重启后，过期键返回 410，已由原进程领取的预留返回 409。两个独立竞态样本通过。 [原生故障日志](phase-9-pending-join-native.txt)

另一个原生用例在 Worker 预留与领取成功后分别丢弃真实 TCP 响应。实体跨区迁移后，旧 Epoch 与 Fence 被拒绝。相同 claimant 可查询原领取结果，另一 claimant 收到冲突。普通 keyed Spawn、Gateway 迁移和空闲回收也用相同构建复测。

```sh
go test -race -v -count=2 ./tests/distributed -run '^(TestGatewayRecoversUnclaimedJoinAfterResponseLossAndRestart|TestPendingJoinSurvivesPeerResponseLossAndAuthorityMove|TestKeyedSpawnSurvivesLostWorkerHTTPResponse|TestMMOGatewaySessionSurvivesRealWorkerHandoff)$'
```

已领取会话的进程恢复仍需持久会话状态。回执支持灾难恢复和对账，保留周期与 World/Space 一致。 [协议](../architecture/mmo-profile.md#持久预留与领取) · [权威回收](../architecture/persistence-recovery.md#未领取实体的到期回收)

## 5,000 实体正式窗口

使用 Apple M4、macOS 26.5 arm64、Go 1.27.1、原生单成员 etcd 3.7.1。在同一主机上分开运行 4 和 8 个 Worker，逻辑地图 4,096 × 4,096，Chunk 边长 16。场景各含 256 个移动实体和 256 个观察者，使用多边界分布、名义时长 60 秒和 250 ms 采样间隔。候选 `acad887` 使用与已提交的多边界样本相同的 Go 运行时，增加负载窗口采样。Tick 成功频率与分阶段均值已用 Python 和 JavaScript 两种方式验证。 [原始报告及计数](phase-9-stage-window-load.json)

| Worker 数 | 完成 / 计划回合 | 应用操作 / 错误 | Worker 成功 Tick Hz 最小–最大 | 最大节点逐实体任务均值 |
|---:|---:|---:|---:|---:|
| 4 | 92 / 1,200 | 47,288 / 0 | 9.402–17.345 | 50.434 ms |
| 8 | 82 / 1,200 | 42,148 / 0 | 11.216–17.331 | 46.682 ms |

正式窗内全部 Worker 低于 18 Hz 门槛。逐实体任务包含跨区移交和独立业务任务，长耗时可能来自不同阶段。四个持久 Tick 阶段按第一次与最后一次合格窗口抓取之差报告均值与样本量。随报告保留各节点的具体阶段值。锁等待和阶段指标缺失时，原 Tick 判定公式继续适用。

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-formal-stage --workers 4 8 \
  --scenarios mmo --entities 5000 --observers 256 --movers 256 --duration 60s \
  --batch-aoi --revisioned-work-index --durable-tick-parallelism 8 --durable-handoff-batch \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 --min-worker-tick-hz 18 \
  --seed 42 --timeout 300 --mmo-distribution cross-all --parallelism 16 --aoi-limit 512
```


## 构建与回归

候选 `817faec` 通过 `make verify`、`make demo`、Go 1.23 全包短测、Python 工具测试与迁移模糊测试。预留回包、领取回包、旧接口及 Worker 迁移的定向竞态另行各运行两次。 [全量验证原始输出](phase-9-pending-join-verification.txt)
