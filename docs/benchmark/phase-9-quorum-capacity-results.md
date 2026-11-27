# 本机三成员 etcd 容量与恢复

2026-11-27，Apple M4、32 GB、macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1。运行源码 `770652209adca81718ed39024ffe547f000df706`。每个成员有独立数据目录、客户端和 Peer 端点。Worker 收到全部客户端端点。烟测和两次容量测试启动后，`etcdctl member list` 与 `etcdctl endpoint status` 确认三个投票成员、同一集群及同一个 leader。Python 和 JavaScript 分别验算成员身份、端点及 leader。

## 容量

两场景均在 4,096 × 4,096 地图上使用 Chunk 边长 16、256 个运动实体和 256 个观察者。正式负载请求 60 秒，模拟目标 20 Hz，验收门槛 18 Hz。单成员参考版本与本轮的 Go 运行时代码一致，每行对应单次回环观测。

| 场景 | Worker | etcd 成员 | 最慢 Worker | 应用回合 | 应用请求 / 错误 | 节拍 |
|---|---:|---:|---:|---:|---:|---|
| SLG 相机平移，10,000 实体 | 8 | 1 | 19.999729 Hz | 580/1,200 | 297,904 / 0 | 通过 |
| SLG 相机平移，10,000 实体 | 8 | 3 | 19.698 Hz | 365/1,200 | 187,610 / 0 | 通过 |
| MMO 跨多边界，5,000 实体 | 4 | 1 | 15.184 Hz | 83/1,200 | 42,662 / 0 | 未通过 |
| MMO 跨多边界，5,000 实体 | 4 | 3 | 3.278 Hz | 21/1,200 | 10,794 / 0 | 未通过 |

三成员 SLG 记录 111 次行军抵达。三成员 MMO 最慢的 `node-1` 中，锁内 Prepare、Peer Ready、Commit 分别平均 65.969、67.008、38.704 ms，样本分别有 100、93、93 个。相同 Worker 的成功 Tick 共 204 次，首末样本单调时钟中点相隔 62.228 s。阶段和 Tick 数均按正式负载窗口核对。

回合生成依赖上个回合是否完成，实际输入和跨区移交次数随运行变化。三成员共享本机 CPU、磁盘和网络。应用回合、Worker 节拍及多数派的独立故障域分别验收。当前 authority KV 在配置端点间轮转起点，样本不足以单独量化 follower 和复制开销。

[原始窗口、成员与阶段计数](phase-9-quorum-capacity-windows.json) · [单成员 SLG](phase-9-slg-10000-loopback-results.md) · [单成员 MMO](phase-9-stripes-activation-ready-results.md)

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-slg-quorum \
  --etcd-members 3 --scenarios slg --workers 8 --entities 10000 --observers 256 --movers 256 \
  --duration 60s --batch-aoi --revisioned-work-index --durable-tick-parallelism 8 \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 \
  --min-worker-tick-hz 18 --seed 42 --timeout 480 --slg-distribution pan

GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-mmo-quorum \
  --etcd-members 3 --scenarios mmo --workers 4 --entities 5000 --observers 256 --movers 256 \
  --duration 60s --batch-aoi --revisioned-work-index --durable-tick-parallelism 8 \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 \
  --min-worker-tick-hz 18 --seed 42 --timeout 480 --mmo-distribution cross-all \
  --parallelism 16 --aoi-limit 512 --durable-handoff-batch
```

## 恢复

原生三成员恢复测试连续三轮通过。杀掉 leader 后仍可提交新命令。失去多数派时，写入失败且无副作用。重启足量成员和源 Worker 后，可读到两个已确认的业务变更及积压计时器的唯一结算。少数派时提交失败的命令可以用原 ID 重试。测试还核对了命令回执与视图版本。

| 客户端可观测区间 | 最短 s | 中位数 s | 最长 s |
|---|---:|---:|---:|
| 杀 leader 至新命令确认 | 1.106 | 1.297 | 1.527 |
| 少数派的单条命令返回拒绝 | 3.002 | 3.003 | 3.004 |
| 启动成员恢复流程至观察到权威和到期事件 | 1.176 | 1.180 | 1.697 |

Python Decimal 与 Shell 排序分别核对了恢复区间。恢复样本的最后一行从开始重启成员计时，包含本机 Worker 重启和观察轮询。独立物理故障域的业务 RPO/RTO 继续保留为发布验收项。本轮也通过默认单成员烟测与 Python 工具测试。

```sh
GOMAXPROCS=4 go test -race -p 1 ./tests/distributed \
  -run '^TestAuthorityEtcdQuorumRecovery$' -count=3 -v
```

[竞态和恢复原始输出](phase-9-quorum-recovery-verification.txt)
