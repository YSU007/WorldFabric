# 批量 Peer Ready 确认的存储开销

2026-11-27，Apple M4、macOS 26.5 arm64、Go 1.27.1。每次使用固定的 12 实体迁移批次。原生组使用 etcd 3.7.1，通过同一当选 leader 客户端端点连接已核对的三个本机投票成员。内存组每组五次、每次计量 80 批。原生组每组三次、每次计量 15 批。以下各列是样本中位数。

| 后端 | 私有数据/实体 | 原返回记录耗时/批 | 仅确认耗时/批 | 堆分配 B/批 | 分配次数/批 |
|---|---:|---:|---:|---:|---:|
| 内存 | 64 B | 218.789 µs | 145.677 µs | 152,383 → 124,851 | 1,081 → 835 |
| 内存 | 2,048 B | 385.511 µs | 254.729 µs | 437,546 → 362,621 | 1,080 → 840 |
| 三投票成员 | 64 B | 13.157964 ms | 12.537531 ms | 439,856 → 411,867 | 1,438 → 1,211 |
| 三投票成员 | 2,048 B | 17.634397 ms | 17.203675 ms | 1,277,913 → 1,207,558 | 1,457 → 1,232 |

每批原生结果均计得两次存储事务 HTTP 请求。Ready 复用原始事务比较和写入，返回状态供源侧接续。省去的是仅用于返回行的反序列化与结果映射。客户端输入、返回行 API、权威记录的持久数据、目标工作索引和未知提交结果对账均使用原语义。两种方式分别核对了各组中位数、存储事务次数及真实成员。

定向竞态回归覆盖了新旧 CAS 与持久写入字节一致、部分幂等、实际提交后的回执丢失、存储返回无效修订、成员换代和同版本拓扑冻结。首轮原生命令把多端点传给只接受单端点的夹具，在计量前退出。第二次使用同一当选 leader 的有效端点并完成全部组合。

原生样本采用固定单客户端端点和小批次，时间受本机存储波动影响。时间差适合与内存及分配证据一起解读。完整跨区热点节拍另计。

```sh
GOMAXPROCS=2 go test -p 1 ./internal/authority -run '^$' \
  -bench '^BenchmarkPeerHandoffReadyReturnPolicy$' -benchmem -benchtime=80x -count=5

DWE_BENCH_ETCD=http://127.0.0.1:12379 GOMAXPROCS=2 \
  go test -p 1 ./internal/authority -run '^$' \
    -bench '^BenchmarkNativePeerHandoffReadyReturnPolicy$' -benchmem -benchtime=15x -count=3 -v
```

原生运行在 `6ffb95521352780fa51770ce751b272c4d311d94`，可从 `research/ready-ack-without-records` 复现。命令中的地址为测试集群当前 leader 的客户端端点。

[内存原始输出](phase-9-ready-ack-memory.txt) · [原生原始输出](phase-9-ready-ack-native.txt) · [原生成员及端点](phase-9-ready-ack-members.json) · [定向竞态日志](phase-9-ready-ack-race.txt) · [首轮参数错误](phase-9-ready-ack-initial.txt)

## 三投票成员 MMO 热点复测

源码 `e0e8a3d58d918f6707475741703badba0f37f662`，4 Worker、5,000 实体、256 个移动玩家、256 个观察者，4,096 × 4,096 地图，跨多边界集中移动，申请 60 秒负载。确认三个真实投票成员。

| 观测 | 先前运行 `6ef7d02` | 本次运行 |
|---|---:|---:|
| 完成应用回合 / 请求回合 | 20 / 1,200 | 21 / 1,200 |
| 应用操作 / 错误 | 10,280 / 0 | 10,794 / 0 |
| 最慢 Worker 成功 Tick | 2.832 Hz | 3.130 Hz |
| Worker 节拍门槛 | 18 Hz | 18 Hz |

本次最慢 Worker 用 62.298227896 秒完成 195 次成功 Tick。正式窗口内，该 Worker 的 Prepare 存储子阶段均值为 68.667 ms，样本 137 次。Peer Ready 和 Commit 分别为 66.696 和 38.213 ms，各有 128 次。操作、成功节拍和阶段计数已用两种方式验证。两次独立负载都低于工程门槛。存储和节点间阶段仍需单独诊断。 [新运行原始窗口](phase-9-ready-ack-quorum-window.json) · [先前运行](phase-9-guarded-velocity-results.md#三投票成员复测)

真实故障竞态覆盖旧 Ready 端点、激活通知丢失、提交响应丢失时失去多数派、源租约到期、存活 Worker 断链与 Gateway 会话连续。 [真实进程测试](phase-9-ready-ack-verification.txt)

合并源码通过全库常规、竞态、Go vet、示例、Go 1.23 快速测试、迁移模糊测试及 Linux arm64、amd64 构建。 [全库验收](phase-9-ready-ack-verification.txt)
