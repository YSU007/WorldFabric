# MMO 速度输入的权威前置条件

2026-11-27，Apple M4、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1。

## 原生等量对照

实验提交 `d6d7efef1fa8da08f8820855c56bb2d496ab5cda`。各组为三次 15 操作样本的中位数。命中已配置权威端点，输入走 MMO Profile。Python Decimal 与 Shell 排序分别核对了请求次数和耗时。

| 入口 | 原路径 ms/op | 前置条件路径 ms/op | Worker 请求/op | 存储请求/op |
|---|---:|---:|---:|---:|
| 本地权威 | 9.397 | 7.666 | 2 → 1 | 3 → 2 |
| 两入口，权威提示命中 | 9.550 | 7.944 | 2 → 1 | 3 → 2 |

```sh
DWE_BENCH_ETCD=http://127.0.0.1:2379 GOMAXPROCS=2 \
  go test -p 1 ./internal/meshnode -run '^$' \
  -bench '^BenchmarkDurableMMOVelocityInput/(local|remote-two-ingress-hint|local-guarded|remote-two-ingress-guarded)$' \
  -benchmem -benchtime=15x -count=3
```

[原生输出](phase-9-guarded-velocity-native.txt)

## 四 Worker，5,000 实体

两臂由同一源码进行对照。控制提交 `61ba589` 仅在 MMO 输入入口跳过新内部调用。每轮配置为 256 个移动实体和 256 个观察者，跨多边界，使用单成员 etcd。两臂请求 60 秒，模拟目标 20 Hz。每个组合独立运行一次。

| 模式 | 最慢 Worker | 业务回合 | 应用请求 / 错误 | 输入阶段 P50 / P95 / P99 |
|---|---:|---:|---:|---:|
| 跳过新调用 | 15.052 Hz | 85/1,200 | 43,690 / 0 | 652.705 / 740.451 / 800.369 ms |
| 使用前置条件 | 15.618 Hz | 97/1,200 | 49,858 / 0 | 559.128 / 661.949 / 907.698 ms |

候选的 Worker 指标记录 22,142 次新内部端点的成功响应。节拍和分位数由 Python Decimal 与 JavaScript 独立核对。新路径的请求数和输入中位数改善，输入尾延迟和各 Worker 节拍仍受运行时负载影响。两个样本均低于 18 Hz 工程节拍门槛。三成员存储下的改动后容量待测。

[负载窗口和首末采样](phase-9-guarded-velocity-windows.json)

合并源码 `6ef7d02` 已通过全库测试、竞态检查和示例。 [合并验收](phase-9-profile-integration-verification.txt)

## 三投票成员复测

合并源码 `6ef7d02` 使用先前三成员 MMO 的场景复跑。原生状态确认三名投票成员和同一个 leader。最慢 Worker 2.832 Hz，20/1,200 个回合，10,280 次应用请求，零错误。原三成员参考样本为 3.278 Hz 和 21 个回合。Python 与 JavaScript 独立核对了正式窗口计数。两轮分别运行一次，均未达到门槛。单成员的改善没有在这次三成员样本中重现。

[当前窗口](phase-9-guarded-quorum-window.json) · [之前的多数派样本](phase-9-quorum-capacity-results.md)

## 独立速度输入合批原型

权威存储原型最多接收八个独立实体。一次线性读获取实体、回执、成员和拓扑。应用条件校验和回执重放语义与单条命令一致。通过校验的实体记录、回执和工作索引使用同一次 CAS。返回结果未知时，按原操作 ID 读取持久回执。

**发布阻断**。同一次 CAS 写入的回执共享存储修订号。现有 `ReplayJournal` 使用单修订号游标，遇到共享修订时返回 `ErrJournalDuplicateRevision`。定向测试确认回放停在前一个修订。接入 Worker 需要能够安全确认同修订多个回执的恢复契约。原型使用内存存储进行定向竞态验证，原生吞吐和容量尚待测量。
