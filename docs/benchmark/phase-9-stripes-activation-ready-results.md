# 实体锁槽、并行激活与目标 Ready 对照

2026-11-27，Apple M4、32 GB、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1。三个候选分别从 `f58387b` 起步，使用同一四 Worker 的 5,000 实体跨多边界场景。运动实体和观察者各 256 个，正式窗口请求 60 秒，模拟 Tick 目标 20 Hz，工程验收门槛 18 Hz。独立运行的基线使用相同配置。

| 运行时代码 | 最慢 Worker | 完成回合 | 应用请求 | 应用错误 |
|---|---:|---:|---:|---:|
| 基线 `f58387b` | 14.809 Hz | 84/1,200 | 43,176 | 0 |
| 256 锁槽 `685645d` | 15.184 Hz | 83/1,200 | 42,662 | 0 |
| 并行激活 `2edb1d7` | 12.962 Hz | 84/1,200 | 43,176 | 0 |
| 目标 Ready `0a09835` | 10.186 Hz | 90/1,200 | 46,260 | 0 |

正式窗口的成功 Tick 频率与阶段平均值由 Python Decimal 和 JavaScript 独立核算。所有行均为单次独立采样。跨区批次数量随运行时状态和回合进度变化。基线与锁槽候选慢节点的 Prepare 获取锁平均为 2.384 和 2.291 ms，样本分别是 306 和 316 次。并行激活候选的慢节点完成 397 个批量 Ready，基线同节点 296 个。

## 锁槽

旧取模映射会让不相关的实体堵在同一把锁。新映射保留单实体串行、成组的升序持锁、运动屏障和持久提交 fencing。定向测试使用实体 1 的速度命令和实体 193 的跨区 Preparation，检验不同实体能并行。其余回归确认同实体仍按原顺序串行、速度命令按运动后的版本校验。单次全链路样本无法确定节拍收益。

全包竞态、真实进程的批量迁移丢回执、旧端点、激活丢失、跨实体并行和 Gateway 会话连续性都已通过。 [锁槽回归输出](phase-9-stripe-verification.txt)

## 并行激活

候选在持久 Commit 后轮流让通知和其他慢任务重叠。每 Tick 最多两个额外并行通知，槽满时由当前任务发送。源在所有通知尝试结束后重读拓扑，再更新投影。通知丢失时，目标通过普通 Tick 从权威行和索引恢复。定向竞态测试覆盖晚到、失败、取消、拓扑修订变化和并发槽。

原生 etcd 驱动每 Tick 相同的 24 条跨区记录和两个移交批次。两种路径均使用每 Tick 15 次存储请求、4 次节点请求。各组为三次 10 操作样本的中位数，已用 Python Decimal 和 Shell 排序核对。

| 慢任务并发度 | 直接通知 ms/Tick | 并行通知 ms/Tick |
|---:|---:|---:|
| 1 | 64.516 | 59.031 |
| 8 | 40.295 | 43.955 |

较低并发的受控样本节省部分串行等待，正式场景采用并发度 8。候选未发布，源码保留在 `research/parallel-activation`。

```sh
DWE_BENCH_ETCD=http://127.0.0.1:2379 GOMAXPROCS=2 \
  go test -p 1 ./internal/meshnode -run '^$' -bench '^BenchmarkParallelBatchActivation$' \
  -benchmem -benchtime=10x -count=3
```

[原生样本](phase-9-parallel-activation-native.txt) · [定向竞态](phase-9-parallel-activation-race.txt)

## 目标 Ready

独立候选 `0a09835` 在现有发布运行时上单独启用完整值比较，目标一次 CAS 确认精确权威行、双方成员、拓扑和迁移标记。本机四个 Worker 的负载前后指标记录了 1,663 个该路由的成功响应。最慢 Worker 的 Peer Ready 平均为 8.967 ms，基线同节点为 14.427 ms，各有 477 和 296 个批次。整机节拍仍低于基线。受控目标存储请求和跨 Peer 消息开销见[目标 Ready 原生微基准](phase-9-sealed-ready-experiment.md)。

独立候选保留在 `research/sealed-ready-isolated`。容量运行使用与[最初对照](phase-9-sparse-publication-experiment.md#5000-实体回环)相同的命令和 `--workers 4`。并行激活和目标 Ready 各自额外启用 `--durable-parallel-activation` 或 `--durable-sealed-ready`。

[窗口数据](phase-9-stripes-activation-ready-windows.json)
