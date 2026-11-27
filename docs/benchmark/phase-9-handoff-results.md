# Phase 9 · 租约恢复和跨 Cell 移交复测

Apple M4、32 GiB、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1。场景在同一主机依次运行，单 Worker、跨 Worker 及存储连接均使用回环。矩阵基线为 `bb61502`，复测为 `93e1c49`，`GOMAXPROCS=4`。

## 存储往返和事务

以同一实体跨两个启用租约的成员为原生 etcd 微基准。样本含现有七个持久阶段、定时器和命令回执，各重复三轮，每轮二十次移交。

| 指标 | 基线中位数 | 批量读和确认修订 |
|---|---:|---:|
| 每次移交 HTTP 请求 | 48 | 17 |
| 每次移交耗时 | 53.488 ms | 47.966 ms |
| 每次分配字节 | 609,036 | 341,652 |
| 每次分配对象 | 5,726 | 2,704 |

基线含 41 次点读及 7 次写事务。优化后含 10 个只读事务和相同的 7 次写事务。未决事务仍走原来的线性一致查询路径。基准覆盖存储和权威逻辑。 [原始基线](phase-9-handoff-native-before.txt) · [原始复测](phase-9-handoff-native-after.txt)

## 回环矩阵

在 4096 × 4096 的世界部署 1、2、4、8 个 Worker。每组有 48 个实体、8 个输入实体、8 个观察者，固定种子 42、20 Hz、20 回合、批量 AOI 和持久作用域索引，每组执行一次。并行度是客户端每阶段的在途上限。每个样本完成 360 次操作，错误均为零。

| Worker 数 | 基线串行耗时 | 新版串行耗时 | 新版并行度 8 耗时 | 新版并行度 8 输入阶段 P99 |
|---:|---:|---:|---:|---:|
| 1 | 1.817 s | 1.837 s | 0.981 s | 36.348 ms |
| 2 | 3.806 s | 2.444 s | 1.487 s | 183.632 ms |
| 4 | 4.011 s | 4.635 s | 2.267 s | 214.161 ms |
| 8 | 5.509 s | 3.352 s | 1.327 s | 211.147 ms |

2、4、8 Worker 的跨区迁移集中在同一个共享边界。每个样本的 Worker Tick、移交和跨区 RPC 次数随实际调度变化。4 Worker 的新版串行样本耗时较高，全部并行样本的输入阶段尾延迟仍受交接与 KV 争用影响。该矩阵用于记录发压方式及服务路径，样本数量不足以估计水平扩展效率。

## 增加实体和突发输入

同样布局内配置 1,000 个实体、128 个观察者、128 个 movers、并行度 16。20 Hz 配置下给定 15 秒发压窗口。跨区实体集中在各样本的首个共享边界。

| Worker 数 | 完成回合 / 计划回合 | 已完成操作 / 错误 | 实际耗时 | 单次输入 P99 |
|---:|---:|---:|---:|---:|
| 2 | 20 / 300 | 5,160 / 0 | 15.426 s | 270.310 ms |
| 4 | 18 / 300 | 4,644 / 0 | 15.056 s | 322.537 ms |

加入同 Cell 读写屏障之前，一个 Worker 的串行样本出现 92 次内部 Tick 失败。加屏障后的对应复测为零。连接池调整之前，4 Worker 的扩大规模样本出现 159 项输入错误，首个错误为回环 TCP 无法分配地址。复用连接后用相同负载复测，应用操作错误为零。原始报告保留两项中间失败以及 Worker 的内部计数。新版四 Worker 扩大规模样本另有 13 次内部 Tick 失败，应用层重试及内部失败仍需分别计量。

回合、操作、错误和 Worker 计数已用 Python 与 jq 两种方式验证。微基准中位数已用 Python 与数值排序核对。 [原始负载样本](phase-9-handoff-workloads.json)

## 故障与部署见证

真实进程测试持久化 Ready，暂停目标并杀掉源，确认源租约缺席后恢复目标。目标接管后旧 Fence 被拒绝，原计时器和一次命令回执保留。该次样本从源停机到目标可见为 3.329 秒，其中包含测试设定的目标暂停及租约失效等待。独立测试在源等待 Ready 响应时提交同 Cell 的另一实体命令。 [故障实测日志](phase-9-handoff-fault-loopback.txt)

远端验收工具使用两 Worker 回环部署分别运行 MMO 和 SLG。每个场景完成 8 回合，并见证同一实体的权威从 node-0 切换至 node-1，Epoch 递增，原入口观察到目标位置。工具拒绝重复主机身份和远端模式下的回环地址。实际外部环境的运行仍需运维提供独立物理主机清单及已授权测试世界。 [回环结果](phase-9-remote-acceptance-smoke.txt) · [操作说明](../../deployments/ha/README.md#已部署多主机验收)

## 复现

```sh
GOMAXPROCS=4 tools/capacity.py --output /tmp/dwe-handoff-p8 --workers 1 2 4 8 \
  --scenarios mmo --entities 48 --observers 8 --movers 8 --samples 20 \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --mmo-distribution cross \
  --seed 42 --batch-aoi --aoi-limit 512 --scoped-work-index --parallelism 8
GOMAXPROCS=4 tools/capacity.py --output /tmp/dwe-handoff-load --workers 2 4 \
  --scenarios mmo --entities 1000 --observers 128 --movers 128 --duration 15s \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --mmo-distribution cross \
  --seed 42 --batch-aoi --aoi-limit 512 --scoped-work-index --parallelism 16
DWE_BENCH_ETCD=http://127.0.0.1:2379 go test ./internal/authority -run '^$' \
  -bench '^BenchmarkNativeFencedHandoff$' -benchtime=20x -count=3
```

将小样本的并行度设为 1 重现新版串行。基线没有并行参数，在基线源码加同一个微基准文件，并去掉容量脚本的并行参数。每个样本使用新的报告目录及专用测试存储。
