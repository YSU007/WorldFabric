# Phase 9 · 持久运动冲突与实际 Tick 节拍

Apple M4、32 GB、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1、GOMAXPROCS=4。各样本依次运行。Worker 和 etcd 是本机独立进程，经回环 TCP 通信。

## 冲突定位与回归

从 03c9bab 加入指标得到诊断版本 4bc3718。重复同一跨区负载时，总 Tick 失败分别为 13 和 17 次，全部被标成运动批次修订冲突。无其他阶段失败。注入测试固定阻塞目标运动事务，在旧版中 Forwarding 确认抢先写入。修复后确认等候该批运动提交，此后仍可写入 Forwarding。 [基线指标](phase-9-motion-conflict-reproduction.json) · [旧版注入日志](phase-9-motion-activation-regression.txt) · [ADR](../adr/0009-durable-motion-conflicts.md)

## 原生存储微基准

每个模式执行三轮，表内为各轮每次操作均值的中位数。普通命令基准使用单实体，交替写入速度并同步保存不同操作 ID 的回执。手动分阶段交接基准保留计时器，并执行七个持久阶段。

| 操作 | 每次 HTTP 请求 | 基线 ms/次 | 修复或优化后 ms/次 |
|---|---:|---:|---:|
| 普通权威命令提交 | 6 → 2 | 8.472 | 6.676 |
| 使用已观察到的迁移记录推进移交 | 17 → 14 | 51.157 | 48.604 |

普通命令直接测量存储提交，不含 Worker 路由。交接测量存储和权威协议，不含节点间 RPC。对照分别来自 03c9bab 对 bdabb9a，以及 fd3b6ab 内的原接口对已观察记录的接口。 [命令基线](phase-9-motion-command-baseline.txt) · [命令复测](phase-9-motion-command-retest.txt) · [交接原始日志](phase-9-observed-handoff-native.txt)

在独立的扫描微基准中，一位 owner 有 4,224 条记录，每次在计时前修改其中 128 条热记录。启用冷记录缓存后，读取中位数从 106.359 ms 降到 64.219 ms，每次存储响应体中位数从 12,864,469 字节降到 1,518,593 字节。准确范围和条件读取请求仍占用存储往返，实际次数从 77 增至 78。 [扫描原始日志](scoped-worker-cache-native.txt) · [缓存不变量及复现](../architecture/durable-worker-index.md)

## 回环负载

每组 1,000 个实体、128 个移动者、128 个观察者，固定种子 42，配置 20 Hz，批量 AOI、并行度 16、作用域工作索引开启。移动组集中在同一条共享边界。每 250 ms 抓取一次 Worker 计数，完整落在负载阶段的样本用于计算成功 Tick 频率，排除串行建实体的准备阶段。本轮门槛为每 Worker 成功 Tick 频率至少 18 Hz。Bot 完成回合包含客户端输入和观察阶段，单列记录。

| 构建与样本 | 负载窗口 | Bot 完成 / 计划回合 | 完成操作 / 错误 | 样本内 Tick 失败 | 每 Worker 成功 Tick Hz（按 Node ID 排序） |
|---|---:|---:|---:|---:|---|
| 03c9bab + 测量补丁，四 Worker | 15 s | 21 / 300 | 5,418 / 0 | 16 | 5.167 / 11.273 / 19.862 / 19.862 |
| bdabb9a，四 Worker A | 15 s | 30 / 300 | 7,740 / 0 | 0 | 7.037 / 12.640 / 20.019 / 20.019 |
| bdabb9a，四 Worker B | 15 s | 31 / 300 | 7,998 / 0 | 0 | 10.572 / 16.851 / 20.026 / 20.092 |
| fd3b6ab，四 Worker A | 15 s | 30 / 300 | 7,740 / 0 | 0 | 7.655 / 13.832 / 20.009 / 19.942 |
| fd3b6ab，四 Worker B | 15 s | 29 / 300 | 7,482 / 0 | 0 | 7.917 / 14.291 / 20.060 / 20.060 |
| fd3b6ab，二 Worker | 60 s | 116 / 1,200 | 29,928 / 0 | 0 | 7.634 / 12.348 |

容量门槛在表中各样本均失败。基线前后完整 Prometheus 窗有 17 次 Tick 失败，全部是运动批次冲突。阶段窗口的首尾采样之间覆盖了其中 16 次。修复和集成样本的两个统计窗口均无 Tick 失败。Worker 间负载受同一边界集中程度影响，很短的采样窗内成功频率可略高于配置步频。热区容量仍由逐键采样、批量积分和单实体跨区事务共同约束。两轮集成样本的完成回合数没有超过此前两次修复版观测的最高值。

操作数、计数与节拍已用 Python 分数运算和 jq 两种方式从原始样本独立核算，微基准中位数用 Python 与数值排序独立核算。原始数据含 Worker 阶段直方图、失败原因、负载采样边界、逐段分位数以及运行配置。 [原始样本](phase-9-motion-cadence-data.json)

## 复现

在单独工作树基于 03c9bab 应用测量补丁，并提交后运行对照，保持工作区干净。后续比较可分别检出 bdabb9a 和 fd3b6ab。 [基线测量补丁](phase-9-motion-baseline-instrumentation.patch)

```sh
git apply --check --unidiff-zero /path/to/phase-9-motion-baseline-instrumentation.patch
git apply --index --unidiff-zero /path/to/phase-9-motion-baseline-instrumentation.patch
git commit -m 'Instrument baseline Worker cadence'

GOMAXPROCS=4 tools/capacity.py --output /tmp/dwe-motion-example --workers 4 \
  --scenarios mmo --entities 1000 --observers 128 --movers 128 --duration 15s \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --mmo-distribution cross --seed 42 \
  --batch-aoi --aoi-limit 512 --scoped-work-index --parallelism 16 \
  --tick-sample-ms 250 --min-worker-tick-hz 18
```

使用新的输出目录，将 Worker 数改为 2，时长改为 60s 可重跑持续负载。门槛失败返回退出码 1，压测报告及逐 Worker 样本保留在输出目录。基线的普通命令微基准需将同一个 command_native_bench_test.go 放入该工作树。存储端点指向可任意写入的独立测试实例。

```sh
DWE_BENCH_ETCD=http://127.0.0.1:2379 GOMAXPROCS=4 \
  go test ./internal/authority -run '^$' -bench '^BenchmarkNativeCommandCommit$' \
  -benchtime=40x -count=3 -benchmem
DWE_BENCH_ETCD=http://127.0.0.1:2379 GOMAXPROCS=4 \
  go test ./internal/authority -run '^$' -bench '^BenchmarkNative(Fenced|Observed)Handoff$' \
  -benchtime=20x -count=3 -benchmem
```
