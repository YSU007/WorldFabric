# Phase 9 · 权威速度输入一次读取

Apple M4、32 GB、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1，GOMAXPROCS=4。改变的是权威节点接收带回执速度命令后的读取路径。玩家生命值验证、命令路由和运动写屏障照常执行。权威端一次精确读取实体、回执、成员和拓扑，随后通过通用提交逻辑比较实体、成员、拓扑与回执版本。速度相同的输入仍持久写入回执并保持实体版本。已知比较失败可重新读取和校验，结果未知时由原命令 ID 重放查询。

## 单输入端到端测量

真实 HTTP 接入 MMO Profile、运行时与 Worker，主端和目标端共享同一隔离 etcd。每种入口顺序提交 40 个不同命令，分别运行三轮。计时区间涵盖 Profile 输入、路由和持久提交。命令回执复位及最后版本核对在计时区间外。下表是每轮均值的中位数。

| 模式 | ms/输入，改动前 → 后 | etcd HTTP/输入 | Worker HTTP/输入 | B/输入，改动前 → 后 | allocs/输入，改动前 → 后 |
|---|---:|---:|---:|---:|---:|
| 本地入口 | 8.537 → 8.866 | 5 → 4 | 2 | 101,874 → 87,327 | 997 → 856 |
| 跨节点入口 | 10.248 → 9.254 | 5 → 4 | 3 | 115,057 → 99,907 | 1,131 → 985 |

本地入口的延迟中位数有所上升。两个入口的存储请求数和内存分配均下降。各项数值已用 Python 中位数和 Shell 数值排序两种方式核算。 [改动前原始输出](phase-9-velocity-input-before.txt) · [改动后原始输出](phase-9-velocity-input-after.txt)

## 持续负载对照

负载为 1,000 实体、128 移动者、128 观察者，配置 20 Hz，应用并行度 16，Worker 慢任务并行度 8。V2 工作索引、批量 AOI 与纯运动批移交同时启用。验收按负载窗口内每个 Worker 至少 18 Hz 的成功 Tick 频率计算。

| 构建 | Worker / 时长 | 完成 / 计划回合 | 应用操作 / 错误 | 窗口 Tick 失败 | 各 Worker 成功 Hz |
|---|---:|---:|---:|---:|---|
| 0242434 | 2 / 60 s | 143 / 1,200 | 36,894 / 0 | 0 | 19.768 / 17.419 |
| 66c561b | 2 / 60 s | 157 / 1,200 | 40,506 / 0 | 0 | 17.822 / 15.836 |
| 0242434 | 4 / 15 s | 36 / 300 | 9,288 / 0 | 0 | 18.883 / 12.970 / 20.026 / 20.026 |
| 66c561b | 4 / 15 s | 35 / 300 | 9,030 / 0 | 0 | 17.616 / 10.541 / 20.063 / 19.995 |

新版本仍低于两种负载的节拍门槛。双 Worker 的应用完成量增加，前后抓取区间的移交量从 522 变为 703。四 Worker 的回合完成量略降，移交量从 507 变为 639。实际移交量不同，单输入基准可验证每条命令的存储请求数。负载计数和频率已用 Python 与 JavaScript 独立复核。 [本轮原始数据](phase-9-velocity-input-data.json) · [只读激活基线](phase-9-readonly-activation-data.json)

## 复现

在 `66c561b` 执行基准。对照构建 `0242434` 仅额外加入 `internal/meshnode/velocity_input_test.go` 测试夹具。两次使用同一隔离 etcd。四 Worker 场景改用 `--workers 4 --duration 15s` 和独立输出目录。

```sh
DWE_BENCH_ETCD=http://127.0.0.1:2379 GOMAXPROCS=4   go test ./internal/meshnode -run '^$' -bench '^BenchmarkDurableMMOVelocityInput$'   -benchtime=40x -count=3 -benchmem

GOMAXPROCS=4 tools/capacity.py --output /tmp/dwe-input-new --workers 2   --scenarios mmo --entities 1000 --observers 128 --movers 128 --duration 60s   --world-size 4096 --chunk-size 16 --tick-hz 20 --mmo-distribution cross   --seed 42 --batch-aoi --aoi-limit 512 --parallelism 16   --tick-sample-ms 250 --min-worker-tick-hz 18   --revisioned-work-index --durable-tick-parallelism 8 --durable-handoff-batch
```
