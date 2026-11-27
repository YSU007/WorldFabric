# 持久投影与同 Cell 运动批次实验

2026-11-27，在 Apple M4（32 GB、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1）上依次运行。基线运行时代码为 `f58387b`。微基准在基线上使用同一测试夹具，每组结果为独立样本的中位数。中位数已用 Python Decimal 与 Shell 数值排序两种方式验证。回环容量与微基准采用独立进程和数据目录。

## 公开投影

以 1,250 条实体记录建立 Cell 投影。公开、私有组件分别为 32 B 和 48 B。候选运行时为 `ddd8d7e`，对比原完整 Feed 刷新。

| 操作 | 基线 ns/op | 候选 ns/op | 基线 → 候选 B/op | 基线 → 候选 allocs/op |
|---|---:|---:|---:|---:|
| 一次激活 12 条记录 | 300,971 | 20,967 | 325,992 → 127,776 | 157 → 153 |
| 带工作索引的 Tick，64 个实体换位置 | 380,324 | 100,130 | 419,816 → 223,872 | 783 → 785 |
| 一条公开版本保持不变的私有更新 | 22.52 | 27.14 | 0 → 0 | 0 → 0 |

```sh
GOMAXPROCS=2 go test ./internal/meshnode -run '^$' \
  -bench '^BenchmarkInstall(SparsePublication|PrivateOnly)$' \
  -benchmem -benchtime=300ms -count=5
```

[投影基线原始输出](phase-9-sparse-publication-baseline.txt) · [投影候选原始输出](phase-9-sparse-publication-candidate.txt)

## 同 Cell 运动

一次提交最多比较 96 项，包含成员与拓扑。候选独立运行时为 `c2c4b55`，仅把同 Cell 批次实体上限由 64 改为 94。写列表和编码字节上限沿用原值。原生 etcd 请求总数包括采样。

| 移动记录 | 基线 ms/Tick | 候选 ms/Tick | 基线 → 候选 请求/Tick |
|---|---:|---:|---:|
| 85 | 19.665 | 12.363 | 4 → 3 |
| 86 | 18.720 | 11.783 | 4 → 3 |
| 128 | 19.663 | 19.775 | 5 → 5 |

正常 etcd 上，85 和 86 个实体均为一次位置写，128 个实体仍为两次。在 etcd `--max-txn-ops=40` 上，128 个实体分为四笔成功写入。定向竞态测试对每笔比较、写入列表及最终位置逐条断言，所有实体恰好推进一次。

```sh
DWE_BENCH_ETCD=http://127.0.0.1:2379 GOMAXPROCS=2 \
  go test ./internal/meshnode -run '^$' \
  -bench '^BenchmarkDurableWorkTick(85|86)?$' -benchmem -benchtime=10x -count=3
DWE_TEST_ETCD=http://127.0.0.1:2379 GOMAXPROCS=2 \
  go test -race -p 1 ./internal/meshnode -run '^TestDurableTickNativeMotionCohortsFitPerListLimits$' -count=2 -v
DWE_TEST_MOTION_LIMIT_ETCD=http://127.0.0.1:2379 GOMAXPROCS=2 \
  go test -race -p 1 ./internal/meshnode -run '^TestDurableTickSplitsNativeMotionTransactionLimit$' -count=2 -v
```

对应命令需要独立测试 etcd。最后一条使用 `--max-txn-ops=40` 的进程。

[运动基线原始输出](phase-9-sparse-motion-baseline.txt) · [运动候选原始输出](phase-9-sparse-motion-candidate.txt) · [原生边界断言](phase-9-sparse-motion-native-tests.txt)

## 5,000 实体回环

5,000 个实体中有 256 个跨边界移动实体，同时有 256 个观察者。正式压测请求 60 秒和 20 Hz 游戏 Tick，实际成功的 Worker Tick 验收线为 18 Hz。每行对应一个独立样本。

| 运行时代码 | Worker | 最慢 Worker | 完成回合 | 应用请求 | 应用错误 |
|---|---:|---:|---:|---:|---:|
| 发布版 `6ea5318` | 4 | 15.133 Hz | 86/1,200 | 44,204 | 0 |
| 发布版 `6ea5318` | 8 | 16.032 Hz | 82/1,200 | 42,148 | 0 |
| 两项候选合并 `ddd8d7e` | 4 | 9.376 Hz | 93/1,200 | 47,802 | 0 |
| 两项候选合并 `ddd8d7e` | 8 | 12.211 Hz | 81/1,200 | 41,634 | 0 |

生成器按完成的回合交替反转速度，实际输入数和移交次数会随系统推进速度变化。比较时同时保留请求数、已完成回合和每 Worker 的移交阶段样本。四 Worker 候选最慢节点采到 482 个批量 Ready，发布参考版同节点采到 330 个，阶段耗时差不能单独归因于投影代码或运动批次。成功频率按正式窗口内首末样本的单调时钟中点计算，两种独立脚本均已核对计数、窗口和门槛。

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-mmo \
  --scenarios mmo --workers 4 8 --entities 5000 --observers 256 --movers 256 \
  --duration 60s --batch-aoi --revisioned-work-index --durable-tick-parallelism 8 \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 \
  --min-worker-tick-hz 18 --seed 42 --timeout 300 --mmo-distribution cross-all \
  --parallelism 16 --aoi-limit 512 --durable-handoff-batch
```

[发布参考](phase-9-ready-value-cas-results.md) · [候选窗口明细](phase-9-sparse-publication-windows.json)

## 四 Worker 单变量对照

以上组合窗口结束后，在相同本机环境顺序执行运动候选、投影候选、基线，每种一次。三次测试使用相同参数、相同随机种子和独立数据目录。

| 运行时代码 | 最慢 Worker | 完成回合 | 应用请求 | 应用错误 | 最慢 Worker 的批量 Ready 次数 |
|---|---:|---:|---:|---:|---:|
| 当轮基线 `f58387b` | 14.809 Hz | 84/1,200 | 43,176 | 0 | 296 |
| 仅运动批次 `c2c4b55` | 14.277 Hz | 97/1,200 | 49,858 | 0 | 441 |
| 仅公开投影 `38b0eae` | 12.621 Hz | 89/1,200 | 45,746 | 0 | 457 |

两种候选均未在本轮降低最慢节点的 Tick 压力。原生等量样本保留局部收益，整机结果受按上一回合完成进度发起的客户端工作量、迁移频率、读写并发和主机资源共享影响。候选保留在 `research/sparse-projection-motion`、`research/sparse-projection-only` 和 `research/motion-cohort-only`。主分支沿用已发布运行时。

合并源码及新增复制回归在 `205ac49` 上通过普通测试、竞态测试、vet、示例、模糊测试、Go 1.23 短测，以及按 CI 匹配式发现的 Python 工具测试。 [全部输出](phase-9-sparse-candidate-verification.txt)
