# 同 Cell 运动事务的批量上限

2026-11-28，Apple M4、macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1。候选源码 `2b396961cb5d5c7c112ad633742f65e1250f28d5`。指定 `durable_motion_batch_size` 可在 64 至 94 之间选用实体分组上限。

96 个比较操作中有成员和拓扑各一个，其余用于每个规范实体行。事务比较和写入列表各有自己的数量限制，另有编码大小预算。到达世界边界时，实体速度归零，规范行与冷工作标记同写，单个实体会占用两个写操作。超出已知限额时按已有逻辑拆分。未知提交继续交由读取对账，不在本 Tick 再执行该批。

Go 定向竞态用例验证 80 个同 Cell 实体一次提交，95 个实体按 94 与 1 纳入两个事务，同时逐实体核对位置、状态版本、Epoch、Fence 和投影修订。真实 etcd 的事务上限设置为 40，在更大分组下，80 行提交被明确拒绝后形成四笔各 20 行的成功批。事务记录、权威状态和观测计数相符。 [真实 etcd](phase-9-motion-batch-size-native.txt) · [定向竞态](phase-9-motion-batch-size-race.txt)

先前固定放大组的整机对照由闭环生成器按上一轮完成进度继续发压，实际发出量不同。本轮在同一候选二进制上固定输入和观察轮次。 [先前对照](phase-9-sparse-publication-experiment.md#四-worker-单变量对照)

## 相同发压量

每组运行在同一台主机的 4 个独立 Worker 和 3 个原生 etcd 投票成员上，包含 5,000 实体、256 个运动实体和 256 个观察者。每组发压 60 秒，每 5 秒一轮。四组均完成 12 轮。实际成功 Tick 按完整抓取窗口计量，最小验收值为每 Worker 18 Hz。

### 首轮

| 指标 | 64 行 | 94 行 |
|---|---:|---:|
| 输入操作 | 3,072 | 3,072 |
| 应用操作 | 6,168 | 6,168 |
| 应用错误 | 0 | 0 |
| node-0 成功 Tick Hz | 15.998 | 16.293 |
| node-1 成功 Tick Hz | 7.287 | 11.867 |
| node-2 成功 Tick Hz | 7.404 | 12.253 |
| node-3 成功 Tick Hz | 7.907 | 12.705 |
| 输入 P95 ms | 296.531 | 257.698 |
| 输入 P99 ms | 353.861 | 302.333 |
| 已确认运动批 | 2,744 | 2,332 |
| 已确认实体运动步数 | 113,390 | 186,257 |
| 拆批 | 0 | 0 |
| 未知提交 | 0 | 0 |

### 反序复测

| 指标 | 64 行 | 94 行 |
|---|---:|---:|
| 输入操作 | 3,072 | 3,072 |
| 应用操作 | 6,168 | 6,168 |
| 应用错误 | 0 | 0 |
| node-0 成功 Tick Hz | 17.995 | 15.878 |
| node-1 成功 Tick Hz | 8.546 | 11.670 |
| node-2 成功 Tick Hz | 8.546 | 11.703 |
| node-3 成功 Tick Hz | 8.797 | 12.407 |
| 输入 P95 ms | 265.673 | 254.069 |
| 输入 P99 ms | 309.765 | 303.073 |
| 已确认运动批 | 3,070 | 2,268 |
| 已确认实体运动步数 | 130,467 | 180,522 |
| 拆批 | 0 | 0 |
| 未知提交 | 0 | 0 |

最慢 Worker 在首轮从 7.287 到 11.867 Hz，反序复测从 8.546 到 11.670 Hz。两轮中，94 行组的运动步数增加，已确认批数减少，输入 P99 缩短。反序复测的 node-0 实际运动少，节拍从 17.995 降到 15.878 Hz。通过同一抓取窗口核对运动批可排除用 Tick 次数推断实体位移的偏差。四组均未达到发布门槛。

固定发出的输入和观察数、分位数单位、投票成员身份、Worker 运行配置及窗口计数已用两种方式验证。计数与阶段时间取首尾完整样本，排除生成实体及启动过程。 [正式窗口](phase-9-motion-batch-size-windows.json) · [发压计划](phase-9-motion-batch-size-schedules.json) · [原生投票成员](phase-9-motion-batch-size-members.json)

批容量作为 Mesh 的显式配置，默认 64。选择依据是同一配置项两次配对后的运动提交和输入延迟趋势。并行批次的进度与尾延迟另有独立证据，保存在研究分支。 [并行对照](phase-9-parallel-motion-results.md) · [配置说明](../architecture/durable-mesh.md)

94 行组中，node-1 至 node-3 的每 Worker 平均运动提交耗时为 22.798 至 25.986 ms，含等锁的平均取样耗时为 39.359 至 46.349 ms。取样中的等锁均值为 15.902 至 17.243 ms。这些值来自两个 94 行配对样本的正式窗口，已用两种方式验证。后续实验用相同窗口检查取样与热点输入竞争。

提交 `0e637d3973561932962c88231b8f9550bb3def11` 通过 `make verify`、`make demo`、Go 1.23 短测、Linux arm64 和 amd64 命令构建、移交历史模糊测试及容量工具回归。 [发布回归日志](phase-9-motion-batch-size-verify.txt)

## 复现

```sh
git worktree add --detach /tmp/dwe-motion-size 2b396961cb5d5c7c112ad633742f65e1250f28d5
cd /tmp/dwe-motion-size
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-64 \
  --scenarios mmo --workers 4 --etcd-members 3 --entities 5000 \
  --observers 256 --movers 256 --duration 60s --round-interval 5s \
  --max-bot-start-lag-ms 250 --batch-aoi --revisioned-work-index \
  --durable-tick-parallelism 8 --world-size 4096 --chunk-size 16 \
  --tick-hz 20 --tick-sample-ms 250 --min-worker-tick-hz 18 --seed 42 \
  --timeout 480 --mmo-distribution cross-all --parallelism 16 \
  --aoi-limit 512 --durable-handoff-batch --durable-target-commit
```

94 行组使用独立输出目录并添加 `--durable-motion-batch-size 94`。单独启动具有 `--max-txn-ops=40` 的原生 etcd 后，可以设置 `DWE_TEST_MOTION_LIMIT_ETCD` 并执行 `go test -race ./internal/meshnode -run '^TestDurableTickSplitsNativeMotionTransactionLimit$' -v` 重现拆批结果。
