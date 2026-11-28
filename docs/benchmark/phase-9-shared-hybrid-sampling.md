# 持久 Hybrid 共用到期采样

可选调度与容量工具源码为 `57511dfbe4fba05dba642c749a1ace3270b89d3a`。本机 Apple M4、macOS 26.5 arm64、Go 1.27.1 和 etcd 3.7.1。原生验收启动真实 etcd 与独立 Worker。容量对照在同一台机器上运行 Worker 和三个原生 etcd 投票进程。

## 正确性验收

面向显式 Hybrid 的两个周期均已到期时，单次轮次共用权威采样。一次轮次分别计入运动和事件指标，并增加共用轮次计数。任一周期单独到期时仍执行对应的轮次。定向用例覆盖以下行为。

- 调度基于共同起点。迟到时跳至该周期在当前时间之后的第一个期限。每次至多接纳各周期一个轮次，并保留各自最早未处理期限以观察延迟。
- 同一实体先处理到期任务，再对有效位置积分一次。任务在本次轮次移交实体时，源 Worker 跳过新速度积分，保留目标下一轮的合法推进。
- 原生对齐周期中，观察到一次运动、一次事件和一次共用轮次。一个独立实体推进一次，另一个实体先在原 Cell 确认到期任务，再在同轮运动跨 Cell。线性一致读确认业务回执唯一，回放结果稳定且旧 Fence 被拒绝。独立事件周期的快慢两种配置仍通过原生回归。
- 普通原生测试和通过 `GOFLAGS=-race` 构建的子进程测试均执行了上述 Hybrid 用例。 [原生](phase-9-shared-hybrid-native.txt) · [原生竞态](phase-9-shared-hybrid-native-race.txt)

### OTLP 因果链

追踪源码 `0b506783e470a63d4b0c84aa525c0bceda8dfa20`。独立事件补齐 `world.event_poll` 根 span 的注册，采样、实体任务与发布关联到该根节点。共享轮次以 `world.tick` 为根节点。原生普通与子进程竞态用例从目标 Worker 已认证的 Ready 请求沿父链回溯到源端，核对两个实例、运动计数及持久事件回执。 [普通追踪](phase-9-shared-hybrid-trace.txt) · [竞态追踪](phase-9-shared-hybrid-trace-race.txt)

## 两 Worker 等量对照

A 组使用原独立调度 `f8d0e011c1b14ead80cc091a0ef5dd0c91fef72f`。B 组使用试验提交 `d020f0be9399678f45068d7fd3fa82e7d97ed2e3`，在配置独立事件周期后使用共用调度。四次窗口依次按 A、B、B、A 执行。每组 256 个实体、24 个运动实体、24 个观察者。运动名义周期 50 ms，事件名义周期 25 ms。每组 25 秒、按 1 秒发起一轮，完成 25 轮、600 次输入和 1,250 次应用操作，应用错误为零。

| 运行 | 最慢 Worker 成功运动 Hz | 最慢 Worker 成功事件 Hz | 最快 Worker 接纳轮次 Hz | 共用轮次总数 | 18 Hz 运动门槛 |
|---|---:|---:|---:|---:|---|
| A1 | 18.365 | 25.191 | 45.019 | 0 | 通过 |
| B1 | 18.319 | 30.613 | 32.363 | 909 | 通过 |
| B2 | 17.831 | 30.095 | 31.546 | 901 | 低于门槛 |
| A2 | 19.182 | 28.753 | 49.226 | 0 | 通过 |

接纳轮次按运动尝试数加事件尝试数减共用轮次数计算，反映进入执行的轮次。单轮内部可能有多次持久存储操作。各 Worker 的速率用其窗口内完整采样的首尾中点时间计算。共用总数为各 Worker 在各自采样区间中的差分之和。

## 四 Worker 复测

在 1,000 个实体、64 个运动实体、64 个观察者的工作集先运行 40 秒、1 秒一轮的 A3/B3 探索。两组各有 8 次输入错误，首项错误为守卫速度请求超时。A3 完成 38 轮并尝试 2,450 次输入。B3 完成 32 轮并尝试 2,086 次输入。这两组的实际供给量不同，保留缺发及中止记录供诊断。

随后使用同一个共用调度构建 `57511df` 连续执行 A4/B4。两组仍为 40 秒，拉长到每 5 秒一轮，均完成 8 轮、512 次输入和 1,040 次应用操作，应用错误为零。B4 显式启用共用调度。

| 运行 | 最慢 Worker 成功运动 Hz | 最慢 Worker 成功事件 Hz | 最快 Worker 接纳轮次 Hz | 共用轮次总数 | 18 Hz 运动门槛 |
|---|---:|---:|---:|---:|---|
| A4 · 独立轮次 | 16.989 | 24.411 | 52.458 | 0 | 低于门槛 |
| B4 · 启用共用 | 16.573 | 30.073 | 34.154 | 2,753 | 低于门槛 |

本机样本中，采用共用时事件轮询成功频率增加，接纳轮次减少，四 Worker 的最慢运动节点频率下降。正式配置默认使用独立轮次。真实定时器结算和移交由原生用例验证。容量样本使用 MMO 位置输入和观察负载。持续高密度定时事件和跨物理故障域需要专门窗口。

速率、共用次数和工作量已用两种方式验证。窗口报告与原始采样按单调时间计算的计数差分一致。轮次计数又通过相邻差分求和核对，应用操作数与各操作计数之和一致。 [窗口、选中样本和操作对账](phase-9-shared-hybrid-windows.json) · [执行顺序及退出状态](phase-9-shared-hybrid-capacity.txt)

## 复现

在同一构建版本执行两次，分别使用独立输出目录。第二次追加 `--hybrid-coalesce-due`。Worker 配置使用显式 Hybrid、正的 `hybrid_event_interval` 与可选 `hybrid_coalesce_due: true`。

~~~sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-hybrid-share-a4 \
  --scenarios mmo --workers 4 --etcd-members 3 --entities 1000 --observers 64 --movers 64 \
  --duration 40s --round-interval 5s --max-bot-start-lag-ms 250 --batch-aoi \
  --revisioned-work-index --fused-work-tick-read --revision-hinted-work-tick-read \
  --durable-tick-parallelism 8 --world-size 4096 --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 \
  --min-worker-tick-hz 18 --seed 42 --timeout 150 --mmo-distribution cross-all --parallelism 8 \
  --aoi-limit 512 --durable-handoff-batch --durable-target-commit --durable-motion-batch-size 94 \
  --hybrid-event-ms 25
~~~

复现两 Worker 试验时，使用各组对应的提交和上述工作量参数。正式版本的 `report.json` 和 `worker-cadence.json` 记录启用状态，`worker-ticks.jsonl` 记录 Worker 观测。原生和全库命令见 [调度架构](../architecture/simulation.md) 与下方工具链记录。

## 工具链检查

Go 1.27.1 在追踪提交上通过全库普通、竞态与静态检查。Go 1.23.0 在同一提交上通过全库短测、Hybrid 与 Worker 追踪原生用例，以及 Linux amd64、arm64 命令构建。共用调度提交执行了 `make fuzz`、`make demo` 和容量工具测试。工具测试覆盖开关配置及共享计数采集。 [全库检查](phase-9-shared-hybrid-verify.txt) · [最低工具链](phase-9-shared-hybrid-go123.txt) · [模糊测试与示例](phase-9-shared-hybrid-fuzz-demo.txt) · [工具测试](phase-9-shared-hybrid-python.txt)

~~~sh
go test -race ./internal/meshnode -run '^Test(CoalescedHybrid|HybridCadence)' -count=1
go test ./tests/distributed -run '^TestNativeHybrid' -count=1 -v
GOFLAGS=-race GORACE=halt_on_error=1 go test ./tests/distributed -run '^TestNativeHybrid' -count=1 -v
make -j2 verify
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tools -p '*_test.py' -v
~~~
