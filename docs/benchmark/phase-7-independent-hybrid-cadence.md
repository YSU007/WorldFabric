# 持久 Hybrid 独立节拍验收

引擎源码 `cb198ec521ac3e6c80c58bec721cab4b9b2add96`。本机 Apple M4、macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1。原生用例由真实 etcd 和两个独立 Worker 执行。竞态用例将 `GOFLAGS=-race` 传给测试和子进程构建。Go 1.23.0 另运行原生定向、短测和 Linux amd64、arm64 构建。 [原生和竞态](phase-7-independent-hybrid-native.txt) · [最低工具链](phase-7-independent-hybrid-go123.txt) · [全库](phase-7-independent-hybrid-verify.txt)

| 场景 | 配置 | 观察 |
|---|---|---|
| 事件周期短于运动周期 | 事件 50 ms，速度步 4 s | 第一条运动步前 SLG 已按持久定时器跨 Cell，旧 Fence 拒写。原生普通与竞态样本分别经过 17、18 次事件轮询，运动计数均为零。首个运动 Tick 一次推进 MMO 并通过批量 Ready 交接。 |
| 事件周期长于运动周期 | 事件 3 s，速度步 125 ms | 观察到运动已执行两轮且事件轮询计数为零时，带超期任务的实体在原位置和原权威版本，另一实体继续前进。到期日志确认一次写入且发生在前者恢复移动前。 |
| 默认 Hybrid | 省略事件周期 | 同一持久世界同时处理 MMO 与 SLG，并保留原有跨区、到期、AOI 和回放行为。 |

用例直接读取持久行和日志验证位置、期限、Epoch、Fence 和回执，独立通过 Prometheus 计数观察两个轮次。内存后端定向用例验证重启换代、已采样运动遇到后来入队的超期命令、事件轮询对运动阶段指标的隔离，以及并行命令提交后的投影保留。融合工作读取用例验证事件从当前记录读出定时器，下一轮运动仍能融合读取并验证现有数据。计数用于确认样本的先后关系，配置周期为名义值。

~~~sh
go test ./tests/distributed \
  -run '^TestNativeHybrid(EventPollHandoffBeforeFirstMotionTick|MotionWaitsOnlyForItsOwnDueEvent|WorldRunsMMOAndSLGConcurrently)$' -count=1 -v
GOFLAGS=-race GORACE=halt_on_error=1 go test ./tests/distributed \
  -run '^TestNativeHybrid(EventPollHandoffBeforeFirstMotionTick|MotionWaitsOnlyForItsOwnDueEvent|WorldRunsMMOAndSLGConcurrently)$' -count=1 -v
make verify
~~~

## 同机容量对照

容量工具源码 `adaa79a2b384ce365b44444e6b518cb473c53108`。一个主机运行两个 Worker 和三个独立 etcd 投票进程。使用同一构建版本、256 个实体、24 个运动实体、24 个观察者和跨边界的 MMO 发压分布。每个样本发压 25 秒，按 1 秒固定间隔发起。每组完成 25 轮、600 次输入及 1,250 次应用操作，未出现应用错误。该工作负载用于测量额外轮询的代价，实际到期定时器的语义由上述原生用例检查。

| 顺序 | 事件周期 | 最慢 Worker 运动 Hz | 最慢 Worker 事件 Hz | 18 Hz 运动门槛 |
|---|---|---:|---:|---|
| A1 | 默认随运动 | 17.985 | — | 低于门槛 |
| B1 | 25 ms | 17.695 | 23.781 | 低于门槛 |
| B2 | 25 ms | 18.133 | 25.088 | 通过 |
| A2 | 默认随运动 | 18.834 | — | 通过 |

实际事件周期受同一 Worker 上的运动、存储和观察负载影响。两个独立轮询样本均低于配置推算的 40 Hz。一组默认样本和一组独立轮询样本未通过运动门槛。结果用于给出本机开销和采集基线。更大热点规模和独立物理节点仍待验收。吞吐与操作数已用两种方式验证，使用容量工具的窗口报告及从原始计数、时间戳和分操作记录进行的独立精确差分。 [窗口和首尾采样](phase-7-independent-hybrid-capacity-windows.json) · [命令返回](phase-7-independent-hybrid-capacity-run.txt) · [工具测试](phase-7-independent-hybrid-tooling.txt) · [模糊测试与示例](phase-7-independent-hybrid-fuzz-demo.txt)

~~~sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-hybrid-cadence-check \
  --scenarios mmo --workers 2 --etcd-members 3 --entities 256 --observers 24 --movers 24 \
  --duration 25s --round-interval 1s --max-bot-start-lag-ms 250 --batch-aoi \
  --revisioned-work-index --fused-work-tick-read --revision-hinted-work-tick-read \
  --durable-tick-parallelism 8 --world-size 4096 --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 \
  --min-worker-tick-hz 18 --seed 42 --timeout 150 --mmo-distribution cross-all --parallelism 8 \
  --aoi-limit 512 --durable-handoff-batch --durable-target-commit --durable-motion-batch-size 94 \
  --hybrid-event-ms 25
~~~

默认样本省略 `--hybrid-event-ms`。为每一轮使用独立的输出目录。配置的事件周期、原始计数和测量结果分别写入 `report.json`、`worker-ticks.jsonl` 与 `worker-cadence.json`。
