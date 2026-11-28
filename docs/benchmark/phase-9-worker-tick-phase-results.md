# 持久 Worker 的固定 Tick 错峰对照

候选源码 `c97432929d17442d12a114b3fb3430699a66bf8c`，研究分支为 `research/durable-tick-phase`。本机 Apple M4、macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1。每个试验使用三位同机原生 etcd 投票成员。Worker 与 Bot 二进制按固定源码预先构建，试验之间复用对应文件。各轮记录提交、二进制 SHA-256、调度配置和实际退出状态。

## 调度与权威

实验运行时允许按节点指定 UTC Unix epoch 周期内的相位。Worker 把第一个未来边界投影到本地单调时钟，后续按原名义周期推进。落后时跳过逾期槽位。原有单次积分步长、到期事件先后、拓扑和成员围栏继续参与同一授权流程。实验开关适用于单一节拍的持久 Worker，独立 Hybrid 事件轮询需要单独试验。

本机两个 Worker 的原生普通和子进程竞态测试验证了同一 1 秒周期内偏移 100 ms、600 ms 的实际启动。测试同时检查 UTC 模相位与同周期起点差。实体固定步长跨区后，新权威继续步进，旧 Fence 返回 HTTP 409。原生持久记录与两端查询均核对实体唯一。定向竞态覆盖长暂停后的跳槽、兼容到期事件及取消。 [测试日志](phase-9-worker-tick-phase-verify.txt)

## 八 Worker 等量窗口

每轮 5,000 实体、256 运动实体和 256 观察者，沿多个共享边界发压。名义 Tick 20 Hz。负载窗口 60 秒，每 5 秒发起一次，种子 42。A 启动现有 Worker 调度。B 使用相同构建的等间隔相位。运行顺序为 A1、B1、B2、A2。容量窗口关闭 OTLP 追踪。

各轮均完成 12 轮、3,072 次输入和 6,168 项应用操作，应用与 Tick 错误均为零。发压记录保留缺发、启动滞后和中断检查。每位 etcd 投票成员在每个窗口取得 30 个完整样本，各集群在所测区间保持一位 Leader。不同轮次的 Leader 进程编号有所变化。

| 顺序 | 最慢 Worker 成功 Tick Hz | 输入 P99 ms | 已确认同 Cell 批量运动记录 |
|---|---:|---:|---:|
| A1 | 9.050 | 347.080 | 141,134 |
| B1 | 9.245 | 333.005 | 145,410 |
| B2 | 8.901 | 345.182 | 139,108 |
| A2 | 8.715 | 341.468 | 137,984 |

两次对照的最慢 Worker 节拍均小幅提高，输入尾延迟变化方向不同。基线两轮之间的节拍差超过任一对照的增量。四轮均低于 18 Hz 工程门槛。候选留在研究分支，发布调度沿用现有路径。成功节拍、操作量和确认运动记录已用容量报告与原始计数差分复核，计数通过相邻采样差分再次核对。 [容量窗口、发压与投票成员](phase-9-worker-tick-phase-capacity.json)

## OTLP 起点与时段重叠

四 Worker 的诊断使用 512 实体、32 运动实体、32 观察者，窗口 24 秒，每 2 秒发起一次。启用本机 OTLP 并根据实例标识解析 `world.tick` 根与子阶段。以 2 ms 为起点距离阈值，统计至少有一个其他 Worker 近邻起点的 span 占比。重叠时长为同一操作由至少两个不同 Worker 同时执行的墙钟区间总和。每个操作与其他操作分别统计。采样阶段包括锁等待，运动阶段还包括批次规划。区间可定位阶段级重叠。

A 为发布版调度。B 和 C 共用以 Unix epoch 相位启动的计时器，B 均匀错开相位，C 显式设置所有偏移为零。三组各完成 12 轮、384 次输入，应用错误和采集器拒绝均为零。各 Worker 的导出失败与丢弃计数在发压前后的抓取间无增量。

| 组 | 采样起点有近邻的占比 | 采样阶段重叠 s | 运动批阶段重叠 s | 最慢 Worker 成功 Tick Hz |
|---|---:|---:|---:|---:|
| A · 发布调度 | 47.812% | 6.761 | 7.958 | 14.663 |
| B · 均匀错峰 | 14.539% | 7.884 | 7.901 | 13.789 |
| C · 同相对齐 | 63.981% | 8.179 | 11.290 | 13.648 |

相同计时器下，B 的起点比 C 更分散。与 A 对照时，B 的近邻占比更低，采样重叠时长增加。单次本机诊断用于辨认阶段起点和重叠模式，存储排队时间还需独立测量。近邻占比和重叠时间已用两种方式验证，分别比较滑动窗口和逐对枚举，以及事件扫线和按基本区间重新计算并发占用。 [追踪窗口与阶段采样](phase-9-worker-tick-phase-trace.json)

## 复现

~~~sh
git worktree add --detach /tmp/dwe-phase-study c97432929d17442d12a114b3fb3430699a66bf8c
cd /tmp/dwe-phase-study
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-phase-a1 \
  --scenarios mmo --workers 8 --etcd-members 3 --entities 5000 --observers 256 --movers 256 \
  --duration 60s --round-interval 5s --max-bot-start-lag-ms 250 --batch-aoi \
  --revisioned-work-index --fused-work-tick-read --revision-hinted-work-tick-read \
  --durable-tick-parallelism 8 --world-size 4096 --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 \
  --min-worker-tick-hz 18 --seed 42 --timeout 180 --mmo-distribution cross-all --parallelism 16 \
  --aoi-limit 512 --durable-handoff-batch --durable-target-commit --durable-motion-batch-size 94 \
  --etcd-sample-ms 2000
~~~

按实验顺序使用新输出目录。B 追加 `--worker-tick-phase staggered`。诊断按四 Worker 的参数运行并将 `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` 指到本机接收器。C 使用 `--worker-tick-phase aligned`。从研究分支提取的接收器经 loopback HTTP 和合成错峰用例验证，源码提交为 `89c2ba27cdc536ef85f8c585c6ae4024b680eb1b`。

~~~sh
git show research/durable-tick-phase:tools/phase_probe.py > /tmp/dwe-phase-probe.py
python3 /tmp/dwe-phase-probe.py receive --output /tmp/dwe-phase-traces --seconds 180
python3 /tmp/dwe-phase-probe.py summarize --capture /tmp/dwe-phase-traces \
  --report /tmp/dwe-phase-b/mmo-4/report.json --period-ns 50000000
~~~

~~~sh
go test -race ./internal/meshnode -run '^(Test(First)?TickPhase|TestRunAtTickPhase|TestHybridCadence|TestCoalescedHybrid)' -count=3
GOFLAGS=-race go test ./tests/distributed \
  -run '^TestNativeDurableWorkersKeepFixedMotionWithSeparatedTickPhases$' -count=1 -v
~~~
