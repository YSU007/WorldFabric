# 相同发压量下的守卫速度命令

2026-11-27，Apple M4、macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1。每组启动四个独立 Worker、三个本机 etcd 投票成员。从同一跨多条 Cell 边界的负载生成器创建 5,000 实体、256 个运动玩家和 256 个观察者。Worker 配置 20 Hz，验收 18 Hz。两组源代码均为隔离分支 `research/guarded-velocity-paced` 的 `f33e5084219d496b1a693839d2d4bcd8d102af47`，使用相同的守卫路由提示有效期。合批仅在实验组启用。

正式窗口各覆盖完整的 60 秒。每 5 秒发起一轮，两组各完成 12 轮，没有失约、中断或超时隙。最大发起延迟门槛为 250 ms。相同输入与观察操作总量让比较可以排除闭环实验中的少发输入。期间跨区交接随实际成功 Tick 推进。调度、输入数、节点节拍和延迟数据已用两种方式验证。

| 指标 | 逐条提交 | 合批 |
|---|---:|---:|
| 独立输入 | 3,072 | 3,072 |
| 应用操作 | 6,168 | 6,168 |
| 应用错误 | 0 | 0 |
| 最慢 Worker 成功 Tick Hz | 7.373 | 10.122 |
| 通过 18 Hz 的 Worker | 0 | 1 |
| 输入 P95 ms | 305.242 | 284.184 |
| 输入 P99 ms | 360.768 | 409.777 |
| 最大轮次启动延迟 ms | 2.119 | 2.061 |

合批 Worker 的首尾诊断抓取记录 819 批、2,647 个批内请求，另有 169 个单独派发。没有合批回退或队列饱和拒绝。抓取差值包含准备阶段。合批让部分节点完成更多 Tick，同时输入 P99 变长，最慢节点仍低于验收线。合批保留在隔离分支。 [正式窗口原始记录](phase-9-guarded-cohort-paced-window.json) · [调度证据](phase-9-guarded-cohort-paced-schedules.json) · [之前的闭环对照](phase-9-guarded-cohort-results.md)

```sh
git worktree add --detach /tmp/dwe-guarded-paced-research f33e5084219d496b1a693839d2d4bcd8d102af47
cd /tmp/dwe-guarded-paced-research
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-guarded-paced-control \
  --scenarios mmo --workers 4 --etcd-members 3 --entities 5000 \
  --observers 256 --movers 256 --duration 60s --round-interval 5s \
  --max-bot-start-lag-ms 250 --batch-aoi --revisioned-work-index \
  --durable-tick-parallelism 8 --world-size 4096 --chunk-size 16 \
  --tick-hz 20 --tick-sample-ms 250 --min-worker-tick-hz 18 --seed 42 \
  --timeout 480 --mmo-distribution cross-all --parallelism 16 --aoi-limit 512 \
  --durable-handoff-batch --durable-target-commit
```

合批组使用独立输出目录和 `--durable-guarded-velocity-batch`。三个存储投票成员共享本机物理故障域。

## 当前发布路径的复测

同一发压设置在发布代码 `c73973abb46aae1830c1ad73a927d69a8ba5cb66` 上完成所有轮次，出现 8 次输入错误。应用把多类 409 响应归为操作 ID 冲突，原报告未保存每一次响应码。全新命名空间中每轮使用不同命令 ID，原首尾指标只观测到守卫入口的 4xx。源码显示移交冻结期间旧权威提示仍可见，原守卫请求在一次刷新后结束，符合该负载的冲突表现。

加上只针对明确未提交状态的有界退避后，再运行源提交 `acd60396c86bed66f5d55bc3cc4272cd5825f769`。两个发布样本使用各自新建的真实三投票成员，没有启用守卫合批。复测仍只使用权威条件写入。失败可辨别为暂时的路由不可用或实际操作冲突。未知提交及重试途中返回的 5xx 立即结束，按相同操作 ID 对账。 [协议](../protocols/entity-rpc.md#mmo-守卫速度路由)

| 指标 | 首次发布样本 | 有界重试复测 |
|---|---:|---:|
| 独立输入 | 3,072 | 3,072 |
| 应用操作 | 6,168 | 6,168 |
| 输入错误 | 8 | 0 |
| 最慢 Worker 成功 Tick Hz | 6.552 | 7.561 |
| 输入 P95 ms | 299.858 | 280.384 |
| 输入 P99 ms | 348.975 | 329.887 |

本次复测验证短时移交冲突的处理及原请求重试。两个发布样本及同发压量测试均未通过 18 Hz 的全 Worker 节拍要求。已用两种方式验证。 [本机投票成员](phase-9-guarded-cohort-paced-members.json) · [真实进程及 Go 回归](phase-9-guarded-route-retry-acceptance.txt) · [先拒绝后未知的定向验证](phase-9-guarded-route-retry-combination.txt)

发布复测可在主分支使用上面的容量命令，省略创建研究 worktree 和合批开关，并为每次运行使用新的输出路径。大规模长时运行、独立物理故障域、实际 RPO/RTO 和客户端暂停时间记录在发布验收清单。
