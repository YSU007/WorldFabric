# 目标侧原子完成运动移交的原生对照

2026-11-27，Apple M4、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1。源码 `ed87579ad72a3cc46934d0823087014bf40b608f`。三个本机投票成员共享同一次基准运行，各组固定已确认的 leader 客户端端点。每组重复三次、每次计量八批。每行报告三个样本中位数。

夹具计量成功 Prepare 之后的完整存储序列。原路径含目标 Ready 精确读和写、源直接比较提交、目标确认读。目标侧完成路径含同批权威读和合并写、目标确认读及源确认读。两组每批固定四次存储 HTTP，Ready 与 Commit 两次复制写合为一次，实际运行路径相应将两次节点 HTTP 合为一次。基准时延仅计存储层。

| 批实体数 | 处理路径 | ms/批 | 请求正文 B/批 | 响应正文 B/批 | 堆分配 B/批 |
|---:|---|---:|---:|---:|---:|
| 1 | 传统 | 23.396760 | 9,812 | 8,311 | 103,063 |
| 1 | 目标完成 | 11.120636 | 5,851 | 12,465 | 100,588 |
| 12 | 传统 | 33.549995 | 95,901 | 60,370 | 1,082,430 |
| 12 | 目标完成 | 17.474208 | 49,503 | 93,506 | 859,707 |

复核使用 Python Decimal 排序与 JavaScript 的三值中位数等式。成员、请求次数与中位数已用两种方式验证。请求与响应体积为客户端 HTTP 正文，包含确认读的真实响应。夹具台数、请求路由和负载固定，现场 Raft 字节及磁盘放大需单独测量。 [原始基准](phase-9-target-finalize-native.txt) · [基准成员](phase-9-target-finalize-native-voters.json)

## 故障验收

真实 etcd 用例捕获已成功的目标 Commit，核对没有单独持久 Ready，逐行确认记录与使用标记均比较原 Prepare 修订。代理丢弃已经成功的 Commit 应答，测试停止多数派。少数派期间权威读写拒绝。恢复后确认原 MigrationID 的终态、单次位移、保留的计时器、旧 Fence 拒写及命令回执只结算一次。传统移交的同类故障用例仍通过。

定向竞态还覆盖过期修订、非委托请求、部分批次、重复 EntityID、两端成员及拓扑竞争、冻结布局不发布、目标旧端点、虚假提前应答和成功写后 EOF。首次测试夹具在成员已在线时申请 V2 工作索引，触发预期保护。正式夹具调整为成员注册前开放索引。 [验收日志](phase-9-target-finalize-verification.txt)

## 三投票成员 MMO 热点对照

两组使用同一代码，分别启动独立的三个投票成员。固定 4 Worker、5,000 实体、256 个移动玩家、256 个观察者、4,096 × 4,096 地图、跨多边界热点和 60 秒申请负载。唯一运行策略差异为 `--durable-target-commit`。真实成员、计数、频率和分位数已用两种方式验证。

| 观测 | 传统 | 目标完成 |
|---|---:|---:|
| 完成应用回合 / 请求回合 | 20 / 1,200 | 21 / 1,200 |
| 应用操作 / 错误 | 10,280 / 0 | 10,794 / 0 |
| 最慢 Worker 成功 Tick | 3.050 Hz | 3.741 Hz |
| 输入 P95 ms | 316.777 | 293.377 |
| 共享观察采集 P95 ms | 219.279 | 197.674 |
| 目标完成端点成功批次 | 0 | 268 |

正式窗口的最慢 Worker 在两组均为 node-1。它的实体任务均值由 116.837 ms 降至 80.397 ms，分别有 184 和 226 个样本。目标完成组的 Prepare 存储部分均值为 57.252 ms。两组均低于 18 Hz 工程门槛。一次成对本机样本会受负载时序和共享盘波动影响。功能保持显式开启，独立物理节点和生产延迟预算仍待验收。 [正式窗口及成员记录](phase-9-target-finalize-windows.json)

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-target-finalize \
  --scenarios mmo --workers 4 --etcd-members 3 --entities 5000 \
  --observers 256 --movers 256 --duration 60s --batch-aoi \
  --revisioned-work-index --durable-tick-parallelism 8 --world-size 4096 \
  --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 --min-worker-tick-hz 18 \
  --seed 42 --timeout 480 --mmo-distribution cross-all --parallelism 16 \
  --aoi-limit 512 --durable-handoff-batch --durable-target-commit
```

传统对照使用同样参数并保留默认目标提交策略。原生基准使用专用测试集群当前 leader 的客户端端点。

```sh
DWE_BENCH_ETCD=http://127.0.0.1:12379 GOMAXPROCS=2 go test -p 1 \
  ./internal/authority -run '^$' -bench '^BenchmarkNativeTargetFinalize$' \
  -benchmem -benchtime=8x -count=3 -v
```

源码通过全库常规、竞态、Go vet、示例、Go 1.23 快速测试、迁移模糊测试及 Linux arm64、amd64 构建。 [验收日志](phase-9-target-finalize-verification.txt)

## 真实新旧 Worker 混合运行

在独立回环存储中同时运行试验源码和上一发布提交 `4c918bd` 的 `worldd`。旧 Worker 使用去掉新增字段的同样配置。MMO 烟测使用 1,000 实体、128 个移动玩家和 128 个观察者，运行 15 秒。新 Worker 的目标完成调用失败计数增加 92，旧 Worker 的未知路由 4xx 同样增加 92。旧 Worker 的传统批 Ready 增加 99 次成功，包含从新路径回退的请求。共完成 55 回合、14,190 次应用操作，错误为零。已用两种方式验证计数。本次用于协议兼容验收。 [报告及端点计数](phase-9-target-finalize-mixed.json)
