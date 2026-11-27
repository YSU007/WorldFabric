# SLG 摄像机 Chunk 覆盖

2026-11-27，Apple M4、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1。两次独立回环运行使用源码 `6c02868829ca793692c26585252069f3f20e007c`，固定 8 Worker、单成员 etcd、10,000 实体、256 个行军部队和 4,096 × 4,096 地图。Chunk 边长 16。摄像机按平移场景移动，Worker 目标 20 Hz，工程门槛 18 Hz。

| 观测 | 512 摄像机 | 5,000 摄像机 |
|---|---:|---:|
| 请求负载秒数 | 30 | 60 |
| 完成采集回合 / 请求回合 | 120 / 600 | 299 / 1,200 |
| 成功候选查询 HTTP 响应 | 120 | 299 |
| 全部应用操作 / 错误 | 92,572 / 0 | 1,572,209 / 0 |
| 其中摄像机本地投影 | 61,440 | 1,495,000 |
| 实际 HTTP 请求 | 31,424 | 77,575 |
| HTTP 请求正文 B | 2,040,785 | 4,576,072 |
| HTTP 响应正文 B | 61,957,459 | 354,191,710 |
| 整批摄像机采集 P50 / P95 / P99 / P99.9 ms | 27.642 / 40.503 / 48.675 / 115.274 | 46.277 / 94.429 / 149.643 / 398.843 |
| 行军抵达 | 36 | 112 |
| 最慢 Worker 成功 Tick | 19.920 Hz | 19.188 Hz |

全部 Worker 通过节拍门槛。表中的采集延迟针对整个摄像机批次，投影次数包含共享快照后的本地计算。相应的行军命令与抵达轮询会产生独立的 HTTP 请求。建档耗时分别为 168.655 s 和 98.651 s，从正式窗口排除。成功 Tick、应用计数和候选查询计数已用两种方式验证。

超过 256 个精确区域时，默认完整采集。启用 `slg.Config.CameraChunkCoverage` 后为大型摄像机选择使用有界 Chunk 位图。容量工具开关为 `--slg-chunk-coverage`，bot 直接运行时使用 `-slg-chunk-coverage`。较小的选择继续使用精确候选。在本场景中，覆盖全图的位图最多 65,536 bit，原始体积 8,192 B。Chunk 选择可包含边界附近的额外候选，每个摄像机最终仍使用原视口、战争迷雾和 LOD。部队轨迹可跨越权威所在 Cell，因此继续在整个 Space 查询部队候选。输入超出位图预算或旧 Worker 不支持时可回到完整采集。

合并源码 `380c1a6f7fc86c1ae1661289ff2b29264ce63e14` 的真实三 Worker 定向竞态测试连续两次通过。261 个摄像机触发实际 Chunk 覆盖查询，逐项核对可见结果与同场景的完整快照。场景同时覆盖跨两个 Cell 的未提交轨迹位置、边界、改道、停军、权威迁移和战争迷雾。

## 同密度完整采集对照

以位图修订的直接父版本 `f88e380c81c9eaef29e96a48246b79c91e6e4e7f` 重跑完全相同的单成员、5,000 摄像机工作负载。该版本在摄像机区域过多时使用完整采集。两组候选端点计数分别确认对应实际路径。

| 观测 | 完整采集 | Chunk 位图 |
|---|---:|---:|
| 完成采集回合 | 595 | 299 |
| 应用操作 / 错误 | 3,128,281 / 0 | 1,572,209 / 0 |
| 候选端点成功响应 | 0 | 299 |
| 最慢 Worker 成功 Tick | 19.975 Hz | 19.188 Hz |
| 整批采集 P50 / P95 / P99 / P99.9 ms | 27.143 / 32.931 / 37.657 / 60.446 | 46.277 / 94.429 / 149.643 / 398.843 |
| HTTP 请求正文 B | 2,003,561 | 4,576,072 |
| HTTP 响应正文 B | 1,174,526,110 | 354,191,710 |

按完成回合归一化后，位图每回合约减少 39.990% HTTP 响应正文，增加请求正文并延长整批采集。归一化按发压端所有请求计量，含同期的行军命令及到达轮询。延迟和归一化已用两种方式验证。两组各为一次运行，主机和持久化开销存在波动。发布策略将完整采集设为默认，带宽预算较紧的部署可按实测显式开启 Chunk 位图。 [完整采集原始窗口](phase-9-camera-chunk-coverage-control.json)

## 三投票成员实测

两组各自启动三个真实投票成员，使用上表相同的 5,000 摄像机工作负载。位图组源码为 `380c1a6`，默认完整采集为 `feff742`。两个样本的全部 Worker 均通过工程门槛。

| 观测 | 默认完整采集 | Chunk 位图 |
|---|---:|---:|
| 完成采集回合 | 348 | 344 |
| 应用操作 / 错误 | 1,829,798 / 0 | 1,808,775 / 0 |
| 候选端点成功响应 | 0 | 344 |
| 行军抵达 | 112 | 112 |
| 最慢 Worker 成功 Tick | 19.654 Hz | 19.724 Hz |
| 整批采集 P50 / P95 / P99 / P99.9 ms | 30.643 / 41.468 / 70.520 / 121.488 | 33.997 / 46.460 / 81.301 / 96.354 |
| HTTP 请求正文 B | 1,380,614 | 5,188,558 |
| HTTP 响应正文 B | 686,971,004 | 407,566,353 |

真实成员列表与端点状态、操作计数和频率已用两种方式验证。测试有不同的 leader 和存储时延。独立物理组网、更大实体和行军规模仍待验收。 [默认完整采集原始窗口](phase-9-camera-default-quorum-window.json) · [位图原始窗口](phase-9-camera-chunk-coverage-quorum.json)

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-camera-5000 \
  --scenarios slg --workers 8 --entities 10000 --observers 5000 --movers 256 \
  --duration 60s --batch-aoi --slg-chunk-coverage --revisioned-work-index --durable-tick-parallelism 8 \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 \
  --min-worker-tick-hz 18 --seed 42 --timeout 480 --slg-distribution pan

go test -race -p 1 ./tests/distributed \
  -run '^TestSLGCameraCandidatesAcrossUncommittedCells$' -count=2 -v
```

[正式窗口](phase-9-camera-chunk-coverage-window.json) · [候选端点窗口](phase-9-camera-chunk-coverage-routes.json) · [原生定向测试](phase-9-camera-chunk-coverage-native-tests.txt)

合并验收通过全库测试、竞态、Go vet、示例、Go 1.23 快速套件、复制模糊测试和 Linux arm64、amd64 编译。 [合并验收](phase-9-camera-chunk-coverage-verification.txt)

默认及显式配置通过定向 Go 竞态与 Python 工具测试。 [采集策略定向验收](phase-9-camera-selection-policy-focused.txt)

CLI 烟测以四个本机 Worker 运行 512 个摄像机。显式启用位图后的 40 个采集回合均收到候选端点成功响应，计数已用两种方式验证。三投票成员的默认样本通过端点计数确认了完整采集。 [CLI 报告及端点计数](phase-9-camera-selection-policy-cli.json)

最终采集策略通过全库常规与竞态测试、Go vet、示例、Go 1.23 快速测试及 Linux arm64、amd64 构建。 [最终验收](phase-9-camera-selection-policy-verification.txt)
