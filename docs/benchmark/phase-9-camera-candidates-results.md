# SLG 摄像机候选的回环对照

2026-11-27，Apple M4、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1。在 4,096 × 4,096 地图上运行 8 Worker、10,000 实体、256 个行军部队、256 个摄像机。与先前发布样本使用相同参数。两组各请求 60 秒，单成员 etcd，两个样本均通过 18 Hz Worker 节拍门槛。

| 观测 | 完整帧 `dca1504` | 预选候选 `f88e380` |
|---|---:|---:|
| 完成回合 | 580 | 707 |
| 应用请求 / 错误 | 297,904 / 0 | 363,057 / 0 |
| HTTP 请求正文 B | 1,963,239 | 21,852,216 |
| HTTP 响应正文 B | 1,144,925,935 | 307,777,537 |
| 摄像机快照 P50 / P95 / P99 ms | 28.188 / 35.622 / 49.578 | 11.120 / 19.157 / 31.967 |
| 最慢 Worker 成功 Tick | 19.999729 Hz | 20.002 Hz |

候选只对已知摄像机选择调用受信任候选查询。静态实体按矩形或 Chunk 的并集筛取，部队从所有 Cell 收集候选，再在同一时刻插值。最终视口、战争迷雾和 LOD 使用原投影规则。普通可复用 `CameraSnapshot` 保持完整语义。选择超出候选预算、旧节点不支持时走原完整取样。候选范围变化会降低跨帧共享固定区域缓存的机会。

Worker 的候选端点有 707 次成功响应。两组业务回合数不同，HTTP 正文是发压端全部请求或响应的总和。新路径将几何准备计入采集阶段，逐镜头仍计量可见性与 LOD。数字已用 Python Decimal 和 JavaScript 独立核对。

定向竞态测试以真实 etcd 和三个 Worker 验证尚未提交位置的部队跨越两个 Cell 边界、精确点及 Chunk 边界、改道、停军、权威迁移和战争迷雾。旧端点 fallback、迟到删除及超过单帧体积的版本化分页有相关包回归。

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-slg-candidates \
  --scenarios slg --workers 8 --entities 10000 --observers 256 --movers 256 \
  --duration 60s --batch-aoi --revisioned-work-index --durable-tick-parallelism 8 \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 \
  --min-worker-tick-hz 18 --seed 42 --timeout 480 --slg-distribution pan
```

[正式窗口](phase-9-camera-candidates-window.json) · [完整帧基线](phase-9-slg-10000-loopback-results.md) · [原生场景](phase-9-camera-candidates-native-tests.txt) · [相关包竞态](phase-9-camera-candidates-race.txt)

合并源码 `6ef7d02` 已通过全库测试、竞态检查和示例。 [合并验收](phase-9-profile-integration-verification.txt)
