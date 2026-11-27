# 10,000 实体 SLG 回环容量

2026-11-27，Apple M4、32 GB、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1。运行提交 `dca150495ca0f3b6427163ac6a7c127b9c9026ce`，工作树干净。8 个独立 Worker 共用一个本机 etcd。4,096 × 4,096 地图，Chunk 边长 16，256 个行军部队、256 个摄像机，目标 Worker Tick 20 Hz。

| 观测 | 结果 |
|---|---:|
| 创建完成 | 10,000 个实体 |
| 负载执行时间 | 60.020 s |
| 最慢至最快 Worker 成功 Tick | 19.999729–20.000271 Hz |
| 工程节拍门槛 | 18 Hz，通过 |
| 应用回合 | 580/1,200 |
| 应用请求 / 错误 | 297,904 / 0 |
| 行军抵达 / 结束时在途 | 108 / 256 |
| HTTP 请求与响应载荷 | 1,146,889,174 B |
| HTTP 载荷速率 | 19.108 MB/s |

相机批量快照延迟的 P50、P95、P99、P99.9 分别为 28.188、35.622、49.578、65.875 ms。Worker 节拍使用位于正式负载窗内的采样单调时钟差及成功计数。Python Decimal 与 JavaScript 独立核对了节拍、创建数、请求数、行军和载荷量。HTTP 字节统计请求及响应正文。业务回合还包含摄像机处理与到期轮询。

此样本把先前 5,000 实体的回环 SLG 平移场景扩大到 10,000 个实体，运动实体与观察者数量保持一致。两次样本的发布提交不同。更高摄像机和行军密度、跨物理机器以及多成员持久后端仍待测量。 [先前 SLG 对照](phase-9-handoff-prepare-window-results.md#单-worker-与-slg-对照)

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-slg-10000 \
  --scenarios slg --workers 8 --entities 10000 --observers 256 --movers 256 \
  --duration 60s --batch-aoi --revisioned-work-index --durable-tick-parallelism 8 \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 \
  --min-worker-tick-hz 18 --seed 42 --timeout 300 --slg-distribution pan
```

[负载报告与首末采样](phase-9-slg-10000-loopback-window.json)
