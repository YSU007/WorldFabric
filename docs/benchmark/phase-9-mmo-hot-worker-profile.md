# Phase 9 · MMO 热点 Worker 的 CPU 和阶段对照

使用 `cdd9dab` 的已发布权威路径，Apple M4、macOS arm64、Go 1.27.1、原生 etcd 3.7.1。启动四个独立 Worker，世界采用 4,096 × 4,096、Chunk 边长 16、20 Hz。bot 沿多个共享边界驱动 5,000 个实体、256 个运动实体和 256 个观察者，计划负载 60 秒。仅在 `node-1` 的回环运维端口采集一次 CPU。采样用于定位，容量验收使用独立运行。 [原始时间窗与累计计数](phase-9-mmo-hot-worker-profile-window.json)

CPU 请求在正式负载开始后 1.559 毫秒发起，单调请求耗时 15.149564083 秒。pprof 原始数据共 301 个 10 ms 样本，CPU 样本累计 3.010 秒。Python 与 AWK 各自从 pprof 解码数据复核。平坦样本中 syscall 和 Go Runtime 线程唤醒占较前位置。累计调用包含 HTTP 处理、Go GC、本地投影及运动命令。采样进程是 `node-1` World Worker。 [平坦 CPU 视图](phase-9-mmo-hot-worker-pprof-flat.txt) · [累计 CPU 视图](phase-9-mmo-hot-worker-pprof-cumulative.txt)

与 CPU 请求完全重合的 60 次节拍抓取覆盖 155 个成功 Tick，成功频率为 10.429 Hz。阶段增量和时长已用 Python 十进制及 JavaScript 整数重算。整个负载窗口内，`node-1` 为 13.307 Hz。bot 完成 89 / 1,200 回合，45,746 项操作中的错误计数为零。

| CPU 请求内计时组 | 计数 | 均值 ms |
|---|---:|---:|
| Tick 采样 | 155 | 25.261 |
| 同 Cell 运动批 | 155 | 17.431 |
| 逐实体任务 | 155 | 46.632 |
| 投影发布 | 155 | 5.826 |
| Prepare 分段锁等待 | 124 | 4.944 |
| Prepare 锁内存储 | 124 | 13.340 |
| Ready | 117 | 15.295 |
| Commit | 117 | 15.679 |
| Activate | 117 | 7.537 |

阶段计时包括运行内开销和等待，事件计数按实际尝试独立累积。长期的节点节拍仍受跨区工作量影响。当前阶段均值用于评估减少 Commit 读取往返的价值，并保留针对 etcd 与跨机传输的独立采样位置。

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-mmo-hot-worker \
  --workers 4 --scenarios mmo --entities 5000 --observers 256 --movers 256 --duration 60s \
  --batch-aoi --revisioned-work-index --durable-tick-parallelism 8 --durable-handoff-batch \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 --seed 42 --timeout 300 \
  --mmo-distribution cross-all --parallelism 16 --aoi-limit 512 --profile-worker 1 --profile-seconds 15
```
