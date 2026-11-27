# Phase 9 · 回环 Worker CPU 剖析

在 Apple M4、macOS arm64、Go 1.27.1、etcd 3.7.1 上执行两次真实回环。每次启动独立的 etcd、World Worker 和 bot。MMO 负载生成 64 个实体、16 个观察者和 16 个运动实体。运行代码提交是 `f73f8b8`。 [终端记录](phase-9-loopback-worker-cpu-smoke.txt)

| 负载设置 | 请求采样时长 | 实测请求耗时 | 结果 |
|---|---|---|---|
| 12 秒 | 5 秒 | 5.125229417 秒 | 捕获 CPU profile，`go tool pprof -top` 成功解码 |
| 150 毫秒 | 1 秒 | 1.018371916 秒 | 请求跨过实际负载结束时间，记录拒绝原因 |

第一个采集在正式负载开始后 13.645 毫秒发起，结束后仍有 6.887324250 秒的负载窗口。用 Python 整数差和 JavaScript BigInt 独立检查窗口及产物大小。第二次留下诊断 JSON。定向 Go 竞态与 20 个 Python 工具测试通过。采集烟测用于验证产物和边界，分析压力场景需在独立回环执行。 [窗口原始计数](phase-9-loopback-worker-cpu-windows.json) · [CPU 解码摘要](phase-9-loopback-worker-cpu-top.txt)

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-worker-cpu \
  --workers 1 --scenarios mmo --entities 64 --observers 16 --movers 16 \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --batch-aoi --revisioned-work-index \
  --mmo-distribution hotspot --durable-handoff-batch --tick-sample-ms 100 \
  --profile-worker 0 --duration 12s
go tool pprof -top /tmp/dwe-worker-cpu/mmo-1/worker-0-cpu.pprof
```

四 Worker MMO 活跃节点的 CPU 样本与移交计量见[热点剖析](phase-9-mmo-hot-worker-profile.md)。
