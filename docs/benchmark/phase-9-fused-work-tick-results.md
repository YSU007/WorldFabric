# 融合工作索引读取对照

2026-11-27，Apple M4、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1。试验通过一次线性一致事务读取完整索引前缀、预测活跃实体、成员和拓扑。融合结果覆盖全部当前必读行时直接使用。覆盖不足时保留完整索引，重新读取全部必需行及围栏证明。 [ADR](../adr/0018-fused-work-tick.md)

## 原生存储

每组 1,250 个本地实体，固定三投票成员中的 leader 客户端端点。每行是三个八次采样的中位数。校验结果包含实体最新修订、状态和同一或更新的围栏证据。采样外通过真实权威提交更改实体。受控试验代码为 `02672e4023f5e5144f6b6d91c980fea7860aff76`。两个源码版本的差异限于基准夹具。

| 工作集 | 路径 | ms/采样 | 范围 HTTP | 事务 HTTP | 请求正文 B | 响应正文 B |
|---|---|---:|---:|---:|---:|---:|
| 64 活跃，稳定 | 普通 | 5.757557 | 1 | 1 | 10,117 | 457,558 |
| 64 活跃，稳定 | 融合 | 5.642005 | 0 | 1 | 10,114 | 457,492 |
| 64 活跃，每样本更换 | 普通 | 7.016245 | 1 | 1 | 10,266 | 463,091 |
| 64 活跃，每样本更换 | 融合 | 7.897646 | 0 | 2 | 20,054 | 645,414 |
| 94 活跃，超界 | 普通 | 6.686880 | 1 | 1 | 14,587 | 545,248 |
| 94 活跃，超界 | 融合配置 | 6.376630 | 1 | 1 | 14,587 | 545,248 |

切换活跃实体的夹具固定引入预测缺失，保留安全回退的原生开销。超界两组走相同读取。表内时长、分布和计数已用两种方式验证。网络字节列只覆盖客户端 HTTP 正文。

初次基准在填充存量记录后创建拓扑，触发拓扑引导事务上限，计时未成立。将拓扑创建移至空世界后，正式原生测试通过。存储、权威、Worker 和协议定向竞态及 Python 工具测试通过。 [原始日志](phase-9-fused-work-tick-native.txt) · [原生成员及结果](phase-9-fused-work-tick-native.json)

## 同构建 MMO 热点

在同一源码 `9f4184a69a5f27d267a71909ddae1b89dc6b7383` 上各运行一次。两组各启动四个 Worker 和三个本机投票成员，均开启 V4、修订工作索引、批量观察。负载固定 5,000 实体、256 个移动玩家、256 个观察者、多边界往返和 60 秒申请时长。

| 指标 | 普通 | 融合 |
|---|---:|---:|
| 最慢 Worker 成功 Tick | 3.583 Hz | 3.401 Hz |
| 最慢 Worker 索引与权威采样均值 ms | 57.324 | 44.692 |
| 最慢 Worker 实体作业均值 ms | 84.310 | 121.590 |
| 输入 P95 ms | 308.768 | 287.892 |
| 观察采集 P95 ms | 190.742 | 204.126 |
| 完成回合 / 请求回合 | 20 / 1,200 | 22 / 1,200 |
| 应用操作 / 错误 | 10,280 / 0 | 11,308 / 0 |

两组最慢 Worker 均为 node-2。工作采样均值包含范围、融合、后续权威读及本地合并，按该 Worker 的采样总数计算。启动至场景结束的计数含装载，融合尝试 7,320 次，完整命中 3,282 次，覆盖缺失 4,038 次，无容量拒绝。正式负载频率、阶段和累计计数已用两种方式验证。 [完整窗口及成员记录](phase-9-fused-work-tick-windows.json)

两组低于 18 Hz。采样均值改善与实体作业耗时上升并存，独立窗口不足以分离外部运行波动与优化因果。发布路径保留普通读。融合选项保存在研究分支。后续优先验证变化集合中重复读量及应用输入的复制写排队。

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-fused-work-tick \
  --scenarios mmo --workers 4 --etcd-members 3 --entities 5000 \
  --observers 256 --movers 256 --duration 60s --batch-aoi \
  --revisioned-work-index --durable-tick-parallelism 8 --world-size 4096 \
  --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 --min-worker-tick-hz 18 \
  --seed 42 --timeout 480 --mmo-distribution cross-all --parallelism 16 \
  --aoi-limit 512 --durable-handoff-batch --durable-target-commit --fused-work-tick-read
DWE_BENCH_ETCD=http://127.0.0.1:12379 GOMAXPROCS=2 go test -p 1 \
  ./internal/authority -run '^$' -bench '^BenchmarkNativeFusedWorkTick$' \
  -benchmem -benchtime=8x -count=3 -v
```

运行普通对照时去掉 `--fused-work-tick-read`。
