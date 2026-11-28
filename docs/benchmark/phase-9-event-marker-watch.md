# 事件工作标记 Watch

以固定修订的完整集合、线性控制键及 Watch 显式进度证明同一个目标修订上的 PUT 和 DELETE。该实验保持原有标记格式、规范行读取和权威围栏。启用时仍保留范围计数和精确迁出检查作为回退。 [采样契约](../architecture/durable-worker-index.md#事件-watch-实验)

## 本机微基准

Apple M4，Darwin arm64，Go 1.27.1 和一个本机 etcd 3.7.1 进程。两组每轮用同一形状的已提交事务替换两个标记并更新三个标记，保持前缀存量一致。计时包括对应的存储证明和响应校验。初次建档、触发更新和正式 Worker 工作不计入该测量。每组各三次测量，每次固定 32 个样本。

| 单前缀活跃标记 | 范围计数与返回变更的中位数 | 线性控制键与 Watch 证明的中位数 |
|---:|---:|---:|
| 1,375 | 2.040577 ms | 0.824766 ms |
| 13,750 | 12.748413 ms | 0.863745 ms |

中位数已用两种方式验证。定向普通、竞态和 Go 1.23 构建通过。原生进程验证同一事务的多条变更、安静前缀进度、压缩后重开、断连以及真实 SLG 跨 Worker 抵达时的迁出标记。三投票成员夹具在停止一个存储端点后，仍验证后续权威移交及其来源端标记删除。Linux 带压证据和独立物理节点待验证。 [微基准原始输出](phase-9-event-marker-watch-native-bench.txt) · [定向测试输出](phase-9-event-marker-watch-native-test.txt)

## 复现

使用独立的回环 etcd 测试进程。

~~~sh
DWE_BENCH_ETCD="$test_etcd_url" GOMAXPROCS=2 go test ./internal/authoritykv -run '^$' \
    -bench '^BenchmarkNativeMarkerWatch$' -benchtime=32x -count=3
go test -race ./internal/authoritykv -run '^TestEtcdPrefixWatch'
go test -race ./tests/distributed -run '^TestNativeSLG(ArrivalUsesCompleteWatchInventory|WatchRecoversAfterEtcdEndpointLoss)$'
~~~
