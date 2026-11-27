# 三投票成员的原生端点对照

2026-11-27，Apple M4、macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1。基准源码保存于 `research/etcd-endpoint-routing` 的 `d5f4fbb825bb059a37f0c7c96899bdcb21fe65dd`。

同一三投票成员集群按轮交错运行客户端轮转、只发 leader、只发指定 follower。每个场景每轮读取 12 份 2 KiB 的状态行及相关标记，再执行相同的防护 CAS。基准核对实际各端点请求数量、旧修订拒写、读取与写入版本及最终状态。测试还核对了带引号和无引号的端点状态整数。前后状态与运行内检查使用同一 leader 和 term。

| 端点 | 线性一致读取均值 ms | CAS 写入均值 ms | 读 P95 ms | 写 P95 ms |
|---|---:|---:|---:|---:|
| 全部端点轮转 | 3.152 | 11.893 | 9.174 | 21.461 |
| 固定 leader | 2.554 | 10.632 | 3.740 | 19.648 |
| 固定 follower | 3.165 | 11.399 | 8.904 | 18.170 |

各列为三次 60 轮采样中对应统计值的中位数。已用 Python Decimal 与 Shell 数值排序独立核对。固定端点仅用于实验。发布版维持轮转、线性一致读和已有的未知结果规则。该受控收益量化了请求入口因素，实际高压场景中的多次事务及请求争用另行验证。

```sh
DWE_BENCH_ETCD_CLUSTER='http://127.0.0.1:2379,http://127.0.0.1:3379,http://127.0.0.1:4379' \
  GOMAXPROCS=2 go test -p 1 ./internal/authoritykv -run '^$' \
  -bench '^BenchmarkNativeEtcdEndpointRouting$' -benchtime=60x -count=3 -v
```

使用独立测试集群。端点须属于同一组三投票成员。

[原生对照输出](phase-9-etcd-routing-native.txt) · [前后成员状态](phase-9-etcd-routing-native-cluster.json) · [压力窗口](phase-9-quorum-capacity-results.md)
