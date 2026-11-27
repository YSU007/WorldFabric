# Phase 5 本地拓扑微基准

2026-11-27，Apple M4，32 GB，macOS 26.5 arm64，Go 1.27.1，单 P。拆分包含 1,024 个实体的本地 Space。三次样本的中位数为 250,145 ns/op、414,765 B/op、1,919 allocs/op，已用统计函数和独立数值排序两种方式验证。[原始输出](phase-5-go-test-bench.txt)。

```sh
go test ./engine/world -run '^$' -bench '^BenchmarkApplyTopologySplit1024$' -cpu=1 -benchmem -benchtime=300ms -count=3
```

本地拓扑变更包含索引重建与实体归属更新。Durable 计划使用独立的事务与网络路径，其成本不能由此结果推断。
