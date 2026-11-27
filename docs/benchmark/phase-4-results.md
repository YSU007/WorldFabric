# Phase 4 权威状态机微基准

2026-11-27，Apple M4，32 GB，macOS 26.5 arm64，Go 1.27.1，单 P。内存事务适配器，两个注册成员，反复迁移同一实体。全状态机包含准备、冻结、传输、Ready、提交和转发。三次样本的中位数为 75,653 ns/op、45,478 B/op、263 allocs/op，已用统计函数和独立数值排序两种方式验证。[原始输出](phase-4-go-test-bench.txt)。

```sh
go test ./internal/authority -run '^$' -bench '^BenchmarkFencedHandoff$' -cpu=1 -benchmem -benchtime=300ms -count=3
```

本基准对应引入本报告的 Phase 4 提交。真实 etcd 与进程故障结果见[阶段进度](../roadmap/progress.md)。存储网络延迟、业务暂停分布与容量压力留待 HA 和性能阶段记录。
