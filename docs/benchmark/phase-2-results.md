# Phase 2 本地微基准

2026-11-27，Apple M4，32 GB，macOS 26.5 arm64，Go 1.27.1。每场景使用一个 P，运行三次。表中为样本中位数，已用统计函数和独立数值排序两种方式验证。[原始输出](phase-2-go-test-bench.txt)。

| 场景 | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| 两 Cell 间交替迁移单实体并更新副本 | 405.3 | 432 | 6 |
| 一次 Cell 边界查询，返回 128 个 Real/Ghost | 15,274 | 13,304 | 9 |

```sh
go test ./engine/world -cpu=1 -run '^$' -bench '^(BenchmarkLocalCellHandoff|BenchmarkBoundaryGhostQuery)$' -benchmem -benchtime=300ms -count=3
```

微基准对应引入本报告的 Phase 2 提交。网络与进程切换的开销在后续阶段单独测量。
