# Phase 3 回环微基准

2026-11-27，Apple M4，32 GB，macOS 26.5 arm64，Go 1.27.1，单 P。协调器及两个 Worker 使用同机有效 TCP/HTTP 连接。两种场景均有一个实体。表为三个样本的中位数，已用统计函数和独立数值排序两种方式验证。[原始输出](phase-3-go-test-bench.txt)。

| 场景 | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| 区域缓存命中并读取远端投影 | 466.1 | 512 | 9 |
| 远程实体移动，路由缓存命中 | 31,814 | 11,963 | 122 |

```sh
go test ./internal/meshnode -run '^$' -bench '^BenchmarkMeshPhase3$' -cpu=1 -benchmem -benchtime=300ms -count=3
```

该微基准对应引入本报告的 Phase 3 提交。全量容器验收单独验证部署与连通。物理跨机延迟、吞吐与容量分位数另行记录。
