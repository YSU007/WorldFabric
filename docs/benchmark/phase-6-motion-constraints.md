# 固定 Tick 静态障碍验收

速度约束源代码 `cd99de75337c1797c60e7ca77378331d87409049`。路由兼容补充 `8ad642c6557ed7f1bed480579ddeab37345193c4`。本机 MacBook Air，Apple M4，32 GB，macOS 26.5 arm64。原生进程使用 etcd 3.7.1，Worker 使用 Go 1.27.1。Go 1.23.0 最低版本另跑常规短测试及原生定向场景。所有 Worker 和存储进程各自启动，使用本机回环地址。

## 正确性

- 同 Cell 内穿过窄墙和跨 Cell 穿墙的轨迹均由原 Cell 合批原地停速。状态版本推进，公开位置版本、权威和 Fence 保持原值。无遮挡路径进入目标 Cell，提交一次 Ready-batch 并换发 Fence。双方地图及本地副本帧匹配持久记录。
- Worker 重启时重新验证静态几何，换代后同一轨迹仍被阻挡。显式 Move 与到期定时器依照原有命令规则跨过障碍。旧写者在原 Fence 下被拒绝。
- 省略障碍的新版 Worker 和基线 `f9bfa973532883c27414384cb9e1da281ca96e8b` 的真实旧二进制均在注册之前退出。成员、拓扑和实体持久记录保持原值。旧版不含新配置键，直接验证存储格式兼容围栏。
- 路由发现通过原 v3 字段的严格解码。授权管理响应保留障碍配置。
- 权威单测验证原子与分批几何更新、备用接管、读取重放、规范化以及存储格式失配。几何 fuzz 用有理数边交点独立判断浮点线段判定。

原始数据位于 [Go 1.23 结果](phase-6-motion-constraints-go123.txt)、[真实旧版兼容围栏](phase-6-motion-constraints-native.txt)、[全库验收](phase-6-motion-constraints-verify.txt) 和 [模糊测试](phase-6-motion-constraints-fuzz.txt)。

## 速度命令微基准

同一批短距离无遮挡步进，重复三次，每次固定 200,000 次调用。使用 GOMAXPROCS=2。每组中位数已用两种方式验证，分别使用 Python Decimal 排序取中，以及求和后减去两端极值。 [原始基准](phase-6-motion-constraints-benchmark.txt)

| 静态矩形数 | 中位数 ns/op | B/op | allocs/op |
|---:|---:|---:|---:|
| 0 | 14.65 | 0 | 0 |
| 16 | 44.26 | 0 | 0 |
| 256 | 255.6 | 0 | 0 |

样本覆盖无遮挡的积分与候选过滤。极端浮点尺度和非常接近障碍边缘的查询可能进入有理数路径，存在临时分配。全局 Tick、跨机吞吐和大规模障碍容量需要独立测量。

~~~sh
GOMAXPROCS=2 go test ./engine/movement -run '^$' -bench '^BenchmarkVelocityCommand$' -benchmem -benchtime=200000x -count=3
go test ./tests/distributed -run '^TestDurableMotionBarriersAcrossNativeWorkers$' -count=1 -v
make verify
make fuzz
~~~

混跑复现使用独立 checkout 构建旧 SHA 的 `cmd/worldd`，把二进制的绝对路径传给 `DWE_TEST_LEGACY_WORLDD`。对新旧进程同时启用竞态检测时，旧构建使用 `go build -race`，定向测试使用 `GOFLAGS=-race`。
