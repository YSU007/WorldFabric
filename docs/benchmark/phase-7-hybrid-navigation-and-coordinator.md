# Hybrid、服务端绕障和 Coordinator 重启

集成源代码 `de97bdc6fee4e9718430cba0065c5b073b0c9723`。本机 macOS 26.5 arm64、Go 1.27.1、真实 etcd 3.7.1。测试分别启动独立 Worker 和存储进程。竞态样本通过 `GOFLAGS=-race` 同时编译测试及 Worker 子进程。Coordinator 用例也如此编译协调器。最低工具链 Go 1.23.0 执行短测试和 Linux 目标构建。 [集成原始日志](phase-7-hybrid-navigation-and-coordinator-native.txt) · [最低工具链](phase-7-hybrid-navigation-and-coordinator-go123.txt)

## 显式 Hybrid 双 Profile

同一持久 World/Space 显式选择 Hybrid。MMO 玩家与 SLG 部队通过同一个只设西区入口的 Runtime 修改状态。两个实体各自完成西到东交接，旧 Fence 写入返回 HTTP 409。MMO 的位置及公开版本在两次 SLG 到期之间均推进。MMO AOI 和授权 SLG Camera 均可见各自的跨区实体，SLG 镜头保留战争迷雾。部队版本改变和有序持久日志共同确认两个期限各结算一次。重建 Profile 后重放原请求，权威状态保持一致。

此轮样本覆盖默认周期内的积分和持久到期事件。系统独立周期由后续原生和负载用例验证。 [独立节拍验收](phase-7-independent-hybrid-cadence.md)

## 静态绕行

同一静态障碍集供持久 Worker 与 SLG 规划器使用。测试确认直达线段被阻挡，持久化途经点及其每段都避开墙面。授权摄像机按指定时刻插值，观察到部队经墙外绕行。敌方摄像机无该实体视图。Worker 按真实时钟执行航点，在跨区航点更新 Epoch 和 Fence。公开版本和有序日志均确认各航点只结算一次，重复请求保留已抵达状态。改道、取消旧计时器和不可达错误由确定性进程内测试覆盖。

## Coordinator 硬重启

保留原两 Worker 和真实 etcd。测试向独立 Coordinator 进程发送 SIGKILL，确认其 endpoint 无法访问。原命令按原回执重放，新命令在停机期间完成跨 Cell 权威提交，双方完整区域查询都返回一个实体。源的过期写入被拒绝且没有生成回执。当前 Worker 的持久成员身份保持原值。

同一地址使用原 ID 文件重启 Coordinator。分配器从原高水位继续分配，进程级临时成员和路由为空。重启前后的持久权威状态一致。该结果覆盖持久模式对 HTTP Coordinator 的隔离，以及 Coordinator 分配器的本地恢复契约。

## 复现

~~~sh
go test ./tests/distributed -run '^(TestNativeHybridWorldRunsMMOAndSLGConcurrently|TestNativeSLGRoutedMarchDetoursAndSettlesAcrossWorkers|TestDurableWorldSurvivesCoordinatorHardRestart)$' -count=1 -v
GOFLAGS=-race GORACE=halt_on_error=1 go test ./tests/distributed -run '^(TestNativeHybridWorldRunsMMOAndSLGConcurrently|TestNativeSLGRoutedMarchDetoursAndSettlesAcrossWorkers|TestDurableWorldSurvivesCoordinatorHardRestart)$' -count=1 -v
go run ./examples/slg_world -plan-route
~~~
