# 主 Worker 硬停后的网关会话恢复

2026-11-28，Apple M4、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1。测试源码 `96e099a2942315c0cc7d852dd595b9c9b21df27a`。在同一主机启动三个投票存储进程、两个活跃 Worker、一个同 Cell 备用 Worker、协调器和独立网关。成员租约配置为 3 秒。集群夹具要求三个存储端点都能访问多数派，然后开放测试。

测试用同一认证会话发送两个不同的移动输入，建立已确认的位置与可靠帧基线。强制结束该角色的主 Worker 进程。复用原会话和观察确认序号，顺序轮询 `/v1/observe` 和 `/v1/input`。每轮失败后按夹具的 25 ms 周期重试。观察恢复要求返回原角色、正确位置、原公开版本与递增的位置帧序号。写入恢复要求新请求成功，而且日志显示接管者是它的写入方。

| 观测区间 | 最短 s | 中位数 s | 最长 s |
|---|---:|---:|---:|
| 发起进程硬停至首条新输入确认 | 2.398 | 3.414 | 4.176 |
| 发起进程硬停至首次有效位置帧 | 2.389 | 3.401 | 4.166 |
| 硬停前末个有效位置帧至恢复后首帧 | 2.389 | 3.401 | 4.166 |

Go 测试进程启用了竞态检测，分布式服务使用默认构建参数。七轮全部通过。14 条故障前已确认的输入回执全部原样保留，已确认回执损失为 0。每轮状态快照保留，接管更新了 Epoch 和 Fence。同 ID 重试原移动输入成功，未增加权威写入或回执。通过次数、统计区间和回执累计已用两种方式验证。 [原始竞态输出](phase-9-gateway-failover-race.json)

另外用 `GOFLAGS=-race GORACE=halt_on_error=1` 重新构建被测 Go 服务，定向回归通过。正文时间表使用默认构建的子进程数据。 [服务竞态回归](phase-9-gateway-failover-race-binaries.json) · [全量回归](phase-9-gateway-failover-verify.txt)

上述区间使用客户端单调时钟，包含进程硬停、剩余租约、拓扑发布、探测间隔与请求耗时。顺序探测与低负载约束影响观测上界。这里只测量主 Worker 退出且本机存储多数派、备用 Worker 和网关存活的情形。独立物理故障域、网关自身丢失和设计容量下的 RPO/RTO 仍需实测。 [多数派恢复样本](phase-9-quorum-capacity-results.md#恢复) · [测试实现](../../tests/distributed/gateway_recovery_test.go)

```sh
GOMAXPROCS=4 go test -json -race -p 1 ./tests/distributed \
  -run '^TestGatewayRecoversSessionAfterPrimaryKill$' -count=7
```
