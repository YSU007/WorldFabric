# etcd JSON 与 gRPC 的原生提交对照

2026-11-28，Apple M4、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1。固定同一三投票成员集群的 leader。两组使用相同生产版工作取样和运动事务，逐步校验同 Cell 运动、成员与拓扑围栏、精确键的读写修订以及实际 RPC 次数。计时外验证旧实体修订、旧成员和旧拓扑三个条件各能拒绝写入。

源码为 `research/etcd-transport-bench` 的 `07028e0ee8c17e97a831483bdceaff581654859b`。每组重复三次，每次计量 12 步。表中时间使用各样本均值的中位数。响应和请求字节为 HTTP 正文或 Protobuf 消息体，排除协议帧。

| 工作标记 / 运动行 | 工作取样 JSON → gRPC ms | 运动 CAS JSON → gRPC ms | 取样响应正文 JSON → gRPC B | CAS 请求正文 JSON → gRPC B |
|---|---:|---:|---:|---:|
| 512 / 37 | 3.439 → 2.079 | 13.044 → 12.583 | 203,588 → 124,862 | 106,668 → 77,760 |
| 1,250 / 64 | 5.221 → 3.493 | 16.783 → 12.601 | 423,475 → 250,641 | 184,197 → 134,316 |
| 512 / 94 | 4.534 → 2.033 | 15.433 → 14.524 | 365,896 → 240,844 | 270,304 → 197,158 |

前两组每步执行一次融合读事务和一次 CAS。94 行超过融合预测上限，执行一次范围读取、一次精确读事务和一次 CAS。所有组的双方请求数相同。取样时间和消息体有一致下降。实际集群状态、RPC 数、字节和统计结果已用两种方式验证。 [原始 leader 测量](phase-9-etcd-native-transport-leader.txt) · [投票与任期](phase-9-etcd-native-transport-members.json) · [夹具与围栏检查](phase-9-etcd-native-transport-fixture.txt)

gRPC 适配器保留在研究分支的独立测试模块。它使用官方 Go 客户端，要求 Go 1.26。生产构建继续从主模块使用现有 JSON 传输。该对照覆盖单 Worker 的串行请求，生产并发、跨机网络、TLS、租约和未知提交恢复需要另行验证。 [固定版本模块](https://github.com/etcd-io/etcd/blob/v3.7.1/client/v3/go.mod) · [官方网关协议](https://etcd.io/docs/v3.7/dev-guide/api_grpc_gateway/)

```sh
git worktree add --detach /tmp/dwe-native-transport 07028e0ee8c17e97a831483bdceaff581654859b
cd /tmp/dwe-native-transport/tools/etcd_transport_bench
DWE_BENCH_ETCD=http://127.0.0.1:2379 DWE_BENCH_ROLE=leader GOMAXPROCS=2 \
  go test -mod=readonly -p 1 -run '^$' -bench '^BenchmarkEtcdTickTransport$' \
  -benchmem -benchtime=12x -count=3 -v ./...
```

启动独立三投票成员测试集群，启用 gRPC gateway，并使用该集群 leader 的实际回环端点替换示例地址。

## 固定 follower 复测

同一源码、同一夹具在新启动的三个本机投票成员上复测。JSON 与 gRPC 连接同一 follower，计时前后核对节点角色与任期。请求次数与 leader 对照相同。

| 工作标记 / 运动行 | 工作取样 JSON → gRPC ms | 运动 CAS JSON → gRPC ms | 全步 JSON → gRPC ms |
|---|---:|---:|---:|
| 512 / 37 | 3.153 → 2.692 | 11.980 → 12.688 | 15.140 → 15.043 |
| 1,250 / 64 | 4.985 → 3.456 | 14.878 → 14.075 | 19.872 → 17.541 |
| 512 / 94 | 4.804 → 3.333 | 16.009 → 14.308 | 20.939 → 17.908 |

三组取样中位数下降，最接近八 Worker 热点规模的 37 行组写入中位数上升，全步中位数接近。leader 与 follower 来自独立本机运行。中位数、协议载荷、请求次数与集群身份已用两种方式验证。复现时将命令中的端点和 `DWE_BENCH_ROLE` 一起换为 follower。 [原始 follower 测量](phase-9-etcd-native-transport-follower.txt) · [投票与任期](phase-9-etcd-native-transport-follower-members.json)
