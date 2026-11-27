# etcd 传输微基准

基线为 `0475862dad497b108b714c85befe351a8f953ace`。两组使用同一个 etcd 成员地址，分别调用现有 JSON gateway 适配器和官方 Go gRPC 客户端。两组运行相同的生产版 `WorkIndex.ListForFusedTick`、拓扑证明解码和 `MotionWriter.CommitWithReadback`。测试模块单独编译，根模块的 Go 版本和依赖图保持原样。

| 夹具 | 本地标记 | 运动行 | 取样请求 | 写入请求 |
|---|---:|---:|---|---|
| 主对照 | 512 | 37 | 1 次混合事务 | 1 次围栏 CAS |
| 大前缀对照 | 1,250 | 64 | 1 次混合事务 | 1 次围栏 CAS |
| 写入上限对照 | 512 | 94 | 1 次范围读取与 1 次精确读事务 | 1 次围栏 CAS |

主夹具参照已归档的八 Worker 回环。该场景记录了 299,932 次运动和 8,296 批。1,250 行夹具沿用既有融合读取微基准量级。94 行写入可以进入现有运动批，融合读取为索引、成员和拓扑保留 3 项，因此可预测行上限为 93。 [八 Worker 回环报告](../../docs/benchmark/phase-9-fused-release-scale8-results.md) · [既有原生夹具](../../internal/authority/work_tick_fused_native_bench_test.go)

每组生成相同实体、工作标记、权威 Epoch、Fencing、未来定时器、128 字节公开组件和 1,024 字节私有组件。固定步长为 50 ms。隔离命名空间和 etcd 的绝对修订号随运行改变。事务操作数、各键的相对顺序、实体状态与提交预期一致。成功路径验证每个 Tick 的实际 Range 和 Txn 次数、权威、修订号和最终记录。计时后分别用旧实体修订、旧拓扑修订和旧成员实例尝试写入，验证修改被拒且规范记录保持原样。

## 运行

使用新启动的本机 etcd 3.7.1 集群并启用 gRPC gateway。三投票成员场景先保存全体成员的 `etcdctl endpoint status -w json`。选定 leader 或 follower 后，让两个客户端使用同一回环 IP 和端口。每个子基准在计时前后核验投票成员 ID、leader、任期和集群协议版本。保留各成员状态及原始日志。

在仓库根目录运行。以实际选定端口替换示例端口。

```sh
cd tools/etcd_transport_bench
GOMAXPROCS=2 go test -mod=readonly -p 1 -short -count=2 -v ./...
DWE_BENCH_ETCD=http://127.0.0.1:2379 DWE_BENCH_ROLE=leader GOMAXPROCS=2 \
  go test -mod=readonly -p 1 -run '^$' -bench '^BenchmarkEtcdTickTransport$' \
    -benchmem -benchtime=12x -count=3 -v ./... > transport-leader.txt 2>&1
```

测 follower 时更换地址、角色和日志文件。按各组中位数和原始离散程度报告。`sample_ns/op` 测取样函数，`cas_ns/op` 测运动写入函数。总 `ns/op` 包含拓扑解码与测量开销。Payload 字节覆盖 HTTP 正文及 gRPC Protobuf 消息内容，排除协议帧、TCP 和 TLS。grpc-go 禁用配置重试，etcd 客户端限制到单次调用尝试。grpc-go 仍可能透明重试未送达或远端未处理的调用，故障下行为需要独立验证。 [etcd 重试实现](https://github.com/etcd-io/etcd/blob/v3.7.1/client/v3/retry_interceptor.go#L40-L105) · [grpc-go 重试选项](https://github.com/grpc/grpc-go/blob/v1.82.1/dialoptions.go#L678-L685)

本工具覆盖单 Worker 的串行稳态、两类客户端协议和同步存储等待。集群故障、长期尾延迟、客户端选路、租约与全世界 Tick 容量需要另行验收。

## 版本和来源

| 依赖 | 固定版本 | 许可证与用途 |
|---|---|---|
| etcd Go 客户端与 v3 API | v3.7.1，`5e7fd0de9a57db03ecc11794dc40403a734c07bb` | Apache-2.0。与场景中的 etcd 3.7.1 使用同版 API。 [许可证](https://github.com/etcd-io/etcd/blob/v3.7.1/LICENSE) · [模块](https://github.com/etcd-io/etcd/blob/v3.7.1/client/v3/go.mod) · [RPC 契约](https://github.com/etcd-io/etcd/blob/v3.7.1/api/etcdserverpb/rpc.proto) |
| grpc-go | v1.82.1 | Apache-2.0。采用 etcd 官方 Go 客户端固定版本，用于创建连接及观测调用。 [许可证](https://github.com/grpc/grpc-go/blob/v1.82.1/LICENSE) |
| protobuf-go | v1.36.11 | BSD-3-Clause。由 etcd 和 grpc-go 依赖，用于原生序列化。 [许可证](https://github.com/protocolbuffers/protobuf-go/blob/v1.36.11/LICENSE) |

测试模块要求 Go 1.26 或更新版本。依赖通过模块引用，无上游源码复制或修改。完整版本和校验值见 `go.mod` 和 `go.sum`。原生适配器只覆盖夹具中的精确读、单页范围读和永久记录 CAS。将原生传输用于生产前需要补齐其他存储能力、未知结果恢复和依赖审查。
