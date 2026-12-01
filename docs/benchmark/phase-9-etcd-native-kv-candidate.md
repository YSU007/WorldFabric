# 持久 Worker 的原生 etcd KV 传输候选

可选构建使用 Go 1.26 及以上、独立模块文件和 `etcdgrpc` 标签。比较 JSON 与 gRPC 时使用同一 Worker 构建，JSON 组采用默认配置。gRPC 组以 `worldd --etcd-native-kv` 或 Worker JSON `"etcd_native_kv": true` 启用，并核对每个 Worker 的 `dwe_world_etcd_native_kv_enabled 1` 及 `dwe_world_etcd_native_kv_requests_total` 中 `exact_read` 和 `write` 的窗口增量。常规构建使用默认模块与 JSON，请求启用原生传输时启动报错。比较时固定端点角色、磁盘配置和供给。

```sh
go build -trimpath -mod=readonly -modfile=etcdgrpc.mod -tags=etcdgrpc -o ./bin/worldd ./cmd/worldd
go test -mod=readonly -modfile=etcdgrpc.mod -tags=etcdgrpc -run 'TestNativeEtcd' ./internal/authoritykv
```

原生 stub 承载精确线性读取和原子写事务。精确读从同一事务应答取得 revision、Cluster ID 和应答提供的 Member ID。端点超时与请求截止时间以较早者为准。前缀及历史分页、Watch、租约 RPC 与 Leader 探测使用 JSON Gateway。原选路器决定读写端点次序。原生连接直接使用同一 etcd 端点的主机和端口。HTTPS 保留权威 TLS 信任根、客户端证书与 ServerName。端点同时提供 JSON 和 HTTP/2 gRPC。HTTP transport 的 span 不包含原生 gRPC 请求。

原始检查、成功分支和确认规则保持一致。写调用发起前，明确连接不可用才允许选择下一端点。发出后的断链、超时、无效确认以及应由指定集群确认而集群身份缺失或错误，均不重试，不降级为 JSON 写。grpc-go 禁用服务配置重试并禁用已发送请求体的重试缓冲。集群身份校验仍发生于确认阶段，所有配置端点必须属于同一个逻辑存储集群，恢复继续执行离线切换。 [离线恢复](../../deployments/ha/README.md)

| 依赖 | 固定版本 | 许可证与用途 |
|---|---|---|
| etcd 官方 v3 API | v3.7.1 | Apache-2.0。复用和试验后端匹配的 protobuf 与官方 KV stub。 [许可证](https://github.com/etcd-io/etcd/blob/v3.7.1/LICENSE) |
| grpc-go | v1.82.1 | Apache-2.0。管理每个端点的直连 HTTP/2 连接。 [许可证](https://github.com/grpc/grpc-go/blob/v1.82.1/LICENSE) |
| protobuf-go | v1.36.11 | BSD-3-Clause。由原生 stub 使用的序列化依赖。 [许可证](https://github.com/protocolbuffers/protobuf-go/blob/v1.36.11/LICENSE) |

仅通过 Go 模块引用外部依赖，固定版本和校验值保存在 `etcdgrpc.mod` 与 `etcdgrpc.sum`。新依赖要求较新的 Go，并增加可执行文件大小及 HTTP/2 运维条件。原生试验曾比较同一份工作取样和同步存储事务，提供开展容量对照的依据。完整 Worker 的容量及跨主机失效证据仍需独立验收。 [原始试验](phase-9-etcd-native-transport-results.md)

双机扩展档夹具独立固定 Worker、Bot 及构建参数。使用早期 Bot 时，向 Bot 提供省略 `etcd_native_kv` 的配置副本，保留其他字段。源码合流后重新构建的产物单独验证。 [双机容量证据](phase-9-windows-native-mmo.md)

合流源码已完成默认全库、短竞态及原生传输定向竞态。实际容量使用独立固定的 Worker 和 Bot。合流后的构建按自身二进制核验。 [合流源码验证](phase-9-native-kv-composed-verification.txt)
