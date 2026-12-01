# 持久 Worker 的原生 etcd KV 传输候选

此隔离候选以 `bdd4b3bf372a90ae5637b3e575fbf9ffc9b64e15` 为基线，移植 `0a36f66` 的传输、`1f3b869` 的选配编译及计数和 `ea6ea2d` 的 authority TLS 隔离。默认模块仍使用 JSON gateway。

构建仅在试验时使用 Go 1.26 及以上、独立模块文件和 `etcdgrpc` 标签。比较 JSON 与 gRPC 时用同一份下面的二进制，JSON 组保持 Worker 配置默认。gRPC 组以 `worldd --etcd-native-kv` 或 Worker JSON `"etcd_native_kv": true` 启动，并核对每个 Worker 的 `dwe_world_etcd_native_kv_enabled 1`。常规构建保留原模块和 JSON，配置要求原生传输时会在启动阶段报错。测试同一源码、相同 endpoint 角色配置和固定供给时，两个组使用相同的构建和磁盘配置。

```sh
go build -trimpath -mod=readonly -modfile=etcdgrpc.mod -tags=etcdgrpc -o ./bin/worldd ./cmd/worldd
go test -mod=readonly -modfile=etcdgrpc.mod -tags=etcdgrpc -run 'TestNativeEtcd' ./internal/authoritykv
```

原生 stub 承载精确线性读取和原子写事务。精确读从同一事务应答携带 revision、Cluster ID 及应答提供的 Member ID。权威客户端和上层请求的有效截止时间取较早者。前缀及历史分页、Watch、租约 RPC 与 leader 探测继续由 JSON gateway 提供。原选路器决定读写的端点次序。原生连接直接使用同一 etcd origin 的 host/port。HTTPS 保留 authority TLS 信任根、客户端证书与 ServerName。endpoint 必须同时接受相应的 JSON 和 HTTP/2 gRPC 请求。候选支持直连，gRPC 请求暂未计入 HTTP transport 的 span。

原始检查、成功分支和确认规则保持一致。写调用发起前，明确连接不可用才允许选择下一端点。发出后的断链、超时、无效确认以及应由指定集群确认而集群身份缺失或错误，均不重试，不降级为 JSON 写。grpc-go 禁用服务配置重试并禁用已发送请求体的重试缓冲。集群身份校验仍发生于确认阶段，所有配置端点必须属于同一个逻辑存储集群，恢复继续执行离线切换。 [离线恢复](../../deployments/ha/README.md)

| 依赖 | 固定版本 | 许可证与用途 |
|---|---|---|
| etcd 官方 v3 API | v3.7.1 | Apache-2.0。复用和试验后端匹配的 protobuf 与官方 KV stub。 [许可证](https://github.com/etcd-io/etcd/blob/v3.7.1/LICENSE) |
| grpc-go | v1.82.1 | Apache-2.0。管理每个端点的直连 HTTP/2 连接。 [许可证](https://github.com/grpc/grpc-go/blob/v1.82.1/LICENSE) |
| protobuf-go | v1.36.11 | BSD-3-Clause。由原生 stub 使用的序列化依赖。 [许可证](https://github.com/protocolbuffers/protobuf-go/blob/v1.36.11/LICENSE) |

仅通过 Go 模块引用外部依赖，固定版本和校验值保存在 `etcdgrpc.mod` 与 `etcdgrpc.sum`。新依赖要求较新的 Go，并增加可执行文件大小及 HTTP/2 运维条件。原生试验曾比较同一份工作取样和同步存储事务，提供开展容量对照的依据。完整 Worker 的容量及跨主机失效证据仍需独立验收。 [原始试验](phase-9-etcd-native-transport-results.md)


## 夹具核对

容量工具的 `--mmo-etcd-native-kv` 只增加 MMO Worker 的 `--etcd-native-kv`。使用候选构建时，固定相同的 `worldd` 模块、标签、Go 版本和源代码，再切换配置比较。逐 Worker 核对启用 gauge 和窗口内的 `dwe_world_etcd_native_kv_requests_total{operation="exact_read"}`、`dwe_world_etcd_native_kv_requests_total{operation="write"}` 增量。这两个计数记录 gRPC stub 调用。容量、回执和错误门槛仍使用原始验证。

用下列命令离线检查身份字段、事务围栏、未知结果与截止时间。

```sh
go test -mod=readonly -modfile=etcdgrpc.mod -tags=etcdgrpc -run '^TestNativeEtcdOffline' ./internal/authoritykv
```
