# ADR 0034 · 多主机部署的原生 TLS

## 背景与问题

既有 Compose 使用单机内部网络。跨主机运行时，etcd Raft、权威数据访问、Mesh 业务链路和客户端入口需要可独立管理的信任。权威存储客户端证书只能用于权威存储连接。

## 方案与决策

评估了在每台主机部署 TLS 代理，以及使用 Go HTTP Server 和 Transport 原生支持 TLS。采用原生方式，减少部署依赖并保留现有请求超时、上下文取消和观测包装。继续支持本机的明文启动方式。 [Go HTTP Server](https://pkg.go.dev/net/http#Server.ServeTLS)

- `worldd` 和 `gatewayd` 使用本进程证书提供 API 和独立运维监听器。证书及私钥在启动时加载，Peer 和客户端用预期主机名验证服务端证书。
- Worker 与 Gateway 用 `-peer-ca-file` 配置私有 Mesh 根证书。Mesh 请求继续执行既有的服务间或业务令牌校验。
- etcd 的投票成员使用 Peer mTLS。应用通过独立的 HTTP 客户端使用 authority 客户端证书访问 etcd。显式存储 TLS 支持 `worldd` 和 `worldctl`，并要求存储端点为 HTTPS。 [etcd 传输安全](https://etcd.io/docs/v3.7/op-guide/security/)
- Linux 部署资产将 etcd、Worker 和 Gateway 配置下发给对应主机。DNS、证书签发、密钥交付和网络策略由部署环境提供。 [多主机部署](../../deployments/ha/multi-host/README.md)

## 影响与权衡

存储连接池独立于 Mesh 连接池，证书权限遵循用途。etcd、Worker API、Gateway 和诊断监听器各自配置网络可达性。站点在选择证书轮换窗口时需纳入 Worker 接管和 Gateway 会话的现有恢复语义。

## 验证和复议条件

以真实 TLS 握手验证客户端证书作用域。在本机不同进程中运行三成员 mTLS、HTTPS Worker 和 HTTPS Gateway，观察权威切换、leader 失效和精确回执。独立物理布置和证书运维在部署环境验证。需要在线证书轮换、独立诊断 CA 或外部接入会话接管时复议。
