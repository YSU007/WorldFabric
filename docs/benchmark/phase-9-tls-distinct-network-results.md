# 本机独立网络命名空间的 TLS 部署验收

验证源码 `fc8baff0704665af056ae2b4f9aed5ecb960f854`。在 macOS arm64 的本机 Docker 29.8.2 Linux arm64 后端，用 Go 1.27.1 交叉构建三个引擎程序。etcd 3.7.1 及 etcdctl 来自发布配置指定的镜像。探针镜像摘要与二进制 SHA-256 随证据保留。 [部署和复现步骤](../../deployments/ha/multi-host/README.md#本机-tls-演练) · [原始证据](phase-9-tls-distinct-network-results.json)

每轮在 Docker 内部网桥启动三个 etcd、两个活动 Worker、一个备用 Worker、一个 Gateway 和一个验收进程。从 Docker SandboxID 与容器内 `/proc/self/ns/net` 分别核对八个 Linux 网络命名空间。服务域名解析结果与 Docker 分配的地址一一匹配。etcd 客户端与 Raft 监听共六个端口在受信根下拒绝缺少客户端证书的 TLS 请求。三个 Worker 与 Gateway 使用 DNS SAN，直接以 IP 校验时共四个入口均拒绝，按各自域名访问时可读就绪或健康端点及 HTTPS 运维端点。

每轮先由原入口提交见证命令，将实体移交至东区，再通过原西区入口观察该实体，并从 etcd 读取东区新 Epoch 下的精确回执。随后硬停实际选出的 etcd leader，活跃端点在同一集群 ID 下从三个降至两个并选出新 leader。存活成员通过线性一致健康检查后，验收程序建立西区 Gateway 会话。在同一存储多数派下再硬停西区 Worker，由已运行的备用实例接管。原 Gateway 会话收到恢复后的视野帧并提交新的输入。每轮保留两条故障前已确认回执，丢失与变化均为零，重放旧输入后持久记录一致。

| 本机样本 | 存储 leader | 源 Worker 不可达首测相对许可（秒） | 同会话恢复观测上界（秒） |
|---|---|---:|---:|
| A | `etcd-b` → `etcd-c` | 8.244886986 | 8.286379837 |
| B | `etcd-a` → `etcd-c` | 5.334868435 | 5.375523032 |
| C | `etcd-c` → `etcd-a` | 8.227916801 | 8.249335446 |

恢复时间从故障许可发出开始计，至原会话首次成功恢复视野且成功提交新输入为止。程序先探测原 Worker 端点不可达，再记录恢复成功。上界包含端点探测等待。本次使用每请求 4 秒、完整恢复 30 秒的演练参数。此前按默认每请求 1 秒运行一次，在 etcd 重新选主后、备用接管许可发出前，Gateway 会话输入因请求超时结束。该次没有执行 Worker 硬停，未计入表格。正式三轮的时间和回执已用两种方式验证。离线验证器完整重放证据，另一次从探测日志与许可时钟直接重算时间，并按回执 ID 比较完整记录。

本次验证实际 Linux 地址和进程故障。服务启动参数来自 systemd 单元，由 Docker 启动进程。正式主机的 systemd 服务管理、生产证书体系、跨物理节点网络及故障域、带载生产 RPO/RTO 仍需现场验收。 [先前 Linux 单元校验](phase-9-native-multihost-tls.md#linux-服务配置) · [发布验收](../roadmap/release-review.md)
