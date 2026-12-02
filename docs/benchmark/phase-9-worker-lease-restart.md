# Phase 9 · Worker 租约失效后的自动重启

在 Mac 的 OrbStack Linux arm64 上使用构建 `5eebdac`、三个同步 etcd 3.7.1 投票成员、两个 Worker 及独立 Compose 项目。对西侧 Worker 启用租约，在同一 Cell 内创建静止实体并记录一笔已确认命令。使用 etcd 在多数派可用时撤销这个 Worker 的租约。配置使用基础 Mesh 的固定 Cell，没有同 Cell 备用进程。

Docker 记录西侧 Worker 以状态码 1 退出，随后启动同一容器。西侧重启计数从 0 变为 1，东侧保持为 0。重启前后使用同一容器和同一个 etcd 集群。原 Cell 的成员 incarnation 更新，受测实体的 Epoch 从 1 变为 2，Fence 更新。相同操作 ID 的已确认回执修订保持为 6，旧 Route 返回 HTTP 409，新命令成功落盘。

从发出撤销命令到观测新实例就绪及实体恢复为 1.219780458 秒，到新命令确认写入为 1.319587750 秒。该窗口包含撤销、进程重启、恢复检测、重放及旧路由检查。Python 以两端时间戳求差，Ruby 用各段单调时间增量求和。数据已用两种方式验证。 [证据与原始记录哈希](phase-9-worker-lease-restart.json)

Go 回归使用真实 etcd 验证撤销、自然过期、到期后的备用接管、旧实例重启的 Fence 校验、存储断链及失去多数派的行为。竞态测试验证存储无法确认成员时保留运行，确认旧成员缺失后取消已在执行的 Tick。

```sh
go test -race -count=5 ./internal/meshnode -run '^TestLeaseExpiryRequiresMemberConfirmationAndCancelsTick$'
go test -count=1 -v ./tests/distributed \
  -run 'WorkerRestartsAfterConfirmedMembershipLeaseLoss|Standby|Failover|ReadyHandoffFinishesAfterSourceLeaseExpires'
```

容器演练使用 HA 文档的三份 Compose 配置。为隔离测试项目创建新的 World 和数据卷，给共用 Mesh 配置设置 `"member_lease_ttl": 3000000000`，待成员完成续租后读取该成员键绑定的 Lease ID，再用 `etcdctl lease revoke` 撤销。记录 Worker 日志、Docker 容器标识和重启计数，以及撤销前后从 etcd 读取的回执。演练端点仅绑定回环地址，完成后删除本次项目创建的容器、网络和数据卷。 [部署命令](../../deployments/ha/README.md#单机部署验收)

## 带载故障回归

同一提交通过本机 25,000 实体严格回归。120 秒内完成 24/24 个五秒时隙，输入与观察各 24,000 次，应用错误与超时轮均为零。未停机 Worker 最低 19.675 Hz。源 Cell 权威实体接管前后均为 3,104。原 Gateway 会话在故障许可后 4.062941940 秒确认首笔新写入。定时器单次结算及原回执核验通过。Python 验收器和 Ruby 原始记录复算分别核对了供给、节拍和恢复时延。 [场景及复现](phase-9-loaded-recovery-25k.md) · [本轮证据](phase-9-worker-lease-restart.json)
