# 租约成员与同 Cell 接管

持久 Mesh 可以为每个 Worker 的成员键使用 etcd 租约。JSON 配置的 `member_lease_ttl` 使用整数纳秒，取整秒。缺省为零，维持普通持久成员注册。启用时，同一个 World 和 Space 的 Worker 使用一致的非零配置。

在现有 Mesh 配置中添加租约和同 Cell 备用节点。此示例的租约为六秒。

```json
{
  "member_lease_ttl": 6000000000,
  "standby": [{"node": "spare-west", "cell": "west"}]
}
```

用该配置启动已配置的权威 Worker 和备用 Worker。各进程使用独立的监听地址，并访问同一个 etcd 集群。

```sh
worldd -mesh mesh.json -node spare-west -listen 127.0.0.1:8083 \
  -advertise http://127.0.0.1:8083 -store http://127.0.0.1:2379
```

## 线性化条件

1. 每次启动产生新的 incarnation，成员注册在同一事务中绑定租约并保存永久使用记录。KeepAlive 续期同一个租约，成员键的修改修订固定。一次过期即终结该 incarnation 的注册生命周期。
2. 备用节点定期从 etcd 读取当前拓扑和成员。自动计划保持 Cell 和几何，仅替换该 Cell 的节点。对象之前须有租约注册记录，以免冷启动时把尚未启动的节点当作失联。
3. 提交比较原成员键缺失、租约注册证据、备用节点当前租约成员的修改修订以及现有的拓扑、迁移和实体守卫。同一事务推进拓扑版本，更新受影响实体的权威、Epoch 与 Fencing。成功后，存量快照、计时器和命令回执继续驱动该 Cell。
4. 旧进程恢复后，其租约与 incarnation 保持无效。使用同一 NodeID 的新进程可以注册新 incarnation，实体归属仍由当前拓扑控制。

多数派丢失时，Worker 的存活探针继续反映进程状态，就绪探针和权威提交要求有效协调。接管耗时取决于 etcd 认定租约过期、备用探测和事务提交的时间。

自动路径支持一次同 Cell 备用替换。多处同时失联、旧式永久成员、未完成的实体迁移以及超出拓扑原子事务预算的 Cell，都需要运维恢复流程。备用轮询和续约各自运行，正常移动仍以既有权威事务中的成员比较为准。

```sh
go test ./tests/distributed -run '^TestAutomaticStandby' -count=1 -v
go test ./internal/authoritykv -run '^TestEtcdNativeKeepAlive' -count=1 -v
```

[etcd v3 Lease API](https://etcd.io/docs/v3.7/dev-guide/api_reference_v3/#service-lease-apietcdserverpbrpcproto) · [持久 Mesh](../architecture/durable-mesh.md)

双 Cell、普通记录的操作上限已有独立复现。在当前单事务预算内，21 个实体可接管，22 个即返回超限。跨事务恢复方案见 [ADR 0012](../adr/0012-staged-standby-failover.md)。
