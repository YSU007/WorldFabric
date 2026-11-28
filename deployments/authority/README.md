# 持久权威交接部署

在仓库根目录使用两个 Compose 文件启动 Coordinator、两个 Worker 和 etcd。

```sh
docker compose -f deployments/mesh/compose.yaml -f deployments/authority/compose.yaml up --build --wait
```

Worker 仍通过两个本机端口对外提供 API。可按[基础 Mesh 部署](../mesh/README.md)调整端口和样例配置。单成员 etcd 与 Coordinator 均通过容器网络访问。etcd 使用独立目录卷保存实体权威、状态、命令回执和定时器。 对同 Cell 运动负载可在 Worker 的 Mesh JSON 配置 `durable_motion_batch_size`。 [参数、边界与测试结果](../../docs/architecture/durable-mesh.md)

在 west 创建一个实体。

```sh
curl --fail-with-body -sS http://127.0.0.1:8081/v1/spawn \
  -H 'Authorization: Bearer mesh-example-client-token' \
  -H 'Content-Type: application/json' \
  -d '{"Kind":"traveler","Position":{"X":-8,"Y":0}}'
```

将返回的 `entity` 值赋给 `entity_id`，提交跨 Cell 移动。命令类型 `1` 对应 Move。

```sh
curl --fail-with-body -sS http://127.0.0.1:8081/v2/command \
  -H 'Authorization: Bearer mesh-example-client-token' \
  -H 'Content-Type: application/json' \
  -d "{\"id\":\"cross-east\",\"command\":{\"Target\":${entity_id},\"Kind\":1,\"Vector\":{\"X\":8,\"Y\":0}}}"
```

同一实体使用相同命令 ID 和请求内容可安全重试。相同 ID 配合不同内容返回 HTTP 409。可在任一 Worker 调用 `/v1/query` 获取区域视图。

在已安装 etcd 的主机执行真实进程故障验收。

```sh
go test -count=1 -v ./tests/distributed -run 'TestDurableHandoff|TestSourceDeathAfterDestinationReady'
```

停止示例，保留目录和权威数据卷。

```sh
docker compose -f deployments/mesh/compose.yaml -f deployments/authority/compose.yaml down
```

## 固定布局的独立权威

在所有 Worker 的 Mesh 配置中设置 `"durable_sticky_ownership": true`，使用全新的 World/Space 存储前缀。如果复用本例已有的 etcd 卷，选择与原示例不同的 World/Space 标识。跨区移动后权威仍在初始 Worker。区域查询按当前位置显示实体。 [配置与边界](../../docs/architecture/durable-independent-placement.md)

新的独立权威世界可配置 `standby` 和 `member_lease_ttl` 启用同 Cell 备用接管。所有 Worker 使用相同的初始布局及备用名单，既有独立权威世界继续使用原配置。 [部署约束和接管行为](../../docs/architecture/sticky-standby-storage.md)

另一个新世界可启用 `durable_sticky_geometry`，通过管理接口改变现有 Cell 的矩形边界，保留原权威分配。该布局使用独立命名空间，配置中省略备用节点。 [配置与边界发布](../../docs/architecture/sticky-boundary-edit.md)

镜像和启动参数基于 [etcd 容器运维说明](https://etcd.io/docs/v3.7/op-guide/container/)。
