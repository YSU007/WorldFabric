# Chunk 模拟状态与写权限

持久化 Worker 可为完全归属单个 Cell 的 Chunk 保存应用定义的模拟状态。ChunkID 使用固定 World、Space 和整数坐标。Chunk 与世界的交集采用左闭右开区间。世界边缘裁剪后的交集仍可归属一个 Cell。交集跨多个 Cell 时返回 `409 chunk_simulation_unassigned`。

Chunk 模拟状态和地图数据各有持久键及版本。两条路径共用不可变的网格描述。首次创建任一状态可在同一事务初始化网格。移动边界、改派或恢复后，当前 Cell 读取同一 ChunkID 的既有模拟状态并继续其版本序列。

[决策记录](../adr/0043-durable-chunk-simulation-ownership.md)

## Worker 接口

使用现有 Mesh 内部凭据和当前所有者的 Worker 地址，按部署配置使用 HTTPS。服务端从自身成员身份取得 NodeID 和进程 Incarnation，并核对成员记录和当前分配。

| 操作 | 请求及结果 |
|---|---|
| `POST /internal/v1/chunk/simulation/read` | 请求 `id`，返回 `id`、`binding`、`version`、`data`。尚未创建的状态返回版本 0。 |
| `POST /internal/v1/chunk/simulation/write` | 请求 `id`、读取得到的完整 `binding`、`expected` 与 Base64 `data`。确认提交后返回新版本。 |
| 绑定过期或接入了旧所有者 | 返回 `409 stale_authority`。按照当前拓扑选择 Worker 并重新读取。 |
| Cell 正在冻结 | 返回 `409 chunk_simulation_frozen`。待新拓扑发布后重新读取。 |
| Worker 注册失效 | 返回 `503 unavailable`。等待当前所有者恢复或接管。 |
| 写入版本冲突 | 返回 `409 chunk_version_conflict` 和当前版本。重新读取后按业务逻辑合并。 |
| 提交结果未知 | 返回 `503 chunk_result_unknown`。从当前所有者读取版本和数据，核对后再发起业务操作。 |

`binding` 包含 Cell、Worker 节点与实例、拓扑版本、拓扑键修订和成员键修订。读操作在同一线性一致快照获取绑定与状态。版本 0 对应不存在的模拟键。写事务同时比较模拟键、网格、拓扑、成员及命名空间写入模式。拓扑准入与冻结会改变拓扑键修订。成员失效或换代会使原绑定失效。同一 Chunk 的并发首次写入只会成功一次。

模拟载荷沿用现有 Chunk 字节上限。状态提交以版本推进提供并发保护。需要分辨多个内容相同的业务操作时，应用在载荷中保存自己的操作标识。当前接口面向单 Chunk 不透明状态的更新。

## 恢复与验证

状态保存在 `chunk-simulation/v1/`，随现有命名空间快照保存。存储从原盘恢复，重启的 Worker 重新注册并取得新绑定。离线切换到恢复集群时，沿用现有备份恢复流程隔离源写者并重新注册 Worker。调用方在接入恢复环境后重新获取绑定。 [离线恢复](../../deployments/ha/README.md#离线恢复)

本机原生 etcd 测试通过真实 Worker 验证并发首次创建、Chunk 对齐改界、持久存储与同 NodeID Worker 重启、同 Cell 改派、旧绑定拒写及地图数据保持独立。checkpoint 测试关停源 Worker 和存储，在新端点与隔离目录启动恢复后的 etcd。恢复存储保留 checkpoint 的版本和载荷，切点后源端提交只留在源集群。具有新绑定的 Worker 能从恢复版本续写。定向竞态测试注入拓扑、成员、模式并发修改和提交确认丢失。 [原生流程](../../tests/distributed/chunk_simulation_test.go) · [事务故障测试](../../internal/authority/chunk_simulation_test.go) · [原始验收](../benchmark/phase-9-chunk-simulation-verification.txt)

~~~sh
go test ./tests/distributed -run '^TestNativeChunkSimulation(CheckpointRestore|OwnershipFollowsGeometryAndReassignment)$' -count=1 -v
go test -race -short ./internal/authority ./internal/meshnode ./protocol/mesh -run 'Chunk' -count=1
~~~
