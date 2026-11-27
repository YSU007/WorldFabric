# 两 Cell Mesh 部署

在仓库根目录启动 Coordinator 与两个 Worker。

```sh
docker compose -f deployments/mesh/compose.yaml up --build --wait
```

Worker 端口默认为本机的 `8081` 和 `8082`，可通过 `MESH_WEST_PORT` 和 `MESH_EAST_PORT` 修改。Coordinator 通过容器网络提供目录服务，并用独立卷保留实体 ID 高水位。`MESH_CONFIG` 指定替代的只读 JSON 配置文件，其节点分配需匹配服务启动参数。

下面通过 east 的 API 在 east 创建实体，然后从 west 查询同一张地图。例用配置已定义客户端和节点各自的凭据。

```sh
curl --fail-with-body -sS http://127.0.0.1:8082/v1/spawn \
  -H 'Authorization: Bearer mesh-example-client-token' \
  -H 'Content-Type: application/json' \
  -d '{"Kind":"traveler","Position":{"X":4,"Y":0}}'

curl --fail-with-body -sS http://127.0.0.1:8081/v1/query \
  -H 'Authorization: Bearer mesh-example-client-token' \
  -H 'Content-Type: application/json' \
  -d '{"Min":{"X":-8,"Y":-8},"Max":{"X":8,"Y":8}}'
```

停止并清理示例容器。

```sh
docker compose -f deployments/mesh/compose.yaml down
```
