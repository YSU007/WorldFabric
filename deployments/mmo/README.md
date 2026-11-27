# MMO 持久世界与会话网关

在仓库根目录执行以下命令。设置开发环境独有的 `DWE_JOIN_TOKEN`，同时按[持久部署](../authority/README.md)配置独立的 mesh 密钥。

```sh
docker compose -f deployments/mesh/compose.yaml -f deployments/authority/compose.yaml -f deployments/mmo/compose.yaml up --build --wait

curl --fail-with-body -sS http://127.0.0.1:8090/v1/join \
  -H "Authorization: Bearer $DWE_JOIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"name":"explorer","position":{"X":-1,"Y":0}}'
```

把 Join 返回的 `token` 用于该玩家的 `/v1/input`、`/v1/strike`、`/v1/observe` 和 `/v1/leave`。同一网关进程中的会话在 Worker 迁移和更换后继续有效。JSON 字段与确认协议见 [MMO Profile](../../docs/architecture/mmo-profile.md)。

```sh
docker compose -f deployments/mesh/compose.yaml -f deployments/authority/compose.yaml -f deployments/mmo/compose.yaml down
```

该命令保留 etcd 和目录的数据卷。
