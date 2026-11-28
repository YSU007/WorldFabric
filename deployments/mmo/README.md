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

如需验证 Gateway 回包丢失或重启后的未领取恢复，在持久 Mesh 模式直接启动 `gatewayd`，为相同 World/Space 保存并注入同一 `DWE_JOIN_RECOVERY_SECRET`，设置正的 `-join-reserve-ttl`，然后使用 `/v2/join` 和 `/v2/claim`。客户端的恢复键每次新预留独立生成，重试同一预留时复用。 [启动参数与协议](../../docs/architecture/mmo-profile.md#持久预留与领取)

可在 Gateway 启动参数中增加 `-retain-remote-regions`。同一入口 Worker 会为查询形状相同的会话合并远端区域游标。空闲或离开的会话释放引用。读取运维指标 `dwe_world_retained_regions` 与 `dwe_world_retained_observer_refs` 可检查保留状态。启用时保持 Gateway 与 Worker 的系统时钟同步，内部观察请求使用短有效期。 [进程验收与兼容方式](../../docs/benchmark/phase-9-gateway-retained-regions.md)

可在持久 Mesh 的 Gateway 启动参数中增加 `-require-conditioned-strikes`，使单目标攻击在结算事务中同时校验攻击者权威锚点和目标版本。启用前升级所有参与该世界的持久 Worker。网关通过 Worker 进行结算，启动配置仅需现有 Worker 入口与 Mesh 凭据。 [跨实体结算协议](../../docs/protocols/conditioned-settlement.md)
