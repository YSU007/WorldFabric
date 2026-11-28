# 容器中单 Worker 的存储链路分区

使用发布 Compose 文件启动两个 Worker 和原生 etcd 三投票成员。Worker 连接应用与存储两个网桥，投票成员仅连接存储桥。实际容器测试使用代码 `d69d5e2`，随后以提交中的工具 `3479ea0` 独立复跑通过。 [原始探测与回执](phase-9-compose-partition-evidence.json)

断开 West 的存储桥后，OrbStack 中的 West 仍可经默认桥访问投票成员。因此夹具只在 West 的网络命名空间临时增加各投票成员精确地址的黑洞路由。两侧应用探测持续可达。West 的容器 ID、进程 ID、启动时间和重启次数保持原值。所有投票端点分别进行了隔离前、隔离中和连接恢复后的数字地址探测。投票成员与探测数量已用两种方式验证。

| 验收路径 | 实际结果 |
|---|---|
| West → etcd | 隔离时三个端点均不可达，重连后全部可达 |
| West 应用服务 | Liveness 200，readiness 和写入 503 |
| East 与多数派 | Health 和写入成功，命令具备持久回执 |
| West 失败命令 | 隔离前、隔离中、重连后重试前的权威记录相同，回执缺失 |
| 重试与重放 | 重连后原 ID 提交，随后更新实体，重放原 ID 保留标记状态和原回执 |

工具验证本地 Unix Docker daemon，使用独立项目、网桥、卷和镜像标签。通过控制运行保留当前场景的进程和状态证据，结束后清理该项目。相同命令接入独立 CI job。生产网络策略及物理故障域还需在部署中取证。

```sh
PYTHONDONTWRITEBYTECODE=1 python3 tools/compose_partition_smoke.py \
  --output /tmp/dwe-compose-partition-run
```

[部署说明](../../deployments/ha/README.md#本机容器存储分区验收)

主分支构建 `034b58f3acf041dd85d373c605d22fa454286787` 通过本机重跑。源必须失去三个投票端点，应用进程仍响应，且同一隔离写入 ID 可在恢复后提交并安全重放。投票端点按名称逐一检查并按各阶段退出码独立汇总，计数已用两种方式验证。 [本次容器摘要](phase-9-latest-compose-partition.json)
