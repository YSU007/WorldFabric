# GoWorld

- [仓库与快照](https://github.com/xiaonanln/goworld/tree/71ff877f1b92ea1df9d2e1b10d19b2da242a1df2)。
- master，`71ff877f1b92ea1df9d2e1b10d19b2da242a1df2`，提交日期 2022-08-14，Apache-2.0。快照 CI 测试矩阵使用 Go 1.17/1.18 和 Ubuntu 20.04。

| 能力 | 源文件与符号 | 证据及边界 |
|---|---|---|
| Gate/Dispatcher/Game | `components/{gate/GateService.go,dispatcher/DispatcherService.go,game/GameService.go}`。`engine/dispatchercluster/dispatchercluster.go` 的 `Initialize`、`SelectByEntityID` | I/T。`.github/workflows/test_game.yml` 部署和重启游戏、以机器人运行。本地未执行多进程工作流。 |
| Entity/Space/AOI/RPC | `engine/entity/{Entity.go,Space.go,rpc_desc.go}`。`DispatcherService.handleCallEntityMethod`。`engine/proto/{proto.go,GoWorldConnection.go}` | I。Space 是专用 Entity，AOI 依赖 go-aoi。 |
| 迁移 | `DispatcherService.handleMigrateRequest`、`handleRealMigrate` 与 `engine/entity/migarte_test.go` 的 `TestMigrateData` | I/U。Dispatcher 暂停 RPC，重新指派 gameid 后发送迁移包与排队调用。测试验证迁移数据，未验证分区条件下 Epoch fencing。 |
| 属性同步 | `engine/entity/{MapAttr.go,ListAttr.go,GameClient.go}` 的 `sendAttrChangeToClients` 与 `sendNotifyMapAttrChange` | I/U。`engine/entity/attr_test.go` 的 `TestMapAttr` 与 B-src 结构转换基准。 |
| 服务发现与协议 | `DispatcherService.handleKvregRegister`、`engine/kvreg/kvreg_test.go`、`engine/netutil/MsgPacker_test.go` | I/U。注册和包编解码测试存在，一致性目录及当前生产部署 UNKNOWN。 |

本地复验 `go test ./engine/entity ./engine/netutil` 因快照无 go.sum 校验条目失败。独立工作区中以 `go test -mod=mod ./engine/entity ./engine/netutil` 补齐临时校验信息后通过。借鉴部署角色、消息路由和属性投影。
