# MultiPaper

- [仓库与快照](https://github.com/MultiPaper/MultiPaper/tree/7af143b66299c68a50a7dce3997214ac5cb39c9a)。
- main，`7af143b66299c68a50a7dce3997214ac5cb39c9a`，提交日期 2025-05-22。根 GPL v3，Master 与 Master Messaging Protocol 各有独立 MIT 许可。快照含构建、上游更新工作流。
- 路径前缀 `M` 为 `MultiPaper-Master/src/main/java/puregero/multipaper/server`。协议位于 `MultiPaper-MasterMessagingProtocol/src/main/java/puregero/multipaper/mastermessagingprotocol`。

| 能力 | 源文件与符号 | 证据及边界 |
|---|---|---|
| 固定 Chunk 与动态 owner | 协议 `ChunkKey.java`。`M/ChunkSubscriptionManager.java` 的 `lock`、`getOwner`，`M/handlers/RequestChunkOwnershipHandler.java` 的 `handle` | I。键由 world 与整数坐标组成。Master 进程内锁分配 owner，跨故障持久 fencing UNKNOWN。 |
| 本地/外部 Chunk，缓存订阅 | `patches/server/0016-Add-chunk-syncing.patch` 的 `broadcastChangesToOtherServers` 与 `isChunkLocal` 判断。`M/ChunkSubscriptionManager.java` 的 `subscribe`、`unsubscribe` | I。修改 Minecraft 模拟循环，依赖 Paper。 |
| P2P 与按需读图 | `patches/server/0009-Add-peer-to-peer-connection.patch` 的 `ExternalServerConnection`。`M/handlers/ReadChunkHandler.java` 的 `checkIfLoadedOnAnotherServer` | I。优先返回已加载节点线索，回退异步区域文件读取。 |
| 会话与实体定位 | `patches/server/0012-Add-player-syncing-between-servers.patch` 与 `0014-Forward-packets-to-the-real-player.patch`。`M/handlers/PlayerConnectHandler.java` | I。外部玩家镜像及数据包回送。独立 Gateway 协议 UNKNOWN。 |
| 持久化 | `M/handlers/WriteChunkHandler.java` 的 `writeData`，`M/ChunkLockManager.java` 的 `waitForLock` | I。区域文件及内存写协调，事务 CAS 与持久化切换 UNKNOWN。 |

未定位上述能力对应单元/集成测试。CI 为构建/更新证据。构建、运行及生产验证 UNVERIFIED。借鉴稳定 Chunk 键、缓存和区域订阅。
