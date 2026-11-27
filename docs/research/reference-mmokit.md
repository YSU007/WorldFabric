# MMOKiT

- [仓库与快照](https://github.com/mmokit/mmokit/tree/f9e5ebf48865766d7240a1b924df8dacc791c007)。
- main，`f9e5ebf48865766d7240a1b924df8dacc791c007`，提交日期 2026-09-19，根 MIT。通过 main 提交 Atom 和固定 SHA 归档获取源码。快照包含 CI 及 nightly。
- 设计记录位于 `docs/superpowers/specs/`，包括动态分区、Epoch Handoff 和层级兴趣管理。

| 能力 | 源文件与符号 | 证据及边界 |
|---|---|---|
| ECS 与运行时 | `pkg/universe/stage.go` 的 `Stage`、Ark ECS、进程/Stage 运行循环，公开 `entity.go` | I/U。 `internal/facadetest/entity_test.go` 的 `TestEntity_LocalReportsAuthority`。 |
| 分区 Split/Merge | `pkg/universe/partition.go` 的 `Process.SplitCell`、`MergeCell`。`cell_transfer_commit.go` 的 `applySplitCommit`、`applyMergeCommit` | I/U/T。 `s7_split_test.go`、`s7_merge_test.go` 有多宿主回收、重映射 session，`s7_concurrent_test.go` 有切分并发迁移。 |
| Epoch handoff | `pkg/universe/handoff_driver.go` 的 `handleCrossing`、`OnHandoffAccepted`、`retryInflight`。`proto/meshpb/mesh.proto` 的 `Handoff` | I/U/T。 `handoff_driver_test.go`、`two_host_integration_test.go`、`s6_gateway_test.go`。观察到提交 Tick/目标元组校验和重试。持久目录 CAS 与存储层 fencing 保证 UNKNOWN。 |
| 边界镜像、AOI 和 delta | `proto/meshpb/mesh.proto` 的 `BorderFrame`。 `pkg/system/replication.go` 的 `ReplicationSystem.Update`。`pkg/quantize/delta.go` | I/U/B-src。 `pkg/system/{replication_test.go,replication_lossy_test.go,replication_entry_bench_test.go}` 有 Epoch 换基线、丢包差量和更新基准。 |
| 集群协议与协调 | `proto/meshpb/mesh.proto` 的 `CellAssign`、`CellTransferReady`、`CellTransferCommit`。`pkg/universe/rebalance.go` | I/T。 `pkg/universe/cluster_clock_integration_test.go` 测时钟，`distributed_commands_e2e_test.go` 测跨区域命令。 |

本地 `go test ./internal/... ./pkg/...` 通过，覆盖含测试的 universe、system、quantize 等包。仓库级完整 CI 与专用多进程压力流程 UNVERIFIED。

借鉴明确的协议消息、边界投影和可测交接条件。生产证据 UNVERIFIED。
