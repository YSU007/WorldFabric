# 能力审计

| 能力 | 分类 | 源码与验证入口 |
| --- | --- | --- |
| 世界、空间、矩形 Cell 拓扑、Chunk 寻址 | 已实现，需要管理契约。Chunk 是空间地址，且可独立存储内容 | `engine/world/{world,topology,chunk}.go`、`tests/integration/multi_cell_test.go`、`tests/distributed/chunk_boundary_test.go` |
| 进程内 Real、空间归属、版本、权威与 Epoch | 已实现，需要原子化观测入口。权威主体是逻辑 Cell | `engine/world/{query,cell,ownership}.go`、`engine/world/ownership_test.go` |
| Worker 权威、etcd 恢复、持久定时器和回执 | 已实现，具有不同运行模式。需要通过 Worker 或持久权威服务作受限检查 | `internal/authority/{store,timer,migration_status,receipt_inspection}.go`、`tests/distributed/{authority,standby_failover,checkpoint_receipts,migration_status}_test.go` |
| Sticky Authority | 进程内由 OwnershipPolicy 提供。持久模式采用独立放置协议与配置 | `engine/world/ownership.go`、`docs/adr/0031-durable-sticky-ownership.md`、`tests/distributed/sticky_ownership_test.go` |
| AOI 与 Ghost | 已实现。玩家 AOI 带权限和游标。进程内和跨 Worker Ghost 使用不同生命周期 | `engine/world/{observer,ghost_interest}.go`、`profiles/mmo/observe.go`、`internal/gateway/observation.go`、`tests/distributed/boundary_ghosts_test.go` |
| MMO 移动与 SLG 行军 | 可通过正式 Profile 命令复用。SLG 存储锚点和按服务端时钟投影的位置语义不同 | `profiles/mmo/game.go`、`profiles/slg/{march,march_control,camera}.go`、`examples/{mmo_world,slg_world}` |
| 过程诊断 | Mesh 进程已有独立 ops HTTP、Prometheus 和 OTLP。采集各节点需要显式配置 | `internal/ops/server.go`、`internal/meshnode/metrics.go`、`docs/architecture/observability.md`、`tests/distributed/worker_trace_test.go` |
| 节点拓扑 | 目录与版本化 Cell 拓扑可用。Gateway 持有会话，进程内模式没有远端 Worker | `internal/meshdir`、`protocol/mesh/topology.go`、`cmd/{coordinatord,worldd,gatewayd}` |
| 统一生命周期流、集群级快照、确定性重放 | 需要额外工程。现有观察帧、状态版本、计时器结果和持久迁移状态分别提供局部证据 | `engine/world/space.go`、`protocol/mesh/{observation,replica}.go`、`internal/authority/migration_status.go` |
| 容量与隔离故障 | 仓库含真实进程试验和负载生成器。Studio 仍需受限编排入口和资源配额 | `cmd/bot`、`internal/workload`、`tests/{distributed,chaos}`、`deployments/{mesh,authority,ha,mmo}`、`docs/benchmark/methodology.md` |

源码审计覆盖仓库现有架构、ADR、运行入口及 CI。运行证据随实施更新，见 [实施状态](implementation-status.md)。
