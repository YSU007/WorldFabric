# Go Distributed World Engine

当前可运行版本包含 MMO 和 SLG Profile、独立会话网关、动态分区、跨进程迁移与持久权威。内核也可进程内运行。它提供独立 Space、固定矩形分区、跨 Cell 查询、本地 Real/Ghost、稳定 Chunk 寻址和版本化读写、组合实体、二维空间查询、圆形和矩形 AOI、公开视图差量、固定 Tick 及有界事件队列。

```sh
go run ./cmd/worldd
go run ./examples/multi_cell
go run ./examples/mmo_world
go run ./examples/slg_world
go run ./examples/slg_world -plan-route
make verify
make fuzz
make bench
```

Go 1.23 或更高版本。 完整测试需要 PATH 中的 `etcd`、`etcdctl` 和 `etcdutl`。普通和竞态测试默认各有 20 分钟包超时，可用 `make test GO_TEST_TIMEOUT=22m` 覆盖。默认 `worldd` 以内存模式输出 JSON Lines，包含初始快照、实体进出视野、移动与定时迁回。MMO 和 SLG 示例同时演示跨 Cell 交互，SLG 示例输出战斗重放后的单次目标结算。示例运行结束后自动退出。

运行 `go run ./examples/slg_world -sticky-authority` 可查看同一部队的位置 Cell 与权威 Cell 如何独立变化。 [权威策略](docs/architecture/ownership.md)

| 包 | 入口 |
|---|---|
| `engine/world` | `New`、`Space.Spawn`、`Apply`、`Step`、`Run`、`Schedule`、`ChunkAt`、`ReadChunk`、`WriteChunk` |
| `engine/entity` | 组合实体、公开投影和权威版本 |
| `engine/spatial` | 点索引与可复用查询缓冲 |
| `engine/interest` | 矩形、圆形、Enter/Update/Leave 和 Resync |
| `engine/simulation` | 有界、可取消、按逻辑时间排序的事件队列 |

`Space.Query` 返回公开组件的拷贝，面向可信调用者。`Space.Snapshot` 含私有组件。客户端观察游标通过 `Pull` 或 `Resync` 接收可见性谓词，nil 表示拒绝；同一游标的调用与帧消费按顺序执行。`Spawn`、`Apply`、`Schedule` 和 `Step` 在取得写入锁后检查取消，已开始的操作执行至完成。单个事件失败通过 Tick 结果上报。`Run` 使用墙钟触发固定逻辑步进，回调耗时超过间隔时逻辑时钟落后。

内存 mesh 由独立协调器和 Worker 运行。Durable mesh 使用 etcd 事务验证和切换权威，并移交实体、回执与定时器。[持久权威](docs/architecture/durable-mesh.md) · [持久部署](deployments/authority/README.md) · [三成员 HA 与快照恢复](deployments/ha/README.md)。[多进程部署](deployments/mesh/README.md)。本地多 Cell 示例演示同一实体的权威迁移和双侧 AOI 连续性。[进程内多 Cell 契约](docs/architecture/local-multi-cell.md) · [动态拓扑与管理接口](docs/architecture/runtime-topology.md)。

Durable Worker 默认通过 JSON Gateway 访问 etcd。要为精确线性读取和写事务启用原生 gRPC，使用 Go 1.26 或更高版本构建 Worker，并显式启用传输。

```sh
go build -trimpath -mod=readonly -modfile=etcdgrpc.mod -tags=etcdgrpc -o worldd ./cmd/worldd
./worldd -mesh ./mesh.json -node node-0 -etcd-native-kv
```

保留原有监听地址、成员配置和权威 TLS 参数。所有 etcd 端点属于同一集群，并同时提供 JSON Gateway 和原生 HTTP/2 gRPC。前缀扫描、Watch、租约及 Leader 探测使用 JSON Gateway。通过 `dwe_world_etcd_native_kv_enabled` 和按操作分组的请求计数确认 Worker 实际使用的传输。 [传输和验证](docs/benchmark/phase-9-etcd-native-kv-candidate.md)

新的持久世界可选用独立权威。跨 Cell 移动后原 Worker 继续写入，AOI 按实际位置返回实体。固定 Cell 集合支持矩形边界调整与租约备用接管。新命名空间也可选择测量驱动的拆合、自动权威迁移及合并排空。 [自动均衡](docs/architecture/sticky-automatic-balance.md) [启用条件](docs/architecture/durable-independent-placement.md) · [联合模式](docs/architecture/sticky-geometry-standby.md) · [MMO 工作索引配置](docs/architecture/durable-worker-index.md#独立权威的运动标记增量与预读) · [紧凑运动页](docs/architecture/compact-motion-storage.md)

[MMO Profile](docs/architecture/mmo-profile.md) · [SLG Profile](docs/architecture/slg-profile.md) · [MMO 网关部署](deployments/mmo/README.md)。

[架构](docs/architecture/overview.md) · [阶段进度](docs/roadmap/progress.md) · [发布验收](docs/roadmap/release-review.md) · [许可与参考证据](docs/research/license-analysis.md) · [基准](docs/benchmark/results.md) · [运行观测](docs/architecture/observability.md)

## 许可证

本项目采用 [Apache License 2.0](LICENSE)。

研究报告保留测试时记录的 Git 提交号。[历史提交对照](docs/research/published-commit-ids.tsv)列出署名调整后文件内容相同的公开提交。
