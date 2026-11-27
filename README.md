# Go Distributed World Engine

当前可运行版本为 Phase 1 单节点内核。它提供独立 Space、每 Space 一个 Cell、稳定 Chunk 寻址和版本化读写、组合实体、二维空间查询、圆形和矩形 AOI、公开视图差量、固定 Tick 及有界事件队列。

```sh
go run ./cmd/worldd
make verify
make fuzz
make bench
```

Go 1.23 或更高版本。演示输出 JSON Lines，包含初始快照、实体进入视野、移动更新、离开视野及定时迁回。演示在内存中运行并自动退出。

| 包 | 入口 |
|---|---|
| `engine/world` | `New`、`Space.Spawn`、`Apply`、`Step`、`Run`、`Schedule`、`ChunkAt`、`ReadChunk`、`WriteChunk` |
| `engine/entity` | 组合实体、公开投影和权威版本 |
| `engine/spatial` | 点索引与可复用查询缓冲 |
| `engine/interest` | 矩形、圆形、Enter/Update/Leave 和 Resync |
| `engine/simulation` | 有界、可取消、按逻辑时间排序的事件队列 |

`Space.Query` 返回公开组件的拷贝，面向可信调用者。`Space.Snapshot` 含私有组件。客户端观察游标通过 `Pull` 或 `Resync` 接收可见性谓词，nil 表示拒绝；同一游标的调用与帧消费按顺序执行。`Spawn`、`Apply`、`Schedule` 和 `Step` 在取得写入锁后检查取消，已开始的操作执行至完成。单个事件失败通过 Tick 结果上报。`Run` 使用墙钟触发固定逻辑步进，回调耗时超过间隔时逻辑时钟落后。

运行时状态、Chunk 数据与事件队列在当前进程内。Phase 2 目标为同一 Space 的进程内多 Cell 路由、跨 Cell 查询和 Real/Ghost。

[架构](docs/architecture/overview.md) · [阶段进度](docs/roadmap/progress.md) · [许可与参考证据](docs/research/license-analysis.md) · [基准](docs/benchmark/results.md)
