# WorldFabric

[English](README.md) · 简体中文

WorldFabric 是一个用 Go 编写的分布式游戏世界引擎。MMO 与 SLG 共享同一套模拟运行时，可在单进程中运行，也可部署为由 etcd 持久化的多进程世界。

## 核心能力

- **跨 Cell 权威移交。** 权威切换时，Worker 移交实体、未执行定时器和命令回执。etcd 事务拒绝旧权威写入，命令回执让受支持的操作可以安全重试。部分布局允许实体跨空间 Cell 移动，同时由原 Worker 持有权威。[权威与恢复](docs/architecture/ownership.md)
- **有界的空间视野更新。** 支持圆形与矩形 AOI 订阅、按可见性过滤的快照与增量，以及稳定的 Chunk 寻址。MMO Profile 通过独立会话网关提供移动、战斗和观察。[MMO Profile](docs/architecture/mmo-profile.md)
- **持久化的 SLG 模拟。** 管理城池、资源点和行军部队。改道会替换待执行定时器，摄像机可沿路线计算部队位置，并按战争迷雾和缩放规则生成视图。[SLG Profile](docs/architecture/slg-profile.md)

## 快速开始

使用 Go 1.23 或更高版本运行进程内的跨 Cell 示例。

```sh
git clone https://github.com/YSU007/WorldFabric.git
cd WorldFabric
go run ./examples/multi_cell
```

同一个实体跨越 Cell 边界时，输出会显示其权威归属变化和两侧收到的 AOI 更新。

| 命令 | 示例内容 |
| --- | --- |
| `go run ./cmd/worldd` | 内存世界以 JSON Lines 输出快照、视野变化、移动和定时事件。 |
| `go run ./examples/mmo_world` | 玩家跨 Cell 移动并攻击 NPC。 |
| `go run ./examples/slg_world` | 部队跨 Cell 行军，重放战斗命令时只结算一次。 |
| `go run ./examples/slg_world -sticky-authority` | 部队跨越空间 Cell，权威 Cell 保持在起点。 |
| `go run ./examples/slg_world -plan-route` | 服务端为行军规划绕过静态障碍的路线。 |

## WorldFabric Studio

本机安装 `etcd` 后，`make studio` 提供 Live World 启动器，可启动隔离的多 Worker MMO 世界，然后选择、跟随实际 Player 并检查真实 AOI。 [Live World Sandbox 使用指南](docs/studio/live-world-sandbox/world-session.md)

安装 Go 1.23+ 和受支持的 Node.js 版本（最低 22.12），运行 `make studio` 后打开 `http://127.0.0.1:8090`。工作台连接真实引擎，可观察 Cell、实体、权威和副本。本地 Sandbox 提供 MMO 移动和 SLG 行军场景。独立连接、热更新和当前限制见 [Studio 指南](docs/studio/README.md)。

wfctl、场景执行、追踪、录制与回放、故障实验、负载和生产管理共用真实 Runtime 与版本化 Management API。 [交付及验收报告](docs/studio/final-delivery-report.md)

通过 Auto LOD 在全 Space 聚合和详细视口间探索，检查受支持的 Observer 配置并自定义 Studio 快捷键。 [交互式世界观测](docs/studio/README.md#交互式世界观测专项) · [验证范围与实际测量](docs/studio/interactive-world-observation/final-delivery-report.md)

## 架构与部署

会话网关持有客户端会话和观察游标。Worker 运行模拟并负责权威写入。在持久模式下，etcd 校验权威、保存状态和回执，并支撑故障恢复。进程内模式将模拟与空间 API 嵌入 Go 进程。[架构概览](docs/architecture/overview.md)

| 部署方式 | 指南 |
| --- | --- |
| 本地多进程 Mesh | [双 Cell Compose 部署](deployments/mesh/README.md) |
| 带会话网关的持久 MMO | [MMO 部署](deployments/mmo/README.md) |
| 持久权威与故障恢复 | [etcd 持久权威](deployments/authority/README.md) · [多数派、备用接管与快照恢复](deployments/ha/README.md) |
| 多主机 TLS | [多主机部署](deployments/ha/multi-host/README.md) |
| 原生 etcd KV 传输 | [可选 gRPC 构建、配置与验证](docs/benchmark/phase-9-etcd-native-kv-candidate.md) |

## 容量实测

一次已记录的 **100 万实体**试验在完成初始 AOI 同步后通过。**两台物理主机上的 16 个 Worker** 在 **120 秒**内按时完成全部 **24 轮**，处理 **24 万次移动输入**和 **24 万次观察**，应用错误和 Tick 错误均为零。最慢 Worker 的成功 Tick 频率为 **18.233 Hz**。本次容量试验的所有 etcd 投票成员都运行在 Windows 主机上。[试验配置与结果](docs/benchmark/phase-9-native-split-million.md#million-pass) · [机器可读证据](docs/benchmark/phase-9-native-split-million-pass.json)

基准归档记录试验条件和未通过的轮次。报告中的原始构建提交号可通过对照表查到对应的公开源码快照。[基准索引](docs/benchmark/results.md) · [历史提交对照](docs/research/published-commit-ids.tsv)

## 开发与验证

使用 `go test -short ./...` 快速验证。在 PATH 中配置 `etcd`、`etcdctl` 和 `etcdutl` 后，`make verify` 会运行完整 Go 测试、竞态检测和 vet。使用 `make fuzz` 运行模糊测试，使用 `make bench` 运行包级基准。

[世界 API](engine/world) · [拓扑与权威](docs/architecture/runtime-topology.md) · [运行观测](docs/architecture/observability.md) · [发布验收](docs/roadmap/release-review.md)

## 许可证

[Apache License 2.0](LICENSE)
