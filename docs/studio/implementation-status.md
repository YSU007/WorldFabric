# Studio 实施状态

首发以 Phase 0–3 及目标中的首发验收为准。Phase 4 已接入多个同机 Worker。Phase 5 已提供独立场景断言和视口观察回放。

| 验收项 | 实现与证据 |
| --- | --- |
| 启动和独立连接 | `make studio`、`make studio-dev`、`make studio-mesh` 实际启动。Playwright 通过独立 worldd 与 studiod 进程验证浏览器接入 |
| Capability、查询和版本 | 管理 HTTP 协议测试验证世界隔离、过滤、实时分页、64 位 ID、权威读和错误响应。支持直接 HTTP NDJSON |
| 地图和实体检查 | PixiJS GPU 地图，平移、缩放、框选、定位、跟随，真实 Cell、Chunk、Worker、权威和密度。浏览器实际点击地图实体并验证检查器 |
| MMO 和观察 | 真实 MMO 命令跨 Cell，实体 ID 保持，Epoch 增加。浏览器验证连接断开后重新同步。Go 测试验证 AOI、Ghost、旧权威被拒绝和同命令 ID 的单次伤害 |
| SLG 和 Sticky | 正式 Profile 服务端规划、行军控制、计划定时器、实际计时事件。浏览器验证跨空间 Cell 但保持原权威。无浏览器验证覆盖三种内置场景 |
| 多 Worker | 两个实际 worldd、Coordinator 和 etcd 验证视口、Worker 过滤、持久定时器随 Handoff 转移、真实权威读取、精确命令回执和 readiness。真实终止并重启 Worker 验证失联、重新同步、Epoch 和定时器恢复。聚合范围为配置的 Worker |
| 场景验证与回放 | Test Lab 启动独立运行并导出 JSON，CLI 可独立执行。观察回放使用捕获到的视口和事件，支持本地导入和导出 |
| 安全和资源 | 管理面与玩家面分离，监听器限 loopback，浏览器命令与流验证 Origin。查询、流、场景、录制均有资源上限 |
| 运行时依赖 | 引擎核心和 Mesh 运行包提供中立的检查操作。Studio、浏览器协议和场景运行器位于外层 |

## 验证记录

- `go test -race -short ./...`、`go vet ./...` 和 `make demo` 通过。
- `make studio-test`，覆盖独立管理接口、序列合并、断线与场景生命周期。
- `make studio-e2e`，通过真实进程接入、MMO 操作和重连、SLG Sticky Authority、Test Lab 和回放。
- `go test -timeout=5m ./tests/distributed -run '^TestStudioManagementObservesDurableWorkers$' -v`，通过双 Worker 的迁移、持久回执、定时器迁移与重启恢复验收。
- `go test -race ./management/... ./internal/studio/...`，通过新增 Go 模块的竞态检查。
- `go test -short ./...`，通过第一版工作台验收。最终工作区的短测试与 `go vet ./...` 已通过。完整 `make verify` 通过，包括常规 Go 测试、竞态检测、分布式进程测试及 vet。最终回执改动另通过全仓短竞态检查、Worker 集成和真实 Chromium 操作。
- `go run ./cmd/studiod -verify-scenario slg-march`，通过真实服务端路径和权威变更的断言。
- 十万实体索引查询验证返回指定视口的全部一百个匹配项，并在全图请求达到工作预算时拒绝查询。总量通过生成序列与运行时统计交叉验证，命中集合通过坐标到 Entity ID 映射与空间索引结果交叉验证。
- `go test ./engine/spatial -run '^$' -fuzz=FuzzGridQuery -fuzztime=10s -parallel=2` 通过。
- 使用 Go 1.23.12 验证管理、Studio 及其运行入口，使用锁定依赖构建 Web。

## 已知限制和后续工作

- 进程内模式的权威主体是逻辑 Cell，进程内定时器清单限 Profile 计划分组。玩家 AOI 使用实际 Profile 判定和迟滞游标，管理员与玩家投影使用独立数据通路。
- 多 Worker 的发布采样互相独立。跨进程状态精确读取来自引擎，地图可能晚于权威提交。独立源失联时，当前工作台以断线状态保留最近一次观察并尝试重新同步。
- Event Timeline 的视口、空间与权威事件来自观测快照差异。持久迁移详情来自当前规范记录。历史阶段订阅、Trace 查询、Gateway 会话与存储节点图仍需建设。
- Studio 在服务端按连接和 Space 共享诊断样本，保留有界历史。成功 Tick 速率由成功计数变化与实际采样间隔计算。大规模世界需要合适的空间索引与缩小后的视口。尚无 Studio 大规模性能验收数据。
- Chaos Lab、远程生产认证授权、生产写操作和确定性模拟重放属于后续能力。隔离进程故障由 Go 集成测试覆盖。Studio 的录制为观察数据。
