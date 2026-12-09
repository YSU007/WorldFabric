# Live World Sandbox 能力审计

审计基线为 `54585ba3f2fba5479fe6be604e1530c180fdafb4`。既有场景和基准报告作为复用依据。专项进度以本目录验收矩阵为准。

| 能力 | 基线状态 | 当前依据与集成缺口 |
|---|---|---|
| 隔离持久化多 Worker 进程、就绪与清理 | Implemented and Verified | `scenario/sandbox/{process,cluster}.go` 统一分配端口、启动 etcd、Coordinator 和 Worker。已复跑真实 Gateway 恢复及配置迁移基线。 |
| 真实 MMO Player 创建与移动 | Implemented and Verified | `profiles/mmo/game.go` 的 Join 和 Input 进入 Profile 与 Runtime。基线 Mesh Load 在混合 Player/NPC 世界中执行真实 Input。 |
| 持续会话与浏览器重连 | Missing | `scenario/sandbox/load.go` 是有时限基准，`scenario/standard` 的交互场景与不同的本地 Runtime 绑定。缺少由 Studio 管理且脱离浏览器存活的持久化 Mesh Live 会话。 |
| Player 身份与权威 | Implemented but Unverified | Management Entity 使用 World、Space 和逻辑 Entity ID。Cluster 读取要验证迁移中 Epoch 与期望身份对齐，Live 连续跟踪需实测。 |
| 真实 MMO Observer 与独立旁路读取 | Partially Implemented | `profiles/mmo/player_observation.go` 与 Gateway 的 Player Observer 路径保留真实运行结果。Studio 需要在同一 Live 世界接入有界的实际 Membership 投影与转换流。 |
| Debug Observer | Implemented and Verified | 现有审计和分布式回归覆盖独立 Debug Projection。依据 ADR-023 保留其与实际 Player AOI 的边界。 |
| 分层 Tile、全局 Overview、局部详细视口 | Implemented but Unverified | Management 和 Studio 有 tile/overview/stream 路径。Live 需验证动态 Player 计数、真实 Worker 分布和 LOD 切换。 |
| Camera、Selection 和 Keymap | Implemented but Unverified | 现有 Explorer 与统一 Action Registry 提供导航、跟随和输入隔离。Live 需验证聚合层级、视口外和 Worker 迁移中的连续性。 |
| 统一工具链 | Partially Implemented | Scenario、Mesh Load、Chaos、录制和 Trace 共享已有 Runtime 接口。缺少以同一个 Live 会话为中心的入口与身份关联。 |
| 真实完整浏览器闭环及容量 | Missing | 旧 Goal 的静态实体基准与不同场景的浏览器证据不能替代 100、1,000 和 10,000 持续移动 MMO Player 实验。 |
