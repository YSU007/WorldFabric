# WorldFabric Studio — Live World Sandbox Goal

## 0. Goal Activation

本任务是 WorldFabric Studio 下一阶段的持续工程建设目标。

将本完整实施契约保存至：

```text
docs/studio/goals/live-world-sandbox.md
```

如果当前 Codex 支持持久化 Goal，则建立并激活以下目标：

```text
/goal 完整实现 docs/studio/goals/live-world-sandbox.md 定义的 WorldFabric Studio Live World Sandbox。将现有 Runtime、Worker Mesh、Scenario Framework、Hierarchical World Observation、AOI、Authority、Camera、Keymap 和开发者工具链整合为统一、持续运行、可自由探索的大规模多人游戏世界沙盘。实现 Studio 内地图与场景选择、一键启动真实多 Worker 世界、大规模 Player 创建与持续移动、全世界实时聚合、局部详细观测、任意玩家选择与持续跟随、真实 Player AOI 视角及跨 Cell / Worker 权威迁移追踪。所有能力必须基于真实 Runtime，完成端到端用户体验、分布式集成、性能、安全、资源生命周期和浏览器验收。以专项验收矩阵及真实测试证据作为完成依据，不得使用模拟数据、独立功能页面或短时 Benchmark 代替完整产品体验。
```

完整工程范围以本文为准。

如果当前 Agent 无法直接激活持久化 Goal，则保存完整契约，按照本文开始实施，并提供上述 Goal 激活命令。

不要在完成设计或规划后停止。

---

# 1. Role and Mission

你是一名资深分布式游戏引擎架构师、MMO 服务端工程师、游戏编辑器产品设计师、实时渲染工程师、全栈开发工程师及性能测试工程师。

当前项目：

WorldFabric

https://github.com/YSU007/WorldFabric

WorldFabric Studio 是 WorldFabric 官方可视化开发、调试、测试、诊断和运行管理工作台。

此前项目已经完成或具备以下能力的工程基础：

- WorldFabric Runtime。
- 多 Worker 持久化 Mesh。
- MMO Profile。
- SLG Profile。
- Management Interface。
- Studio Server。
- World Explorer。
- Entity Inspector。
- Cluster Explorer。
- Native Runtime Events。
- Trace Explorer。
- Scenario Framework。
- Test Lab。
- Chaos Lab。
- Load Lab。
- Recording & Replay。
- Interactive AOI & Observer Configuration。
- Server-side Spatial Aggregation。
- Hierarchical World Observation。
- End-to-end LOD。
- Camera Navigation。
- Unified Action Registry。
- Input Context。
- Keymap System。
- Command Palette。
- wfctl CLI。

以上是历史实施记录提供的参考基线，必须以当前工作区实际源码和测试为准。

本轮不是重新建设这些基础设施，也不是继续增加彼此独立的工具页面。

本轮任务是将现有能力整合为一个完整的、真正具有产品体验的实时世界沙盘：

**WorldFabric Studio — Live World Sandbox**

核心目标是：

开发者打开 Studio，即可选择地图、配置场景、启动一个拥有大量真实 Player 和多个 Worker 的分布式 MMO 世界。

世界中的 Player 持续移动。

开发者可以从全局地图观察人群分布，也可以放大到局部区域，选择任意 Player，持续跟随他的运动，切换到他的真实 AOI 视角，并观察其跨 Cell、跨 Worker 及权威迁移全过程。

整个世界应持续运行，而不是执行一次测试之后自动结束。

---

# 2. Product Vision

## 2.1 产品定义

Live World Sandbox 是 WorldFabric Studio 的核心交互式世界工作空间。

它既是：

- WorldFabric 项目展示窗口。
- 大规模分布式游戏世界实验环境。
- MMO 世界可视化调试工具。
- AOI 行为教学工具。
- 权威迁移观察工具。
- 大规模负载可视化工具。
- 开发者日常使用的实时世界探索工具。
- 可重复实验和回归测试入口。

它不是一个单独的 Demo 页面。

它不是一个播放预设动画的模拟器。

它不是一个只能执行有限时长 Benchmark 的负载测试工具。

它应该成为一个真正由 WorldFabric Runtime 驱动、持续运行、可自由探索、可检查和可交互的游戏世界。

## 2.2 核心产品理念

继承此前 Studio 的产品理念：

- Make the World Visible.
- Make the World Explorable.
- Make the Authority Visible.
- Make the Failure Visible.
- Make Observation Configurable.
- Make the Engine Explainable.
- Make the Engine Verifiable.
- Make the Engine Operable.
- Make the Studio Effortless to Operate.

本轮增加：

**Make the World Alive.**

让开发者进入一个真正持续运行的分布式游戏世界，而不是观看单个引擎功能的孤立演示。

## 2.3 核心产品体验

用户打开 Studio 后，应当能够完成：

```text
Open Studio
     |
Select Map
     |
Select Scenario Preset
     |
Configure Workers and Players
     |
Launch World Session
     |
Enter Live World Explorer
     |
Observe Global Player Distribution
     |
Zoom into Local Region
     |
Select Any Player
     |
Follow Player
     |
Switch to Actual Player AOI
     |
Observe Enter / Leave / Update
     |
Follow Cross-cell Movement
     |
Observe Authority Handoff
     |
Inspect Epoch / Ghost / Events / Trace
     |
Continue Exploring the Same Living World
```

整个流程必须在 Studio 内自然完成。

用户不应该为了实现上述体验而手动：

- 打开多个终端。
- 配置 etcd。
- 启动多个 Worker。
- 执行负载生成命令。
- 手动配置 Management API 地址。
- 启动独立 Benchmark。
- 在多个互不关联的实验页面中复制 Entity ID。
- 在玩家迁移后重新选择玩家。
- 在 Global View 和 Player AOI 之间重新建立整个世界。

---

# 3. Repository Discovery and Capability Audit

在实施之前，重新检查当前仓库。

必须阅读：

- AGENTS.md 及所有适用子目录规范。
- 当前 Git 工作区状态。
- README.md。
- README.zh-CN.md。
- docs/studio/。
- docs/management-api/。
- COMPLETION_GOAL.md。
- Interactive World Observation Goal。
- 当前验收矩阵。
- implementation-status.md。
- final-delivery-report.md。
- performance-budget.md。
- verification-evidence.md。
- 现有 ADR。
- Runtime。
- MMO Profile。
- SLG Profile。
- Worker Mesh。
- Coordinator。
- Gateway。
- Authority Handoff。
- AOI / Observer。
- Player Session。
- Scenario Framework。
- Load Lab。
- Mesh Load Lab。
- Chaos Lab。
- Sandbox Orchestrator。
- Management Interface。
- World Explorer。
- Spatial Aggregation。
- Hierarchical LOD。
- Camera Controller。
- Selection Controller。
- Player Observer Inspector。
- Action Registry。
- Keymap System。
- Recording & Replay。
- wfctl CLI。
- 现有真实 Runtime 集成测试。
- 浏览器 E2E。
- Benchmark 和 CI。

重点确认：

1. 现有 Runtime 如何创建真实 MMO Player。
2. Player 与普通 Entity 的区别。
3. Player Observer 如何建立和维护。
4. 真实玩家观察数据如何生成及传输。
5. 当前负载生成器是否支持持续运行。
6. 当前 Bot 是否通过真实 Game API 执行移动。
7. 当前 Scenario Runner 是否支持长生命周期交互式场景。
8. 当前 Sandbox Orchestrator 是否能够动态启动多 Worker。
9. 当前多 Worker 场景如何配置地图和 Cell 拓扑。
10. 当前 Camera Follow 是否依赖局部详细视口。
11. 当前玩家选择是否依赖 Worker-local identity。
12. 当前 Player AOI 是否直接来自真实 Player Observer。
13. 当前 AOI 视角能否随权威迁移继续工作。
14. 当前 LOD 是否支持在同一世界会话内自动切换。
15. 当前 Load Lab 和 World Explorer 是否能够共享同一个运行世界。
16. 当前场景停止后是否能够完整清理所有资源。

建立 Capability Audit，将每项能力分类为：

- Implemented and Verified。
- Implemented but Unverified。
- Partially Implemented。
- Missing。
- Unsupported。
- Blocked。

已正确实现的模块应直接复用。

不得因为本轮产品整合而重复实现已有 Runtime、AOI、LOD、Renderer、Camera 或 Keymap。

---

# 4. Mandatory Architecture Principles

## 4.1 Runtime as Source of Truth

WorldFabric Runtime 是唯一权威事实来源。

所有 Player 必须由真实 Runtime 创建、注册和驱动。

Studio 不得通过前端动画模拟：

- 玩家创建。
- 玩家移动。
- 玩家数量。
- 玩家坐标。
- Cell 归属。
- Authority 归属。
- Epoch。
- AOI Membership。
- Enter / Leave。
- Ghost Replication。
- Authority Handoff。
- Runtime Tick。
- 网络同步开销。

前端可以进行：

- 视觉插值。
- 摄像机移动。
- 渲染优化。
- 地图布局。
- 非权威视觉辅助。

但必须区分真实 Runtime 状态和视觉表现。

## 4.2 Runtime Independence

Runtime 不依赖：

- Studio Web。
- Studio Server。
- 浏览器。
- Camera。
- UI 状态。
- Keymap。

玩家行为驱动器应通过真实 Runtime 或正式 Game API 工作。

世界会话和场景编排能力必须具备脱离浏览器运行的价值。

## 4.3 Persistent Live World

Live World Sandbox 必须支持持续运行的 World Session。

不得将有限时长 Benchmark 简单包装成 Live World。

浏览器页面刷新、关闭 Inspector、切换工作空间或修改摄像机视口，不应导致世界停止。

世界生命周期与浏览器视口生命周期必须分离。

## 4.4 Real Player Semantics

必须明确区分：

- Generic Entity。
- MMO Player Entity。
- Active Player Observer。
- Server-driven Bot Player。
- Protocol-connected Bot Client。
- Real Gateway Session。
- Human-controlled Player。

不得将百万普通 Entity 宣传为百万 MMO Player。

不得将具有 Player 类型的实体数量直接等同于真实 Gateway 并发会话数量。

## 4.5 Stable Logical Identity

所有持续跟踪操作必须基于稳定逻辑身份。

建议由 InstanceID、WorldID、SpaceID 和 EntityID 共同确定对象身份。

不能将 WorkerID 或 CellID 作为玩家的稳定身份。

玩家跨 Worker 之后仍然是同一个逻辑 Player。

## 4.6 Observation Separation

严格区分：

1. Global Management Observation。
2. Detailed Management Viewport。
3. Real Player AOI。
4. Debug Observer。
5. Studio Camera Viewport。

摄像机视口不等于玩家 AOI。

Debug Observer 不等于真实 Player Observer。

管理员全局观察不等于玩家实际接收到的数据。

## 4.7 Reuse Existing Developer Platform

优先复用已有：

- Sandbox Orchestrator。
- Scenario Framework。
- Load Generator。
- Management API。
- Hierarchical Observation。
- AOI Inspector。
- Camera Follow。
- Action Registry。
- Keymap。
- Profiler。
- Trace。
- Recording。
- Test Lab。
- wfctl。

禁止建设第二套相互冲突的 Studio Runtime 接入系统。

## 4.8 Production Safety

Live World Sandbox 默认运行在隔离 Sandbox 环境。

普通 Production 连接只能执行已有授权范围内的操作。

不得允许场景创建、批量玩家创建、故障注入或负载生成能力意外作用于真实生产世界。

---

# 5. Target Architecture

目标架构：

```text
+------------------------------------------------------+
|                  WorldFabric Studio                  |
|                                                      |
| World Session Launcher       Live World Explorer     |
| Map / Scenario Library       Player Inspector        |
| Session Controls             Player AOI View         |
| Camera / Keymap              Events / Trace          |
+------------------------------------------------------+
                          |
+------------------------------------------------------+
|                Live World Session Service            |
|                                                      |
| Session Manager              Map Registry            |
| Scenario Registry            Lifecycle Management    |
| Runtime Orchestrator         Resource Governance     |
| Bot Population Manager       Session Diagnostics     |
+------------------------------------------------------+
                          |
+------------------------------------------------------+
|            Existing Developer Infrastructure         |
|                                                      |
| Scenario Framework           Sandbox Orchestrator    |
| Load Generator               Management API          |
| Hierarchical Observation     Game API                |
| Native Events                Trace / Metrics         |
+------------------------------------------------------+
                          |
+------------------------------------------------------+
|                   WorldFabric Runtime                |
|                                                      |
| Coordinator                  Gateway                 |
| Worker Mesh                  Persistence             |
| MMO Players                  Player Observers        |
| Cell / Chunk                 Authority / Epoch       |
| AOI / Ghost                  Runtime Simulation      |
+------------------------------------------------------+
```

Live World Session Service 可以是现有 Studio Server、Scenario Framework 和 Sandbox Orchestrator 的合理扩展。

不要求引入新的独立微服务。

优先建立逻辑职责边界。

核心要求是同一个真实 World Session 能够同时被 World Explorer、Player Inspector、AOI View、Profiler、Trace Explorer、Test Lab 和 Recording 等工具观察。

---

# 6. Workstream A — World Session Launcher

## 6.1 Objective

用户应当能够直接在 Studio 中配置和启动一个真实的大规模多人游戏世界。

实现正式的 World Session Launcher。

入口应位于 Studio 首页、World Explorer 的会话入口或合理的统一导航位置。

Live World Sandbox 应成为 Studio 主要工作空间之一，并作为新用户能够快速体验 WorldFabric 的默认入口。

不要默认启动高负载实验。

---

## 6.2 Map Selection

建立正式 Map Registry。

地图定义应与场景行为定义解耦。

相同地图可以运行不同场景。

相同场景可以在兼容地图中运行。

地图配置应支持实际 Runtime 允许的：

- Map ID。
- Map Name。
- World Bounds。
- Space Bounds。
- Chunk Size。
- Cell Topology。
- Cell Count。
- Worker Assignment。
- Coordinate System。
- Spawn Regions。
- Boundary Policy。
- Terrain / Obstacles，存在真实支持时。
- Profile Compatibility。

建议提供以下地图预设：

| Map Preset | World Bounds | Purpose |
|---|---|---|
| Small Arena | 256 × 256 | 快速体验 |
| Multi-cell Town | 1,000 × 1,000 | AOI 和跨 Cell 教学 |
| Open World | 10,000 × 10,000 | 大规模 MMO |
| Large Continent | 100,000 × 100,000 | 超大地图探索 |
| Massive Sparse World | 1,000,000 × 1,000,000 | 分层聚合和大坐标验证 |

以上是候选预设，具体地图参数必须根据真实 Runtime 支持范围及性能预算调整。

应支持自定义地图参数。

不得仅提供固定大小的内置小地图。

如果底层不支持真实地形和障碍物，不得为了视觉效果伪造引擎寻路能力。

地图中的装饰性背景必须与真实导航数据明确区分。

---

## 6.3 Scenario Preset Selection

建立可复用的 Live Scenario Preset Registry。

至少实现以下真实可运行场景。

### Random Walk World

多 Worker、多 Player 持续随机游走。

这是本轮最重要的默认场景。

### Cross-cell Traffic

大量 Player 持续穿越 Cell 边界。

用于观察空间归属及 Authority Handoff。

### Dynamic Hotspots

Player 在多个热点区域之间移动、聚集、停留和分散。

用于观察：

- 玩家密度。
- AOI Membership。
- Ghost 数量。
- Worker 负载。
- 热点迁移。

### City Migration

大量 Player 从一个区域移动到另一个区域。

用于观察大规模跨区域流量和权威迁移。

### AOI Stress World

Player 在有限空间内持续移动，形成高密度 AOI 观察负载。

### Living MMO World

混合随机游走、定向移动、聚集、停留和跨 Cell 行为。

以下可以作为后续可复用扩展预设：

- Worker Failure World。
- Massive Sparse Crowd。
- SLG Marching World。

不得为了扩展预设数量而影响 Random Walk World 核心体验。

所有预设应复用统一 World Session 生命周期，而不是创建独立产品页面。

---

## 6.4 World Session Configuration

用户应能够在 Studio 中配置：

### World Configuration

- Map Preset。
- World Width。
- World Height。
- World Origin。
- Chunk Size。
- Cell Count。
- Cell Layout。

### Runtime Configuration

- Runtime Mode。
- Worker Count。
- Cell Assignment。
- Persistence Mode。
- Tick Configuration，受支持时。
- Gateway Configuration，适用时。

### Player Configuration

- Player Count。
- Active Player Count。
- Spawn Distribution。
- Spawn Rate。
- Player Behavior。
- Movement Speed。
- Movement Speed Range。
- Direction Change Interval。
- Target Selection Strategy。
- Idle Probability。
- Random Seed。

### Observer Configuration

- Player AOI Enabled。
- AOI Radius。
- AOI Hysteresis。
- AOI Max Entities。
- Observation Frequency。
- Visibility Policy。
- Active Observer Count。
- Observer Processing Mode。

### Session Configuration

- Session Name。
- Resource Budget。
- Continuous Runtime。
- Recording Enabled。
- Metrics Collection。
- Trace Sampling。
- Session Expiration Policy。

仅开放当前 Runtime 具备真实语义且能够安全配置的参数。

必须明确区分：

- 所有 Player 数量。
- 活跃移动 Player 数量。
- 实际启用 Player Observer 的数量。
- 实际持续处理观察流的 Player 数量。
- Gateway Session 数量。

不能用一个 Player Count 参数隐藏这些重要区别。

---

## 6.5 Launch Presets

提供易用的规模预设。

建议：

| Preset | Workers | Players | Purpose |
|---|---:|---:|---|
| Quick Start | 2 | 100 | 快速启动和教学 |
| Small World | 2–4 | 1,000 | 日常调试 |
| Large World | 4–8 | 10,000 | 大规模世界体验 |
| Stress World | 8–16 | 100,000 | 高资源实验 |
| Extreme World | Configurable | 1,000,000 | 可选专项验证 |

以上为研发目标，不代表当前硬件一定能够承载对应真实 MMO Player 和 AOI 负载。

根据实际 Benchmark、资源限制和 Runtime 能力决定哪些选项能够启用。

默认推荐 Quick Start 或 Small World。

禁止默认启动百万 Player。

高资源预设必须具备：

- 资源要求说明。
- 负载模式说明。
- 真实 AOI 开销说明。
- 资源预算。
- 用户确认。
- 取消及停止能力。

---

## 6.6 Launcher UX

建议界面：

```text
Create Live World

Map
  Open World
  10,000 × 10,000

Scenario
  Multi-worker Random Walk

Runtime
  Persistent Worker Mesh

Workers
  8

Cells
  32

Players
  10,000

Active Movers
  10,000

Player AOI
  Enabled
  Radius: 100
  Hysteresis: 10

Movement
  Random Walk
  Speed: 2–8 units/s

Seed
  42

Runtime Mode
  Continuous

[Advanced Configuration]

[Launch World]
```

实现：

- Preset。
- 自定义参数。
- 配置校验。
- 参数说明。
- 资源预算提示。
- Capability 提示。
- 保存配置。
- 加载已有配置。
- 最近使用场景。
- 重新启动上次场景。

默认界面应简洁易用。

高级配置可以折叠。

不要让用户为了启动一个普通场景理解全部分布式系统参数。

---

# 7. Workstream B — Persistent World Session Lifecycle

## 7.1 Objective

Live World Sandbox 必须拥有正式、可持续、可恢复的世界会话生命周期。

建议状态：

```text
Created
  |
Provisioning
  |
Starting
  |
Spawning Players
  |
Warming Up
  |
Running
  |
Paused / Degraded
  |
Stopping
  |
Stopped
```

失败情况应进入 Failed 状态，并记录具体原因。

状态机以实际实现为准。

不得将真实启动过程压缩为没有意义的静态 Loading 动画。

---

## 7.2 Session Management

实现：

- Create Session。
- Validate Configuration。
- Start Session。
- Inspect Session。
- List Sessions。
- Pause Supported Workload。
- Resume Supported Workload。
- Stop Session。
- Restart Session。
- Reset Session。
- Delete Session。
- Reconnect Session。
- Resource Cleanup。

每个 Session 应具有：

- Session ID。
- Session Name。
- Map Definition。
- Scenario Definition。
- Runtime Configuration。
- Player Configuration。
- Seed。
- Runtime Instance References。
- Start Time。
- Uptime。
- Lifecycle State。
- Health。
- Resource Usage。
- Capabilities。
- Actual Player Counts。
- Error Information。

必要时复用当前会话管理接口。

不要为 Live World 创建一套与现有 Studio 连接管理完全独立的模型。

---

## 7.3 Runtime Provisioning

复用现有 Sandbox Orchestrator、Mesh 部署和测试环境编排能力。

Studio 应能够在授权隔离环境中：

1. 创建 Runtime 环境。
2. 初始化持久化存储。
3. 初始化地图和拓扑。
4. 启动 Coordinator。
5. 启动多个 Worker。
6. 等待节点 Ready。
7. 启动 Gateway，适用时。
8. 建立 Management API 连接。
9. 创建 Player。
10. 启动 Player 行为。
11. 建立世界观测订阅。
12. 自动进入 World Explorer。

如果系统依赖缺失，例如 etcd 不可用，应提供明确的诊断和安装指引。

不得假装启动成功。

不应要求用户针对普通预设逐个手动启动 Worker。

同时支持 Attach Existing World 模式。

已连接的外部世界必须明确区分：

- Studio-owned Sandbox Session。
- Externally Managed Runtime。

对于外部管理的 Runtime，不得默认执行停止、重置、进程控制或批量 Player 创建。

---

## 7.4 Continuous Execution

必须支持无预设 Benchmark 时长的持续世界运行。

用户打开世界后，可以长期探索。

以下行为不得导致 Runtime 自动停止：

- 浏览器刷新。
- 浏览器断线。
- 关闭 Studio 页面。
- 切换工作空间。
- 切换地图 LOD。
- 切换 Global View / Player AOI。
- 取消 Player 选择。
- 暂停 Event Timeline。
- 关闭 Profiler。

Session 应独立于浏览器连接存在。

仍然必须具备：

- 资源配额。
- 管理员停止能力。
- 明确的闲置回收策略。
- 可配置租约。
- 进程异常处理。
- 服务关闭时的资源清理策略。

不能以持续运行作为无限制占用资源的理由。

---

## 7.5 Pause Semantics

必须明确区分：

### Pause Bot Movement

停止或暂停自动 Player 行为驱动。

Runtime Tick 仍继续运行。

### Pause Observation

暂停 Studio 画面更新或事件显示。

Runtime 及 Player 继续运行。

### Pause Runtime

真正暂停 Runtime 模拟。

仅当 Runtime 存在正确、安全、可验证的暂停机制时提供。

对于持久化分布式世界，不得通过简单暂停某个 Worker 来伪造全局 Runtime Pause。

UI 中的 Pause 必须明确表达实际暂停对象。

---

# 8. Workstream C — Real Player Population and Behavior

## 8.1 Objective

在同一个真实游戏世界中创建大量具有 Player 语义的实体。

所有 Player 由真实 Runtime 创建、移动、更新和观察。

不是在 Studio 前端生成大量圆点。

不是使用普通静态 Entity 冒充完整 MMO Player。

---

## 8.2 Player Population Manager

实现统一 Player Population Manager。

支持：

- 批量创建真实 Player。
- 分批 Spawn。
- Spawn Progress。
- Spawn Distribution。
- Player Registration。
- Player Identity。
- Player Observer Registration。
- Active Player Tracking。
- Player Removal。
- Behavior Assignment。
- Population Diagnostics。
- 适用的动态扩缩容。

动态增加或减少 Player 时，必须通过正式 Runtime 接口执行。

不得直接写入内部存储或修改前端实体列表。

需要区分：

- Requested Players。
- Spawned Players。
- Active Players。
- Moving Players。
- Observer-enabled Players。
- Failed Players。
- Connected Sessions。

UI 中必须展示真实创建结果，而不是配置中期望的数量。

---

## 8.3 Player Identity

每个 Player 必须拥有稳定逻辑 Entity ID。

可选的显示名称：

```text
Player-000001
Player-000002
Player-000003
```

Identity 不得随以下变化而改变：

- Position。
- Cell。
- Chunk。
- Worker。
- Authority。
- Epoch。
- LOD。
- Browser Viewport。
- Studio Reconnection。

如果真实 Runtime 发生实体销毁、重新创建或 ID 生命周期变化，应明确展示，不得错误延续旧选择。

---

## 8.4 Behavior Driver

建立真实 Player 行为驱动机制。

优先复用现有 Bot、Load Generator、Scenario Framework 和 MMO 输入能力。

支持：

- Random Walk。
- Random Target。
- Direction Changes。
- Variable Speed。
- Idle / Resume。
- Region-to-region Travel。
- Hotspot Gathering。
- Hotspot Dispersal。
- Cross-cell Movement。

Player 的移动必须通过真实 Runtime Tick 或正式 Game API 执行。

不要让 Studio Server 直接修改权威实体坐标来伪造正常玩家移动。

行为驱动器应支持：

- Seed。
- 可重复配置。
- 有界并发。
- 批量调度。
- 资源预算。
- Cancellation。
- Pause / Resume。
- Graceful Shutdown。
- Error Tracking。

不要为每个 Player 默认创建无限生命周期的独立 Goroutine。

应根据真实性能数据选择合理的批量驱动方式。

---

## 8.5 Player Behavior Modes

至少明确支持以下负载模式。

### Server-driven Bot Players

由服务器侧行为驱动器控制真实 MMO Player。

用于验证：

- Runtime Simulation。
- 大规模移动实体。
- Authority Handoff。
- AOI Membership。
- 空间分布。
- Worker 负载。

不应将该模式的 Player 数量直接解释为真实网络在线人数。

### Protocol-connected Bot Clients

通过真实 Gateway 和游戏协议连接、发送输入并消费观察数据。

用于验证：

- Gateway Session。
- 实际网络输入。
- Player Observer。
- 实际同步数据。
- Reconnection。
- 端到端游戏协议开销。

应复用现有可用的 Bot Client 基础设施。

根据当前 Runtime 能力，提供可配置的协议 Bot 数量和资源上限。

如果不能实现完整协议客户端能力，必须明确限制，不得将 server-driven 模式冒充真实客户端连接。

### Human-controlled Player

允许在 Sandbox 中选中受支持的 Player，并通过现有 Player Control Mode 接管。

该能力应复用现有控制租约和输入隔离。

接管时自动 Bot 行为必须与人工输入协调，不能同时发送冲突命令。

退出人工控制后，根据配置恢复自动行为。

---

## 8.6 Random Walk World

必须实现真正适合大规模世界探索的随机游走场景。

要求：

- 多 Worker。
- 多 Cell。
- 大量真实 Player。
- 持续移动。
- 动态方向变化。
- 合理速度分布。
- 支持世界边界处理。
- 能够跨 Cell。
- 能够触发实际支持的 Authority Handoff。
- 不依赖浏览器动画帧驱动。
- 不因 Studio 视口变化停止运行。

随机游走应避免所有 Player 长期停留在初始 Cell。

提供能够形成持续跨区流动的移动参数。

随机行为可以具有真实随机性，但自动化测试必须使用可复现 Seed。

用于跨 Cell 回归测试时，还必须提供明确保证经过边界的受控路线。

不能依赖随机移动恰好在测试时间内触发迁移。

---

# 9. Workstream D — Live World Explorer

## 9.1 Objective

World Session 启动后，用户自动进入同一个真实实时世界地图。

World Explorer 应成为 Live World Sandbox 的核心交互空间。

不得为 Live Sandbox 创建一套独立地图渲染器。

复用现有：

- PixiJS Renderer。
- Camera Controller。
- Hierarchical Observation。
- Spatial Tiles。
- Detailed Viewport。
- Entity Selection。
- AOI Overlay。
- Keymap。

---

## 9.2 Global World Overview

默认提供 Fit World 视角。

缩远时展示：

- 完整地图 Bounds。
- Worker 分布。
- Cell 边界。
- Chunk 分布，适用时。
- 全世界 Player Density。
- Player Count。
- Active Player Count。
- Moving Player Count。
- 各 Cell 玩家数量。
- 各 Worker 权威 Player 数量。
- 实际数据覆盖。
- Runtime Health。
- 热点区域。

Player Density 必须来自服务端全世界空间聚合。

不能通过当前浏览器已加载 Player 数量推断全世界密度。

应优先使用现有 Hierarchical Spatial Aggregation。

不得为了显示百万 Player 分布而将百万详细实体全部传输至浏览器。

---

## 9.3 Player-specific Aggregation

在通用实体空间聚合基础上，支持 Player 相关统计。

明确区分：

- All Logical Entities。
- Player Entities。
- Active Players。
- Moving Players。
- Player Observers。
- Ghost Replicas。

提供实际支持的 Player 聚合指标：

- Players per Cell。
- Players per Worker。
- Players per Tile。
- Player Density。
- Active Movement Density。
- Observer Density。
- Authority Distribution。

Ghost 不得重复计入逻辑 Player 总数。

Spatial Cell 分布与 Authority Worker 分布必须独立统计。

在 Authority Handoff 中，应遵循现有分布式聚合一致性和 Coverage 语义。

---

## 9.4 Hierarchical Zoom Experience

用户在同一张地图上连续缩放。

远距离：

- 全世界 Player 密度。
- Worker 和 Cell 分布。
- 大区域聚合。
- 热点。

中距离：

- 区域 Tile。
- Chunk 聚合。
- Cell 玩家数量。
- 人群移动趋势，具有真实数据来源时。

近距离：

- 真实 Player 位置。
- Player 方向。
- 移动轨迹。
- Player ID。
- Authority Color。
- AOI。
- Ghost。
- 路径和目标。

选中单个 Player 时：

- 独立精确状态订阅。
- Player Inspector。
- Observer 数据。
- Authority。
- Epoch。
- Events。
- Trace。

LOD 切换应自然连续。

禁止：

- 地图闪烁。
- 旧视口覆盖新视口。
- 大范围加载时显示假空地图。
- 因为切换到聚合模式而丢失选中 Player。
- 因为缩放而暂停 Runtime。
- 在低 LOD 下伪造大量具体玩家位置。

如果聚合数据只提供计数，应使用热力图、Tile 或真实聚合表达，而不是随机生成 Player 圆点冒充实际位置。

---

## 9.5 Live Session Status

World Explorer 顶部或状态栏必须显示：

- Session Name。
- Scenario。
- Map。
- Session State。
- Runtime Mode。
- Uptime。
- Worker Count。
- Ready Worker Count。
- Cell Count。
- Actual Player Count。
- Moving Player Count。
- Active Observer Count。
- Actual Gateway Sessions。
- Runtime Tick。
- Current LOD。
- Observation Coverage。
- Data Freshness。

配置目标与运行实际值应明确区分。

例如：

```text
Players: 9,842 / 10,000
Moving: 9,810
Observers: 9,842
Workers: 8 / 8 Ready
Cells: 32
State: Running
Uptime: 00:24:18
```

以上仅为界面示例。

所有数值必须来自真实 Session 和 Runtime。

---

## 9.6 World Session Controls

在当前工作空间提供：

- Start。
- Stop。
- Restart。
- Reset。
- Pause Bot Movement。
- Resume Bot Movement。
- Pause Observation。
- Recording。
- Session Configuration。
- Return to Session Launcher。

危险操作必须经过确认。

用户不应为了停止当前场景而进入另一个工具页面。

支持在保留运行中 Session 的情况下进入其他工作空间，再返回同一个 Live World。

---

# 10. Workstream E — Arbitrary Player Selection and Continuous Tracking

## 10.1 Objective

用户能够在大规模世界中选中任意可授权观察的 Player，并持续跟踪他。

不能仅允许观察预设演示角色。

不能仅允许观察当前场景的第一个 Player。

不能要求用户在玩家迁移后重新选择。

---

## 10.2 Player Selection

支持：

- 地图点击选择。
- 按 Player ID 搜索。
- 按 Player Name 搜索。
- 按 Cell 过滤。
- 按 Authority Worker 过滤。
- 按 Player State 过滤。
- 从 Cell 聚合进入局部 Player 列表。
- 选择随机 Player。
- 选择靠近 Cell 边界的 Player。
- 选择当前正在迁移的 Player，数据可用时。

搜索和随机选择应使用真实 Runtime 或 Management API。

不需要先下载全世界 Player 列表。

在低 LOD 聚合模式下，允许先进入对应区域，或者通过 Player ID 直接定位。

---

## 10.3 Tracked Player Subscription

建立独立的 Tracked Entity Observation。

优先复用现有 Selected Entity Inspection 和精确实体查询机制。

跟踪订阅不得依赖：

- 当前详细视口是否包含 Player。
- 当前 Player 位于哪个 Worker。
- 当前 LOD。
- 当前地图图层。
- 当前 Browser Renderer 中是否存在 Sprite。

跟踪数据应包含真实可获取的：

- Entity ID。
- Position。
- Velocity。
- Movement State。
- Spatial Cell。
- Spatial Chunk。
- Authority Worker。
- Epoch。
- State Version。
- Observer Identity。
- Entity Lifecycle。
- Connection / Observation State。

需要有界的更新频率和资源预算。

不得通过扫描全部世界寻找被跟踪 Player。

---

## 10.4 Camera Follow

复用并完善现有 Camera Follow。

支持：

- Focus Selected Player。
- Follow Selected Player。
- Stop Following。
- Recenter。
- Smooth Camera Follow。
- Zoom While Following。
- Player-relative View。
- Temporary Camera Offset。
- Follow Resume。

建议：

- F：定位选中 Player。
- T：启用或取消跟随。
- Home：恢复全世界视角。
- Esc：取消当前操作或退出跟随模式，遵循现有交互上下文。

保持现有 Keymap 契约，具体键位以当前实际实现为准。

玩家移动时，摄像机应持续跟随。

用户缩放时不应自动丢失跟随目标。

允许用户主动停止跟随并恢复自由探索。

---

## 10.5 Player Inspector

选中 Player 后展示：

```text
Player #2048

State
  Moving

Position
  X: 1254.32
  Y: 981.55

Velocity
  X: 4.20
  Y: -1.50

Spatial Cell
  Cell-12

Authority Worker
  Worker-3

Authority Epoch
  7

Observer
  player-observer-2048

AOI Radius
  100

Visible Entities
  42

[Focus] [Follow] [Player AOI]
```

实际字段根据 Runtime 能力动态展示。

还应包含：

- Player Profile。
- Behavior Type。
- Behavior State。
- Movement Target。
- Observer Configuration。
- Effective AOI。
- Current Visible Entities。
- Ghost Relations。
- Recent Events。
- Recent Handoffs。
- Relevant Trace。

缺失数据必须显示 Unavailable 或对应原因。

禁止将示例值作为默认真实数据展示。

---

## 10.6 Player Lifecycle and Recovery

当跟踪对象发生：

- Cell Change。
- Worker Change。
- Authority Change。
- Epoch Change。
- Observer Resync。
- Worker Disconnect。
- Worker Recovery。
- Entity Temporarily Unavailable。
- Entity Despawn。

Studio 必须正确处理。

临时不可用时：

- 保留稳定 Player Identity。
- 明确标记最后已知位置。
- 显示 Stale 或 Reconnecting。
- 自动重新解析合法 Authority。
- 恢复精确观测。
- 恢复 Camera Follow，适用时。

不得将最后已知状态伪装为实时状态。

Player 已真实销毁时，应明确退出跟踪或提示实体不存在。

---

# 11. Workstream F — Actual Player AOI View

## 11.1 Objective

用户可以从 Global View 切换到选中 Player 的真实 AOI 视角。

这是本轮最重要的功能之一。

Player AOI 不是：

- 摄像机视口。
- 圆形地图裁剪。
- 前端距离过滤。
- Debug Observer。
- 管理员查询结果。
- 根据 AOI 半径估算的实体集合。

Player AOI 必须来自该 Player 在真实 Runtime 中实际使用的 Observer 或对应的真实观察协议。

---

## 11.2 Observation Modes

在 World Explorer 提供明确模式：

### Global View

显示当前管理员可授权观察的世界数据。

包括：

- 服务端聚合。
- 管理详细视口。
- 所有符合管理权限的实体。
- Cell。
- Worker。
- Authority。
- Ghost 等诊断信息。

### Player AOI

显示选中 Player 的实际 Observer 数据。

包括：

- Initial Snapshot。
- Actual Membership。
- Entity Enter。
- Entity Update。
- Entity Leave。
- Resync。
- Effective AOI Configuration。
- 实际可获得的同步数据。

地图中的动态游戏实体必须以该 Player 实际可见集合为准。

禁止通过 Global View 数据补齐玩家不可见实体。

### AOI Diagnostic Overlay

可提供独立管理员诊断模式，比较：

- 实际可见实体。
- AOI 几何范围。
- Hysteresis 范围。
- 不可见实体。
- Ghost。
- Visibility Filter。

该模式必须明确标记为管理员诊断视图。

不得与纯 Player AOI 混淆。

---

## 11.3 Actual Observer Integration

检查当前 MMO Player Observer 的实现。

建立不会改变真实玩家观察语义的观测机制。

需要特别关注：

- Observer Membership 是如何维护的。
- Enter / Leave 是否由状态化 Observer 产生。
- Pull 是否改变 Observer 内部状态。
- Resync 是否改变玩家正常观察流程。
- 多消费者是否会互相干扰。
- Authority Migration 是否迁移 Observer 状态。
- Gateway Session 是否拥有观察流。
- Player Observer 是否独立于 Player Entity 生命周期。

Studio 不能通过额外调用具有消费语义的 Observer.Pull 来意外推进真实玩家的观察游标，导致玩家客户端丢失 Delta。

优先考虑：

- 真实观察流镜像。
- 只读 Observer 状态检查。
- 有界观察事件分发。
- 适当的协议消费记录。
- 正式非破坏性 Management Subscription。

具体实现应依据当前 Runtime 和 Player Observer 的真实语义设计。

如果当前 Runtime 只有按需 Pull 而没有持续消费机制，则需要实现明确、可控的真实 Player Observer 处理流程。

不能为所有 Player 在后台伪造观察结果。

---

## 11.4 AOI View Semantics

切换至 Player AOI 时：

1. 确认选中 Player。
2. 解析实际 Observer Identity。
3. 建立真实观察订阅。
4. 获取可靠 Membership 基线。
5. 接收 Enter / Update / Leave。
6. 正确处理版本与顺序。
7. 正确处理 Gap。
8. 正确处理 Resync。
9. 渲染实际可见实体。
10. 根据配置持续跟随 Player。

如果观察流不完整：

- 明确标记不完整。
- 不使用管理数据进行静默补偿。
- 请求合法的重新同步。
- 显示 Resync 状态。
- 恢复后建立新的 Membership 基线。

必须区分：

- Player 当前 AOI Membership。
- Player 最近收到的观察消息。
- Studio 当前实际绘制的 Player AOI 实体。
- 被视口裁剪但仍在 AOI Membership 中的实体。

这些数量可能不同。

---

## 11.5 AOI Visualization

地图应能够显示：

- Selected Player。
- 实际 AOI Anchor。
- Effective AOI Region。
- Enter Boundary。
- Hysteresis / Leave Boundary。
- Actual Visible Entities。
- Newly Entered Entities。
- Recently Left Entities，作为明确历史标记。
- 实际可见实体的移动。
- Observation Freshness。

Enter 可使用短时视觉高亮。

Leave 可使用淡出或历史事件标记。

但 Leave 后实体不应继续被当作实际可见成员。

任何历史轨迹和视觉过渡必须与当前 Membership 区分。

---

## 11.6 AOI Diagnostics Panel

展示真实可获取的：

- Observer ID。
- Observer Type。
- Observer Source。
- AOI Shape。
- Radius。
- Hysteresis。
- Max Entities。
- Visibility Policy。
- Actual Membership Count。
- Enter Count。
- Leave Count。
- Update Count。
- Snapshot Count。
- Resync Count。
- Actual Observation Frequency。
- Actual Payload Bytes。
- Actual Network Bytes，能够独立测量时。
- Ghost Dependencies。

建议界面：

```text
Player AOI

Observer: player-observer-2048
Source: Actual MMO Player Observer

Visible Entities: 42
Enter/s: 8
Leave/s: 5
Updates/s: 126

Radius: 100
Hysteresis: 10
Revision: 18

Stream: Live
Coverage: Complete
```

对于不可获得的指标，应明确显示 Unavailable。

不要使用前端距离判断得到的数量冒充 Membership。

不要将序列化 Payload Bytes 自动解释为完整网络流量。

---

## 11.7 Existing Interactive AOI Integration

复用此前 Interactive AOI 专项的实际能力。

在 Sandbox 中，如果当前 Player Observer 和权限支持：

- 编辑 Radius。
- 编辑 Hysteresis。
- 编辑 Max Entities。
- 编辑其他正式支持的属性。
- 使用地图 Gizmo。
- Preview。
- Apply。
- Cancel。
- Reset Defaults。

调整后立即观察真实 Player Observer 的 Membership 变化。

必须通过正式 Runtime 配置入口。

不得直接修改 Player AOI View 的前端过滤半径来冒充配置生效。

如果真实 Player Observer 不支持某个属性，应明确显示 Capability 限制。

---

# 12. Workstream G — Continuous Cross-cell and Cross-worker Tracking

## 12.1 Objective

玩家随机移动过程中可能跨越 Cell 和 Worker。

Studio 必须能够持续观察同一个 Player。

玩家迁移不是一次新的 Player 选择。

---

## 12.2 Spatial Cell vs Authority

必须独立显示：

- Spatial Cell。
- Spatial Worker Assignment。
- Authority Worker。
- Authority Epoch。
- Current Handoff State。

不能通过玩家当前所在 Cell 推断其 Authority。

在 Sticky Authority 或其他特殊模式下，Spatial Cell 变化并不一定意味着 Authority 变化。

以真实 Runtime Authority 状态为准。

---

## 12.3 Migration Lifecycle

复用现有原生 Runtime Lifecycle Events。

在实际支持的权威迁移阶段中展示：

- Spatial Cell Changed。
- Handoff Started。
- Preparation。
- Target Ready。
- Authority Commit。
- Activation。
- Forwarding。
- Cleanup。
- Failure。
- Retry。
- Recovery。

以上为候选语义，必须使用真实状态机中实际存在的阶段和事件名称。

不得人为生成不存在的中间阶段。

---

## 12.4 Continuous Tracking During Migration

当 Player 从 Worker A 迁移至 Worker B 时：

1. 保留原始逻辑 Player Identity。
2. 保留 Studio Selection。
3. 保留 Camera Follow。
4. 更新 Spatial Cell。
5. 根据真实 Authority Commit 更新 Authority Worker。
6. 更新真实 Epoch。
7. 正确处理旧 Worker 观测。
8. 拒绝过期 Epoch 数据。
9. 重新解析 Player Observer。
10. 恢复真实 Player AOI 数据流。
11. 正确处理必要的 Resync。
12. 展示真实 Migration Events。
13. 关联 Trace。
14. 继续显示同一个 Player 的运动。

不能：

- 迁移后丢失 Player。
- 迁移后将同一 Player 显示两次。
- 迁移后要求重新选择。
- 迁移后继续使用旧 Authority 数据。
- 使用 Global View 补齐暂时缺失的 Player AOI 数据。
- 将必要的短时观测中断隐藏为无缝完成。

如存在真实不可用窗口，应显示其实际状态和持续时间。

---

## 12.5 Player Tracking Timeline

建立被跟踪 Player 的上下文事件时间线。

例如：

```text
12:30:14.120  Player moving
12:30:14.420  Spatial Cell A → Cell B
12:30:14.428  Authority Handoff started
12:30:14.441  Target ready
12:30:14.455  Authority committed
12:30:14.461  Worker 1 → Worker 2
12:30:14.461  Epoch 7 → 8
12:30:14.480  Observer resynchronized
12:30:14.512  Player AOI update received
```

以上仅为界面格式示例。

事件顺序、内容和时间必须由真实 Runtime 产生。

不能根据动画、预计延迟或固定迁移步骤填充时间线。

支持：

- EntityID Filter。
- ObserverID Filter。
- MigrationID。
- CommandID。
- TraceID。
- WorkerID。
- Epoch。
- Event Details。

---

## 12.6 Migration Visualization

在地图上展示：

- Cell Boundary。
- Source Worker。
- Target Worker。
- Selected Player。
- Player Movement Trail。
- Authority Change Marker。
- Actual Ghost Relations。
- Handoff State。

颜色可用于区分 Authority Worker。

但必须配合标签、线型或图例。

迁移过程中的实体位置和权威归属必须分别表达。

---

# 13. Workstream H — Studio UX and Unified Interaction

## 13.1 Objective

Live World Sandbox 应成为自然、统一、专业的 Studio 使用体验。

不应该让开发者感觉自己在多个互不相关的测试页面之间切换。

所有相关能力围绕当前 World Session 工作。

---

## 13.2 Suggested Workspace Layout

```text
+-----------------------------------------------------------------------+
| WorldFabric Studio | Session | Map | Scenario | Running | Controls    |
+-----------+-------------------------------------------+---------------+
| Sessions  | Global View / Player AOI                  | Player        |
|           | Search | Follow | Fit World | LOD         | Inspector     |
| Layers    +-------------------------------------------+               |
|           |                                           | Position      |
| Workers   |                                           | Velocity      |
| Cells     |                                           | Cell          |
| Density   |              Live World Map               | Authority     |
| Players   |                                           | Epoch         |
| AOI       |       Moving Players / Spatial Tiles      | Observer      |
| Ghosts    |                                           | AOI Config    |
| Routes    |                                Minimap    | Visible Set   |
+-----------+-------------------------------------------+---------------+
| Player Events | Authority Timeline | Trace | AOI Diagnostics         |
+-----------------------------------------------------------------------+
| Players | Movers | Observers | Workers | Cells | Tick | LOD | FPS   |
+-----------------------------------------------------------------------+
```

优先复用当前工作台布局和组件。

不得为了 Live World Sandbox 完全重写 Studio UI。

---

## 13.3 Input and Keymap Integration

所有新增操作接入已有 Action Registry 和 Keymap System。

新增合理 Action：

```text
session.create
session.start
session.stop
session.restart
session.pauseBots
session.resumeBots

world.fit
world.focusPlayer
world.followPlayer

player.selectRandom
player.search
player.inspect

observation.global
observation.playerAOI
observation.aoiDiagnostics

layer.playerDensity.toggle
layer.playerMovement.toggle

observer.edit
observer.apply
observer.cancel
```

以上为候选 Action ID，以当前命名规范为准。

必须支持：

- 工具栏操作。
- Context Menu。
- Command Palette。
- Keymap。
- Tooltip Shortcut Hints。
- Keyboard Context。
- Permission-aware Actions。
- Capability-aware Actions。

不得为本工作空间新建一套独立全局键盘监听体系。

---

## 13.4 Mouse and Keyboard Experience

复用现有专业地图操作习惯：

- 左键选择 Player。
- Shift + 左键扩展选择。
- 滚轮以鼠标为中心缩放。
- 中键拖动地图。
- Space + 拖动平移。
- WASD 或方向键移动摄像机。
- F 聚焦选中 Player。
- T 跟随 Player。
- Home 查看整个世界。
- G 跳转坐标。
- Esc 退出当前特殊模式。
- Ctrl / Cmd + K 打开 Command Palette。

提供 Global View 和 Player AOI 的明确工具栏入口。

允许用户为该视角切换设置快捷键。

任何可能修改真实 Runtime 状态的 Action 仍然需要原有授权、上下文隔离及必要确认。

用户仅进行地图探索时，不应意外发送真实玩家移动命令。

---

## 13.5 Unified Context

以下内容应围绕同一个 World Session 和当前 Player Selection 联动：

- World Explorer。
- Entity Inspector。
- Player Inspector。
- AOI Inspector。
- Event Timeline。
- Trace Explorer。
- Cluster Explorer。
- Profiler。
- Recording。
- Test Lab。
- Chaos Lab。

例如：

在地图选中 Player 后，可以直接打开其 Trace。

从 Player AOI 的 Enter / Leave 事件可以定位相关实体。

从 Authority Handoff 可以打开 Source Worker 和 Target Worker 的诊断信息。

从 Worker 指标可以返回对应 Cell 或 Player 分布。

不需要用户手动复制多个 ID。

切换工作空间后返回地图，应尽可能保留：

- Session。
- Camera。
- Zoom。
- Selected Player。
- Follow State。
- Layer Configuration。
- Observation Mode。

---

# 14. Integration with Existing Developer Tools

## 14.1 Scenario Framework

Live World Session 配置应能够转化为正式 Scenario Definition。

支持：

- Save Scenario。
- Load Scenario。
- Clone Scenario。
- Repeat with Same Seed。
- Export Configuration。
- Import Configuration。

保存的是可复现配置，不是前端模拟画面。

Scenario Framework 应复用 Live World 的 Runtime Provisioning 和 Player Behavior Driver。

避免同时维护两个相互冲突的 Player 创建及移动系统。

---

## 14.2 Test Lab

支持围绕当前 World Session 执行受支持的观察性断言。

例如：

- 实际 Player Count 等于已成功创建数量。
- Player 正在移动。
- Player 已跨越 Cell。
- Player Entity ID 保持不变。
- Authority Handoff 正确完成。
- Epoch 合法更新。
- AOI Membership 发生真实变化。
- 不存在重复逻辑实体。
- 聚合计数符合实际数据语义。

可能修改世界状态的回归测试应在独立隔离 Session 中执行，或经过明确授权。

不得让普通断言自动重置当前正在探索的世界。

---

## 14.3 Load Lab

Load Lab 和 Live World Sandbox 不应互相割裂。

Live World Sandbox 是持续交互世界。

Load Lab 是可控制负载、测量和报告的实验工具。

应共享：

- Map Configuration。
- Runtime Provisioning。
- Player Population。
- Behavior Driver。
- Observer Configuration。
- Metrics Collection。
- Resource Limits。

支持在适用的 Live World Session 中开始一段性能测量。

但不要将所有 Live Session 强行限制为有限时长 Benchmark。

---

## 14.4 Chaos Lab

允许在当前 Studio-owned Sandbox Session 中执行受支持的故障实验。

例如：

- 停止一个 Worker。
- 重启 Worker。
- 观察 Player Authority Recovery。
- 观察 Player AOI 恢复。
- 观察 Camera Follow 恢复。

必须复用现有 Sandbox 安全机制。

仅允许操作属于当前隔离 Session 的资源。

不能借此控制任意外部 Worker。

---

## 14.5 Recording and Replay

支持录制当前 Live World Session 的适用数据：

- Session Metadata。
- Map Definition。
- Scenario Configuration。
- Selected Player。
- Player Observation。
- Actual Player AOI。
- Authority Events。
- Spatial Aggregation。
- Detailed Entity Deltas。
- Camera Path，适用时。
- Trace References。

历史回放必须明确标记为 Replay。

不能将 Replay 数据当作正在运行的真实世界。

不要求为了本功能重新建设完整分布式确定性重放。

---

## 14.6 wfctl CLI

提供不依赖浏览器的 Session 操作能力。

建议：

```bash
wfctl sessions create
wfctl sessions list
wfctl sessions inspect
wfctl sessions start
wfctl sessions stop

wfctl maps list
wfctl scenarios list

wfctl players list
wfctl players inspect

wfctl observers inspect
wfctl observers watch
```

具体命令结构遵循当前 CLI 契约。

应支持：

- JSON。
- 配置导入。
- 稳定退出码。
- Timeout。
- Cancellation。
- Session Identity。
- Authentication。
- Authorization。

Studio 和 CLI 应复用同一 Session 服务及 Runtime 接口。

---

# 15. Performance and Scalability

## 15.1 Core Performance Principle

本轮的目标是能够自由探索大规模持续移动世界，而不是单纯追求最高静态实体数量。

必须明确区分：

1. 世界普通 Entity 容量。
2. 世界 MMO Player 容量。
3. 活跃移动 Player 容量。
4. 活跃 Player Observer 容量。
5. 实际 Gateway Session 容量。
6. 全局聚合观察容量。
7. 详细视口观察容量。
8. 单个 Player AOI 容量。
9. Studio 浏览器渲染容量。

此前验证的千万静态 Entity 聚合不能直接证明千万 Player 的持续 MMO 模拟能力。

---

## 15.2 Required Test Scales

建立分级真实测试。

| Test | Workers | Players | Purpose |
|---|---:|---:|---|
| Functional | 2 | 100 | 完整交互功能 |
| Small Live World | 2–4 | 1,000 | 持续移动与日常调试 |
| Large Live World | 4–8 | 10,000 | 大规模移动及世界探索 |
| High Density | Configurable | Configurable | 真实 AOI 压力 |
| High Resource | 8–16 | 100,000 | 可选高资源实验 |
| Extreme Scale | Configurable | 1,000,000 | 可选专项实验 |

前三个规模属于主要实施及验收目标。

特别是 10,000 Player 场景，必须实际创建真实 MMO Player 并驱动移动，不能使用普通静态 Entity 替代。

必须同时提供：

- 全部或大量 Player 启用真实 Observer 的测试。
- 可控高密度 AOI 测试。
- 被选中 Player 的真实 AOI 持续消费和观察测试。
- 适用的协议 Bot 测试。

如果 10,000 个完整活跃 Observer 的实际承载能力受到当前硬件限制，应独立记录对应容量、配置、瓶颈和测试证据。

不得将减少 Observer 数量后的结果描述为全员 AOI 负载通过。

---

## 15.3 Recommended Reference Scenario

建立一个标准、可重复的展示场景：

```yaml
name: living-mmo-world
map:
  width: 10000
  height: 10000

runtime:
  mode: persistent-mesh
  workers: 8
  cells: 32

players:
  count: 10000
  activeMovers: 10000
  behavior: random-walk
  speedMin: 2
  speedMax: 8

observer:
  enabled: true
  radius: 100
  hysteresis: 10

session:
  continuous: true
  seed: 42
```

以上为期望场景配置示例，不是现有协议定义。

根据真实 Runtime、拓扑及现有 Scenario Schema 设计正式格式。

如果参考硬件无法安全承载，应提供较小的默认运行预设，同时保留完整标准场景及验收要求。

不能为了获得通过状态而偷偷将 Player 数量、移动数量或 Observer 数量降低。

---

## 15.4 World Observation Performance

复用现有 Hierarchical Observation 和 LOD。

全局地图不得下载所有详细 Player。

视口详细实体上限应遵守现有正式规格。

此前的 10,000 详细实体规格必须保持无新增回归。

不要求为了本轮产品整合直接提高到 25,000 或 50,000。

重点验证：

- 持续动态 Player Density。
- 多 Worker 聚合更新。
- 快速缩放。
- 快速平移。
- 低 LOD 与详细视口切换。
- Tracked Player 独立订阅。
- Player AOI 订阅切换。
- 持续跨 Worker 跟踪。

---

## 15.5 Runtime Metrics

记录：

- Actual Player Count。
- Active Movers。
- Active Observers。
- Actual Sessions。
- Tick Rate。
- Tick Duration。
- Tick Lag。
- Entity Update Cost。
- AOI Processing Cost。
- Membership Size。
- Enter / Leave Rate。
- Ghost Count。
- Handoff Attempts。
- Handoff Success。
- Handoff Failure。
- RPC Throughput。
- Replication Bytes。
- CPU。
- Memory。
- Goroutine。
- Persistence Latency。

所有指标应具有真实来源和明确语义。

---

## 15.6 Studio Performance

记录：

- Aggregate Query Latency。
- Tile Update Cost。
- Detailed Viewport Latency。
- Player Tracking Latency。
- Player AOI Update Latency。
- Follow Camera Latency。
- Browser Memory。
- Render Submission Time。
- GPU 指标，实际可测量时。
- Frame Callback Rate。
- 实际渲染帧性能，能够准确测量时。
- Network Throughput。
- Subscription Churn。
- Reconnection Time。

不得将浏览器帧回调速率直接解释为真实显示帧率。

---

## 15.7 Observation Overhead

执行对照实验：

1. Runtime + Player Behavior，无 Studio。
2. Runtime + Global Overview。
3. Runtime + Detailed Viewport。
4. Runtime + Tracked Player。
5. Runtime + Player AOI。
6. Runtime + Recording。
7. Runtime + Multiple Studio Consumers。

测量 Studio 对真实游戏模拟造成的开销。

特别关注：

- AOI 镜像是否增加重复计算。
- Player Tracking 是否产生高频全世界扫描。
- Global Overview 是否随 Player 数量线性增加传输。
- 快速切换 Player 是否残留旧订阅。
- 大量 Player Observer 是否引入无界资源。

基于真实测试建立性能预算。

不得为了提高性能而牺牲 AOI 和 Authority 正确性。

---

# 16. Security and Resource Lifecycle

复用现有 Sandbox、Development、Production 权限体系。

必须保证：

- Live World 创建仅在授权环境执行。
- 批量 Player 创建受资源预算约束。
- Worker 数量受资源预算约束。
- Player Behavior Driver 可取消。
- Session Stop 能停止相关任务。
- Session Reset 不泄漏旧世界。
- 场景启动失败能够清理已创建资源。
- 浏览器断线不会创建无限残留订阅。
- 多用户连接不会重复启动同一 Session。
- Session 操作具备必要的幂等性。
- Session 所有权明确。
- 不同 Session 数据完全隔离。
- 外部 Runtime 不会被误认为 Studio-owned Sandbox。
- Player AOI 数据遵守访问权限。
- Global Management 数据不会泄漏至普通玩家观察流。

禁止：

- 任意 Shell。
- 任意 PID 控制。
- 无限制创建 Worker。
- 无限制创建 Player。
- 无限制创建 Observer。
- 任意远程进程控制。
- 直接暴露 Docker Socket。
- 直接修改持久化数据绕过 Runtime。

所有新增管理操作必须通过正式授权入口。

---

# 17. Mandatory End-to-End User Experience

这是整个 Goal 最重要的验收流程。

必须使用真实浏览器、真实 Studio Server、真实多 Worker Runtime 和真实持久化环境完成。

不能使用 Mock 替代。

## Step 1 — Open Studio

启动 Studio。

打开 Live World Sandbox。

不需要用户预先启动专用 MMO 演示程序。

## Step 2 — Select Map

选择 Open World 或其他正式支持的地图。

显示实际地图尺寸和拓扑配置。

## Step 3 — Select Scenario

选择：

Multi-worker Random Walk。

配置：

- 多 Worker。
- 多 Cell。
- 大量 Player。
- 持续随机移动。
- Player AOI。

## Step 4 — Launch

点击 Launch World。

Studio 自动建立真实 Runtime。

显示：

- Worker 启动进度。
- Runtime Readiness。
- Player Spawn Progress。
- 实际创建结果。
- Session Health。

## Step 5 — Enter World

启动完成后自动进入实时地图。

地图显示：

- 真实 World Bounds。
- Cell。
- Worker。
- Player Density。
- Actual Player Count。
- Moving Player Count。
- Session State。

## Step 6 — Continuous Movement

等待多个观测更新周期。

验证大量真实 Player 持续移动。

验证移动发生在真实 Runtime 中，而不是前端动画。

## Step 7 — Explore World

按 Home 查看全世界。

使用滚轮放大。

验证：

- Global Aggregates。
- Regional Tiles。
- Detailed Entities。
- 正确 LOD 切换。
- 不重复创建逻辑实体。

## Step 8 — Select Any Player

在局部地图中选择一个非预设 Player。

确认 Inspector 显示真实：

- ID。
- Position。
- Spatial Cell。
- Authority Worker。
- Epoch。

## Step 9 — Follow Player

按 T 或点击 Follow。

持续观察 Player 移动。

摄像机自动跟随。

用户可以继续缩放。

## Step 10 — Switch to Player AOI

点击 Player AOI。

验证：

- 实际 Player Observer。
- 真实 Membership。
- 真实 Enter。
- 真实 Leave。
- 真实 Update。

使用独立 Runtime 证据验证 Studio 显示的数据与该 Player 的实际观察数据一致。

确认没有将管理员视口数据混入 Player AOI。

## Step 11 — Observe AOI Changes

Player 继续移动。

其他 Player 进入和离开他的实际 AOI。

Studio 实时更新 Membership。

事件时间线记录真实 Enter / Leave。

## Step 12 — Cross Cell

让被跟踪 Player 沿真实运动跨越 Cell。

自动化测试应使用可重复的边界穿越配置。

验证：

- Player ID 不变。
- Spatial Cell 更新。
- Selection 不丢失。
- Camera Follow 不丢失。
- Player AOI 正确处理跨区变化。

## Step 13 — Cross Worker

在真实支持 Authority Migration 的持久化 Mesh 环境中，让该 Player 跨越不同 Worker 的空间区域。

验证：

- Authority Handoff 实际发生。
- Authority Worker 正确更新。
- Epoch 正确变化。
- 原生事件存在。
- Player 没有被重复显示。
- Camera Follow 自动延续。
- Player AOI 正确重连或重新同步。
- 不需要重新选择 Player。

## Step 14 — Inspect Migration

打开 Player Event Timeline。

查看真实 MigrationID、Authority Events 和 Trace。

验证事件关联正确。

## Step 15 — Edit AOI

在支持的 Sandbox 环境中调整该 Player AOI。

验证：

- Preview 不修改 Runtime。
- Apply 通过正式接口。
- Effective Configuration 更新。
- 实际 Membership 变化。
- Enter / Leave 正确产生。

## Step 16 — Continue Exploring

退出 Player AOI。

返回 Global View。

恢复 Fit World。

选择另一个 Player。

验证无需重新启动世界。

## Step 17 — Workspace Switching

进入 Profiler 或 Trace Explorer。

返回 Live World。

验证：

- 世界仍在运行。
- 当前 Session 保持。
- Camera 和 Selection 恢复符合设计。
- 不存在重复 Session。

## Step 18 — Browser Reconnection

刷新浏览器或模拟浏览器断线。

重新连接同一个 Session。

验证：

- Runtime 未被意外停止。
- Player 持续移动。
- Session ID 保持一致。
- 观测正确恢复。
- 跟踪状态按照明确策略恢复。

## Step 19 — Pause and Resume

执行 Pause Bot Movement。

验证自动移动暂停，而实际 Runtime 状态与 UI 语义一致。

恢复 Bot Movement。

验证 Player 继续移动。

## Step 20 — Stop Session

停止世界会话。

验证：

- Behavior Driver 停止。
- Runtime 资源正确清理。
- Worker 停止，适用时。
- 订阅清理。
- Observer 清理。
- 临时存储清理策略正确。
- 无残留后台任务。
- 不影响其他 Session 或外部 Runtime。

以上流程必须形成一个完整的真实产品闭环。

不能将多个单独测试通过拼接成虚假的端到端完成结论。

---

# 18. Mandatory Automated Test Strategy

## 18.1 Session Tests

覆盖：

- Session Creation。
- Configuration Validation。
- Runtime Provisioning。
- Startup Failure。
- Partial Startup Cleanup。
- Continuous Execution。
- Pause / Resume。
- Stop。
- Reset。
- Reconnection。
- Session Isolation。
- External Runtime Attachment。

## 18.2 Player Tests

覆盖：

- Real Player Creation。
- Stable Identity。
- Batch Spawn。
- Actual Player Count。
- Continuous Movement。
- Random Seed。
- Boundary Handling。
- Cross-cell Movement。
- Behavior Cancellation。
- Population Cleanup。

## 18.3 Player AOI Tests

覆盖：

- Actual Observer Resolution。
- Initial Membership。
- Enter。
- Leave。
- Update。
- Hysteresis。
- Visibility Policy。
- Max Entities。
- Stream Mirroring。
- Non-destructive Observation。
- Gap Detection。
- Resync。
- Reconnection。
- Global Data Isolation。
- Concurrent Observer Consumers。

必须验证 Studio 观察不会消耗或破坏原始 Player 的游戏观察流。

## 18.4 Player Tracking Tests

覆盖：

- Select Arbitrary Player。
- Search。
- Focus。
- Follow。
- LOD Switching。
- Viewport Exit。
- Cell Change。
- Worker Change。
- Epoch Change。
- Temporary Unavailability。
- Recovery。
- Entity Despawn。

## 18.5 Distributed Tests

使用真实多进程及适用持久化环境验证：

- Multiple Workers。
- Player Movement。
- Authority Handoff。
- Observer Continuity。
- Actual Player AOI。
- Ghost Exclusion。
- Stable Logical Identity。
- Epoch Fencing。
- Recovery。
- Aggregation Reconciliation。

## 18.6 Browser E2E

使用 Playwright 或当前仓库已有浏览器测试设施。

覆盖第 17 节完整操作流程。

需要真实点击、缩放、键盘控制、Player 选择、Follow 和 AOI 切换。

不得仅调用后端测试接口来声称 Studio UI 已经可用。

## 18.7 Performance Tests

覆盖：

- 100 Player。
- 1,000 Player。
- 10,000 Player。
- 真实持续移动。
- 不同 Observer 负载。
- 高密度区域。
- 多 Worker。
- Global LOD。
- Detailed Viewport。
- 连续 Player Follow。
- Player AOI。
- 频繁切换观察目标。

可选高资源实验单独执行。

## 18.8 Long-running Stability

必须执行真实持续运行实验。

建议：

- 至少 30 分钟完整交互式世界运行。
- 至少 60 分钟多 Worker 持久化稳定性专项，环境允许时。

记录：

- Player Count。
- Active Movers。
- Tick。
- Memory。
- Goroutine。
- Observer Count。
- WebSocket Count。
- Tile Cache。
- Event Buffers。
- Runtime Resource Usage。
- Browser Memory。
- Resource Cleanup。

重复进行：

- Player Selection。
- Follow。
- AOI Switching。
- Zoom。
- Pan。
- Workspace Switching。
- Browser Reconnect。
- Session Reset。

验证无持续资源增长、无泄漏和无残留任务。

无法执行规定时长时，应明确记录未验证范围及原因。

---

# 19. Implementation Dependency Graph

建议实施顺序：

```text
Stage 0
Capability Audit
Existing Architecture Review
Baseline Performance
        |
        v
Stage 1
Persistent World Session
Map Registry
Scenario Registry
Session Lifecycle
        |
        v
Stage 2
Real Player Population
Continuous Behavior Driver
Multi-worker Provisioning
        |
        v
Stage 3
Integrated Live World Explorer
Player-specific Aggregation
Session Status
Continuous LOD
        |
        v
Stage 4
Arbitrary Player Selection
Independent Tracking Subscription
Camera Follow
        |
        v
Stage 5
Actual Player AOI
Non-destructive Observer Integration
AOI Membership and Events
        |
        v
Stage 6
Cross-cell / Cross-worker Continuity
Authority Migration Tracking
Observer Resync
        |
        v
Stage 7
Unified UX
Keymap Integration
CLI / Scenario / Test / Recording
        |
        v
Stage 8
Distributed Validation
Performance
Security
Long-running Stability
        |
        v
Stage 9
Complete Product E2E
Final Acceptance
```

实际任务依赖图根据当前仓库能力审计调整。

允许独立工作并行实施。

但必须优先形成一个可运行的真实垂直切片：

```text
Launch Real Multi-worker World
        |
Create Real Players
        |
Continuous Movement
        |
Live Map
        |
Select Player
        |
Follow Player
        |
Actual Player AOI
        |
Cross-worker Handoff
```

不要先创建大量工作空间、配置项和页面，再尝试连接真实 Runtime。

---

# 20. Explicit Non-goals

为避免范围无意义扩大，本轮不要求：

- 重新实现整个 WorldFabric Runtime。
- 更换现有前端技术栈。
- 重新建设 Management API。
- 重写已有空间索引。
- 重写现有 Hierarchical LOD。
- 重写已有 AOI 系统。
- 重写已有 Camera 和 Keymap。
- 建设新的独立 Benchmark 平台。
- 开发完整 MMORPG 战斗系统。
- 开发完整 SLG 游戏。
- 开发复杂地形编辑器。
- 开发 3D 地图引擎。
- 开发商业游戏美术资源。
- 开发完整分布式确定性重放。
- 无条件提升正式详细视口实体上限。
- 无条件证明百万真实在线玩家。

如发现本轮目标依赖必要的 Runtime 扩展，应进行最小化、正式化、可验证的实现。

本轮最重要的是已有能力的产品整合和真实体验。

---

# 21. Engineering Execution Rules

必须遵守：

1. 先检查当前仓库。
2. 优先复用现有模块。
3. 保护已有用户修改。
4. 不进行无关重构。
5. 不破坏现有 API 契约。
6. 不削弱此前验收标准。
7. 不删除测试以获得通过。
8. 不伪造 Player。
9. 不伪造 Player Movement。
10. 不伪造世界运行状态。
11. 不伪造 Player Count。
12. 不伪造 AOI Membership。
13. 不伪造 Enter / Leave。
14. 不伪造 Authority Handoff。
15. 不伪造 Epoch。
16. 不伪造 Gateway Session。
17. 不将普通 Entity 冒充完整 MMO Player。
18. 不将 Debug Observer 冒充真实 Player Observer。
19. 不将摄像机范围冒充玩家 AOI。
20. 不使用全局管理数据补齐 Player AOI。
21. 不将短时 Benchmark 冒充持续 Live World。
22. 不将前端地图动画冒充 Runtime Simulation。
23. 不将当前加载实体数冒充全世界人数。
24. 不将单进程场景冒充真实多 Worker。
25. 不让观测阻塞 Runtime。
26. 不引入无界资源。
27. 不绕过 Authority 和 Fencing。
28. 不绕过现有安全体系。
29. 不操作真实生产资源。
30. 不擅自 Git Push 或发布版本。

每一阶段必须实际编写代码、运行测试、修复问题并更新证据。

不要只交付设计文档。

---

# 22. Persistent Documentation and Acceptance Matrix

建立本专项独立文档。

建议：

```text
docs/studio/goals/
└── live-world-sandbox.md

docs/studio/live-world-sandbox/
├── architecture.md
├── capability-audit.md
├── implementation-plan.md
├── implementation-status.md
├── world-session.md
├── map-and-scenario-presets.md
├── player-behavior.md
├── player-tracking.md
├── player-aoi.md
├── migration-continuity.md
├── interaction-guide.md
├── performance-budget.md
├── acceptance-matrix.md
├── verification-evidence.md
└── final-delivery-report.md
```

优先复用当前 Studio 文档组织方式。

不要重复创建相互冲突的文档。

更新：

- README.md。
- README.zh-CN.md。
- Studio User Guide。
- Management API 文档。
- Scenario Framework 文档。
- wfctl 文档。
- 适用 AGENTS.md。

---

## 22.1 Acceptance Matrix

为强制需求建立稳定 Requirement ID。

建议分类：

```text
LIVE-SESSION-001
LIVE-MAP-001
LIVE-SCENARIO-001
LIVE-PLAYER-001
LIVE-BEHAVIOR-001
LIVE-LOD-001
LIVE-TRACK-001
LIVE-CAMERA-001
LIVE-AOI-001
LIVE-HANDOFF-001
LIVE-UX-001
LIVE-SEC-001
LIVE-PERF-001
LIVE-E2E-001
```

矩阵至少包含：

| Field | Description |
|---|---|
| Requirement ID | 稳定需求标识 |
| Requirement | 实际需求 |
| Priority | 优先级 |
| Dependencies | 前置依赖 |
| Implementation | 对应源码 |
| Verification | 测试方法 |
| Command | 可复现命令 |
| Evidence | 真实证据 |
| Runtime Mode | 适用范围 |
| Limitations | 已知限制 |
| Status | 完成状态 |

状态：

- Pending。
- In Progress。
- Implemented。
- Verified。
- Partial。
- Blocked。
- Failed。

复用当前 studio_acceptance 等验收机制。

不得破坏此前 Completion Goal 和 Interactive World Observation Goal 的验收记录。

---

# 23. Definition of Done

## 23.1 World Session

- [ ] Studio 内创建 World Session。
- [ ] Map Preset。
- [ ] Scenario Preset。
- [ ] 自定义地图参数。
- [ ] 配置 Worker 数量。
- [ ] 配置 Player 数量。
- [ ] 配置 Player AOI。
- [ ] 一键启动真实多 Worker。
- [ ] 真实启动进度。
- [ ] 实际 Player Spawn 进度。
- [ ] 持续世界运行。
- [ ] Session 状态。
- [ ] Pause / Resume 语义正确。
- [ ] Stop / Reset / Restart。
- [ ] 浏览器断线后世界继续运行。
- [ ] 资源完整清理。

## 23.2 Live Player World

- [ ] 真实 MMO Player 创建。
- [ ] 稳定 Player ID。
- [ ] 大量 Player 持续随机游走。
- [ ] 真实跨 Cell 移动。
- [ ] 真实跨 Worker Authority Handoff。
- [ ] Actual Player Count。
- [ ] Moving Player Count。
- [ ] 实际 Observer Count。
- [ ] 真实 Session Count。
- [ ] Player 与普通 Entity 统计分离。
- [ ] Player 负载模式明确区分。

## 23.3 Live World Explorer

- [ ] 同一张持续运行地图。
- [ ] 全局真实 Player Density。
- [ ] 各 Cell Player 分布。
- [ ] Worker 分布。
- [ ] Hierarchical LOD。
- [ ] 连续缩放。
- [ ] 详细 Player 实时移动。
- [ ] 世界运行状态。
- [ ] 真实聚合数据。
- [ ] 无重复逻辑 Player。

## 23.4 Player Tracking

- [ ] 任意 Player 选择。
- [ ] Player 搜索。
- [ ] 随机 Player 选择。
- [ ] Focus。
- [ ] Camera Follow。
- [ ] 独立跟踪订阅。
- [ ] LOD 切换不丢失选择。
- [ ] Spatial Cell 更新。
- [ ] Authority Worker 更新。
- [ ] Epoch 更新。
- [ ] 跨 Worker 持续跟踪。
- [ ] 临时不可用及恢复处理。

## 23.5 Actual Player AOI

- [ ] Global View。
- [ ] Player AOI View。
- [ ] 真实 Player Observer。
- [ ] Actual Membership。
- [ ] Enter。
- [ ] Leave。
- [ ] Update。
- [ ] Resync。
- [ ] AOI Region。
- [ ] Hysteresis。
- [ ] 非破坏性观察。
- [ ] 不污染真实玩家观察流。
- [ ] 不混入 Global Management 数据。
- [ ] 跨 Cell 持续观察。
- [ ] 跨 Worker 持续观察。
- [ ] 现有交互式 AOI 配置集成。

## 23.6 Unified Studio UX

- [ ] 默认 Live World 入口。
- [ ] 易用 Launcher。
- [ ] 统一 World Explorer。
- [ ] Session Controls。
- [ ] Player Inspector。
- [ ] AOI Inspector。
- [ ] Contextual Event Timeline。
- [ ] Trace 联动。
- [ ] Profiler 联动。
- [ ] Keymap 集成。
- [ ] Command Palette 集成。
- [ ] 工作空间切换保持 Session。
- [ ] 真实状态、错误和权限提示。

## 23.7 Engineering Acceptance

- [ ] 100 Player 真实验收。
- [ ] 1,000 Player 持续世界验收。
- [ ] 10,000 Player 大规模移动验收。
- [ ] 实际 Player Observer 负载验收。
- [ ] 真实多 Worker 集成测试。
- [ ] 跨 Worker Player Tracking。
- [ ] 实际 Player AOI 正确性验收。
- [ ] 真实浏览器完整 E2E。
- [ ] 性能对照。
- [ ] 长时间稳定性。
- [ ] 安全负向测试。
- [ ] 完整资源清理。
- [ ] 原有引擎无新增回归。
- [ ] 原有 Studio 无新增回归。
- [ ] 可复现运行命令。
- [ ] 完整用户文档。
- [ ] 需求验收矩阵。
- [ ] 真实验证证据。

上述主要目标不得通过降低 Player 语义、关闭 AOI 后仍宣称全员 AOI 验收、使用静态实体、减少真实负载或替换真实多 Worker 环境获得通过。

---

# 24. Build and Run Experience

提供准确、简单的使用方式。

目标：

```bash
make studio
```

打开 Studio 后：

```text
Create Live World
  → Choose Map
  → Choose Scenario
  → Configure Workers
  → Configure Players
  → Launch
```

如果多 Worker 持久化环境需要额外依赖，应在 Studio 中进行合理预检查，并通过文档提供明确安装方式。

不能将普通用户体验设计为必须先手动运行复杂分布式命令。

同时提供 CLI 和专项验收命令。

建议：

```bash
make studio-live-world-test
make studio-live-world-e2e
make studio-live-world-mesh-test
make studio-live-world-benchmark
```

以上为候选命令。

以当前仓库实际构建规范为准。

只创建具备真实实现且经过验证的命令。

---

# 25. Final Verification

运行现有仓库适用的完整验证命令，包括：

```bash
make verify
make studio-test
make studio-e2e
go test -race -short ./...
go vet ./...
```

补充新增：

- Live World Session Tests。
- Player Population Tests。
- Player Behavior Tests。
- Actual Player AOI Tests。
- Player Tracking Tests。
- Distributed Migration Tests。
- Browser E2E。
- Performance Tests。
- Security Tests。
- Long-running Stability Tests。

必须实际启动 Studio。

必须实际打开浏览器。

必须实际加载一个多 Worker、多 Player 持续移动世界。

必须实际选择 Player。

必须实际跟随 Player。

必须实际切换至 Player AOI。

必须实际观察 Enter / Leave。

必须实际跨越 Cell 和 Worker。

必须实际验证 Authority 和 Epoch 变化。

不得仅根据已有模块存在就判断本轮产品体验已经实现。

最终进行：

- Architecture Review。
- Runtime Correctness Review。
- Player Semantics Review。
- Observer Semantics Review。
- Distributed Consistency Review。
- Session Lifecycle Review。
- Interaction Review。
- Performance Review。
- Security Review。
- Resource Cleanup Review。

发现问题必须修复并重新验证。

---

# 26. Final Delivery Report

生成正式最终报告。

必须包含：

## Executive Summary

实际完成状态和产品范围。

## Live World Session Architecture

会话管理、地图、场景、Runtime 编排和生命周期。

## Player Population Architecture

Player 创建、行为驱动、Observer、协议 Bot 及真实玩家语义。

## Live World Explorer

聚合观测、详细视口、地图操作和运行状态。

## Player Tracking

稳定身份、独立订阅、Camera Follow、跨 Cell 和跨 Worker 连续性。

## Actual Player AOI

数据来源、Observer 语义、Membership、Enter / Leave、非破坏性观察和权限隔离。

## Authority Migration

真实权威切换、Epoch、迁移事件及观察恢复。

## User Experience

完整用户操作流程。

提供真实运行截图和浏览器 E2E 证据。

截图必须来自实际 Runtime。

## Capacity Report

明确报告：

- 实际世界尺寸。
- 实际 Worker 数量。
- 实际 Cell 数量。
- 实际 MMO Player 数量。
- 实际持续移动 Player 数量。
- 实际活跃 Observer 数量。
- 实际 Gateway Session 数量。
- 实际全局聚合规模。
- 实际详细视口规模。
- 实际运行时长。

区分：

- 配置上限。
- 实测规模。
- 理论设计能力。
- 可选未验证规模。

## Performance Report

真实 Tick、AOI、Handoff、CPU、Memory、Network、Studio Rendering 和观察开销。

## Test Evidence

实际执行命令、测试环境、Git Revision、退出状态、结果和证据位置。

## Run Instructions

从启动 Studio 到加载、探索、跟随 Player 的完整实际使用说明。

## Known Limitations

明确记录尚未支持的运行模式、规模及其他限制。

## Acceptance Matrix

所有强制需求的真实完成状态。

---

# 27. Continuous Execution and Blocker Policy

持续执行：

1. 检查当前实现。
2. 建立验收矩阵。
3. 建立任务依赖。
4. 建立性能基线。
5. 实现最小真实垂直切片。
6. 执行真实测试。
7. 实际启动 Studio。
8. 检查实际产品体验。
9. 修复问题。
10. 扩展场景规模。
11. 执行分布式验证。
12. 执行性能和安全验证。
13. 更新验收矩阵。
14. 更新 implementation-status.md。
15. 继续下一个未完成任务。

不要在完成以下任意单项后宣布整个 Goal 完成：

- World Session API。
- Player Population。
- Random Walk。
- 世界地图。
- Camera Follow。
- Player AOI。
- 权威迁移。
- 大规模 Benchmark。

本轮 Goal 必须以完整用户体验为验收单位。

遇到真实阻塞：

- 记录具体问题。
- 记录错误证据。
- 记录复现命令。
- 记录已尝试方案。
- 记录受影响需求。
- 记录解除阻塞条件。
- 标记 Partial 或 Blocked。
- 继续其他未阻塞任务。

不得通过删除需求、降低测试规模而不披露、使用 Mock 或修改完成定义绕过阻塞。

---

# 28. Final Product Experience

最终用户体验必须是：

开发者打开 WorldFabric Studio。

选择一张面积为 10,000 × 10,000 世界单位的地图。

选择 Multi-worker Random Walk 场景。

配置多个 Worker、多个 Cell、大量 MMO Player、真实 Player AOI 和随机移动参数。

点击 Launch World。

Studio 自动启动真实分布式 Runtime，创建真实 Player，并开始持续运行。

开发者首先看到整个世界。

世界中存在大量持续移动的玩家。

缩远时，通过真实服务端空间聚合观察全世界 Player 密度、各 Cell 人数和 Worker 分布。

放大后，看到真实 Player 的位置、方向和运动。

开发者可以点击任意一个 Player。

例如 Player #2048。

按 F 定位。

按 T 跟随。

摄像机持续跟随该 Player。

开发者切换到 Player AOI。

此时地图展示该 Player 实际接收到或通过真实 Observer 获得的可见实体。

周围其他 Player 进入视野时，显示真实 Enter。

离开视野时，显示真实 Leave。

Player 持续移动并跨越 Cell。

Studio 正确显示其 Spatial Cell 变化。

当发生真实权威迁移时，Studio 展示 Authority Worker 和 Epoch 的变化。

在整个过程中：

- Player ID 不变。
- 选择不丢失。
- 摄像机不需要重新跟随。
- Player AOI 正确延续或重新同步。
- 原生事件可追踪。
- Trace 可检查。
- 世界始终持续运行。

开发者可以随时退出 Player AOI。

恢复全世界视角。

观察其他区域。

选择另一个 Player。

打开 Profiler。

检查 Worker。

编辑受支持的 AOI 参数。

开始录制。

执行受支持的隔离故障实验。

然后继续探索同一个世界。

这不是一次性 Demo。

这不是预制动画。

这不是彼此独立的功能页面。

这是一个真正由 WorldFabric 驱动的、持续运行的、可自由探索的分布式多人游戏世界。

---

# 29. Start Execution

现在开始执行。

首先读取当前仓库、现有实现、此前 Goal 和验收证据。

保存本完整实施契约并建立持久化 Goal。

重新审计现有能力，识别已经实现的基础设施及真正缺失的产品整合部分。

优先复用现有 Scenario Framework、Sandbox Orchestrator、Load Generator、Management Interface、Hierarchical Observation、Interactive AOI、Camera Follow 和 Keymap。

首先实现可持续运行的真实多 Worker World Session。

随后实现真实 MMO Player 创建、持续随机移动、统一 Live World Explorer、任意玩家选择、独立跟踪、实际 Player AOI 以及跨 Worker 权威迁移连续观察。

完成所有端到端体验、真实分布式测试、性能、安全、资源生命周期、文档及验收矩阵。

不要只交付计划。

不要只增加页面。

不要重复建设现有引擎能力。

不要在部分模块完成后提前结束 Goal。

始终以开发者能否在 Studio 中自然地进入、探索、跟随、理解和验证一个真实运行的分布式多人游戏世界，作为最终产品判断标准。

**Make the World Alive.**

**Make the World Explorable.**

**Make Every Player Observable.**

**Make the Authority Visible.**

**Make Observation Configurable.**

**Make the Engine Explainable.**

**Make the Engine Verifiable.**

最终交付：

**WorldFabric Studio — A Live, Explorable and Observable Distributed Game World Workspace.** 过程中向我汇报百分比进度
