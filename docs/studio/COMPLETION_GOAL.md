# WorldFabric Studio — Full Developer Platform Completion Goal

## 0. Goal Activation

本任务是一个持续性的、以最终工程验收为完成条件的 Goal，而不是一次性的代码生成任务、咨询任务或架构设计任务。

请将本 Prompt 的完整内容保存至：

docs/studio/COMPLETION_GOAL.md

不得在保存过程中省略需求、架构原则、实施顺序、验收条件或产品定义。

如果当前 Codex 支持 Goal 创建能力，则建立并激活以下持久化目标：

`/goal 完整实现 docs/studio/COMPLETION_GOAL.md 定义的 WorldFabric Studio Developer Platform，遵守全部架构原则、工程范围、任务依赖和安全约束，持续完成尚未实现的功能、真实 Runtime 集成、自动化测试、安全验证、性能实验及文档建设。以 acceptance-matrix.md 中完整的 Requirement → Implementation → Verification → Evidence 追踪矩阵作为唯一完成依据。所有强制需求均须具备真实实现和可复现验收证据，现有引擎功能不得回归。不得因 MVP 可用、部分阶段完成、上下文压缩或预算限制而宣称 Goal Completed。对于真实阻塞，记录证据和解除条件，继续推进其他未阻塞任务。`

如果当前 Agent 无法直接创建持久化 Goal，则完成契约文件保存，按照本契约开始实施，并明确提供上述 Goal 激活命令。

完整契约以 COMPLETION_GOAL.md 为准，不能仅依赖压缩后的 Goal 描述。

---

# 1. Role and Mission

你是一名资深游戏引擎架构师、分布式系统工程师、可观测性工程师、开发者工具产品设计师、全栈工程师、测试基础设施工程师和安全工程师。

你的任务是在当前 WorldFabric 仓库已经实现的 WorldFabric Studio 基础上，完成全部剩余工程建设，将其从当前 MVP 演进为完整、可验证、可持续维护、可扩展的官方开发者平台。

项目：

WorldFabric

https://github.com/YSU007/WorldFabric

子项目：

**WorldFabric Studio — Visual Development, Debugging & Operations Workspace for Distributed Game Worlds.**

WorldFabric Studio 是 WorldFabric 官方可视化工作台，为分布式游戏世界提供实时观察、实体检查、架构可视化、交互式实验、性能分析、自动化测试及运行管理能力。

Studio 基于引擎标准化的观测与管理接口构建，不参与核心游戏模拟，不绑定特定游戏玩法，并支持从本地开发到分布式生产环境的持续演进。

**我们要做的不是一个能够调试引擎的 Demo，而是一个本身具备演示能力的引擎开发工具。**

Studio 必须成为 WorldFabric 长期维护的开发者基础设施，而不是一次性的技术展示程序。

本轮任务不是再完成一个 MVP，而是完成整个 Developer Platform 的工程闭环。

---

# 2. Product Vision

## 2.1 产品定位

WorldFabric Studio 同时承担以下职责：

- WorldFabric 项目展示窗口。
- 游戏世界可视化开发工具。
- 分布式引擎调试工具。
- 实体与空间结构检查工具。
- 引擎架构教学工具。
- 分布式系统行为诊断工具。
- 自动化场景实验与回归测试工具。
- 性能分析与容量评估工具。
- 故障注入与恢复验证工具。
- 游戏世界运行管理控制台。
- 第三方开发工具及 AI Agent 的标准化接入基础设施。

Playground 只是 Studio 的一个工作空间，不是整个产品的定位。

Studio 不是普通 Dashboard，也不是游戏编辑器的简单复制品。

它应该成为一个能够观察、解释、实验、验证和管理分布式游戏世界的专业工程工作台。

## 2.2 核心产品理念

Make the World Visible.

让世界、实体、空间分区和运行节点可见。

Make the Authority Visible.

让实体所有权、权威迁移、Epoch、Ghost 和一致性机制可见。

Make the Failure Visible.

让故障、接管、恢复、持久化和系统退化行为可见。

Make the Engine Explainable.

让开发者能够解释为什么发生某个状态变化，以及变化经过哪些分布式操作。

Make the Engine Verifiable.

让引擎设计契约能够通过真实场景、自动化断言和可重复实验得到验证。

Make the Engine Operable.

让开发者和运维人员能够在明确权限及安全边界下管理真实运行中的世界。

## 2.3 最终必须回答的八个问题

| 能力 | Studio 必须能够解决的问题 |
|---|---|
| Observe | 世界现在是什么状态？ |
| Inspect | 某个实体由谁管理，当前拥有哪些状态？ |
| Explain | 为什么发生了这个变化？ |
| Trace | 这个操作经过了哪些节点及分布式事务？ |
| Experiment | 改变运行条件后会发生什么？ |
| Verify | 引擎行为是否符合设计契约？ |
| Replay | 能否复现、重放并定位这个问题？ |
| Operate | 能否安全地管理运行中的世界？ |

以上八个问题必须拥有真实、可验证的工程解决方案，而不是仅有 UI 页面或概念设计。

---

# 3. Final Product Ecosystem

最终 WorldFabric 不应只有 Runtime，而应该形成完整的开发者生态。

```text
WorldFabric
│
├── Runtime
│   └── Distributed World Simulation
│
├── Management Interface
│   └── Standard Engine Access Contract
│
├── Observability
│   ├── Snapshot
│   ├── Delta
│   ├── Native Events
│   ├── Metrics
│   ├── Traces
│   └── Command Receipts
│
├── Studio
│   ├── World Explorer
│   ├── Entity Inspector
│   ├── Cluster Explorer
│   ├── Event Timeline
│   ├── Trace Explorer
│   ├── Profiler
│   ├── Playground
│   ├── Test Lab
│   ├── Chaos Lab
│   ├── Load Lab
│   ├── Recording & Replay
│   └── World Administration
│
├── wfctl
│   └── Official CLI
│
├── Scenario Framework
│   ├── Scenario Definitions
│   ├── Scenario Runner
│   ├── Assertions
│   ├── Test Suites
│   └── CI Integration
│
├── Chaos Engineering
│   └── Controlled Failure Experiments
│
├── Benchmark Suite
│   └── Performance & Capacity Verification
│
└── Extension Ecosystem
    ├── Custom Profiles
    ├── External Developer Tools
    └── AI Agent Integration
```

其中 Management Interface、Scenario Framework、Observability 和 Benchmark Suite 必须具备脱离 Studio Web 独立存在的价值。

Studio 是 WorldFabric Developer Platform 的重要消费者和统一可视化入口，而不是所有开发者能力的唯一实现位置。

未来 CLI、CI、第三方工具、自动化测试系统和 AI Agent 都应该能够通过标准化接口复用这些能力。

---

# 4. Repository Discovery and Current Baseline

在实施任何代码之前，首先重新审计当前工作区。

必须阅读：

- AGENTS.md 及所有适用子目录规范。
- README.md。
- README.zh-CN.md。
- 当前 Git 状态和已有未提交修改。
- 原始 Studio Master Prompt，如仓库中存在。
- docs/studio/。
- docs/management-api/。
- implementation-status.md。
- 已有架构设计和 ADR。
- Management API 源码。
- Studio Server 源码。
- Studio Web 源码。
- Local Adapter 和 Mesh Adapter。
- Engine、Runtime、Profiles、Protocol。
- Worker、Gateway、Coordinator、Router。
- Authority、Epoch、Fencing、Handoff。
- AOI、Ghost、Observer。
- Scheduler、Persistent Timer、Command Receipt。
- etcd 持久化与故障恢复。
- Metrics、Logging、OpenTelemetry。
- 当前 Scenario Runner。
- 当前 Recording / Replay。
- 当前 Benchmark。
- 当前测试和 CI。
- Makefile 和部署配置。

## 4.1 上一次仓库审查得到的参考基线

以下是此前公开仓库审查得到的状态，仅用于提供初始方向。

不得将此列表视为当前工作区的绝对事实，必须结合实际源码及测试重新验证。

已实现或已有可用基础：

- Management API v1。
- 独立 Studio Server。
- Studio Web。
- Local Adapter。
- Mesh Adapter。
- Capability Discovery。
- World Explorer。
- Entity Inspector。
- Cell、Chunk 和 Worker 可视化。
- Authority Visualization。
- AOI 和 Ghost 可视化。
- MMO Playground。
- SLG Playground。
- Sticky Authority 场景。
- Scenario Runner 基础能力。
- Snapshot / Delta。
- 断线重新同步。
- 多 Worker 观测。
- 基础 Cluster Explorer。
- 基础 Profiler。
- Event Timeline。
- 场景自动断言。
- 基础 Test Lab。
- 无浏览器场景验证。
- JSON 测试结果。
- Observation Replay。
- 真实持久化 Worker 集成测试。

此前发现的主要缺口：

- Event Timeline 主要依赖 Snapshot 差异推导。
- 缺少完整原生 Runtime Lifecycle Events。
- 缺少完整 Trace & Causality Explorer。
- Cluster Explorer 和 Profiler 尚不完整。
- 缺少完整 Chaos Lab。
- 缺少独立 Load Lab。
- 缺少 Studio 自身大规模性能验收。
- Scenario Framework 扩展性不足。
- Observation Replay 仍有待完善。
- Deterministic Simulation Replay 尚未完成。
- 缺少正式 wfctl CLI。
- 缺少生产级 Management Control API。
- 缺少远程连接、认证、RBAC 和审计。
- 缺少多实例、多集群管理。
- 缺少完整生产管理工作空间。
- 缺少完整需求验收矩阵。

## 4.2 Capability Audit

将原始 Master Prompt、本文以及当前实现进行逐项对照。

每项能力必须归类为：

- Implemented and Verified。
- Implemented but Unverified。
- Partially Implemented。
- Missing。
- Unsupported in Current Runtime Mode。
- Blocked by Environment。
- Blocked by Runtime Limitation。

必须区分：

- 有代码。
- 有接口。
- 有 UI。
- 有单元测试。
- 有真实 Runtime 集成测试。
- 有浏览器端到端测试。
- 有性能或安全验收证据。

这些不是相同的完成状态。

已正确实现并验证通过的功能不得重复开发。

不得进行与剩余目标无关的大规模重构。

---

# 5. Mandatory Architecture Principles

以下原则属于强制工程约束，任何阶段都不能违反。

## 5.1 Runtime as Source of Truth

WorldFabric Runtime 是唯一权威事实来源。

Studio 不得自行实现真实世界中的：

- Entity Authority。
- Spatial Ownership。
- Authority Migration。
- Ghost Replication。
- AOI。
- Fog of War。
- 游戏状态结算。
- 路径规划。
- Persistent Timer。
- Command Deduplication。
- 故障恢复。
- 分布式一致性。

前端可以执行视觉插值、动画、显示聚合和渲染优化，但不能将计算结果作为引擎权威状态。

## 5.2 Runtime Independence

Runtime 不得依赖：

- Studio Server。
- Studio Web。
- 前端框架。
- 浏览器协议。
- Scenario Runner。
- UI 专用模型。
- Studio 专用业务逻辑。

保持单向依赖。

## 5.3 Management Interface Independence

Management Interface 必须能够脱离 Studio 独立使用。

```text
Studio Web
    |
Studio Server
    |
Management Interface
    |
WorldFabric Runtime
```

同时支持：

```text
Studio Server ----+
wfctl CLI --------+
CI / Test Runner -+--> Management Interface --> Runtime
External Tools ---+
AI Agents --------+
```

Management Interface 是正式的引擎访问契约，不是 Demo Adapter，也不是 Studio 专属 API。

## 5.4 Observation and Control Separation

严格区分：

- Game API：游戏输入、玩家命令及玩家视角观察。
- Management API：引擎检查、诊断、事件和授权控制。
- Studio API：工具连接、聚合、场景编排、实验及测试管理。

不得混淆玩家权限与管理员权限。

## 5.5 Observability as a First-Class Capability

可观测性必须是引擎正式能力，而不是为满足某个前端页面临时添加的调试补丁。

统一：

- Snapshot。
- Delta。
- Native Event。
- Derived Observation。
- Metrics。
- Trace。
- Command Receipt。

统一身份、版本、时间、来源和关联语义。

## 5.6 Real Engine Integration

禁止使用前端模拟数据冒充真实引擎能力。

禁止使用假事件、假性能指标、假拓扑和预录制数据冒充实时运行。

Mock 和 Fixture 仅允许用于明确隔离的单元测试、UI 测试及开发环境。

真实集成验收不得被 Mock 替代。

## 5.7 Capability-driven UI

不同 Runtime、Profile、部署方式和权限范围可能提供不同能力。

Studio 必须基于 Capability Discovery 动态适配。

不支持的能力必须明确显示原因，不得伪装成已支持。

## 5.8 Incremental and Verifiable Delivery

优先完成端到端真实功能闭环。

避免：

- 无意义的微服务拆分。
- 无界缓存。
- 无界 Goroutine。
- 无界事件历史。
- 过度复杂的抽象。
- 仅为未来需求创建大量空模块。
- 未经验证的性能优化。
- 为测试通过而削弱正确性。

逻辑边界优先于物理服务拆分。

---

# 6. Target Architecture

```text
+---------------------------------------------------+
|                 Studio Web                        |
|                                                   |
| World Explorer     Entity Inspector               |
| Cluster Explorer   Profiler                       |
| Event Timeline     Trace Explorer                 |
| Playground         Test Lab                       |
| Chaos Lab          Load Lab                       |
| Replay             Administration                 |
+---------------------------------------------------+
                         |
                 HTTP / WebSocket
                         |
+---------------------------------------------------+
|                 Studio Server                     |
|                                                   |
| Connection Manager     Stream Aggregator          |
| Capability Discovery   Telemetry Collector        |
| Scenario Runner        Test Orchestrator          |
| Chaos Orchestrator     Benchmark Orchestrator     |
| Recording / Replay     Access Control             |
+---------------------------------------------------+
                         |
           Versioned Management Interface
                         |
+---------------------------------------------------+
|              Management Interface                 |
|                                                   |
| Inspection            Diagnostics                 |
| Native Events         Trace Query                 |
| Observation           Control                     |
| Capability Discovery  Command Receipts           |
+---------------------------------------------------+
                         |
+---------------------------------------------------+
|              WorldFabric Runtime                  |
|                                                   |
| World / Space / Cell / Chunk / Entity             |
| AOI / Ghost / Authority / Timer                   |
| Worker / Gateway / Coordinator / Mesh             |
| Persistence / Recovery / Fencing                  |
| MMO Profile / SLG Profile / Custom Profiles       |
+---------------------------------------------------+
```

其他消费者，包括 CLI、CI、自动化测试、第三方工具和 AI Agent，通过正式接口访问相同的引擎能力。

Studio Server 负责工具服务及数据聚合，不拥有游戏世界权威状态。

---

# 7. Workstream 01 — Native Runtime Lifecycle Events

这是当前剩余工作中优先级最高的基础设施。

Native Runtime Event Stream 不是 Event Timeline 的局部 UI 增强，而是整个 Developer Platform 的基础。

Trace、Chaos Lab、Test Lab、Replay、故障诊断和自动化验证都依赖它。

## 7.1 当前问题

通过相邻 Snapshot 差异，可以判断某些状态发生变化。

例如：

```text
Snapshot A: Authority = Worker A, Epoch = 7
Snapshot B: Authority = Worker B, Epoch = 8
```

但是无法可靠获得两次采样之间的真实操作过程：

```text
Prepare
Ready
Commit
Activate
Cleanup
```

因此，不能仅依赖 Snapshot Diff 来解释引擎内部行为。

必须建立原生生命周期事件机制。

## 7.2 事件覆盖范围

依据实际源码和状态机实现，覆盖：

- World Lifecycle。
- Entity Lifecycle。
- Entity State Changes。
- Spatial Migration。
- Authority Handoff。
- Authority Commit。
- Authority Activation。
- Authority Rejection。
- Ghost Lifecycle。
- Observer Lifecycle。
- AOI Enter / Leave。
- Timer Scheduled。
- Timer Cancelled。
- Timer Fired。
- Command Accepted。
- Command Committed。
- Command Replayed。
- Command Rejected。
- Worker Lifecycle。
- Worker Failure。
- Worker Recovery。
- Standby Takeover。
- Persistence Recovery。

对于 Authority Handoff，应覆盖实际存在的各个生命周期阶段、失败、取消、重试及恢复路径。

不得仅根据目标架构文档虚构 Runtime 中不存在的阶段。

## 7.3 Unified Event Envelope

建立统一、版本化的事件信封。

建议包含：

- SchemaVersion。
- EventID。
- EventType。
- EventOrigin。
- WorldID。
- InstanceID。
- SourceID。
- SourceSequence。
- SourceGeneration。
- Timestamp。
- LogicalTick。
- EntityID。
- CellID。
- WorkerID。
- Epoch。
- StateVersion。
- CommandID。
- MigrationID。
- CorrelationID。
- TraceID。
- SpanID。
- Payload。

根据事件类型定义必需和可选字段。

不得为了追求统一而强制所有事件携带无意义字段。

明确区分：

- Native Runtime Event。
- Sample-derived Observation Event。
- Persistent Business Event。
- Diagnostic Event。
- Audit Event。

## 7.4 Event Semantics

实现：

- 事件版本管理。
- 按来源排序。
- 来源重启识别。
- 有界缓冲。
- 背压。
- 慢消费者处理。
- 过滤订阅。
- 重复事件处理。
- Gap Detection。
- 断线重连。
- Resume。
- Resync。
- 可观测事件丢失计数。
- Snapshot / Delta 一致性恢复。

不得假设分布式系统具有天然全局事件顺序。

明确区分发生时间、采集时间和客户端接收时间。

必须说明哪些事件支持恢复，哪些属于尽力而为的诊断事件。

事件采集不得阻塞模拟主循环。

## 7.5 Studio Event Timeline

完善：

- 实时原生事件展示。
- 事件来源类型。
- Entity / Worker / Cell / World 过滤。
- MigrationID 关联。
- CommandID 关联。
- TraceID 关联。
- 原始 Payload。
- 事件严重程度。
- 失败原因。
- Gap / Resync 标记。
- 事件时间与接收时间。
- 暂停自动滚动。
- 实体、节点和 Trace 联动。
- 事件导出。

能够完整观察实际发生的权威迁移过程。

## 7.6 Acceptance Criteria

使用真实多 Worker Runtime 验证：

- 原生事件确实由 Runtime 产生。
- 迁移阶段事件与实际状态机一致。
- 成功、失败、重试和恢复路径均可观察。
- 事件关联标识能够串联同一次操作。
- 慢消费者不会阻塞模拟线程。
- 丢失事件时不会静默产生错误状态。
- 重连能够正确恢复观测。
- Studio 不会把推导事件标记为原生事件。

---

# 8. Workstream 02 — Trace & Causality Explorer

## 8.1 Objective

从“观察发生了什么”升级为“解释为什么发生”。

开发者应该能够从一条游戏命令追踪其完整的分布式执行路径。

例如：

```text
Client Command
    |
Gateway Receive
    |
Authority Resolution
    |
Worker Validation
    |
Cross-worker RPC
    |
Handoff Preparation
    |
Persistence Transaction
    |
Authority Commit
    |
Target Activation
    |
Command Receipt
    |
Observation Publication
```

以上仅为因果链示意，实际展示必须以真实 Runtime 执行路径为准。

## 8.2 Implementation

优先复用已有 OpenTelemetry 基础设施。

建立：

- Trace Context Propagation。
- Cross-worker Context Propagation。
- CommandID 与 TraceID 关联。
- MigrationID 与 TraceID 关联。
- EntityID 与相关 Span 关联。
- EventID 与 Span 关联。
- Persistence Transaction 追踪。
- Gateway / Worker / Mesh RPC 追踪。
- 错误和超时记录。

不要重新建设一套与现有 OpenTelemetry 相互冲突的追踪系统。

提供受限的 Trace 存储或标准外部 Trace Backend 接入。

明确保留策略、采样率和资源限制。

## 8.3 Studio Trace Explorer

实现：

- Trace Search。
- CommandID Search。
- CorrelationID Search。
- Entity-related Trace Search。
- Span Waterfall。
- Span Details。
- Parent / Child Relationships。
- Span Links。
- Error Highlighting。
- Critical Path Analysis。
- Worker Distribution。
- RPC Duration。
- Persistence Duration。
- Trace 与 Event Timeline 联动。
- Trace 与 Entity Inspector 联动。

明确展示：

- Missing Span。
- Partial Trace。
- Sampling。
- Clock Skew。
- Incomplete Causality。
- Trace Retention Expiry。

不得伪造缺失调用链。

## 8.4 Acceptance Criteria

执行真实跨 Worker 操作后，可以通过 CommandID 或 MigrationID 查找真实 Trace。

能够定位：

- 请求经过的节点。
- 实际执行阶段。
- 持久化操作。
- 各阶段耗时。
- 真实失败原因。
- 与原生事件之间的关联。

---

# 9. Workstream 03 — Complete Cluster Explorer and Profiler

## 9.1 Cluster Explorer

完善真实分布式拓扑。

根据当前部署能力展示：

- Worker。
- Gateway。
- Coordinator。
- Router。
- Storage Cluster。
- Standby Worker。
- Cell Ownership。
- Authority Distribution。
- 网络连接关系。
- 节点健康。
- Readiness。
- 实例版本。
- 连接状态。
- 节点恢复状态。

拓扑来源必须是真实运行状态、明确配置或可验证的观测数据。

区分实际发现的关系与静态配置关系。

不得随机生成连接线或虚构节点。

支持节点选择与 World Explorer、Entity Inspector、Metrics、Events、Trace 联动。

## 9.2 Profiler

完善：

- Tick Rate。
- Tick Duration。
- Tick Lag。
- Entity Count。
- Ghost Count。
- Observer Count。
- Pending Timer Count。
- Cross-worker RPC。
- Replication Bytes。
- Handoff Attempts。
- Handoff Success / Failure。
- Gateway Sessions。
- Storage Latency。
- CPU。
- Memory。
- Goroutine。
- GC。
- Network Throughput。

只展示实际能够获得的指标。

必须明确：

- Counter。
- Gauge。
- Histogram。
- 单位。
- 采样时间。
- 数据来源。
- 数据新鲜度。
- 缺失状态。
- 聚合方式。

禁止将迁移尝试次数解释为迁移成功次数。

禁止将不存在的指标显示为零。

## 9.3 Visualization

实现：

- Worker 指标对比。
- 时间窗口选择。
- 历史曲线。
- Cell Density Heatmap。
- Authority Distribution Heatmap。
- Ghost Replication Hotspots。
- Timer Backlog。
- RPC Hotspots。
- Tick Lag Hotspots。
- 指标与事件的时间关联。
- 异常诊断入口。

Studio 浏览器 FPS、渲染耗时和内存必须与 Runtime 性能指标明确区分。

---

# 10. Workstream 04 — Extensible Scenario and Test Framework

## 10.1 Objective

将当前硬编码预设场景发展为正式、可扩展、可版本化的场景实验及测试框架。

不要让 Scenario Runner 仅仅服务于 Studio Playground。

相同场景必须能够由以下消费者执行：

- Studio。
- CLI。
- CI。
- Go Integration Tests。
- 自动化回归系统。
- 第三方开发工具。
- 未来的 AI Agent。

## 10.2 Scenario Model

场景定义应支持：

- SchemaVersion。
- ScenarioID。
- Name。
- Description。
- Tags。
- Runtime Mode。
- Profile。
- Required Capabilities。
- Required Resources。
- Seed。
- Initial State。
- Configuration。
- Setup。
- Steps。
- Commands。
- Await Conditions。
- Assertions。
- Timeouts。
- Cancellation。
- Cleanup。
- Result Artifacts。

优先复用现有 Go 场景实现和测试能力。

在必要时引入版本化的声明式场景格式。

不得为了提供通用性而实现不受控制的任意脚本执行系统。

## 10.3 Scenario Execution

支持：

- 场景注册。
- 自定义场景。
- 场景发现。
- 能力检查。
- 参数配置。
- 世界初始化。
- 实体创建。
- 真实游戏命令。
- 条件等待。
- 状态断言。
- 事件断言。
- 指标断言。
- 超时。
- 取消。
- 资源限制。
- 生命周期管理。
- 清理。
- 随机种子。
- 重复运行。
- 测试套件。
- 失败诊断。

## 10.4 Test Lab

实现完整工作空间：

- Scenario Registry。
- Test Suites。
- Test Execution。
- 实时进度。
- 步骤结果。
- Assertion Results。
- Pass / Fail / Blocked。
- 执行历史。
- 失败详情。
- 关联实体。
- 关联事件。
- 关联 Trace。
- 指标快照。
- JSON 报告。
- 适合 CI 的测试结果格式。

## 10.5 Required Regression Scenarios

覆盖：

- MMO Seamless World。
- SLG Living Strategy World。
- AOI。
- Ghost Replication。
- Sticky Authority。
- Spatial Ownership vs Authority。
- Authority Handoff。
- Cross-worker Migration。
- Command Deduplication。
- Persistent Timer。
- Persistence Recovery。
- Worker Restart。
- Standby Takeover。
- Stale Authority Fencing。
- Observer Resync。
- Management API Reconnection。
- Performance Regression。

每个场景必须根据实际运行模式声明适用范围。

不得将单进程 Sticky Authority 的支持范围错误扩展为所有分布式部署模式。

## 10.6 Acceptance Criteria

同一个场景可以在 Studio、CLI 和 CI 中通过同一套执行器运行。

不需要浏览器即可完成全部场景断言。

测试结果来源于真实 Runtime。

---

# 11. Workstream 05 — Chaos Lab

## 11.1 Objective

将已有底层真实故障测试产品化。

Chaos Lab 不应仅仅让拓扑图中的 Worker 变红，而是要证明 WorldFabric 的权威保护、持久化和恢复机制在真实故障下是否正确。

## 11.2 Sandbox Orchestrator

建立受限、可审计的隔离环境编排器。

支持：

- 创建实验环境。
- 启动受管理的 Worker。
- 停止指定实验 Worker。
- 重启指定实验 Worker。
- 启动受管理的 Standby。
- 执行适用的网络故障实验。
- 查询实验进程状态。
- 取消实验。
- 实验超时。
- 自动资源清理。

只允许操作由当前 Sandbox Orchestrator 创建和登记的实验资源。

禁止：

- 任意 Shell。
- 任意命令执行。
- 任意 PID 操作。
- 任意远程主机控制。
- 浏览器访问 Docker Socket。
- 修改真实生产环境。
- 未经授权的网络故障注入。

## 11.3 Chaos Experiments

实现真实实验：

1. Worker Crash。
2. Worker Restart。
3. Worker Recovery。
4. Standby Authority Takeover。
5. Migration Interrupted by Failure。
6. Timer Recovery。
7. Command Retry During Failure。
8. Stale Authority Write Rejection。
9. Storage Unavailability 下的受支持行为。
10. 适用的网络延迟、网络中断和恢复。

不得假设 Runtime 已经具备所有故障模式支持。

如果 Master Prompt 定义的能力需要补充 Runtime 实现，则进行必要且最小化的核心工程扩展。

## 11.4 Recovery Verification

验证：

- EntityID 保持一致。
- 已提交状态不丢失。
- Authority Epoch 符合设计。
- 新权威合法接管。
- 旧权威写入被拒绝。
- 持久化 Timer 正确恢复。
- Command Receipt 正确恢复。
- 不发生重复业务结算。
- 观测数据能够重新同步。
- 节点健康状态准确。
- 集群部分不可用时不会误报全部健康。

明确区分：

- Worker Restart。
- Worker Recovery。
- Authority Takeover。
- Gateway Session Recovery。
- Client Reconnect。

不得将 Worker 恢复错误宣传为 Gateway 会话无缝接管。

## 11.5 Chaos Lab UI

实现：

- 实验配置。
- 风险说明。
- 隔离环境状态。
- 实验拓扑。
- 故障执行。
- 故障时间线。
- 检测耗时。
- 恢复耗时。
- 不可用时间。
- Authority 变化。
- Epoch 变化。
- Timer 变化。
- Trace。
- Event Timeline。
- Assertion Results。
- 实验报告。

## 11.6 Acceptance Criteria

必须实际启动真实多进程 Runtime 和持久化环境。

停止真实 Worker，验证真实恢复结果。

禁止通过前端动画、假进程状态或 Mock 来通过故障实验验收。

---

# 12. Workstream 06 — Load Lab and Performance Engineering

## 12.1 Objective

建立独立于核心引擎 Benchmark 的 Studio 性能验证体系。

不能只证明 WorldFabric 可以处理大量实体，还必须证明 Studio 能够有效观察大规模世界，并且不会对 Runtime 造成不可接受的性能影响。

核心问题：

**开启 Studio 之后，WorldFabric 自身会损失多少性能？**

## 12.2 Load Lab

优先复用仓库已有 Benchmark、Bot 和负载生成器。

支持配置：

- 世界实体数量。
- 活跃移动实体数量。
- Observer 数量。
- Worker 数量。
- Cell 分布。
- 热点分布。
- 输入频率。
- AOI 大小。
- 视口范围。
- 观察更新频率。
- 测试持续时间。
- 随机种子。
- 资源上限。

支持：

- 启动。
- 停止。
- 取消。
- 实时观察。
- 运行结果。
- 基准对比。
- 历史实验。
- 性能报告。
- JSON 输出。
- CSV 或其他适合分析的结果输出。

## 12.3 Performance Test Matrix

至少建立以下测试矩阵：

| 测试维度 | 测试范围 |
|---|---|
| World Entities | 1k / 10k / 100k / optional 1M |
| Workers | 1 / 2 / 4 / 8 / 16，依据环境能力 |
| Visible Entities | 100 / 1k / 10k |
| Active Movers | 分级配置 |
| Observers | 分级配置 |
| Browser FPS | 实际测量 |
| Browser Memory | 实际测量 |
| Render Time | 实际测量 |
| Management Latency | P50 / P95 / P99 |
| Studio Push Traffic | Bytes/s |
| Runtime Tick | 实际测量 |
| Runtime CPU / Memory | 实际测量 |
| Runtime Network | 实际测量 |

百万实体测试必须作为可选高资源场景。

不得将百万实体解释为百万真实玩家在线。

## 12.4 Performance Architecture

验证并完善：

- Viewport Subscription。
- Spatial Index。
- Chunk Aggregation。
- LOD。
- Density Heatmap。
- GPU Batch Rendering。
- Sprite Reuse。
- Object Pooling。
- Viewport Culling。
- 高频更新合并。
- 有界状态缓存。
- 有界事件缓冲。
- 数据过期管理。
- 可配置推送频率。
- 慢消费者处理。
- React UI 与高频 Renderer 状态隔离。

不要默认将百万个实体的完整状态发送至浏览器。

## 12.5 Performance Isolation

分别测量：

1. Runtime 本身性能。
2. Management API 开销。
3. Native Event Collection 开销。
4. Trace Collection 开销。
5. Studio Server 聚合开销。
6. Studio 网络传输开销。
7. Browser Rendering 开销。
8. Recording 开销。

执行对照实验：

- Runtime Only。
- Runtime + Management API。
- Runtime + Studio Connected。
- Runtime + Active Observation。
- Runtime + Event Collection。
- Runtime + Trace Collection。
- Runtime + Recording。
- Runtime + Multiple Studio Consumers。

## 12.6 Performance Budget

建立：

docs/studio/performance-budget.md

记录：

- 测试环境。
- CPU。
- Memory。
- 操作系统。
- Runtime 配置。
- Worker 数量。
- 数据规模。
- 测试方法。
- 基准数据。
- 采样方法。
- 运行次数。
- 结果波动。
- 性能预算。
- 回归阈值。
- 适用范围。

在修改前建立可复现基线。

不得在发现测试失败后随意放宽性能阈值。

需要调整预算时，必须记录技术原因、实际证据及影响。

不得通过减少真实负载、跳过状态正确性检查、隐藏开销或虚构指标来达到性能目标。

## 12.7 Long-running Stability

执行合理时长的稳定性实验。

验证：

- Memory Growth。
- Goroutine Growth。
- WebSocket Connection Lifecycle。
- Event Buffer Lifecycle。
- Renderer Resource Lifecycle。
- Recording Lifecycle。
- Reconnection。
- Resource Cleanup。

明确区分短时 Benchmark 与长时间稳定性验证。

---

# 13. Workstream 07 — Recording and Replay

必须明确区分两种不同的 Replay。

## 13.1 Observation Replay

Observation Replay 是对已经记录的观测状态和事件进行重放。

完善：

- Snapshot Recording。
- Delta Recording。
- Native Event Recording。
- Derived Event Recording。
- Metrics Recording。
- Trace References。
- Recording Metadata。
- Runtime Version。
- Profile Version。
- Schema Version。
- Pause。
- Resume。
- Playback Speed。
- Seek。
- Timeline。
- Entity Selection。
- Event Search。
- Recording Import。
- Recording Export。
- Data Integrity Validation。
- Bounded Storage。
- Retention。
- Recording Compatibility。

Replay 模式必须明确区别于 Live 模式。

不得将历史录制数据伪装成实时世界。

## 13.2 Deterministic Simulation Replay

实现具备明确适用范围的确定性模拟重放。

需要研究和建立：

- Initial State Snapshot。
- Command Input Log。
- Command Ordering。
- Random Seed。
- Logical Clock。
- Scheduler Ordering。
- Timer Inputs。
- External Inputs。
- Nondeterministic Inputs。
- Runtime / Profile Version。
- State Digest。
- Result Comparison。

对于支持确定性执行的场景：

1. 记录初始状态。
2. 记录命令和必要输入。
3. 记录逻辑时间及随机种子。
4. 使用真实 Runtime 重新执行。
5. 比较状态摘要。
6. 比较关键事件。
7. 比较业务结果。
8. 报告首次出现差异的位置。

如果当前 Runtime 的某些执行路径不具备确定性，则进行必要审计和合理扩展。

不能通过仅仅回放 Snapshot 来声称已实现确定性模拟重放。

对于无法证明确定性的分布式调度行为，应明确标记为 Input Re-execution 或 Best-effort Replay。

## 13.3 Replay Acceptance

必须具备：

- Observation Recording 的完整性测试。
- Seek 一致性测试。
- 版本兼容测试。
- 损坏数据检测。
- 重放状态一致性验证。
- 受支持确定性场景的状态摘要比较。
- 重复执行结果比较。
- Divergence Detection。

---

# 14. Workstream 08 — Management API Hardening

完善正式、版本化、与 Studio 解耦的 Management Interface。

## 14.1 Inspection

支持实际能力允许的：

- Instance。
- World。
- Space。
- Cell。
- Chunk。
- Entity。
- Components。
- Authority。
- Epoch。
- Ghost。
- Observer。
- Timer。
- Command Receipt。

实现：

- Pagination。
- Spatial Filtering。
- Viewport Query。
- Entity Query。
- Worker Filtering。
- World Filtering。
- Query Limits。
- Timeout。
- Cancellation。
- Consistency Semantics。

不得默认扫描完整百万实体世界。

## 14.2 Diagnostics

完善：

- Health。
- Readiness。
- Metrics。
- Node Status。
- Cluster Topology。
- Diagnostic Information。
- Data Freshness。
- Error Semantics。

## 14.3 Events

提供标准原生事件及观测事件访问能力。

支持：

- Filter。
- Subscription。
- Resume。
- Reconnection。
- Gap Detection。
- Resync。
- Bounded Buffer。

## 14.4 Trace Query

建立标准 Trace 查询及关联接口。

避免将所有 Trace 查询逻辑硬编码进 Studio Web。

## 14.5 Control API

将已有预留或部分实现的 Control API 演进为正式受控管理接口。

必须通过 Runtime 正式命令入口执行。

支持实际引擎能力允许的：

- World Management。
- Worker Maintenance。
- Safe Node Drain。
- Controlled Migration。
- Supported Entity Management。
- Diagnostics Control。
- Recording Control。
- 其他具备明确安全语义的操作。

不得绕过：

- Authority。
- Epoch。
- Fencing。
- Command Receipt。
- Persistence Protocol。
- Runtime Validation。

禁止直接修改 etcd 数据完成管理操作。

对于不支持的操作，返回明确的 Unsupported Capability。

## 14.6 API Contracts

建立：

- API Versioning。
- Schema Versioning。
- Error Contract。
- Compatibility Rules。
- Deprecation Policy。
- Capability Discovery。
- Contract Tests。
- Serialization Tests。
- Backward Compatibility Tests。

JavaScript 无法安全表示的 int64 / uint64 标识必须使用明确的安全传输形式。

## 14.7 Multi-instance and Multi-world

支持：

- 多实例连接。
- 多 World。
- 多集群。
- 连接切换。
- 独立 Capability。
- 独立凭据。
- 数据隔离。
- 连接生命周期。
- 数据来源识别。
- 失联处理。

不允许不同实例或 World 的相同 EntityID 发生状态污染。

---

# 15. Workstream 09 — Security and Production Administration

## 15.1 Operating Modes

实现服务端强制的三种运行模式。

### Sandbox

支持：

- 创建隔离世界。
- 加载场景。
- 自动测试。
- 负载实验。
- 故障实验。
- 清理资源。

### Development

支持：

- 实时状态观察。
- 详细诊断。
- Trace。
- Recording。
- 性能分析。
- 授权调试操作。
- 问题复现。

### Production

默认只读。

支持：

- 受控观察。
- 权限受限的诊断。
- 经过授权的管理操作。
- 审计。
- 限流。
- 资源隔离。

禁止默认启用：

- Chaos 实验。
- 高资源负载测试。
- 任意实体修改。
- 任意脚本执行。
- 未授权节点操作。

模式切换必须受服务端配置和授权控制，不能由浏览器自行声明进入高权限模式。

## 15.2 Security Architecture

实现：

- TLS。
- 适用的 mTLS。
- Authentication。
- Authorization。
- RBAC。
- Least Privilege。
- Credential Isolation。
- Audit Logging。
- Rate Limiting。
- Resource Quotas。
- Request Size Limits。
- Connection Limits。
- Timeouts。
- Cancellation。

处理：

- SSRF。
- CORS。
- WebSocket Origin。
- 不可信 Payload。
- 恶意查询范围。
- 权限绕过。
- 跨实例数据泄漏。
- 凭据泄漏。
- 敏感 Trace 数据。
- 敏感日志数据。

默认绑定 loopback。

远程访问必须经过明确配置及认证授权。

不得仅依靠前端隐藏按钮实现权限控制。

不得将 etcd 凭据、Mesh Secret、管理密钥等暴露给浏览器。

## 15.3 Roles

至少建立可扩展的权限模型，覆盖：

- Viewer。
- Developer。
- Tester。
- Operator。
- Administrator。

具体角色和权限矩阵以最小权限原则设计。

权限检查必须落实到服务端实际操作入口。

## 15.4 World Administration

实现：

- Instance Management。
- World Management。
- Node Inspection。
- Node Maintenance。
- Authorized Control Actions。
- Operation Confirmation。
- Operation Result。
- Failure Handling。
- Audit History。

对于危险管理操作，提供清晰的目标范围、风险提示及确认机制。

正式管理操作必须使用引擎自身的一致性协议。

## 15.5 Security Acceptance

增加：

- Unauthorized Access Tests。
- Permission Escalation Tests。
- Cross-world Isolation Tests。
- Cross-instance Isolation Tests。
- SSRF Tests。
- WebSocket Origin Tests。
- Resource Exhaustion Tests。
- Control Permission Tests。
- Audit Tests。
- Sandbox Escape Boundary Tests。

全部安全测试在受控测试环境中执行。

不得为了测试远程管理而操作真实生产资源。

---

# 16. Workstream 10 — Official Developer Toolchain

## 16.1 wfctl CLI

建立正式的 WorldFabric CLI。

命令名称和结构根据仓库惯例设计。

目标能力包括：

```bash
wfctl version
wfctl capabilities
wfctl worlds list
wfctl entities inspect
wfctl workers list
wfctl diagnostics
wfctl events watch
wfctl traces inspect
wfctl scenarios list
wfctl scenarios run
wfctl tests run
wfctl benchmark run
wfctl recordings inspect
wfctl admin
```

以上为建议命令，不要求机械复制。

CLI 必须：

- 复用 Management API。
- 复用 Scenario Framework。
- 支持认证。
- 支持权限范围。
- 支持连接配置。
- 支持 JSON 输出。
- 支持稳定退出码。
- 支持超时和取消。
- 支持自动化脚本。
- 支持 CI。
- 支持适用的授权管理操作。

不允许为 CLI 重新实现一套独立引擎逻辑。

## 16.2 Extension Ecosystem

建立开发者扩展规范。

支持：

- Custom Profile Integration。
- Custom Scenario Registration。
- Custom Assertions。
- Custom Observation Extensions。
- Custom Diagnostics。
- External Tool Integration。
- Third-party Management API Clients。

Studio 不得绑定 MMO 或 SLG 的具体玩法结构。

Profile 特定能力应通过适配契约及 Capability 表达。

## 16.3 AI Agent Integration

建立适合程序化访问的接口、结构化数据模型、稳定错误语义及文档。

使未来的 Agent 能够：

- 检查世界。
- 检查实体。
- 查询 Authority。
- 查询事件。
- 分析 Trace。
- 检查节点状态。
- 运行场景测试。
- 获取测试结果。
- 分析性能报告。
- 执行明确授权的安全管理操作。

不要求为此强制引入新的 AI 框架。

如标准 Management API、CLI 和结构化协议已经满足需求，应优先复用。

---

# 17. Workstream 11 — Studio UX Completion

## 17.1 Product Design

Studio 应具有专业游戏引擎开发工作台风格，而不是普通 Web Dashboard。

设计方向：

- Dark Mode 优先。
- 高信息密度。
- 明确的视觉层级。
- 统一语义色彩。
- 可调整面板。
- 高效键盘操作。
- 地图操作流畅。
- 上下文联动。
- 专业工具感。
- 适合长期开发调试。

避免：

- 无意义的大卡片。
- 装饰性渐变。
- 大量空白。
- 冗余动画。
- 无实际数据的图表。
- 大量不可用按钮。
- 假装已经完成的工作空间。

保持现有技术栈，除非有真实工程证据需要调整。

## 17.2 Complete Workspaces

必须完善以下工作空间：

1. World Explorer。
2. Entity Inspector。
3. Cluster Explorer。
4. Event Timeline。
5. Trace Explorer。
6. Profiler。
7. Playground。
8. Test Lab。
9. Chaos Lab。
10. Load Lab。
11. Recording & Replay。
12. World Administration。

每个工作空间都应拥有：

- 真实数据来源。
- 适用能力发现。
- 权限限制。
- Loading。
- Empty。
- Error。
- Disconnected。
- Stale Data。
- Unsupported。
- Permission Denied。
- 清晰操作结果。

## 17.3 World Explorer

完善真实数据驱动的地图能力：

- Pan。
- Zoom。
- Selection。
- Box Selection。
- Entity Search。
- Entity Tracking。
- Minimap。
- Viewport Subscription。
- Cell。
- Chunk。
- Worker。
- Authority。
- AOI。
- Ghost。
- Route。
- Timer。
- Fog of War。
- LOD。
- Density Heatmap。

Spatial Cell 和 Authority Worker 必须能够独立表达。

不得从实体位置直接推断权威归属。

Ghost 必须与逻辑实体身份区分，不能将同一个逻辑实体错误展示为多个独立游戏实体。

## 17.4 Contextual Navigation

各工作空间应该形成完整的问题诊断闭环。

例如：

```text
World Explorer
    |
Select Entity
    |
Entity Inspector
    |
Authority Change Event
    |
Event Timeline
    |
MigrationID / TraceID
    |
Trace Explorer
    |
Worker Span
    |
Cluster Explorer
    |
Worker Metrics
    |
Profiler
    |
Run Reproduction Scenario
    |
Test Lab / Chaos Lab
    |
Record and Replay
```

开发者应该能够从地图上的一个实体，一直追踪到其权威迁移、相关分布式操作、节点状态和性能影响。

不能要求用户手动在多个互不关联的页面中复制各种 ID。

## 17.5 Playground

Playground 继续保留架构教学和展示能力。

提供真实 Runtime 驱动的预设场景：

- Seamless World。
- Spatial Ownership vs Authority。
- AOI and Ghost。
- Living Strategy World。
- Idempotent Command。
- Worker Failure and Recovery。
- Large Scale World。

每个场景提供：

- 场景介绍。
- 涉及引擎能力。
- 操作引导。
- 预期现象。
- 实际运行状态。
- 相关事件。
- 自动断言。
- 实验结果。

Playground 必须复用 Scenario Framework，而不是自行维护一套独立场景系统。

---

# 18. Workstream 12 — Build, Deployment, Documentation and CI

## 18.1 Build and Deployment

完善：

- 本地开发。
- 单进程 Runtime。
- 多进程 Runtime。
- 真实多 Worker。
- 独立 Studio。
- 连接已运行实例。
- 远程只读管理。
- 授权生产管理。
- Sandbox 实验环境。
- 可重复构建。

提供统一、准确、可验证的构建和启动命令。

优先复用现有 Makefile 和部署结构。

建议入口包括：

```bash
make studio
make studio-dev
make studio-build
make studio-test
make studio-e2e
make studio-mesh
make studio-integration
make studio-benchmark
make studio-chaos
make studio-verify
```

具体命令根据实际仓库设计。

不要创建仅存在于文档、无法执行的命令。

## 18.2 Documentation

完善中英文 README，以及：

- Studio Architecture。
- Product Vision。
- Capability Matrix。
- Management API。
- Event Protocol。
- Trace Architecture。
- Scenario Framework。
- Test Lab。
- Chaos Lab。
- Load Lab。
- Replay。
- CLI。
- Security。
- RBAC。
- Production Deployment。
- Extension Guide。
- Performance Budget。
- Troubleshooting。
- Developer Guide。

文档必须与实际实现一致。

不得将计划中的能力写成已经可用。

## 18.3 CI

将适合持续运行的测试纳入 CI。

明确区分：

- Unit Tests。
- Contract Tests。
- Integration Tests。
- E2E Tests。
- Race Tests。
- Security Tests。
- Distributed Tests。
- Performance Smoke Tests。
- High-resource Benchmarks。
- Long-running Stability Tests。

高资源实验应提供手动或专用执行入口，不得让普通 CI 无限制启动百万实体和大型故障实验。

---

# 19. Mandatory Implementation Dependency Graph

不要将以上 Workstream 视为彼此独立的前端功能。

它们之间存在明确的工程依赖。

```text
Existing Studio Foundation
        |
        v
Stage 0: Capability Audit
        |
        v
Stage 1: Observability Foundation
        |
        +-- Native Runtime Events
        +-- Event Contracts
        +-- Trace Context
        +-- Management Read APIs
        +-- Cluster Diagnostics
        |
        v
Stage 2: Experiment & Verification
        |
        +-- Scenario Framework
        |       |
        |       +-- Test Lab
        |       +-- Chaos Lab
        |       +-- Load Lab
        |
        +-- Recording
        +-- Observation Replay
        +-- Deterministic Replay
        +-- Performance Verification
        |
        v
Stage 3: Developer Ecosystem
        |
        +-- wfctl CLI
        +-- CI Integration
        +-- Custom Profiles
        +-- Extension Contracts
        |
        v
Stage 4: Production Readiness
        |
        +-- Management Control API
        +-- Authentication
        +-- Authorization
        +-- RBAC
        +-- Remote Access
        +-- Multi-instance Management
        +-- World Administration
        +-- Security Verification
        |
        v
Stage 5: Final Integration and Acceptance
        |
        v
WorldFabric Developer Platform
```

实际任务 DAG 应根据当前仓库能力审计细化。

允许彼此独立的任务并行实施，但不得破坏依赖关系。

尤其注意：

- Native Event Stream 是 Trace、Chaos、Replay 和 Test Lab 的共同基础。
- Scenario Framework 应先于复杂 Chaos 和 Load 场景建设。
- Management Interface 应先建立正式契约，再扩展 CLI 和第三方消费者。
- 安全边界必须从初始阶段建立，不能等到最后才考虑。
- 远程访问和生产控制必须在服务端权限及审计能力具备后开放。
- 性能基线必须在可能影响性能的改动之前建立。
- 测试与文档贯穿所有阶段，而不是最后集中补齐。

---

# 20. Priority and Completion Checklist

将以下清单作为初始验收范围。

重新审计后，已经通过真实验证的条目可以标记为 Verified。

不得仅因为存在文件、页面、类型、接口或测试名称，就标记为完成。

## P0 — Engine Observability

- [ ] Native Runtime Lifecycle Events。
- [ ] Unified Event Envelope。
- [ ] Event Origin Semantics。
- [ ] 完整 Authority Handoff 生命周期。
- [ ] MigrationID / CommandID / TraceID 关联。
- [ ] Gap Detection。
- [ ] Resync。
- [ ] 完整 Event Timeline。
- [ ] Trace Context Propagation。
- [ ] Trace & Causality Explorer。
- [ ] 完整 Cluster Explorer。
- [ ] 完整 Profiler。

## P1 — Experiment and Verification

- [ ] Extensible Scenario Framework。
- [ ] Custom Scenario。
- [ ] Custom Assertions。
- [ ] Test Suites。
- [ ] 完整 Test Lab。
- [ ] Sandbox Orchestrator。
- [ ] Chaos Lab。
- [ ] 真实 Worker Crash。
- [ ] Worker Restart。
- [ ] Standby Takeover。
- [ ] Persistent Timer Recovery。
- [ ] Stale Authority Fencing Verification。
- [ ] Load Lab。
- [ ] 分级负载实验。
- [ ] Studio Performance Benchmark。
- [ ] Runtime Observation Overhead Evaluation。
- [ ] Performance Budget。
- [ ] Long-running Stability。
- [ ] Recording Enhancement。
- [ ] Observation Replay Enhancement。
- [ ] Deterministic Simulation Replay。
- [ ] Replay Divergence Detection。

## P2 — Developer Ecosystem

- [ ] 正式 wfctl CLI。
- [ ] 标准场景执行接口。
- [ ] 机器可读诊断报告。
- [ ] 机器可读测试报告。
- [ ] 性能报告。
- [ ] CI Integration。
- [ ] Custom Profile Integration。
- [ ] Third-party Tool Integration。
- [ ] Extension Contracts。
- [ ] Agent-friendly Programmatic Interfaces。

## P3 — Production Capability

- [ ] Management API Hardening。
- [ ] API Versioning。
- [ ] Contract Compatibility。
- [ ] 正式 Control API。
- [ ] Multi-instance。
- [ ] Multi-world。
- [ ] Multi-cluster。
- [ ] Remote Access。
- [ ] TLS。
- [ ] 适用的 mTLS。
- [ ] Authentication。
- [ ] Authorization。
- [ ] RBAC。
- [ ] Audit。
- [ ] Rate Limiting。
- [ ] Resource Quotas。
- [ ] Production Read-only Mode。
- [ ] Authorized Management Operations。
- [ ] World Administration。
- [ ] Security Negative Tests。
- [ ] Cross-instance Isolation。

## P4 — Final Acceptance

- [ ] 全部工作空间真实可用。
- [ ] 真实 Runtime 集成测试。
- [ ] 浏览器 E2E。
- [ ] 分布式迁移验收。
- [ ] 分布式故障恢复验收。
- [ ] 场景自动化测试。
- [ ] Replay 验收。
- [ ] 分级性能实验。
- [ ] Studio 开启 / 关闭性能对照。
- [ ] 长时间资源稳定性。
- [ ] 安全验收。
- [ ] API 契约测试。
- [ ] 原有引擎无新增回归。
- [ ] 完整中英文文档。
- [ ] 可复现部署。
- [ ] Requirement → Implementation → Test → Evidence 追踪矩阵。

以上清单中的条目必须与验收矩阵建立关联。

不允许为了减少未完成数量而删除、合并或弱化实际需求。

---

# 21. Engineering Execution Strategy

## 21.1 Persistent Execution

采用持续、增量、可恢复的工程执行方式。

每轮执行：

1. 阅读当前工程状态。
2. 检查任务依赖。
3. 选择最高优先级的未完成任务。
4. 确认真实实现边界。
5. 修改代码。
6. 补充测试。
7. 运行测试。
8. 检查实际结果。
9. 修复问题。
10. 更新文档。
11. 更新验收矩阵。
12. 更新实施状态。
13. 继续下一项未完成任务。

不要在以下情况下停止并宣称完成：

- 设计文档已经完成。
- Management API 已经可用。
- UI 页面已经创建。
- MVP 已经能够运行。
- 某个 Phase 已经完成。
- 单元测试已经通过。
- 已经提交大量代码。
- 上下文即将压缩。
- 已到达某个阶段性工作量目标。

目标是整个开发者平台的工程闭环。

## 21.2 Engineering Rules

必须：

- 先理解现有代码。
- 优先复用。
- 保持兼容性。
- 保护现有用户修改。
- 不进行无关重构。
- 不删除测试以使代码通过。
- 不伪造性能。
- 不伪造测试结果。
- 不隐藏失败结果。
- 不擅自 Git Push。
- 不擅自发布版本。
- 不提交敏感信息。
- 不使用真实生产资源进行故障实验。
- 不引入无界资源。
- 不降低引擎正确性。
- 不让观测阻塞模拟线程。
- 不让 Studio 侵入核心游戏逻辑。
- 不为满足 UI 强行扩展不存在的引擎语义。

对于必须修改 Runtime 的能力：

- 明确必要性。
- 设计正式引擎接口。
- 分析性能影响。
- 分析兼容性影响。
- 补充真实测试。
- 记录 ADR。

## 21.3 Blocker Policy

遇到非阻塞性问题，选择合理、可逆、经过验证的方案继续实施。

遇到真实阻塞：

- 记录具体问题。
- 记录复现命令。
- 记录错误证据。
- 记录已经尝试的解决方案。
- 记录影响范围。
- 记录解除阻塞条件。
- 标记 Blocked 或 Partial。
- 继续其他未阻塞任务。

不得通过修改需求定义、移除验收项或使用假数据绕过阻塞。

预算限制、环境限制和上下文限制不等于任务完成。

如果所有剩余任务都需要当前环境无法提供的资源或必须由用户解决的外部条件，则明确暂停在真实阻塞状态，不得无限空转。

---

# 22. Persistent Project Memory and Documentation

必须将本项目的设计、实施、验证和状态持久化到仓库。

建议结构：

```text
docs/studio/
├── MASTER_PROMPT.md
├── COMPLETION_GOAL.md
├── README.md
├── architecture.md
├── capabilities.md
├── implementation-plan.md
├── implementation-status.md
├── acceptance-matrix.md
├── performance-budget.md
├── security.md
├── deployment.md
├── extension-guide.md
├── troubleshooting.md
├── final-delivery-report.md
└── decisions/
    ├── ADR-001-...
    ├── ADR-002-...
    └── ...
```

根据现有文档结构调整。

不得机械创建无内容文档。

## 22.1 implementation-status.md

持续记录：

- 当前阶段。
- 当前任务。
- 已完成任务。
- 正在进行的任务。
- Blocked 任务。
- 已修改文件。
- 已通过测试。
- 未通过测试。
- 测试命令。
- 已知限制。
- 技术风险。
- 下一任务。
- 依赖关系。

该文件必须能够让新的 Codex 会话在上下文丢失后继续执行，而不是重新规划整个项目。

## 22.2 ADR

记录重要架构决策：

- 背景。
- 问题。
- 备选方案。
- 采用方案。
- 技术原因。
- 兼容性影响。
- 性能影响。
- 安全影响。
- 已知限制。

ADR 不是为记录而记录，而是为了防止后续 Agent 或开发者重复决策和架构漂移。

## 22.3 AGENTS.md

在符合当前仓库惯例的前提下，将 Studio 相关架构约束及文档入口纳入适用的 AGENTS.md。

不得覆盖原有仓库规范。

不得将整个长 Prompt 无必要地重复粘贴到 AGENTS.md。

---

# 23. Acceptance Matrix — Single Source of Completion Truth

建立：

docs/studio/acceptance-matrix.md

该文件是 Goal 完成判定的核心依据。

每项需求必须拥有稳定 Requirement ID。

至少包含：

| Field | Description |
|---|---|
| Requirement ID | 稳定需求标识 |
| Requirement | 实际需求 |
| Priority | P0–P4 |
| Dependencies | 前置依赖 |
| Implementation | 对应源码 |
| Test | 对应测试 |
| Verification Command | 可复现命令 |
| Evidence | 实际结果或报告 |
| Runtime Mode | 适用模式 |
| Limitations | 明确限制 |
| Status | 当前状态 |

状态包括：

- Pending。
- In Progress。
- Implemented。
- Verified。
- Partial。
- Blocked。
- Failed。

Implemented 不等于 Verified。

示例：

| Requirement | Implementation | Verification | Evidence | Status |
|---|---|---|---|---|
| 原生迁移事件 | 对应 Runtime 源码 | Lifecycle Integration Test | 实际事件记录 | Pending |
| Worker 故障恢复 | Chaos Orchestrator | 真实多进程实验 | 恢复报告 | Pending |
| 权限隔离 | Management RBAC | Unauthorized Access Test | 测试结果 | Pending |
| 确定性重放 | Replay Runtime | State Digest Comparison | 摘要对比报告 | Pending |
| 十万实体观察 | Viewport / LOD | Performance Benchmark | 性能报告 | Pending |

以上仅是矩阵格式示例，不代表功能已经实现。

每次完成任务后更新该矩阵。

测试证据应包含适用的：

- 测试时间。
- Git Revision 或工作区标识。
- 测试环境。
- 实际执行命令。
- 退出状态。
- 关键输出。
- 报告位置。
- 测试限制。

不得仅写“测试通过”而不提供可复现依据。

---

# 24. Full Verification Strategy

## 24.1 Existing Engine Regression

运行当前仓库适用的：

```bash
make verify
go test -short ./...
go test -race -short ./...
go vet ./...
```

根据实际仓库构建方式补充其他测试。

确保原有引擎能力无新增回归。

## 24.2 Studio Verification

运行：

```bash
make studio-test
make studio-e2e
```

以及新增的：

- Studio Integration Tests。
- Management Contract Tests。
- Native Event Tests。
- Trace Tests。
- Scenario Tests。
- Chaos Tests。
- Replay Tests。
- Security Tests。
- Performance Tests。

命令以实际实现为准。

## 24.3 Real Runtime Integration

必须实际启动：

- Runtime。
- Management API。
- Studio Server。
- Studio Web。
- 适用的 Worker Mesh。
- Gateway。
- Coordinator。
- 持久化存储。

执行真实：

- Entity Creation。
- Entity Movement。
- AOI Observation。
- Ghost Observation。
- Authority Handoff。
- Persistent Timer。
- Command Retry。
- Worker Failure。
- Worker Recovery。
- Management Observation。
- Reconnect。
- Resync。

## 24.4 Browser End-to-End Acceptance

实际通过浏览器打开 Studio。

验证所有工作空间。

至少包括：

- 连接 Runtime。
- 地图真实显示。
- 实体选择。
- Entity Inspector。
- 图层切换。
- Authority Visualization。
- Event Timeline。
- Trace Explorer。
- Cluster Explorer。
- Profiler。
- Playground。
- Test Lab。
- Chaos Lab。
- Load Lab。
- Replay。
- Administration。
- 断线。
- 错误状态。
- 权限拒绝。
- 数据过期。
- Unsupported Capability。

检查实际页面视觉和交互。

不得仅通过 TypeScript 编译成功判断 UI 已完成。

不得仅通过截图判断功能正确。

## 24.5 Distributed Acceptance

必须使用真实多进程环境验证：

- 多 Worker 观察。
- 权威切换。
- Epoch 变化。
- Fencing。
- Persistent Timer。
- 故障恢复。
- Standby Takeover。
- 部分节点不可用。
- 集群重新同步。

根据运行模式的实际能力验证对应行为。

## 24.6 Performance Acceptance

必须完成适用的：

- Runtime Baseline。
- Management Overhead。
- Studio Overhead。
- Event Overhead。
- Trace Overhead。
- Recording Overhead。
- 1k / 10k / 100k 实体实验。
- Browser Rendering Benchmark。
- Multiple Consumers。
- Long-running Stability。

百万实体等高资源测试在环境允许时实际执行。

如果当前环境无法验证，必须保留未验证状态，记录资源要求及复现命令。

## 24.7 Security Acceptance

执行安全负向测试及权限隔离验证。

确认未授权操作无法通过直接调用 API 绕过前端限制。

确认 Production 不会意外开放 Chaos、Load 和 Sandbox 控制能力。

## 24.8 Final Architecture Review

最终进行：

- Architecture Review。
- Correctness Review。
- Distributed Consistency Review。
- API Review。
- Security Review。
- Performance Review。
- Resource Lifecycle Review。
- Compatibility Review。
- Documentation Review。
- UX Review。

发现问题必须修复并重新验证。

---

# 25. Definition of Done

整个 Goal 只有在以下条件满足时才能标记 Completed：

1. 所有强制需求都有明确 Requirement ID。
2. 所有强制需求都有真实代码实现。
3. 所有强制需求都有适当的验证方法。
4. 所有强制需求都有真实验收证据。
5. 所有适用的自动化测试通过。
6. 所有主要工作空间接入真实 Runtime。
7. Runtime 不依赖 Studio。
8. Management Interface 能独立使用。
9. 原生事件具有正确语义。
10. Trace 能够关联真实执行链。
11. Chaos Lab 执行真实受控实验。
12. Load Lab 提供真实性能数据。
13. Scenario Framework 能够独立复用。
14. Replay 类型及确定性边界正确。
15. CLI 能够复用标准接口。
16. Production Management 具备真实服务端权限保护。
17. 远程访问符合安全要求。
18. 原有引擎能力无新增回归。
19. 性能预算具备真实依据。
20. 构建、部署及测试可复现。
21. 中英文文档与实现一致。
22. 验收矩阵中不存在未解决的强制需求。
23. 最终架构、安全、正确性及性能审查完成。

禁止通过以下方式宣称完成：

- 仅实现 UI。
- 仅实现 API Stub。
- 使用空模块。
- 使用 TODO 页面。
- 使用随机数据。
- 使用 Mock 替代真实集成验收。
- 使用 Snapshot Diff 假装原生生命周期事件。
- 使用观察回放假装确定性模拟重放。
- 使用 Worker Restart 假装完整 Standby Takeover。
- 使用引擎 Benchmark 假装 Studio 性能验收。
- 使用前端权限判断假装服务端安全控制。
- 将 Unsupported 标记为 Completed。
- 仅提交文档。
- 仅通过单元测试。
- 仅完成部分阶段。

对于确实受环境或资源限制而无法验证的能力，必须保持 Blocked 或 Partial 状态。

当存在未完成强制需求时，只能报告阶段性成果，不能宣称完整 Developer Platform 已经完成。

---

# 26. Final Delivery Report

完成实施及验收后，生成：

docs/studio/final-delivery-report.md

报告必须包含：

## Executive Summary

最终实现范围、当前成熟度及真实完成状态。

## Architecture

最终架构、组件职责及依赖方向。

## Implemented Capabilities

全部已实现能力。

## Repository Changes

主要新增、修改及重构文件。

## Management API

最终接口能力、协议、兼容性及权限模型。

## Runtime Changes

为可观测性、确定性、安全管理等目标进行的必要 Runtime 扩展。

## Studio Workspaces

各工作空间的真实功能及适用范围。

## Developer Toolchain

CLI、Scenario Framework、CI 和扩展接口。

## Test Evidence

实际运行命令、测试结果、失败修复过程及证据位置。

## Distributed Verification

真实跨 Worker、持久化、故障恢复和权威接管验证。

## Performance Report

环境、基线、数据规模、测试结果、性能预算和实际开销。

## Security Report

权限模型、安全边界、负向测试及已知限制。

## Acceptance Matrix

需求追踪矩阵及全部强制需求状态。

## Run Instructions

准确、实际验证过的运行、部署、测试和实验命令。

## Known Limitations

当前仍存在的限制、未验证范围及适用条件。

## Remaining Blockers

如果仍存在真实阻塞，明确列出，不得宣称全部完成。

---

# 27. Start Execution

现在开始执行。

首先重新检查当前仓库，而不是根据历史描述直接开始重复开发。

执行顺序：

1. 读取仓库规范和当前 Git 状态。
2. 保存本完整实施契约。
3. 建立或激活持续性 Goal。
4. 审计现有 Studio、Management API 和 Runtime。
5. 对照原始 Master Prompt 及本契约。
6. 建立完整 Capability Audit。
7. 建立 Acceptance Matrix。
8. 建立任务依赖 DAG。
9. 建立现有性能基线。
10. 优先实施 Native Runtime Lifecycle Events。
11. 建立 Trace & Causality。
12. 完善 Cluster Diagnostics。
13. 扩展 Scenario Framework。
14. 实现 Test Lab、Chaos Lab 和 Load Lab。
15. 完善 Recording 与 Replay。
16. 建立正式 wfctl CLI 和扩展生态。
17. 完善 Management API。
18. 建立远程连接、安全授权和生产管理。
19. 完善所有 Studio 工作空间。
20. 完成部署、文档和 CI。
21. 执行完整真实环境验证。
22. 执行最终架构、安全、性能和正确性审查。
23. 修复所有发现的问题。
24. 更新验收矩阵及最终交付报告。
25. 根据真实验收证据判断 Goal 是否完成。

不要在给出计划后停止。

不要只输出架构图、伪代码、建议或者视觉原型。

不要将已经完成的 MVP 当成最终产品。

持续实施、持续测试、持续审查、持续修复，直到全部强制目标得到真实验证，或者达到必须明确报告的真实阻塞条件。

---

# 28. Final Engineering Philosophy

整个工程的最终价值不在于拥有多少页面、多少 API、多少图表或者多少测试文件。

真正的价值在于：

- 世界状态可以被观察。
- 实体权威可以被检查。
- 分布式行为可以被解释。
- 命令执行可以被追踪。
- 故障可以被安全复现。
- 恢复结果可以被验证。
- 性能可以被测量。
- 问题可以被诊断。
- 场景可以被自动化。
- 结果可以被重复验证。
- 世界可以被安全管理。
- 第三方工具可以复用正式接口。

WorldFabric Studio 的最终形态不是 Demo，不是普通监控后台，也不仅仅是一个游戏世界可视化前端。

它是 WorldFabric 官方 Developer Platform 的统一可视化工作台。

Management Interface、Observability、Scenario Framework、CLI、Benchmark Suite 和 Chaos Engineering 共同构成可独立复用的开发者基础设施。

Studio 则将这些能力组织为统一、专业、可交互、可扩展的开发体验。

始终牢记：

**Make the World Visible.**

**Make the Authority Visible.**

**Make the Failure Visible.**

**Make the Engine Explainable.**

**Make the Engine Verifiable.**

**Make the Engine Operable.**

最终目标：

**WorldFabric — A Distributed Game World Runtime with a Complete Developer Platform.**

现在开始实际工程实施，并以真实、可复现的验收证据决定最终完成状态。
 在合适节点，告诉我任务实现进度百分比