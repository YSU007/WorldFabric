# WorldFabric Studio — UX Architecture, Workflow & Internationalization Goal

## 0. Goal Activation

将本完整实施契约保存至：

docs/studio/goals/ux-architecture-and-i18n.md

建立并激活以下持续工程目标：

`/goal 完整实现 docs/studio/goals/ux-architecture-and-i18n.md 定义的 WorldFabric Studio 信息架构重构、业务工作空间划分、任务流程优化、统一上下文导航、易用性提升及完整中英文国际化。将现有以技术模块为中心的界面演进为以业务场景、用户任务和开发流程为中心的专业工作台。保留并复用现有 Runtime、Management Interface、Live World Sandbox、AOI、LOD、Scenario、Trace、Profiler、Chaos、Load、Replay、Administration 和 Keymap 能力，不破坏已有工程功能及验收契约。通过真实 Runtime、完整浏览器操作流程、中英文覆盖检查、视觉审查、交互测试和回归测试完成验收。不得仅调整菜单名称、增加翻译按钮或创建静态页面来宣称完成。`

如果当前 Agent 无法直接激活 Goal，则保存完整契约并开始实际实施，同时提供上述激活命令。

不要在完成设计文档后停止。

---

# 1. Role and Mission

你是一名资深开发者工具产品设计师、UX 架构师、游戏引擎编辑器设计师、国际化工程师、前端架构师及全栈开发工程师。

当前项目：

WorldFabric

https://github.com/YSU007/WorldFabric

WorldFabric Studio 是 WorldFabric 官方可视化开发、调试、测试、诊断和运行管理工作台。

此前已经建设了大量专业能力，包括：

- World Explorer。
- Live World Sandbox。
- Entity Inspector。
- Interactive AOI。
- Hierarchical World Observation。
- Camera Navigation。
- Player Tracking。
- Cluster Explorer。
- Profiler。
- Event Timeline。
- Trace Explorer。
- Playground。
- Scenario Framework。
- Test Lab。
- Load Lab。
- Chaos Lab。
- Recording & Replay。
- World Administration。
- Unified Action Registry。
- Input Context。
- Keymap System。
- Command Palette。
- wfctl CLI。

必须重新审计当前工作区实际实现，不能将历史规划直接视为已实现事实。

随着功能数量增长，Studio 需要进行正式的信息架构和用户体验重构。

本轮目标不是继续增加大量底层引擎能力，而是将现有能力组织为清晰、连贯、易学习、易操作、可持续扩展的专业工作台。

核心设计转变：

**From Capability-oriented UI to Workflow-oriented Workspace.**

从以技术模块为中心的界面，转变为以业务场景、用户目标和开发流程为中心的工作空间。

同时将国际化 Internationalization 作为 Studio 正式基础能力，完整支持简体中文和英文实时切换。

---

# 2. Product Vision

继承 WorldFabric Studio 已有产品定位：

WorldFabric Studio — Visual Development, Debugging & Operations Workspace for Distributed Game Worlds.

Studio 应同时服务：

- 项目体验者。
- 游戏开发者。
- 引擎开发者。
- 测试工程师。
- 性能工程师。
- 架构学习者。
- 运维人员。

用户不应被迫先理解 WorldFabric 的所有内部模块，才能完成基本任务。

用户应能够根据自己的目的自然进入对应工作空间：

- 我想启动一个大型游戏世界。
- 我想观察某个玩家。
- 我想检查 AOI。
- 我想理解权威迁移。
- 我想定位性能问题。
- 我想执行回归测试。
- 我想模拟节点故障。
- 我想重放历史问题。
- 我想安全管理一个运行中的世界。

新增产品理念：

**Make the Studio Easy to Understand.**

**Make Complex Workflows Simple.**

**Make Every Capability Discoverable.**

**Make the Studio Accessible Across Languages.**

复杂的引擎能力不意味着复杂的用户界面。

---

# 3. Repository and UX Audit

首先审计当前仓库。

阅读：

- AGENTS.md 及所有适用规范。
- 当前 Git 状态。
- Studio 架构文档。
- Completion Goal。
- Interactive World Observation Goal。
- Live World Sandbox Goal。
- 所有现有验收矩阵。
- Studio Web 源码。
- Studio Server。
- 路由系统。
- 工作空间组件。
- 导航组件。
- 全局状态管理。
- Connection Manager。
- World Session Manager。
- Action Registry。
- Keymap。
- Command Palette。
- Input Context。
- Camera Controller。
- Inspector。
- Event Timeline。
- Trace Explorer。
- Profiler。
- 所有实验及管理页面。
- 现有前端测试和 E2E。

实际启动 Studio，并检查当前界面。

建立现有页面和功能清单。

逐项记录：

- 页面名称。
- 当前入口。
- 业务职责。
- 用户任务。
- 数据来源。
- 所需权限。
- 前置条件。
- 当前上下文。
- 依赖的其他页面。
- 已有路由。
- 已有快捷键。
- 当前翻译状态。
- 已有测试。

重点识别：

- 一级导航是否过多。
- 功能是否无组织平铺。
- 同一业务是否分散到多个页面。
- 常用功能是否难以发现。
- 用户是否需要重复选择 World。
- 用户是否需要手动复制 Entity ID。
- 工作空间切换是否丢失上下文。
- 地图操作是否与其他工具冲突。
- 页面是否包含大量重复信息。
- 是否存在没有明确完成流程的表单。
- 错误信息是否难以理解。
- 高级功能是否过早暴露给普通用户。
- 是否存在大量硬编码英文或中文文本。
- 是否存在语言切换后布局异常。

先建立现状证据，再实施重构。

不得因为界面重构而重复建设已经正确实现的 Runtime 或 Management API。

---

# 4. Mandatory Architecture Principles

## 4.1 Workflow-oriented Information Architecture

界面按用户任务、业务域和使用流程组织。

不要仅按照 Runtime 内部模块、Go Package 或 API 分类设计一级导航。

同一个用户任务涉及多个引擎能力时，应通过统一工作空间、上下文面板或自然跳转完成。

## 4.2 Preserve Existing Capabilities

重构不能导致现有功能丢失。

必须保留：

- Runtime 接入。
- Management API。
- 真实世界观察。
- Player AOI。
- Interactive AOI。
- Authority。
- Ghost。
- Hierarchical LOD。
- Camera。
- Live World Session。
- Scenario。
- Trace。
- Profiler。
- Test Lab。
- Chaos Lab。
- Load Lab。
- Replay。
- Administration。
- CLI。
- 安全与权限机制。

已有功能应通过合理的新入口继续访问。

## 4.3 Runtime as Source of Truth

所有实际运行状态必须来自真实 Runtime。

不得因为 UI 重构引入静态假数据、随机指标、模拟玩家或虚假运行状态。

## 4.4 Progressive Disclosure

采用渐进式信息披露。

普通用户首先看到完成主要任务所需的信息。

高级参数、诊断信息、原始协议及详细配置通过合理的高级区域、Inspector、展开面板或专门工作空间提供。

不能为了简洁而删除专业功能。

不能为了专业性而默认展示全部内部字段。

## 4.5 Consistent Global Context

统一 Instance、World、Space、Session、Selected Entity、Observer、Time Range 等上下文。

避免各页面维护彼此冲突的独立选中状态。

## 4.6 Internationalization as Infrastructure

国际化必须是正式基础设施。

不得通过浏览器机器翻译、文本替换脚本或维护两套页面实现中英文切换。

## 4.7 Unified Interaction Architecture

复用现有 Action Registry、Input Context、Keymap 和 Command Palette。

不得在新页面中重复建设独立快捷键系统。

## 4.8 Capability and Permission Awareness

导航、按钮及操作应基于实际 Capability 和权限。

前端隐藏不等于服务端授权。

保持原有服务端安全边界。

## 4.9 No Unnecessary Framework Replacement

优先复用当前 React、TypeScript、PixiJS、Zustand、样式体系和测试设施。

不为了 UI 重构而替换整个技术栈。

---

# 5. Target Information Architecture

将 Studio 划分为七个一级业务域，以及独立偏好设置入口。

目标结构：

```text
WorldFabric Studio
│
├── Home
│   ├── Quick Start
│   ├── Running Worlds
│   ├── Recent Sessions
│   ├── Recommended Scenarios
│   └── Learning & Documentation
│
├── World
│   ├── World Sessions
│   ├── Live World Explorer
│   ├── Player / Entity Explorer
│   ├── Observer / AOI
│   └── World Layers & Navigation
│
├── Infrastructure
│   ├── Cluster Overview
│   ├── Topology
│   ├── Workers
│   ├── Cells / Chunks
│   ├── Authority Distribution
│   └── Node Health
│
├── Diagnostics
│   ├── Runtime Overview
│   ├── Profiler
│   ├── Metrics
│   ├── Event Timeline
│   ├── Trace Explorer
│   └── Available Runtime Logs
│
├── Experiments
│   ├── Scenario Library
│   ├── Playground
│   ├── Test Lab
│   ├── Load Lab
│   ├── Chaos Lab
│   └── Experiment Reports
│
├── Recordings
│   ├── Recording Library
│   ├── Observation Replay
│   ├── Simulation Replay
│   └── Historical Reports
│
├── Administration
│   ├── Connections / Instances
│   ├── World Management
│   ├── Node Maintenance
│   ├── Access Control
│   └── Audit History
│
└── Settings
    ├── General
    ├── Language & Region
    ├── Appearance
    ├── Navigation Preferences
    ├── Keymap
    └── Connection Preferences
```

以上是目标信息架构，不要求机械复制页面数量和路由。

部分能力更适合作为当前工作空间的 Inspector、Tab、Drawer 或 Context Panel，而不是单独的完整页面。

例如：

- AOI Inspector 应能直接在地图中使用。
- Entity Inspector 应作为地图上下文面板。
- Trace 应支持独立工作空间，同时允许从实体打开上下文追踪。
- 当前玩家事件应可直接显示于地图底部。
- World Session Controls 应始终与当前会话关联。
- Playground 场景应优先复用 Live World Explorer。

根据实际产品结构调整，并记录 ADR。

不要为了符合目录树而制造大量空页面。

---

# 6. Workstream A — Global Application Shell

建立统一 Studio Application Shell。

建议布局：

```text
+-------------------------------------------------------------------+
| Logo | Breadcrumb | Connection | World | Session | Language      |
+----------+--------------------------------------------------------+
| Primary  | Workspace Header                                       |
| Business | Secondary Navigation / Context Toolbar                 |
| Nav      +--------------------------------------+-----------------+
|          |                                      |                 |
| Home     |                                      | Context         |
| World    |          Main Workspace              | Inspector       |
| Infra    |                                      |                 |
| Diagnose |                                      |                 |
| Experim. +--------------------------------------+-----------------+
| Replay   | Contextual Events / Diagnostics / Timeline             |
| Admin    +--------------------------------------------------------+
| Settings | Global Status Bar                                      |
+----------+--------------------------------------------------------+
```

全局 Shell 应包含：

- 品牌和产品标识。
- 一级业务导航。
- 二级导航。
- Breadcrumb。
- 当前连接。
- 当前 Instance。
- 当前 World。
- 当前 Session。
- 全局语言切换。
- Command Palette。
- 全局连接及运行状态。
- 用户权限或当前运行模式。
- Settings 入口。
- Contextual Workspace Header。

支持侧边导航折叠和展开。

支持合理的面板尺寸调整。

当前工作空间应保持清晰的视觉选中状态。

不要让全部页面都采用完全不同的布局和交互模式。

在世界地图等需要大面积工作区域的页面，应允许隐藏非必要面板。

建立统一的 Workspace Layout、Toolbar、Inspector、Status Bar 和 Context Panel 规范。

---

# 7. Workstream B — Home and Quick Start

首页应成为 Studio 的自然入口，而不是直接把新用户放进一个复杂调试界面。

提供：

## Quick Start

突出主要任务：

- Create Live World。
- Connect Existing World。
- Open Recent Session。
- Explore Example Scenario。
- Run Regression Test。

Create Live World 应作为主要入口。

## Running Worlds

显示真实运行中的 Session。

包括：

- Session Name。
- Map。
- Scenario。
- Runtime Mode。
- Player Count。
- Worker Count。
- Session State。
- Uptime。
- Open World。
- Stop，具备权限时。

## Recent Sessions

展示最近访问或创建的世界。

允许快速重新连接或使用已有配置创建新会话。

## Scenario Presets

提供易于理解的真实场景入口：

- Multi-worker Random Walk。
- Cross-cell Traffic。
- Dynamic Hotspots。
- AOI Exploration。
- Living MMO World。
- 其他已经实现的场景。

每个场景说明：

- 展示什么。
- 用户可以执行什么操作。
- 推荐运行规模。
- 需要哪些 Runtime 能力。
- 所需依赖。
- 实际资源成本。

不要用复杂的技术参数作为新用户进入 Studio 的前置学习任务。

## Learning

提供简明的操作引导及文档入口。

例如：

- 如何启动第一个世界。
- 如何选择并跟随玩家。
- 如何观察 AOI。
- 如何理解权威迁移。
- 如何运行实验。

首页数据必须来自真实 Session 和 Capability。

没有运行世界时，应提供真实空状态和可执行的下一步。

---

# 8. Workstream C — World Workspace

World 是 Studio 最核心的日常工作空间。

必须整合：

- Live World Sandbox。
- World Session Launcher。
- World Explorer。
- Hierarchical LOD。
- Player Tracking。
- Entity Inspector。
- Player AOI。
- Interactive AOI。
- Camera Navigation。
- Layer Management。
- Contextual Events。
- Authority Visualization。

## 8.1 World Creation Workflow

建立清晰的场景创建流程：

Step 1 — Choose Map。

选择地图预设或自定义地图。

Step 2 — Choose Scenario。

选择玩家行为和世界场景。

Step 3 — Configure Scale。

配置 Worker、Cell、Player 和 Observer。

Step 4 — Review and Launch。

检查能力、依赖及资源预算，并启动真实世界。

Step 5 — Enter Live World。

启动成功后自动进入当前 World Explorer。

对常规用户提供 Quick Start。

对高级用户提供完整 Advanced Configuration。

避免将所有高级参数一次性展示在默认界面。

提供：

- 默认配置。
- 配置说明。
- 参数校验。
- 保存预设。
- 最近配置。
- 上一步 / 下一步。
- 启动进度。
- 错误处理。
- 取消。
- 失败资源清理。

## 8.2 Live World Explorer

建议结构：

- 顶部当前世界和 Session 状态。
- 世界运行控制。
- Global View / Player AOI 切换。
- 地图工具栏。
- 左侧图层。
- 中央实时世界地图。
- 右侧 Entity / Player / Observer Inspector。
- 底部上下文事件和诊断面板。
- 状态栏。

保持全局聚合到局部详细实体的自然缩放。

实时世界数据继续由真实 Runtime 提供。

## 8.3 Player-centric Workflow

用户应能完成：

World Map → Select Player → Focus → Follow → Player AOI → Inspect Observer → Observe Handoff → Related Events → Trace。

不能要求用户在多个页面中反复输入 Player ID。

Global View 和 Player AOI 的区别必须在界面中清楚表达。

切换视角不能停止世界或重建 Session。

跨 Cell、Worker 和 LOD 切换不能丢失稳定玩家身份。

## 8.4 Inspector Organization

将 Inspector 按业务信息划分为合理 Tab：

- Overview。
- Components。
- Movement。
- Authority。
- Observer / AOI。
- Ghosts。
- Timers。
- Events。
- Diagnostics。

不要默认展示所有原始字段。

Overview 应提供日常最重要的信息。

高级 Tab 提供完整诊断细节。

每个字段应具备合理名称、单位、来源和适用范围。

## 8.5 Layer Organization

按语义分组：

World Structure：

- Bounds。
- Cells。
- Chunks。
- Spatial Tiles。

Population：

- Players。
- Entities。
- Density。
- Movement。

Distributed Runtime：

- Workers。
- Authority。
- Ghosts。
- Handoff。

Observation：

- AOI。
- Observer。
- Visibility。
- Fog of War。

Diagnostics：

- Hotspots。
- Data Coverage。
- Stale Regions。

所有图层必须继续使用真实观测数据和实际 Capability。

不要因导航重构改变图层实际语义。

---

# 9. Workstream D — Infrastructure Workspace

该工作空间主要回答：

世界运行在哪些节点上，负载如何分布，当前基础设施是否健康？

整合现有：

- Cluster Explorer。
- Worker Inspector。
- Cluster Topology。
- Cell Ownership。
- Authority Distribution。
- Node Health。
- Recovery Status。

支持：

- 集群整体健康。
- Worker 列表和过滤。
- Worker 实时状态。
- Cell 分布。
- Spatial Ownership。
- Authority Distribution。
- Ghost Replication。
- Worker Metrics。
- 节点间实际连接关系。
- 节点与世界地图联动。

从某个 Worker 可以：

- 定位其 Cell。
- 查看其权威实体。
- 查看相关事件。
- 查看 Trace。
- 查看性能指标。
- 进入授权管理操作。

基础设施工作空间以观察为主。

实际生产管理行为应通过 Administration 的权限及审计体系执行。

---

# 10. Workstream E — Diagnostics Workspace

该工作空间主要回答：

发生了什么？为什么发生？性能瓶颈在哪里？

整合：

- Runtime Overview。
- Metrics。
- Profiler。
- Event Timeline。
- Trace Explorer。
- 实际可用的日志数据。
- 关联诊断入口。

提供统一过滤器：

- Instance。
- World。
- Space。
- Worker。
- Cell。
- Entity。
- Observer。
- CommandID。
- MigrationID。
- TraceID。
- Time Range。

不同诊断子页面应能够复用共同上下文。

例如：

从 Player Inspector 打开 Authority Handoff 事件，自动设置 EntityID 和 MigrationID。

从 Event Timeline 打开 Trace，自动设置 TraceID。

从 Trace Span 打开 Worker Metrics，自动设置 Worker 和对应时间范围。

不要求用户手动复制 ID。

支持返回之前的世界观察位置。

必须明确指标、事件、Trace 和日志的真实语义及数据来源。

不能通过 UI 重构隐藏 Partial Trace、Stale Data、Gap 或 Missing Worker。

---

# 11. Workstream F — Experiments Workspace

该工作空间主要回答：

如何创建、执行、观察和验证一个可重复的引擎实验？

整合：

- Scenario Library。
- Playground。
- Test Lab。
- Load Lab。
- Chaos Lab。
- Experiment Reports。

建立统一实验流程：

```text
Select Experiment
       |
Configure Parameters
       |
Review Capabilities and Resources
       |
Start Experiment
       |
Observe Live Progress
       |
Inspect Runtime Behavior
       |
Review Assertions and Metrics
       |
Generate Report
       |
Save or Repeat
```

所有实验应遵循统一的：

- Configuration。
- Validation。
- Lifecycle Status。
- Progress。
- Cancellation。
- Failure Handling。
- Result。
- Report。
- Cleanup。

不同实验允许拥有专业配置和可视化，不必强行统一所有数据模型。

但整体操作体验应一致。

Scenario Library 应支持按用途分类：

- Learning。
- AOI。
- Authority。
- Persistence。
- Performance。
- Chaos。
- Regression。

Load Lab 应明确区别于持续运行的 Live World Sandbox。

Chaos Lab 应保持现有隔离环境和资源控制机制。

禁止因为入口整合而放宽生产安全边界。

---

# 12. Workstream G — Recordings and Replay Workspace

统一历史数据和回放体验。

提供：

- Recording Library。
- Recording Metadata。
- Session Association。
- Recording Search。
- Observation Replay。
- Simulation Replay。
- Replay Timeline。
- Playback Controls。
- Historical Reports。

明确区分：

- Live。
- Observation Replay。
- Input Re-execution。
- Deterministic Simulation Replay。

用户应能够从世界、实验或诊断页面直接进入对应录制。

保留：

- World Identity。
- Session Identity。
- Selected Entity。
- Time Range。
- Observer。
- Event Correlation。
- Trace References。

不要将历史记录误表示为实时世界。

回放模式不得通过快捷键意外修改真实运行世界。

---

# 13. Workstream H — Administration Workspace

该工作空间主要回答：

如何在明确权限及安全边界下管理运行中的实例、世界和节点？

统一：

- Connection Management。
- Instance Management。
- World Management。
- Node Maintenance。
- Authority Management。
- Supported Control Actions。
- Access Control。
- Audit History。

区分：

- 当前连接对象。
- 当前 World。
- 当前操作目标。
- Studio-owned Sandbox。
- Externally Managed Runtime。
- Production Runtime。

危险操作必须显示：

- 操作名称。
- 目标。
- 影响范围。
- 必需权限。
- 实际风险。
- 确认流程。
- 执行状态。
- 执行结果。
- 相关审计记录。

禁止将未实现的生产管理操作伪装成可用功能。

不得因减少页面跳转而绕过服务端权限和审计。

---

# 14. Workstream I — Unified Context and Navigation

建立正式 Workspace Context Model。

根据当前架构设计统一模型，建议包含：

```typescript
interface WorkspaceContext {
  connectionId?: string;
  instanceId?: string;
  worldId?: string;
  spaceId?: string;
  sessionId?: string;

  selectedEntityId?: string;
  selectedObserverId?: string;
  selectedWorkerId?: string;
  selectedCellId?: string;

  commandId?: string;
  migrationId?: string;
  traceId?: string;

  timeRange?: TimeRange;
  observationMode?: ObservationMode;
}
```

以上仅为逻辑示例。

必须区分不同业务域共享的上下文和仅属于某个工作空间的本地状态。

建立：

- Context Provider 或合理统一 Store。
- Context-aware Navigation。
- Route Parameters。
- Deep Linking。
- Breadcrumb。
- Back / Forward Navigation。
- Workspace History。
- Return to World。
- Selection Persistence。
- Session Persistence。

工作空间切换时合理保留：

- 当前连接。
- 当前 Session。
- 当前 World。
- 当前 Space。
- 当前选中 Player。
- Camera Position。
- Camera Zoom。
- Follow State。
- AOI View Mode。
- Layer Preferences。
- 当前时间范围。
- 关联事件。

不同 World 和 Session 的状态必须隔离。

浏览器刷新后应根据明确持久化策略恢复合理上下文。

不应恢复已经失效、无权限或属于其他世界的选中对象。

不得将敏感凭据放入 URL。

所有深链接都必须重新验证当前权限和对象范围。

---

# 15. Workstream J — Internationalization Architecture

完整支持：

- zh-CN：简体中文。
- en-US：英文。

优先评估现有前端国际化能力。

如果尚无正式实现，可采用成熟的 React i18n 方案，例如 i18next + react-i18next，或与当前架构更兼容的方案。

记录技术选择原因。

不得维护两套重复的 React 页面。

不得使用机器翻译 API 实时翻译整个界面。

## 15.1 Locale Resource Organization

建立按业务域划分的翻译资源。

建议：

```text
web/studio/src/
├── i18n/
│   ├── config.ts
│   ├── locale.ts
│   ├── formatting.ts
│   ├── terminology.ts
│   └── locales/
│       ├── en-US/
│       │   ├── common.json
│       │   ├── navigation.json
│       │   ├── home.json
│       │   ├── world.json
│       │   ├── observer.json
│       │   ├── infrastructure.json
│       │   ├── diagnostics.json
│       │   ├── experiments.json
│       │   ├── recordings.json
│       │   ├── administration.json
│       │   ├── settings.json
│       │   ├── shortcuts.json
│       │   └── errors.json
│       └── zh-CN/
│           └── corresponding resources
```

实际文件结构根据当前工程调整。

采用稳定、语义明确的 Translation Key。

不要将完整英文句子作为长期不稳定的资源标识。

建立翻译资源类型检查或自动校验机制。

## 15.2 Translation Coverage

完整覆盖：

- 一级导航。
- 二级导航。
- Breadcrumb。
- 页面标题。
- 工作空间标题。
- 表单名称。
- 输入参数。
- 按钮。
- 菜单。
- Context Menu。
- Toolbar。
- Tooltip。
- 状态栏。
- Inspector。
- 图层。
- 图例。
- 图表标题。
- 指标说明。
- 空状态。
- Loading。
- 错误提示。
- 权限提示。
- Capability 提示。
- 确认弹窗。
- 操作通知。
- 场景名称。
- 场景介绍。
- 操作说明。
- 实验结果。
- 回放控件。
- 快捷键帮助。
- Command Palette。
- Settings。

原始 Runtime 数据、用户自定义名称、代码、协议字段、ID 和日志原文应保留其真实内容。

不要为了实现翻译覆盖率而修改 Runtime 原始数据。

## 15.3 Terminology Glossary

建立正式中英文技术术语表。

建议：

- World：世界。
- Space：空间。
- Cell：空间分区。
- Chunk：区块。
- Entity：实体。
- Player：玩家。
- Observer：观察者。
- AOI：兴趣区域。
- Authority：权威归属。
- Epoch：权威纪元。
- Handoff：权威迁移。
- Ghost：幽灵副本。
- Worker：工作节点。
- Gateway：网关。
- Coordinator：协调节点。
- Tick：逻辑帧。
- Trace：调用追踪。
- Span：追踪跨度。
- Snapshot：快照。
- Delta：增量。
- Replay：回放。
- Scenario：场景。
- Session：会话。
- Coverage：数据覆盖率。
- Freshness：数据新鲜度。

中文专业界面可以采用中文名称加英文技术标识。

例如：

权威归属（Authority）。

兴趣区域（AOI）。

这样保持与引擎源码、API 和技术文档一致。

不得在不同页面对相同技术概念采用相互冲突的翻译。

## 15.4 Locale Switching

全局顶部工具栏提供：

中文 / English。

Settings 中提供完整语言偏好配置。

要求：

- 运行时即时切换。
- 不需要重新加载整个页面。
- 不需要重新连接 Runtime。
- 不停止 World Session。
- 不重建 Worker。
- 不清除当前选择。
- 不改变 Camera。
- 不退出 Player AOI。
- 不取消正在运行的实验。
- 不清除当前 Trace 或 Event Filter。
- 不重置 Keymap。
- 不改变用户权限。
- 不修改 Runtime 数据。

语言切换只改变界面表达。

实现 Locale Persistence。

首次访问可根据浏览器语言合理选择默认语言。

用户手动选择后，应优先使用用户偏好。

对于不支持的系统语言，使用明确 fallback。

## 15.5 Error Internationalization

建立稳定 Error Code 和本地化错误表达。

Runtime 应继续返回正式错误语义。

Studio 将已知 Error Code 映射为本地化、面向用户的说明。

例如：

- Permission Denied。
- Unsupported Capability。
- Worker Unavailable。
- Observer Revision Conflict。
- Session Startup Failed。
- Query Budget Exceeded。

未知 Runtime 错误应：

- 提供可理解的通用本地化提示。
- 保留原始错误详情。
- 支持复制诊断信息。
- 显示适用的 CorrelationID 或 TraceID。

禁止翻译或覆盖原始错误证据。

## 15.6 Locale-aware Formatting

使用标准 Intl 能力处理：

- 数字。
- 千位分隔符。
- 百分比。
- 日期。
- 时间。
- 持续时间。
- 速率。
- 文件大小。
- 网络流量。
- 单位显示。

世界坐标、实体 ID、Epoch、协议值等应保持准确。

不得因为语言切换改变数值本身或统计语义。

## 15.7 Dynamic Text

支持：

- Interpolation。
- Pluralization。
- Dynamic Entity Counts。
- Dynamic Worker Counts。
- Runtime State。
- Permission Context。
- Parameterized Error Messages。

避免将句子拆成多个无法合理翻译的字符串片段。

不得通过简单字符串拼接生成语法错误的英文或中文。

---

# 16. Workstream K — Keymap and Command Palette Localization

复用现有统一 Action Registry。

每个 Action 应具备稳定 ID。

用户显示名称和描述通过 i18n Resource Key 获取。

切换语言时：

- Action ID 不变。
- Binding 不变。
- Context 不变。
- User-defined Keymap 不变。
- Permission 不变。

Command Palette 应支持当前界面语言搜索。

建议支持中英文术语及别名搜索。

例如：

搜索 AOI、Observer、观察者或兴趣区域，都可以发现相应操作。

快捷键帮助应完整本地化。

工具栏和 Tooltip 应展示真实当前绑定，而不是硬编码默认键位。

不得为中文界面重新实现一套快捷键。

---

# 17. Workstream L — Visual System and Component Consistency

统一现有 Studio UI 的视觉设计体系。

建立合理的：

- Design Tokens。
- Typography。
- Spacing。
- Semantic Colors。
- Border。
- Panel。
- Toolbar。
- Tabs。
- Form Controls。
- Data Table。
- Inspector。
- Status Indicator。
- Dialog。
- Notification。
- Empty State。
- Error State。
- Loading State。

避免不同工作空间各自采用完全不同的视觉语言。

保留专业开发者工具特征：

- 信息密度合理。
- 地图工作区域优先。
- 数据表格清晰。
- 可调整面板。
- 清晰视觉层级。
- 不依赖大量装饰卡片。
- 不滥用圆角、渐变和阴影。
- 暗色模式优先保持现有体验。

评估现有主题能力。

如已具备 Light Mode，应保持兼容。

不要为了视觉重构而无必要增加新的主题系统。

所有主要页面必须在中文和英文状态下检查：

- 文本溢出。
- 文本截断。
- 按钮宽度。
- 导航宽度。
- Tab 布局。
- Inspector 字段布局。
- 表格列宽。
- 图表标签。
- Tooltip。
- Dialog。
- 窗口缩放。

合理支持常见桌面分辨率，例如：

- 1280 × 720。
- 1440 × 900。
- 1920 × 1080。
- 更大桌面显示器。

Studio 是专业桌面 Web 工作台，不要求强行将复杂地图编辑体验压缩成完整手机端工具。

但较小窗口应有合理的面板折叠、滚动及可用状态。

---

# 18. Workstream M — Accessibility and Discoverability

提高功能可发现性和键盘可操作性。

实现或完善：

- 一致的 Tooltip。
- 清晰的操作说明。
- 可见键盘焦点。
- 合理 Tab Navigation。
- Accessible Labels。
- Keyboard Navigation。
- Escape 行为。
- 表单错误提示。
- 状态变化反馈。
- Context Menu。
- Command Palette。
- Keyboard Shortcut Reference。
- Reduced Motion，适用时。

重要功能不得仅能通过隐藏快捷键访问。

颜色不得作为唯一状态表达。

对专业术语提供简明说明。

新用户应能在不阅读完整引擎文档的情况下完成：

- 创建世界。
- 启动场景。
- 地图探索。
- 玩家选择。
- 玩家跟随。
- AOI 查看。
- 场景停止。

高级开发者仍应能够快速访问所有原有专业功能。

---

# 19. Mandatory End-to-End User Workflows

必须基于真实 Studio 和真实 Runtime 验证以下完整流程。

## Workflow A — First World

Home → Create Live World → Select Map → Select Scenario → Configure Scale → Launch → Live World Explorer。

验证用户无需在多个独立页面之间寻找启动入口。

## Workflow B — Player Exploration

World Explorer → Select Player → Follow → Player AOI → Inspect Observer → Observe Cross-cell Movement → Authority Handoff。

验证完整玩家观察过程不丢失上下文。

## Workflow C — Runtime Diagnosis

Select Player → Event Timeline → Related Handoff Event → Trace Explorer → Worker Metrics → Return to Player。

验证关联 ID 和时间范围自动传递。

## Workflow D — Infrastructure Investigation

Cluster Overview → Select Worker → Inspect Cells → Locate World Region → View Authority Distribution → Worker Metrics。

## Workflow E — Experiment

Scenario Library → Configure Experiment → Launch → Observe Progress → Assertions → Report → Repeat。

## Workflow F — Replay

Recording Library → Select Recording → Replay → Seek → Select Entity → Inspect Related Event。

## Workflow G — Administration

Select Instance → Select World → Select Authorized Operation → Review Impact → Confirm → Inspect Result → Audit。

## Workflow H — Language Switching

启动真实世界。

选中并跟随 Player。

切换到 Player AOI。

从英文切换为中文。

验证：

- Runtime 持续运行。
- Session 不变。
- Player Identity 不变。
- Camera 不变。
- Follow 保持。
- Player AOI 保持。
- Membership 正确更新。
- 界面文本正确切换。
- 快捷键保持有效。

随后进入 Diagnostics 和 Experiments。

再次切换语言。

确认当前工作上下文和运行任务不会丢失。

刷新浏览器后验证语言偏好能够恢复。

以上流程必须通过真实浏览器操作完成，不能仅调用底层 API 来代替界面验收。

---

# 20. Automated Test Strategy

## Information Architecture Tests

验证：

- 一级导航。
- 二级导航。
- 页面路由。
- Breadcrumb。
- Context-aware Navigation。
- Deep Links。
- Legacy Route Compatibility。
- Back / Forward。
- Permission-aware Navigation。
- Capability-aware Navigation。

## Context Tests

验证：

- World Selection Persistence。
- Session Persistence。
- Entity Selection。
- Camera Persistence。
- Observer Context。
- Time Range。
- Cross-workspace Navigation。
- Cross-world Isolation。
- Invalid Context Handling。

## Internationalization Tests

验证：

- zh-CN Resource Coverage。
- en-US Resource Coverage。
- Missing Translation Keys。
- Unused Keys。
- Interpolation Parameters。
- Fallback Behavior。
- Pluralization。
- Locale Persistence。
- Runtime Locale Switching。
- Error Code Mapping。
- Localized Formatting。
- Terminology Consistency。

建立自动资源校验工具。

防止新增页面未提供对应翻译。

防止正式页面直接显示原始 Translation Key。

合理识别不应翻译的技术标识和用户数据，避免错误统计翻译覆盖率。

## Interaction Tests

验证：

- Action Registry。
- Keymap。
- Command Palette。
- Text Input Isolation。
- Modal Context。
- World Navigation。
- Inspector。
- Player AOI。
- Language Switching During Interaction。

## Browser E2E

对关键业务工作流程执行真实中英文双语言验收。

验证页面显示、导航、实际操作和 Runtime 行为。

不要仅通过翻译资源文件存在来判断国际化已经完成。

## Visual Regression

针对主要页面建立中英文截图或适当的视觉回归机制。

检查：

- 布局溢出。
- 文本截断。
- 面板重叠。
- 错误状态。
- 表格。
- Dialog。
- World Explorer。
- Launcher。
- Inspector。
- Settings。
- Command Palette。

所有截图应明确数据来源。

真实世界运行截图必须来自实际 Runtime。

## Existing Regression

运行当前适用的：

```bash
make verify
make studio-test
make studio-e2e
go test -race -short ./...
go vet ./...
```

保留此前所有强制验收。

不得为了通过 UI 重构测试而删除原有功能测试。

---

# 21. Performance Requirements

界面重构和国际化不能引入明显运行性能回归。

重点检查：

- Application Shell Render。
- Workspace Navigation。
- Locale Switching。
- Translation Lookup。
- React Commit。
- Map Rendering。
- Camera Movement。
- High-frequency Entity Updates。
- Player AOI Update。
- Context Store Updates。
- Event Timeline。
- Memory Growth。

语言切换不能导致：

- 全部 Runtime Subscription 重建。
- Worker 重启。
- Camera Renderer 重建。
- 不必要的 PixiJS GPU Resource 重建。
- 重复事件监听器。
- 重复连接。
- 运行任务取消。

允许语言相关 UI 正常重新渲染。

应将高频地图渲染状态与低频语言及导航状态合理隔离。

保持已有大型世界聚合和详细视口性能预算。

---

# 22. Implementation Dependency Graph

建议按照以下顺序实施：

```text
Stage 0
Existing UX Audit
Page Inventory
Workflow Analysis
Baseline Screenshots
        |
        v
Stage 1
Information Architecture
Route Design
Workspace Context
Design System
        |
        v
Stage 2
Application Shell
Primary / Secondary Navigation
Breadcrumb
Context-aware Navigation
        |
        v
Stage 3
Home
World Creation Workflow
Live World Workspace
Player-centric Workflow
        |
        v
Stage 4
Infrastructure
Diagnostics
Experiments
Recordings
Administration
        |
        v
Stage 5
Internationalization Foundation
Terminology
Translation Resources
Locale Switching
        |
        v
Stage 6
Complete Translation Coverage
Keymap Localization
Error Localization
Formatting
        |
        v
Stage 7
Interaction Polish
Accessibility
Visual Consistency
Performance
        |
        v
Stage 8
Dual-language Browser E2E
Real Runtime Acceptance
Regression Tests
Final Review
```

国际化资源基础设施可以在 Stage 1 开始建设，并贯穿后续页面重构。

不要等所有页面重构完成后，再通过大量字符串替换补做国际化。

先形成一个完整垂直切片：

首页 → 创建世界 → 实时地图 → 玩家跟随 → Player AOI → 中英文切换。

随后迁移其他工作空间。

---

# 23. Engineering Rules

必须遵守：

1. 优先复用现有 Studio 功能。
2. 不重复实现 Runtime。
3. 不重复实现 Management API。
4. 不重写已有地图渲染系统。
5. 不破坏现有 Live World Session。
6. 不破坏已有 AOI 和 Authority 语义。
7. 不破坏 Hierarchical LOD。
8. 不破坏现有性能预算。
9. 不创建重复的 Action Registry。
10. 不维护两套中英文页面。
11. 不通过机器翻译替代正式国际化。
12. 不使用随机数据冒充真实状态。
13. 不创建无实际功能的空页面。
14. 不用重新命名菜单冒充完整流程重构。
15. 不删除已有专业能力。
16. 不绕过权限体系。
17. 不绕过生产安全边界。
18. 不覆盖用户已有修改。
19. 不删除测试以获得通过。
20. 不擅自 Git Push 或发布版本。

重要架构和交互决策应记录原因、替代方案和影响范围。

---

# 24. Persistent Documentation

建立独立实施记录。

建议：

```text
docs/studio/goals/
└── ux-architecture-and-i18n.md

docs/studio/ux-architecture/
├── capability-audit.md
├── information-architecture.md
├── user-workflows.md
├── navigation-model.md
├── workspace-context.md
├── design-system.md
├── interaction-guidelines.md
├── internationalization.md
├── terminology-glossary.md
├── translation-guide.md
├── implementation-status.md
├── acceptance-matrix.md
├── verification-evidence.md
└── final-delivery-report.md
```

根据实际仓库结构调整。

更新 Studio 中英文用户指南、相关 README 和适用 AGENTS.md。

建立翻译贡献指南。

未来增加新的工作空间、Action、Tooltip、错误提示或场景时，必须按照国际化规范实现。

---

# 25. Definition of Done

## Information Architecture

- [ ] 一级业务导航清晰。
- [ ] 二级导航合理。
- [ ] Home。
- [ ] World。
- [ ] Infrastructure。
- [ ] Diagnostics。
- [ ] Experiments。
- [ ] Recordings。
- [ ] Administration。
- [ ] Settings。
- [ ] 原有全部专业功能拥有合理访问入口。
- [ ] 不存在无功能占位页面。

## User Experience

- [ ] Quick Start。
- [ ] 清晰的世界创建流程。
- [ ] 实时世界工作空间。
- [ ] Player-centric Workflow。
- [ ] Contextual Inspector。
- [ ] 自然的 AOI 观察流程。
- [ ] 跨页面上下文联动。
- [ ] 统一实验执行流程。
- [ ] 统一管理操作流程。
- [ ] 可发现的错误恢复路径。
- [ ] 清晰的高级配置。
- [ ] Command Palette。
- [ ] Keymap。
- [ ] 专业视觉一致性。

## Internationalization

- [ ] 正式 i18n 基础设施。
- [ ] zh-CN。
- [ ] en-US。
- [ ] 全局语言切换。
- [ ] 即时切换。
- [ ] 语言偏好持久化。
- [ ] 完整 UI 翻译覆盖。
- [ ] 中英文技术术语表。
- [ ] Tooltip 翻译。
- [ ] Error Code 本地化。
- [ ] 图表和指标说明翻译。
- [ ] 场景说明翻译。
- [ ] Command Palette 翻译。
- [ ] 快捷键帮助翻译。
- [ ] Locale-aware Formatting。
- [ ] 翻译资源自动校验。
- [ ] 中文和英文布局检查。

## Runtime Continuity

- [ ] 切换工作空间不停止世界。
- [ ] 语言切换不停止世界。
- [ ] 当前 Session 保持。
- [ ] 当前 Player 保持。
- [ ] Camera 保持。
- [ ] Follow 保持。
- [ ] Player AOI 保持。
- [ ] 实验执行保持。
- [ ] 真实运行状态保持。
- [ ] 不产生重复订阅。
- [ ] 不产生资源泄漏。

## Acceptance

- [ ] 所有原有功能无新增回归。
- [ ] 真实 Runtime 集成。
- [ ] 全部关键业务流程浏览器验收。
- [ ] 中文浏览器验收。
- [ ] 英文浏览器验收。
- [ ] 中英文实时切换验收。
- [ ] 常见桌面尺寸视觉检查。
- [ ] 性能回归检查。
- [ ] 安全权限检查。
- [ ] 完整用户文档。
- [ ] 完整验收矩阵。
- [ ] 真实测试证据。
- [ ] 最终交付报告。

只有全部强制需求具有真实实现及验收证据后，才能标记 Goal Completed。

---

# 26. Final Product Experience

最终用户打开 Studio，首先进入清晰的首页。

用户可以选择创建一个实时世界、连接现有世界、继续最近会话或运行实验。

创建世界时，通过简单流程选择地图、场景、Worker 和 Player 规模。

启动后自动进入 Live World Explorer。

世界地图占据主要工作空间。

用户可以自然地缩放、平移、选择玩家、跟随玩家、查看 Player AOI、观察权威迁移。

当发现异常时，可以从当前实体直接进入相关事件、Trace 和 Worker 指标。

当需要测试时，可以进入 Experiments，选择场景并按照统一流程执行。

需要查看历史问题时，可以进入 Recordings。

需要执行生产管理时，可以进入独立的 Administration，并受到正式授权、确认及审计约束。

整个 Studio 拥有统一的导航、上下文、操作习惯、视觉体系及键盘映射。

用户可以随时在简体中文和英文之间切换。

语言切换不会改变正在运行的世界，也不会丢失当前玩家、摄像机、AOI、实验或诊断上下文。

最终界面应该让第一次接触 WorldFabric 的用户能够快速开始，也让资深引擎开发者能够高效完成复杂诊断任务。

Studio 的功能可以非常强大，但使用流程必须清晰。

---

# 27. Start Execution

现在开始执行。

首先实际启动并审计当前 Studio。

建立完整页面清单、业务域划分、现状截图、核心用户流程及验收矩阵。

保存本实施契约。

建立统一信息架构、Application Shell、Workspace Context 和国际化基础设施。

优先完成首页、世界启动流程、Live World Explorer、Player-centric Workflow 和中英文切换的完整垂直切片。

随后迁移及完善 Infrastructure、Diagnostics、Experiments、Recordings、Administration 和 Settings。

完成全部翻译覆盖、术语规范、视觉一致性、上下文联动、快捷键、本地化错误提示和性能优化。

实际运行真实 Runtime。

使用真实浏览器验证所有主要业务流程及中英文切换。

执行原有测试、新增测试、安全检查和性能回归检查。

持续修复问题，更新验收矩阵及实施状态。

不要只提供设计方案。

不要只修改导航名称。

不要只翻译几个按钮。

不要在 UI 视觉效果完成后提前宣布 Goal Completed。

最终交付：

**WorldFabric Studio — A Workflow-oriented, Intuitive, Bilingual Developer Workspace for Distributed Game Worlds.**

始终牢记：

**Complex Engine. Simple Workflow.**

**Powerful Capabilities. Clear Navigation.**

**One Studio. Multiple Languages.**

**Make the Studio Easy to Understand, Easy to Explore, and Easy to Operate.**
