# WorldFabric Studio — Interactive World Exploration & Large-scale Observation Goal

## 0. Goal Activation

本任务是 WorldFabric Studio 下一阶段的持续工程建设目标。

将本完整实施契约保存至：

```text
docs/studio/goals/interactive-world-observation.md
```

如果当前 Codex 支持持久化 Goal，则建立并激活以下目标：

```text
/goal 完整实施 docs/studio/goals/interactive-world-observation.md 定义的 Interactive AOI & Observer Configuration、Large-scale Hierarchical World Observation 和 Studio Interaction & Keymap 三个专项。建立正式、可复用的 Runtime 和 Management API 能力，实现真实引擎驱动的交互式 AOI 编辑、服务端多级空间聚合、端到端 LOD、超大地图探索和专业工作台键盘映射。持续完成实现、真实 Runtime 集成、性能验证、浏览器 E2E、安全测试和文档建设，以专项验收矩阵及真实测试证据作为完成依据。不得以静态 UI、前端模拟、部分实现或未验证的性能声明代替完成。
```

完整工程范围以本文为准。

如果当前 Agent 无法直接激活 Goal，则保存本文、开始实施，并提供上述激活命令。

不得仅完成设计文档后停止。

---

# 1. Role and Mission

你是一名资深分布式游戏引擎架构师、空间索引工程师、实时渲染工程师、全栈开发工程师、游戏编辑器交互设计师及性能工程师。

当前项目：

WorldFabric

https://github.com/YSU007/WorldFabric

WorldFabric Studio 是 WorldFabric 官方可视化开发、调试、测试、诊断和运行管理工作台。

此前已经完成 Developer Platform 的主要建设，包括 Management Interface、World Explorer、Entity Inspector、原生事件、Trace、Profiler、Scenario Framework、Test Lab、Chaos Lab、Load Lab、Replay、CLI 和受控生产管理。

本轮不是重新建设 Studio，也不是继续增加相互孤立的工具页面。

本轮任务是深化 Studio 最核心的能力：世界观察与交互。

实现三个相互协作的工程专项：

1. Interactive AOI & Observer Configuration。
2. Large-scale Hierarchical World Observation。
3. Studio Interaction, Navigation & Keymap System。

最终使 Studio 具备专业游戏引擎编辑器级别的世界探索、观察配置和高效操作体验。

---

# 2. Product Vision

此前 WorldFabric Studio 的核心理念是：

- Make the World Visible.
- Make the Authority Visible.
- Make the Failure Visible.
- Make the Engine Explainable.
- Make the Engine Verifiable.
- Make the Engine Operable.

本阶段增加三个目标：

**Make the World Explorable.**

让开发者能够从全世界尺度连续缩放到单个实体尺度，在超大地图中自然地探索、定位和分析运行状态。

**Make Observation Configurable.**

让开发者能够配置真实 Observer 的观察策略，并直观理解 AOI 参数对实体可见性、Ghost、网络同步及引擎负载的影响。

**Make the Studio Effortless to Operate.**

让开发者通过一致、符合习惯、可自定义的鼠标和键盘操作，高效使用 Studio，而不是反复点击复杂工具栏。

Studio 不应该仅仅是显示引擎状态的 Dashboard。

它应该具有类似成熟游戏引擎编辑器的操作体验，同时保留分布式系统开发工具的严谨性。

---

# 3. Repository Discovery and Existing Baseline

实施之前重新审计当前工作区。

阅读：

- AGENTS.md 及适用子目录规范。
- 当前 Git 状态及已有未提交修改。
- README 和 README.zh-CN.md。
- Studio 架构文档。
- Management API 文档。
- COMPLETION_GOAL.md。
- acceptance-matrix.md。
- implementation-status.md。
- final-delivery-report.md。
- performance-budget.md。
- verification-evidence.md。
- 现有 ADR。
- engine/world。
- 空间索引、Chunk 和 Cell 实现。
- AOI、Observer、Visibility、Ghost 实现。
- MMO 和 SLG Profile。
- Local Adapter 和 Mesh Adapter。
- Management API。
- Studio Server。
- Studio Web。
- PixiJS Renderer。
- Camera 和 Viewport Subscription。
- Load Lab 和 Mesh Load Lab。
- 前端状态管理。
- 现有快捷键、鼠标和输入事件处理。
- Benchmark、集成测试及浏览器 E2E。

以下是此前仓库审查得到的参考信息，不得未经验证直接作为当前事实。

## 3.1 AOI Existing Baseline

此前观察到：

- Studio 已支持 AOI 可视化。
- 已支持玩家实际可见实体展示。
- 已支持 Observer Enter / Leave 事件。
- Load Lab 支持 AOI Radius 配置。
- Mesh Load Lab 支持 AOI Radius 配置。
- MMO Profile 存在 AOIRadius、AOIHysteresis、AOIMaxEntities 和 Visibility 配置。
- Observer.Pull 和 Observer.Resync 支持不同 Region。
- 尚未发现完整的实时 Observer 配置编辑能力。
- 尚未发现正式的地图 AOI Gizmo。
- 尚未发现完整的 Observer-level Override。

## 3.2 World Observation Existing Baseline

此前观察到：

- 已有百万实体单进程世界专项实验。
- 已有十万实体多 Worker 观测实验。
- 已有万实体实时宽视口浏览器实验。
- Standard Snapshot 单页容量约为 512。
- Expanded Viewport 容量约为 1,024。
- Wide Viewport 容量约为 10,000。
- 已有 Viewport Subscription。
- 已有空间索引。
- 已有 Chunk Density Overview。
- 已有前端渲染 LOD。
- 已有 GPU 加速实体渲染。
- 已有紧凑 Delta 协议。
- 尚未确认完整的服务端多层级空间聚合。
- 尚未确认全世界精确密度概览。
- 尚未确认端到端自动 LOD 切换。
- 尚未明确验证最大地图尺寸、坐标精度及摄像机极限。

## 3.3 Interaction Existing Baseline

审计现有：

- 鼠标选择。
- 框选。
- 地图平移。
- 滚轮缩放。
- 实体跟随。
- 场景游戏输入。
- 键盘快捷键。
- 焦点管理。
- Inspector 输入控件。
- 面板布局。
- 操作冲突。
- 本地偏好设置。

识别当前操作体验不一致、重复监听、快捷键冲突和不易发现的功能。

## 3.4 Audit Requirements

每项能力必须标记：

- Implemented and Verified。
- Implemented but Unverified。
- Partially Implemented。
- Missing。
- Unsupported。
- Blocked。

已正确实现并通过验证的能力不得重复开发。

当前实际源码优先于历史审查结果。

---

# 4. Mandatory Architecture Principles

## 4.1 Runtime as Source of Truth

Runtime 是真实世界状态的唯一权威来源。

Studio 不得自行实现或伪造：

- AOI 可见性。
- Observer Membership。
- Entity Authority。
- Ghost Replication。
- Fog of War。
- Runtime Entity Count。
- 服务端世界密度。
- Authority Distribution。
- 实际网络流量。
- 游戏命令执行结果。

前端允许进行视觉预览、摄像机计算、插值、渲染裁剪和非权威聚合。

但必须明确区分预览结果与 Runtime 实际结果。

## 4.2 Runtime Independence

Runtime 不依赖 Studio、浏览器、键盘映射或前端渲染协议。

新增 Observer 和 Spatial Aggregation 能力必须具备脱离 Studio 独立使用的价值。

## 4.3 Management Interface Independence

Management API 是正式、版本化的引擎访问契约。

Studio、wfctl、Scenario Framework、CI 和第三方工具必须能够复用新增能力。

不得建设仅能被 Studio 页面使用的临时接口。

## 4.4 Observation and Control Separation

必须明确区分：

- Game API。
- Management API。
- Studio API。
- Runtime Player Observer。
- Management Debug Observer。
- Studio Camera Viewport。

移动 Studio 摄像机不得修改真实玩家 AOI。

修改调试 Observer 不得改变玩家实际游戏状态。

修改真实玩家 Observer 必须经过 Profile Policy 和正式授权。

## 4.5 Capability-driven Architecture

不同 Profile、Runtime Mode、部署方式和权限范围可能支持不同 Observer、Shape、LOD 和配置能力。

必须通过 Capability Discovery 表达差异。

不得假设所有 Runtime 支持完全相同的行为。

## 4.6 Production Safety

Production 默认只读。

AOI 修改、Observer 创建、高成本聚合查询、详细视口订阅和其他管理行为必须受服务端权限及资源预算约束。

不得为了提高易用性而放宽现有安全边界。

## 4.7 Incremental Delivery

优先复用现有空间索引、Management Interface、渲染系统和观测协议。

不要无必要地更换前端框架、重写整个 Runtime 或引入额外分布式数据库。

---

# 5. Target Architecture

```text
+------------------------------------------------------+
|                 WorldFabric Studio                   |
|                                                      |
| World Explorer       AOI / Observer Inspector        |
| Camera Navigation    Hierarchical World Overview     |
| Entity Inspector     Layer Management                |
| Command Palette      Keymap Editor                   |
+------------------------------------------------------+
                          |
+------------------------------------------------------+
|             Studio Interaction Layer                 |
|                                                      |
| Input Router          Action Registry                |
| Keymap Resolver       Focus Management               |
| Camera Controller     Selection Controller           |
| Gizmo Controller      Interaction Context            |
+------------------------------------------------------+
                          |
+------------------------------------------------------+
|                 Studio Server                        |
|                                                      |
| Observer Configuration Bridge                        |
| Hierarchical Observation Subscription                |
| Tile Cache / Stream Aggregation                      |
| Capability / Authorization                           |
+------------------------------------------------------+
                          |
+------------------------------------------------------+
|              Management Interface                    |
|                                                      |
| Observer Inspection API                              |
| Observer Configuration API                           |
| Spatial Aggregate Query API                          |
| Hierarchical Tile Subscription API                   |
| Detailed Entity Observation API                      |
+------------------------------------------------------+
                          |
+------------------------------------------------------+
|                WorldFabric Runtime                   |
|                                                      |
| Observer Policies     AOI / Visibility                |
| World / Space         Spatial Index                  |
| Chunk / Cell          Spatial Aggregation            |
| Authority / Ghost     Runtime Events                 |
+------------------------------------------------------+
```

CLI、CI 和第三方工具应通过正式 Management Interface 复用 Observer 配置及分层世界观测能力。

Studio 是消费者，不是引擎状态的所有者。

---

# 6. Workstream A — Interactive AOI & Observer Configuration

## 6.1 Objective

实现正式的、真实 Runtime 驱动的交互式 AOI 配置能力。

开发者应能够：

- 检查当前 Observer 的真实配置。
- 查看其实际观察区域。
- 查看真实可见实体集合。
- 动态调整 AOI 参数。
- 查看调整前后的 Enter / Leave。
- 理解 Hysteresis 的实际行为。
- 检查 Ghost 及同步成本。
- 比较不同 Observer 的观察结果。
- 保存可重复执行的 AOI 实验。
- 通过 CLI 或 CI 验证 Observer 配置。

该功能不能只是前端增加一个 Radius Slider。

必须建立正式 Observer Configuration 模型和访问契约。

---

## 6.2 Observer Configuration Model

明确区分以下配置层级。

### Profile Defaults

Profile 默认观察策略。

例如：

- Default AOI Radius。
- Default Hysteresis。
- Default Max Entities。
- Default Visibility Policy。
- Default Update Interval。

### Observer Override

特定 Observer 的独立配置。

允许在 Profile Policy 许可范围内覆盖默认属性。

必须明确：

- Override 是否存在。
- 哪些字段继承 Profile。
- 哪些字段被覆盖。
- 最终生效配置。
- 配置版本。
- 配置来源。
- 配置生命周期。

### Debug Observer

用于开发和诊断的独立观察者。

不得隐式修改真实玩家 Observer。

### Studio Viewport

用于管理工具地图观察的空间视口。

它不是 Runtime Player AOI。

不得将其与游戏可见性混用。

---

## 6.3 Supported Observer Properties

根据当前 Runtime 能力，建立可扩展配置模型。

目标属性包括：

| Property | Semantics |
|---|---|
| Observer ID | 唯一观察者标识 |
| Observer Type | Player / Debug / Management 等 |
| Target Entity | 观察目标实体 |
| Anchor | Entity-relative / World-position |
| Shape | Circle / Rectangle |
| Radius | 圆形观察半径 |
| Width | 矩形宽度 |
| Height | 矩形高度 |
| Offset | 相对观察目标的位置偏移 |
| Hysteresis | 视野边界迟滞 |
| Max Entities | 最大可见实体数 |
| Visibility Policy | 实际 Profile 可见性策略 |
| Update Interval | 观察更新间隔 |
| Enabled | 是否启用观察 |
| Configuration Scope | 默认、覆盖或临时配置 |
| Configuration Revision | 配置版本 |

仅在 Runtime 存在正确语义时提供对应字段。

对于尚未支持但合理的 Observer 属性，应评估并实现必要的最小 Runtime 扩展。

不得为了 UI 完整而随意引入无明确语义的属性。

例如，矩形 Hysteresis 应明确其边界扩张规则，不得直接套用圆形距离公式。

---

## 6.4 Runtime Observer Configuration

实现必要的正式 Runtime 能力：

- Observer 创建。
- Observer 查询。
- Observer 配置更新。
- Observer 启用和禁用。
- Observer 生命周期管理。
- Profile Default Resolution。
- Observer Override。
- Reset to Defaults。
- Effective Configuration。
- Configuration Validation。
- Configuration Revision。
- Atomic Configuration Update。
- Observer Membership Reconciliation。
- Observer Resync。

配置更新必须在正确的 Runtime 执行上下文或同步边界内完成。

不得直接由 Management HTTP Handler 无保护地修改运行时内部字段。

配置变化需要正确处理：

- 已可见实体。
- 新进入实体。
- 离开实体。
- Hysteresis Membership。
- Max Entities 限制。
- Visibility Policy。
- Ghost 依赖。
- Pending Observation Delta。
- Observer Resync。
- 跨 Cell 观察。
- 适用的跨 Worker 观察。

明确配置是否属于：

- 临时会话状态。
- 持久化玩家配置。
- Runtime Observer 状态。
- Profile 默认配置。
- Sandbox Experiment 配置。

不得默认将临时调试配置写入持久化玩家数据。

明确节点重启、权威迁移、会话重连后配置是否保留及其原因。

---

## 6.5 Management Observer API

建立正式版本化接口。

建议能力：

```text
ListObservers
InspectObserver
GetObserverConfiguration
GetEffectiveObserverConfiguration
CreateDebugObserver
UpdateObserverConfiguration
ResetObserverConfiguration
EnableObserver
DisableObserver
RemoveDebugObserver
GetObserverMembership
GetObserverDiagnostics
SubscribeObserverChanges
```

REST 路径、Go Interface 和数据结构应遵循当前 Management API 规范。

不得机械复制建议名称。

配置更新应支持：

- 参数校验。
- 权限校验。
- Profile Policy Validation。
- 配置版本检查。
- Optimistic Concurrency Control。
- 明确执行结果。
- 适用的幂等请求。
- 操作审计。
- 失败原因。
- Capability Discovery。

多个开发者同时修改同一个 Observer 时，不允许静默覆盖较新的配置。

更新返回值必须包含 Runtime 实际接受的生效配置，而不是简单回显请求。

---

## 6.6 Observer Lifecycle Events

复用已有 Native Runtime Event Stream。

根据实际语义增加：

```text
observer.created
observer.configuration.changed
observer.configuration.rejected
observer.enabled
observer.disabled
observer.removed
observer.membership.changed
observer.enter
observer.leave
observer.resync
```

事件应能够关联：

- ObserverID。
- TargetEntityID。
- WorldID。
- SpaceID。
- WorkerID。
- ConfigurationRevision。
- PreviousConfiguration。
- EffectiveConfiguration。
- CorrelationID。
- TraceID。
- OperationID。

高频 Membership Change 事件应遵守现有采样、缓冲、背压和性能策略。

不得通过无界事件流阻塞 Runtime。

---

## 6.7 AOI / Observer Inspector

在 Entity Inspector 和 World Explorer 中提供正式 AOI / Observer 检查及编辑能力。

不要假设 Entity 和 Observer 存在一对一关系。

需要支持：

- 查询实体关联的 Observer。
- 选择不同 Observer。
- 搜索 Observer。
- 显示 Observer 类型。
- 显示实际所属 World 和 Space。
- 显示目标实体。
- 显示所在 Worker。
- 显示 Profile Defaults。
- 显示 Observer Overrides。
- 显示 Effective Configuration。
- 编辑允许修改的属性。
- Reset to Defaults。
- Apply。
- Cancel。
- Undo / Redo，适用时通过合法配置更新实现。
- 配置冲突提示。
- 权限限制提示。
- 不支持原因。
- 配置变更历史。

界面示意：

```text
AOI / Observer Inspector

Observer: player-observer-1024
Target: Entity #1024
Type: Player
Scope: Observer Override
Revision: 18

Shape              Circle
Radius             18.0
Hysteresis          3.0
Max Entities        128
Update Interval     50ms
Visibility Policy   Profile Default
Enabled             Yes

Visible Entities    42
Enter / sec          12
Leave / sec           8
Update / sec         30

[Reset Defaults] [Cancel] [Apply]
```

所有运行指标必须来自真实数据。

无法获取时显示 Unavailable。

不要使用静态示例指标冒充运行结果。

---

## 6.8 Interactive AOI Gizmo

实现地图上的交互式 AOI 编辑 Gizmo。

支持：

- 圆形 AOI 边界。
- 矩形 AOI 边界。
- Hysteresis 外圈。
- Observer Anchor。
- Radius Handles。
- Width / Height Handles。
- Offset Handle。
- 数值输入。
- 地图拖动编辑。
- 精细调整。
- 可配置步长。
- 单位显示。
- 编辑预览。
- 提交或取消。

拖动 Gizmo 时，应优先更新本地视觉预览。

默认在拖动结束或明确 Apply 时向 Runtime 提交。

可提供受限的实时应用模式，但必须：

- Debounce。
- Throttle。
- 权限检查。
- 请求限流。
- 明确当前正在应用真实配置。
- 不产生无界控制请求。

必须明确区分：

- Preview AOI。
- Requested AOI。
- Effective Runtime AOI。

不得在 Runtime 尚未确认配置前，将预览区域标记为已生效。

---

## 6.9 AOI Visual Semantics

地图中至少区分：

- Observer Anchor。
- Enter Region。
- Hysteresis Region。
- Actual Visible Entities。
- Previously Visible Entities。
- Enter Events。
- Leave Events。
- Occluded / Filtered Entities，数据允许时。
- Ghost Replicas。
- Other Observers。
- Debug Observers。

Hysteresis 的真实语义：

新实体进入进入范围后才成为可见实体。

已经可见的实体可以在迟滞缓冲范围内保持可见。

超出实际退出范围后才离开。

不得仅根据前端距离计算推断真实 Membership。

Visibility Policy、Max Entities、权限限制和 Profile 规则可能影响实际可见集合。

以 Runtime 返回结果为准。

---

## 6.10 Multiple Observer Comparison

增加 Observer Comparison 能力。

支持选择多个 Observer 并比较：

- AOI Shape。
- Radius。
- Hysteresis。
- Visible Entity Count。
- Membership Intersection。
- Membership Difference。
- Enter / Leave Rate。
- Ghost Dependencies。
- 实际可获得的同步开销。

允许使用：

- 不同颜色的 AOI Overlay。
- 多观察者列表。
- 玩家视角切换。
- 调试视角切换。
- 并排视图或合理的对比模式。

必须区分同一世界中的不同观察者权限。

不能因为开启管理员对比视图而让玩家观察流获得额外数据。

---

## 6.11 AOI Experiment and Regression Scenarios

复用已有 Scenario Framework、Test Lab、Load Lab 和 wfctl。

增加场景：

1. Interactive Radius Adjustment。
2. Circle vs Rectangle。
3. Hysteresis Boundary。
4. Observer Max Entities。
5. Visibility Policy。
6. Multiple Observer Comparison。
7. Cross-cell AOI。
8. Cross-worker AOI。
9. Observer Configuration During Movement。
10. Observer Configuration During Authority Migration。
11. Observer Reconnect and Resync。
12. Concurrent Configuration Updates。
13. Unauthorized AOI Modification。
14. Observer Resource Cleanup。

所有场景使用真实 Runtime。

不得用前端几何计算替代 Runtime 断言。

---

# 7. Workstream B — Large-scale Hierarchical World Observation

## 7.1 Objective

将 Studio 从万实体级实时详细视口工具，升级为能够完整观察超大地图和百万至千万实体规模世界的分层世界管理工具。

核心问题不是让浏览器同时绘制全部世界实体。

核心问题是：

如何使观察成本主要取决于屏幕分辨率、当前视口、观察粒度和实际变化量，而不是简单地随整个世界的实体总数或地图面积线性增长。

必须建立真正的服务端空间聚合和端到端 LOD。

前端 LOD 只能解决绘制成本。

服务端 LOD 才能同时解决：

- 空间查询成本。
- Runtime 观测成本。
- 网络传输成本。
- Studio 聚合成本。
- 浏览器内存成本。
- GPU 渲染成本。

---

## 7.2 Hierarchical Observation Model

建立明确的分层观测模型。

建议逻辑层级：

| Level | Observation Granularity |
|---|---|
| LOD 0 | Global World Overview |
| LOD 1 | Large Region Aggregates |
| LOD 2 | Hierarchical Spatial Tiles |
| LOD 3 | Chunk / Local Aggregates |
| LOD 4 | Detailed Entity Observation |
| LOD 5 | Selected Entity Inspection |

这里的 LOD 是数据观测粒度，不仅是图标大小或渲染样式。

具体数值、层级数量和切换阈值根据实际架构设计。

允许不同层级独立订阅。

### Global World Overview

提供：

- World Bounds。
- World Entity Count。
- Active Entity Count。
- Worker Distribution。
- Cell Distribution。
- Authority Distribution。
- Entity Density。
- Cluster Health。
- 数据覆盖范围。
- 数据采样时间。

### Large Region Aggregates

提供：

- Region Bounds。
- Entity Count。
- Entity Type Distribution。
- Worker Distribution。
- Active Movers。
- Observer Distribution。
- Ghost Count，实际可获得时。
- Pending Timer Count，实际可获得时。
- 负载或热点信息。

### Hierarchical Spatial Tiles

提供多层级空间聚合。

允许按 Tile Level、Tile Coordinate 和 Bounds 查询。

### Chunk / Local Aggregates

提供与现有 Chunk、Cell、Space 可关联的区域统计。

### Detailed Entity Observation

复用和完善已有：

- Standard Snapshot。
- Expanded Viewport。
- Wide Viewport。
- Snapshot / Delta。
- Viewport Subscription。

### Selected Entity Inspection

对选中实体提供精确状态检查。

不应因为全局地图处于低 LOD，而无法检查特定实体的真实 Authority、Epoch、Components、Timer 和 Trace。

---

## 7.3 Server-side Spatial Aggregation

实现 Runtime 或正式观测基础设施中的服务端空间聚合。

首先评估：

- 现有 Chunk Index。
- 现有 Spatial Index。
- Cell Ownership。
- Entity Lifecycle。
- Entity Movement。
- Authority Migration。
- Ghost Replication。
- Worker-local Aggregation。
- Existing Metrics。

比较合理方案：

- 分层规则网格。
- Sparse Tile Pyramid。
- Quadtree。
- Hierarchical Chunk Aggregation。
- Hybrid Spatial Index。

根据 WorldFabric 当前架构选择适合方案并记录 ADR。

不要为了引入流行空间索引算法而重写已经正确工作的空间索引。

聚合系统必须适合：

- 大面积稀疏地图。
- 小面积高密度地图。
- 高速移动实体。
- Cell 边界附近实体。
- 跨 Worker 实体迁移。
- 多 World。
- 多 Space。
- 负坐标。
- 非正方形地图。
- 不规则空间边界，实际支持时。

禁止预先为整个超大地图分配全部空 Tile。

应采用稀疏结构、惰性创建或其他有界策略。

---

## 7.4 Tile Data Model

建立版本化空间 Tile 模型。

建议字段：

```text
InstanceID
WorldID
SpaceID

TileLevel
TileX
TileY
Bounds

TileRevision
SourceRevision
GeneratedAt
SampledAt

EntityCount
ActiveEntityCount
EntityTypeCounts
AuthorityDistribution
WorkerDistribution
ObserverCount
GhostCount

Coverage
Completeness
Consistency
Accuracy
Freshness
```

以上字段是设计候选。

实际返回内容必须与数据来源及语义相符。

必须明确区分：

- Logical Entity Count。
- Authoritative Entity Count。
- Ghost Replica Count。
- Loaded Entity Count。
- Visible Entity Count。
- Estimated Count。
- Partial Count。
- Exact Count。

不得将 Ghost 副本重复计入逻辑实体总数。

不得将当前前端已加载实体数量作为完整世界密度。

---

## 7.5 Aggregation Update Strategy

实现合理的增量聚合机制。

评估：

- Entity Created。
- Entity Removed。
- Entity Moved。
- Entity Type Changed。
- Authority Changed。
- Worker Changed。
- Tile Membership Changed。

尽量避免每次查询都扫描全部实体。

根据负载及一致性需求，选择：

- Incremental Updates。
- Batched Updates。
- Dirty Tile Tracking。
- Periodic Reconciliation。
- Lazy Aggregation。
- Asynchronous Materialization。

必须明确每种统计的实时性和一致性。

观测系统不得阻塞核心模拟线程。

不能为了追求完全实时聚合而使每个实体移动承担不可接受的多层级写放大。

应实际测量更新开销。

---

## 7.6 Distributed Aggregation Semantics

这是必须重点解决的正确性问题。

多 Worker 世界中的实体可能处于：

- Authority Handoff。
- Target Preparation。
- Forwarding。
- Ghost Replication。
- Worker Recovery。
- Epoch Change。
- Partial Availability。

聚合系统必须避免：

- 迁移过程中重复统计逻辑实体。
- 权威切换过程中错误删除实体。
- Ghost 被当作真实实体。
- 失联 Worker 被当作空区域。
- 不同 World 或 Space 数据混合。
- 过期 Tile 被误认为实时数据。

应基于实际 Authority、Epoch、版本及来源语义设计聚合。

如果无法提供全局事务一致性：

- 明确统计属于分布式采样。
- 明确采样窗口。
- 明确缺失 Worker。
- 明确 Coverage。
- 明确 Freshness。
- 明确是否精确或估计。

不要虚构全局统一 Tick。

不要通过隐藏不一致状态获得看似准确的地图。

需要建立定期校验和必要的 Reconciliation。

---

## 7.7 Management Hierarchical Observation API

建立标准化查询和订阅能力。

建议功能：

```text
GetWorldOverview
GetSpatialAggregationCapabilities
GetAvailableLODLevels
QuerySpatialTiles
GetSpatialTile
SubscribeSpatialTiles
SubscribeRegionAggregates
SubscribeDetailedViewport
InspectSpatialCoverage
```

支持：

- World / Space Filtering。
- Bounds Query。
- Tile Level。
- Zoom Hint。
- Entity Type Filtering。
- Worker Filtering。
- Authority Filtering。
- Pagination。
- Maximum Tiles。
- Query Budget。
- Response Size Limit。
- Timeout。
- Cancellation。
- Revision。
- Snapshot / Delta。
- Resync。
- Capability Discovery。

所有 API 均应能够脱离 Studio 独立使用。

wfctl 应能够获取 World Overview 和空间聚合结果。

不得让客户端必须先获取全世界详细实体才能生成聚合地图。

---

## 7.8 Hierarchical Subscription Protocol

建立端到端 LOD 订阅协议。

根据：

- Camera Bounds。
- Screen Resolution。
- Zoom Level。
- Current Entity Density。
- Render Budget。
- Network Budget。
- Management Query Budget。
- User-selected Layers。
- Runtime Capabilities。

决定当前需要的观测粒度。

支持：

- Aggregate-only Subscription。
- Tile Subscription。
- Mixed Aggregate + Detailed Entities。
- Detailed Entity Subscription。
- Selected Entity Subscription。

使用稳定标识、版本和订阅 Generation。

处理：

- 快速缩放。
- 快速拖动地图。
- 连续视口变化。
- 过期响应。
- Subscription Cancellation。
- Out-of-order Response。
- Duplicate Delta。
- Gap Detection。
- Reconnection。
- Resync。
- Backpressure。

旧摄像机请求的响应不能覆盖新摄像机状态。

不能因为用户快速移动地图而创建大量无法取消的后台查询。

---

## 7.9 LOD Transition

实现连续、稳定的 LOD 切换。

LOD 选择不仅依赖固定 Zoom 阈值，还应考虑：

- 实际屏幕空间覆盖。
- 实体密度。
- 当前返回数据规模。
- Runtime 数据预算。
- 浏览器性能。

引入合理的：

- LOD Hysteresis。
- Prefetch。
- Tile Cache。
- Subscription Debounce。
- Overscan。
- Transition State。
- Progressive Loading。

避免：

- 缩放阈值附近不断切换订阅。
- 地图闪烁。
- 聚合和实体被重复显示。
- 旧 Tile 与新详细实体产生错误叠加。
- 高频反复创建 GPU 资源。
- 在数据尚未到达时显示假空地图。

可以使用视觉过渡改善体验，但不能掩盖数据缺失和过期。

---

## 7.10 World Explorer Visual Layers

完善以下地图图层：

- World Bounds。
- Region。
- Cell。
- Chunk。
- Spatial Tiles。
- Entity Density。
- Entity Types。
- Active Movers。
- Authority Distribution。
- Worker Ownership。
- Ghost Density。
- Observer Density。
- AOI。
- Routes。
- Fog of War。
- Timer Hotspots。
- Load Hotspots。
- Coverage。
- Stale / Missing Regions。

不同 LOD 下图层应使用合理的数据来源和渲染方式。

例如：

远距离：

- 全世界轮廓。
- Worker / Cell 分布。
- 多级密度 Tile。
- 大范围热点。

中距离：

- Chunk 聚合。
- 区域实体分类。
- 重要实体，存在可靠选择策略时。

近距离：

- 真实详细实体。
- AOI。
- Ghost。
- Route。
- Authority。
- Entity Labels。

选中实体：

- 精确状态。
- Components。
- Authority。
- Epoch。
- Timer。
- Command。
- Events。
- Trace。

---

## 7.11 Large-coordinate Rendering

专项审计超大地图的坐标精度。

关注：

- Runtime 坐标类型。
- Spatial Index Coordinate。
- Chunk Coordinate。
- Tile Coordinate。
- JavaScript Number。
- GPU Float32。
- PixiJS Transform。
- Camera Precision。
- World-to-screen。
- Screen-to-world。
- Hit Testing。

实现适用的：

- Camera-relative Coordinates。
- Floating Origin。
- Local Tile Coordinates。
- Chunk-local Rendering。
- CPU 高精度世界坐标。
- GPU 局部坐标转换。

不得为了渲染精度修改 Runtime 权威世界坐标。

在超大世界坐标下，实体移动、框选、AOI Gizmo、点击命中和坐标显示必须保持正确。

同时检查：

- 正负坐标。
- 世界边缘。
- 非对称 Bounds。
- 极小缩放。
- 极大缩放。
- 坐标溢出。
- 无效坐标。
- NaN 和 Infinity。

---

## 7.12 Camera and Navigation

建立真正适合超大地图的 Camera 系统。

支持：

- Zoom to World。
- Zoom to Region。
- Zoom to Cell。
- Zoom to Chunk。
- Zoom to Selection。
- Focus Entity。
- Focus Coordinate。
- Follow Entity。
- Pan。
- Zoom Around Cursor。
- Smooth Zoom，可配置。
- Minimap Navigation。
- Camera Bookmarks。
- Go to Coordinate。
- Previous View。
- Next View。
- Reset Camera。

缩放范围应根据世界 Bounds、屏幕分辨率和允许的最小观察粒度动态计算。

不要简单依赖针对小 Demo 地图写死的 Zoom 最小值和最大值。

世界级视图应能够覆盖完整地图。

局部视图应能够精确检查单个实体。

---

## 7.13 World Overview Accuracy

全局世界概览必须能够正确表达：

- 全世界实体总数。
- 已覆盖区域。
- 未覆盖区域。
- 已加载 Tile。
- 未加载 Tile。
- 聚合级别。
- 数据采样时间。
- 数据新鲜度。
- 统计精度。
- 失联 Worker。

地图显示的密度应来自服务端全范围聚合，而不是当前详细视口中的实体子集。

如果由于权限或资源限制只能显示部分世界，应明确标记 Partial Coverage。

---

# 8. Workstream C — Studio Interaction, Navigation & Keymap System

## 8.1 Objective

建立专业、自然、易学习、可自定义的 Studio 操作体系。

操作体验参考：

- Unity Scene View。
- Unreal Engine Editor。
- Godot Editor。
- Blender。
- 专业地图工具。
- MMO / SLG 游戏地图。
- 成熟 IDE 的 Command Palette。

不要求复制任何产品的完整快捷键方案。

应根据 WorldFabric Studio 的 2D 世界观察及调试场景，设计合理默认操作。

键盘映射必须覆盖整个 Studio，而不是在各 React Component 中零散添加 keydown 监听器。

---

## 8.2 Input Architecture

建立统一输入架构。

```text
Keyboard / Mouse / Trackpad
             |
             v
       Input Router
             |
             v
      Context Resolver
             |
             v
       Keymap Resolver
             |
             v
        Action Registry
             |
             v
Camera / Selection / Inspector /
Gizmo / Workspace / Game Commands
```

各组件不应独立抢占全局键盘事件。

建立统一：

- Input Router。
- Action Registry。
- Keymap Registry。
- Context Resolver。
- Focus Manager。
- Pointer Interaction。
- Camera Actions。
- Selection Actions。
- Gizmo Actions。
- Workspace Actions。
- Game Input Actions。

---

## 8.3 Action Registry

所有 Studio 操作尽量注册为稳定 Action ID。

例如：

```text
camera.pan.up
camera.pan.down
camera.pan.left
camera.pan.right
camera.zoom.in
camera.zoom.out
camera.focus.selection
camera.fit.world
camera.follow.entity
camera.goto.coordinate

selection.clear
selection.focus
selection.inspect
selection.select.visible

aoi.edit.begin
aoi.edit.apply
aoi.edit.cancel
aoi.radius.increase
aoi.radius.decrease

layer.aoi.toggle
layer.cells.toggle
layer.chunks.toggle
layer.authority.toggle
layer.ghosts.toggle
layer.density.toggle

workspace.world.open
workspace.cluster.open
workspace.profiler.open
workspace.events.open
workspace.trace.open

studio.commandPalette.open
studio.shortcuts.open
studio.keymap.open
```

具体 Action ID 根据工程规范设计。

Action 应包含：

- Stable ID。
- Display Name。
- Description。
- Category。
- Default Binding。
- Context。
- Enabled Condition。
- Required Capability。
- Required Permission。
- Execute Handler。
- Repeat Policy。
- 是否需要确认。

菜单、工具栏、快捷键和 Command Palette 应调用相同 Action。

不要在多个入口中重复实现相同业务逻辑。

---

## 8.4 Input Contexts

必须支持上下文隔离。

至少建立：

### Global Context

全局导航、Command Palette、帮助和工作空间切换。

### World Explorer Context

地图移动、缩放、选择、定位及图层操作。

### Entity Inspector Context

实体检查、字段编辑及相关操作。

### AOI Edit Context

Gizmo 编辑、参数修改、提交和取消。

### Text Input Context

输入框、搜索框、文本区域及代码编辑。

### Modal Context

弹窗、确认窗口和对话框。

### Playground Game Input Context

真实游戏输入及玩家控制。

### Replay Context

播放、暂停、Seek 和播放速度。

### Timeline Context

事件选择、导航及过滤。

### Panel Focus Context

当前激活工作空间或面板的局部操作。

明确上下文优先级。

例如：

Modal > Text Editing > Active Tool > Game Input / Workspace > Global。

具体优先级根据交互设计调整。

必须防止：

- 在搜索框输入 WASD 时移动地图。
- 编辑 AOI 数值时意外控制玩家。
- 按 Space 输入文本时触发回放。
- 打开弹窗后底层场景仍响应快捷键。
- 按 Esc 取消 AOI 编辑时同时关闭其他面板。
- 同一个按键同时触发 Camera 和 Game Movement。

---

## 8.5 Default Mouse and Trackpad Mapping

设计符合 2D 编辑器和地图工具习惯的默认操作。

建议：

| Input | Action |
|---|---|
| Left Click | 选择实体或地图目标 |
| Shift + Left Click | 扩展选择 |
| Ctrl / Cmd + Left Click | 切换选中状态 |
| Left Drag on Empty Space | 框选 |
| Middle Mouse Drag | 地图平移 |
| Space + Left Drag | 地图平移 |
| Right Click | 上下文菜单 |
| Mouse Wheel | 以鼠标位置为中心缩放 |
| Trackpad Pinch | 地图缩放 |
| Trackpad Pan | 地图平移 |
| Double Click Entity | 定位并检查实体 |
| Drag AOI Handle | 编辑 AOI 预览 |

Playground 中存在右键行军、地图点击移动等游戏操作时，必须通过显式 Game Input Mode 或上下文区分。

不允许右键同时打开上下文菜单并发送行军命令。

需要支持：

- 无中键鼠标。
- 触控板。
- 高精度滚轮。
- 不同设备滚轮增量。
- Pointer Capture。
- 拖动阈值。
- 取消拖动。
- 浏览器窗口失焦。
- 指针离开画布。
- 设备切换。

---

## 8.6 Default Keyboard Mapping

以下为建议默认键位。

Agent 应在实际操作测试后进行合理调整，并记录冲突及决策。

### World Navigation

| Key | Action |
|---|---|
| W / A / S / D | 地图上、左、下、右平移 |
| Arrow Keys | 地图平移 |
| Shift + Movement | 加速平移 |
| Alt + Movement | 精细平移，适用时 |
| + / = | 放大 |
| - | 缩小 |
| F | Focus Selection |
| Home | Fit World |
| G | Go to Coordinate |
| T | Toggle Follow Selected Entity |
| Escape | 取消当前操作或清除选择 |

WASD 默认只在 World Explorer 导航上下文中控制摄像机。

在明确进入 Playground Game Input Mode 后，可以映射为真实玩家移动。

两种模式必须互斥。

### Selection and Inspection

| Key | Action |
|---|---|
| Ctrl / Cmd + A | 选中允许范围内已加载实体 |
| Escape | 清除选择 |
| Enter | 检查当前选中实体 |
| Shift + F | 聚焦当前选中集合 |

全选必须受到资源预算限制。

Ctrl / Cmd + A 不得隐式选择百万实体并触发百万次实体查询。

### AOI Editing

建议提供独立 AOI Edit Mode。

| Key | Action |
|---|---|
| E | 进入当前 Observer 的 AOI 编辑模式 |
| Enter | 提交当前有效预览 |
| Escape | 取消当前编辑 |
| [ | 减小 Radius 或当前有效尺寸 |
| ] | 增大 Radius 或当前有效尺寸 |
| Shift + [ / ] | 较大步长调整 |
| Alt + [ / ] | 精细步长调整 |

快捷键仅在 AOI Edit Context 生效。

必须经过真实权限和 Capability 检查。

禁止通过按键绕过 Apply 验证。

### Workspace and Global Actions

| Key | Action |
|---|---|
| Ctrl / Cmd + K | Command Palette |
| Ctrl / Cmd + Shift + P | Command Palette 备用入口 |
| ? | 快捷键帮助 |
| Shift + Escape | 退出当前特殊交互模式 |

工作空间切换键位应选择实际不会与浏览器常用快捷键冲突的组合。

不要强行占用浏览器标签页导航、刷新、地址栏或系统辅助功能快捷键。

### Replay

| Key | Action |
|---|---|
| Space | 播放 / 暂停 |
| Left / Right | 时间轴 Seek |
| Shift + Left / Right | 更大步长 Seek |

仅在 Replay Context 生效。

### Layer Shortcuts

通过 Action Registry 注册：

- Toggle AOI。
- Toggle Cell。
- Toggle Chunk。
- Toggle Authority。
- Toggle Ghost。
- Toggle Density。
- Toggle Routes。
- Toggle Labels。
- Toggle Tile Boundaries。

可提供便于记忆的快捷键序列，例如：

```text
L, A    Toggle AOI
L, C    Toggle Cells
L, H    Toggle Chunks
L, G    Toggle Ghosts
L, D    Toggle Density
```

快捷键序列必须具备：

- 超时。
- 取消。
- 上下文限制。
- 冲突检测。
- 清晰状态提示。

如果实现快捷键序列会导致不必要复杂性，可选择更合理的组合键或 Command Palette 搜索方案。

不要牺牲易用性来强行实现示例键位。

---

## 8.7 Keymap Configuration

实现正式可配置键盘映射。

支持：

- Default Keymap。
- User-defined Keymap。
- 修改快捷键。
- 移除快捷键。
- 一个 Action 的多个绑定。
- 恢复单项默认值。
- Reset All。
- 按 Action 搜索。
- 按快捷键搜索。
- 分类筛选。
- 冲突检测。
- Reserved Shortcut Detection。
- Context-aware Conflict Detection。
- Import。
- Export。
- Schema Version。
- 配置迁移。

配置采用适合当前 Studio 的用户偏好存储方式。

第一阶段可以使用安全、版本化的浏览器本地偏好存储。

不要将个人键盘配置混入真实 Runtime 世界数据。

不要为了偏好同步无必要引入额外数据库。

---

## 8.8 Keymap Presets

提供合理默认方案。

建议：

### Studio Default

适合大多数用户的 2D 世界编辑器操作。

### Strategy Navigation

适合 SLG 地图探索及军队观察。

### Developer / IDE

强调 Command Palette 和工作空间操作。

如实际验证有价值，可提供 Game-style Navigation。

不同 Preset 应复用相同 Action Registry。

不要为每种 Preset 重复实现输入逻辑。

不要引入大量仅名称不同、实际体验相同的预设。

---

## 8.9 Keyboard Mapping Semantics

正确处理：

- KeyboardEvent.code。
- KeyboardEvent.key。
- Modifier Keys。
- Platform Differences。
- Ctrl vs Cmd。
- Key Repeat。
- Key Down。
- Key Up。
- IME Composition。
- Non-US Keyboard Layout。
- Focus Loss。
- Window Blur。
- Browser Visibility Change。

物理方向控制和文本语义快捷键可能需要不同的匹配方式。

明确选择策略。

处理 macOS、Windows、Linux 的差异。

不能假设所有用户使用 QWERTY 键盘。

支持用户重绑定无法使用的快捷键。

在窗口失焦时必须清除持续移动的按键状态，避免摄像机或玩家继续移动。

---

## 8.10 Command Palette

实现统一 Command Palette。

支持：

- 搜索 Action。
- 按名称搜索。
- 按分类搜索。
- 按别名搜索。
- 显示快捷键。
- 显示当前可用状态。
- 显示禁用原因。
- 键盘选择。
- 执行 Action。
- 最近使用。
- 适用的上下文命令。

例如：

```text
Focus Selected Entity
Fit World
Go to Coordinate
Toggle AOI
Toggle Authority Layer
Open Trace Explorer
Create Debug Observer
Edit Observer Configuration
Open Keymap Settings
```

Command Palette 必须复用 Action Registry。

危险操作仍然需要正常授权及确认。

不得因为通过快捷键执行而绕过原有安全流程。

---

## 8.11 Interaction Mode Indicator

Studio 必须清晰表达当前操作模式。

例如：

```text
Explore Mode
Select Mode
AOI Edit Mode
Player Control Mode
Replay Mode
```

在状态栏或地图工具栏显示当前模式。

当进入会向真实 Runtime 发送玩家输入或配置更新的模式时，应有明确提示。

Esc 应优先退出当前特殊模式。

不得让用户在不知情的情况下因按 WASD 或点击地图而修改真实游戏状态。

Production 默认不能进入未授权的游戏输入或配置编辑模式。

---

## 8.12 Discoverability and Accessibility

快捷键不能成为唯一操作方式。

每个重要操作必须至少具备一个可发现的 UI 入口。

支持：

- Tooltip 中显示快捷键。
- 菜单中显示快捷键。
- 快捷键参考面板。
- 当前模式提示。
- Context Menu。
- Command Palette。
- Keymap Editor。
- 键盘焦点可见性。
- 合理 Tab Navigation。
- Escape Navigation。
- Accessible Labels。
- Reduced Motion。
- 可配置 Camera Speed。
- 可配置 Zoom Sensitivity。
- 可配置鼠标平移方向和灵敏度。

颜色不能作为唯一状态区分方式。

AOI、Ghost、Authority 和数据缺失等图层应通过形状、线型、标签或图例辅助区分。

---

## 8.13 Interaction Performance

持续键盘移动应使用合理的帧时间计算。

不要使摄像机移动速度依赖操作系统键盘重复频率。

高频 Camera 更新不应触发整个 React 工作台重新渲染。

Camera、Pointer、Selection 和 Gizmo 高频状态应与低频业务状态合理隔离。

复用当前 PixiJS Renderer。

避免：

- 重复全局事件监听器。
- 组件卸载后监听器未释放。
- 高频无效 React Render。
- 每个键盘事件触发网络请求。
- 地图拖动时无限创建订阅。
- 长按快捷键触发无界管理命令。
- 窗口失焦后继续移动。

---

# 9. Unified World Exploration Experience

三个 Workstream 必须形成统一交互闭环，而不是三个彼此独立的功能。

目标工作流程：

```text
Open Studio
     |
Connect to World
     |
Fit Entire World
     |
Observe Global Density and Worker Distribution
     |
Zoom into Region
     |
Inspect Hierarchical Tiles
     |
Zoom into Local Area
     |
Subscribe Detailed Entities
     |
Select Entity
     |
Inspect Observer
     |
Enter AOI Edit Mode
     |
Adjust AOI Gizmo
     |
Preview Configuration
     |
Apply to Runtime
     |
Observe Actual Enter / Leave
     |
Inspect Ghost / Authority Changes
     |
Open Related Events and Trace
     |
Compare Observation Cost
     |
Save Scenario / Run Regression Test
```

用户应能够：

1. 使用 Home 查看完整世界。
2. 使用鼠标缩放和平移探索地图。
3. 通过服务端密度聚合找到实体热点。
4. 放大后自动切换到详细实体数据。
5. 点击或搜索实体。
6. 使用 F 聚焦实体。
7. 使用 T 跟随移动实体。
8. 进入 AOI 编辑模式。
9. 拖动 Gizmo 或使用键盘精确调整。
10. 提交真实 Observer 配置。
11. 查看实际可见实体集合变化。
12. 比较 Enter / Leave、Ghost 和同步成本。
13. 在 Event Timeline 中查看配置事件。
14. 通过 Trace 分析相关 Runtime 操作。
15. 将当前配置及实验参数保存为可重复场景。
16. 通过 Test Lab 或 CLI 执行断言。

这是本轮最重要的端到端用户体验验收场景。

---

# 10. Studio UI and Layout

延续现有 Studio 专业工作台视觉体系。

不要重新制作一个独立 Dashboard。

建议布局：

```text
+-----------------------------------------------------------------+
| WorldFabric Studio | Connection | World | Mode | Command Palette |
+---------+-----------------------------------------+-------------+
| Layers  | World Toolbar / Camera / LOD / Search   | Inspector   |
|         +-----------------------------------------+             |
| World   |                                         | Entity      |
| Cells   |                                         | Authority   |
| Chunks  |              World Explorer             | Components  |
| Tiles   |                                         | Observer    |
| AOI     |        Aggregates / Entities / Gizmo    | AOI Config  |
| Ghosts  |                                         | Timers      |
| Density |                                         | Diagnostics |
|         |                              Minimap    |             |
+---------+-----------------------------------------+-------------+
| Events | Trace | Observer Changes | Performance | Experiment    |
+-----------------------------------------------------------------+
| Mode | Zoom | LOD | Coordinates | Coverage | Entities | FPS     |
+-----------------------------------------------------------------+
```

状态栏建议提供：

- Current Interaction Mode。
- Camera Position。
- Cursor World Coordinate。
- Zoom。
- Active LOD。
- Loaded Tiles。
- Detailed Visible Entities。
- World Entity Count。
- Data Coverage。
- Data Freshness。
- Actual Stream Traffic。
- Browser FPS 或真实可测量的帧回调指标。

明确区分指标语义。

不要将 FPS、Runtime Tick、网络更新频率混为一谈。

AOI Inspector 应嵌入现有实体与观察者检查流程。

Keymap Settings 应属于正式 Studio Preferences。

Spatial Aggregation 应属于 World Explorer 基础能力，而不是仅存在于 Load Lab 的特殊模式。

---

# 11. Performance and Scalability Targets

本阶段性能目标必须基于真实基准。

以下为研发目标和验收方向，不是当前仓库已经达到的性能声明。

## 11.1 World Entity Scale

| World Entities | Target |
|---:|---|
| 1,000 | 常规正确性及功能测试 |
| 10,000 | 实时观察及交互测试 |
| 100,000 | 分层聚合及详细视口测试 |
| 1,000,000 | 必须具备全局分层观测验证 |
| 10,000,000 | 高资源扩展目标及可选专项实验 |

百万实体全局观测不要求浏览器接收百万详细实体。

但必须能够通过服务端分层聚合正确表达整个世界的实体分布、数据覆盖及统计语义。

千万实体目标需要根据机器资源、Runtime 能力和实际基准进行验证。

没有实际运行证据时，只能标记为设计目标或未验证能力。

---

## 11.2 Map Coordinate Scale

建立地图尺寸专项验收。

建议至少覆盖：

| World Bounds Size | Verification |
|---|---|
| 1,000 × 1,000 | 常规地图 |
| 10,000 × 10,000 | 大型地图 |
| 100,000 × 100,000 | 超大地图 |
| 1,000,000 × 1,000,000 | 超大稀疏地图专项 |
| Large Offset Coordinates | 大坐标偏移精度 |
| Negative Coordinates | 负坐标 |
| Non-square Bounds | 非正方形地图 |

所有尺寸以世界坐标单位表示。

除非 Profile 明确规定，否则不要将世界坐标直接等同于米或平方公里。

例如：

1,000,000 × 1,000,000 的地图表示一万亿平方世界单位，不自动代表特定现实面积。

必须实际验证：

- World Initialization。
- Sparse Spatial Index。
- Tile Creation。
- Global Overview。
- Camera Fit。
- Zoom Range。
- Pan。
- Entity Selection。
- Coordinate Accuracy。
- AOI Gizmo。
- Detailed Viewport Query。

大面积稀疏地图不得因空白区域导致不可接受的空间分配或查询开销。

---

## 11.3 Detailed Entity Observation

必须保留并验证现有万实体级详细视口能力。

研发目标：

- 10,000 个详细实体：基线要求。
- 25,000 个详细实体：扩展性能实验。
- 50,000 个详细实体：可选高性能专项。

不要简单提高当前 API 实体上限。

任何上限调整都必须结合：

- Query Budget。
- Response Size。
- Browser Memory。
- GPU Rendering。
- Update Frequency。
- Network Throughput。
- Runtime Overhead。
- Security and Resource Limits。

优先实现端到端 LOD，再决定是否有必要提高详细实体上限。

---

## 11.4 Tile and Network Budget

为每个订阅建立明确预算。

根据实际基准设计：

- Maximum Active Tiles。
- Maximum Tile Response Size。
- Maximum Detailed Entities。
- Maximum Updates Per Second。
- Maximum Concurrent Queries。
- Tile Cache Capacity。
- Tile Cache Memory。
- Stream Buffer Capacity。

全世界聚合模式的网络流量应主要随实际返回 Tile 数量、统计字段和变化量增长。

不能随着世界实体总数简单线性增长。

使用相同摄像机覆盖范围和相同 LOD，比较：

- 十万实体。
- 百万实体。
- 可选千万实体。

记录实际查询、传输、渲染及资源成本。

---

## 11.5 Browser Performance

在现有支持的浏览器中测量：

- Frame Callback Rate。
- 实际可测量的显示帧性能。
- CPU Render Submission。
- GPU Render Time，可获得时。
- Main Thread Long Tasks。
- React Commit。
- Entity Update Cost。
- Tile Update Cost。
- Pointer Interaction Latency。
- Keyboard Navigation Latency。
- AOI Gizmo Drag Latency。
- Memory Growth。

目标是在参考硬件上保持流畅的地图探索和 AOI 编辑体验，合理追求约 60 FPS。

不能仅根据 requestAnimationFrame 回调频率宣称实际显示稳定达到 60 FPS。

必须记录测试硬件、浏览器、渲染后端、负载和测量方法。

---

## 11.6 Runtime Overhead

测量以下对照：

1. Runtime Only。
2. Runtime + Existing Management Observation。
3. Runtime + Hierarchical Aggregation Enabled。
4. Runtime + Global Overview Consumer。
5. Runtime + Detailed Viewport Consumer。
6. Runtime + Multiple Studio Consumers。
7. Runtime + Active AOI Configuration。
8. Runtime + Continuous Observer Updates。
9. Runtime + Frequent Camera Navigation。
10. Runtime + Combined Observation Workload。

记录：

- Tick Rate。
- Tick Duration。
- Tick Lag。
- Throughput。
- Query Latency P50 / P95 / P99。
- CPU。
- Memory。
- Goroutine。
- Allocation。
- Network Throughput。
- Aggregation Update Cost。
- Tile Generation Cost。
- Observer Membership Update Cost。

在 implementation 前建立基线。

根据真实数据制定性能预算和回归门槛。

不得通过降低状态正确性、减少真实负载、隐藏统计误差或修改测量口径来满足目标。

---

# 12. Security and Resource Governance

复用现有：

- Authentication。
- Authorization。
- RBAC。
- TLS / mTLS。
- Audit。
- Production Mode。
- Resource Limits。
- Capability Discovery。

新增能力必须建立明确权限。

建议区分：

```text
world.overview.read
world.tiles.read
world.entities.observe

observer.read
observer.debug.create
observer.debug.configure
observer.player.configure
observer.profile.configure
observer.remove

observation.high_cost
```

实际权限名称遵循现有安全规范。

必须验证：

- 未授权用户不能扩大真实玩家 AOI。
- 玩家不能通过 Studio Debug Observer 获得额外游戏权限。
- Viewer 无法执行配置修改。
- Production 默认只读。
- Debug Observer 创建受到资源限制。
- 超大空间范围查询受到预算限制。
- 快速缩放不会耗尽服务端资源。
- 高频配置修改受到限流。
- Tile Cache 不会跨权限范围错误共享数据。
- 不同 World、Space、Instance 数据不会混合。
- 快捷键无法绕过权限检查。
- Command Palette 无法绕过确认流程。

空间聚合本身也可能暴露不可见区域中的实体数量及位置分布。

因此必须将聚合数据纳入权限模型。

不能认为低 LOD 聚合数据天然不敏感。

---

# 13. Recording, Replay and Diagnostics Integration

新能力必须与已有工具链集成。

## 13.1 Recording

支持记录适用的：

- Observer Configuration Changes。
- Native Observer Events。
- Membership Changes。
- Spatial Aggregate Snapshots。
- Tile Deltas。
- Observation Coverage。
- Camera State。
- LOD Transition。
- User Interaction Metadata。

Camera 和键盘事件是否需要记录，应基于诊断和可重复性需求决定。

不要默认记录所有用户按键。

禁止记录文本输入中的敏感内容。

## 13.2 Replay

在 Observation Replay 中正确重放：

- AOI 区域。
- Observer 配置变化。
- 观察实体变化。
- 聚合 Tile 状态。
- 实际数据覆盖。
- 适用的 Camera Path。
- LOD 变化。

必须区分：

- Live Runtime。
- Recorded Observation。
- Deterministic Simulation Replay。
- Input Re-execution。

历史回放不允许向真实 Runtime 发送编辑命令。

## 13.3 Diagnostics

新增真实可观测指标：

- Active Debug Observers。
- Observer Configuration Updates。
- Observer Configuration Rejections。
- Membership Reconciliation Cost。
- Aggregation Update Cost。
- Active Spatial Tiles。
- Dirty Tiles。
- Tile Cache Hit / Miss。
- Tile Query Latency。
- Aggregation Lag。
- Aggregate Stream Bytes。
- Detailed Stream Bytes。
- Active Viewport Subscriptions。
- LOD Transition Counts。
- Cancelled Observation Queries。

按实际指标类型实现。

不得用前端估计值冒充 Runtime 指标。

---

# 14. CLI and Scenario Framework Integration

通过现有 wfctl 和 Scenario Framework 暴露新增能力。

建议命令：

```bash
wfctl observers list
wfctl observers inspect
wfctl observers create
wfctl observers configure
wfctl observers reset
wfctl observers remove

wfctl worlds overview
wfctl worlds tiles
wfctl worlds observe

wfctl scenarios run
wfctl benchmark run
```

具体命令根据当前 CLI 结构设计。

支持：

- JSON Output。
- Stable Exit Codes。
- Authentication。
- World / Space Selection。
- Configuration Validation。
- Timeout。
- Cancellation。
- Error Semantics。

场景框架应允许：

- 创建 Observer。
- 修改 Observer Configuration。
- 等待 Membership 变化。
- 断言可见实体集合。
- 查询空间聚合。
- 验证实体统计。
- 验证跨 Worker 迁移后的聚合。
- 验证 Tile Revision。
- 验证 Partial Coverage。
- 验证权限限制。
- 执行分级世界规模实验。

不需要浏览器即可运行 Runtime 正确性测试。

Studio E2E 另行验证 UI 和实际用户交互。

---

# 15. Suggested Module Organization

根据当前仓库实际目录调整。

建议逻辑模块：

```text
Runtime
├── observer configuration
├── observer policy
├── observer diagnostics
└── spatial aggregation
    ├── tile hierarchy
    ├── aggregate state
    ├── incremental updates
    ├── distributed reconciliation
    └── diagnostics

Management Interface
├── observer inspection
├── observer configuration
├── world overview
├── spatial tile query
└── hierarchical subscription

Studio Server
├── observer bridge
├── tile subscription
├── tile cache
├── observation aggregation
└── stream lifecycle

Studio Web
├── interaction
│   ├── ActionRegistry
│   ├── InputRouter
│   ├── ContextResolver
│   ├── KeymapResolver
│   └── FocusManager
│
├── preferences
│   ├── KeymapSettings
│   ├── NavigationSettings
│   └── InteractionPresets
│
├── renderer
│   ├── CameraController
│   ├── SpatialTileLayer
│   ├── AggregateLayer
│   ├── DetailedEntityLayer
│   ├── AOILayer
│   └── AOIGizmo
│
├── observer
│   ├── ObserverInspector
│   ├── ObserverConfiguration
│   ├── ObserverComparison
│   └── ObserverDiagnostics
│
├── exploration
│   ├── LODController
│   ├── HierarchicalSubscription
│   ├── CameraBookmarks
│   └── WorldOverview
│
└── command-palette
```

以上为逻辑职责建议。

不得机械创建大量空目录。

优先扩展现有正确模块，避免重复的 Camera、Renderer、Store 和订阅系统。

---

# 16. Implementation Dependency Graph

三个专项存在明确工程依赖。

```text
Existing Studio
       |
       v
Stage 0: Capability Audit and Baseline
       |
       +----------------------------------+
       |                                  |
       v                                  v
Stage 1A                           Stage 1B
Observer Configuration             Spatial Aggregation
Runtime Foundation                 Runtime Foundation
       |                                  |
       v                                  v
Observer Management API            Hierarchical Query API
       |                                  |
       +----------------+-----------------+
                        |
                        v
Stage 2: Studio Interaction Foundation
                        |
          +-------------+-------------+
          |                           |
          v                           v
Camera / Selection              Action Registry /
Navigation                      Context / Keymap
          |                           |
          +-------------+-------------+
                        |
                        v
Stage 3: Integrated World Explorer
                        |
          +-------------+-------------+
          |                           |
          v                           v
Hierarchical LOD                 AOI Inspector /
Tile Rendering                   Interactive Gizmo
          |                           |
          +-------------+-------------+
                        |
                        v
Stage 4: Toolchain Integration
CLI / Scenarios / Events / Trace / Replay
                        |
                        v
Stage 5: Performance and Security Hardening
                        |
                        v
Stage 6: Full E2E and Acceptance
```

允许独立任务并行实施。

但必须遵守：

- Runtime 正式能力先于伪造 UI。
- Management API 契约先于大量前端调用。
- Input Context 和 Action Registry 先于大规模快捷键接入。
- Camera 坐标精度先于超大地图交互验收。
- 服务端聚合先于全世界精确密度概览。
- 性能基线先于可能影响性能的核心改动。
- 权限模型先于真实 Observer 配置开放。
- 正确性测试与性能测试同步建设。

---

# 17. Mandatory Test Strategy

## 17.1 Runtime AOI Tests

覆盖：

- Radius Validation。
- Rectangle Validation。
- Hysteresis。
- Max Entities。
- Visibility Policy。
- Profile Defaults。
- Observer Override。
- Reset Defaults。
- Configuration Revision。
- Concurrent Updates。
- Membership Reconciliation。
- Observer Enable / Disable。
- Observer Cleanup。
- Observer Migration。
- Observer Reconnect。

## 17.2 Spatial Aggregation Tests

覆盖：

- Empty World。
- Sparse World。
- Dense World。
- Negative Coordinates。
- Large Coordinates。
- Tile Boundaries。
- Entity Creation。
- Entity Removal。
- Entity Movement。
- Multi-level Aggregation。
- Entity Type Counts。
- Ghost Exclusion。
- Authority Migration。
- Duplicate Prevention。
- Worker Failure。
- Partial Coverage。
- Stale Tile。
- Reconciliation。
- Multi-world Isolation。

对受控数据集，使用独立参考计算验证聚合结果。

精确统计应与真实实体集合一致。

估计统计应具备明确误差及覆盖语义。

## 17.3 Management API Tests

覆盖：

- Observer Inspection。
- Observer Configuration。
- Validation。
- Version Conflict。
- Authorization。
- Audit。
- Tile Query。
- Query Limits。
- Spatial Filtering。
- Pagination。
- Response Limits。
- Cancellation。
- Subscription Lifecycle。
- Gap Detection。
- Reconnection。
- Resync。
- Stale Generation Rejection。
- Backward Compatibility。

## 17.4 Frontend Interaction Tests

覆盖：

- Action Registry。
- Keymap Resolution。
- Context Priority。
- Keymap Conflicts。
- Keymap Persistence。
- Import / Export。
- Reset Defaults。
- Mac / Windows Modifier Mapping。
- Text Input Isolation。
- IME Composition。
- Modal Isolation。
- Game Input Isolation。
- Key Repeat。
- Focus Loss。
- Pointer Capture。
- Command Palette。
- Camera Navigation。
- AOI Gizmo。
- Preview / Apply / Cancel。
- Permission-aware Actions。

## 17.5 Renderer Tests

覆盖：

- World-to-screen。
- Screen-to-world。
- Large Coordinates。
- Camera-relative Rendering。
- Fit World。
- Zoom Around Cursor。
- Tile Rendering。
- Detailed Entity Rendering。
- LOD Switching。
- Density Color Mapping。
- Selection Persistence。
- Entity Focus。
- Camera Following。
- AOI Boundary Rendering。
- GPU Resource Cleanup。

## 17.6 Real Runtime E2E

必须使用真实 Runtime 与实际浏览器验证。

测试流程：

1. 启动真实 WorldFabric。
2. 启动 Management Interface。
3. 启动 Studio。
4. 加载测试世界。
5. Fit World。
6. 查看全局聚合。
7. 通过键盘平移地图。
8. 通过滚轮缩放。
9. 验证 LOD 自动切换。
10. 选择实体。
11. 按 F 聚焦。
12. 按 T 跟随。
13. 打开 Observer Inspector。
14. 进入 AOI Edit Mode。
15. 拖动 Gizmo。
16. 验证预览不修改 Runtime。
17. 提交配置。
18. 验证 Runtime Effective Configuration。
19. 验证真实 Membership。
20. 验证 Enter / Leave 事件。
21. 使用 Escape 取消下一次编辑。
22. 验证取消不会改变 Runtime。
23. 修改 Keymap。
24. 验证新键位实际生效。
25. 验证输入框不会触发地图控制。
26. 验证 Game Input Mode 与 Camera Mode 隔离。
27. 验证浏览器失焦后停止移动。
28. 验证断线及重新同步。
29. 验证 Observer 配置权限限制。
30. 验证资源清理。

不能通过 Mock UI 代替真实 Runtime 验收。

## 17.7 Distributed E2E

必须在真实多 Worker 环境验证：

- 跨 Cell AOI。
- 跨 Worker Observer 行为。
- 权威迁移后的聚合更新。
- Ghost 不重复计数。
- Worker 失联。
- Partial Coverage。
- Worker 恢复。
- Tile Reconciliation。
- Observer 配置实际适用范围。
- 断线重新同步。

不同运行模式不能支持的操作必须明确标记，而不是通过前端补偿模拟。

## 17.8 Performance E2E

至少验证：

- 1k 实体。
- 10k 实体。
- 100k 实体。
- 1M 实体聚合观察。
- 10k 实时详细视口。
- 超大稀疏地图。
- 连续快速缩放。
- 连续地图平移。
- AOI 高频编辑预览。
- 多消费者。
- 长时间稳定性。

百万世界观测必须实际覆盖全世界聚合，而不仅仅是连接百万实体世界后观察一个小视口。

---

# 18. Long-running Stability

专项检查：

- Tile Cache。
- Dirty Tile Queue。
- Aggregation Worker。
- Observer Lifecycle。
- Debug Observer Cleanup。
- WebSocket Lifecycle。
- Subscription Cancellation。
- Camera Controller。
- PixiJS Renderer。
- Keyboard Listener。
- Pointer Listener。
- Keymap Subscription。
- React Store。
- GPU Resources。

重复执行：

- 快速缩放。
- 连续平移。
- 多次 LOD 切换。
- 重复进入和退出 AOI Edit Mode。
- 创建和移除 Debug Observer。
- 切换工作空间。
- 切换 World。
- 断线和重连。
- Recording。
- Replay。
- Keymap 修改。

验证无持续资源增长、无无界队列、无事件监听泄漏和无残留运行任务。

在当前环境中制定并执行合理时长的稳定性实验。

记录真实运行时长、资源变化趋势及适用范围。

---

# 19. Engineering Execution Rules

必须遵守：

1. 优先复用现有实现。
2. 不破坏此前完成的 Developer Platform。
3. 不降低现有测试覆盖。
4. 不擅自修改原有 Completion Goal 验收语义。
5. 不覆盖用户已有修改。
6. 不执行未经授权的 Git Push。
7. 不发布版本。
8. 不操作真实生产环境。
9. 不伪造引擎数据。
10. 不伪造世界密度。
11. 不伪造 AOI Membership。
12. 不伪造性能结果。
13. 不将前端 LOD 冒充服务端 LOD。
14. 不将局部观察冒充全世界观测。
15. 不将 Preview AOI 冒充 Effective AOI。
16. 不将 UI 快捷键冒充统一 Action System。
17. 不将键盘监听器分散到大量组件。
18. 不为了支持大地图预分配所有空 Tile。
19. 不为了提高实体容量无条件放宽查询预算。
20. 不让可观测性阻塞模拟线程。
21. 不绕过现有 Authority 和 Fencing。
22. 不绕过 Profile Visibility Policy。
23. 不绕过生产权限及审计。
24. 不引入无界资源。
25. 每个阶段必须执行真实测试。

对于非阻塞性设计问题，选择合理、可逆方案继续。

对于需要修改核心 Runtime 的需求：

- 分析必要性。
- 记录架构决策。
- 分析兼容性。
- 分析正确性。
- 分析性能影响。
- 增加实际测试。

---

# 20. Persistent Documentation and Acceptance

建立本专项独立实施文档。

建议结构：

```text
docs/studio/goals/
└── interactive-world-observation.md

docs/studio/interactive-world-observation/
├── architecture.md
├── capability-audit.md
├── implementation-plan.md
├── implementation-status.md
├── acceptance-matrix.md
├── observer-configuration.md
├── spatial-aggregation.md
├── hierarchical-observation.md
├── camera-and-coordinate-system.md
├── interaction-system.md
├── keymap-reference.md
├── performance-budget.md
├── verification-evidence.md
└── final-delivery-report.md
```

适当复用现有文档结构。

不要重复创建内容冲突的文档。

更新原有 Studio README、Management API 文档、Capability 文档和适用 AGENTS.md。

---

## 20.1 Requirement Traceability

为所有强制需求建立稳定 Requirement ID。

例如：

```text
AOI-001
AOI-002

LOD-001
LOD-002

CAM-001
CAM-002

INPUT-001
INPUT-002

KEYMAP-001
KEYMAP-002

PERF-001
SEC-001
E2E-001
```

验收矩阵至少包含：

| Field | Description |
|---|---|
| Requirement ID | 稳定标识 |
| Requirement | 实际需求 |
| Priority | 优先级 |
| Dependencies | 前置依赖 |
| Implementation | 源码 |
| Verification | 测试方法 |
| Command | 可复现命令 |
| Evidence | 真实结果 |
| Runtime Mode | 适用范围 |
| Limitations | 已知限制 |
| Status | 完成状态 |

复用现有 studio_acceptance 工具和验证机制，必要时扩展其能力。

不得破坏原有  Completion Goal 的验收记录。

本专项可以拥有独立验收矩阵。

必须区分：

- Pending。
- In Progress。
- Implemented。
- Verified。
- Partial。
- Blocked。
- Failed。

存在代码不等于 Verified。

---

# 21. Definition of Done

只有以下条件满足时，才能认为本 Goal 已完成。

## Interactive AOI

- [ ] 正式 Observer Configuration Model。
- [ ] Profile Defaults。
- [ ] Observer Override。
- [ ] Effective Configuration。
- [ ] Debug Observer 生命周期。
- [ ] Observer Configuration Revision。
- [ ] 正式 Management API。
- [ ] 配置校验及权限。
- [ ] 原生配置事件。
- [ ] AOI / Observer Inspector。
- [ ] 交互式 AOI Gizmo。
- [ ] Circle / Rectangle 等受支持区域。
- [ ] Hysteresis 可视化。
- [ ] Max Entities 配置。
- [ ] Preview / Apply / Cancel。
- [ ] 真实 Runtime Membership。
- [ ] Enter / Leave 验证。
- [ ] Multiple Observer Comparison。
- [ ] CLI 集成。
- [ ] Scenario Framework 集成。

## Hierarchical World Observation

- [ ] 服务端空间聚合。
- [ ] 稀疏多层级 Tile。
- [ ] 全世界真实聚合概览。
- [ ] World Bounds。
- [ ] 多级 LOD 查询。
- [ ] Hierarchical Subscription。
- [ ] Tile Snapshot / Delta。
- [ ] Query Cancellation。
- [ ] LOD Hysteresis。
- [ ] Coverage / Freshness。
- [ ] Ghost 与逻辑实体统计分离。
- [ ] Authority Migration 正确性。
- [ ] Partial Worker Failure 处理。
- [ ] 超大地图坐标精度。
- [ ] Camera Fit World。
- [ ] 连续缩放。
- [ ] 区域密度图。
- [ ] 万实体详细视口无回归。
- [ ] 百万实体全世界聚合验证。
- [ ] 超大稀疏地图验证。
- [ ] 可选千万实体专项入口。

## Interaction and Keymap

- [ ] Unified Action Registry。
- [ ] Input Router。
- [ ] Input Context。
- [ ] Focus Management。
- [ ] Camera Controller。
- [ ] 鼠标及触控板导航。
- [ ] 键盘地图平移。
- [ ] 缩放与定位。
- [ ] 实体跟随。
- [ ] Go to Coordinate。
- [ ] Camera Bookmarks。
- [ ] AOI 编辑快捷键。
- [ ] 图层快捷键。
- [ ] Replay 快捷键。
- [ ] Game Input 隔离。
- [ ] Text Input 隔离。
- [ ] Modal 隔离。
- [ ] Focus Loss Handling。
- [ ] Keymap Editor。
- [ ] 自定义绑定。
- [ ] 冲突检测。
- [ ] Import / Export。
- [ ] Default Reset。
- [ ] Command Palette。
- [ ] 快捷键帮助。
- [ ] Tooltip Shortcut Hints。
- [ ] Interaction Mode Indicator。
- [ ] 跨平台键位语义。
- [ ] 关键操作具备非键盘 UI 入口。

## Engineering Acceptance

- [ ] 原有引擎测试无回归。
- [ ] 原有 Studio 测试无回归。
- [ ] Management API 契约验证。
- [ ] 真实 Runtime AOI 集成测试。
- [ ] 真实多 Worker 聚合测试。
- [ ] 浏览器 E2E。
- [ ] 大坐标精度测试。
- [ ] 性能基线。
- [ ] 性能预算。
- [ ] Runtime Overhead 对照。
- [ ] 长时间资源稳定性。
- [ ] 安全负向测试。
- [ ] 完整 CLI 和场景测试。
- [ ] 完整中英文文档。
- [ ] 需求追踪矩阵。
- [ ] 可复现测试证据。
- [ ] 最终工程审查。

仅可选高资源目标允许在环境不足时保持未验证，并明确记录。

核心百万实体聚合、正式 AOI 配置、统一键盘交互和真实 Runtime 验收属于本专项主要目标，不得通过降级需求宣称完成。

---

# 22. Final Verification

运行当前仓库适用的完整验证命令。

包括：

```bash
make verify
make studio-test
make studio-e2e
go test -race -short ./...
go vet ./...
```

根据实际新增能力提供：

```bash
make studio-aoi-test
make studio-aoi-e2e

make studio-spatial-test
make studio-spatial-e2e

make studio-keymap-test
make studio-interaction-e2e

make studio-hierarchical-benchmark
make studio-large-world-benchmark
```

以上 Make Target 是建议入口。

只创建有实际实现且可运行的命令。

复用现有测试入口时应保持命名一致。

最终完成：

- Full Architecture Review。
- Runtime Correctness Review。
- Distributed Aggregation Review。
- Observer Semantics Review。
- API Compatibility Review。
- Renderer Precision Review。
- Interaction and UX Review。
- Security Review。
- Performance Review。
- Resource Lifecycle Review。

发现问题必须修复并重新验证。

不得只运行 TypeScript 编译或 Go 单元测试就宣布整个专项完成。

必须实际启动 Studio 并检查浏览器地图操作体验。

---

# 23. Final Delivery Report

生成正式最终交付报告。

包含：

## Executive Summary

实际完成范围及状态。

## AOI Architecture

Observer Configuration、Profile Policy、Override、Runtime 更新语义及安全边界。

## Spatial Aggregation Architecture

服务端聚合结构、Tile 层级、一致性、Coverage 和分布式更新机制。

## World Observation Capacity

实际验证的：

- 最大地图尺寸。
- 最大地图坐标范围。
- 最大世界实体总数。
- 最大全世界聚合观测规模。
- 最大详细视口实体数量。
- Worker 数量。
- 最大可接受 Tile 规模。

必须明确区分：

- 理论设计能力。
- 当前配置上限。
- 实际测试规模。
- 未验证目标。

## Studio Interaction

统一输入系统、操作模式、默认键位、Keymap 自定义和 Command Palette。

## Actual User Experience

完整的世界探索及 AOI 编辑操作流程。

提供真实运行截图和适用的 E2E 证据。

## Performance Report

记录：

- 测试硬件。
- 测试环境。
- 地图规模。
- 实体规模。
- 负载。
- Runtime Tick。
- 查询延迟。
- 网络流量。
- 浏览器性能。
- 内存。
- 聚合更新开销。
- 开启与关闭 Studio 的差异。

## Security Report

权限隔离、资源限制、生产安全及负向测试。

## Test Evidence

实际命令、退出状态、结果及证据路径。

## Keymap Reference

完整默认鼠标及键盘操作表。

## Known Limitations

当前支持范围及未验证边界。

## Acceptance Matrix

所有强制需求的最终状态。

## Run Instructions

实际验证过的启动、配置、实验和测试命令。

---

# 24. Continuous Execution and Blocker Policy

持续执行：

1. 审计。
2. 建立基线。
3. 设计正式接口。
4. 实现。
5. 测试。
6. 实际运行。
7. 观察结果。
8. 修复问题。
9. 更新文档。
10. 更新验收矩阵。
11. 继续下一任务。

维护 implementation-status.md，使新的 Agent 会话可以直接继续。

不要因为完成某个 UI、某个 API 或某一阶段而提前停止。

不要因为上下文压缩而重新规划已经验证的工程决策。

遇到真实阻塞：

- 记录失败证据。
- 记录复现方法。
- 记录已经尝试的方案。
- 记录影响范围。
- 记录解除阻塞条件。
- 标记 Blocked 或 Partial。
- 继续推进其他未阻塞任务。

不得通过删除需求、调整验收定义、伪造数据或使用 Mock 替代真实测试来获得完成状态。

如果全部剩余任务确实受外部资源限制，则报告真实阻塞，不得无限空转。

---

# 25. Final Product Experience

本轮最终交付的 Studio 应当能够实现如下体验：

开发者打开一个百万实体级、面积巨大的 WorldFabric 世界。

首先看到真实的全世界实体密度、空间结构、Worker 分布和数据覆盖。

按 Home 可以查看整个世界。

使用滚轮、触控板或键盘连续缩放及移动地图。

随着摄像机逐步拉近，Studio 自动从世界级聚合切换到区域 Tile、Chunk 聚合和详细实体观测。

开发者可以快速搜索某个实体，按 F 聚焦，按 T 跟随其运动。

选择该实体关联的 Observer 后，可以看到真实 AOI、进入边界、退出边界、实际可见实体及 Ghost。

进入 AOI Edit Mode 后，可以直接拖动地图上的 Gizmo，或者使用键盘精确调整参数。

调整过程中展示预览区域。

提交配置后，由真实 Runtime 验证并应用。

Studio 实时展示实际发生的 Enter、Leave、Membership、Ghost 和观测开销变化。

开发者可以比较多个 Observer，将实验保存为可重复执行的场景，并通过 Test Lab、Trace Explorer、Profiler 和 wfctl 进一步分析。

所有操作都具有一致的鼠标行为、明确的键盘上下文、可自定义的快捷键和 Command Palette。

整个过程中：

- 世界状态来自真实 Runtime。
- 世界密度来自服务端聚合。
- 详细数据通过分层订阅获取。
- Studio 不需要加载整个世界的所有实体。
- AOI 编辑不绕过真实 Profile Policy。
- 键盘操作不混淆摄像机和玩家控制。
- Production 安全边界始终有效。
- 性能开销受到明确预算约束。

这才是本阶段真正要交付的产品，而不是三个彼此独立的功能模块。

---

# 26. Start Execution

现在开始执行。

首先读取当前仓库及现有 Studio 实现。

保存本完整实施契约，并建立持久化 Goal。

完成能力审计、需求验收矩阵、性能基线和任务依赖图后，直接进入真实工程实施。

优先建立 Observer Configuration 和 Server-side Spatial Aggregation 的正式基础能力。

同时建立统一 Input Architecture、Action Registry 和 Keymap Context。

随后整合 World Explorer、Camera、Hierarchical LOD、AOI Inspector 和 Interactive Gizmo。

完成 CLI、Scenario Framework、事件、Trace、Replay、Profiler、安全权限及性能验证。

持续执行、测试、修复和验收，直到本契约全部强制目标具有真实实现和可复现证据。

不要只交付设计文档。

不要只交付前端原型。

不要把局部功能完成当作整个 Goal 完成。

始终牢记：

**Make the World Visible.**

**Make the World Explorable.**

**Make the Authority Visible.**

**Make Observation Configurable.**

**Make the Engine Explainable.**

**Make the Engine Verifiable.**

**Make the Engine Operable.**

**Make the Studio Effortless to Operate.**

最终目标是让 WorldFabric Studio 成为真正适用于超大规模分布式游戏世界的专业交互式开发与管理工作台。 在 /Users/hui/Documents/GitDownload/goproj/src/WorldFabric 实现。