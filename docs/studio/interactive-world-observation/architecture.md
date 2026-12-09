# Interactive World Observation Architecture / 交互式世界观测架构

## 中文

WorldFabric Runtime 提供权威实体位置、Observer 成员及生效配置。Management API 在显式 World、Space 和实例范围内提供观察、诊断与受控操作。Studio Server 聚合授权数据，并为浏览器选择的来源做实例与作用域校验。Studio Web 负责摄像机、地图渲染、几何预览和输入路由。Runtime 不反向依赖 Studio。

### Observer 路径

MMO Player Observer 的默认值、覆盖和配置修订保持在 Profile。游戏视图以运行时投影计算可见性。Debug Observer 使用隔离租约和诊断可见性策略。它可用世界坐标或实体锚定，提供真实圆形、矩形和迟滞。单进程和已授权的 Mesh Gateway 复用版本化管理 API。可选的周期采样由有界租约调度。Studio Sandbox 在 Apply 前只画预览，确认后使用 Runtime 返回值和成员数据。摄像机移动只调整详细或聚合视口。参见 [Observer 配置与验证](observer-configuration.md)。

### 空间读取

Runtime 的稀疏索引在 Space 内维护多级空间瓦片。独立 World 概览读取授权 Space 的实际逻辑总量。单进程页可用 Space 一致性标注。Mesh 依据数据来源区分 Worker 发布样本与配置后可用的已提交存储视图。统计返回来源、覆盖与时间。前端按地图覆盖和屏幕预算选择瓦片或实体，保留独立的选中实体检查。摄像机按局部坐标提交 GPU 几何。参见 [空间聚合](spatial-aggregation.md) 和 [坐标系统](camera-and-coordinate-system.md)。

### 交互与程序化调用

动作注册表为地图导航、图层、AOI、玩家控制和 Replay 提供命令。输入路由依据画布、当前模式及焦点决定匹配。版本化键位首选项存在浏览器。相同的公开命令及可声明场景可由 Playwright、Test Lab 和 wfctl 运行。参见 [交互系统](interaction-system.md) 和 [专项证据](verification-evidence.md)。


### 工程复核与交付边界

| 范围 | 已验证路径 | 后续验收 |
|---|---|---|
| Runtime 与依赖 | 依赖工具检查 Runtime、Profile、Protocol、内部存储与集群节点。Studio、CLI、场景框架继续消费正式 Management。 | 新增能力继续由依赖工具和实际 Go 回归检查。 |
| AOI 正确性与权限 | 实际配置由 Profile 在玩家同步边界内提交。正在进行的合法成员样本保留原修订，后续按新修订生成真实 Leave。预览、重试、确认、mTLS 和原生事件分别验收。 | E340 实测前台副本及共享成本，E346 独立校验真实过滤和正式权限。 |
| 空间一致性 | 单进程页使用 Space 样本。固定归属 Worker 分别采样，真实故障显示缺失来源。持久 Worker 视图使用已提交的存储修订，分别核对权威和物理 Cell 所有者。 | 保持现有冷读、查询和完整覆盖门槛，持续性能变化由参照实验验证。 |
| 渲染与输入 | 相机以当前世界坐标中心为浮动原点，先在 CPU 计算相对坐标，再将屏幕几何提交给 Pixi。独立 Chromium 截图对照真实瓦片内的合成像素。Windows 键位、Mac 实机手势、原生焦点和 IME 各有真实证据。 | E341 实测 XKB 非美式布局，E351 核对单独渲染帧与状态栏提交。 |
| 查询和资源 | 限定瓦片、订阅、采样超时、历史编码字节及生命周期。真实慢读不会阻止已启动的 Space Tick。真实进程与浏览器会话报告释放后的资源。 | E350 通过原四 Worker 时隙预算。资源留存和长时回收范围见 E218、E276。 |

当前聚合 API 公开实际完整来源或部分覆盖内的已知计数，并附作用域、修订、时间和准确性语义。浏览器用完整瓦片覆盖推算详细视口人口上界仅用于选择 LOD。局部 Tile 和 Chunk 边界在渲染前投影到同一个相机相对坐标系。引擎内实体的 Kind 在创建时确定，空间移动保留此分类。

[当前专项验收](acceptance-matrix.md) · [测试证据](verification-evidence.md) · [性能预算](performance-budget.md)

## English

The Runtime supplies authoritative positions, observer membership and effective policies. The versioned Management API applies World, Space and instance scope to observation, diagnostic reads and authorized control. Studio Server validates connection scope and selects approved sources. Studio Web owns camera navigation, local previews, rendering and input dispatch.

### Observer flow

The MMO Profile owns player settings and computes the actual player view. The diagnostic observer uses an independent scoped lease and Management visibility policy. The same API supports local and authorized Mesh Gateway access. Optional periodic sampling reconciles membership using the Runtime cursor. Sandbox Studio writes through the normal control path on Apply and renders the confirmed geometry and membership. See [Observer configuration](observer-configuration.md).

### Spatial flow

The sparse Space-relative index supplies hierarchical tile pages. The World overview reports actual logical population within authorized coverage. The Management contract distinguishes atomic Space pages, Worker publications and committed Mesh views. Studio chooses aggregate or detailed subscriptions according to the view and its budgets, with a separate path for an explicitly inspected entity. The renderer converts coordinates to a camera-relative frame before passing them to the GPU. See [Spatial aggregation](spatial-aggregation.md) and [Coordinates](camera-and-coordinate-system.md).

### Input and independent consumers

Stable actions connect keyboard bindings, controls and the command palette. Text editing, modal dialogs, replay and explicit player control have separate contexts. Keymaps are versioned browser preferences. wfctl and Test Lab run the same bounded scenario definitions against an isolated Runtime. Consult the [acceptance matrix](acceptance-matrix.md) for the verified deployment and test scope.

### Release review scope / 工程复核范围

Runtime 和 Management 的依赖仍指向引擎层。复核确认 Observer 预算、配置和真实成员由 Runtime 决定。对比、记录和回放持有各自的作用域，生产控制始终使用正式服务端入口。持久瓦片按身份、World、Space、存储谱系及修订校验，同一个 Worker 的发布位置和已提交权威分别表达。普通活动持久观察通过单槽需求和有限刷新触发，无法证明增量时重新读取，底层队列随作用域取消。空间参考配置的实测预算见 E350。完整源码回归和仍需复验的项目分别见专项矩阵。

Runtime, Profile, Management and Studio keep distinct responsibilities. The review checks that configuration and membership come from Runtime, and that topology, spatial ownership and committed authority retain their independent source and revision. See the [delivery review](final-delivery-report.md).

### 工程复核结果 / Engineering review

| 范围 | 实际复核内容 | 证据 |
|---|---|---|
| Architecture | Runtime、Profile 和 Management 依赖方向。诊断消费者复用正式入口。 | E349、E353、E356 |
| Runtime correctness | 玩家观察在同一修订提交、实际进入和离开。隔离回放得出真实权威和定时器事件。 | E346、E347、E349 |
| Distributed aggregation | 真正 Ready、Commit、Forwarding、新 Epoch、来源故障、备用及同谱系。 | E201、E329、E345 |
| Observer semantics | 玩家和 Debug 的配置层、真实候选统计、对比和实际前台与共享同步开销量。 | E340、E343、E346 |
| API compatibility | Management v1 的公开 JSON、作用域、旧来源缺省字段和能力判定。查询与写入分别执行角色和并发检查。 | E302、E337、E346、E349 |
| Renderer precision | 实际大偏移转换、真实命中、两种 AOI 手柄、同一帧地图及状态栏坐标。 | E142、E306、E335、E351 |
| Interaction and UX | 同一只实际浏览器的地图、鼠标、键盘、场景输入、命令面板、焦点和取消。 | E216、E280、E281、E341、E355 |
| Security | 两类真实 mTLS 权限和作用域。诊断与玩家流隔离，正式控制、审计以及只读拒绝。 | E206、E337、E346 |
| Performance | 完整参考预算、Wide 与真实浏览器开销、四 Worker 反序对照、基线与失败记录、隔离 25,000 吞吐与渲染采样。 | E54、E286、E327、E344、E350、E354 |
| Resource lifecycle | 取消后的查询、Worker 提供者关闭、长时 GPU 资源、录制和布局切换。 | E218、E254、E329、E343 |
| Fix and verification | 已修复真实布局、浏览器和 Runtime 问题，重跑最末冻结产品的完整引擎、竞态、静态分析和 Studio。 | E333、E335、E349、E351、E352、E356 |

最终审查核对了正式 Wide 的三处实体上限与当前发布范围。高容量候选的差异只保留为独立复现补丁。
