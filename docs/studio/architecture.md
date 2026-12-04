# Studio 架构决策

## 观测边界

管理协议定义在 `management/v1`，通过适配器读取引擎。核心包提供渲染框架无关的有界原子检查。WorldFabric 程序可单独启用管理监听器，CLI、测试与 Studio 共用相同契约。Studio Server 使用服务端配置连接 Runtime。Production 连接可配置多个独立实例或集群，每个请求验证当前主体、连接、实例、World 和 Space。浏览器只接触已获授权的 Studio API。通过独立 v1 Management 或 wfctl 仍可检查同一真实 Runtime。

用玩家查询组装管理员数据会丢失权威版本、私有与公开投影的边界以及 Ghost 的节点语义。读取运行时内部索引时保持一把 Space 读锁、明确限制扫描预算和响应大小。首次订阅与重连重新建立基线，每一条增量带上前序版本。作用域成员变化只说明观测到达或离开，权威变化来自相邻状态样本，采样之间的阶段可能不可见。

在本地 Sandbox 中，Studio 场景调用现有 MMO 或 SLG Profile，不改变 Runtime 入口或一致性规则。隔离世界单独管理生命周期，按实例隔离状态和命令回执。无需新增存储或中间件。

依赖方向通过 `make studio-test` 中的 `tools/studio_architecture.py` 检查。Runtime 核心与 Management 适配器的编译依赖分开审计。独立守护进程可启用 Management 监听器。Studio、wfctl 和标准场景使用同一 v1 Management 合约。独立构建与真实读入口验收见 [V139](verification-evidence.md#v139-runtime-依赖边界与独立-management)。

## 数据流

```mermaid
flowchart LR
  UI[Studio Web] --> Studio[studiod]
  CLI[CLI 和集成测试] --> API[Management API v1]
  Studio --> API
  API --> Local[嵌入式 World 适配器]
  API --> Worker[Mesh Worker 适配器]
  Local --> Runtime[WorldFabric Runtime]
  Worker --> Runtime
  Studio --> Scenario[隔离场景运行器]
  Scenario --> Profiles[MMO 和 SLG 命令入口]
  Profiles --> Runtime
```

嵌入式适配器捕获同一 Space 的拓扑版本、Tick 和实体位置。Mesh 适配器通过 Worker 已有的公开发布读取空间页，通过正常权威存储入口读取单个持久实体。合并多个 Worker 时按实例、World、Space 和同一拓扑版本约束查询。重复实体选择较新的 Epoch。同一 Epoch 出现不同权威时中断采集并重新同步。

Studio 使用 Go WebSocket 库提供有限时的同源观测连接，独立管理观测接口使用标准 HTTP NDJSON。浏览器使用 React、Zustand 与 PixiJS 将工作台状态与逐帧渲染分开。选择 ECharts 显示可用诊断序列，保留普通 TypeScript 和 CSS 便于本地开发。Go 和 Web 依赖均锁定。

## 兼容策略

HTTP 使用显式 v1 路径。身份、Epoch、Tick、序号、版本和纳秒逻辑时间采用十进制字符串。v1 允许增加可选字段和 capability，在客户端拒绝未知协议版本。采样时间使用 UTC。分页按 Entity ID，单页一致性限于单个 Space 的原子读取，活跃世界分页属于实时遍历。分布式适配器必须声明自身的一致性范围。

由 Studio Server 比对快照并推送聚合后的 viewport delta，可以避免在模拟线程直接执行网络发布。采样事件采用 `observed.*` 类型及 `sample.derived` 来源。持久 Worker 的事务确认点产出独立的 `native.runtime` 事件。两个数据路径分别维护序号和基线。 [原生事件 ADR](decisions/ADR-001-native-handoff-events.md)

Profiler 使用 `/studio/v1/diagnostics/report`，响应包含 `metrics` 与 `missingWorkers`。Development 多 Worker 下报告沿用已经验证的实例与 World/Space 范围，仅合并代际匹配的 Runtime 样本。每个 Studio 指标缓存受固定范围和条目上限约束，报告与完整采样消费者的缓存条目独立。Production 仍使用所选 mTLS 连接及诊断权限。持久盘点的样本时间由 Runtime 发布。 Profiler 针对用户选择的单个来源读取有界原生页，只显示位于两次实际样本之间且代际一致的事件。事件可打开其真实 Trace。 Profiler 的 Cell 热图复用当前 Viewport 订阅中的实体。空间密度按原生 spatialCell 计数，权威分布按原生 authorityCell 计数，采样来自相同实例、Space 和拓扑版本。图中数值只计当前有界样本，截断、断线、过期和未映射实体有状态。点击 Cell 可打开相应的 World Explorer 过滤。

启用 Runtime 的原生边界 Ghost 后，Profiler 可按每个 Worker 的最新边界刷新快照中的已接纳行数排名。边界 strip 数和 AOI 命中、刷新失败使用同一原生 Worker 来源。普通区域缓存使用单独的指标，地图中的逻辑实体仍使用自己的权威身份。

Profiler 对当前指标恢复同一实例、同一 Space 的过程内有界历史。曲线使用来源的采样时间，窗口为 30、60 或 120 秒。仅在诊断请求到来时采样，窗口内无已采样记录的时段留空。每条曲线按 Worker 的运行代际绑定，服务重启后重新积累过程内历史。

Studio 为每个已配置的诊断依赖保留一条经同 World 和 Space 验证的最后节点身份，集群诊断切片共享此记录。Gateway 或 Coordinator 失联时该记录只用于节点连接状态和最后采样时间。事件、指标及目录关系仍要求同范围的实时查询。

Cluster Explorer 的 Worker 权威恢复时间来自新代际第一次确认的持久实体重挂载，与原生恢复事件共享时间。Gateway 和 Coordinator 的 Management 重连时间来自已观测进程失联恢复或新代际出现。各节点的 Readiness 和恢复里程碑可独立变化。

## 原生事实及客户端视图

原生事件由当前 Runtime 写入自己的有界 Journal。来源代际、顺序、实体和权威标识由生产者定义。已存持久回执的 revision 用于独立核对实际结果。经 Studio 比对得到的事件保留采样标签和最新视口时间。独立的 OpenTelemetry 事务和跨节点 Span 可与两类证据关联。Explorer 的跟随、显示裁剪和像素投影消耗 Management 的数据，空间归属、权威和 Ghost 记录均取自真实 Runtime 结果。[原生生命周期验收](verification-evidence.md#v251-独立-gateway-原生-aoi)

Studio Production 的证书和主体作用域在入口校验。写操作使用独立上游凭据，由 Runtime 重新验证实例、版本、持久围栏和确认。真正产生结果的是受认可的 Runtime 路径。拓扑确认后若浏览器没有收到应答，可以再次递交同一已经审阅的方案和变更 ID，取回正式回执。两次请求在 Studio 审计中保有独立事件。[生产操作与权限](security.md#授权的-runtime-控制)

存储检查复用当前 Worker 的 etcd 状态探针。文件大小和有效占用采用与端点状态相同的采样，按成员显示。操作系统文件映射页、RSS、Go 堆和业务回执容量均保持独立口径。[存储用量证据](verification-evidence.md#v260-真实存储文件与有效占用)


浏览器在地图初始化前使用有界标准视口获取 Runtime 基线。相机就绪后接手视口控制。生产录像按获授权的连接和 Runtime 作用域管理。[浏览器观测与 Replay 决策](decisions/ADR-018-browser-observation-scope.md)


Trace 关联查询按真实原生事件来源执行，Management v1 保留游标、覆盖和采集缺口，响应仅含该页的 Trace ID 与元数据。CLI 使用同一查询。Studio 将多个获准来源的独立结果显示在一处。实际 Span 仍经过 Trace 读取接口及自身保留策略。[Management Trace 协议](../management-api/README.md#从原生事件查找-trace)
