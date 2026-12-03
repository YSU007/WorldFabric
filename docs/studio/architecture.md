# Studio 架构决策

## 观测边界

管理协议定义在 `management/v1`，通过适配器读取引擎。核心包提供渲染框架无关的有界原子检查。WorldFabric 程序可单独启用管理监听器，CLI、测试与 Studio 共用相同契约。Studio Server 通过服务端配置连接单个实例，通过独立浏览器 API 提供作用域内的快照及后续增量。

用玩家查询组装管理员数据会丢失权威版本、私有与公开投影的边界以及 Ghost 的节点语义。读取运行时内部索引时保持一把 Space 读锁、明确限制扫描预算和响应大小。首次订阅与重连重新建立基线，每一条增量带上前序版本。作用域成员变化只说明观测到达或离开，权威变化来自相邻状态样本，采样之间的阶段可能不可见。

在本地 Sandbox 中，Studio 场景调用现有 MMO 或 SLG Profile，不改变 Runtime 入口或一致性规则。隔离世界单独管理生命周期，按实例隔离状态和命令回执。无需新增存储或中间件。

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

由 Studio Server 比对快照并推送聚合后的 viewport delta，可以避免在模拟线程直接执行网络发布。保留引擎生命周期事件通道的扩展空间，采样事件采用明确的 `observed.*` 类型。
