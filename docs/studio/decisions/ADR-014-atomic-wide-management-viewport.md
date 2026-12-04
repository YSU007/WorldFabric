# ADR-014 单次采样的宽视口

同一视口的分页请求可能跨 Tick。浏览器大规模观察需要可以独立验证的单次捕获，避免把不同时刻的实体集合当成一个权威快照。

嵌入式 Runtime 在同一个 Space 读锁中用有界空间索引采集，宽视口单独限制为 10,000 项及 32,768 个索引工作单元。在释放读锁后，独立 Management 使用一个清单和多个有界 NDJSON 段传输。清单标识 World、Space、实例、Tick 和拓扑版本。客户端只在实体集合完整且作用域正确后交付快照。网络取消及不完整响应释放相应资源。

这是一项可单独发现的 Management v1 读能力。常规查询保留原协议及预算。应用原有认证与限流，每个监听器的宽视口同时处理一项。独立 HTTP 实测以及后续 Studio 传输范围见 [V140](../verification-evidence.md#v140-单次采样的-management-宽视口)。

Studio 后续在同一实例和能力范围内选择宽视口，采用原有 Snapshot / Delta 信封并提高该订阅的独立字节上限。派生事件溢出显式计数，状态差量保持完整。浏览器用固定页长限制实体列表节点数量，复用权威环纹理及 Sprite。原有录制继续使用已有兼容上限。见 [V141](../verification-evidence.md#v141-chromium-宽视口和权威环复用)。

V143 在 Studio 能力中声明 `wideMotionDelta`。订阅可在 `wide=1` 基础上请求 `motion=1`。只有实体 ID 已有且其他投影字段不变的位置更新才编码进 `delta.moves`。坐标保留原精度，实体、状态版本及视图版本仍用十进制字符串。拓扑变化仍发送完整快照。旧客户端继续接收 `upsert`，未协商此编码的录制归档沿用原协议。 [V143](../verification-evidence.md#v143-宽视口紧凑移动-delta)

持久 Worker 的宽视口使用 Feed 读锁内同一投影序列和总数，离开锁后按实际空间拓扑过滤、排序与分段。成员与拓扑围栏沿用标准读取。独立 Worker 提供 `projectionSequence`，嵌入式保留逻辑 Tick 和模拟时间。每个 Worker 的有界采集和独立序列不代表整个集群同一时间点。 [V150](../verification-evidence.md#v150-持久-worker-独立宽视口)


Studio 在所有配置的 Worker 均声明宽视口时开放聚合。各 Worker 的实例和拓扑版本需匹配，重复 EntityID 以权威 Epoch 为先，并对同 Epoch 的权威冲突返回不可用。组合边界采用最早采样时间和最早的截断位置。仅选中单个 Worker 时保留它的实际投影序列。集群实例变更时使用新完整快照。 [V151](../verification-evidence.md#v151-双-worker-聚合宽视口与重同步)
