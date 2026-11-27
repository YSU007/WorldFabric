# 分布式世界引擎设计

当前交付范围见[阶段进度](../roadmap/progress.md)。本文描述目标架构。

```mermaid
flowchart LR
  Gateway["Gateway / Session"] --> Router["Region Router"]
  Router --> Cell["Cell worker"]
  Cell --> Store["Fenced commits / WAL"]
  Cell <--> Peers["Peer cells / Ghosts"]
  Gateway <-->|Filtered snapshots and deltas| Cell
  Control["Topology / Authority Directory"] --> Router
  Control --> Cell
  Control --> Store
  Profile["Simulation and visibility policies"] --> Cell
```

Cell Worker 是数据面执行单元。目录和拓扑由控制面发布。稳定路由可缓存，写入提交由持久化边界原子校验权威凭据。会话绑定 Gateway，可独立于模拟迁移。进程内通过直接调用组合相同职责。跨进程才引入适配器。

核心不变量

1. 任意时刻每个权威键最多一个可提交写入的 fencing token。
2. 实体 ID 在 World 内唯一。删除会留下可恢复的墓碑或等价的 ID 高水位。
3. 普通空间所属 Cell 由已提交拓扑唯一决定。实体或业务权威可通过独立策略持有。
4. 版本与 Epoch 单调增长。已删除或已离开订阅的旧帧受墓碑与订阅代数约束。
5. 接收端业务操作通过 CommandID 与原子提交去重。Ghost 只提供候选实体和路由信息。
6. 所有权结果不确定时暂停对应写入，直到线性一致查询或恢复完成。
