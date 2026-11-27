# 分层和依赖

| 层 | 职责及扩展边界 | 工程位置 |
|---|---|---|
| L0 Foundation | 标识、二维几何、逻辑时钟和版本 | `engine/foundation` |
| L1 Infrastructure | 传输、协调、日志、健康、持久化及适配器 | 后续 `internal` |
| L2 Entity Runtime | 组件、生命周期、序列化视图、命令 | `engine/entity` |
| L3 Spatial World | 稳定 Chunk 寻址、索引与 Space 管理 | `engine/spatial`、`engine/world` |
| L4 Distributed | 权威、拓扑、Ghost、迁移、恢复 | Phase 2 起按实际调用者拆包 |
| L5 Interest / Replication | 几何筛选、授权、视图版本、订阅差量 | `engine/interest` |
| L6 Simulation | 固定步长、事件和动作提交 | `engine/simulation` 与 Space 编排 |
| L7 Profiles | 策略选型和玩法接线 | Phase 6/7 的 `profiles` 与示例 |

World 依赖实体、空间、兴趣和调度模块。这些模块依赖 Foundation，彼此无循环依赖。传输和存储适配器实现核心消费者定义的接口。命令上下文取消只阻止尚未开始的工作。网络调用结果不确定时按操作 ID 查询，不能推断未提交。

公开 API 与待实现的策略签名见[核心契约](interfaces.md)。
