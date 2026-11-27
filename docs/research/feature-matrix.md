# MMO 与 SLG 功能矩阵

| 维度 | MMO | 4X SLG | 公共抽象 |
|---|---|---|---|
| 世界 | 在线实时 | 持久离线演算 | World |
| 地图数据 | 地形、碰撞、导航 | 瓦片、地块、联盟领土 | Chunk 数据提供者 |
| 空间 | 2D/3D | 2D 为主 | 几何、坐标系 |
| 地图分块 | 地形流送 | 订阅和地图聚合 | 稳定 Chunk |
| 计算分区 | 动态 BSP/QuadTree | Chunk 对齐或热点拆分 | Partition Strategy |
| 实体生命周期 | 玩家、怪物、NPC | 城市、部队、资源 | Entity Factory、命令 |
| 实体状态 | 高频位置、动画、战斗 | 轨迹、建设与资源 | Components、公开投影 |
| 实体所有权 | 随位置迁移为主 | 位置与业务所有权可独立 | Authority Key、Ownership Policy |
| 移动 | 输入、速度、瞬移 | 路径、改道、加速 | Movement Model |
| 空间查询 | 临近、碰撞体 | 矩形、Chunk、领土 | Spatial Index |
| 碰撞与寻路 | 高频局部 | 长路径、拦截 | Navigation / Collision Extension |
| AOI 中心 | 角色 | 摄像机 | Interest Source |
| 视野形状 | 圆/球/视锥 | 矩形/Chunk | Interest Region |
| LOD | 距离、频率 | 缩放、聚合内容 | LOD Policy |
| 战争迷雾 | 地图或隐身规则 | 阵营侦察与历史可见 | Visibility / Authorization |
| Tick | 固定 | 战争区可启用 | Simulation Policy |
| 调度 | 冷却、AI | 行军、生产、建设 | Scheduler |
| 同步 | 位置、实体快照 | 轨迹和业务事件 | Replication Policy |
| Ghost 生命周期 | 边界和预热 | 订阅、路径预测 | Ghost Policy |
| 实体迁移 | 跨边界 | 可保留业务 owner | Authority Handoff |
| 热点负载 | 活跃战斗、AOI | 战争、订阅、事件批量到达 | Cost Model |
| 战斗协调 | 实时判定 | 集结、预留、结算 | Combat Extension |
| 持久化 | 玩家/关键活动 | 世界、任务与结算 | State Store / Journal |
| 故障恢复 | 会话重路由 | 恢复世界和未完成任务 | Recovery / Fencing |

参考能力见各版本的证据表。Phase 1 支持本地基础设施。完整 Profile 对应 Phase 6 与 7。
