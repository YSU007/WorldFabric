# KBEngine 与 KBEngine-Nex

- [上游快照](https://github.com/kbengine/kbengine/tree/7d379b9f943d2731b09c45398855f98efe74d046)。master，`7d379b9f943d2731b09c45398855f98efe74d046`，2021-07-11。
- [Nex 快照](https://github.com/KBEngineLab/KBEngine-Nex/tree/9faf3a58e0a07afb13b3146cf28b71f935b0461f)。master / v2.8.3，`9faf3a58e0a07afb13b3146cf28b71f935b0461f`，2026-09-16，发布工作流构建 Linux 与 Windows。此快照注释关闭 macOS 构建。
- 两快照的根 `LICENSE.txt` 均为 Comblock Engine 专用条款。运行与集成证据 UNVERIFIED。以下路径相对 `kbe/src`。

| 能力 | 源文件与符号 | 证据及边界 |
|---|---|---|
| BaseApp/CellApp、Space | `server/{baseapp/baseapp.cpp,cellapp/cellapp.cpp,cellapp/spacememory.cpp}` 的 `onCreateCellEntityInNewSpaceFromBaseapp`、`SpaceMemory` | I。实体 Base 与 Cell 创建和销毁。专用测试 UNKNOWN。 |
| CoordinateSystem/Witness | `server/cellapp/{coordinate_system.cpp,witness.cpp}` 的 `CoordinateSystem::update`、`Witness::onEnterView`、`onLeaveView` | I。轴向坐标节点与观察生命周期。 |
| Entity Definition/Lifecycle | `lib/entitydef/entitydef.cpp` 的 `EntityDef::initialize`，CellApp 的 `onDestroyCellEntityFromBaseapp` | I。绑定脚本定义、属性、组件和生命周期。现成解耦 Go API 不适用。 |
| RPC/属性同步 | `server/cellapp/{cellapp_interface.h,cellapp.cpp,entity.cpp}` 的 `onEntityCall`、`onDefDataChanged`。Witness 的 `addUpdateToStream` | I。属性定义控制投影与同步。 |
| 传送与持久化 | `server/cellapp/cellapp_interface.h` 声明 `reqTeleportToCellApp`、`CB`、`Over`，在 `cellapp.cpp` 中实现。`server/{baseapp,cellapp}/entity.cpp` 的 `writeToDB` | I。目录 CAS 与写入 fencing 的专用测试 UNKNOWN。 |
| Bots/Profiling | `server/tools/bots/bots.cpp` 的 `Bots::handleGameTick`，`server/cellapp/profile.cpp`，Nex 的 release workflow | I。Bot 工具和 profiling 路径，吞吐验证 UNVERIFIED。 |

WebConsole 测试和捆绑依赖的测试与上述核心协议验收分开。参考架构说明位于上游 `docs`。采用独立实体生命周期、观察层与业务权威设计。
