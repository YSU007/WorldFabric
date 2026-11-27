# Atlas

- [仓库与快照](https://github.com/luchu1993/Atlas/tree/158d2af60fbb8015245b356f5cc38474f599942d)。
- main，`158d2af60fbb8015245b356f5cc38474f599942d`，提交日期 2026-07-03。根许可 MIT。该快照包含 Linux 与 Windows 测试工作流。
- 证据等级定义见[许可证与证据规则](license-analysis.md)。测试等级表示已查看测试源码，本地执行状态为 UNVERIFIED。

| 能力 | 源文件与符号 | 证据及边界 |
|---|---|---|
| Space/Cell/CellApp | `src/server/cellapp/{space.cc,cell.cc,cellapp.cc}` 的 `Space::Tick`、`Cell::ApplyShouldOffload`、`CellApp::OnUpdateGeometry` | I/U/T。 `tests/integration/test_cellappmgr_integration.cpp` 有 Cell 注册、创建 Space 和下发几何。 |
| CellAppMgr/BSP | `src/server/cellappmgr/{bsp_tree.cc,cellappmgr.cc}` 的 `BSPTree::Split`、`TryAutoSplitHotLeaf` | I/U/T。 `tests/unit/test_bsp_tree.cpp` 与集成测试 `LateCellAppRegistration_TriggersElasticSplit`。 |
| Real/Ghost/Haunt | `src/server/cellapp/{cell_entity.cc,real_entity_data.cc,ghost_maintainer.cc}` 的角色转换、`AddHaunt`、`BuildDelta`、`BuildSnapshotRefresh` | I/U。 `tests/unit/test_real_ghost.cpp`、`test_ghost_maintainer.cpp`。 |
| Witness/RangeList | `src/server/cellapp/witness.cc`、`src/lib/space/range_list.cc`、`docs/optimization/rangelist_grid.md` | I/U。 `tests/unit/test_range_list.cpp`、`test_witness_replication.cpp`。 |
| Offload 与版本 | `src/server/cellapp/{offload_checker.cc,intercell_messages.h,cellapp.cc}` 的 `OffloadChecker::Compute`、`OffloadEntity`、`ReceiveOffload`、`OnOffloadEntityAck`；`geometry_version` 与 `ApplyShouldOffload` 的 epoch | I/U/T。 `tests/unit/test_offload_revert.cpp` 恢复 Real 与 Haunt，`tests/integration/test_offload_traversal.cpp` 穿越 BSP。该快照有 ACK 超时回滚路径，目录 CAS 和每次权威写的 fencing 证据 UNKNOWN。 |
| Failover | `src/server/cellapp/cellapp.cc` 的 `SendRecoverCellAppState`；`src/server/cellappmgr/cellappmgr.cc` 的 `OnRecoverCellAppState`、`OnCellAppDeath`；`tools/cluster_control/verify_cellappmgr_ha.py` | I/U。 `tests/unit/test_verify_cellappmgr_ha.py` 验证工具逻辑。HA 端到端及生产证据 UNVERIFIED。 |

进一步阅读 `docs/roadmap/phase11_distributed_space.md` 与 `docs/roadmap/phase13_high_availability.md`。借鉴边缘 Ghost、网络投影和迁移用例。
