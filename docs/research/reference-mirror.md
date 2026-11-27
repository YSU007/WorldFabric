# Mirror

- [仓库与快照](https://github.com/MirrorNetworking/Mirror/tree/ff17fbdad17dd9229a9fb1e1ffd7ee58ce33e1f8)。
- master，`ff17fbdad17dd9229a9fb1e1ffd7ee58ce33e1f8`，v96.11.6，提交日期 2026-11-18，根 MIT，快照有 Unity 测试工作流。

| 能力 | 源文件与符号 | 证据及边界 |
|---|---|---|
| 矩形桶/六边形兴趣 | `Assets/Mirror/Components/InterestManagement/SpatialHashing/{Grid2D.cs,SpatialHashingInterestManagement.cs,HexGrid2D.cs,HexSpatialHash2DInterestManagement.cs}` 的 `OnCheckObserver`、`OnRebuildObservers` | I/U。`Assets/Mirror/Tests/Editor/InterestManagement/InterestManagementTests_SpatialHashing.cs` 验证初始和更新时进出范围。六边形有示例，专用测试 UNKNOWN。 |
| Identity/Observer | `Assets/Mirror/Core/{NetworkIdentity.cs,NetworkServer.cs}` 的 observer 集合与 `RebuildObservers` | I。服务端到 Unity 客户端，跨节点 Ghost 属于不同问题。 |
| Dirty/Delta 与可靠级别 | `Assets/Mirror/Core/{NetworkBehaviour.cs,NetworkIdentity.cs}` 的 dirty bits、可靠/不可靠基线及 delta 写入。`Assets/Mirror/Components/NetworkTransform/NetworkTransformHybrid.cs` | I。含定期基线恢复路径，未本地测网络带宽。 |
| 快照插值 | `Assets/Mirror/Core/SnapshotInterpolation/SnapshotInterpolation.cs` 的 `InsertIfNotExists`、`Step` | I/U。`Assets/Mirror/Tests/Editor/SnapshotInterpolation/SnapshotInterpolationTests.cs` 覆盖漂移、乱序、缓冲上限和采样。 |

Unity 编译、执行、性能与生产证据 UNVERIFIED。借鉴空间桶、按可靠级别分流、快照插值。
