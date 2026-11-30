# 紧凑持久运动

Worker 配置 `sticky_motion_pages` 选择固定 Sticky 权威存储。命名空间在引导时以相同 etcd 修订发布模式标记和固定几何拓扑。Worker 使用相同初始布局、模式及适用的备用名单重开。采用 `durable_sticky_ownership`、`scoped_work_index` 及持久 etcd 后端，支持 Fixed Tick 和 Hybrid。旧格式的权威键与新格式分离。 [模式验证](../../protocol/mesh/config.go) · [引导](../../internal/authority/sticky_topology.go)

```mermaid
flowchart LR
    W[Worker 采样] --> R[同次读取基行和运动页]
    R --> K[推演绝对位置及版本]
    K --> T[比较成员 拓扑 模式 基行及页修订]
    T --> P[每个受影响组写入一个页]
    T --> F[停止或舍入后无变化时写基行]
    C[命令 定时器 迁移 恢复] --> R
    C --> T
    T --> B[将完整状态写入基行]
```

## 物理与逻辑状态

- 完整状态存放于 `motion-records/v1/`。成员、工作索引、拓扑、迁移日志和命令回执继续使用各自的键空间。
- `motion-pages/v1/` 按权威 Node 和 `(EntityID - 1) / 128` 分组。每页最多 128 个条目，使用有序二进制编码。每条保存 EntityID、Epoch、fence、物理基行修订、绝对位置及两个状态版本。
- 当前基行修订匹配时应用对应条目，并校验 Epoch、fence 和运动版本。基行修订领先时该条目失效。定时器、组件及其可见性由完整状态提供。
- 活跃覆盖的逻辑修订采用页修订。页中另一个实体移动可增加该逻辑修订，实体自身的公开状态与实体版本按实际变化推进。
- 读路径以同一个 etcd 快照合成基行与对应页。工作索引使用已知权威 Node 定位页，必要时按基行重新定位。写入时比较受影响的物理基行和页修订，保持单写入者和批原子性。失去回执后仅按当前已提交状态继续。
- Tick 分批按比较项预算截断。连续批次只有尾页可能重用。仅在前一批页写入已确认、该实体的有效条目逐位相等时复用尾页修订，事务仍比较原基行。
- 工作标记读取沿用修订版索引的分页预算。离线索引回填按游标读取有界基行，并在同一历史修订读取所需运动页。
- 启用修订版索引时可另选 `sticky_motion_marker_delta`。完整性证明使用当前标记数量、增量和可核验离开项。后续基行、页及控制读取校验相同集群身份和最低修订。证明不完整时重新读取完整标记集合。
- 速度命令用请求的当前成员定位页，并由原始基行确认命中。基行、页、接收成员、拓扑和命令回执在同次读取取得。命中当前权威时直接使用该读取的物理比较项提交。权威已经迁移时重新读取完整快照并沿用原路由与回执处理。
- 可选的 `durable_motion_ack_velocity` 用已确认的运动页生成基行和页修订证明。受保护的速度指令可直接提交比较事务，事务同时检查基行、页、成员、拓扑、模式与回执键。证明缺失或已知比较失败时返回常规读取路径。结果未知时由调用者用原命令 ID 查询或重放。

- 可选的 `sticky_motion_base_hints` 保留上轮已读的紧凑基行，每实例最多 512 条、2 MiB 键和值。新样本用同一个线性一致事务读取页与围栏，并以基行修订比较证明可复用项。新基行、页和成员及拓扑始终由当前读取提供。事务确认超出读取预算时使用常规精确读取，集群身份变化时拒绝样本。该选项需要 `sticky_motion_marker_delta`，持久格式和写入围栏沿用既有契约。

- 可选的 `sticky_motion_compact_read_fusion` 依赖基行修订提示。已知工作清单、基行缓存和成员身份对齐时，同一线性一致事务读取标记总数及增量、成员及拓扑、首批物理基行和运动页。单事务预算为 96 项，标记和控制共占 4 项。只有新清单仍包含该批匹配的精确行时才采用其物理数据，其余批次继续按现有上限读取。标记证明不完整或批次不匹配时回退，集群身份变化仍终止采样。指标 `dwe_world_work_tick_compact_read_fusion_total` 记录尝试、采用和回退。

- 可选的 `sticky_motion_prelock_read` 在运动写入锁外试读一次工作清单，依赖 `sticky_motion_marker_delta`。受同一锁保护的本地写入每次退出前推进代数，包括返回未知结果的请求。Tick 持有独占运动锁后，只有代数相同且存在可运动实体时才采用该样本。样本失效、试读失败及仅发布投影时，在锁内重新执行正常工作清单读取。定时器截止取自持锁后的时钟，权威提交仍比较成员、拓扑、模式、基行及运动页。指标 `dwe_world_sticky_motion_prelock_seconds` 记录试读、采用、重读和持锁耗时。

## 页级基行围栏实验

在新的固定拓扑命名空间启用 `sticky_motion_page_guards` 后，基行变更与对应 `motion-base-guards/v1/` 围栏键同事务提交。围栏按权威 Node 和运动页分组，显式移交同时推进两侧围栏。纯位移从同一次读取获得运动页、基行和围栏快照。每组比较页与围栏的当前修订，整个事务仍比较成员、拓扑和存储模式。物理读取、写入项数和编码预算沿用既有边界。

常态可把超过逐实体比较限额的已采样纯位移纳入同一提交。停止、缺少证据、比较明确拒绝等情况沿用有界逐实体路径。未知结果保留对账语义。配置要求运动标记增量。配合备用接管时须启用 V2 写入格式。 [页级围栏决策](../adr/0039-compact-motion-page-guards.md) · [V2 接管](../adr/0042-guarded-motion-standby.md)

## 固定 Cell 备用接管

初始配置含有 `standby` 时，原格式使用 `sticky-motion-page-standby-v1`，启用页级围栏和 V2 写入时使用 `sticky-motion-page-guards-wire-v2-standby-v1`。每个 Worker 必须使用相同的初始位置、屏障、主节点及备用名单。备用租约必须保留至接管事务完成。模式标记由引导事务发布，备用授权由名单限定在同一 Cell。权威路由发布可递增 TopologyVersion，GeometryVersion 维持初始值。

备用恢复从一致快照读取源物理基行和运动页，逐页将合成的最新完整状态写入新权威。新基行保留空间位置、状态版本、组件及未完成计时器。阶段事务比较原基行、源运动页和恢复围栏，并为目标生成新 Epoch 及 Fence。发布事务切换路由。暂存后至发布前，目标记录不可处理权威命令。发布状态未知时读取原接管回执。备用 Worker 从新基行继续写自身的运动页。 [备用模式](../../internal/authority/sticky_topology.go) · [恢复事务](../../internal/authority/standby_recovery.go)

可用 `worldctl inspect-placement`、`inspect-operations` 或 `inspect-migration` 加 `-sticky-motion-pages` 读取已发布的紧凑命名空间。检查命令使用已持久化的格式和备用名单，读取失败时返回错误，无须启动 Worker。 从离线快照启动新集群后，`worldctl reserve-entity-ids -sticky-motion-pages` 使用相同的存储模式围栏预留旧时间线已分配过的 ID。

## 当前适用范围

使用全新命名空间。跨格式切换、跨版本滚动混用、几何编辑和独立拓扑拆合仍待接入该存储模式。显式权威移交使用已有标量事务。现有规范行的 fused、revision hint、marker prefetch 和批量移交加速路径维持在兼容模式。运行期按稳定 ID 格式限制单页尺寸，长期跨 Node 流动留下的失效条目清理仍待验证。 [配置声明](../../protocol/mesh/config.go) · [读取与 CAS](../../internal/authority/motion_page_store.go) · [运动写入](../../internal/authority/motion_page_commit.go)
