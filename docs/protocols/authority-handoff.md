# 权威交接协议（Phase 4）

持久迁移记录包含 MigrationID、EntityID 所属权威行、源与目标 incarnation、Cell、Epoch、GeometryVersion、状态版本、Fence、完整目标组件状态和绝对计时器期限。命令驱动的迁移可带单条待提交命令与幂等键。RPC 以 EntityID 和 MigrationID 定位记录，批量 RPC 还包含源实例身份。已完成回执独立持久化，并随实体 ID 在换主后继续可读。请求方以同一 CommandID 重试未确认命令。

```mermaid
stateDiagram-v2
    ACTIVE --> PREPARING
    PREPARING --> FROZEN
    ACTIVE --> TRANSFERRING: 固定 Tick 纯运动合批
    FROZEN --> TRANSFERRING
    TRANSFERRING --> TARGET_READY
    TARGET_READY --> COMMITTING
    TARGET_READY --> COMMITTED
    TARGET_READY --> RECOVERING
    COMMITTING --> COMMITTED
    COMMITTING --> RECOVERING
    RECOVERING --> COMMITTED
    RECOVERING --> ABORTED
    PREPARING --> ABORTED
    FROZEN --> ABORTED
    TRANSFERRING --> ABORTED
    TARGET_READY --> ABORTED
    COMMITTED --> FORWARDING
    ABORTED --> ACTIVE
```

1. Prepare 验证源权威、目标归属、记录修订、预期几何版本和迁移 ID。实体同一时刻只能有一个未决交接。
2. 持久准备事务写入目标快照并围栏源写入。已并发提交的命令由实体修订比较判定先后。目标依据同一记录确认 Ready，并在权威切换后开始处理命令。
3. Commit 在目录权威事务中校验源 token、状态、几何前提及目标 ready，并替换权威和发布其实例 token。此事务是线性化点。所有后续状态提交处重复原子校验 token。
4. CAS 超时、ACK 丢失时使用 MigrationID 查询结果并校验线性一致的目录记录。仅确认迁移记录已中止且 owner 仍为源时可解冻。旧节点恢复先解析目录。
5. 目标或源宕机依据持久记录恢复。Commit 之后目标故障需要重新协调，重新分配使用更高 Epoch。重路由保持 CommandID。当前回执没有自动过期机制，保留量随已处理的唯一命令增长。

验收目标包括丢 ACK、乱序、重复、断连、分区、Commit 前后杀进程、控制面下线、拓扑竞争及并发迁移。各测试需验证同一实体历史上最多一个可提交 token，同一命令业务效果至多一次。部署验收另外测量客户端暂停、RPO 与 RTO。当前实现以请求重试恢复未确认命令，待处理邮箱、接收序列高水位和 Ghost 关系转移仍是扩展点。

实现中的冻结状态、幂等回执、计时器和目标 Ready 通过事务 KV 保存。跨节点帧负责触发 Ready 与激活。目标可协助提交已有 Ready 状态，源只在明确读取未提交且中止 CAS 成功后恢复写入。[运行边界](../architecture/durable-mesh.md)。

启用租约的源成员若在目标 Ready 持久化后失效，当前目标可经过 Recovering 继续提交。进入 Recovering 和最终 Commit 都检查原源记录上的 Epoch 与 Fence，比较源成员键缺席、原源 incarnation 的租约记录、当前目标成员和拓扑修订。源重新注册会使该比较失败，由已注册源与现有迁移记录重新仲裁。普通成员模式和 Ready 之前沿用原恢复路径。KV 读取失败时保持待决，直到一致读取确认成员或迁移状态。

同 Cell 备用接管保留 GeometryVersion。现有迁移仍逐步核对实际源、目标、拓扑修订和成员。源仍有效且目标在已发布布局中已失效的未提交迁移，可由源执行中止并保留原命令及定时器状态。几何变更继续与在途迁移互斥。 [拓扑版本](topology-update.md)

持久 Worker 持有已观察到的迁移记录时，可将该阶段涉及的精确键合并到一次线性一致读取。提示只用于选择读取键。迁移 ID、阶段、成员、拓扑、回执和租约缺席仍按权威记录验证，必要时补读真实迁移依赖的键。目标的 Forwarding 持久确认与同 Cell 的运动采样互斥，确认之后本地投影按修订号去重。 [决策与回归](../adr/0009-durable-motion-conflicts.md)

## 历史结果

EventDriven Worker 可为到期计时器移交显式启用 `durable_event_timer_activation`，要求已启用 `durable_event_timer_transfer`。目标在单个线性一致快照核对当前记录、成员和拓扑，并校验目标 Epoch、Fence、MigrationID、有效位置和几何版本。任一相关 Cell 冻结时拒绝立即发布。检查通过后按规范行修订号发布目标，阶段可保留在 Committed。该通知不修改持久状态，不参与业务写入授权。缺失通知由现有工作索引恢复。只对可信的缺失路由响应回退到旧激活。 [ADR 0028](../adr/0028-read-only-timer-activation.md)

提交或中止事务会在同一次权威 CAS 内更新 MigrationID 标记。正常推进、原节点换代与备用接管的终态均在各自包含权威行的事务内记录。历史结果保留当时的阶段、源与目标实例、两侧 Epoch、几何版本和目标快照版本。该结果不含 Fence、业务回执、组件、计时器内容或节点端点。后来回迁、删除或进入 Forwarding 时，原终态及其修订继续保留。

`worldctl inspect-migration` 按实体 ID 和迁移 ID 查询。新终态输出 `terminal_stamp`，修订来自终态 CAS。尚在当前权威行中的待处理状态或旧版终态输出 `canonical_record`。较早实现只保存 ID 使用标记，已被覆盖的旧迁移输出 `used_stamp`，历史阶段无法从该标记确定。批量对账遇到已经被后续迁移覆盖的记录时，可用原源实例一致的历史 Commit 确认旧动作已经完成，并保留读取到的当前权威行。 [运维用法](../architecture/persistence-recovery.md)

## 按阶段合批的纯运动移交

启用后，源可将同一 Tick、同一源与目标 Cell 的一至 12 次纯位置移交按同一协议进行。组内实体拥有各自的 MigrationID、状态版本、Epoch 和 Fence。各阶段在事务中共享成员与拓扑修订比较，同时逐条比较权威 revision。Committed 仍是权威切换点。每条实体记录同时更新 Owner、Epoch、Fence、目标快照、计时器及相关工作索引。

源发送 `/internal/v3/ready-batch` 和 `/internal/v3/activate-batch`，载荷包含源实例身份及 EntityID、MigrationID 对。接收端重新读取并验证权威记录。目标 Ready 的 RPC 响应丢失时，源可以尝试提交，CAS 以持久 Ready 为准。目标缺少批接口、事务或组内记录无法一同推进时，源按各实体原 MigrationID 读取并继续逐实体迁移。激活通知丢失后，工作索引和目标恢复仍可按持久所有权发布投影。

纯运动批处理可由持久 `TargetReady` 直接进入 `Committed`。提交事务逐条验证 Ready、成员与拓扑。激活通知到达后，目标在同一次线性一致读取内核对迁移 ID、原源身份、当前目标成员、拓扑、Epoch 与 Fence。目标发布该批当前权威记录并返回确认。投影修订检查防止迟到视图覆盖更新数据。激活确认无需修改权威记录或进入目标的运动写屏障。批量移交的稳定阶段为 `Committed`，同时接受已经经旧协议进入 `Forwarding` 的记录。通知丢失时目标的耐久工作索引或常规权威扫描可恢复投影。

固定 Tick 批准备将目标布局视为提示。权威层一次线性一致读取拓扑、源和目标成员、实体记录及预生成迁移 ID 的使用标记。在同一快照上按 Tick 截止时间过滤到期任务，计算当前位置的下一步，确认源和目标区域归属。同一 CAS 校验实体、成员、拓扑和迁移 ID，写入完整目标运动恢复包、迁移标记和全局变更屏障，并将持久阶段置为 `Transferring`。该事务生效即冻结源权威。目标在 `TargetReady` 持久化前无法进入提交，Ready 持久化后仍由独立的权威切换 CAS 发布。只有一个实体符合本次准备条件时，仍可提交同一运动协议。其余实体沿用逐实体 Tick。已处于旧协议中间阶段的记录按原阶段继续。提交结果未知或重放已使用的迁移 ID 时，保持原 ID 和请求顺序执行对账。

源节点得到确定的固定 Tick Prepare 结果后，可根据封存记录构造目标真正持久化时的 `TargetReady` 内容。支持精确值比较的存储能够在同一 Commit 事务内比较整条规范 Ready 状态、源成员、目标成员、拓扑和原迁移标记修订。目标 Ready 的 HTTP 回包可以丢失、重复或提前到达，提交以存储检查为准。比较明确失败及已知预算拒绝沿用线性一致读取和修订 CAS。提交结果未知按原迁移 ID 恢复。节点间 Ready 和 Activate 使用原协议。

### 目标侧完成试验

显式启用 `durable_target_commit` 时，固定 Tick 的完整 Prepare 可以委托目标原子完成同批 Ready 和 Commit。Prepare 持久化批大小。源仅在确认完整批和 Prepare 修订后发送 `/internal/v4/finalize-motion-batch`，载荷为源实例、Prepare 修订及原实体和迁移 ID。目标在同一事务比较双方成员、拓扑、权威行及迁移标记的确切修订，再写入最终权威和两侧工作索引。终态与准备阶段之间无独立 Ready 写入。

目标提交后读取当前权威、成员及未冻结拓扑，用实际行发布后应答。源收到成功应答后独立确认当前权威，再按存储修订剔除旧投影。重复和不确定结果按原 MigrationID 对账。部分准备、传统端点及业务迁移沿用现有恢复规则。

源的一次线性一致确认同时返回实体行和拓扑键修订。本轮每项慢任务均完整移交、确认修订彼此一致并等于采样拓扑时，源复用该修订检查投影发布。每项确认都在本任务最后一次写入后发生，因此最后一次确认覆盖整个移交批次。任一慢任务对账、回退、混用逐实体路径，或确认修订与采样修订不同，发布前重新读取拓扑。源若已经观察到更新拓扑，则停止该轮投影发布。 [决策和混合运行](../adr/0016-target-finalized-tick-handoff.md)

慢 Tick 作业重读规范行时，若实体已经回到同一节点且权威 Epoch 已更新，只吸收该规范行，等待下一轮采样再推进运动。该检查也保留原采样为远端实体时的激活恢复行为。

## 持久 EventDriven 的到期计时器

`durable_event_timer_transfer` 只影响使用同一权威存储的 EventDriven Worker。源端以 Tick 截止时间重新查验最早到期项，复算命令结果并核对待保留的计时器。首次持久事务比较拓扑存储修订、源和目标成员、规范行、未使用的 MigrationID 与未结算业务回执，写入冻结后的 `Transferring` 与迁移屏障。

目标仍持久化 Ready，提交继续在同一事务更新所有权、Epoch、新 Fence、状态、剩余计时器与业务回执。未知结果按原 MigrationID 查证，重复响应及恢复沿用原事务规则。该路径使用既有阶段编码。 [原生回归和容量对照](../benchmark/phase-9-direct-event-timer-transfer.md)


### 目标完成单实体到期移交

V5 EventDriven Worker 可同时启用 `durable_event_timer_target_finalize`、`durable_event_timer_transfer` 和 `event_deadline_work_index`。新开关默认关闭。源在确认新的到期移交准备后，把原 MigrationID、计时器键和 Prepare 修订发送至已记录的目标实例。已有移交继续按持久阶段推进。

可选的 `durable_event_timer_topology_hint` 用 Worker 已观测的布局选择跨 Cell 目标。Prepare 继续约束当前实体及两侧成员实例、拓扑修订和回执。精确读取确认旧布局且原尝试未落库，或进入 Prepare 前发现目标已注销时，源可重新查询一次拓扑。目标注销的回退需观察到拓扑修订变化。未知写入仍查询原 MigrationID。 [容量与故障回归](../benchmark/phase-9-slg-timer-route-capacity.md)

目标校验准备行及使用标记同为该修订，确认源和目标实例、Cell、Epoch、Fence、几何与拓扑状态，复算最早到期命令和保留计时器。源准备事务保存委托，普通准备的移交无权走此路径。目标在单实体事务中应用 Ready 和 Commit 的校验，提交目标权威、规范状态、回执、移交终态及 V5 工作索引差分。每个实体保有独立提交修订。V5 差分直接从实际的 Transferring 状态计算。

目标确认当前权威和拓扑后在同一个请求内发布投影。源独立读取原移交终态和同修订的业务回执。首次目标调用超时、持久核验返回权威冲突且源请求仍可运行时，源最多重发一次完全相同的委托，再读取原终态和回执。两次目标调用各有一秒截止期限，共用上层取消。重发继续受原 Prepare 修订、Epoch、Fence 与唯一业务回执约束。遇到无法证明的结果时保留原移交，由后续 Tick 按持久记录恢复。明确缺少该端点的目标继续使用旧 Ready 路径。若提交成功但目标无法确认或发布，目标 V5 完整库存可重新发布。容量及客户端可见间隔需要独立测量。

混用不同构建时，读取配置的旧进程需使用省略新字段的 JSON，配置解码会拒绝未知字段。参与同一命名空间的 Worker 均需支持 V5 工作索引。源的 `confirmed` 计数证明原移交与同修订的回执已经提交，也涵盖按原 ID 完成的标量恢复。目标的 `target_applied` 计数记录收到明确存储应答的委托 CAS。

本机原生 etcd 验证了目标精确读取后成员换代会使 CAS 失败。在隔离命名空间注入拓扑冻结记录也得到相同结果。无剩余计时器且目标丢失提交确认时，完整库存可以恢复投影。后续回迁覆盖规范行后，原终态与回执仍可确认，重复委托保留当前权威。 [定向命令与原始结果](../benchmark/phase-9-slg-target-finalize-correctness.txt)

确认原回执时，如果实体已经回到当前 Worker 且进入新 Epoch，旧 Tick 停止处理该实体，并将最新规范行交给投影发布。下一轮按新 Epoch 采样并处理剩余计时器。同一 Epoch 可以在一轮内继续处理多个到期计时器。 [原生回迁回归](../benchmark/phase-9-slg-target-finalize-return-epoch.txt)

用相同源码构建、普通持久卷和相同供给设置比较。开启组在执行与验收时都追加 `--durable-event-timer-target-finalize`。关闭组省略该开关。下面使用中档供给，标准档使用 `--slg-size standard`。

~~~sh
set -- --slg-size intermediate --slg-troop-parallelism 8 \
    --event-timer-work-cache --event-settled-work-cache --event-deadline-work-index \
    --event-work-marker-watch --event-anchored-plans --durable-event-timer-transfer \
    --durable-event-timer-activation --durable-event-timer-target-finalize
python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
    --output "$test_dir/target-finalize" --mode durable-slg --work-cache-rows 16384 \
    --event-work-marker-delta --event-work-marker-departures "$@"
python3 -B tools/verify_slg_capacity.py "$test_dir/target-finalize" "$test_dir/target-finalize-verified.json" "$@"
~~~

验收检查每个 Worker 的正式窗口计数，要求至少一条确定成功的目标 CAS。目标旧端点回退按请求记账，出现兼容回退时实验组拒绝通过。源端证明计数可能包括已生效但丢失应答的目标写入。两个计数分别采集，原供给和 18 Hz 门槛保持适用。
