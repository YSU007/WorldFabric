# 权威交接协议（Phase 4）

消息使用 MigrationID、EntityID、SourceNode、TargetNode、源/目标 Epoch、GeometryVersion、StateVersion、FencingToken 与请求幂等键。目标就绪引用持久化的恢复包及摘要。包包含组件、计时器绝对期限、已完成回执和接收序列高水位。未接纳命令由 Gateway 以同一 CommandID 重试。

```mermaid
stateDiagram-v2
    ACTIVE --> PREPARING
    PREPARING --> FROZEN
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

1. Prepare 验证目标归属、容量、源凭据和预期几何版本。实体同一时刻只能有一个未决交接。
2. Freeze 在提交屏障后标记、排空已接纳事务并生成高水位。目标只暂存，禁止在 CAS 前执行。
3. Commit 在目录权威事务中校验源 token、状态、几何前提及目标 ready，并替换权威和发布其实例 token。此事务是线性化点。所有后续状态提交处重复原子校验 token。
4. CAS 超时、ACK 丢失时使用 MigrationID 查询结果并校验线性一致的目录记录。仅确认迁移记录已中止且 owner 仍为源时可解冻。旧节点恢复先解析目录。
5. 目标或源宕机依据持久记录恢复。Commit 之后目标故障需要重新协调，重新分配使用更高 Epoch。转发保持 CommandID，带跳数限制。幂等记录保留至少覆盖客户端重试期，过期拒绝重放。

验收注入丢 ACK、乱序、重复、断连、分区、Commit 前后杀进程、控制面下线、拓扑竞争和并发迁移。断言任何历史中最多一个可提交 token，同一命令业务效果至多一次。逐次记录暂停、RPO 与 RTO。

实现中的冻结状态、幂等回执、计时器和目标 Ready 通过事务 KV 保存。跨节点帧负责触发 Ready 与激活。目标可协助提交已有 Ready 状态，源只在明确读取未提交且中止 CAS 成功后恢复写入。[运行边界](../architecture/durable-mesh.md)。

启用租约的源成员若在目标 Ready 持久化后失效，当前目标可经过 Recovering 继续提交。进入 Recovering 和最终 Commit 都检查原源记录上的 Epoch 与 Fence，比较源成员键缺席、原源 incarnation 的租约记录、当前目标成员和拓扑修订。源重新注册会使该比较失败，由已注册源与现有迁移记录重新仲裁。普通成员模式和 Ready 之前沿用原恢复路径。KV 读取失败时保持待决，直到一致读取确认成员或迁移状态。

同 Cell 备用接管保留 GeometryVersion。现有迁移仍逐步核对实际源、目标、拓扑修订和成员。源仍有效且目标在已发布布局中已失效的未提交迁移，可由源执行中止并保留原命令及定时器状态。几何变更继续与在途迁移互斥。 [拓扑版本](topology-update.md)

持久 Worker 持有已观察到的迁移记录时，可将该阶段涉及的精确键合并到一次线性一致读取。提示只用于选择读取键。迁移 ID、阶段、成员、拓扑、回执和租约缺席仍按权威记录验证，必要时补读真实迁移依赖的键。目标的 Forwarding 持久确认与同 Cell 的运动采样互斥，确认之后本地投影按修订号去重。 [决策与回归](../adr/0009-durable-motion-conflicts.md)

## 按阶段合批的纯运动移交

启用后，源可将同一 Tick、同一源与目标 Cell 的最多 12 次纯位置移交合为一组。组内实体拥有各自的 MigrationID、状态版本、Epoch 和 Fence。各阶段在事务中共享成员与拓扑修订比较，同时逐条比较权威 revision。Committed 仍是权威切换点。每条实体记录同时更新 Owner、Epoch、Fence、目标快照、计时器及相关工作索引。

源发送 `/internal/v3/ready-batch` 和 `/internal/v3/activate-batch`，载荷包含源实例身份及 EntityID、MigrationID 对。接收端重新读取并验证权威记录。目标 Ready 的 RPC 响应丢失时，源可以尝试提交，CAS 以持久 Ready 为准。目标缺少批接口、事务或组内记录无法一同推进时，源按各实体原 MigrationID 读取并继续逐实体迁移。激活通知丢失后，工作索引和目标恢复仍可按持久所有权发布投影。

纯运动批处理可由持久 `TargetReady` 直接进入 `Committed`。提交事务逐条验证 Ready、成员与拓扑。激活通知到达后，目标在同一次线性一致读取内核对迁移 ID、原源身份、当前目标成员、拓扑、Epoch 与 Fence。目标发布该批当前权威记录并返回确认。投影修订检查防止迟到视图覆盖更新数据。激活确认无需修改权威记录或进入目标的运动写屏障。批量移交的稳定阶段为 `Committed`，同时接受已经经旧协议进入 `Forwarding` 的记录。通知丢失时目标的耐久工作索引或常规权威扫描可恢复投影。

固定 Tick 批准备将目标布局视为提示。权威层一次线性一致读取拓扑、源和目标成员、实体记录及预生成迁移 ID 的使用标记。在同一快照上按 Tick 截止时间过滤到期任务，计算当前位置的下一步，确认源和目标区域归属。参与本批的实体、成员、拓扑、迁移标记及全局变更屏障在同一事务校验或写入。未参与的实体沿用逐实体 Tick。提交结果未知或重放已使用的迁移 ID 时，保持原 ID 和请求顺序执行对账。
