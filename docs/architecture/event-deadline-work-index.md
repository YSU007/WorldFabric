# 持久事件期限工作索引设计

状态为候选设计。当前分支仅实现期限键编解码和规范记录的纯分类，并保留现有写入、准入与事件调度行为。

## 观测与边界

标准 SLG 组合窗口使用 110,000 个实体、八个 Worker 和三个投票成员。全窗尝试 5,006 次工作标记采样，全量回读为零。按各 Worker 同窗采样次数加权，工作采样为 120.317 ms，其中标记读取 51.785 ms、规范读取 37.689 ms、解码合并 29.263 ms。实体任务为 145.983 ms，发布为 19.584 ms。6,740 次逐实体移交平均 287.412 ms。移交耗时累计值包含并行任务的重叠区间。已用原始同窗计数差和归档逐 Worker 结果两种方式验证。 [标准负载和原始证据索引](../benchmark/phase-9-linux-slg-standard-combined.md)

期限索引的目标是把事件候选发现的开销从扫描所有拥有实体改为读取当前到期实体与在途移交。它会影响全量候选发现和规范读取。跨区协商、权威提交与回执仍需执行。当前 Tick 等待实体任务全部结束，还以完整索引键集合推进投影水位。单独更换到期判断无法省掉全量工作采样。只加快采样也无法据此认定标准供给或成功节拍达标。 [现有采样与发布](../../internal/meshnode/durable.go) · [任务并发](../../internal/meshnode/durable_workers.go) · [投影水位](../../internal/meshnode/projection.go)

## 分区、顺序与状态

每条规范实体记录产生一个期限键、至多两个移交恢复键或空集合。两类键互斥。分区按命名空间与 NodeID。恢复和调度角色由当前 canonical authority 决定。NodeID 复用时新 incarnation 扫描相同分区，写入仍核对当前 incarnation、Cell、Epoch 和 Fence。

| 键 | 语义 |
| --- | --- |
| `event-deadline/v1/<node>/<ordered-time-and-entity>` | 规范记录最早计时器期限，每个 EntityID 最多一项 |
| `event-recovery/v1/<node>/<entity>` | 需要重新检查的未完成移交，源与可推进恢复的目标各一项 |

NodeID 沿用 authority 的键编码。期限后缀使用定长小写十六进制。开头是按位翻转符号位后的有符号 Unix 秒，其后为纳秒和无符号 EntityID。固定宽度的字典序等价于按时刻、EntityID 排序。它覆盖可写入 JSON 的非零 UTC 时刻，避免使用值域较窄的 `UnixNano`。同一实体同一时刻的多个计时器共享候选键。执行时由规范行的 `DueTimerIndex` 按 `(At, Group, ID)` 决定实际顺序，并通过 `FiringKey` 取原有回执 ID 与摘要。 [期限键和分类](../../internal/authority/event_deadline.go) · [计时器语义](../../internal/authority/timer.go)

| Canonical 记录状态 | 期限 | 恢复候选 |
| --- | --- | --- |
| Live 且没有迁移，或 `COMMITTED`、`FORWARDING`、`ABORTED` | 从规范 `Record.Timers` 取最早期限 | 无 |
| `PREPARING`、`FROZEN`、`TRANSFERRING` | 无 | 当前源 NodeID |
| `TARGET_READY`、`COMMITTING`、`RECOVERING` | 无 | 当前源 NodeID 与迁移目标 NodeID |
| Tombstone | 无 | 无 |
| 不受支持的 live 阶段或非法索引输入 | 拒绝推导，报告错误 | 拒绝推导，报告错误 |

终态迁移元数据可保留旧源、旧目标或历史 Fence。当前行的 authority 决定实体归属。未提交的 `Migration.Timers` 是计划结果，只能在提交其目标版本时成为规范计时器。迁移开始把期限键切换为恢复候选。提交将剩余计时器、目标期限键、旧恢复键删除、权威切换与回执写入同一事务。中止恢复旧源期限。恢复候选只能进入现有移交状态机。源失联后的目标提交仍须由既有租约、成员、拓扑和迁移阶段比较证明。 [移交准备](../../internal/authority/migration.go) · [状态推进及回执事务](../../internal/authority/migration_advance_plan.go)

## 写入契约和审计

后续实现需要在修改规范行之前保留旧分类，在构造权威事务时计算新分类。现有 `workRecipients` 可携带旧分类，合并差分的接口须能返回分类错误。分类失败时整条规范写入停止。键未变时可省略索引写。删除或新增键要随规范记录和收据一并提交。索引值只放格式标记，执行不能使用索引值代替规范数据。相同 EntityID 的多种候选输入须去重，比较失败和提交结果未知沿用对应写入协议。

| Canonical 写入路径 | 计划接入位置及要求 |
| --- | --- |
| 普通创建、带键创建、Join 预留和领取，删除、普通命令、Guarded Velocity、计划提交、直接计时器及计时器结算 | `persistRecord` 按现有 `workUpdates` 合并 before/after 更新。保留 Join 过期、原回执和定时器取消语义。 |
| Scalar Begin、DueTimer Begin、Advance、Forwarding、Recover | 同一 `persistRecord`。保留 `AdvanceFrom` 的规范阶段证明。 |
| Batch Begin、Advance、Tick Commit、Target Finalize | 在每条规范行现有 `workUpdates` 位置纳入索引差分与实际事务预算。 |
| 普通拓扑变更、分阶段几何更新、备用接管及改派 | 每条移动记录随现有 `workUpdates` 改派期限与恢复分区。几何预检与实际事务使用同一预算。计划准备期的索引可先出现，读后仍须通过当前拓扑发布和冻结检查。 |
| 同 Cell 批量 MotionWriter | 当前独立写入保持 NodeID、迁移阶段和整组计时器，仅修改运动状态。分类与速度解耦，因此期限和恢复键不变。若以后修改这些字段，同一事务必须纳入索引差分。 |

涉及同批多行时，对新增索引的字节和操作同时计数。现有页拆分及明确的事务失败回退继续按预算执行。任何降级路径都必须维持同一索引差分，或拒绝写入。 [通用持久事务](../../internal/authority/store.go) · [普通计划写](../../internal/meshnode/plan.go) · [Join](../../internal/authority/join.go) · [批移交准备](../../internal/authority/migration_batch_begin.go) · [批状态推进](../../internal/authority/migration_batch_advance.go) · [批提交](../../internal/authority/migration_batch_tick_commit.go) · [目标批提交](../../internal/authority/migration_batch_tick_finalize.go) · [常规拓扑](../../internal/authority/topology.go) · [几何阶段和预算](../../internal/authority/geometry_pages.go) · [备用接管](../../internal/authority/standby_recovery.go) · [独立运动写入](../../internal/authority/motion.go)

## V5 离线切换

1. 停止全部 Worker 和权威写者，关闭旧控制入口及自动重启。完成或取消分阶段拓扑、备用接管和改派。继续未完成的实体移交前需要保留现有恢复条件。核对命名空间成员为空及拓扑计划静止。旧手动拓扑和直接使用 Store 的管理工具能绕过成员准入，部署期间需隔离。
2. 在比较已部署 schema 修订和分阶段拓扑、备用接管计划键缺席的事务中，置为 V5 清理阶段。所有旧模式和新 V5 Worker 在清理和回填期间均拒绝准入。已准备的兼容成员准入事务必须因 schema 修订改变而失败。
3. 清理两个新索引前缀。每次从头读取有界页，按当前阶段修订比较并原子删除该页。应答丢失后重新读第一页。兼容程序可能在升级前维护部分索引，随后旧程序可以改写规范行而留下过期期限键，所以仅补写当前实体无法证明完整性。
4. 证明两个前缀为空后，从清理阶段 CAS 切换到独立的回填阶段。两个阶段使用不同的持久状态和修订。已准备的清理事务在回填开始后不能删除新键。回填按规范记录键有界分页，比较阶段和各行修订，为全部存活行重新推导并写入两个前缀。完成前中断可从第一页重扫，已有相同键可幂等写入。
5. 全部规范页成功处理且成员与静止拓扑条件仍成立后，以回填阶段修订 CAS 发布 V5。其他回填者的旧阶段写被围栏，丢失发布应答以当前 schema 核对。发布仅接纳理解 V5 的 Worker。所有管理写者继续遵循同一索引契约。回退按离线快照恢复处理。

证明依赖规范行在离线维护区间静止和所有兼容写入事务的原子更新。缺少该运维前提时，空成员表和单独扫描不足以给出证明。清理、回填和发布使用有界操作，超限时缩页或拒绝发布。 [现有 V3 升级及成员比较](../../internal/authority/work_schema.go) · [成员准入](../../internal/authority/members.go) · [静止拓扑计划键](../../internal/authority/geometry_transition.go) · [离线恢复](../../deployments/ha/README.md#离线恢复)

## 执行和故障处理

首个接入阶段在独立 V5 命名空间验证写入和影子读取。现有全量调度继续执行。影子读取使用固定修订的有界索引页，首先超过当前 cutoff 的期限即终止，最多多读一页。测试将影子键集合与同一修订规范行重新推导的结果比较。崩溃、压缩或不合法页会丢弃整轮证据，并从最新完整水位重试。 [固定修订页](../../internal/authoritykv/cursor.go)

启用快速调度前，先验证三个执行入口。

- 事件轮次只取当前 owner 分区的到期前缀，候选在锁和明确的截止时间下按现有规则读取规范行。验证当前成员、拓扑、Projection admission 和 EntityID，随后继续原有 Entity Epoch、Fence、行修订、回执和迁移比较。过时索引快照只能造成一次无效候选。提交未知时按原 ID 查询回执或原 MigrationID，保持现有重放行为。
- 移交恢复轮次独立读取恢复分区，包括没有计时器的未完成移交。源和目标仍受角色及租约围栏。换代后的旧 owner 必须先走 `Recover` 或对应备用接管流程，再按当前记录和 Epoch 重选工作。到期队列无需永久的消费游标。临时页游标绑定修订，达到预算、错误或压缩后重新选取；长期不可执行的头部候选只做有界退避并允许后续键处理，成功或跳过须有既有规范事务和回执。
- 全量投影及旧实例恢复在启动和拓扑变化时完成。日常可由独立的有界刷新或经过完整性证明的 Watch 增量驱动。期限切片不能作为完整库存调用 `installWork`，否则它会删掉合法的静止投影。投影 readiness、拓扑水位和负载报告必须继续由对应完整证据推进。 [投影安装](../../internal/meshnode/projection.go) · [拓扑水位](../../internal/meshnode/topology.go)

到期判定遵循现有按轮取一次的绝对时间 cutoff。索引只缩小候选，不自行消耗计时器。重复扫描同一键、进程重启、局部中止或多数派短暂不可用时，旧定时器仍由规范状态、回执和恢复状态决定。截止时间到提交之间的延迟需要观测。 [运行时定时器](../../internal/meshnode/durable.go) · [规范提交](../../internal/authority/write.go)

## 验收计划

- 比较规范记录重推导和索引全集。覆盖挂起、同一时刻替换、取消、Join 到期、删除、旧 incarnation、迁移开始与中止、完整迁移和待发布几何及备用接管。
- 注入清理、回填与发布应答丢失，模拟并行维护者，验证切换不漏键、历史 writer 准入拒绝和超限缩页。
- 使用真实多进程故障夹具验证源 Ready 前后宕机、目标重启、事务未知及拓扑冻结。保持原 timer ID、到期时刻和回执。验证旧 Fence 被拒绝，原业务操作至多一次结算。
- 在相同供给与二进制上比较索引写放大、标记或期限页数、规范读取、任务耗时和投影更新时间。同时记录最老待处理期限、期限至回执延迟、未完成与延期任务、Bot 提交和完整轮次、Worker 成功节拍。提升空闲轮次频率不能代替这些证明。
