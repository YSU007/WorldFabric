# 持久事件期限工作索引设计

V5 由 `event_deadline_work_index` 显式启用。它仅适用于已启用 V4 缓存的持久 EventDriven Worker。完整区域投影与事件期限采样使用各自的循环。

## 观测与边界

标准 SLG 组合窗口使用 110,000 个实体、八个 Worker 和三个投票成员。全窗尝试 5,006 次工作标记采样，全量回读为零。按各 Worker 同窗采样次数加权，工作采样为 120.317 ms，其中标记读取 51.785 ms、规范读取 37.689 ms、解码合并 29.263 ms。实体任务为 145.983 ms，发布为 19.584 ms。6,740 次逐实体移交平均 287.412 ms。移交耗时累计值包含并行任务的重叠区间。已用原始同窗计数差和归档逐 Worker 结果两种方式验证。 [标准负载和原始证据索引](../benchmark/phase-9-linux-slg-standard-combined.md)

期限索引按到期实体与在途移交选取候选。事件轮次等待其有界实体任务结束，完整投影由独立循环刷新。固定供给、结算延迟和节拍分别验收。 [现有采样与发布](../../internal/meshnode/durable.go) · [任务并发](../../internal/meshnode/durable_workers.go) · [投影水位](../../internal/meshnode/projection.go)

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

规范行修改前保留旧分类，事务构造时计算新分类。索引键的新增与删除和规范行及回执在同一次事务提交。索引值只存格式标记。V5 分类失败时拒绝相关写入。候选按同一 revision 校验唯一性，实体执行按当前规范行与围栏判断。 [规范写入](../../internal/authority/event_deadline_writes.go)

| Canonical 写入路径 | 提交契约 |
| --- | --- |
| 普通创建、带键创建、Join 预留和领取，删除、普通命令、Guarded Velocity、计划提交、直接计时器及计时器结算 | `persistRecord` 通过 `appendCanonicalWork` 合并旧、新的索引成员。保留 Join 过期、原回执和定时器取消语义。 |
| Scalar Begin、DueTimer Begin、Advance、Forwarding、Recover | 同一 `persistRecord`。保留 `AdvanceFrom` 的规范阶段证明。 |
| Batch Begin、Advance、Tick Commit、Target Finalize | 各行索引差分参与实际事务预算。 |
| 普通拓扑变更、分阶段几何更新、备用接管及改派 | 按改派后的权威归属更新期限与恢复分区。几何预检与实际事务使用同一预算。计划准备期的索引可先出现，读后仍须通过当前拓扑发布和冻结检查。 |
| 同 Cell 批量 MotionWriter | 当前独立写入保持 NodeID、迁移阶段和整组计时器，仅修改运动状态。分类与速度解耦，因此期限和恢复键不变。若以后修改这些字段，同一事务必须纳入索引差分。 |

涉及同批多行时，对新增索引的字节和操作同时计数。现有页拆分及明确的事务失败回退继续按预算执行。任何降级路径都必须维持同一索引差分，或拒绝写入。 [通用持久事务](../../internal/authority/store.go) · [普通计划写](../../internal/meshnode/plan.go) · [Join](../../internal/authority/join.go) · [批移交准备](../../internal/authority/migration_batch_begin.go) · [批状态推进](../../internal/authority/migration_batch_advance.go) · [批提交](../../internal/authority/migration_batch_tick_commit.go) · [目标批提交](../../internal/authority/migration_batch_tick_finalize.go) · [常规拓扑](../../internal/authority/topology.go) · [几何阶段和预算](../../internal/authority/geometry_pages.go) · [备用接管](../../internal/authority/standby_recovery.go) · [独立运动写入](../../internal/authority/motion.go)

## V5 离线切换

1. 停止全部 Worker 和权威写者，关闭旧控制入口及自动重启。完成或取消分阶段拓扑、备用接管和改派。继续未完成的实体移交前需要保留现有恢复条件。核对命名空间成员为空及拓扑计划静止。旧手动拓扑和直接使用 Store 的管理工具能绕过成员准入，部署期间需隔离。
2. 在比较已部署 schema 修订和分阶段拓扑、备用接管计划键缺席的事务中，置为 V5 清理阶段并安装持久写入围栏。所有旧模式和新 V5 Worker 在清理和回填期间均拒绝准入。旧成员准入事务对 schema 的比较失败。保留旧 schema 的兼容 Store 在改变期限或恢复成员时，比较写入围栏缺席并失败。
3. 清理两个新索引前缀。每次从头读取有界页，按当前阶段修订比较并原子删除该页。应答丢失后重新读第一页。兼容程序可能在升级前维护部分索引，随后旧程序可以改写规范行而留下过期期限键，所以仅补写当前实体无法证明完整性。
4. 证明两个前缀为空后，从清理阶段 CAS 切换到独立的回填阶段。两个阶段使用不同的持久状态和修订。已准备的清理事务在回填开始后不能删除新键。回填按规范记录键有界分页，比较阶段和各行修订，为全部存活行重新推导并写入两个前缀。完成前中断可从第一页重扫，已有相同键可幂等写入。
5. 全部规范页成功处理且成员与静止拓扑条件仍成立后，以回填阶段修订 CAS 发布 V5。其他回填者的旧阶段写被围栏，丢失发布应答以当前 schema 核对。发布仅接纳理解 V5 的 Worker。所有管理写者继续遵循同一索引契约。回退按离线快照恢复处理。

证明依赖规范行在离线维护区间静止和所有兼容写入事务的原子更新。缺少该运维前提时，空成员表和单独扫描不足以给出证明。清理、回填和发布使用有界操作，超限时缩页或拒绝发布。 [现有 V3 升级及成员比较](../../internal/authority/work_schema.go) · [成员准入](../../internal/authority/members.go) · [静止拓扑计划键](../../internal/authority/geometry_transition.go) · [离线恢复](../../deployments/ha/README.md#离线恢复)

## 执行和故障处理

运行时以一笔线性一致只读事务读取当前 Worker 的期限区间、恢复区间和成员、拓扑控制键。每轮固定一次 cutoff。单轮最多取 384 个到期标记和 96 个恢复标记。某区间仍有条目时，该区间下一轮从最后一条继续。扫描到尾部后回到区间起点，以便重试先前未能执行的期限。游标随 Worker 进程和身份丢弃。 [窗口读取](../../internal/authority/event_deadline_read.go) · [存储契约](../../internal/authoritykv/windows.go)

候选对应的规范行按批读取。若更高修订的规范行已取消、改期、删去或改派该候选，本轮跳过。执行在实体锁内重新读取规范记录，经成员、拓扑、权威、迁移和回执检查后提交。权威事务超时后沿原操作 ID 或迁移 ID 查证。恢复候选适用于没有计时器的在途移交。

完整库存以单独的后台循环启动时刷新，之后在完成一轮后等待一秒。它每轮最多恢复 128 条旧 incarnation 的源记录，单次刷新可取消并设 20 秒预算。恢复原期限和 Fence 后进入正常调度。库存负责投影范围、拓扑水位和就绪状态。到期轮次只增量发布已观察的规范行。两种循环共用实体锁，数据库写入使用原有权威事务。 [Worker 循环](../../internal/meshnode/event_deadline.go)

`dwe_world_work_tick_deadline_index_total` 记录两种轮次及行数。`dwe_world_work_tick_oldest_due_seconds` 记录最近一次有界页的最老期限。`dwe_world_event_timer_settlement_delay_seconds` 记录已观察到结算的到期至确认耗时。固定供给、未完成计时器和观测的结算确认分别核对。 [指标定义](../../internal/meshnode/event_deadline_metrics.go)

## 验收计划

- 比较规范记录重推导和索引全集。覆盖挂起、同一时刻替换、取消、Join 到期、删除、旧 incarnation、迁移开始与中止、完整迁移和待发布几何及备用接管。
- 注入清理、回填与发布应答丢失，模拟并行维护者，验证切换不漏键、历史 writer 准入拒绝和超限缩页。
- 使用真实多进程故障夹具验证源 Ready 前后宕机、目标重启、事务未知及拓扑冻结。保持原 timer ID、到期时刻和回执。验证旧 Fence 被拒绝，原业务操作至多一次结算。
- 在相同供给与二进制上比较索引写放大、标记或期限页数、规范读取、任务耗时和投影更新时间。同时记录最老待处理期限、期限至回执延迟、未完成与延期任务、Bot 提交和完整轮次、Worker 成功节拍。提升空闲轮次频率不能代替这些证明。
