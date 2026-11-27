# Phase 4 · 持久权威与跨节点迁移

启动 worldd 时配置 `-store`，或在 mesh 配置中填写 `store_endpoints`。Durable Worker 从事务存储登记成员、分配 ID、读写状态。端点属于同一 etcd 集群。存储命名空间通过 World 和 Space 生成。部署需要隔离存储和内部数据面。

实体记录含权威、Fencing、快照、定时器及迁移状态。每次写入同时比较最新实体 revision 与当前成员 revision。进程代数替换后旧实例的写入会被拒绝。每笔 v2 命令以实体、CommandID 和负载摘要去重。相同 ID 不同负载冲突。外部 v1 命令单次使用服务端生成 ID。

移交顺序为准备、冻结、传输、目标 Ready、提交中、已提交、转发。目标从持久源记录读取迁移快照和定时器，验证位置、几何版本与目标身份。Commit 在一个 CAS 中应用目标状态和计时器，切换权威 Epoch 与 token，写入原命令回执。可用的目标可以推进已 Ready 的事务。响应丢失时查真实迁移状态，源需要通过显式 CAS 中止才能恢复写入。中止与迟到 Ready 竞争同一修订版本。

目标进程重新接管自己的已提交记录时推进 Epoch 与 fence。冻结但未提交的迁移可由原 Cell 的新 incarnation 在事务中中止并恢复。在成功提交之前不得运行迁移目标业务。旧源与目标公共投影可在短窗口重叠，跨区结果使用实体 ID、Epoch 和视图版本去重。

计时器以绝对时间存储，命令提交与移除自身计时器同一事务。跨区定时命令把移除动作带入迁移提交。后续 SLA 需按实际存储耐久性与生产时钟测量。Worker 扫描命名空间或启用按所有权读取来恢复和调度。采样中尚未到期的计时器计入负载，只有到期、运动或恢复需要时才安排逐实体任务。TTL 内公开读可滞后。多副本存储与检查点见[持久化与恢复](persistence-recovery.md)。容量测试见[性能方法](../benchmark/methodology.md)。

持久写操作按实体 ID 映射到固定锁槽。同一 Tick 保持一个调度入口。同 Cell 的批量移动在短写屏障内采样并提交 CAS，隔离普通位置无关写入。跨 Cell 交接和到期任务使用有界工作组，取得实体锁槽后读取当前记录。来自多个实体的任务可并行，单个实体按期限和事件 ID 处理。确认提交的修订号用于投影发布，未确认的事务由一致读取协调。 [调度决策](../adr/0008-durable-handoff-concurrency.md)

持久 Worker 默认每 Tick 最多并行执行 4 个逐实体任务。Mesh JSON 的 `durable_tick_parallelism` 可设为 1–32，当前值见 `dwe_world_durable_tick_job_parallelism`。回环压测以 `--durable-tick-parallelism` 指定同一设置，可对照 `entity_jobs` 阶段耗时和实际 Tick 频率。增大上限会增加存储和对端在途请求。一次 Tick 在本批任务结束后发布投影。

源收到 Ready 确认后可以直接尝试持久化 Committing。事务仍验证当前记录已经达成 Ready、迁移 ID 和权威围栏。确认丢失、状态不明或事务失败时，源读取权威记录再决定重试或中止。

Mesh 客户端复用同一 Worker 内的 HTTP Transport。每个远端连接池限制为 64 个连接、最多保留 32 个空闲连接，默认请求期限和写事务的未知结果处理保持在各自协议边界。压测包装器保留同一 Transport 以计量 HTTP 载荷。

可显式设置 `durable_handoff_batch: true`，容量工具对应 `--durable-handoff-batch`。启用后，每个有界工作槽最多推进一组同路纯运动移交。未来计时器随状态转移，到期计时器和带幂等回执的命令走逐实体处理。权威批写设置事务条目数和载荷上限。采样、按版本分组和投影更新以原实体为单位。批量 Ready 之后可直接提交，目标通过一致性只读确认发布目标投影。监控 `dwe_world_handoff_batches_total`、`dwe_world_handoff_batched_entities_total` 和 `dwe_world_handoff_batch_recoveries_total` 可对比组大小及回退次数。组内独立权威校验见 [ADR 0011](../adr/0011-batched-motion-handoff.md)。

同 Cell 运动事务默认每批最多 64 个实体。Mesh JSON 的 `durable_motion_batch_size` 可配置为 64–94，实际值见 `dwe_world_durable_motion_batch_size`。每笔事务独立检查比较列表、写入列表及编码载荷。世界边界停止运动时，事务还同步更新工作索引。Worker 仅在明确未提交且可拆分的失败后重试子批。未知结果走权威状态对账。 [原生拆批与容量证据](../benchmark/phase-9-motion-batch-size-results.md)

启用批量运动移交的 Worker 额外报告 `dwe_world_handoff_batch_stage_duration_seconds` 和 `dwe_world_handoff_batch_stage_failures_total`。阶段标签为 `prepare`、`freeze_transfer`、`peer_ready`、`commit` 和 `peer_activate`。准备统计包含恢复包写入、源冻结及拆回逐实体路径前的尝试。新版固定 Tick 合批会保留 `freeze_transfer` 指标标签供既有面板使用，该路径的持续时间直方图计数保持为零。激活确认失败计入阶段错误，已完成的权威提交仍以持久目录为准。抓取间隔内的指标可分别核算源节点等待 Ready、提交与激活的时间。

带回执的速度命令在权威端一次精确读取实体、命令回执、成员与拓扑。写入通过通用权威提交比较对应修订，保留运动写屏障和命令 ID 去重。命令即使未改变速度，也持久化成功回执并保持实体版本。结果未知时用原命令 ID 查询。

### 速度输入路由

本地 Worker 以公开投影判断实体可能由当前实例持有，然后从线性一致存储重新读权威、成员、拓扑和命令回执。仅明确的过期路由回到通用解析。写入结果未知时保留错误和操作 ID，后续使用同一回执键重试。

受集群密钥保护的实体读取可通过响应头返回已观察到的权威端点。Profile Runtime 仅短期保存配置中已有端点的索引，并将其用作下一条速度输入的首选入口。旧 Worker 不带提示头时继续使用配置顺序。迁移后的陈旧提示由正常权威解析接管，存储事务继续验证 Epoch 和 Fence。
