# 持久 Worker 工作索引

Authority 保留单个 canonical record 及全量 List。逻辑工作索引用固定 Node ID 和 EntityID 定位，不包含状态载荷。每个非删除实体为 owner 建一个条目。移交抵达 TARGET_READY、COMMITTING 或 RECOVERING 时，目标 Worker 也可发现该实体。读取到候选后仍按 canonical 当前的 incarnation、权威及迁移阶段决定处理路径。

Create、Despawn、迁移状态切换、Recover 和拓扑换主在原 record CAS 内维护相关索引。普通命令、定时器更新及同 Cell 移动不会更改索引成员。索引故障不能绕过 canonical fencing。拓扑切换中每个换主实体会多用索引删除及写入操作。现有有界事务额度仍然适用。

Worker 先做自身工作前缀的线性一致范围读取，保存空结果也有效的快照修订号，再按批次线性读取候选 canonical rows。各批次读取可见比索引更晚的提交。因并发迁移而在快照后才出现的候选会在后续 Tick 读取到。对于仍在范围中的候选，canonical CAS 保底。选择同 Cell 移动时沿用原始 KV 字节证明。

支持修订过滤的 KV 后端由每个 WorkIndex 保留一份所属 Node 的冷记录。缓存只收录当前归属本 Node、速度为零、无计时器且无迁移记录的实体。每份默认最多 8,192 条，原始编码长度总计不超过 16 MiB。返回组件映射和字节的独立副本，缓存只保留解码状态。缓存基准修订号是前一次完成的索引快照修订号；缓存中的实体记录均在该修订号之后或当时读取。并发读取只能发布不低于当前缓存的索引快照，缓存超限时仍逐条读取其余候选。

已缓存的候选通过只读事务逐键确认 canonical 记录存在，并获取基准修订号后修改的完整记录。缺少任意请求的 canonical key 会报告工作索引错误。新增候选或不符合冷记录条件的实体走普通精确读取。当冷记录在范围扫描后开始移动，返回的完整行仍携带本次读取的存储修订和原始字节，可交给原有运动 CAS 路径。缓存无法改变索引范围、投影水位或权威校验。旧 KV 后端继续使用普通的精确批量读取。

已经发布的投影若在范围快照中缺席，并且投影修订号不高于该快照，便从 Worker 投影中撤下。较晚的 Activation 或 Spawn 结果保留。快照水位阻止失序的旧通知重新建立已撤下投影。已确认移出的实体不必保留永久 Worker 级墓碑。

稀疏投影读取完整且按 EntityID 排序的候选集。密集及交错分布的 ID 用精确位图检查候选集成员。位图在发布锁内复用，每个 Worker 上限为 256 KiB。小集合和 ID 跨度较大的集合沿用二分查找。投影修订、水位和退订规则沿用原有契约。 [基准](../benchmark/phase-9-projection-inventory.md)

## 启用和升级

`worldd` 默认使用全量扫描。对于持久化 Mesh，在各 Worker 共用的 mesh JSON 中设置 `"scoped_work_index": true`。Worker 启动期间回填索引，并在首次 Tick 前加载所属范围。拓扑投影重新加载亦使用所属范围。内存目录模式不能启用此配置。

升级旧库时先停止这个命名空间的全部旧版写者，再启动启用了该配置的新版 Worker。可先启动一个 Worker 完成回填，随后启动其余 Worker。旧版程序不会维护索引，不能与已启用索引的 Worker 混合运行。已启用该功能的命名空间会在成员注册事务中拒绝使用旧扫描配置启动的新版 Worker。旧版二进制不执行此检查。配置回退本身无法撤销 schema。

回填读取 canonical records，以受限 CAS 批次重建，同时比较记录修订号与缺席的 schema marker。遇到并发新写者会隔离冲突并重读记录。批次失去应答后已提交的索引可存在，启动时可继续回填。所有批次结束才持久化 schema marker。新版写路径预维护索引成员，即使当前 Worker 使用默认扫描。全量 List 继续服务拓扑管理和恢复。

## 修订标记模式

持久命名空间可显式启用索引版本 2。索引键和值沿用原格式，Worker 读取线性一致的成员快照时也取得每条索引键的修改修订。任何从冷状态开始或变为冷状态的权威修改，在同一事务内更新所属 owner 的索引修订。普通移动仍只更新 canonical record；在世界边缘停下时，批量运动事务也会更新冷记录的索引修订。成员新增、迁移目标就绪、换主和删除继续通过同一事务维护。

缓存只复用取得时 canonical 修订不高于 marker 修订的冷记录。下次一致快照中的 marker 修订相同时，可直接复用缓存副本。较晚的 canonical 读取可以给当前 Tick 使用，高于采样 marker 的行不能为该 marker 建立证明。其它候选照常完整读取。原生 etcd 的 V2 紧凑索引范围分页以 2,048 条为起点，续页固定在首次读到的修订，响应超限时按相同键游标和修订缩小页。续页所需的修订被压缩时，丢弃旧分页并从前缀开始重读一次。若新一轮仍然失败，当前 Tick 保留已发布的投影和水位。 [分页与 Worker 验收](../benchmark/phase-9-live-recovery-evidence.md#工作范围分页压缩)

持久 Tick 可在 V2 最后一批 canonical 读取中同时取得成员和拓扑。后续确认拓扑键的修改修订不晚于索引快照修订。若本地已见更新布局，也会拒绝使用该快照。静态 Tick 使用拓扑，运动 Tick 还用成员修订构建 CAS 围栏。末批容量不足、没有待查询实体或读取被明确以容量拒绝时沿用原读取，最后再取当前拓扑。处理慢任务或运动结果回读后继续验证拓扑。 [受控基准](../benchmark/phase-9-singleton-and-work-sample-results.md)

这里依赖事务化写入约定。绕过引擎直接删除或修改 canonical key 不会改动对应 marker，已缓存的 Worker 可能无法即时检出。仅允许引擎写者修改底层记录。离线快照恢复后重启全部 Worker 并重建投影及缓存，保证缓存和存储处于同一时间线。

### 离线切换

在各 Worker 共用的配置保留 scoped_work_index，并添加 revisioned_work_index。切换前停止该命名空间的全部旧 Worker，关闭旧版自动重启，并确认注册成员已注销。正常停机用 SIGTERM。租约节点也可等待租约失效。若未使用租约的旧进程异常退出，在切换前用原兼容配置安全接管同一 Node 再正常停机，使对应 incarnation 注销。

```json
"scoped_work_index": true,
"revisioned_work_index": true
```

新版拒绝在仍有注册成员时启动升级。待重建 schema 标记阻止新版注册。旧版 scoped 进程若已通过旧 schema 检查，注册事务没有这条比较，因此需要先完成停机与禁止旧版重启。首个新版 Worker 写入待重建标记，按 canonical records 回填后发布版本 2，再注册成员。回填应答丢失时用相同配置重启并继续。完成后需要保持新版写者。回滚须参考恢复 runbook 并完整重启，单独关闭配置开关不会恢复旧 schema。 [快照恢复](../../deployments/ha/README.md#离线恢复)

### 融合读取

启用 V2 的固定或混合 Tick 可在 Mesh JSON 设置 `"fused_work_tick_read": true`。Worker 将范围、最多 93 个预测精确键、成员及拓扑放入一次线性一致读取。在同一快照中验证 marker 与当前必读键。预测未覆盖时重新读全部必需权威行，范围和事务超限时使用常规路径。运动事务继续核对同 Cell 权威及成员、拓扑的存储修订。观察 `dwe_world_work_tick_fusion_total` 和 `dwe_world_work_tick_sample_stage_duration_seconds` 记录采用、回退和阶段耗时。 [设计及误差边界](../adr/0018-fused-work-tick.md) · [容量对照](../benchmark/phase-9-fused-read-94-results.md)

### 事件驱动工作标记增量

持久 Event-driven Worker 可在索引版本 2 至 4 上启用 `event_work_marker_delta`。首次读取完整的所属范围，并保留按实体 ID 排序的修改修订。之后在同一个线性一致只读事务取得完整前缀计数、旧水位之后仍存在的变更键、成员和拓扑。已知完整集合与全部返回变更的并集覆盖当前键集。只有当前计数等于并集大小时，才使用并集推进水位。删除及删除同时加入新实体会触发完整分页读取。范围截断、证据缺失和容量限制触发同一回退。畸形响应或回退修订倒退会拒绝本轮。

标记保留上限取 32,768 和显式配置的工作缓存行数中的较大值，一次增量最多 512 个键。缓存的冷记录继续按当前标记修订核验，新记录和不符合缓存条件的记录精确读取。若发生稍晚的规范记录读，成员与拓扑取该读或之后的线性一致结果。完整回退后也检查成员实例和拓扑。权威写入继续比较实体、成员和拓扑围栏。

Mesh 配置示例

```json
{
  "simulation_mode": "event",
  "scoped_work_index": true,
  "revisioned_work_index": true,
  "event_work_marker_delta": true,
  "work_cache_rows": 16384
}
```

此段与当前世界、存储和 Worker 路由配置合并。增量读取使用 KV 的可选范围接口，内存和 etcd 适配器均已实现。

`work_cache_rows` 控制每 Worker 的冷缓存上限，需要启用 `revisioned_work_index`。省略后使用 8,192 行，允许显式配置到 131,072 行。规范行的编码字节上限取 16 MiB 和配置行数乘 512 字节中的较大值。65,536 行对应 32 MiB，131,072 行对应 64 MiB。Go 进程内存还包括解码后的对象、标记、临时缓冲，以及仍被读取的写时复制版本，需要单独测量。超出预算的行继续接受完整的权威查询与事件处理。标记返回量按范围键计数。后端树遍历成本需要单独测量。 [Linux 采样和容量证据](../benchmark/phase-9-linux-slg-standard-results.md)

`sticky_motion_stamped_cold_reuse` 可选复用静止记录的有序布局。当前 Tick 的名册戳、标记序列、冷缓存和成员实例均须匹配已检查的版本。缺项按原路径读取，证明失效时重新检查静止行。已发布过同一完整布局且水位推进时，持久化 Tick 可直接跳过静止区间的投影分类。运动批次和慢任务只处理区间外的记录。冷启动写入已确认或提交结果不明时，按原路径检查每项冷记录。退订继续使用完整候选集，已证明的范围只检查尚有变化的条目。负载统计按静止区间计数，并从实际记录读取原采样序号对应的位置。 [125,000 行微基准](../benchmark/phase-9-stamped-cold-reuse.md)

启用 `event_work_marker_delta` 后可以同时设置 `event_work_marker_departures`。每次最多探测 92 个刚确认迁出的标记。探测结果与范围、完整计数、成员和拓扑来自同一存储修订。候选只有在该快照中的工作键确实缺席时才从旧集合扣除，复入保留当前键。未知删除仍需完整分页采样。 [原生验证与容量对照](../benchmark/phase-9-linux-event-marker-departures.md)

### 版本 3 定时器工作缓存

Event-driven Worker 可同时设置 `event_work_marker_delta` 和 `event_timer_work_cache`。版本 3 将无速度、无进行中迁移、由当前节点持有的定时器行纳入同一缓存预算。规范行修订须小于或等于所属 Marker 修订，只有完整性已验证的采样和相同 Marker 修订允许复用。当前二进制的权威事务在写入或移出可缓存状态时，同步刷新 owner Marker，涵盖定时器替换、取消、迁移阶段推进和运动停止。返回给采样调用方的状态和定时器数据使用独立复制。

缓存可以标记一条记录已经到期。执行入口仍重新读取当前权威行，检查实际到期项，并在提交事务中核验权威围栏和收据。采样后的写入会在下一轮被发现。`dwe_world_work_tick_sample_items_total` 的 `timer_rows_cached` 和 `timer_rows_reused` 统计每次成功采样保留和复用的定时器行数。

启用版本 3 前停掉该命名空间的所有旧 Worker 和旧版管理进程，并禁止旧进程重启。升级会关闭成员准入，分页扫描规范记录，分批回填后发布版本 3。中断后使用原配置重启继续回填。已发布的命名空间要求 Worker 使用版本 3 配置。关闭开关不会还原 schema，版本切换需要按离线恢复流程处理。 [快照恢复](../../deployments/ha/README.md#离线恢复)

### 版本 4 已结算实体工作缓存

持久 Event-driven Worker 可在版本 3 配置上增加 `"event_settled_work_cache": true`。完整标记采样允许当前 Worker incarnation 复用无速度、无定时器、迁移阶段为 `COMMITTED`、`FORWARDING` 或 `ABORTED` 的规范记录。写入改变这些记录或使它们脱离缓存条件时，权威事务同时刷新所属标记。缓存条目记录规范行和标记的修订，复用时要求相同标记修订。返回的实体组件、迁移记录及迁移相关数据各自独立。通用采样与运动采样继续精确读取终态迁移行。

普通静止行、定时器行和已结算行共享行数和字节上限。使用 `dwe_world_work_tick_sample_items_total` 的 `settled_rows_cached` 与 `settled_rows_reused` 观察新类别的保留和复用次数。版本 4 仍按原流程执行到期定时器并比较权威、成员和拓扑围栏。

先完成或取消该命名空间的分阶段几何更新与备用接管，再停止全部 Worker 和写者，同时关闭旧版自动重启及控制入口。成员表为空仅用于成员准入检查。旧版手动拓扑事务和直接使用权威 Store 的管理程序可能绕开成员注册。应在回填和恢复期间隔离这些旧版写者，发布后仅运行支持版本 4 标记契约的写者。首个 V4 Worker 在关闭成员准入后按页回填，成功发布后其他 V4 Worker 可加入。中断后用原配置重启并重新扫描分页，旧配置在重建中和发布后均拒绝加入。恢复旧配置需用对应 schema 的离线备份。 [手动拓扑事务](../../internal/authority/topology.go) · [快照恢复](../../deployments/ha/README.md#离线恢复)

## 回环存储读取基线

在 Apple M4、darwin/arm64、Go 1.27.1 和原生 etcd 3.7.1 上测量一个活跃 owner 的读取。固定 128 条活跃和 4096 条冷记录，每条记录含 128 字节公开组件及 1024 字节私有组件。远程 owner 存在时，冷记录由其他 owner 分担。每项执行 5 次读取，独立运行 3 轮。下表为各轮平均耗时的中位数。 [原始基准输出](../benchmark/scoped-worker-scan-native.txt)

| Owner 数 | 全量 ms/次 | 作用域 ms/次 | 全量 → 作用域 HTTP 请求 | 全量 → 作用域记录数 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 65.996 | 100.672 | 33 → 77 | 4224 → 4224 |
| 2 | 66.342 | 3.223 | 33 → 3 | 4224 → 128 |
| 4 | 66.285 | 3.163 | 33 → 3 | 4224 → 128 |
| 8 | 65.994 | 3.531 | 33 → 3 | 4224 → 128 |

多 owner 场景每次存储响应体从 11,661,983 字节降至 388,001 字节。此基线的单 owner 对照每次重新下载全部实体状态，附加的索引扫描和多键读取提高了耗时。这是单活跃 owner 的扫描基准，覆盖回环 HTTP 和记录解码。多 Worker 并行模拟、跨机器通信和多副本持久化的容量仍需独立测量。内存实现的前缀选择仍遍历进程内键表。

## 回环冷记录复测

沿用相同机器、128 条活跃记录和 4,096 条冷记录的负载。原生 etcd 各运行三轮，每轮五次。每次采样均返回完整的候选实体状态。变更场景在计时区间外提交全部 128 条活跃记录的下一步位置，随后在计时区间内读取并校验最新位置。表中取各轮平均值的中位数。 [原始比较](../benchmark/scoped-worker-cache-native.txt)

| 场景 | 精确读取中位数 | 冷缓存中位数 | 精确读取 → 冷缓存响应字节 |
| --- | ---: | ---: | ---: |
| 1 Worker，状态不变 | 99.086 ms | 56.234 ms | 12,832,616 → 1,503,635 |
| 1 Worker，每次更新 128 记录 | 106.359 ms | 64.219 ms | 12,864,469 → 1,518,593 |
| 2 Worker，活跃 Worker 只有移动记录 | 3.230 ms | 3.212 ms | 388,004 → 388,004 |

单 Worker 的精确与冷缓存模式分别发送 77 和 78 次 HTTP 请求，冷记录和需完整读取的记录分别分批。双 Worker 对照两种模式均发送 3 次。此基准覆盖存储与解码开销。事务仍需访问每个候选键，工作量随归属本 Worker 的实体数增长。

## 验证

```sh
go test -race ./internal/authority ./internal/authoritykv ./internal/meshnode -run '^(TestWork|TestEtcdNativePersistenceAndPagination)' -count=1 -v
go vet ./internal/authority ./internal/authoritykv ./internal/meshnode
go test ./tests/distributed -run '^TestScopedWorldd' -count=1 -v
DWE_BENCH_ETCD=http://127.0.0.1:2379 GOMAXPROCS=4 go test ./internal/authority -run '^$' \
  -bench '^BenchmarkWorkerScope(Churn)?$/(owners=[12]|scoped-(exact|warm))$' -benchtime=5x -count=3
```

`tools/capacity.py --scoped-work-index` 将该配置应用到本次临时集群。比较全量和作用域模式时使用相同工作负载参数，并为每组使用独立输出目录。

Etcd 测试使用原生进程验证精确多 Key 读取顺序、缺失 Key 和空前缀快照的修订号。使用独立的临时 etcd 运行基准。Go 定向测试还验证 61 条 canonical records 中只读所请求 Worker 的 1 条记录、迁移 READY 路径、源重启恢复、旧库回填和丢失回填应答、拓扑并发换主、定时器保留、运动 provenance，以及失序投影撤下。

### 热行修订证明

固定或混合 Tick 已启用融合读取时，可在所有相关 Worker 安装支持该配置的版本后设置 `"revision_hinted_work_tick_read": true`。每个 Worker 按实例身份只保留最近一批获得肯定提交修订的运动行，大小受运动批上限约束。零修订、读回和结果未知无法产生可复用的行，相关旧证明会丢弃。

一次线性一致的融合事务读取当前工作标记、成员和拓扑。对于已有提交证明的精确键，事务同时比较修订并过滤已知修订。返回的空值配合实时键计数证明修订相等。变更后的键返回当前原值。缺键或较低修订进入同一事务的完整读取分支。只有当前工作范围所需的行能使用证明，预测覆盖不足时按现有工作读取重取。后端不支持、事务超限及冷启动沿用现有路径。

查看 `dwe_world_work_tick_revision_hint_total` 的尝试、候选行、验证行和回退计数。运行时容量报告使用正式窗口内的差量。 [原生协议试验](../benchmark/phase-9-storage-proof-results.md) · [八 Worker 对照](../benchmark/phase-9-revision-hinted-runtime-results.md)

## 事件 Watch 工作集

可显式启用 `event_work_marker_watch`。它依赖已有的 EventDriven 增量标记配置，默认关闭。Worker 从同一集群和固定修订的完整、有限分页建立初态。每轮线性读取当前成员和拓扑，取得修订 R。若 R 已有完整集合，直接使用现有证明。若 R 前进，则等待已创建 Watch 的显式进度确认覆盖 R，按修订应用到 R 为止的完整 PUT 和 DELETE。超过 R 的事件保留在有界缓冲区。Created 回包不参与进度证明。

游标在证实集合后推进。后续规范行读取及投影发布仍沿用版本、成员、拓扑与修改边界。Watch 断连、压缩、超时或耗尽预算时，当前轮使用现有的标记增量和全量回读路径。后续从完整的线性一致初态重建游标。发现真实集群标识变化时停止该 Worker 的工作集采样，避免沿用旧集群缓存。可通过 `dwe_world_work_tick_marker_watch_total` 核对尝试、证明、回退及实际观察到的删除。事件驱动 Worker 从存储重新读取完整清单并证实后增加 `snapshot_seeds`，与已读到的增量删除分别计数。

该选项依赖存储到 Worker 的双向流。回环直连测到了可重复的 HTTP/1.1 显式进度，代理和跨主机环境仍需验证。 [实测与复现](../benchmark/phase-9-event-marker-watch.md)

## 独立权威的运动标记增量与预读

使用持久固定独立权威的 Fixed Tick 或 Hybrid 世界，可以在 Mesh JSON 中启用下列开关。两项运动标记选项的默认值为 false。

```json
{
  "durable_sticky_ownership": true,
  "scoped_work_index": true,
  "revisioned_work_index": true,
  "fused_work_tick_read": true,
  "revision_hinted_work_tick_read": true,
  "sticky_motion_marker_delta": true,
  "sticky_motion_marker_prefetch": true
}
```

当热行超出融合预算，Worker 可使用一次一致事务读取标记总数与有界的新增或修改集合。当前集合包含在完整基线与增量键的并集中，实时总数证明是否相等。离开、超预算或缺少证明时完整重读。只有同一集群的全量页、增量和精确读取可以组合。观测到不同集群身份时停止该采样句柄，未消费的拓扑证明也失效。集群切换按离线恢复步骤执行。 [部署恢复](../../deployments/ha/README.md)

开启预读后，Worker 在同一标记增量事务中携带最多 64 个已知热行的规范键。标记证明通过后，仅重用仍在已证明工作集、匹配当前实体权威的有效行。缺失或不可用的候选按普通精确读取执行。成员和拓扑在后续精确事务中读取。持久提交比较当前规范记录、成员、拓扑及模式围栏。存储后端需要声明带集群身份的快照读取能力，缺少此能力时执行常规路径。

`dwe_world_work_tick_marker_delta_total` 记录标记证明与全量回读，`dwe_world_work_tick_marker_prefetch_total` 记录尝试、请求行和复用行，`dwe_world_work_tick_sample_items_total` 的 `canonical_requests` 记录证明之后的独立精确读取事务。监测时同时观察批量帧和输入尾延迟。 [ADR](../adr/0033-identified-sticky-canonical-prefetch.md) · [正式对照](../benchmark/phase-9-mmo-sticky-marker-prefetch.md)
