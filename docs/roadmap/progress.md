# 阶段进度

## Phase 0 · Research & Architecture

| 项目 | 结果 |
|---|---|
| Completed | 六个参考项目和 KBEngine-Nex 的固定版本研究、能力与许可矩阵、架构、协议、ADR、测试和性能计划，[评审通过](phase-0-review.md)。 |
| Code Changes | 建立仓库、研究与设计文档。 |
| Architecture Decisions | 稳定 Chunk 键和动态计算 Cell 各自演进，权威交接以 CAS 和提交时 fencing 为线性化基础。 |
| Test Results | GoWorld 的 Entity/Netutil 与 MMOKiT 的 internal/pkg 相关测试本地通过。其他参考执行状态见各研究记录。 |
| Benchmark Results | 参考基准源码与实测分别标注。 |
| Known Limitations | 参考生产运行和故障恢复保证均保留 UNVERIFIED。 |
| Risks | 存储与目录的原子 fencing、发行许可。 |
| Next Phase | 单节点内核，验证空间、实体、AOI、固定 Tick 与调度。 |

## Phase 1 · Single-node World Kernel

| 项目 | 结果 |
|---|---|
| Completed | 单节点可执行 World Kernel 和确定性演示。 |
| Code Changes | Foundation、Space/Cell、稳定 Chunk 数据、版本化实体、点网格、兴趣区域与差量、固定 Tick、有界事件队列、CI。 |
| Architecture Decisions | 有序写入边界与只读公开投影。地图 Chunk CAS 使用独立锁。可重复逻辑时间。圆/矩形精确过滤。 |
| Test Results | `make verify` 和 `make fuzz` 通过。Go 1.23.0 与 Go 1.27.1 测试通过。演示输出两次逐字节一致，AOI 与计划事件记录匹配。 |
| Benchmark Results | [本地微基准](../benchmark/results.md)和原始输出。 |
| Known Limitations | 单一 Space 内的一个 Cell，点空间索引，内存地图与调度，Tick 边界处理到期事件，本地拉取观察帧。 |
| Risks | 全量候选扫描及投影分配需要扩展性验证。墙钟落后、队列背压、版本延续需要后续阶段处理。 |
| Next Phase | 同一 Space 的固定多 Cell，区域路由、跨 Cell 查询、Real/Ghost 和观察连续性。 |

## Phase 2 · Local Multi-cell World

| 项目 | 结果 |
|---|---|
| Completed | 固定矩形拓扑、跨 Cell AOI、Real/Ghost、原子进程内实体移交及多 Cell 示例。 |
| Code Changes | 新增 partition 与 ghost。Space 保留单写入边界，按 Cell 维护索引和权威 Epoch。 |
| Architecture Decisions | 半开归属和闭区间查询。Chunk 与 Cell 权威分别维护。Real/Ghost 角色变化保留观察身份。 |
| Test Results | 常规集成、race、vet、布局参考模型 fuzz 和确定性演示通过。 |
| Benchmark Results | [Phase 2 本地微基准](../benchmark/phase-2-results.md)。 |
| Known Limitations | 各 Cell 仍由同一 Space 锁协调，布局不可变，边界 Ghost 按精确矩形范围管理。 |
| Risks | 路由与相交查询目前按 Cell 数扫描。热点 Ghost 投影存在序列化和分配成本。 |
| Next Phase | 多进程节点、路由目录、跨节点 AOI、共享远端区域缓存与断链重同步。 |

## Phase 3 · Distributed Mesh

| 项目 | 结果 |
|---|---|
| Completed | 一世界双 Worker，目录路由、直接实体 RPC、跨节点 AOI、远端 Ghost 差量与重同步、共享区域缓存。 |
| Code Changes | 新增 coordinatord、worldd mesh 模式、v1 协议、进程级验收和容器部署。 |
| Architecture Decisions | 路由目录及数据面分离。源 incarnation 隔离历史。ID 高水位使用持久文件。 |
| Test Results | 真实三进程跨区查询、命令、杀 Worker、重连、全量重启和 ID 不复用验证通过。普通测试、race、vet、复制 fuzz 与 Docker Compose 冷启动通过。 |
| Benchmark Results | [Phase 3 回环微基准](../benchmark/phase-3-results.md)。 |
| Known Limitations | 固定拓扑。每节点一个 Cell。快照和权威详情暂驻内存。区域查询按节点取样。 |
| Risks | JSON 及区域缓存增加内存开销。节点失效需重连或等待 TTL。未测试物理跨机延迟。 |
| Next Phase | 通过事务型权威和持久快照执行跨节点迁移、fencing、幂等与故障恢复。 |

## Phase 4 · Fenced Authority Handoff

| 项目 | 结果 |
|---|---|
| Completed | 跨节点权威迁移，实体快照、fence、定时器移交及幂等回执。 |
| Code Changes | 新增事务 KV、etcd 适配器、持久 authority store、v2 命令与计时器、持久部署。 |
| Architecture Decisions | 每次持久提交比较实体与成员修订。目标 Ready 持久化，CAS 切换 Epoch 并原子写状态和回执。 |
| Test Results | 常规测试、race、vet、真实 etcd 进程和容器部署通过。覆盖 Ready 响应丢失、重复命令、乱序、源/目标宕机、旧 fencing 拒绝和存储恢复。 |
| Benchmark Results | [Phase 4 状态机微基准](../benchmark/phase-4-results.md)。 |
| Known Limitations | 固定几何版本，持久调度扫描记录，区域缓存存在 TTL。多副本 HA 和压测按后续阶段验收。 |
| Risks | 每次状态变更增加存储 RTT。轮询成本与 Region Cache 的容量需要按实测优化。 |
| Next Phase | 拓扑版本、动态分区、拆分合并、节点 drain 和负载策略。 |

## Phase 5 · Dynamic Partition

| 项目 | 结果 |
|---|---|
| Completed | 本地/持久拓扑 CAS、矩形切分/合并/边界调整、Chunk 对齐策略、备用节点启用和换主。 |
| Code Changes | 新增版本化拓扑、负载策略、观测采样和管理 API。 |
| Architecture Decisions | 精确覆盖、受影响权威状态与变更回执原子切换，区域复制带拓扑版本。 |
| Test Results | 拆合 fuzz、竞争和上限测试通过。真实进程验证 split/drain/merge、视图无重叠遗漏、ChangeID 重放与实测负载自动拆分。 |
| Benchmark Results | [Phase 5 本地拆分微基准](../benchmark/phase-5-results.md)。 |
| Known Limitations | Durable 单次布局变更受事务容量约束，备用 Node/Cell 需预配置，负载统计为采样。 |
| Risks | 全空间一致扫描和变更竞争限制高频热区重配置。自动策略需要按实际拓扑、成本和故障域调参。 |
| Next Phase | MMO Profile、实时玩家/NPC、AOI、连接与模拟归属解耦。 |

## Phase 6 · MMO Profile

| 项目 | 结果 |
|---|---|
| Completed | MMO 固定 Tick 玩法示例、玩家/NPC、角色 AOI、跨区近战及独立会话网关。 |
| Code Changes | 共享 Profile Runtime、MMO Profile、gatewayd、公开观察双流、位置插值、容器配置及多进程验收。 |
| Architecture Decisions | Gateway 使用稳定 EntityID，可靠状态以 ACK 推进，可跳过旧位置帧。目标版本 CAS 校验伤害，NPC 速度 CAS 使用内部版本。 |
| Test Results | `make verify` 通过。本地演示两次逐字节一致。真实 Worker 换主和旧节点退出后沿用会话。Compose 构建后所有服务健康并完成 Join。 |
| Benchmark Results | 本阶段验收以行为验证为主，Profile 工作负载留在 Phase 9。 |
| Known Limitations | 同一 Gateway 进程持有会话及观察基线。示例战斗以单目标结算。帧大小或实体预算达到上限返回背压。 |
| Risks | 需要独立验证会话故障恢复、可靠流保留成本、客户端延迟和大规模跨区的 Tick 成本。 |
| Next Phase | SLG 路径时间驱动、摄像机兴趣、授权与 LOD、持久路线工作流。 |

## Phase 7 · SLG Profile

| 项目 | 结果 |
|---|---|
| Completed | 城池、资源点和部队，行军启动、改道、暂停、到达，摄像机 Chunk 兴趣、迷雾、可配置 LOD 与单目标战斗扩展。 |
| Code Changes | 新增时间轨迹、原子模拟计划、本地事件/混合模式、持久计划命令和 SLG 示例。 |
| Architecture Decisions | 路线与同组计时器一次提交。行军关键点负责权威坐标，观察点由绝对时间计算。迷雾检查在投影与聚合之前。 |
| Test Results | `make verify` 通过。本地共享内核测试和确定性示例通过。真实进程验证跨 Cell 关键点、改道清除旧事件、停机后一次性抵达和跨节点 AOI 去重。 |
| Benchmark Results | Phase 9 使用场景负载测量相机、聚合和到期事件。 |
| Known Limitations | 摄像机按全空间保守查询轨迹候选。所有权在已提交关键点变更。Profile 重启后可直接重放当前路线的最后操作，更早操作受底层回执防重。 |
| Risks | 活跃轨迹或定时器累积时扫描成本增加。响应时间取决于事件轮询、存储和可用的迁移目标。 |
| Next Phase | Chunk 数据持久化，应用日志重放、快照、quorum 故障隔离与恢复。 |

## Phase 8 · Persistence & HA

| 项目 | 结果 |
|---|---|
| Completed | 持久 Chunk、应用日志与回放、三成员 etcd、快照检查点、恢复就绪探针和灾难恢复 ID 号段保护。 |
| Code Changes | Chunk 网格/CAS、原子日志回执、worldctl、备份与恢复工具、HA 部署及真实故障测试。 |
| Architecture Decisions | 使用 KV 的原生 WAL 与校验快照。应用日志随权威事务提交。少数派停止提交。 |
| Test Results | 真实回环进程验证 Leader 退出、失去多数派、恢复多数派、离线快照迁入新成员、到期事件、日志回放和恢复 ID 预留。容器验证三成员与存活副本继续服务。 |
| Benchmark Results | [故障窗口与快照样本](../benchmark/phase-8-results.md)。 |
| Known Limitations | 应用日志按一致前缀扫描并排序。全量灾难恢复受快照切点约束，旧时间线需隔离。 |
| Risks | 目标环境的磁盘与网络故障域仍待实机演练。离线备份和恢复成本随数据量变化。 |
| Next Phase | 可观测性、可重复负载与容量测试、剖析和生产验收清单。 |

## Phase 9 · Optimization & Production Readiness

| 项目 | 结果 |
|---|---|
| Completed | 独立运维监听器、Prometheus 与 OTLP、可重复负载、基准、性能采集及故障注入。 |
| Code Changes | cmd/bot、容量脚本、Go 运行时指标、公开复制投影复用、迁移期间按原 ID 重新定位、MMO 最近可见集合上限。 |
| Architecture Decisions | 命令 ID 冲突与临时路由失效分别表达。发送预算独立于空间查询与授权。运维监听器与客户端监听器分离。 |
| Test Results | 单元、真实进程、竞态、vet、fuzz、Go 1.23 兼容、示例与故障注入验收。三成员 HA 与 MMO Gateway 的组合容器部署启动并完成 Join。真实 Collector 接收 Gateway span，Prometheus 参考解析器读入服务指标。 |
| Benchmark Results | [模式对比、回环 Worker、扩大规模和剖析结果](../benchmark/phase-9-results.md)。 |
| Known Limitations | 同一主机上的 Worker 不代表独立物理故障域。持久 MMO 跨区负载未达到配置频率。密集 MMO 和全域 SLG 观察成本限制当前容量。 |
| Risks | 需在目标拓扑验证峰值和持续发压、设备故障、跨机 TLS、故障窗口与应用端 SLA。 |
| Next Phase | [发布验收](release-review.md)记录生产部署的环境门槛与待验证事项。 |

## Phase 9 · 批量执行复测

| 项目 | 结果 |
|---|---|
| Completed | 共享 MMO 空间帧、SLG 摄像机批量快照，以及持久 Worker 同 Cell 移动批处理。 |
| Code Changes | 添加只读点索引、批量 Profile API、负载开关、原始样本和独立的帧构建计量。 |
| Architecture Decisions | 观察者分别执行授权与 LOD。移动批次比较实体、成员与拓扑修订，未知事务结果留待一致读取确认。 |
| Test Results | 空间查询与逐点参考比较，直接与批量观测比较，竞态、真实 etcd 事务修订和持久 Worker 集成。 |
| Benchmark Results | [热点、回环 Worker 和 etcd 基准](../benchmark/phase-9-batch-results.md)。 |
| Known Limitations | MMO 百万实体样本只完成一个限流的本地回合。跨区持久 MMO 仍落后于 20 Hz，远端世界快照仍受单帧上限限制。 |
| Risks | 同批观察和写入成本随实体及输出规模增长。物理节点、容错时效和持续容量需要目标环境证据。 |
| Next Phase | 缩小持久 Tick 读取范围，处理远端分段观察与备用接管。 |

## Phase 9 · 迁移不变量与二维 AOI

| 项目 | 结果 |
|---|---|
| Completed | 二维闭合多边形兴趣区域和随机化权威移交历史。 |
| Code Changes | 多边形复用现有 Region 及外接矩形查询。迁移 fuzz 进入常规测试目标。 |
| Architecture Decisions | 多边形以奇偶规则计算内部，包含边和顶点。跨节点沿用 AABB 候选协议，在 Runtime 按形状过滤。 |
| Test Results | 凹多边形、极端浮点边界、跨 Cell Enter 和网络候选过滤。随机序列核对冻结、Epoch、Fence 与日志结算。 |
| Benchmark Results | 本次改动补充正确性验收。 |
| Known Limitations | 仅本轮二维兴趣几何。真实网络和磁盘故障域仍需独立环境验证。 |
| Risks | 多边形过滤成本与边数及候选数相关。迁移模糊测试使用内存 KV，真实 etcd 验收由多进程套件承担。 |
| Next Phase | 有界远端快照、Scoped Tick 和备用接管。 |

## Phase 9 · 远端大视野与备用接管

| 项目 | 结果 |
|---|---|
| Completed | 大于单帧的 Mesh 观察、按 Worker 权威范围加载、租约过期后的同 Cell 自动接管。 |
| Code Changes | 在客户端和 Worker 复制协议中加入固定快照分页。索引随实体、迁移和拓扑事务更新。etcd 租约维持成员键，接管事务比较旧成员缺席与新成员修订。 |
| Architecture Decisions | 分页从各 Worker 已采集的公开投影构建，并校验拓扑及版本。持久索引与租约均通过显式配置启用。 |
| Test Results | 回环验证大于 8 MiB 的重新组帧、拓扑撤销、有界捕获与鉴权。真实 etcd 与 Worker 验证旧库升级、计时器恢复、投影撤下、Kill 后接管、恢复旧进程拒写和无多数派拒绝接管。 |
| Benchmark Results | [远端分页、同 Cell 接管和按所有权扫描的原始样本](../benchmark/results.md)。 |
| Known Limitations | 总快照预算、每节点所属冷实体和拓扑事务容量仍约束吞吐。备用路径依赖已启用租约的成员及同 Cell 备用实例。 |
| Risks | 升级执行索引回填前需要停旧版写者。默认 Compose 的故障域仍为单机，物理部署需要实证。 |
| Next Phase | 验证物理主机上的持续容量、网络分区与故障恢复。 |

## Phase 9 · 跨 Cell 移交与远端验收

| 项目 | 结果 |
|---|---|
| Completed | 源租约过期后的已 Ready 移交、实体间独立调度、并行发压、已部署环境的验收入口。 |
| Code Changes | 同阶段批量 KV 读取、写入确认修订、实体锁槽、同 Cell CAS 屏障、连接池复用、运维清单与跨 Cell 见证。 |
| Architecture Decisions | 保留全部迁移阶段与 Commit 线性化点。只有当前目标和可验证的原源租约缺席能走恢复。远端验收以运维提供的独立主机清单为证据。 |
| Test Results | 真实 etcd 中暂停目标并杀源、等待源租约过期后恢复目标，检查权威、计时器和一次回执。测试也验证某实体的 Ready 阻塞时无关命令可提交、远端验收的默认离线条件和回环拒绝条件。 |
| Benchmark Results | [权威往返、Worker 矩阵和负载结果](../benchmark/phase-9-handoff-results.md)。 |
| Known Limitations | 当前发压条件下，1,000 实体跨区场景的实际节拍低于 20 Hz。物理机器、TLS、真实跨机故障与 RPO/RTO 需要目标环境。 |
| Risks | 跨 Cell 热点集中时，权威事务、Tick 与业务输入继续争用 KV。已处于移交前期或源与目标同时失效的记录仍取决于拓扑和恢复协调。 |
| Next Phase | 使用授权的独立 Worker 和 etcd 故障域运行远端与持续容量验收。 |

## Phase 9 · 实测节拍与运动冲突

| 项目 | 结果 |
|---|---|
| Completed | 归因并修复目标 Forwarding 与同 Cell 运动 CAS 冲突。容量工具按正式负载窗口记录 Worker 节拍并可执行频率门槛。 |
| Code Changes | 精确批量权威与回执读取、已确认提交修订号、迁移依赖键预读、条件读取与有界冷记录缓存、持久 Tick 阶段和原因指标。 |
| Architecture Decisions | 保留实体、成员、拓扑、租约及回执 CAS。仅在权威存储确认缓存键存在且未更新时复用稳定载荷。 [运动与确认](../adr/0009-durable-motion-conflicts.md) · [冷记录缓存](../architecture/durable-worker-index.md) |
| Test Results | 旧实现复现确认抢占，新实现通过注入测试。覆盖丢应答、过期迁移提示、冷记录变动、缺失权威键以及节拍门槛通过与失败。 |
| Benchmark Results | [原生存储与 Worker 实际节拍](../benchmark/phase-9-motion-cadence.md)。 |
| Known Limitations | 热点跨区组仍低于成功 Tick 频率门槛。冷记录缓存改善响应字节数，逐键确认仍占用扫描时间。 |
| Risks | 同一边界的瞬时大批移交扩大持久事务与实体调度成本。回环数据不能作为物理节点容量证明。 |
| Next Phase | 对热点实体交接与客户端输入拥塞继续做负载定位，运行独立物理节点及生产故障域验收。 |

## Phase 9 · 修订证明与短时计划

| 项目 | 结果 |
|---|---|
| Completed | 持久冷记录从一致索引修订复用，远端工具带真实负载节拍门槛，过期未执行模拟计划按截止时间追赶。 |
| Code Changes | V2 离线 schema 重建、原子 owner 修订刷新、固定修订分页、慢任务并行度配置、跳过未到期任务的重复点读、Ready 快路径、统一远端和回环节拍测量。 |
| Architecture Decisions | 缓存以成对的权威行和索引修订建立证明，已过时的计划不改写原截止时间。普通命令和模拟计划提交保留原有权威 CAS 与幂等回执。 [索引 ADR](../adr/0010-revisioned-work-index.md) · [计划协议](../protocols/simulation-plan.md) |
| Test Results | 真实 Worker 验证 V1 停机升级和冷态投影修改。进程内和持久模式确认已到期计划按序处理、时间不回退且幂等。远端入口的通过和门槛失败两种路径保留交接和节拍数据。 |
| Benchmark Results | [原生存储、MMO 持续热点和 SLG 故障复测](../benchmark/phase-9-revisioned-work-results.md)。 |
| Known Limitations | 目前的 1,000 实体集中跨区 MMO 持续场景仍低于 18 Hz 门槛。物理故障域、目标容量与生产 RPO/RTO 待授权环境实测。 |
| Risks | V2 依赖所有写者协同刷新标记，要求离线切换。高并行度在共享存储竞争中可能增加慢任务和交接延迟。 |
| Next Phase | 降低共享边界的大批实体移交成本，继续以实际 Tick 和交接验收。 |

## Phase 9 · 同路运动批量移交

| 项目 | 结果 |
|---|---|
| Completed | 在显式开关下，持久 Worker 将同路纯运动按权威阶段合批。目标激活和旧版 Ready 回退可运行。 |
| Code Changes | 精确批读取、有界事务、批 Ready 和 Activate、原 MigrationID 恢复及批处理指标。同 Cell 运动复用已解析的权威记录。 |
| Architecture Decisions | 每个实体持有独立状态版本、Epoch、Fence 和迁移 ID。批事务只共享成员和拓扑修订前提。 [ADR 0011](../adr/0011-batched-motion-handoff.md) |
| Test Results | 权威层覆盖原子性、版本、过期成员、未知确认和重放。真实进程验证 Ready 丢 ACK 和旧目标回退，核对计时器和旧入口查询。`make verify`、`make demo` 及工具测试通过。 |
| Benchmark Results | 原生 etcd 交接、固定迁移次数的 Worker Tick、同 Cell 提交、四 Worker 短负载和双 Worker 持续负载均有原始数据。 [报告](../benchmark/phase-9-cross-handoff-results.md) |
| Known Limitations | 1,000 实体集中跨区样本仍低于所有 Worker 18 Hz 的门槛，合批默认关闭。独立物理节点、目标容量和生产 RPO/RTO 待实测。 |
| Risks | 批量激活同步占用源 Tick，目标写屏障可能增加尾延迟。热点流量在实测 Worker 间分布不均。 |
| Next Phase | 基于固定移交次数基准测量激活排队，将目标投影可见性与耐久 Forwarding 耗时分别纳入验收。 |

## Phase 9 · 目标只读激活

| 项目 | 结果 |
|---|---|
| Completed | 纯运动批量移交在持久 Ready 后可直接提交。目标激活在运动采样期间完成权威读取和投影发布。 |
| Code Changes | 整批确认用一次线性一致读取验证目标实例、拓扑、Epoch、Fence 和迁移 ID。源记录 Prepare、Freeze/Transfer、Ready、Commit、Activate 各子阶段耗时和错误。 |
| Architecture Decisions | 批量路径以 Committed 表示权威生效。HTTP 激活作为一次投影通知。旧逐实体协议和显式转发阶段仍可使用原有事务。 |
| Test Results | 覆盖跨进程丢 Ready 确认、旧目标回退、丢激活通知、混合 Ready 拒绝提交、持运动锁期间投影发布、旧 Fence 拒写及提交后目标正常更新。 `make verify`、`make demo` 和 Go 1.23 短测试通过。 |
| Benchmark Results | 固定移交次数的 Tick 中位耗时由 73.139 ms 变为 47.151 ms。短样本和持续样本仍有低于门槛的 Worker。 [复测和阶段数据](../benchmark/phase-9-readonly-activation-results.md) |
| Known Limitations | 合批默认关闭。目标容量、多物理宿主和生产 RPO/RTO 待验收。 |
| Risks | 同一区域的运动与客户端输入仍共享持久存储成本。批准备和阶段推进占据大部分失败样本的移交时间。 |
| Next Phase | 合并权威端处理重复运动输入所需的读取，验证准备阶段能否在一次一致读取内创建带围栏的移交意图。 |

## Phase 9 · 带回执的速度输入

| 项目 | 结果 |
|---|---|
| Completed | 权威 Worker 一次读取带回执速度命令所需记录，再用统一提交逻辑写入。 |
| Code Changes | 共用命令回执解析与权威提交。速度更新复用实体运动版本逻辑和运动写屏障。 |
| Architecture Decisions | 校验当前实体、成员、拓扑与回执。迁移或删除后的重复输入仍按原回执处理。相同速度写入回执时保留状态版本。 |
| Test Results | 定向竞态覆盖原地重放、迁移和删除后的重放、成员或拓扑 CAS 竞争、运动锁、冷记录标记及提交结果未知。真实 HTTP 入口验证操作 ID 去重。`make verify` 和 `make demo` 通过。 |
| Benchmark Results | 输入所需 etcd 请求从 5 次降至 4 次。本地输入的耗时中位数上升，跨节点入口的中位数下降。 [压测和原始记录](../benchmark/phase-9-velocity-input-results.md) |
| Known Limitations | 短样本和持续样本仍有低于 18 Hz 的 Worker。 |
| Risks | 热点位置变化影响实际跨区次数。单输入微基准仅覆盖固定入口和一次操作的服务路径。 |
| Next Phase | 验证合并跨区准备读取后，热点移交和持续 Worker 节拍的变化。 |

## Phase 9 · 一次读取准备运动移交

| 项目 | 结果 |
|---|---|
| Completed | 纯运动批候选在一次持久读取中重新分类，采用一次比较事务准备。 |
| Code Changes | 复用通用准备规则、独立 MigrationID、来源和目标成员围栏、布局修订与工作索引。 |
| Architecture Decisions | 路由提示只用于选择读取键，参与者按同一线性一致快照筛选。未知提交按原 MigrationID 对账。 |
| Test Results | 定向竞态覆盖变速、计时器、布局及成员竞争。原生 etcd 注入准备确认丢失仍可对账。 |
| Benchmark Results | 固定移交流量每 Tick 的 etcd 请求从 17 次降至 14 次，持续 Worker 节拍仍未达标。 [压测及原始数据](../benchmark/phase-9-fused-preparation-results.md) |
| Known Limitations | 当时版本的同 Cell 备用接管受单事务预算约束，双 Cell 负载的 22 个普通实体接管已复现超限。 [基线证据](../benchmark/phase-8-failover-ceiling.txt) |
| Risks | 批量模式保持显式开启，当前压测中跨区次数受实际模拟节拍影响。拓扑控制面的单事务上限限制其适用规模。 |
| Next Phase | 实现并验证可中断、可恢复的持久分批 standby 接管，在独立物理节点验收及大规模动态拓扑之前覆盖超过现有限额的同 Cell 接管。 [接管决策](../adr/0012-staged-standby-failover.md) |

## Phase 8/9 · 可中断的同 Cell 分批接管

| 项目 | 结果 |
|---|---|
| Completed | 原生 etcd 和独立 Worker 完成 128 实体的同 Cell 接管。备用节点崩溃后以同一 NodeID 重新启动，原计划继续。 |
| Code Changes | 持久接管游标、源注册围栏、分页权威重写、目标换代、拓扑发布回执和活动归属读校验。 |
| Architecture Decisions | 权威生效以布局发布 CAS 为准。几何版本与路由版本解耦，作用域工作索引先扫预备目标再扫旧主。 [ADR 0012](../adr/0012-staged-standby-failover.md) |
| Test Results | 原生故障注入覆盖旧主重入、竞争拓扑、中途和发布前重启、最终事务丢回执。定向测试覆盖异区迁移、计时器只结算一次及临时权威隔离。 |
| Benchmark Results | 回环样本中旧主停止至布局发布 3.172–3.175 秒。候选停止至续跑发布 1.201–1.209 秒。 [故障样本与原始输出](../benchmark/phase-8-staged-failover-results.md) |
| Known Limitations | 单计划按 World/Space 串行。该版本的恢复要求同一候选 NodeID。常规 Split/Merge 仍受单事务预算影响。 |
| Risks | 单行字节预算、跨机故障域、故障期间客户端可见暂停。热点容量护栏仍未通过。 |
| Next Phase | 验证合法多候选之间的接管恢复，扩展大规模几何拓扑，继续热点负载验收。 |

## Phase 8/9 · 同 Cell 其他备用节点接续

| 项目 | 结果 |
|---|---|
| Completed | 被指定的候选失联后，同 Cell 的另一个候选接续原计划。可单独提交超出引擎批次预算、且在后端实际限制内的实体。 |
| Code Changes | 持久化历任候选和扫描进度。原生单实体事务继续共写权威、索引和游标。 |
| Architecture Decisions | 继续使用同一 ChangeID。改派事务检查旧候选节点键缺失，原候选重入与接续由 CAS 仲裁。 |
| Test Results | 真实 Worker 进程和原生 etcd 覆盖前候选暂停、租约过期、另一候选接续、前候选重入、计时器与回执保持。定向测试覆盖旧候选注册抢先、三种索引模式、单条超额记录及未知结果重试。 最终版本通过 `make verify`、`make demo`、Go 1.23 全包短测试、Python 工具测试和 `FuzzHandoffHistory`。 |
| Benchmark Results | 保存真实进程时间与原生 etcd 单记录大小观测。 [接管原始证据](../benchmark/phase-8-staged-failover-results.md#不同-nodeid-接续) 最新两 Worker 持续 MMO 样本为 19.681 / 16.853 Hz，门槛未通过。 [持续负载复测](../benchmark/phase-9-staged-failover-mmo-gate.md) |
| Known Limitations | 后端拒绝单条写入时保持待决。单计划按 World/Space 串行，常规 Split/Merge 仍使用单事务。 |
| Risks | 热点节拍、跨物理故障域和生产 RPO/RTO 仍待验收。 |
| Next Phase | 扩展大规模几何拓扑的事务边界，恢复持续热点压测。 [ADR 0013](../adr/0013-bounded-geometry-changes.md) |

## Phase 5/8 · 持久分批几何拓扑

| 项目 | 结果 |
|---|---|
| Completed | 超出原事务预算的 Split、Merge 和完整矩形布局更新可按持久计划分批执行。 |
| Code Changes | 拓扑键保存准入与冻结元数据，独立计划键保存游标，管理接口可查询、取消及改派，Worker 后台续跑。 |
| Architecture Decisions | 排空在途交接后冻结受影响范围。预检完成后按受影响工作索引分批，最终 CAS 发布。普通静态 Tick 按工作快照修订校验拓扑，运动 Tick 复用权威读取。 [ADR 0013](../adr/0013-bounded-geometry-changes.md) |
| Test Results | 原生 etcd 与独立 Worker 覆盖超限拆分合并、旧实例围栏、管理断开、丢回执、目标在最终发布前换代或改派，及健康 Cell 的写入和 AOI。定向竞态覆盖写后回读、不可排空交接、预检撤销和容量探测。 `make verify`、`make demo`、Go 1.23 短测、Python 工具测试、分片与迁移模糊测试均通过。 |
| Benchmark Results | 记录故障用例、实际事件成本驱动的超限 Split 和原生单实体容量探测。持续 MMO 复测 19.144 / 15.689 Hz。 [结果与原始输出](../benchmark/phase-5-bounded-topology-results.md) · [容量门槛](../benchmark/phase-9-bounded-geometry-mmo-gate.md) |
| Known Limitations | 受影响 Cell 在准备阶段暂时不可用。首批写入后采用前向恢复，可等待原 NodeID 或改派至合格备用。 |
| Risks | Drain 的全局交接暂停、跨机故障域、单条记录与终态布局载荷上限、热点 Tick 预算。 |
| Next Phase | 复测集中跨区 MMO 的持续 Worker 节拍，并验证跨物理故障域的运营恢复。 |

## Phase 9 · 运动事务合并与限额

| 项目 | 结果 |
|---|---|
| Completed | 固定 Tick 运动批次可用一个准备事务保存目标快照并冻结源写入。同 Cell 批次可在比较、写入和载荷预算内提交更多实体。 |
| Code Changes | 保留独立 Ready 与换主 CAS。为 etcd 明确的事务容量拒绝增加分类，允许 Worker 拆分重试。 |
| Architecture Decisions | 准备完成即持久化 `Transferring`。成员、拓扑、实体修订与迁移 ID 共同围栏。一般拒绝、单行容量拒绝和未知结果原样返回。 [ADR 0011](../adr/0011-batched-motion-handoff.md) |
| Test Results | 真实 etcd 与 Worker 覆盖源在 Ready 前失联、目标在 Commit 后激活前失联、准备及 Ready 回执丢失、旧目标接口回退和激活通知丢失。全量普通测试、竞态、vet、示例、Go 1.23 短测、工具测试和迁移模糊测试通过。 |
| Benchmark Results | 固定交接基准每 Tick 使用 11 次原生 etcd HTTP 请求，基线为 15 次。两轮持续复测分别为 17.263 / 18.429 Hz 与 13.647 / 14.130 Hz。 [微基准与持续负载](../benchmark/phase-9-atomic-motion-results.md) |
| Known Limitations | 两轮持续复测均未达到每个 Worker 18 Hz。待处理邮箱重放和迁移级分布式追踪仍待实现。 |
| Risks | 共享存储的采样与运动提交在集中跨区负载下仍会争用。物理故障域、客户端可见暂停和 RPO/RTO 待部署验收。 |
| Next Phase | 独立验证单实体纯运动使用原子移交和 V2 工作索引末批复用拓扑读取，再复测热点节拍与远端验收。 |

## Phase 9 · 单实体移交与 V2 读取复用

| 项目 | 结果 |
|---|---|
| Completed | 显式运动合批可处理单个合资格实体。V2 工作索引最后一批实体读取可携带成员和拓扑。 |
| Code Changes | 纯运动候选重查后仍可提交单条。V2 末批提取精确键作为运动 CAS 和当前布局判断的输入。 |
| Architecture Decisions | 权威切换仍检查持久 Ready。V2 保留首次索引修订和最终拓扑修改修订比较。无剩余精确读取或后端限额触发时，在原分批读取结束后取当前拓扑。 |
| Test Results | 全量普通测试、竞态、vet、示例、Go 1.23 短测、工具测试和迁移模糊测试通过。覆盖单条运动与旧版目标协议、回执丢失、V2 容量回退、成员替换和拓扑竞态。原生竞态确认源在 Ready 后失联时，在线目标接续原迁移且业务只结算一次。 |
| Benchmark Results | 固定单实体移交每轮 25→11 次 KV HTTP，固定 V2 采样每 Tick 7→6 次。两次持续复测仍各有一个 Worker 低于 18 Hz。 [实测报告](../benchmark/phase-9-singleton-and-work-sample-results.md) |
| Known Limitations | 固定工作集的节省尚未转化为稳定的持续节拍。物理多机及生产恢复时间仍待验收。 |
| Risks | 跨区次数随实际 Tick 和输入轮次变化。同一设置的短样本不足以分离两个优化各自的容量效应。 |
| Next Phase | 减少本地速度输入的重复权威读取，复测持续容量与独立故障域。 |

## Phase 6/8/9 · 权威输入入口和故障验收

| 项目 | 结果 |
|---|---|
| Completed | 本地速度输入合并解析与提交。Profile Runtime 以配置内的权威端点作为速度输入首选。持久移交终态可按原 ID 查询。Gateway 可选空闲会话回收。 |
| Code Changes | 保留速度输入回执、过期重路由与拓扑围栏。Commit 和 Abort 将终态写入原 MigrationID 标记。`worldctl inspect-migration` 支持新、旧标记。 |
| Architecture Decisions | 路由提示只取配置内有限端点。历史结果用于核对提交状态，不能授权写入。空闲 Token 过期后停止接入，清理成功或确认实体已不存在才释放容量。 |
| Test Results | 全量普通测试、竞态、vet、示例、Go 1.23 短测、工具与迁移模糊测试通过。真实多数派故障、历史 CLI、跨区会话回收均有定向竞态验收。 |
| Benchmark Results | 双入口固定输入的 KV 请求由 4 次降为 3 次，Worker 请求由 3 次降为 2 次。历史结果随原事务写入，请求次数相同。整体验证版 120 秒回环 MMO 达到 19.901 / 18.574 Hz。60 秒 SLG 的两个 Worker 均达到 19.923 Hz。 [压测与故障记录](../benchmark/phase-9-authority-routing-and-history-results.md) |
| Known Limitations | Gateway 重启后续接、历史记录自动保留策略及旧标记缺失结果仍有限制。 |
| Risks | 热区实际工作量随输入与跨区轮次变化。独立故障域、客户端暂停和生产 RPO/RTO 仍需实测。 |
| Next Phase | 复测同 Cell 运动事务密度，验证大规模回执的有界重放，再执行独立多机验收。 |

## Phase 8/9 · 有界回执、到期恢复与扩大工作集

| 项目 | 结果 |
|---|---|
| Completed | 限制 etcd 回执回放内存和归并输入数。提高同 Cell 运动事务密度。用真实 Worker 注入 SLG 同期到期和权威重启。 |
| Code Changes | 回放读取固定修订并按提交顺序归并。重试保留消费游标。运动批按比较数、写入数和字节设预算。CLI、回执键格式和消费游标保持兼容。 |
| Architecture Decisions | 分页与归并沿用原回执。持久写路径保持同一提交边界。明确的原生事务限额拒绝可以拆批，结果未知由原恢复路径处理。 [ADR 0007](../adr/0007-durable-checkpoint-and-journal.md#2026-11-27--按固定快照修订分页回放) |
| Test Results | 全量测试、竞态、vet、示例、Go 1.23 短测、工具与迁移模糊测试通过。定向竞态覆盖固定快照、压缩、缺失续页和事务限额拆批。SLG 两次确认 64 条逾期任务各只结算一次。Linux Compose 导出 66 条回执，一个 etcd 成员停止后续读 3 条。 |
| Benchmark Results | 同 Cell 受控基准每 Tick KV 请求由 6 次降为 5 次。5,000 实体的 SLG 两、四 Worker 样本通过 18 Hz 门槛。集中跨区 MMO 两、四 Worker 均有热点低于门槛。 [执行记录](../benchmark/phase-9-motion-journal-scale-results.md) |
| Known Limitations | 回执按键扫描整个前缀，存储端可能为计数重复遍历。大卷回放还依赖临时空间。SLG 实测为本机进程重启，不提供生产恢复时限。 |
| Risks | 单条热点边的运动与交接负载无法靠增加冷区 Worker 分散。独立物理故障域、完整规模与生产 RPO/RTO 仍待验证。 |
| Next Phase | 分离运动锁耗时与读取耗时，验证跨多条边界的同负载。继续补齐生产部署验收。 |

## Phase 8/9 · 受信键控创建和多边界负载

| 项目 | 结果 |
|---|---|
| Completed | 受信 Worker 的键控创建与回执查询。MMO 新增多边界发压分布。V2 工作索引增加紧凑分页上限，加入运动锁等待诊断。 |
| Code Changes | 创建回执、ID 高水位、实体与工作索引同修订提交。Profile Runtime 在 Worker 回包丢失时跨入口找回原 ID。新增 Tick 和命令两条锁等待计量。 |
| Architecture Decisions | 内部创建作用域取自 Worker 配置，完整负载摘要由 Store 计算。客户端凭据与受信凭据分域。V2 续页缩小范围时保持首个读取修订和键游标。 [创建协议](../protocols/entity-rpc.md#已实现的受信节点键控创建) |
| Test Results | 全量测试、竞态、vet、示例、Go 1.23、工具和迁移模糊测试通过。定向竞态验证键冲突、并发创建、回包丢失、换主与旧 Worker 重启。四 Worker 定向冒烟验证多边界和实际诊断抓取。 |
| Benchmark Results | 4,224 条 V2 工作索引范围请求由 5 次降为 3 次。5,000 实体的多边界 MMO 在四、八 Worker 下均未过节拍门槛。 [原始记录](../benchmark/phase-9-multi-edge-and-keyed-spawn-results.md) |
| Known Limitations | 键控创建已用于受信 Runtime。Gateway Join 的领取、过期回收和会话恢复还需要各自的持久生命周期。 |
| Risks | 单机上的多个 Worker 共用存储和主机资源。未达门槛的阶段瓶颈需使用更完整的时间窗采样定位。 |
| Next Phase | 完成 Gateway 未领取实体的持久回收。复测正式负载窗内的运动锁、采样和移交。继续独立物理故障域验证。 |

## Phase 6/8/9 · 未领取 Join 恢复及正式窗阶段计量

| 项目 | 结果 |
|---|---|
| Completed | Gateway 支持可重放的持久预留、显式领取及未领取自动回收。负载工具同步采集四个持久 Tick 阶段。 |
| Code Changes | 原子写入实体、保留到期定时器、回执和 ID 高水位。领取绑定接入进程并撤销原定时器。新客户端路由可选。 |
| Architecture Decisions | 当前权威用实体、成员、路由与回执修订仲裁领取与到期。客户端持恢复键，服务端只保留派生键及摘要。 [ADR 0014](../adr/0014-durable-pending-join.md) |
| Test Results | 全量测试、竞态、vet、示例、Go 1.23、Python 工具及迁移模糊测试通过。原生 Worker 和 Gateway 验证回包丢失、停机、迁移、旧围栏及重复领取，未领取实体在没有 Gateway 的情况下到期删除。 |
| Benchmark Results | 正式窗口中四、八 Worker 最慢逐实体任务均值为 50.434 和 46.682 ms。5,000 实体的两组多边界 MMO 均未过节拍门槛。 [实测](../benchmark/phase-9-pending-join-and-stage-window-results.md) |
| Known Limitations | 已领取会话的 Gateway 跨进程恢复与生产独立故障域仍需验证。 |
| Risks | 同机多 Worker 共用后端。批移交阶段和权威锁等候需在同一窗口继续归因。 |
| Next Phase | 比较准备阶段的实体条带锁与事务耗时，继续本机性能及故障验收。 |

## Phase 9 · 批量移交 Prepare 分段与回环补测

| 项目 | 结果 |
|---|---|
| Completed | 观测批量移交各阶段。补齐 5,000 实体的单 Worker 对照和八 Worker SLG 回环。 |
| Code Changes | 增加批量移交 Prepare 的锁等待、锁内存储直方图。容量工具在正式窗口对全部移交阶段取计数差。 |
| Architecture Decisions | 源节点释放分段锁后计量。按实际阶段记录事件，覆盖率及 Tick 测试门槛沿用已有算法。 |
| Test Results | 定向竞态与工具兼容测试通过。Worker 和 bot 计数分别用 Python 与 JavaScript 核对。 |
| Benchmark Results | 四、八 Worker 的热点 Prepare 锁内存储均值 14.258、15.567 ms。单 Worker MMO 和一、八 Worker SLG 通过节拍门槛。四、八 Worker MMO 的多边界样本均有节点低于 18 Hz。 [执行记录](../benchmark/phase-9-handoff-prepare-window-results.md) |
| Known Limitations | 各阶段的指标分母随尝试次数变化。负载驱动未完成全部计划回合，Worker 节拍与负载驱动进度分别报告。 |
| Risks | 当前结果共享一台主机和单成员存储。生产故障域与容量尚待验证。 |
| Next Phase | 减少跨 Cell Prepare 重复读取权威负载，继续事务围栏及跨区性能验证。 |

## Phase 9 · 回环 Worker CPU 剖析

| 项目 | 结果 |
|---|---|
| Completed | 容量工具可针对选定的本机 Worker 采集 CPU profile，并核对正式负载窗口。 |
| Code Changes | Bot 可在完成建图后发出与报告一致的时间标记。仅选中进程开启回环 pprof。工具保存可用的 profile 或拒绝原因。 |
| Architecture Decisions | 使用 HTTP 请求起止包围采集区间。以 bot 报告的实际负载起止验证产物。 |
| Test Results | Go 定向竞态、20 个 Python 测试及两次真实回环通过。第二次刻意缩短负载并验证越窗拒绝。 |
| Benchmark Results | 真实 12 秒样本成功解码 5 秒 CPU profile。窗口用 Python 与 JavaScript 独立复核。 [执行记录](../benchmark/phase-9-loopback-worker-cpu-results.md) |
| Known Limitations | 采集期间增加诊断开销。容量和故障测试需使用独立运行。 |
| Risks | 同机进程共享资源。CPU 采样无法量化外部存储的等待时间。 |
| Next Phase | 从 MMO 活跃节点核对 CPU、持久移交阶段及 Worker 节拍。 |

## Phase 9 · 跨 Cell Prepare 读取实验

| 项目 | 结果 |
|---|---|
| Completed | 对照 Tick 快照和按修订过滤的精确读。候选保存在本机实验分支。 |
| Code Changes | 交付基准和候选记录。主分支继续使用已发布的 Prepare。 |
| Architecture Decisions | 候选沿用同一权威提交围栏及未知结果的原迁移 ID 对账。 |
| Test Results | 快照候选通过全量测试。混合读取通过定向竞态及真实 etcd 压缩回归。 |
| Benchmark Results | 混合读取降低受控读响应大小。两种候选的四、八 Worker MMO 均未通过 18 Hz 门槛。 [测量记录](../benchmark/phase-9-prepare-read-experiment.md) |
| Known Limitations | 两个真实场景均是单机且每组合运行一次。采样窗口内交接次数和客户端回合进度存在差异。 |
| Risks | 小负载记录的读取过滤耗时可能高于完整读取。仅压缩读响应无法消除连续存储往返。 |
| Next Phase | 测量热点 Worker CPU 和移交阶段，评估在权威 CAS 内直接证明目标 Ready。 |

## Phase 9 · 跨区 Commit 的 Ready 值比较

| 项目 | 结果 |
|---|---|
| Completed | 纯运动移交可将目标持久 Ready 的验证合入源 Commit。 |
| Code Changes | 原生 KV 事务可组合精确值和修订比较。源保留有界 Prepare 证明与原迁移 ID。 |
| Architecture Decisions | 比较规范 Ready、源及目标成员、拓扑和原迁移标记。64 KiB 比较预算过限走原路径。未知应答从目录对账。 [ADR 0011](../adr/0011-batched-motion-handoff.md#2026-11-27--直接比较持久-ready) |
| Test Results | 两轮真实三成员故障及节点间回包故障通过。最终预算候选通过全库竞态、vet、示例、Go 1.23 短测、工具、迁移模糊测试及原生事务次数回归。发布提交可交叉构建 Linux arm64 和 amd64 的服务与运维命令。 |
| Benchmark Results | 三组紧凑原生夹具从两次事务降到一次。发布版本四、八 Worker MMO 的最低节拍为 15.133 和 16.032 Hz，仍低于 18 Hz。 [记录](../benchmark/phase-9-ready-value-cas-results.md) |
| Known Limitations | 值比较增大事务请求。整链路报告基于单机独立进程单次采样。 |
| Risks | 物理故障域、多成员高密度负载和生产 RPO/RTO 仍待验收。 |
| Next Phase | 在独立故障域验证多成员持续负载和客户端暂停时间。 |

## Phase 9 · 持久投影与运动批次对照

| 项目 | 结果 |
|---|---|
| Completed | 对照增量公开投影、同 Cell 原生事务容量与目标 Ready 单事务。 |
| Code Changes | 候选分别保存在本机研究分支。主分支交付样本、计算依据与复现命令。 |
| Architecture Decisions | 保存公开投影的原子发布与工作索引水位。运动事务沿用成员、拓扑与原记录修订围栏。目标 Ready 实验验证完整值及修订后才允许切换。 |
| Test Results | 原生 etcd 的正常和低容量路径确认单次位置推进。目标 Ready 实验通过旧成员、拓扑冻结、未知结果和重定向的定向竞态测试。 |
| Benchmark Results | 原生 85/86 运动记录少一次存储请求。四 Worker 的当轮基线、仅运动和仅投影分别为 14.809、14.277 和 12.621 Hz。合并候选四、八 Worker 分别为 9.376 和 12.211 Hz。 [运动与投影](../benchmark/phase-9-sparse-publication-experiment.md) · [目标 Ready](../benchmark/phase-9-sealed-ready-experiment.md) |
| Known Limitations | 每个整机组合为独立单次采样，实际回合和移交频率不同。目标 Ready 计时仅覆盖目标存储。 |
| Risks | 增量发布仍复制本地视图的引用数组。较低后端事务限额增加拆批。目标 Ready 增加跨 Peer 载荷。 |
| Next Phase | 比较实体锁等待和通知调度，验证移交连续性、Tick 节拍与请求成本。 |

## Phase 9 · 实体锁槽与移交通知

| 项目 | 结果 |
|---|---|
| Completed | 交付更大的固定权威写锁表，验证无关实体的速度命令与交接准备可独立推进。 |
| Code Changes | 扩大锁槽，增加原映射冲突的定向回归。并行激活和目标 Ready 保留在研究分支。 |
| Architecture Decisions | 保留升序持锁、运动屏障、读写版本与持久化 fencing。源继续在 Commit 后尝试目标激活，随后撤下旧投影。 [ADR 0009](../adr/0009-durable-motion-conflicts.md) |
| Test Results | Mesh Worker 全包竞态、批迁移丢回执、旧端点、激活丢失、无关命令继续执行，以及真实 Gateway 会话跨区迁移均通过。 |
| Benchmark Results | 四 Worker 基线、锁槽、并行激活与目标 Ready 的最慢 Worker 为 14.809、15.184、12.962 和 10.186 Hz。 [窗口与原生基准](../benchmark/phase-9-stripes-activation-ready-results.md) |
| Known Limitations | 全链路每组一次。本轮最高最慢 Worker 仍低于 18 Hz 工程门槛。 |
| Risks | 目标 Ready 缩短单批耗时，同时增加节点消息。并行激活增加同一 Worker 的瞬时请求并发。 |
| Next Phase | 核对目标环境的多故障域恢复与持续压力。 |

## Phase 9 · 本机持久世界 TLS

| 项目 | 结果 |
|---|---|
| Completed | 原生 etcd 的双向 TLS、双 Worker HTTPS、跨 Cell 迁移与查询。 |
| Code Changes | 新增真实进程验收及 HA 复现命令。 |
| Architecture Decisions | 私有 CA 按测试创建，Worker 测试二进制通过 overlay 使用进程专用信任。 |
| Test Results | 集成候选的 TLS 竞态用例连续两次通过，覆盖拒绝无证书、新目标 CA 失效、旧权威拒写及原命令一次结算。相关包 vet 与 Go 1.23 短测通过。 [产物](../benchmark/phase-9-local-tls-results.md) |
| Benchmark Results | 本次为正确性验收。 |
| Known Limitations | 单主机单 etcd 成员。 |
| Risks | 生产证书、独立成员链路、网关 TLS、物理故障域与客户端可感知暂停需在部署环境观测。 |
| Next Phase | 目标环境中的多成员复制和故障恢复验收。 |

## Phase 9 · SLG 实体规模

| 项目 | 结果 |
|---|---|
| Completed | 10,000 实体、256 个行军部队、256 个摄像机在八个本机 Worker 上运行。 |
| Code Changes | 归档复现参数、Worker 窗口及完整业务报告。 |
| Architecture Decisions | 使用同一共享内核的 SLG 事件模拟、稳定 Chunk、持久工作索引与批量 AOI。 |
| Test Results | 实体创建及业务请求零错误。行军抵达随负载报告核对。 |
| Benchmark Results | 八 Worker 满足 18 Hz 工程门槛，实际成功 Tick 约 20.000 Hz。 [实测报告](../benchmark/phase-9-slg-10000-loopback-results.md) |
| Known Limitations | 一次本机八 Worker、单成员 etcd 样本。 |
| Risks | 相机快照载荷随可见实体及刷新频率上升。 |
| Next Phase | 增加观察和行军密度，在独立物理节点上对照重复样本。 |

## Phase 9 · 本机三成员存储容量

| 项目 | 结果 |
|---|---|
| Completed | 以三名原生 etcd 投票成员运行独立本机 Worker 的持续场景。 |
| Code Changes | 容量工具支持单成员及三成员，保存客户端和 Peer 端点布局。 |
| Architecture Decisions | 每成员独立数据目录。Worker 接收所有端点，沿用线性一致读和权威写入围栏。 |
| Test Results | 单成员及三成员烟测、原生多数派恢复的三轮竞态测试、Python 工具测试通过。 |
| Benchmark Results | 三成员的 10,000 实体 SLG 通过 18 Hz 门槛，5,000 实体多边界 MMO 最慢 Worker 为 3.278 Hz。 [容量与恢复](../benchmark/phase-9-quorum-capacity-results.md) |
| Known Limitations | 容量各为单次本机采样。成员共享主机资源，应用实际回合数不同。 |
| Risks | MMO 热点的读写放大与存储往返已成为三成员下的主要负担。 |
| Next Phase | 隔离端点轮转影响，继续减少权威输入和移交关键路径开销。 |

## Phase 9 · MMO 权威输入与 SLG 相机候选

| 项目 | 结果 |
|---|---|
| Completed | 在同一权威读写中检查 MMO 输入条件。SLG 已知摄像机减少静态候选并保留跨 Cell 插值。 |
| Code Changes | MMO 增加受信任的条件速度端点。SLG 增加有界候选查询及分页，批量工具使用已知相机请求。 |
| Architecture Decisions | 条件速度继续使用既有业务回执与 CAS。摄像机以存储位置或全域部队类型筛取候选，再在同一时刻做插值、Fog 与 LOD。 [输入 ADR](../adr/0015-guarded-profile-input.md) · [SLG Profile](../architecture/slg-profile.md) |
| Test Results | 合并版本通过全库普通和竞态测试、vet、示例、Go 1.23 短测、迁移模糊与 Python 工具测试。定向竞态覆盖旧路由、结果未知与幂等，及三 Worker 的远距离在途部队、迁移、边界和超单帧分页。 [合并验收](../benchmark/phase-9-profile-integration-verification.txt) |
| Benchmark Results | 5,000 实体 MMO 四 Worker 最慢节拍从 15.052 到 15.618 Hz。10,000 实体 SLG 快照 P95 从 35.622 到 19.157 ms，并继续通过节拍门槛。 [MMO](../benchmark/phase-9-guarded-velocity-results.md) · [SLG](../benchmark/phase-9-camera-candidates-results.md) |
| Known Limitations | 单成员回环各组一次。仍检测全部 Cell 的部队候选。候选选择过大时回退完整取样。 |
| Risks | 多成员 MMO 持久事务成本和多相机候选体积。 |
| Next Phase | 验证更紧凑的稳定 Chunk 覆盖与持久运动写入。 |

## Phase 9 · 三投票成员的端点对照

| 项目 | 结果 |
|---|---|
| Completed | 同一原生集群交错运行轮转、固定 leader、固定 follower。 |
| Code Changes | 端点对照基准保留在研究分支。 |
| Architecture Decisions | 发布版保留轮转及线性一致读。固定端点只用于研究。 |
| Test Results | 核对真实请求分布、投票成员、leader、读写修订与旧比较拒写。 |
| Benchmark Results | 固定 leader 的读、写均值样本中位数为 2.554、10.632 ms，轮转为 3.152、11.893 ms。 [原生样本](../benchmark/phase-9-etcd-routing-native-results.md) |
| Known Limitations | 同机低并发事务夹具。 |
| Risks | 根据单次端点对照误估热点下多阶段和存储争用。 |
| Next Phase | 在有界的三成员夹具中对照完整行及聚合运动写入。 |

## Phase 9 · 活 Worker 的存储分区

| 项目 | 结果 |
|---|---|
| Completed | 在原 Worker 进程保持活跃时切断其存储连接，备用节点接管后重连原进程。 |
| Code Changes | 独立回环存储代理及真实进程故障用例。 |
| Architecture Decisions | 使用原有租约和持久拓扑栅栏。故障注入只对测试 Worker 的专属路径生效。 |
| Test Results | 两轮竞态测试确认真实连接中断、断链写入无回执、旧 Fence 拒写与同 ID 重试只应用一次。 |
| Benchmark Results | 本项为故障正确性验收。同步完成三成员 5,000 实体 MMO 复测，最慢 Worker 2.832 Hz。 [故障](../benchmark/phase-9-live-store-partition-results.md) · [负载](../benchmark/phase-9-guarded-velocity-results.md#三投票成员复测) |
| Known Limitations | 注入作用于本机客户端连接。 |
| Risks | 独立故障域的延迟、链路丢包模式和业务恢复时间仍需测量。 |
| Next Phase | 继续核对复制存储写放大和更高密度摄像机。 |

## Phase 9 · 摄像机 Chunk 覆盖和运动写入成本

| 项目 | 结果 |
|---|---|
| Completed | 实现摄像机 Chunk 覆盖候选，完成 512 与 5,000 摄像机本机样本及三成员运动写入夹具。 |
| Code Changes | 有界 Chunk 位图、范围校验、分页与缓存身份、SLG 摄像机选择。运动页代码保存在独立研究分支。 |
| Architecture Decisions | 按稳定 Chunk 预选静态行，保留全 Space 部队候选和原可见性规则。运动页实验维持线性一致读与事务栅栏。 |
| Test Results | 三 Worker 定向竞态运行两轮，261 个摄像机同完整快照结果一致。运动页夹具清理、旧修订、Epoch、Fence 及丢回执回归通过。 |
| Benchmark Results | 5,000 摄像机下最慢 Worker 19.188 Hz、1,572,209 个应用操作零错误。运动页 4 KiB 档的 64 实体写入中位数由 28.481 降至 19.797 ms。 [摄像机](../benchmark/phase-9-camera-chunk-coverage-results.md) · [运动写入](../benchmark/phase-9-compact-motion-page-native-results.md) |
| Known Limitations | 高密度摄像机样本为单成员存储。紧凑运动页位于同 Cell 夹具。 |
| Risks | 密集摄像机可能覆盖大部分地图。运动页需要在命令与迁移共同的权威读写中保证原子合成。 |
| Next Phase | 测量三成员的高密度 SLG，研究保留既有 Fence 的运动页接入边界。 |

## Phase 9 · 大型摄像机默认采集策略

| 项目 | 结果 |
|---|---|
| Completed | 完成 5,000 摄像机的同规模完整采集对照，位图切换为 SLG 显式选项。 |
| Code Changes | Profile 配置、bot 和容量工具开关。大选区默认完整采集。 |
| Architecture Decisions | 精确小范围继续预选。以本机延迟结果为大型选择的默认依据，保留独立的链路预算选择。 |
| Test Results | 小范围精确候选、大范围完整回退及显式 Chunk 覆盖均有回归。 |
| Benchmark Results | 单成员完整采集 P95 为 32.931 ms，位图为 94.429 ms。三成员完整和位图的最慢 Worker 分别为 19.654 和 19.724 Hz，整批采集 P95 分别为 41.468 和 46.460 ms。 [对照及原始窗口](../benchmark/phase-9-camera-chunk-coverage-results.md) |
| Known Limitations | 固定工作负载的本机样本，暂未测量独立链路延迟和实际网络字节。 |
| Risks | 不同相机密度与链路预算会改变最合适的策略。 |
| Next Phase | 继续测量复制存储的迁移热点成本及独立故障域恢复。 |

## Phase 9 · 批量 Peer Ready 确认开销

| 项目 | 结果 |
|---|---|
| Completed | 在目标 Ready 省去回传记录的反序列化，执行内存、真实三投票成员存储及 MMO 场景复测。 |
| Code Changes | Peer Ready 调用复用原批事务的状态接口，继续核对成员、拓扑、实体修订及未知结果。 |
| Architecture Decisions | 仅在状态应答路径省去返回对象构造，保留权威记录、CAS、旧端点和返回行 API。 |
| Test Results | 新旧事务持久字节一致、幂等、丢回执、无效修订和栅栏竞态回归。真实原生进程验证 Ready 接续和少数派失败关闭。 |
| Benchmark Results | 64 B 私有状态档原生分配中位数 1,438→1,211；仍为两次存储事务。5,000 实体三成员 MMO 最慢 3.130 Hz，10,794 个应用操作零错误。 [原始窗口和基准](../benchmark/phase-9-ready-ack-results.md) |
| Known Limitations | 同机负载，固定 leader 的小批次基准。5,000 实体跨区热点低于工程门槛。 |
| Risks | 存储排队、跨节点阶段与物理网络可影响热点节拍和恢复。 |
| Next Phase | 继续以三投票成员下的 Prepare、Ready 和 Commit 时延为依据验证热点改动。 |

## Phase 9 · 目标侧原子完成固定 Tick 运动移交

| 项目 | 结果 |
|---|---|
| Completed | 实现显式目标提交，核对同存储原生开销及同代码三成员热点。 |
| Code Changes | 完整 Prepare 委托、目标校验并一次 CAS 完成 Ready 和 Commit、双方独立权威确认、旧端点回退及可复现的容量开关。 |
| Architecture Decisions | 比较同一批次的成员、拓扑、权威记录与使用标记修订。新协议保持显式启用。 [ADR](../adr/0016-target-finalized-tick-handoff.md) |
| Test Results | 定向竞态与真实三成员故障覆盖过期或部分委托、持久 Commit 后丢回包并失去多数派、复连拒绝旧 Fence 及不重复位移。 |
| Benchmark Results | 12 实体的 Prepare 后存储耗时中位数 33.550→17.474 ms。5,000 实体同配置的最慢 Worker 3.050→3.741 Hz，两组低于 18 Hz。 [窗口及故障验收](../benchmark/phase-9-target-finalize-results.md) |
| Known Limitations | 单机投票成员与两组各一次的热点样本。 |
| Risks | Prepare 存储与跨节点阶段仍超过固定 Tick 预算。真实物理故障域和高峰容量仍需验证。 |
| Next Phase | 评估跨区权威行与 Prepare 写入量，继续按真实成功 Tick 和已结算移交双重衡量。 [编码字节估计](../benchmark/phase-9-mmo-record-encoding.md) |

## Phase 9 · 直交对照及回迁 Epoch 修复

| 项目 | 结果 |
|---|---|
| Completed | 运行原生存储、热点全链路、失多数派和滚动兼容检验，修复旧 Tick 在回迁后推进的问题。 |
| Code Changes | 主分支按 Epoch 拦住晚到的慢 Tick。V5 纯运动直交和紧凑权威行分别保存在隔离研究分支。 |
| Architecture Decisions | 直交通过一次 CAS 比较源样本、权威成员、拓扑和未使用的迁移 ID，正式路径仍使用现有移交协议。 [决策记录](../adr/0017-direct-fixed-tick-handoff.md) |
| Test Results | 真实三投票成员验证 CAS 之前及之后的多数派丢失。真实旧 Worker 完成回退。现有路径的 Epoch 回归先复现失败，再连续通过定向竞态。 |
| Benchmark Results | 12 实体每批的原生中位数由 30.874 降至 15.798 ms。5,000 实体热点的最慢 Worker 由 3.647 降至 2.964 Hz，均未过门槛。 [对照](../benchmark/phase-9-direct-handoff-results.md) · [编码试点](../benchmark/phase-9-mmo-record-encoding.md) |
| Known Limitations | 三投票成员共享一台开发机。原生夹具固定 leader，热点两组分别选举 leader。 |
| Risks | 慢 Tick 的索引与运动事务持续占用本地运动屏障。高负载越界时，附加的版本竞争和回退可能吞噬减少写入的收益。 |
| Next Phase | 已分解运动屏障、工作索引与速度输入。最慢 Worker 的两段工作索引读取合计平均 56.474 ms，后续比较减少一致读量与速度命令排队的方式。 [分段计量](../benchmark/phase-9-tick-attribution-results.md) |

## Phase 9 · 融合工作索引读取

| 项目 | 结果 |
|---|---|
| Completed | 验证同一事务读取完整索引和预测权威行，并完成同机三投票成员原生与热点对照。 |
| Code Changes | 只读后端、Worker 可选配置、覆盖检查和回退指标保留在研究分支。 |
| Architecture Decisions | 融合需要完整索引范围与全部必读行，预测缺失时刷新当前精读和围栏。 [ADR](../adr/0018-fused-work-tick.md) |
| Test Results | 定向竞态、原生边界、热点对照与冷转热回退通过。原基准初始化触发拓扑预算，调整初始化后重跑通过。 |
| Benchmark Results | 最慢 Worker 的采样均值 57.324→44.692 ms，成功节拍 3.583→3.401 Hz，仍低于 18 Hz。 [原生及热点数据](../benchmark/phase-9-fused-work-tick-results.md) |
| Known Limitations | 仅一对本机完整负载，累计融合命中含场景初始化。 |
| Risks | 活跃集合变动会在尝试之后产生新精读，对热点总吞吐影响仍待进一步验证。 |
| Next Phase | 验证覆盖缺失时的额外读取及速度输入存储写入排队。 |

完整门槛见[实施计划](implementation-plan.md)。

## Phase 9 · 同一提交修订的日志续读

| 项目 | 结果 |
|---|---|
| Completed | 单事务产生的独立回执可以跨页按稳定顺序续读。消费者可保留已经完成的部分进度。 |
| Code Changes | `ReplayJournalFrom` 与 `worldctl journal -cursor-mode`，复用原日志分页、固定快照与磁盘归并。 |
| Architecture Decisions | 沿用原存储键和回执格式，以 revision、实体 ID 和操作 ID 定位。现有整数游标模式保留。 [ADR 0007](../adr/0007-durable-checkpoint-and-journal.md#2026-11-27--同一提交修订内的消费者游标) |
| Test Results | `make verify`、`make demo`、Go 1.23 短测、Linux 双架构构建、迁移模糊测试与 Python 工具测试均通过。共享修订跨页续读、固定快照并发写入、CLI 写入故障和严格模式兼容均通过。 [原生测试](../benchmark/phase-9-journal-cursor-native.txt) · [投票成员](../benchmark/phase-9-journal-cursor-members.json) · [CLI 测试](../benchmark/phase-9-journal-cursor-cli.txt) · [完整验证](../benchmark/phase-9-journal-cursor-verify.txt) |
| Benchmark Results | 本批为日志正确性和兼容性交付。 |
| Known Limitations | 归并仍需扫描整个回执键前缀，局部历史磁盘占用取决于游标和待消费记录。 |
| Risks | 批量写入前需要让对应消费者保存复合游标。恢复到较早快照时需依据恢复切点对账。 |
| Next Phase | 验证带围栏的速度命令合批、同批回执与结果未知的对账路径。 |

## Phase 9 · 负载驱动的拓扑恢复

| 项目 | 结果 |
|---|---|
| Completed | 原调用取消且存储 Leader 停止后，存活多数派接续已分批写入的拆分。真实负载策略按任务压力和迁移成本选择合并。 |
| Code Changes | 两项独立 Worker 验收，覆盖持久发布、原请求重试及合并方向。 |
| Architecture Decisions | 保留同一 ChangeID、最终发布 CAS、动态冻结与已有权威围栏。 |
| Test Results | 拆分多数派故障、原有分批拆分及任务压力合并通过重复竞态运行。 [原生进程证据](../benchmark/phase-9-measured-topology-results.md) |
| Benchmark Results | 本批验收持久行为和策略生效，实测性能另有独立窗口。 |
| Known Limitations | 节点和存储过程共享本机故障域。 |
| Risks | 生产跨机选举用时和客户端暂停依赖实际网络、磁盘和负载。 |
| Next Phase | 继续在本机验证热点吞吐，并记录独立故障域仍需的验收证据。 |

## Phase 9 · 守卫速度命令合批对照

| 项目 | 结果 |
|---|---|
| Completed | 验证独立守卫速度命令与各自幂等回执能在同一存储事务提交。完成原生基准及两次配对的跨 Cell 场景。 |
| Code Changes | 隔离分支添加有界 Worker 队列及批写，主分支提供复合日志游标。 |
| Architecture Decisions | 合批在隔离分支保留。原围栏、预条件与回执语义沿用，可确认没写入才逐条回退。 |
| Test Results | 定向 Store、Worker、实际 Profile 输入竞态回归通过。 |
| Benchmark Results | 原生存储能减少事务请求。覆盖守卫入口的复测中，合批组 Worker 节拍提高，同一时间内完成的输入减少，输入 P95 增加，两组低于验收线。 [原生与场景数据](../benchmark/phase-9-guarded-cohort-results.md) |
| Known Limitations | 本机存储与 Worker 共用资源，Bot 完成轮次取决于响应耗时。 |
| Risks | 提示失效时历史路径拆开了守卫读取和写入。 |
| Next Phase | 权威路由刷新、受信任 Worker 转发及相应故障回归。 |

## Phase 9 · 路由更新时的权威条件校验

| 项目 | 结果 |
|---|---|
| Completed | 提示缺失或过期后按新权威校验速度前置条件。单入口网关可使用受信 Worker 转发到配置外的当前所有者。 |
| Code Changes | Profile 路由刷新、内网单跳守卫请求、缺少路由识别、旧回执回查和三投票成员进程验收。 |
| Architecture Decisions | 入口 URL 受配置约束，Worker 以线性一致权威记录为转发依据。原 ID 与业务条件随请求传递。明确陈旧时有界重试，未知结果保留给原请求对账。 [ADR 0015](../adr/0015-guarded-profile-input.md#2026-11-27--路由失效后的守卫与单入口转发) |
| Test Results | 定向竞态覆盖冷缓存、陈旧提示、败北、旧路由兼容、拒绝重定向和提交后响应丢失。独立 Worker 与三个 etcd 投票成员验证移交后同一会话可检查新权威条件。 `make verify`、三示例、Go 1.23、Linux 双架构构建及迁移模糊测试通过。 [原生验收](../benchmark/phase-9-guarded-ingress-native.txt) · [全量记录](../benchmark/phase-9-guarded-ingress-verify.txt) |
| Benchmark Results | 本批交付路由与业务条件正确性。 |
| Known Limitations | 已确认旧 Worker 缺少守卫能力时沿用版本兼容路径，存在分开读写的窗口。 |
| Risks | 部分入口会增加一次权威路由读取与进程间转发。独立物理环境的链路尾延迟待验证。 |
| Next Phase | 用固定的发出负载复测输入成本。保持原生产容量和物理故障域门槛。 |

## Phase 9 · 固定发压轮次

| 项目 | 结果 |
|---|---|
| Completed | 可用独立于模拟 Tick 的发压间隔，统计完整负载窗并核对实际发送轮次和输入数。 |
| Code Changes | Bot `-round-interval`、容量脚本 `--round-interval` 和可选开始延迟门槛，分别保留 Bot 调度和 Worker 节拍。 |
| Architecture Decisions | 显式模式按绝对时刻顺序派发，记录未发起、中断和超时隙。原测量入口的默认行为保留。 [方法](../benchmark/methodology.md) |
| Test Results | Go 定向竞态和 Python 工具回归覆盖默认行为、固定发压、未结束轮次和门槛失败后的产物保留。 [竞态日志](../benchmark/phase-9-bot-round-pace-race.txt) |
| Benchmark Results | 逐轮进度、输入计数及节拍各有独立证据。 |
| Known Limitations | 轮次内仍按同步阶段派发。如果命令拖延使后续轮次失约，工具保留诊断并判定发压门槛未过。 |
| Risks | 新增真实进程测试缩小了 CI 原超时余量。已延长 CI 作业上限覆盖安装、示例及模糊测试。 |
| Next Phase | 用相同输入计数比较合批与逐条提交，继续记录正式发布容量。 |

## Phase 9 · 等量发压与暂态路由恢复

| 项目 | 结果 |
|---|---|
| Completed | 相同窗口和输入计数下验证合批和发布路径。守卫请求可从短时迁移冻结恢复。 |
| Code Changes | 仅明确未提交的守卫路由状态可以退避重试。收紧兼容边界，未知写入终止，并保留可诊断的协议原因。 |
| Architecture Decisions | 复用原守卫命令、CommandID、权威路由与本地 CAS。合批保留在独立实验分支。 [ADR 0015](../adr/0015-guarded-profile-input.md#2026-11-27--迁移冻结的有界重试) |
| Test Results | Go 短竞态、Go 1.23、vet、工具测试、重复真实进程、已知拒绝后转为未知和相同 ID 的定向测试通过。 [工具复核](../benchmark/phase-9-bot-round-pace-verify.txt) · [协议回归](../benchmark/phase-9-guarded-route-retry-acceptance.txt) |
| Benchmark Results | 当前发布样本的固定窗口应用错误为零，最慢 Worker 仍低于 18 Hz。等量合批的最慢节拍提高，输入 P99 增加。 [实测](../benchmark/phase-9-guarded-cohort-paced-results.md) |
| Known Limitations | 所有运行共享主机，物理跨机和长期容量待验。 |
| Risks | 三投票成员的热点工作路径仍受存储读与提交成本约束。 |
| Next Phase | 生产发布取决于持续容量、物理故障域和恢复目标验收。 |

## Phase 9 · 工作索引增量证明

| 项目 | 工程结果 |
|---|---|
| Completed | 验证稳定成员和等量换键的读取语义，完成原生微基准及等量跨区对照。 |
| Code Changes | 隔离分支 `research/work-marker-delta` 包含后端变化读取、工作索引证明、诊断计数、选项和回归。 |
| Architecture Decisions | 用同一线性一致 Range 的未过滤 Count 证明缓存成员，不能证明时全量取样。发布配置保持 V2 全量读取。 |
| Test Results | 原生 etcd 与内存的后端竞态测试各重复两次，索引证明竞态测试重复三次。 |
| Benchmark Results | 稳定成员的采样响应正文减少。等量跨区样本的最慢 Worker 由 7.300 降至 7.166 Hz，输入无应用错误。已用两种方式验证。 [测量与复现命令](../benchmark/phase-9-work-marker-delta-results.md) |
| Known Limitations | 原生服务端仍扫描前缀，成员删除可能增加一次查询。生产节拍及物理多机验收仍待完成。 |
| Risks | 轮询峰值仍与同 Cell 运动提交竞争，稳定成员的微基准无法代表跨区持续负载。 |
| Next Phase | 验证有界并行运动事务，保持写入屏障、每个实体的围栏和未知提交处理。 |

## Phase 9 · 同 Cell 运动事务批容量

| 项目 | 工程结果 |
|---|---|
| Completed | 完成事务上限、异常拆批、等量发压与反序复测。 |
| Code Changes | Mesh 新增 `durable_motion_batch_size`，支持 64–94，并在指标和压测工具暴露。并行批次及其故障回归保存在 `research/parallel-durable-motion`。 |
| Architecture Decisions | 64 为缺省值。两个共享围栏加逐实体比较决定批大小，比较、写入和编码预算各自校验。仅明确未提交的可拆分错误允许分批。 |
| Test Results | 定向竞态与真实 etcd 上限测试通过。全仓普通和竞态测试、vet、示例、Go 1.23 短测、两种 Linux 架构构建、模糊及工具回归通过。 [完整回归](../benchmark/phase-9-motion-batch-size-verify.txt) |
| Benchmark Results | 94 行组两次分别达到 11.867 与 11.670 Hz 的最慢节点节拍，应用错误为零。已用两种方式验证。 [复现与窗口](../benchmark/phase-9-motion-batch-size-results.md) |
| Known Limitations | 四 Worker 的 18 Hz 工程目标，以及独立物理故障域的容量、恢复目标和客户端暂停仍待验收。 |
| Risks | 低运动节点的局部节拍变化及热节点的读锁等待仍需持续样本。 |
| Next Phase | 验证热点输入与取样的竞争是否可在保持存储围栏的条件下降低，按实际完成的运动步数评估。 |

## Phase 9 · 94 行容量下的输入合批

| 项目 | 工程结果 |
|---|---|
| Completed | 在当前权威入口上实现有界输入合批，完成同一二进制的等量对照。 |
| Code Changes | 原权威条件、单入口转发和有界重试接入候选队列。实现保存在 `research/sized-guarded-velocity`。 |
| Architecture Decisions | 同批请求各有独立业务守卫和回执。派发前取消和未知提交分别处理。共享修订通过复合游标消费。 |
| Test Results | 权威、Worker 和 Profile 的定向竞态覆盖丢确认、取消、队列限额、回退和真实 HTTP 入口。容量工具回归通过。 |
| Benchmark Results | 两组均完成 3,072 次输入且应用错误为零。合批的最慢 Worker 从 12.215 到 11.643 Hz，输入 P99 从 489.928 到 569.464 ms。已用两种方式验证。 [完整实测](../benchmark/phase-9-sized-guarded-velocity-results.md) |
| Known Limitations | 样本低于每 Worker 18 Hz。真实物理多机仍需验收。 |
| Risks | 输入队列竞争、跨区任务活动和共享修订消费要求需在更长窗口校验。 |
| Next Phase | 核对发布版在更多 Worker 的相同负载下的节拍及运动提交。 |

## Phase 9 · 八 Worker 容量复测

| 项目 | 工程结果 |
|---|---|
| Completed | 在已验收代码上，用固定发压对八 Worker 同机拓扑运行完整窗口。 |
| Code Changes | 归档投票成员、发压、窗口和复现命令。 |
| Architecture Decisions | 每个 Worker 的节拍和已确认运动量分开计量，四 Worker 对照的同 Cell 容量固定为 94。 |
| Test Results | 验证三个投票成员均为当前集群成员，八个 Worker 都应用所需批容量，所有发压轮均完成。 |
| Benchmark Results | 最慢 Worker 为 7.973 Hz，应用错误为零。已用两种方式验证。 [结果](../benchmark/phase-9-motion-size-scale8-results.md) |
| Known Limitations | 同机八 Worker 低于 18 Hz。跨物理故障域容量和恢复时间仍待验收。 |
| Risks | 共享主机资源、取样和一致存储读会耦合节拍，无法从同机样本估计物理扩展效率。 |
| Next Phase | 分析高开销采样的读容量与锁等待，试验有一致性校验的取样重叠。 |

## Phase 9 · 八 Worker 工作取样分段

| 项目 | 工程结果 |
|---|---|
| Completed | 在本机八个 Worker 的等量窗口中分解工作索引、权威行、运动锁及索引本地处理。 |
| Code Changes | 指标及采样代码保存在 `research/work-sample-attribution-94`。 |
| Architecture Decisions | 阶段观测使用有界标签，诊断结果来自正式窗口首尾完整样本。 |
| Test Results | `authority`、`meshnode`、`protocol/mesh` 的短竞态和 Python 工具回归通过。 |
| Benchmark Results | 热点 Worker 的索引范围及精确读单独均约 26–30 ms，等运动锁约 28 ms，本地归并约 1–1.5 ms。已用两种方式验证。 [完整阶段数据](../benchmark/phase-9-work-sample-attribution-8-results.md) |
| Known Limitations | 该样本来源于诊断分支，生产门槛仍待通过。 |
| Risks | 本机的 store 请求、运动写入和进程调度会互相影响。 |
| Next Phase | 验证锁前读取与有界回退的安全性和节拍变化。 |

## Phase 9 · 运动锁前的工作预读

| 项目 | 工程结果 |
|---|---|
| Completed | 完成锁前预读、代数核验、锁内重读及正反顺序的等量压测。 |
| Code Changes | 候选、真实原生故障测试和虚拟时钟用例保存在 `research/durable-speculative-inventory`。 |
| Architecture Decisions | 本地代数仅用于判定预读能否使用。所有权威提交仍比较成员、拓扑与实体。纯投影样本重新核对拓扑。 |
| Test Results | 定向竞态及原生三投票成员的并发确认、丢确认用例通过。追回的命令回执唯一，定时器先于运动执行。 |
| Benchmark Results | 首轮最慢 Worker 从 10.060 到 11.902 Hz，反序复测从 11.869 到 11.768 Hz。两轮输入 P99 均下降。已用两种方式验证。 [实测](../benchmark/phase-9-speculative-inventory-results.md) |
| Known Limitations | 节拍收益未重复。四组均低于 18 Hz。 |
| Risks | 写锁排队延后会影响命令进入顺序，预读被作废时增加存储读取。 |
| Next Phase | 在当前批容量上，对同一快照内融合范围读和精确读执行等量对照。 |

## Phase 9 · 94 行运动容量下融合工作读取

| 项目 | 工程结果 |
|---|---|
| Completed | 在当前 V2 批容量上验证融合读取、后端回退和正反顺序等量负载。 |
| Code Changes | Mesh 提供 `fused_work_tick_read` 显式配置，包含内存和 etcd 快照读取、覆盖证明及正式窗口指标。 |
| Architecture Decisions | 同一修订核对范围、热实体与围栏证据。预测缺失执行精确读取，默认使用普通路径。 |
| Test Results | 原生夹具、定向竞态、全仓普通与竞态测试、vet、示例、Go 1.23 短测、Linux 构建、模糊和工具检查均通过。 [全量回归](../benchmark/phase-9-fused-read-94-verify.txt) |
| Benchmark Results | 两次最慢 Worker 分别从 9.982 到 11.760 Hz、从 11.889 到 12.288 Hz，输入 P99 两轮均缩短。已用两种方式验证。 [实测](../benchmark/phase-9-fused-read-94-results.md) |
| Known Limitations | 预测键和范围有界，热点同机容量与物理故障域的验收待完成。 |
| Risks | 频繁成员变化可能降低融合覆盖率并重复读取精确键。 |
| Next Phase | 在更高节点数和连续运行中核对融合覆盖、跨区迁移与存储延迟。 |

## Phase 9 · 融合读取的八 Worker 持续窗口

| 项目 | 工程结果 |
|---|---|
| Completed | 在发布二进制运行八 Worker、三本机投票成员的连续固定发压。 |
| Code Changes | 归档正式计数、每 Worker 结果、投票成员及复现命令。 |
| Architecture Decisions | 按配置化运行实测融合、分批运动和目标侧移交，使用成功 Tick 和运动回执联合计量。 |
| Test Results | 验证实际成员与配置，完成 24 轮及 6,144 次输入，应用错误为零。 |
| Benchmark Results | 最慢 Worker 为 9.568 Hz。正式窗口记录 299,932 次已确认实体运动步。已用两种方式验证。 [结果](../benchmark/phase-9-fused-release-scale8-results.md) |
| Known Limitations | 同机整组未达到每 Worker 18 Hz。真实物理节点的容量、恢复目标和客户端中断时长待测。 |
| Risks | 热节点的写事务和取样均超过单机预算，跨机结果取决于实际故障域和存储延迟。 |
| Next Phase | 针对剩余采样及运动事务成本验证持续容量，并执行独立物理故障域验收。 |

## Phase 9 · 网关恢复与发压轮内诊断

| 项目 | 工程结果 |
|---|---|
| Completed | 用真实网关和原生三投票成员验证主 Worker 硬停后的单会话恢复。按发压轮重算八 Worker 已归档窗口的节拍与阶段耗时。 |
| Code Changes | 增加原会话输入、位置帧及命令回执的故障回归和离线分段工具。 |
| Architecture Decisions | 客户端计量从发起硬停至首个可用操作，并单列有效位置帧间隔。回执保留按已确认操作对账。 |
| Test Results | 全仓普通及竞态测试、vet、示例、Go 1.23 短测、Linux 构建、迁移历史模糊测试和 Python 工具测试通过。 [全量回归](../benchmark/phase-9-gateway-failover-verify.txt) |
| Benchmark Results | 首条新输入恢复的中位数为 3.414 秒，有效位置帧间隔中位数为 3.401 秒，14 条已确认回执全部保留。八 Worker 末段锁等待接近零时，热点 Worker 的加权节拍为 15.030 Hz。已用两种方式验证。 [故障实测](../benchmark/phase-9-gateway-failover-results.md) · [分段结果](../benchmark/phase-9-fused-release-scale8-results.md#发压轮内分段) |
| Known Limitations | 恢复样本使用本机三个投票成员和单个活跃会话。最新八 Worker 全窗口仍低于每 Worker 18 Hz。 |
| Risks | 本机计量涵盖调度、存储及探测间隔。独立物理故障域、真实长压和协定容量下的业务恢复尚待验收。 |
| Next Phase | 在等量发压下核对减少索引读取与存储编解码开销的实际收益。 |

## Phase 9 · 工作标记增量与原生传输对照

| 项目 | 工程结果 |
|---|---|
| Completed | 量化同一融合事务内的增量标记读取，以及 JSON 与原生 gRPC 传输的实际成本。 |
| Code Changes | 候选保存在 `research/fused-work-marker-delta` 和 `research/etcd-transport-bench`。 |
| Architecture Decisions | 标记变化必须证明当前完整成员关系。当前生产传输仍使用 JSON Gateway，保持现有 Go 最低版本及未知提交契约。 |
| Test Results | 标记候选的定向竞态覆盖计数证明、覆盖缺失、超限与回退。原生客户端夹具覆盖实体、拓扑及成员三类旧修订拒写。 |
| Benchmark Results | 三投票成员稳定取样中，增量标记响应从 457,493 B 降至 182,255 B。八 Worker 两组最慢 Worker 分别从 8.766 到 8.870 Hz、从 8.944 到 9.209 Hz。原生 gRPC 的代表性取样从 3.439 到 2.079 ms。已用两种方式验证。 [工作标记](../benchmark/phase-9-fused-marker-delta-results.md) · [原生传输](../benchmark/phase-9-etcd-native-transport-results.md) |
| Known Limitations | 本机八 Worker 整组低于 18 Hz。gRPC 对照采用单 Worker 串行事务。 |
| Risks | 热点期间的命令与运动争用、共同存储的提交耗时和独立故障域容量仍待验收。 |
| Next Phase | 验证守卫速度输入与同 Cell 运动共享事务时的独立回执、围栏和失败分类，再测实际节拍。 |

## Phase 9 · 守卫输入共享运动事务的权威验证

| 项目 | 工程结果 |
|---|---|
| Completed | 在权威层验证 guarded SetVelocity 的独立回执与一次同 Cell 运动共用原子提交。 |
| Code Changes | 原型和原生丢确认测试保存在 `research/guarded-motion-native`。 |
| Architecture Decisions | 守卫条件和命令回执按标量命令语义处理，再推进运动。共同围栏校验，结果未知通过原操作 ID 对账。 |
| Test Results | 定向、短竞态、Go 1.23.0、vet 及三轮本机原生丢确认通过。 [测试与原始输出](../benchmark/phase-9-guarded-motion-results.md) |
| Benchmark Results | 当前阶段验证正确性。Worker 热点容量待集成后复测。 |
| Known Limitations | 权威原型仍有独立的精确证明读取。Worker 使用现有生产路径。 |
| Risks | 融合证明、队首顺序、投影延迟和丢确认分类必须贯穿实际 HTTP 路径。 |
| Next Phase | 复用融合请求的剩余预算读取回执，集成有界输入与已提交投影，再做等量对照。 |

## Phase 9 · Worker 共享运动提交的等量负载验证

| 项目 | 工程结果 |
|---|---|
| Completed | 安装隔离 Worker 候选，完成本机原生烟测、故障定向竞态和八 Worker 正反序等量对照。 |
| Code Changes | 融合读取使用剩余槽位携带命令回执的证明，加入按实体保序的有界队列、已提交投影确认和结果分类。代码在 `research/guarded-motion-worker`。 |
| Architecture Decisions | 成功共享写入后等待投影确认。明确未提交才走标量路径。保持原 Cell、成员、实体及回执围栏。 |
| Test Results | 全仓短竞态、vet、定向取消、队首、只读一次和只提交一次验证通过。一次 500 ms 原生烟测出现发压时段超限，沿用条件复测通过。 |
| Benchmark Results | 首轮最慢 Worker 从 8.721 降到 4.842 Hz，反序从 9.149 降到 4.992 Hz。两次输入 P99 均上升。已用两种方式验证。 [测试与分阶段实测](../benchmark/phase-9-guarded-motion-worker-results.md) |
| Known Limitations | 持续窗口仍低于 18 Hz。候选留在研究分支。 |
| Risks | 慢任务、实际移交次数和投影阶段会影响共享确认路径。当前执行证据来自共享主机。 |
| Next Phase | 控制实际移交序列，并分别定位慢任务和确认等待。持续容量及独立故障域的发布验收仍待完成。 |

### Phase 9 · 固定移交序列与公开投影

| 项目 | 结果 |
|---|---|
| Completed | 用固定跨界序列分离源端发布耗时，随后执行八 Worker 正反序固定发压。增加真实 Gateway 未确认可靠帧跨区测试。 |
| Code Changes | 从同次移交确认返回拓扑修订。公开投影从已校验快照生成。控制夹具包含完整批和并行拆批。 |
| Architecture Decisions | 所有慢任务均完成同一采样拓扑下的移交确认时，复用该阶段的线性一致拓扑读取。旧路径处理回退、重试和拓扑变化。事务与存储格式保持原契约。 |
| Test Results | 定向竞态覆盖并行移交、确认丢失、标量回退、拓扑修订变化及 Gateway 可靠重传。客户端和子进程开启竞态检测后，两个真实 Gateway 用例各通过三轮。全库普通与竞态测试、vet、示例、Go 1.23 短测、Linux 双架构构建、移交模糊测试和 Python 工具测试通过。 [定向原始记录](../benchmark/phase-9-gateway-handoff-replication-race.json) · [全库日志](../benchmark/phase-9-handoff-projection-verify.txt) |
| Benchmark Results | 固定序列源端每轮少一次存储读取。两轮等量发压的最慢 Worker 从 8.962 到 10.102 Hz、从 9.362 到 10.057 Hz。输入 P99 变化方向不同，正式节拍目标仍待达到。 [结果和原始窗口](../benchmark/phase-9-handoff-projection-results.md) |
| Known Limitations | 当前仅验证本机多进程和原生多数派。18 Hz 工程目标及独立物理故障域仍需验收。 |
| Risks | 权威读写仍受热点负载和存储排队影响。真实客户端与物理网络的恢复区间需在部署环境检查。 |
| Next Phase | 评估同一线性一致事务内的热行修订证明、共同围栏下的独立行比较及其对冲突和带宽的影响。 |

### Phase 9 · 原生存储证明试验

| 项目 | 结果 |
|---|---|
| Completed | 验证热行修订证明与共同成员拓扑围栏下的逐行写入。 |
| Code Changes | 适配器试验和固定夹具见 `research/revision-hinted-exact` 与 `research/etcd-motion-row-cas`。 |
| Architecture Decisions | 热行复用由同一线性一致事务证明。逐行写共享一次复制提交，逐个校验实体修订。 |
| Test Results | 严格解码、回退、丢确认、围栏及落库值的定向竞态回归通过。 |
| Benchmark Results | 热行证明降低响应体。94 行固定单冲突组提交 93 行，后端请求从 31 降至 1。 [原生对照](../benchmark/phase-9-storage-proof-results.md) |
| Known Limitations | 证据来自适配器夹具。需验证真实 Worker 更新强度、冲突分布和整组节拍。 |
| Risks | 逐行事务增加无冲突时的传输结构和内存分配。 |
| Next Phase | 用可选运行时路径验证行复用命中率及等量发压。 |

### Phase 9 · Worker 热行修订复用

| 项目 | 结果 |
|---|---|
| Completed | 将有界热行证明纳入 Worker 的显式配置，并在八 Worker 上完成同二进制等量正反序复测。 |
| Code Changes | 引入按 Worker 实例约束的单批确认缓存、修订证明适配器、配置和每窗口计数。 |
| Architecture Decisions | 以当前线性一致工作范围、拓扑和成员为准，只复用存储确认修订相等且当前需要的行。未知提交与读回不形成证明。 |
| Test Results | 定向竞态覆盖迁移、成员换代、缺键回退和未知确认。两 Worker 原生烟测中 160 次输入无应用错误。 全库普通与竞态测试、vet、演示、Go 1.23 短测、Linux 双架构构建、移交模糊及 Python 工具回归通过。 [全库日志](../benchmark/phase-9-revision-hinted-runtime-verify.txt) |
| Benchmark Results | 两对最慢 Worker 从 8.302 到 9.717 Hz、从 8.794 到 9.801 Hz，确认运动步数增加。 [运行时窗口](../benchmark/phase-9-revision-hinted-runtime-results.md) |
| Known Limitations | 18 Hz 工程目标及独立物理节点的故障与容量仍待验收。 |
| Risks | 原生条件事务增加请求体。实时热行变动率、数据库读写排队及部署链路都影响收益。 |
| Next Phase | 测量逐行写入的三组对照，测试长期回环发压与多数派健康。 |

### Phase 9 · 逐行运动写入与并发速度

| 项目 | 结果 |
|---|---|
| Completed | 三组同二进制本机等量发压，分别观察逐行事务和并发输入。 |
| Code Changes | 研究分支 `research/row-cas-runtime` 提供逐行运动写入、可选并发速度输入及计量。 |
| Architecture Decisions | 保留共同权威围栏，跳过已变更行。后续 Tick 以新确认速度推进。 |
| Test Results | 定向竞态、完整短测、vet、Python 和原生烟测通过。 |
| Benchmark Results | 并发速度窗口最慢 Worker 为 5.779 Hz，输入 P99 803.398 ms，记录 2,007 个跳过行。 [三组结果](../benchmark/phase-9-row-cas-runtime-results.md) |
| Known Limitations | 无冲突逐行写只完成单组对照。物理部署和容量门槛仍待验证。 |
| Risks | 放开运动输入等待可能增加一致存储负担，降低完整 Tick 的成功频率。 |
| Next Phase | 持续验证已交付配置的本机节拍和存储健康。 |

### Phase 9 · 持续回环发压

| 项目 | 结果 |
|---|---|
| Completed | 八 Worker 和三个本机投票成员的十分钟窗口。 |
| Code Changes | 归档固定输入计划、节点窗口、每分钟节拍及存储探测。 |
| Architecture Decisions | 采用已交付的有界热行配置和原有效存储围栏，持续观察默认 MVCC 保留下的后端增长。 |
| Test Results | 120 轮发压完整，应用与 Worker Tick 失败均为零，20 次探测保持同一组三投票成员、Leader 和任期。 |
| Benchmark Results | 最慢 Worker 为 10.954 Hz，输入 P99 为 358.102 ms，后端文件增长至 1,424,146,432 B。 [持续窗口](../benchmark/phase-9-loopback-soak-results.md) |
| Known Limitations | 只测当前主机、默认保留配置和 1,000 实体。每 Worker 18 Hz 和独立故障域仍待验。 |
| Risks | 后端写入历史、迁移结果和命令回执由实际工作负载持续产生，需结合保留策略验收。 |
| Next Phase | 补齐自动均衡调度者在租约失效后的接管。以生产保留配置复测持久容量。 |

### Phase 9 · 周期均衡调度者接管

| 项目 | 结果 |
|---|---|
| Completed | 周期均衡由带成员租约的角色执行，可在配置的首选 Worker 失联后继续发起新计划。 |
| Code Changes | 增加显式配置 `balance_failover`、角色领取、原子及分批准入围栏和真实进程故障用例。 |
| Architecture Decisions | 使用当前角色和持有者成员键的确切修订。已保留的拓扑计划按原 ChangeID 恢复，手工授权入口独立。 [ADR](../adr/0019-leased-balancer.md) |
| Test Results | 真实三投票成员及进程退出场景开启竞态后通过三轮。全库普通及竞态、vet、示例、Go 1.23、Linux 双架构构建、移交模糊和 Python 回归通过。 [验收记录](../benchmark/phase-9-balancer-failover-results.md) |
| Benchmark Results | 本阶段以故障及拓扑结果为验收依据。 |
| Known Limitations | 需要同一 World/Space 的相关 Worker 支持显式配置。物理跨故障域的控制面恢复时间待验。 |
| Risks | 当角色租约有效但负载 RPC 持续不可用时，周期评估会延后。 |
| Next Phase | 完成带 MVCC 历史保留的本机持续发压对照。 |

### Phase 9 · 历史保留与持续存储占用

| 项目 | 结果 |
|---|---|
| Completed | 使用同一 Go 运行时完成固定发压的默认保留和周期保留对照。 |
| Code Changes | 容量工具支持临时 etcd 的历史窗口参数，归档各成员配置、压缩日志和固定修订访问证据。 |
| Architecture Decisions | 监控文件大小、实际使用及配额。业务回执与迁移结果使用应用保留策略，存储历史由 etcd 保留策略处理。 |
| Test Results | Python 工具测试通过，三投票成员各自拒绝已压缩修订且当前可读。两次正式窗口均完成发压，应用和 Tick 失败为零。 |
| Benchmark Results | 60 秒周期保留组结束时最大后端文件为 320,552,960 B，最大实际占用为 189,300,736 B，最慢 Worker 为 10.638 Hz。 [对照与原始数据](../benchmark/phase-9-retention-soak-results.md) |
| Known Limitations | 每种配置一个本机窗口，目标节拍、生产保留时长及独立故障域待验。 |
| Risks | 保留窗口影响固定修订读取和存储占用，生产容量取决于实测工作集与独立部署。 |
| Next Phase | 在获准的独立物理环境验收容量、故障域、恢复目标和客户端中断。 |

### Phase 9 · 活动范围恢复和验收实例绑定

| 项目 | 结果 |
|---|---|
| Completed | 恢复启用 V2 与热行证明的权威快照，验证分页被压缩后的重读，以及远端节拍指标和目标 Worker 的绑定。 |
| Code Changes | etcd 自动选定的范围分页可丢弃不完整快照并重读一次。Worker 指标导出实例身份，验收核验首尾指标及窗口样本。 |
| Architecture Decisions | 完整快照方可替换已发布投影。显式历史修订延用其压缩错误。节拍证据使用预检中的 World、Space、Node、Cell、Incarnation。 |
| Test Results | 恢复到新三成员集群、原生压缩、Worker 投影和同地址错运维端口的回归通过。全库普通和竞态、vet、示例、Go 1.23、Linux 双架构、移交模糊测试及 Python 工具回归通过。 [定向输出](../benchmark/phase-9-live-recovery-evidence.md) · [全库输出](../benchmark/phase-9-live-recovery-full-verify.txt) |
| Benchmark Results | 本阶段以恢复状态与验收拒绝条件为依据。容量记录见[持续发压](../benchmark/phase-9-retention-soak-results.md)。 |
| Known Limitations | 验收仍限本机多进程，真实物理节点和跨故障域恢复目标待测。 |
| Risks | 工作范围在重读中再次被压缩时，等待下一工作周期刷新。 |
| Next Phase | 依据已授权的独立物理部署核验容量、故障域、RPO、RTO 与客户端暂停。 |


### Phase 9 · 到期迁移与存储资源归因

| 项目 | 结果 |
|---|---|
| Completed | 验证 SLG 定时器在跨 Cell 提交响应丢失后的单次抵达。分别测量 Worker 热行直接复用及本机角色采样。 |
| Code Changes | 新增原生迁移故障回归、可重复热行基准，以及可选的每角色并行度、投票成员和进程资源采样。 |
| Architecture Decisions | 观察以发压窗口为边界，采样输出保留非完整状态。热行类型复用保留在研究分支，其整机节拍下降。 |
| Test Results | 短测、定向竞态、原生快照恢复和定时器移交、vet、演示与 Python 工具测试通过。 [发布验证](../benchmark/phase-9-timer-resource-verify.txt) |
| Benchmark Results | 本机两轮 5,000 实体对照中，候选解码与合并开销下降、最慢 Worker 节拍下降。进程采样用两个原生 Profile 烟测验证。数据已用两种方式验证。 [两类实测](../benchmark/phase-9-typed-motion-and-timer-handoff.md) |
| Known Limitations | 本机容量样本低于 18 Hz 观测门槛。独立物理部署及生产故障恢复窗口待验证。 |
| Risks | 进程统计需要读取当前任务启动的进程。受限环境在报告中单独记录缺失项。 |
| Next Phase | 补齐 Ghost 多来源生命周期，并分离等量发压中的 Worker、Bot 和投票成员开销。 |

### Phase 9 · 本地多来源 Ghost

| 项目 | 结果 |
|---|---|
| Completed | 进程内边界、区域、显式句柄和主动预测通过同一 Ghost 表维护镜像。 |
| Code Changes | `Space` 增加有界兴趣来源、幂等释放、按移动版本提交预测以及模拟时间到期事件。 |
| Architecture Decisions | 每实体和 Cell 维护一份公开投影。真实归属和可见性独立。路径框根据拓扑重新计算，Fixed Tick 和 Hybrid 沿原有边界过期。 |
| Test Results | World、Ghost、集成、两个 Profile 及 Worker 竞态测试通过，示例和 Go 1.23 短测通过。 [运行证据](../benchmark/phase-9-local-ghost-interest.md) |
| Benchmark Results | 采用状态不变量验收。 |
| Known Limitations | 进程间的区域查询目前使用缓存和 Pull。 |
| Risks | 区域订阅启用时，移动需核对有界注册集合，区域重叠和覆盖量影响该配置的成本。 |
| Next Phase | 本机独立 Worker 验证共享区域引用及其释放。 |

### Phase 9 · Gateway 远端区域引用

| 项目 | 结果 |
|---|---|
| Completed | 同一入口 Worker 的多个 MMO 会话可共享远端精确区域游标，并处理移动、退出和过期。 |
| Code Changes | Gateway 增加可选保留区域，会话携带内部观察序列。入口 Worker 分配有界引用及保留复制缓存。 |
| Architecture Decisions | 共享按远端实例、拓扑和选择范围确定。复制提供方通过既有快照与差量接口服务。授权与客户端可见性各自校验。 |
| Test Results | 单元和竞态覆盖取消、释放、失联清理、换代及兼容。真实 Gateway 和双 Worker 验证共享及逐级释放。 [验证证据](../benchmark/phase-9-gateway-retained-regions.md) |
| Benchmark Results | 本轮以本机引用生命周期和可见性为验收依据。 |
| Known Limitations | 按精确范围共享，合并范围限于同一请求 Worker。 |
| Risks | 高度分散的视口、保留容量和独立时钟偏差会影响订阅命中。 |
| Next Phase | 在 SLG 摄像机验证块级保留区域、全局轨迹候选及缩放投影。 |

### Phase 9 · SLG 块级兴趣与轨迹订阅

| 项目 | 结果 |
|---|---|
| Completed | 两个摄像机观察者共享远端候选。矩形和 Chunk 位图支持保留引用、移动更新和到期回收。 |
| Code Changes | SLG 增加带观察者的批量采集、发布时授权检查、兼容路径及 Bot 与容量工具开关。 |
| Architecture Decisions | 共享候选包含全局行军实体。真实视野依据轨迹位置，Fog of War 和聚合逐摄像机计算。 |
| Test Results | 普通和竞态覆盖真实 Worker 上的候选、轨迹、授权、LOD、引用回收。容量命令覆盖批量观测入口。全库普通、完整竞态、vet、跨平台构建和模糊测试通过。 [测试证据](../benchmark/phase-9-slg-retained-camera.md) · [全库回归](../benchmark/phase-9-retained-full-verify.txt) |
| Benchmark Results | 本轮验收依据为回环状态和发压烟测。容量尾延迟参见[投票成员资源对照](../benchmark/phase-9-etcd-role-pilot.md)。 |
| Known Limitations | 共享按同一入口上的精确候选请求合并。独立物理节点与生产故障域待验证。 |
| Risks | 大区域超过保留预算时使用分页或全量候选，规模和尾延迟需结合实际用量验证。 |
| Next Phase | 用独立物理部署验证共识、迁移、故障域、RPO、RTO 和客户端暂停窗口。 |

### Phase 5 · 四象限原生验收

| 项目 | 结果 |
|---|---|
| Completed | 四 Worker 实测单 Cell 四拆与合回，保留 Chunk 和实体状态。 |
| Code Changes | 增加原生分批过渡、取消拆分和丢失合并发布应答的回归。 |
| Architecture Decisions | 四象限沿用半开边界和同一 ChangeID 发布。分别检查各源和全图投影。 |
| Test Results | 普通与启用子进程竞态检查的测试通过。 [验收日志](../benchmark/phase-5-native-quad-results.md) |
| Benchmark Results | 验收使用 128 个实体。96 条移交记录已用两种方式验证。 |
| Known Limitations | 使用同一主机的四个独立进程。 |
| Risks | 跨物理故障域的发布时间与中断窗口依赖目标环境。 |
| Next Phase | 在授权的多主机部署中执行地理拓扑变更和恢复。 |

### Phase 9 · 供应端复制租约

| 项目 | 结果 |
|---|---|
| Completed | 两个观察者共享一份真实供应端租约。覆盖主动释放、失联到期与旧来源拒绝。 |
| Code Changes | 增加 Peer 租约路径、同修订成员及拓扑证明、有限租约表和请求端释放队列。 |
| Architecture Decisions | 保留型观察共用现有复制序列。供应端按拓扑修订、成员代和精确选择条件绑定租约。 |
| Test Results | 原生 Gateway 和 SLG、旧协议回退与定向竞态均通过。 [验证日志](../benchmark/phase-9-supplier-replica-leases.md) |
| Benchmark Results | 本机 1,000 实体 SLG，两组均完成 2,961 次应用操作，应用错误为零。候选实际观测到活跃供应端租约。数据已用两种方式验证。 [完整数据](../benchmark/phase-9-supplier-replica-leases.md#slg-等量发压) |
| Known Limitations | 共享范围按请求者 Worker 和精确选择确定。 |
| Risks | 多机时钟差、单次帧大小和高频范围切换会影响租约命中率。 |
| Next Phase | 核验独立物理故障域上的链路、容量和恢复窗口。 |

### Phase 9 · 权威交接追踪

| 项 | 结果 |
|---|---|
| Completed | 固定 Tick 发起的单实体和批量权威交接可跨 Worker 追踪。 |
| Code Changes | Worker 产生 Tick、阶段、交接及批量对账 span。OTLP resource 标识运行实例。 |
| Architecture Decisions | 沿用有界导出和认证后的 W3C 父上下文。使用固定操作名与错误状态。 |
| Test Results | 单进程与真实双 Worker 验收通过，含子进程竞态检测及原生 Collector。 [执行证据](../benchmark/phase-9-worker-handoff-traces.md) |
| Benchmark Results | 禁用入口有零分配断言。容量数据沿用上一轮正式样本。 |
| Known Limitations | 后台拓扑与接管循环使用 HTTP 观测。请求频率和丢弃情况由 Prometheus 指标报告。 |
| Risks | 高密度发压中的导出资源消耗需要按采集策略测量。 |
| Next Phase | 目标物理故障域和设计负载下验收采集链、跨机迁移及恢复时间。 |

### Phase 5 · Chunk 对齐边界竞争

| 项 | 结果 |
|---|---|
| Completed | 本机两 Worker 连续移动 Chunk 对齐边界。完整 Chunk 的计算归属按新边界发布。 |
| Code Changes | 增加真实 Worker 和 etcd 的竞争提案验收。 |
| Architecture Decisions | 保持 CellID、Chunk ID 与通过独立 CAS 管理的地图数据。拓扑和迁移权威同事务切换。 |
| Test Results | 原生普通与子进程竞态验收通过。旧拓扑 CAS 和旧 Fence 被拒绝。 [验收细节](../benchmark/phase-5-native-chunk-boundary.md) |
| Benchmark Results | 本轮记录正确性与时序。 |
| Known Limitations | 进程运行在同一故障域。 |
| Risks | 大规模边界调整需要使用分批路径及其冻结预算。 |
| Next Phase | 在部署环境核对边界调整时的暂停、跨机复制和容量。 |

### Phase 9 · 发压与故障恢复证据

| 项 | 结果 |
|---|---|
| Completed | 远端工具核对实际发压量。操作员工具验证源 Worker 硬停后原 Gateway 会话及指定业务回执。 |
| Code Changes | 复用容量发压排期，增加 Gateway 配置作用域检查、`worldctl inspect-operations` 和命令驱动演练。 |
| Architecture Decisions | 用一次线性一致的定点读取比对回执。故障许可、客户端探测和恢复上界使用同一单调时钟。 |
| Test Results | 正常及竞态原生演练、固定及未排期回环、故意超时隙失败回归。 [证据与计算](../benchmark/phase-9-operator-acceptance.md) |
| Benchmark Results | 采集客户端恢复上界与有效位置帧间隔。场景规模和故障域见证据。 |
| Known Limitations | 演练覆盖单 Actor、存活的 Gateway 和存储多数派。 |
| Risks | 操作者执行和探测间隔包含在上界中。容量和物理故障域需单独验证。 |
| Next Phase | 在授权的独立多主机环境执行固定供给量及故障验收。 |

### Phase 8 · 持久盘故障后的投票成员补员

| 项 | 结果 |
|---|---|
| Completed | 原生 etcd 拒绝受损 WAL。在线多数派继续服务，原集群通过 learner 恢复投票人数。 |
| Code Changes | 新增独立临时数据目录故障与成员替换测试。 |
| Architecture Decisions | 保留原多数派和严格重配置检查。替代成员从健康原集群追平。 |
| Test Results | 普通及子进程竞态通过，覆盖已确认回执、旧 Fence、到期计时器和成员身份。 [存储故障证据](../benchmark/phase-8-damaged-voter-results.md) |
| Benchmark Results | 记录补员和状态证据。 |
| Known Limitations | 故障注入改变停机成员的测试 WAL。 |
| Risks | 物理介质故障和跨机网络同时发生时的恢复目标需部署验证。 |
| Next Phase | 通过独立故障域收集多数派恢复时间。 |

### Phase 9 · Chunk 缓存和容器链路故障

| 项 | 结果 |
|---|---|
| Completed | 持久 Chunk 可有界缓存。真实 Compose 验证单 Worker 存储链路中断与原 ID 恢复。 |
| Code Changes | 新增线性一致读证明、地图载荷 LRU、指标和隔离 Compose 工具。增加单独 CI job。 |
| Architecture Decisions | 使用 ClusterID 和同一快照的键修订绑定缓存复用。故障测量保留应用网络与多数派。 |
| Test Results | 覆盖跨 Worker 刷新、存储不可用、容器隔离和命令回执对账。 [缓存证据](../benchmark/phase-9-proved-chunk-cache.md) · [容器证据](../benchmark/phase-9-compose-partition-results.md) |
| Benchmark Results | 稳定 Chunk 的存储读取对照包含原始字节数、分配与分位延迟。 |
| Known Limitations | 缓存优化覆盖持久存储读取。容器运行在同机的网络命名空间。 |
| Risks | 跨机存储延迟、热点载荷分布和真实物理故障仍需目标环境测量。 |
| Next Phase | 验收独立故障域，以及负载下的全链路表现。 |

### Phase 6 · 固定 Tick 静态障碍

| 项 | 结果 |
|---|---|
| Completed | 单进程及真实多 Worker 的速度步进支持可选二维静态障碍。 |
| Code Changes | 共享点扫掠、Space 策略、持久拓扑几何、同 Cell 和跨区批量路径校验。 |
| Architecture Decisions | 静态规则在 World/Space 创建时固定。权威拓扑在写入事务中参与围栏。启用规则后旧版 Worker 不能兼容该拓扑记录。 |
| Test Results | 真实进程覆盖高速穿墙、跨界停止、正常移交、重启、旧版本拒绝、显式 Move 与持久计时器。 [实测](../benchmark/phase-6-motion-constraints.md) |
| Benchmark Results | 保留可重复的无遮挡短步进与候选扫描微基准。 |
| Known Limitations | 静态矩形和点实体。现有持久世界需要专门协议才能更换规则。 |
| Risks | 复杂地图需要额外空间索引，接近数值边界的判定使用有理数比较。 |
| Next Phase | 补充仍可本机执行的导航和容量验收。 |

### Phase 7 · 服务端绕障与显式 Hybrid

| 项 | 结果 |
|---|---|
| Completed | SLG 支持按目的地规划静态障碍绕行和改道。同一显式 Hybrid 持久世界验证 MMO 和 SLG 并行。 |
| Code Changes | 有界不可变可见图。使用已有权威计划持久化生成的途经点。保留原行军命令。 |
| Architecture Decisions | 规划保留地图半开坐标与闭合障碍。生成路径受既有计时器上限约束。 |
| Test Results | 本地验证绕行、精确路径和首个期限前改道。原生进程验证 Hybrid、跨区和到期日志。 [验收记录](../benchmark/phase-7-hybrid-navigation-and-coordinator.md) |
| Benchmark Results | 本轮不发布寻路吞吐或全链路容量结果。 |
| Known Limitations | 路径图仅覆盖静态矩形的有限候选点。持久 Hybrid 用同一固定周期发现到期事件。 |
| Risks | 动态障碍变更和区域独立节拍需要新的权威协议。 |
| Next Phase | 在有实际工作集的环境测量观察、导航与 Tick 组合成本。 |

### Phase 8 · Coordinator 进程重启

| 项 | 结果 |
|---|---|
| Completed | 原地址重启 HTTP Coordinator 并恢复独立 ID 高水位。停机时持久 Worker 继续执行跨区写入和 AOI。 |
| Code Changes | 补充独立进程故障测试，按配置设置 Coordinator 的隔离 ID 文件。 |
| Architecture Decisions | 去留由 etcd 权威与当前成员控制。Coordinator 的内存目录随进程消失。 |
| Test Results | 普通与子进程竞态测试通过。核对持久回执、Epoch、Fence、AOI 和原 Worker incarnation。 [实测](../benchmark/phase-7-hybrid-navigation-and-coordinator.md#coordinator-硬重启) |
| Benchmark Results | 记录故障行为与结果。 |
| Known Limitations | 同机进程故障。临时目录的旧路由需由相应运行模式重建。 |
| Risks | 独立故障域的延迟、RPO 和 RTO 需环境内验收。 |
| Next Phase | 验收分离故障域下的恢复目标。 |

### Phase 7 · 独立持久 Hybrid 节拍

| 项 | 结果 |
|---|---|
| Completed | 持久 Hybrid 可独立配置速度步和到期发现周期，保留默认兼容路径。 |
| Code Changes | 添加显式节拍配置、串行轮次、重新读取权威时的到期判定、事件计数、追踪及融合采样。 |
| Architecture Decisions | 当前实体上的到期任务先于新速度积分。其他实体的运动保持独立。两类轮次保留接管和在途迁移恢复。 |
| Test Results | 本机原生两个周期关系、旧默认、子进程竞态、过期 Fence 和计时器回放。 [记录](../benchmark/phase-7-independent-hybrid-cadence.md) |
| Benchmark Results | 默认和独立轮询各有一组本机样本低于 18 Hz，保留两个周期的实测速率与发压记录。 |
| Known Limitations | 两类轮次在同一 Worker 执行。区域独立运动频率仍未覆盖。 |
| Risks | 较快的全量轮询增加存储负载。事件发现与运动节拍的尾延迟受生产工作集影响。 |
| Next Phase | 在独立故障域确认实际峰值与事件延迟。 |

### Phase 9 · 持久 Hybrid 共用到期采样

| 项 | 结果 |
|---|---|
| Completed | 显式 Hybrid 可以在两个周期均到期时共用一次权威工作采样。 |
| Code Changes | 增加共用期限处理、可选 Worker 配置、一致节拍统计和容量工具选项。修复独立事件轮询的 OTLP 根 span。 |
| Architecture Decisions | 默认沿用独立轮询。共用轮次保留同一实体上到期事件和运动的顺序及原有权威围栏。 |
| Test Results | 原生验证到期回执、迁移、旧 Fence、独立周期和跨 Worker 追踪。保留普通、竞态及工具链证据。 [验收](../benchmark/phase-9-shared-hybrid-sampling.md) |
| Benchmark Results | 四 Worker 的同构建等量窗口观察到事件成功速率提高，两组运动速率均低于每 Worker 18 Hz。 |
| Known Limitations | 测量覆盖同机 Worker 与投票进程。两个执行周期共用一个 Worker。 |
| Risks | 真实定时事件密度和热点分布会影响两种轮次的尾延迟。 |
| Next Phase | 验收部署拓扑中的持续热点节拍及分离故障域恢复。 |

### Phase 9 · 持久 Worker 固定 Tick 相位试验

| 项 | 结果 |
|---|---|
| Completed | 实测错开 Tick 起点对阶段重叠和 MMO 容量的影响。 |
| Code Changes | 研究分支增加单节拍持久 Worker 的相位选项、容量对照选项、OTLP 接收和相位分析。 |
| Architecture Decisions | 实验以 UTC 周期边界确定首个 Tick，后续沿本地单调时钟。发布调度沿用现有路径。 |
| Test Results | 两个原生 Worker 核对实际相位、固定步长、跨区移交、旧 Fence 和唯一视图。竞态运行通过。 |
| Benchmark Results | 八 Worker 的两次错峰样本节拍均小幅提高，输入 P99 变化方向不同，四个窗口均低于每 Worker 18 Hz。 [试验与原始数据](../benchmark/phase-9-worker-tick-phase-results.md) |
| Known Limitations | 容量由同机三投票成员提供。追踪定位阶段重叠，覆盖单次四 Worker 诊断。 |
| Risks | 同机存储与 CPU 争用影响节拍。启动时各节点壁钟偏差会改变实测相位。 |
| Next Phase | 分离存储同步延迟与 Worker 调度开销并继续热点容量验收。 |

### Phase 9 · Linux WAL 介质与持久容量

| 项 | 结果 |
|---|---|
| Completed | 完成单机 Linux 容器内普通卷与 tmpfs WAL 的四轮等量对照，以及普通卷的多边界与集中热点长窗口。 |
| Code Changes | 容量工具增加可独立指定的临时 WAL 根，保留逐成员路径和清理顺序。附隔离容器夹具与证据校验器。 |
| Architecture Decisions | 两组共用 Btrfs 后端卷类型及原有同步路径。普通卷结果用于持久容量，tmpfs 用于同步开销归因。 |
| Test Results | WAL 路径及生命周期回归、Python 工具测试、Go 短竞态与静态检查通过。 |
| Benchmark Results | 5,000 实体的两组普通卷 120 秒窗口均通过 18 Hz，最慢 Worker 分别为 19.271 和 19.646 Hz。 [实测和复现](../benchmark/phase-9-wal-media-results.md) |
| Known Limitations | 三投票成员位于同一台机器的 Linux 环境。容量样本采用固定 Cell 布局。 |
| Risks | 目标部署的磁盘同步延迟、跨机投票和负载集中度需按实际故障域测量。 |
| Next Phase | 扩展 Linux 普通卷发压规模并核验带压恢复。 |

### Phase 9 · Linux 普通卷带压恢复

| 项 | 结果 |
|---|---|
| Completed | 在两个 5,000 实体、八 Worker 的 120 秒 MMO 场景中执行主 Worker SIGKILL，同时核对原 Gateway 会话、接管和持续发压。 |
| Code Changes | Gateway 将耗尽的内部路由重试映射为 503。增加隔离发压夹具、旧权威双路径写入验证和原始证据校验器。 |
| Architecture Decisions | 保留真实业务冲突和坏 ACK 的 409。故障区间使用同一 Linux 单调时钟。分别核算完整 Tick、同 Cell 运动确认和 Bot 请求。 |
| Test Results | 两组均验证 Epoch 递增、旧 Fence 拒写、原有回执保留、新输入仅由接班者确认和重复请求幂等。 |
| Benchmark Results | 多边界和集中热点的会话恢复上界分别为 4.501 秒和 4.964 秒。Bot 分别记录 19 和 95 个操作错误。 [实测和复现](../benchmark/phase-9-linux-loaded-recovery-results.md) |
| Known Limitations | 样本限于同一物理主机。故障源的邻接 Worker 继续提交本地运动，部分 Tick 的跨区移交失败。 |
| Risks | 失联目标的移交重试拖延邻接 Cell 的完整 Tick。备用容量、真实网络和磁盘延迟会影响恢复。 |
| Next Phase | 扩大本机容量档位，保留独立物理故障域验收。 |

### Phase 9 · Linux 普通卷 10,000 实体 MMO

| 项 | 结果 |
|---|---|
| Completed | 在八 Worker、三投票成员上执行三组 10,000 实体、1,000 玩家和 1,000 观察者的持久 MMO 窗口。 |
| Code Changes | 容量工具增加固定档位和显式临时配额。更新 Go 1.23、全库竞态与原生分布式回归证据。 |
| Architecture Decisions | 保留 120 秒、5 秒间距、18 Hz 与 250 ms 的门槛。单独控制历史保留和后端配额。 |
| Test Results | 全量普通、竞态、静态检查、最低工具链短测试和 75 个 Python 工具测试通过。 |
| Benchmark Results | 三组均低于门槛。两组 2 GiB 触发拒写，4 GiB 组无配额告警，最慢 Worker 仍为 12.616 Hz。 [原始观察和命令](../benchmark/phase-9-linux-10k-mmo.md) |
| Known Limitations | 本机三投票进程共享物理故障域。较大规模出现超时隙及未发请求。 |
| Risks | 热记录超出融合读取预算时需要多次串行读。默认历史增长可耗尽后端配额。 |
| Next Phase | 在隔离分支验证超过融合预算的同修订补读。 |

### Phase 9 · 热记录同修订补读

| 项 | 结果 |
|---|---|
| Completed | 在隔离分支实现有界补读。完成原生 etcd 快照、并发拓扑围栏测试和 10,000 实体复测。 |
| Code Changes | 增加按固定修订批读及大于 93 行时的融合补读。 |
| Architecture Decisions | 两次读取使用同一存储修订。写入继续比较当前权威，错误证明终止该轮采样。 |
| Test Results | 原生 etcd 覆盖删除、插入与压缩。权威和 Worker 的定向普通、竞态与静态检查通过。 |
| Benchmark Results | 最慢 Worker 为 12.690 Hz，低于门槛。采样耗时下降，发压超时隙增加。 [压力样本](../benchmark/phase-9-oversized-fused-work.md) |
| Known Limitations | 两组实发不同，只有单机单次对照。固定修订适用于同一集群实例。 |
| Risks | 活跃节点的运动批耗时继续占据 Tick 预算。 |
| Next Phase | 保留候选证据，隔离测量活跃 Worker 的多批运动提交。 |

### Phase 9 · Linux 并行运动批复测

| 项 | 结果 |
|---|---|
| Completed | 将既有可选并行批适配到当前 Worker，在同一 Linux 构建上执行串行与双批并行窗口。 |
| Code Changes | 隔离分支增加并行批启动选项、并行波次指标和有界汇合。 |
| Architecture Decisions | 同波实体集合不相交，每个事务独立校验权威。遇到不确定提交时保留独立结果。全部在途批次结束后才释放运动锁。 |
| Test Results | 真实 etcd 重复竞态用例验证提交成功后丢失确认、独立确认、取消及计时器顺序。发布版三个本机示例与六个模糊测试目标通过。 |
| Benchmark Results | 最慢 Worker 为 12.695 和 13.828 Hz。两组均中断末轮。 [压力样本](../benchmark/phase-9-linux-parallel-motion.md) |
| Known Limitations | 结果覆盖本机单次对照。实发量不同，发布版继续串行。 |
| Risks | 活跃 Worker 的 work sampling 和存储同步仍占据 Tick 预算。 |
| Next Phase | 继续定位工作采样与跨区负载下的延迟，独立物理故障域仍待验收。 |

### Phase 9 · 扩大单次融合读取预算

| 项 | 结果 |
|---|---|
| Completed | 隔离试验将 192 操作融合读取用于 10,000 实体 MMO 场景，完成原生验证与普通卷对照。 |
| Code Changes | 研究分支增加融合操作预算、临时 etcd 上限和逐 Worker 的融合使用计数。 |
| Architecture Decisions | 标记、热行和两个控制键来自同一线性一致事务。服务端拒绝或数据超出预算时按原分批读取。 |
| Test Results | 原生 etcd 验证服务端限制及扩大后的普通与修订提示读取。权威、Worker、协议的普通及竞态回归和 78 个 Python 测试通过。 |
| Benchmark Results | 最慢 Worker 从 13.684 Hz 变为 14.555 Hz。两组均中断末轮，保留实发差异与尾延迟。 [原始观察](../benchmark/phase-9-linux-wide-fused-work.md) |
| Known Limitations | 对照限于本机和单次试验。候选需要显式配置临时后端操作上限。 |
| Risks | 较宽读取增加事务请求量，运动阶段依然占用 Tick 预算。 |
| Next Phase | 验证复用同一 Tick 内多批已经确认的热行。 |

### Phase 9 · 跨运动批次的热行修订复用

| 项 | 结果 |
|---|---|
| Completed | 增加按 Tick 汇集运动确认的隔离候选，完成原生围栏测试和 Linux 容量对照。 |
| Code Changes | 研究分支增加有界收集器、按 Worker 实例隔离的发布令牌和固定供给试验开关。 |
| Architecture Decisions | 只采纳带实际提交修订的正向确认。按行核验当前存储修订，重复键和预算溢出后丢弃整轮提示。 |
| Test Results | 原生三投票成员竞态测试两轮均在乱序确认后核验 98 行，外部改写后复用 97 行并读到新版本。权威、Worker、协议与工具定向测试通过。 |
| Benchmark Results | 最慢 Worker 从 14.837 Hz 降至 13.833 Hz。两组均中断末轮，停留在研究分支。 [完整对照](../benchmark/phase-9-linux-tick-motion-hints.md) |
| Known Limitations | 仅一对本机样本。两组实际供给量不同。 |
| Risks | 更多命中会扩大证明比较和缓存处理的成本。当前计数无法界定单项成本。 |
| Next Phase | 扩大 SLG 本机三投票成员样本并核对摄像机和持久行军的实际供给。 |

### Phase 9 · Linux 三投票成员 SLG 固定供给

| 项 | 结果 |
|---|---|
| Completed | 完成普通卷 SLG 的 11,000 实体、5,000 摄像机固定供给，八 Worker 使用真实三投票成员。 |
| Code Changes | 增加 SLG 普通卷夹具和独立运行核验，保存未通过或遥测不完整的证据。 |
| Architecture Decisions | 从正式时间窗独立核验实际节拍，按固定回合核对摄像机 LOD 和行军收支。 |
| Test Results | 三个回合均完成，19,400 次应用操作和所有 Worker Tick 的错误均为零。 |
| Benchmark Results | 最慢成功 Tick 为 19.980 Hz，批量摄像机采集 P99 为 128.340 ms。 [完整结果](../benchmark/phase-9-linux-slg-capacity.md) |
| Known Limitations | 独立物理部署未验证。当前窗口缺少进程 CPU 和 RSS，批量采集分位数基于三个样本。 |
| Risks | 全部实体的单批投影重建和冷工作缓存上限会影响更大规模。 |
| Next Phase | 核验追加投影和有界冷缓存候选后试跑标准规模。 |

### Phase 9 · 追加投影与 SLG 标准档首轮建档

| 项 | 结果 |
|---|---|
| Completed | 核验单条新实体的追加投影及有界冷缓存。启动标准档并记录准备阶段降速。 |
| Code Changes | 研究构建可追加符合顺序的新实体投影及一条 Feed 变更，并支持 16,384 行冷缓存上限。 |
| Architecture Decisions | 公开切片只发布当前长度内的前缀，复制变更先核验身份、唯一性和序列。冷缓存仍按标记修订核验且限 16 MiB。 |
| Test Results | 普通、竞态及工具测试通过。记录读并发、水位、版本、超限和变更复制的专门用例。 |
| Benchmark Results | 单条追加微基准通过。标准档首次在建档 46,430 个实体后主动结束，保留验证过的准备窗口计数。 [原始证据](../benchmark/phase-9-linux-slg-setup.md) |
| Known Limitations | 标准档第一次尝试未进入正式发压。 |
| Risks | 反复扫描完整工作标记在本机 CPU 和存储共享环境占用大量准备阶段预算。 |
| Next Phase | 对同一目标规模尝试带完整集合证明的增量标记读取。 |

### Phase 9 · 标准 SLG 全量建档和标记顺序修复

| 项 | 结果 |
|---|---|
| Completed | 增量候选完成 110,000 实体建档并执行正式窗口，定位批量标记的键序缺陷。 |
| Code Changes | 增加事件 Worker 的有界增量标记读取、冷缓存配置和追加投影。解码增量后按数值 ID 排序。Bot 增加可选的有界行军发压和逐阶段记录。 |
| Architecture Decisions | 完整标记集合通过同修订计数和变化键证明。规范记录和权威更新仍使用存储修订及成员、拓扑围栏。 [ADR](../adr/0023-event-marker-delta.md) |
| Test Results | 定时器回归复现缺陷后通过。原生 etcd 和竞态覆盖不同位宽、截断、同数删增与旧成员。 全量普通和竞态测试、静态检查、模糊测试、示例、Go 1.23 定向回归及 89 项 Python 测试通过。 |
| Benchmark Results | 原构建在 180 秒内尝试 4,384 次行军，未完成整轮。17,630 个 Tick 失败和修复前的证据保留。 [标准档证据](../benchmark/phase-9-linux-slg-standard-results.md) |
| Known Limitations | 标准档的修复后节拍及实际行军供给仍待验证。 |
| Risks | 后端仍需处理计数和范围过滤。活跃行军增加实体精确读、事件和投影的负载。 |
| Next Phase | 使用修复构建在相同标准档复测，并核对有界发压的逐阶段结果。 |

### Phase 9 · 标准 SLG 排序修复复测

| 项 | 结果 |
|---|---|
| Completed | 修复构建完成 110,000 实体建档和一个完整的标准发压轮次。 |
| Code Changes | 本轮用已经提交的排序修复、有界 Bot 调度和进程遥测复测。 |
| Architecture Decisions | 按 Worker 成功节拍、Bot 固定供给和观察到的逾期行军分别核验。 |
| Test Results | 正式采样 Worker Tick 失败为零，增量尝试全部证明或回退。 |
| Benchmark Results | 首轮完成 10,000 次行军提交、10,000 次抵达轮询和 5,000 次摄像机投影。首轮耗时 146.647 秒，最慢 Worker 为 1.837 Hz。 [正式结果](../benchmark/phase-9-linux-slg-standard-corrected.md) |
| Known Limitations | 标准档只完成计划三轮中的一轮，次轮被窗口截止，未通过供给和 18 Hz 门槛。独立物理测试仍未执行。 |
| Risks | 标记回退、规范行读取和到期实体的提交分别占用大量 Worker 时间。 |
| Next Phase | 验证单条现有公开状态更新的发布成本。后续继续核验事件工作集、调度和引擎容量。 |

### Phase 9 · 单条公开投影更新对照

| 项 | 结果 |
|---|---|
| Completed | 验证公开投影增量更新的旧快照、Feed 历史和行军回执，完成同构建开启与关闭对照。 |
| Code Changes | 隔离候选在单条公开更新时二分定位，复制投影切片后提交一条已校验 Feed 变更。 |
| Architecture Decisions | 前态必须一致，序列和围栏先验证，其他情况走完整发布。 |
| Test Results | 定向和竞态测试各通过三轮。两组均完成三轮固定供给并通过节拍门槛，应用错误为零。 |
| Benchmark Results | 首轮 1,000 次行军提交从 2.876 秒变为 2.755 秒，微基准成本下降。 [对照与测试](../benchmark/phase-9-slg-single-projection-update.md) |
| Known Limitations | 中档容量仅一对样本，候选留在研究分支。 |
| Risks | 复制切片的成本随 Worker 投影大小增长。全尺寸主要 Worker 成本仍为工作采样与实体任务。 |
| Next Phase | 在同一存储修订显式证明预计迁出标记的缺席，复测完整回退比例。 |

### Phase 9 · 跨区迁出标记缺席证明

| 项 | 结果 |
|---|---|
| Completed | 原生跨区 SLG 抵达和 Linux 中档对照通过。 |
| Code Changes | 增加显式迁出探测及完整回读指标。 |
| Architecture Decisions | 确认移交提供候选，只有同修订精确键缺席才能移除，原有总数和权威校验仍应用。 |
| Test Results | 跨区抵达、复入、未知等量删增、探测上限及竞态通过。 发布树的全量普通、竞态、静态检查、模糊测试、示例、Go 1.23 定向回归和 89 项 Python 测试通过。 |
| Benchmark Results | 两组均完成三轮。完整回读由 1,030 次变为零，启用组证明 1,047 个候选键确实缺席。 [完整结果](../benchmark/phase-9-linux-event-marker-departures.md) |
| Known Limitations | 执行的是本机中档对照。110,000 实体与独立物理故障域仍需验证。 |
| Risks | 精确规范记录读取仍随事件负载增长，未知删除保留完整回退。 |
| Next Phase | 核验事件到期工作集和规范记录读取成本，保持现有供给与节拍门槛。 |

### Phase 9 · 实体创建守卫合并读取

| 项 | 结果 |
|---|---|
| Completed | 持久实体分配批读和原生 etcd 的逐请求对照完成。 |
| Code Changes | 合并成员、拓扑与 ID 高水位读取，沿用同一写入事务和独立行读回。 |
| Architecture Decisions | 读取快照提供写入 CAS 的预期版本，序列竞争后重新采样。旧适配器保留点读。 |
| Test Results | 定向普通和竞态测试覆盖守卫竞争、旧适配器、已提交通知丢失及幂等创建重放。 |
| Benchmark Results | 每次创建的总存储请求由 5 次降到 3 次。 [原生基准](../benchmark/phase-9-coherent-create-read.md) |
| Known Limitations | 单进程原生 etcd 微基准。全尺寸建档的效果待验证。 |
| Risks | 全局序列竞争和实际存储提交延迟仍影响并发建档。 |
| Next Phase | 继续验证标准 SLG 的正式供给和 Worker 工作集。 |

### Phase 9 · 可替换本地空间索引与 AOI 体积截面

| 项 | 结果 |
|---|---|
| Completed | Space 可配置 Real/Ghost 索引，新增 HexGrid。球体和视锥可在指定高度截取为普通兴趣区域。 |
| Code Changes | 工厂为各 Cell 创建独立索引，拓扑变更在发布前建立新索引。增加向外舍入的保守候选框和精确截面过滤。 |
| Architecture Decisions | 分区、实体和 Mesh 仍使用 XY。精确截面在候选过滤执行，默认分桶保留 Grid。 |
| Test Results | 随机 HexGrid 查询对照、失败拓扑回滚、跨 Cell Ghost、极端几何和竞态通过。真实双 Worker 查询返回截面内两端实体，剔除仅位于候选矩形内的实体。 |
| Benchmark Results | 同组闭矩形查询无额外分配，保留 Grid 和 HexGrid 各自耗时。 [索引对照](../benchmark/phase-9-local-hex-grid.md) |
| Known Limitations | 索引工厂由 Go 代码选择。体积截面用于平面世界，模拟坐标为 XY。 |
| Risks | 大查询或超出快速分桶范围会扫描有限点集。体积精确过滤的成本随候选数增长。 |
| Next Phase | 继续标准 SLG 容量和部署故障域验证。 |

### Phase 9 · 标准 SLG 迁出证明

| 项 | 结果 |
|---|---|
| Completed | 标准 110,000 实体建档完成，迁出探测进入正式窗口。 |
| Code Changes | 本轮使用已提交的事件增量索引、迁出缺席探测和有界供给工具。 |
| Architecture Decisions | 同一存储修订核对迁出键缺席、当前完整标记计数、成员与布局。 |
| Test Results | 正式窗口 Worker Tick 失败为零，3,740 次标记增量尝试均有完整性证明。 |
| Benchmark Results | 迁出探测 7,284 次且全量回读为零。最慢成功 Tick 2.418 Hz。 [标准档证据](../benchmark/phase-9-linux-slg-standard-departures.md) |
| Known Limitations | 三个计划轮次只完成一轮，容量及供给仍未达标。独立物理故障域待验证。 |
| Risks | 规范记录读取与实体任务仍主导 Worker 成本。 |
| Next Phase | 固定中档负载下隔离验证 V3 定时器缓存和到期跨区移交缩短路径。 |

### Phase 9 · 负载报告围栏与 Hybrid 事件压力

| 项 | 结果 |
|---|---|
| Completed | 自动平衡使用带成员实例及拓扑修订的负载报告。独立 Hybrid 事件轮次进入压力判断。 |
| Code Changes | 新增内部 V4 报告和初次拓扑提交围栏。保留 V3 诊断接口和手动变更语义。 |
| Architecture Decisions | 选中的分裂或合并成员参与首次 CAS，已持久化的拓扑恢复沿用原阶段围栏。个别轮次共用一次执行，取运动和事件压力的较大值。 |
| Test Results | 普通及竞态覆盖旧实例、相同公开布局的存储修订变更、低待办数的高事件成本，以及真实 etcd 和双 Worker 的备用 Cell 分裂。 |
| Benchmark Results | 本轮为正确性验收。 |
| Known Limitations | V4 报告包括采样时间。相同实例及布局停 Tick 时，仍可保留最后一次采样。 |
| Risks | 混合版本部署时，自动规划等待活动 Worker 都支持 V4。 |
| Next Phase | 验证同一备用 Cell 的多个故障域候选均进入评分。 |

### Phase 9 · 持久 SLG 定时器工作缓存

| 项 | 结果 |
|---|---|
| Completed | V3 命名空间切换、定时器复用和跨区到期执行均有原生证据。 |
| Code Changes | 工作索引在已核对的相同 Marker 修订复用定时器行。保留原实体写入、Epoch 与收据围栏。 |
| Architecture Decisions | 离线回填后发布 V3，环境内所有 Worker 使用同一 V3 配置。到期执行刷新当前规范行。 |
| Test Results | 定向普通、竞态、V2 到 V3 的在途行军接管和跨区单次结算通过。 |
| Benchmark Results | Linux 中档两组均通过固定供给。规范读取键从 3,403,519 降至 1,665,638。 [容量对照](../benchmark/phase-9-event-timer-work-cache.md) |
| Known Limitations | V3 需要停旧 Worker 和旧版管理进程后切换。标准档改善尚未测量。 |
| Risks | 缓存命中依赖工作集容量，达到预算时保留精确读取。 |
| Next Phase | 复测持久到期任务的跨区移交耗时，随后验证标准档组合配置。 |

### Phase 9 · 到期行军直接准备移交

| 项 | 结果 |
|---|---|
| Completed | 持久 EventDriven Worker 的到期跨 Cell 移交支持直接准备与原路恢复。 |
| Code Changes | 首次事务核对首个到期任务、权威和既有防重记录后写入 Transferring。 |
| Architecture Decisions | 目标准备和权威提交继续使用现有阶段与围栏。 |
| Test Results | 普通和竞态覆盖定时器变化、过期实例、提交前后丢响应。真实 etcd 与独立 Worker 确认只结算一次。 |
| Benchmark Results | 1,047 次移交的平均耗时从 38.757 ms 变为 28.127 ms。两组均通过中档供给及节拍。 [对照结果](../benchmark/phase-9-direct-event-timer-transfer.md) |
| Known Limitations | 仅显式开启的持久 EventDriven Worker 使用该路径。 |
| Risks | 乘以标准实体规模后的并发存储开销需实测。 |
| Next Phase | 验收定时器缓存、直接准备与正式入口的组合配置。 |

### Phase 9 · 同 Cell 备用节点故障域选择

| 项 | 结果 |
|---|---|
| Completed | 每个可用备节点独立参与拆分目的地决策。 |
| Code Changes | 拆分计划记录选定的目标 Worker 与 Zone，首次提交比较负载报告者与目标成员。 |
| Architecture Decisions | 根据配置的跨 Zone 代价评分，同分按 Cell 和 Node 标识确定次序。 |
| Test Results | 普通和竞态覆盖换代、真实 V4 报告及 CAS 失败后保持原权威。原生 etcd 的备节点拆分回归通过。 |
| Benchmark Results | 本轮为正确性验收。 |
| Known Limitations | 测试使用符号 Zone，本地机器只提供一个物理故障域。 |
| Risks | 独立故障域的网络与恢复开销仍需部署环境验证。 |
| Next Phase | 核验最终组合，并保留独立物理环境的验收入口。 |

### Phase 9 · 持久事件组合验收

| 项 | 结果 |
|---|---|
| Completed | 同一发布构建验证 V3 工作缓存、到期行军直接移交和备用节点选择。 |
| Code Changes | 合入定时器索引、正常迁移中的定时器快速准备、回执恢复、新增运行时诊断和备用节点围栏。 |
| Architecture Decisions | V3 和到期快速准备默认关闭。升级 V3 时先停全部旧写者及旧版管理进程。该路径沿用原子成员、拓扑和记录比较。 |
| Test Results | 首次普通全量测试复现新拓扑未采样时的重复合并请求错误。修复后普通、竞态、静态检查、示例、Go 1.23 定向测试及 94 项 Python 测试通过。 [复现与复测](../benchmark/phase-9-event-timer-combined-native.txt) |
| Benchmark Results | 两项优化各有独立中档对照和原生证据。 [定时器读取](../benchmark/phase-9-event-timer-work-cache.md) · [移交准备](../benchmark/phase-9-direct-event-timer-transfer.md) |
| Known Limitations | 中档实验各自切换单项配置。标准档组合和独立物理部署仍需验证。 |
| Risks | V3 的读取证明依赖命名空间中所有写者遵守标记契约。组合设置需要另行核验标准档供给、Worker 节拍和事件积压。 |
| Next Phase | 记录标准档组合运行，并定位仍需从存储读取的迁移终态行。 |

### Phase 9 · 均衡报告有效期

| 项 | 结果 |
|---|---|
| Completed | 调度只使用有效期内的来源证明负载，新拓扑未完成首轮采样时保持待定。 |
| Code Changes | Worker 用单调时钟记录采样，协调者在规划和提交前核验活动成员的报告区间。 |
| Architecture Decisions | 最新实体成本采样的有效期由配置节拍约束。有效期只影响新规划，已接纳计划按原权威围栏恢复。 [负载契约](../architecture/load-balancing.md) |
| Test Results | 本地普通和竞态覆盖过期、未来报告、同一实例和固定时间戳。五项原生拓扑用例均通过普通和竞态，包括合并、分批拆分、备用接管和 etcd Leader 退出。组合构建的六项模糊目标通过。 [原生日志](../benchmark/phase-9-measured-load-freshness-native.txt) · [模糊日志](../benchmark/phase-9-event-timer-combined-fuzz.txt) |
| Benchmark Results | 本轮为正确性验收。 |
| Known Limitations | 自动均衡依赖活动 Worker 近期完成采样，并容忍最多约定的时钟偏差。 |
| Risks | 报告不再更新的故障可能延迟下一次自动变更。已提交计划继续恢复。 |
| Next Phase | 核验标准 SLG 下到期任务和读取的相对成本。 |

### Phase 9 · 行军计划权威入口

| 项 | 结果 |
|---|---|
| Completed | Mesh Runtime 优先向刚读取到的已配置权威入口提交原行军计划。 |
| Code Changes | 复用现有的有界实体路由提示与原入口回退。 |
| Architecture Decisions | 路由提示只改变尝试顺序。权威 Worker 继续验证计划版本、Epoch、Fence、拓扑与原回执。 |
| Test Results | Profile 普通和竞态测试各重复通过三次。真实 etcd 和 Worker 的改道及重启、跨区到期、导航与回执复查均通过普通和竞态；路由回归逐字节验证回退重放。 |
| Benchmark Results | 本轮记录路径和正确性。 |
| Known Limitations | 提示在现有缓存有效期内且目标属于配置入口列表时可被使用。 |
| Risks | 提示失效会增加一次入口尝试，原路由重试继续生效。 |
| Next Phase | 用本机正式窗口测量提交、工作读和到期移交。 |

### Phase 9 · 标准 SLG 组合容量

| 项 | 结果 |
|---|---|
| Completed | 本机建档 110,000 实体并完成正式 180 秒窗口。 |
| Code Changes | 新增终态、静止、无计时器的规范行精确读取计数，保留实际构建提交。 |
| Architecture Decisions | 该统计每次读取，不改变缓存许可或规范记录的写入。 |
| Test Results | 窗口内 Worker Tick 失败为零，标记尝试全部获得同修订证明。 |
| Benchmark Results | 最慢 Worker 为 3.216 Hz。735,518 个返回值中 713,643 次命中终态静止记录。 [标准档](../benchmark/phase-9-linux-slg-standard-combined.md) |
| Known Limitations | 固定供给完成三轮中的一轮，频率低于 18 Hz。物理节点未运行。 |
| Risks | 实体任务和 Bot 行军提交仍有显著延迟。终态静止行的 marker 写入契约需要新版本。 |
| Next Phase | 分别验证终态缓存、标记 Watch 和权威移交事务的改进。 |

### Phase 9 · etcd Leader 线性读优先

| 项 | 结果 |
|---|---|
| Completed | 本机三成员验证实际选举与少数派拒读，完成 Linux 10,000 实体 MMO 对照。 |
| Code Changes | Worker 生命周期管理有界状态探测，新增端点读顺序和当前提示指标。 |
| Architecture Decisions | 近期同任期多数派见证决定首个查询端点。现有持久写入、围栏和未知结果确认继续应用。 |
| Test Results | 普通及竞态覆盖当前任期、退回轮询、超时、取消、真实选举和已配置端点验证。 |
| Benchmark Results | 启用组发满计划输入，最慢成功节拍由 11.249 Hz 到 12.040 Hz，仍低于 18 Hz。 [同构建对照](../benchmark/phase-9-etcd-leader-read-preference.md) |
| Known Limitations | 可选配置验证三个运行中的投票端点。容量证据来自一对本机样本。 |
| Risks | 读取集中到 Leader 时，存储提交尾延迟、网络和 Leader 资源需要部署环境测量。 |
| Next Phase | 继续分离 SLG 持久行军计划提交和移交阶段的成本。 |

### Phase 9 · 从 Ready 直接提交对照

| 项 | 结果 |
|---|---|
| Completed | 验证同一构建内的 Ready 直接提交开关及真实移交恢复。 |
| Code Changes | 候选与开关保留在独立研究分支。 |
| Architecture Decisions | 已持久化 Ready 和原始计时器命令证明是提交条件。现有 CAS 继续更新唯一权威、状态和回执。 |
| Test Results | 定向、竞态与原生租约到期测试通过。 |
| Benchmark Results | 两组均通过中档验收，逐实体移交均值由 26.604 ms 到 39.763 ms。 [完整数据](../benchmark/phase-9-event-timer-ready-contrast.md) |
| Known Limitations | 单对本机样本，启用样本首轮行军提交也变慢。 |
| Risks | 移交阶段变化与共享存储排队需要重复实测。 |
| Next Phase | 核验能够独立减少完整读取和创建成本的候选。 |

### Phase 9 · 事件工作标记 Watch

| 项 | 结果 |
|---|---|
| Completed | 本机原生 etcd 验证进度证明和端点故障恢复，Linux 八 Worker 中档通过固定供给。 |
| Code Changes | 增加 Worker 绑定的有界 Watch 游标、线性控制键核验、断连回退和按窗口的 Watch 指标。 |
| Architecture Decisions | 固定完整初态与显式进度证明当前集合，权威写入沿用规范行 CAS。存储集群标识改变后停止采样。 |
| Test Results | 定向原生与竞态测试覆盖静默前缀、压缩、断连、跨 Worker 迁出和三投票成员故障。 |
| Benchmark Results | 两组均完成三轮。八 Worker 标记阶段均值的中位数由 2.578 ms 到 1.274 ms。 [对照证据](../benchmark/phase-9-event-marker-watch.md) |
| Known Limitations | 默认关闭。标准档、跨机代理和独立物理故障域仍待验证。 |
| Risks | 不兼容双向流的代理可触发重建和增量回退。 |
| Next Phase | 合并通过验证的事件采样优化，复测标准 SLG。 |

### Phase 9 · V4 已结算行缓存

| 项 | 结果 |
|---|---|
| Completed | 离线 V3→V4 升级、完整中档对照和 Watch 组合竞态验证。 |
| Code Changes | 原子回填及准入版本、已结算行复用、终态写入标记与采样指标。 |
| Architecture Decisions | 终态记录保留原有内容，当前实例只在完整标记证明下复用并独立复制返回状态。 |
| Test Results | 旧实例拒写、V3 准入拒绝、原截止时间匹配、单次结算和原生 Watch 迁出证明通过。 |
| Benchmark Results | 中档两组通过固定供给及节拍门槛，精确规范键读取减少 99.636184%，已用两种方式验证。 [完整证据](../benchmark/phase-9-event-settled-work-cache.md) |
| Known Limitations | 默认关闭。V4 上线需停止全部旧版写者，标准档及物理节点仍待测。 |
| Risks | 变更终态行会更新标记，缓存保留完整迁移数据并计入已有预算。 |
| Next Phase | 组合正式标准档测量，关注到期任务和行军提交。 |

### Phase 9 · SLG 锚点计划提交

| 项 | 结果 |
|---|---|
| Completed | 接通可选持久本地入口，验证 V4 与 Watch 组合和中档供给。 |
| Code Changes | 复用一次规范批读取，增加锚点、回执与成员及拓扑检查，暴露提交结果指标。 |
| Architecture Decisions | 投影位置仅作提示，规范行及围栏决定资格，未知结果可用原 ID 查证。 |
| Test Results | 定向普通、竞态及真实 etcd 组合通过，含权威、到期跨区和来源 Watch 迁出。 |
| Benchmark Results | 中档首轮相同 1,000 个计划从 2.539 s 至 1.894 s，两组完整三轮。全窗 P99 为 37.053 ms 与 39.605 ms。 [数据](../benchmark/phase-9-event-anchored-plans.md) |
| Known Limitations | 默认关闭。跨区和失效锚点走原入口。标准档全链路待验证。 |
| Risks | 行军与提交尾延迟仍受存储并发与实际工作集限制。 |
| Next Phase | 复测标准档固定供给、尾延迟和实际成功节拍。 |

### Phase 9 · 交互验收与 Ready 合批

| 项 | 结果 |
|---|---|
| Completed | 两 Profile 示例展示跨 Cell 交互，真实 etcd 和独立 Worker 验证 SLG 目标权威及单条持久结算。 |
| Code Changes | 增加 MMO 及 SLG 示例的交互与结果断言。Ready 合批保存在本地研究分支。 |
| Architecture Decisions | 示例通过现有 Profile 和权威命令提交。Ready 合批仍以规范记录、现有移交与回执完成结算。 |
| Test Results | 两例与绕行变体执行成功。原生竞态覆盖 SLG 跨节点结算、丢失合批确认和原迁移恢复。 |
| Benchmark Results | 两组中档均通过，启用组观察到一个双实体 Ready 批次。 [对照](../benchmark/phase-9-event-ready-batch.md) |
| Known Limitations | SLG 交互采用单目标权威，合批整链路收益仍待证实。 |
| Risks | 稀疏到期任务形成同目标批次的机会有限。 |
| Next Phase | 验证标准 SLG 组合和节点生命周期。 |

### Phase 5 补充 · 线上 Worker 生命周期

| 项 | 结果 |
|---|---|
| Completed | 持久 Worker 新增、挂接、拓扑接管、排空、注销与永久退役。退役覆盖动态和预配置 NodeID。 |
| Code Changes | 新增管理接口、持久预留记录、启动读取、拓扑成员约束与退役围栏。 |
| Architecture Decisions | Cell 和 Zone 随动态预留固化。退役时比较拓扑、当前成员、几何计划与备用接管，持久围栏覆盖旧准入。 |
| Test Results | 真实 etcd 与原生竞态 Worker 验证动态第三节点拆分与排空、两种退役、旧进程拒绝和有历史 Zone 的拓扑重放。定向测试覆盖丢响应与并发。 [原始结果](../benchmark/phase-5-durable-node-lifecycle-native.txt) |
| Benchmark Results | 生命周期以正确性和原生运维闭环为验收。 |
| Known Limitations | 自动均衡与自动备用接管仍使用预配置候选。动态节点使用手动版本化拓扑入口。 |
| Risks | 多主机运维与独立故障域验收需要对应部署环境。 |
| Next Phase | 持续复测存储、容量与持久运行时。 |

### Phase 9 · 标准 SLG 三项组合复测

| 项 | 结果 |
|---|---|
| Completed | 本机八 Worker 与三投票成员完成 110,000 实体建档及正式窗口。 |
| Code Changes | 归档 V4、Watch、锚点入口组合的实测和原始数据哈希。 |
| Architecture Decisions | 保留带验证的增量回退、正式窗口的固定供给预算，以及独立 Worker 节拍判定。 |
| Test Results | 9,298 次逐实体移交和 Worker Tick 均记录零失败。Bot 第三轮截止时记录 8 个应用错误。 |
| Benchmark Results | 规范键读取 36,335 次。首轮相同 10,000 次提交用时 88.958 s。最慢成功 Tick 为 3.054 Hz。 [完整结果](../benchmark/phase-9-linux-slg-standard-v4-watch.md) |
| Known Limitations | 中断时仅完成两轮。18 Hz 与固定供给未通过。 |
| Risks | 满负载下实体任务开销和 Watch 回退限制节拍，物理节点的独立资源与网络仍待实测。 |
| Next Phase | 核对到期任务分区、交接事务与完整状态投影的成本。 |

### Phase 9 · MMO 运动确认守卫

| 项 | 结果 |
|---|---|
| Completed | 可选持久速度守卫减少持锁读取，保留原回执和未知结果语义。 |
| Code Changes | 增加有界确认记录缓存、精确 CAS 和证明及持锁指标。 |
| Architecture Decisions | 只有完整规范写入的有效确认能证明记录。成员、拓扑、版本和回执仍由同事务比较。 |
| Test Results | 普通、竞态与真实 etcd Worker 验证已确认命中、过期、围栏竞争、未知结果及回执重放。 |
| Benchmark Results | 两组最慢成功 Tick 为 11.936 Hz 和 12.549 Hz。启用组发满计划输入。 [数据与复现](../benchmark/phase-9-mmo-motion-ack-velocity.md) |
| Known Limitations | 功能默认关闭。两组未完成全部固定轮次，18 Hz 仍待达到。 |
| Risks | 存储采样和运动提交仍消耗节拍预算，独立物理节点需实测。 |
| Next Phase | 验证当前组合回归与独立物理部署。 |

### Phase 9 · Worker 自动边界 Ghost

| 项 | 结果 |
|---|---|
| Completed | 可选持久 Worker 自动边界快照、差量与清理，保留网关消费覆盖范围内的结果。 |
| Code Changes | 加入边界区域选择、受限刷新协程、供应租约、完整范围与实例验证、查询命中及失败指标。 |
| Architecture Decisions | 远端公开影像使用独立租约缓存，规范投影和实体写入继续由原权威路径管理。 |
| Test Results | 原生普通与竞态验证先于观察建立 Ghost、实际网关命中、差量、移除、拓扑换主、进程换代和退出释放。 [日志](../benchmark/phase-9-worker-boundary-ghosts-native.txt) |
| Benchmark Results | 本轮使用真实本机进程验证行为。 |
| Known Limitations | 默认关闭。保留读取适用于完全覆盖的普通矩形，受刷新及容量限制。 |
| Risks | 活跃邻域增加副本内存和供应带宽。容量及跨机实测尚缺。 |
| Next Phase | 执行当前组合的全库回归。 |

### Phase 9 · 最终本机组合回归

| 项 | 结果 |
|---|---|
| Completed | 当前引擎组合完成本机全库、真实进程与工具测试。 |
| Code Changes | 归档精确源码版本、构建与自动测试输出。 |
| Architecture Decisions | 边界 Ghost、运动确认守卫与事件缓存保持独立的显式开关。 |
| Test Results | 普通、竞态、静态检查、示例、模糊测试和最低 Go 版本构建通过。 [原始日志](../benchmark/phase-9-composed-release-verify.txt) |
| Benchmark Results | 保留两类正式窗口的实际供给和未通过结论。 [标准 SLG](../benchmark/phase-9-linux-slg-standard-v4-watch.md) · [10,000 实体 MMO](../benchmark/phase-9-mmo-motion-ack-velocity.md) |
| Known Limitations | 标准容量门槛及独立物理节点条件仍待通过。 |
| Risks | 实体任务与持久运动写入限制本机节拍，生产恢复目标需测量。 |
| Next Phase | 容量复测与物理部署验收。 |

### Phase 9 · 定时器移交的只读激活

| 项 | 结果 |
|---|---|
| Completed | 持久 EventDriven 到期移交支持可选的目标只读激活。 |
| Code Changes | 目标根据已提交记录、当前成员及拓扑发布投影，保留明确缺路由时的旧 Worker 激活。 |
| Architecture Decisions | Committed 是权威和结算的线性化点，目标发布可由严格只读证明恢复。 [ADR](../adr/0028-read-only-timer-activation.md) |
| Test Results | 真实 etcd、独立 Worker、竞态 Worker 和丢确认用例通过。 |
| Benchmark Results | 中档两组各完成 1,048 次移交，耗时均值从 27.949 ms 降至 25.164 ms。已用两种方式验证。 [原始证据](../benchmark/phase-9-event-read-only-activation.md) |
| Known Limitations | 标准档容量和独立物理节点仍待验收。 |
| Risks | 高密度到期仍经过逐实体准备、Ready、提交和发布。 |
| Next Phase | 验证期限调度与并行库存刷新。 |

### Phase 9 · 持久期限索引

| 项 | 结果 |
|---|---|
| Completed | EventDriven Worker 可按到期与恢复索引调度，并独立加载完整投影。 |
| Code Changes | 事务维护 V5 次级索引及写入围栏。带修订的窗口读取、进程内有界游标、按原 ID 恢复和稀疏指标均已接入。 |
| Architecture Decisions | 离线激活、分离期限轮次与完整库存。 [ADR](../adr/0027-event-deadline-work.md) |
| Test Results | 纯分类与编解码、索引回填中断、边界更替、过时提名、真实独立竞态 Worker 和丢 Commit 应答后恢复通过。 |
| Benchmark Results | 11,000 实体两组均通过固定供给与 18 Hz；采样时间减少，逐实体移交耗时增加。 [实测](../benchmark/phase-9-event-deadline-linux.md) |
| Known Limitations | 仅适用于持久 EventDriven。当前固定 18 Hz 与标准档生产容量仍需各自验收。 |
| Risks | V5 增加计时器与迁移索引写入。需要停写升级。到期并发密度及逐实体移交耗时仍限制峰值。 |
| Next Phase | 标准档验证时区分到期采样、实体任务和完整投影的负载。 |

### Phase 9 · 期限调度和只读激活的标准 SLG

| 项 | 结果 |
|---|---|
| Completed | 110,000 实体验证跨八个 Worker 的三轮固定供给。 |
| Code Changes | 归档脚本、源码版本、正式窗口及独立验收证据。 |
| Architecture Decisions | 候选、投影、业务交付和节拍分别测量。 |
| Test Results | 精确组合通过原生竞态回归和 Go 静态检查。 |
| Benchmark Results | 固定供给通过，最慢成功 Tick 为 10.026 Hz，18 Hz 未通过。 [标准档实测](../benchmark/phase-9-linux-slg-standard-deadline.md) |
| Known Limitations | 正式窗口仍有 Ready 超时；物理多机验收待执行。 |
| Risks | 逐实体移交成本限制热点处理。 |
| Next Phase | 对比明确按目标成组的到期移交。 |

### Phase 9 · 进程内权威归属与空间归属

| 项 | 结果 |
|---|---|
| Completed | 内核支持独立的空间 Cell、权威 Cell 和可注入的选择策略。 |
| Code Changes | 更新移交、查询、Ghost、拓扑预备与带围栏的本地命令入口。 |
| Architecture Decisions | 默认行为保持空间归属决定权威。可选策略可显式转移或保留权威。 [ADR](../adr/0029-local-ownership-policy.md) |
| Test Results | 内核及两个 Profile 的普通与竞态测试通过。 |
| Benchmark Results | 变更以行为和并发语义验证。 |
| Known Limitations | 独立权威策略适用于进程内 Space。 |
| Risks | 持久模式需验证空间目录与权威围栏共同演进。 |
| Next Phase | 验证规范行、空间索引及发布的持久契约。 |

### Phase 9 · 跨权威读条件结算

| 项 | 结果 |
|---|---|
| Completed | MMO 本地结算和可选持久结算将攻击者观察纳入目标提交边界。 |
| Code Changes | 加入类型化锚点、目标事务和严格 Gateway 启动参数。 |
| Architecture Decisions | 写入单目标状态及回执，原锚点和原命令随操作 ID 重放。 [ADR](../adr/0030-cross-authority-conditioned-settlement.md) |
| Test Results | 原生 etcd、独立 Gateway 和两 Worker 的竞态用例通过。另验证丢成功响应、拒绝过期围栏及旧 Worker 兼容。 |
| Benchmark Results | 低频结算路径通过功能与故障验收，未进入运动压测。 |
| Known Limitations | 持久模式需启用严格选项。Gateway 进程的重启仍需持久会话意图。 |
| Risks | 高频移动可能使读取锚点失效。相同操作 ID 继续验证原意图。 |
| Next Phase | 保留原生跨权威回归，并以生产场景评估拒绝率与时延。 |

### Phase 9 · 容量前沿与主线组合

| 项 | 结果 |
|---|---|
| Completed | 主线组合完成全库与原生进程回归，标准 SLG 标量路径完成固定供给。 |
| Code Changes | 提交可选读条件结算、持久归属读取及运维查询。宽事务、到期合批及期限流水线保留可复现的研究提交。 |
| Architecture Decisions | 主线沿用 V5 标量调度和原 MMO 事务上限。流水线候选保留独立窗口、背压及结算观测结果。 |
| Test Results | 普通、竞态、静态检查、示例、Python 工具、模糊测试及 Go 1.23.0 构建通过。 [全库验证](../benchmark/phase-9-v5-placement-settlement-composed.txt) |
| Benchmark Results | 标准档流水线只完成 1/3 轮，最慢 Worker 为 8.015946 Hz。中档两组通过 18 Hz 和固定供给。 [容量结果](../benchmark/phase-9-slg-deadline-pipeline-standard.md) |
| Known Limitations | 独立物理节点、生产 RPO/RTO、严格标准档节拍与持久独立写权路由仍待验收。 |
| Risks | 在途任务重读和窗口背压增加结算延迟。当前数据来自单机容器中的独立进程。 |
| Next Phase | 将在途去重移到规范行读取之前作为独立调度试验，并以固定供给、实际工作量和尾延迟验证。多故障域验收需授权测试环境。 |

### Phase 9 · 有界调度读取与空间目录试验

| 项 | 结果 |
|---|---|
| Completed | 最新 Compose 存储分区复跑通过。读前去重和持久空间目录原型完成原生验证。 |
| Code Changes | 独立研究提交保留读前预留筛选及有界空间候选目录。 |
| Architecture Decisions | 期限索引保留原始标记分页和成员、拓扑证明。空间目录仅提供重新校验的候选。 |
| Test Results | 原生 etcd 验证截留 Ready、去重后单次结算，以及空间目录分页、迁移与删除。 [Compose 复跑](../benchmark/phase-9-compose-partition-results.md) |
| Benchmark Results | 读前去重标准档完成 2/3 轮，最慢 Worker 为 8.731939 Hz。 [容量结果](../benchmark/phase-9-slg-deadline-selective-standard.md) |
| Known Limitations | 两项原型保留研究分支。持久独立权威需要贯穿全部写入口的模式围栏和空间目录。 |
| Risks | 高密度期限场景仍遇到窗口与执行槽限制。单机结果无法给出独立故障域的生产 RPO/RTO。 |
| Next Phase | 验证持久模式写者围栏并在授权环境内执行物理故障域的容量与恢复验收。 |

### Phase 9 · 固定布局持久独立权威

| 项 | 结果 |
|---|---|
| Completed | 新持久世界可以在位置跨 Cell 后保留权威，按实际位置提供跨节点 AOI。 |
| Code Changes | 模式标记加入持久写事务，规范记录保留原格式。单次引导事务安装模式和布局。运动、命令、定时器、恢复及复制按独立归属处理。 |
| Architecture Decisions | 固定布局使用全部权威供应者。规范状态、成员和模式围栏继续在权威路径比较。 [ADR](../adr/0031-durable-sticky-ownership.md) |
| Test Results | 原生 Worker、Gateway 和 etcd 竞态验收覆盖跨界查询、供应租约共享、Worker 换代及旧写拒绝。旧版二进制在注册前拒绝启动。SLG 原生复测覆盖期限索引单次结算、保留观察、授权和 Chunk 聚合。 [验证日志](../benchmark/phase-9-durable-sticky-native.txt) |
| Benchmark Results | 当前验证功能、兼容性及竞态行为。 |
| Known Limitations | 固定布局最多 16 个 Cell。独立模式的空间目录选路、动态边界和备用节点接管仍待实现。 |
| Risks | 查询可用性依赖所有权威供应者，布局越大请求分发成本越高。 |
| Next Phase | 验证位置保持的显式权威转移，以及实体写事务内的空间目录维护。 |

### Phase 9 · 持久独立权威的显式移交

| 项 | 结果 |
|---|---|
| Completed | 管理员可跨已分配 Worker 迁移实体权威，位置、状态版本和定时器保持原值。 |
| Code Changes | 增加管理入口、权威路由和专用 Ready 握手，复用原子移交及终态记录。 |
| Architecture Decisions | 规范行与终态编码保持兼容。独立移交使用保留的存储 ID，以请求内容和源 Epoch 核对重放。 [协议](../protocols/authority-offload.md) |
| Test Results | 原生竞态测试覆盖丢回复、反向移交后重放、几何外接管、旧写隔离和对端缺少新协议。 [组合复测](../benchmark/phase-9-durable-sticky-native.txt) |
| Benchmark Results | 当前验证权威行为及回归兼容性。 |
| Known Limitations | 固定布局中的已分配 Worker 可以接收显式移交。自动移交、独立空间目录和备用节点待验收。 |
| Risks | 跨 Worker AOI 查询依赖全部权威供应者的可用性。 |
| Next Phase | 验证同 Cell 备用接管，并对期限投影做相同构建的本机容量对照。 |

### Phase 9 · 持久独立权威的备用接管

| 项 | 结果 |
|---|---|
| Completed | 固定布局的独立世界支持基于租约的同 Cell 备用接管。重新接管按权威归属处理已跨出其空间 Cell 的实体。 |
| Code Changes | 持久模式描述符固定初始布局及接管名单。分阶段接管和发布复用原接管协议，保留几何版本。 |
| Architecture Decisions | 备用名单和初始布局在新世界引导时锁定。接管只更新路由版本及受影响实体的 Epoch 和 Fence。 [接管契约](../architecture/sticky-standby-storage.md) |
| Test Results | 原生 etcd 验证阶段写入前后故障、备用改派、结果不明及回执延续。独立 Worker 验证真实租约到期、旧实例隔离、跨区 AOI 与定时器执行。 [复测日志](../benchmark/phase-9-durable-sticky-standby.txt) |
| Benchmark Results | 本机故障用例验证状态与路由连续性。 |
| Known Limitations | 带备用名单的模式适用于新命名空间。动态几何及空间目录路由待实现。 |
| Risks | 全供应者查询在故障期间可能暂时不可用。生产多故障域及 RPO/RTO 待验收。 |
| Next Phase | 核对几何边界变化的无迁移发布及事务维护的空间目录，并压测 V5 投影分页。 |

### Phase 9 · 独立权威的空间目录与边界试验

| 项 | 结果 |
|---|---|
| Completed | 空间目录与同权威矩形边界两个 Store 原型保存在本地研究分支。 |
| Code Changes | `research/sticky-spatial-membership` 原子维护规范行及成员键。 `research/sticky-boundary-publication` 以拓扑和回执事务发布边界。 |
| Architecture Decisions | 原型使用专用的新命名空间。目录读取证明单个存储修订上的覆盖，边界编辑等待在途移交结束。 |
| Test Results | 原生 etcd 验证成员目录生命周期和边界发布应答丢失。最终成员目录预算修改通过有界批次定向回归。 [证据](../benchmark/phase-9-sticky-boundary-membership-research.txt) |
| Benchmark Results | 这两个原型的端到端性能与容量待测。 |
| Known Limitations | 边界原型目前只支持 CellID、权威和世界范围不变的矩形调整。空间目录和 Worker 复制修订证明的组合仍待实现。 |
| Risks | 目录落后的供应者投影可能遗漏当前实体。在证明有效前继续访问全部供应者。 |
| Next Phase | 验证动态边界的 Worker、AOI 及 Chunk 路由，继续验证空间候选的完整投影。 |

### Phase 9 · V5 稀疏分页投影

| 项 | 结果 |
|---|---|
| Completed | 中档 SLG 从同一构建完成平面及分页投影对照。 |
| Code Changes | 研究分支提供可选的不可变投影页，稀疏更新复用未触碰的页，复制 Feed 发布增量。 |
| Architecture Decisions | 完整库存继续使用原路径。分页候选的适用性由稳定供给和实际节拍衡量。 |
| Test Results | 原生竞态测试覆盖期限索引、真实跨 Cell 移交、规范回执以及分页修改。 |
| Benchmark Results | 两组完成 3/3 轮并通过 18 Hz。发布均值中位数下降 55.810751%，最慢成功节拍下降 0.788746%。数据已用两种方式验证。 [对照结果](../benchmark/phase-9-slg-paged-projection-medium.md) |
| Known Limitations | 本机单组串行对照。标准档及多物理节点待测。 |
| Risks | 局部发布开销下降与端到端节拍可能有不同变化。 |
| Next Phase | 验证独立权威在标准 SLG 工作负载下的行为和容量。 |

### Phase 9 · 独立权威的矩形边界发布

| 项 | 结果 |
|---|---|
| Completed | 新世界可选用保留权威分配的矩形边界调整。 |
| Code Changes | Worker 根据新模式打开持久存储，管理接口提交边界和回执，复制使用更新后的版本。 |
| Architecture Decisions | 发布比较旧布局、成员和在途移交凭证。权威映射保持稳定，每个命名空间同一时刻允许一个显式移交。 [协议](../architecture/sticky-boundary-edit.md) |
| Test Results | 原生竞态测试验证实际 Worker 查询、旧拓扑复制拒绝、Chunk 数据和按新边界创建。定向 Store 回归和静态检查通过。 [证据](../benchmark/phase-9-sticky-boundary-membership-research.txt) |
| Benchmark Results | 当前验证变更正确性。 |
| Known Limitations | 该模式支持现有矩形边界调整。Cell 拆合、备用接管组合和空间目录换代待实现。 |
| Risks | 在途移交需要先有合法终态，才能发布边界。 |
| Next Phase | 验证更大范围的独立布局操作，以及新的标准 SLG 容量窗口。 |

### Phase 9 · 固定独立权威的标准 SLG

| 项 | 结果 |
|---|---|
| Completed | 本机标准 SLG 的固定供给和 18 Hz 节拍通过。 |
| Code Changes | 压测工具将独立权威模式写入 Worker 配置、进程清单和校验报告。 |
| Architecture Decisions | 标准窗使用固定布局的独立权威。行军跨区沿用原权威与期限定时器。 |
| Test Results | 正式窗 Worker Tick 和 Bot 均无失败。匹配的原生回归覆盖真实权威围栏与 SLG 单次结算。 |
| Benchmark Results | 建档 110,000 实体，完成 3/3 轮，最慢成功 Tick 为 19.847426 Hz。数据已用两种方式验证。 [标准档结果](../benchmark/phase-9-slg-standard-sticky.md) |
| Known Limitations | 数据来自单机容器。窗结束时还有 3,586 支在途行军。 |
| Risks | 物理故障域的带载表现和恢复时间仍需复测。 |
| Next Phase | 复测标准 MMO 和独立物理节点部署。 |

### Phase 9 · 标准 MMO 的权威策略对照

| 项 | 结果 |
|---|---|
| Completed | 同一构建完成空间跟随和固定独立权威对照。 |
| Code Changes | 压测工具将策略绑定到标准 MMO 配置与日志，独立校验正式窗口的持久运动及移交计数。 |
| Architecture Decisions | 两种权威策略通过显式配置选择。默认仍按位置跟随权威。 |
| Test Results | 两组均完成 24/24 轮和 24,000 次输入，Worker Tick 与 Bot 错误均为零。全量 Python 工具测试通过。 |
| Benchmark Results | 最慢成功 Tick 为 13.020910 Hz 和 17.494647 Hz，均低于 18 Hz。数据已用两种方式验证。 [实测](../benchmark/phase-9-mmo-sticky-pair.md) |
| Known Limitations | 实测为单次本机串行对照，固定独立组输入 P99.9 上升。 |
| Risks | 单机容量会受本地投票成员调度和存储尾延迟影响，物理故障域与生产恢复目标待验收。 |
| Next Phase | 验证固定独立模式的标记读取成本及动态边界与备用接管的组合。 |

### Phase 9 · 独立权威的边界与备用接管组合

| 项 | 结果 |
|---|---|
| Completed | 专用新命名空间可以同时启用矩形边界调整与同 Cell 备用接管。 |
| Code Changes | 增加独立模式标记与拓扑封套，复用已有备用续接、权威围栏及几何发布事务。 |
| Architecture Decisions | 边界发布同时推进几何和路由版本，备用接管推进路由版本。准备中的旧移交可释放匹配的在途键，保留已 Ready 目标的合法恢复路径。 [组合契约](../architecture/sticky-geometry-standby.md) |
| Test Results | 原生 etcd 丢回复、真实 Worker 进程故障、重开接管、旧权威拒写和跨 Cell AOI 验证通过。全库多进程、短竞态、Go 1.23 构建及静态检查通过。 [原始验证输出](../benchmark/phase-9-sticky-combined-standby.txt) |
| Benchmark Results | 单机标准 MMO Watch 对照两组均完成计划，仍低于 18 Hz。该候选保留在研究分支。 [正式窗口](../benchmark/phase-9-mmo-sticky-watch.md) |
| Known Limitations | 联合模式使用固定 Cell 集合和单个在途显式移交。 |
| Risks | 多物理故障域恢复及发行阶段 RPO/RTO 仍需实测。 |
| Next Phase | 执行位置跟随与独立权威的带载备用接管对照，以及保持规范结果校验的 10,000 实体标记增量对照。 |

### Phase 9 · 两种权威策略的带载备用接管

| 项 | 结果 |
|---|---|
| Completed | 原生 Linux 容器对照通过。对同源构建分别执行空间跟随和固定独立权威的本机带载接管。 |
| Code Changes | 本机夹具记录权威、空间、成员、定时器与持久回执的独立见证。旧验收模式与远程工具参数保持兼容。 |
| Architecture Decisions | 验收使用原 Gateway 会话和同 Cell 租约接管。定时器保留初始截止时间，并在新 Epoch 一次结算。 |
| Test Results | 两组真实强制终止 Worker，验证原会话、旧权威拒绝、定时器回执和存活节点的运动继续，并记录整个窗口的应用错误。定向原生、工具竞态和 Python 测试通过。 |
| Benchmark Results | 两组均完成 24 轮和 6,144 次输入。会话恢复观测上界分别为 4.464406 秒和 4.355713 秒。数据已用两种方式验证。 [双组实测](../benchmark/phase-9-linux-loaded-sticky-standby.md) |
| Known Limitations | 本机单次对照。两组使用不同的持久探测实体位置，均保留配置相同的背景负载。 |
| Risks | 物理网络、存储故障域和生产 RTO 需实测。 |
| Next Phase | 对照标准 MMO 的有界标记增量，保留本机与物理部署的独立验收记录。 |

### Phase 9 · 固定独立 MMO 的标记增量

| 项 | 结果 |
|---|---|
| Completed | 标准 10,000 实体负载完成两次对照，其中一次反序。 |
| Code Changes | 本地研究分支加入选择性的标记范围增量证明和对应核验工具。 |
| Architecture Decisions | 标记清单有缺失或增量超预算时完整回读。规范行及提交围栏沿用现有路径。 |
| Test Results | 原生 etcd 验证显式移交同时增删相同数量的工作项时回退，以及旧权威拒写。 |
| Benchmark Results | 增量两组都通过固定供给。最慢 Worker 分别为 18.794145 Hz 和 17.990125 Hz。基线两组各一轮超时隙。数据已用两种方式验证。 [对照结果](../benchmark/phase-9-mmo-sticky-marker-delta.md) |
| Known Limitations | 18 Hz 通过结果目前只出现在一个窗口。 |
| Risks | 持久增量基线须证明存储集群身份连续。仍需独立物理故障域实测。 |
| Next Phase | 对启用集群身份检查的路径运行原生回归和同负载容量检查。 |

### Phase 9 · 标记证明的集群身份校验

| 项 | 结果 |
|---|---|
| Completed | 补强超出融合预算的独立权威标记采样。基线、增量及精确读取使用同一集群身份。 |
| Code Changes | 复用现有 etcd 响应头及读取事务。身份变化令原采样和待用拓扑证明失效。 |
| Architecture Decisions | 发行环境仍使用离线恢复。集群身份标记只用于判定读取证据的连续性。 |
| Test Results | 真实 etcd 竞态、混合集群头、分页压缩重开、规范行修订回退和 Go 1.23.0 检查通过。 [验证输出](../benchmark/phase-9-mmo-sticky-cluster-guard.txt) |
| Benchmark Results | 三组全部按时，零应用错误。增量、基线、增量最慢 Worker 分别为 18.007376 Hz、16.099068 Hz 和 17.579348 Hz。数据已用两种方式验证。 [对照结果](../benchmark/phase-9-mmo-sticky-cluster-guard.md) |
| Known Limitations | 两次增量仅一次达到 18 Hz。候选保留研究分支。 |
| Risks | 单机存储调度和请求尾延迟影响稳定节拍。多物理故障域仍待验收。 |
| Next Phase | 验证把部分规范行读取纳入已有标记增量事务的收益。 |

### Phase 9 · 持久独立 MMO 的规范行预读

| 项 | 结果 |
|---|---|
| Completed | 独立权威固定或混合模拟具备带集群身份校验的标记增量和有界规范行预读。 |
| Code Changes | 使用已有增量事务预读热行，增加工作标记证明与实际复用计数，补充运行和校验入口。 |
| Architecture Decisions | 仅在完整的当前标记集合与集群身份已证明时采用预读。后续读取当值成员与拓扑，写入检查规范版本及围栏。 [ADR](../adr/0033-identified-sticky-canonical-prefetch.md) |
| Test Results | 原生 etcd 竞态覆盖等量增删后回退、过期权威拒写及晚到的成员变化。全库多进程、短竞态、最低 Go 版本构建、静态检查和工具测试通过。 [日志](../benchmark/phase-9-mmo-sticky-marker-prefetch.txt) |
| Benchmark Results | 10,000 实体配置的两个预读窗均完成 24/24 轮与 24,000 次输入，最慢成功 Tick 分别为 18.824383 Hz 和 18.161851 Hz，输入错误与 Tick 失败为零。数据已用两种方式验证。 [实测](../benchmark/phase-9-mmo-sticky-marker-prefetch.md) |
| Known Limitations | 启用预读的样本来自一台机器，固定独立权威限定固定 Cell 集合。 |
| Risks | 批量观察尾延迟随窗口变化。生产容量与多故障域 RPO/RTO 尚待授权环境验收。 |
| Next Phase | 核验独立物理节点部署、部署目标的固定供给及故障恢复。 |

### Phase 9 · 接管与移交证据复核

| 项 | 结果 |
|---|---|
| Completed | Gateway 接管记录可离线复核。稳定发压可选存储回执核验。 |
| Code Changes | Gateway 采集许可前 Worker 实例、测试玩家原会话帧和持久回执。新增 `verify_gateway_recovery.py`。稳定发压在提交前后读取同一个精确命令键。 |
| Architecture Decisions | 用原始单调时钟和回执验证同一次演练。命名空间、操作者故障记录和物理主机证据分别绑定到实际部署。 |
| Test Results | 三成员 etcd 原生竞态验证会话恢复、备用实例和原命令重放。真实双 Worker 回环验证 MMO 和 SLG 回执。 [原始记录与复核](../benchmark/phase-9-operator-acceptance.md#原始回执与离线复核) |
| Benchmark Results | 本机三成员原生演练和八 Worker 带负载故障演练的客户端恢复上界分别为 4331.352375 ms 和 3958.310424 ms。数据已用两种方式验证。 [实测](../benchmark/phase-9-operator-acceptance.md#原始回执与离线复核) |
| Known Limitations | 回环数据仅覆盖本机。回执保留量按指定测试输入统计。 |
| Risks | 物理主机、故障动作和生产 RPO/RTO 需现场证据。 |
| Next Phase | 在授权的独立物理环境执行同样的验收。 |

### Phase 9 · 灾难恢复的快照回执对账

| 项 | 结果 |
|---|---|
| Completed | 可采集和对账快照恢复前后的已确认命令。 |
| Code Changes | `worldctl inspect-receipts` 在一次带集群身份的读取中查询多个实体的精确回执。离线工具逐条验证切点归属。 |
| Architecture Decisions | 按原始快照修订划分回执。读取独立于实体和活动拓扑，方便在 Worker 启动之前核验。 |
| Test Results | 两组本机三成员原生竞态覆盖标准备份脚本、恢复后修订号提升、跨实体回执及快照后新建实体。 [原始运行证据](../benchmark/phase-9-checkpoint-receipt-reconciliation.json) |
| Benchmark Results | 普通样本保留 2 条回执、切点后缺失 2 条。带 revision bump 的样本保留 3 条、切点后缺失 3 条。数据已用两种方式验证。 |
| Known Limitations | 对账覆盖显式选择的回执。生产时间窗口及全量业务效果需部署观测。 |
| Risks | 恢复时需维持旧集群隔离，并保留属于同次备份的外部证据。 |
| Next Phase | 使用独立故障域恢复实际部署快照并记录现场指标。 |

### Phase 9 · 多主机原生 TLS 部署

| 项 | 结果 |
|---|---|
| Completed | 提供分主机 Linux systemd 单元、配置样本和启动步骤。 |
| Code Changes | Worker 和 Gateway 的 API 与运维端口支持 HTTPS。Worker、`worldctl` 及验收工具支持存储 mTLS。 |
| Architecture Decisions | 存储和 Mesh 使用独立信任和连接池。证书在启动时加载。 [ADR](../adr/0034-native-deployment-tls.md) |
| Test Results | 本机三个真实 etcd 成员的 mTLS、两 Worker 的跨 Cell 移交、leader 硬停后原 Gateway 会话和回执均通过。 [原生回归](../benchmark/phase-9-native-multihost-tls.md) |
| Benchmark Results | 本次验收覆盖功能、凭据边界和故障恢复。 |
| Known Limitations | 本机验收使用回环地址与临时证书。 |
| Risks | 生产证书、网络策略及独立故障域仍需站点验证。 |
| Next Phase | 在授权物理主机部署这些配置并采集发布验收证据。 |

### Phase 9 · 原生 TLS 连续故障中的备用接管

| 项 | 结果 |
|---|---|
| Completed | 使用已交付的部署样本完成 mTLS 存储选主后的备用 Worker 接管。 |
| Code Changes | 扩展原生 TLS 夹具启动预配备用实例，同一 HTTPS Gateway 会话连续经历存储 leader 与活动 Worker 硬停。 |
| Architecture Decisions | 接管由存活多数派发布，保留西区几何并替换实体 Epoch 与 Fence。 |
| Test Results | 原生竞态与最低 Go 版本通过。核对备用实例、原会话序号、旧围栏拒写、回执保留、重放和持久计时器。 |
| Benchmark Results | 三轮本机竞态的客户端恢复上界为 2.545353334–3.780259333 秒。时间已用两种方式验证。 [原始证据](../benchmark/phase-9-native-tls-standby.json) |
| Known Limitations | 结果覆盖本机独立进程及单个客户端会话。 |
| Risks | 实际故障域、站点网络和工作负载会影响恢复时间。 |
| Next Phase | 在授权的独立物理主机复现并记录现场恢复目标。 |

### Phase 9 · 独立 Linux 网络命名空间的原生 TLS

| 项 | 结果 |
|---|---|
| Completed | 本机内部网桥的八个 Linux 网络命名空间验证独立地址、DNS 证书、跨地址 Raft 和 Gateway 会话接管。 |
| Code Changes | 增加复用生产配置的容器夹具、精确 TLS 探针和 CI 入口。 |
| Architecture Decisions | 按流量角色签发临时证书。容器启动沿用仓库服务单元的参数，按内核命名空间和 Docker 网络双重核验。 |
| Test Results | 三轮跨 Cell 移交、etcd leader 硬停后重新选主、活动 Worker 硬停后的原会话恢复、持久回执与重放核验通过。Python 单测与 Go 短竞态通过。 |
| Benchmark Results | 三轮原会话恢复观测上界为 5.375523032–8.286379837 秒，含探测源 Worker 不可达的等待。时间及回执已用两种方式验证。 [实测证据](../benchmark/phase-9-tls-distinct-network-results.md) |
| Known Limitations | 三轮样本在同一物理宿主，GitHub Actions 托管执行待远端运行。每请求 1 秒的先导运行在选主后准备会话时超时。 |
| Risks | 站点 DNS、网络路径、Host 级故障、真实负载和证书策略影响恢复行为。 |
| Next Phase | 在受授权的独立物理故障域运行稳定负载及故障演练，记录现场 RPO/RTO。 |

### Phase 9 · 原生 mTLS 的快照离线恢复

| 项 | 结果 |
|---|---|
| Completed | 使用真实备份脚本，在源进程全部退出后经新的 mTLS 多数派恢复世界并确认新写入。 |
| Code Changes | 增加双网桥恢复验收、受信凭据核验和精确回执探针，接入已有的原生 TLS CI 作业。 |
| Architecture Decisions | 恢复侧使用同一 World 和 Space、新存储集群与信任根。Worker 启动前读取切点证据并预留源端实体 ID。 |
| Test Results | 两轮本机容器恢复。每轮旧凭据被拒绝，切点内回执保留，切点后回执缺失。替换 Worker 提升保留实体 Epoch，并确认新的跨 Cell 写入。 |
| Benchmark Results | 最后一个源进程退出至确认新写入为 3.739985542–4.289203792 秒。时间和回执已用两种方式验证。 [结果与证据](../benchmark/phase-9-tls-checkpoint-results.md) |
| Known Limitations | 快照在本机复制和恢复，使用轻量见证负载。托管 CI 实际执行待验证。 |
| Risks | 异地取回、主机和介质替换、生产 DNS 与证书切换会增加实际恢复时间。 |
| Next Phase | 在独立物理故障域验证异地备份取回、正式带载与生产 RPO/RTO。 |

### Phase 9 · 原生 TLS 带载备用接管

| 项 | 结果 |
|---|---|
| Completed | 在分地址 TLS 部署及实际 MMO 带载期间实现同 Cell 备用接管，原 Gateway 会话恢复。 |
| Code Changes | 新增双向跨界的 Bot 选项、容器带载驱动、离线验证和 CI 入口。 |
| Architecture Decisions | 绑定源进程的原始 HTTPS 指标、故障许可、真实进程退出和 Bot 正式窗口，仅从确切的时隙上限计算阶段成功输入下界。 |
| Test Results | 两档原会话、回执及重放验证通过。初次单向发压未观测到西区运动实体，故障门槛阻止硬停。 |
| Benchmark Results | 5,000 实体档完整发出 6,144 次输入、应用错误为零，512 实体档记录 34 个全窗口应用错误。两档恢复观测上界分别为 5.516929957 秒与 5.561732370 秒。数据已用两种方式验证。 [原始证据](../benchmark/phase-9-tls-loaded-results.md) |
| Known Limitations | 本机只有两个活动 Worker，恢复观察覆盖一个 Gateway 会话。托管 CI 待实际执行。 |
| Risks | 应用错误受故障瞬间、源连接探测和工作负载分布影响。独立网络与磁盘故障域仍需现场验证。 |
| Next Phase | 在获授权的物理主机以目标规模重复发压及故障演练，记录现场恢复指标。 |

### Phase 9 · 独立权威的 Cell 拆分与排空合并

| 项 | 结果 |
|---|---|
| Completed | 新命名空间支持显式矩形拆分、临时增加 Worker、排空合并和节点退役。 |
| Code Changes | 增加 `durable_sticky_resize`、独立模式记录、矩形布局校验及合并排空证明。 |
| Architecture Decisions | 保留存活实体权威。合并按移除 Node 的工作索引确认排空，创建序列、索引版本、空移交槽及移交屏障均受 CAS 校验。 |
| Test Results | 原生 etcd 覆盖拆合、Chunk、回执、重启及拆分后的备用接管。故障注入验证并发出生、移交槽竞争和索引换代。全库短竞态及静态检查通过。 |
| Benchmark Results | 保留实际功能与一致性验收日志。 [原生证据](../benchmark/phase-9-sticky-cell-resize.md) |
| Known Limitations | 独立权威按显式计划拆合，扩出的 Cell 通过同 NodeID 重启恢复。配置备用名单仍基于初始 Cell。 |
| Risks | 持续创建或移交会导致排空证明保守冲突。真实负载下的发布延迟及物理故障域待测。 |
| Next Phase | 在设计负载及独立物理故障域重复验证，评估独立权威的自动规划。 |

### Phase 9 · 独立权威的实测负载调度

| 项 | 结果 |
|---|---|
| Completed | 新命名空间按实测负载拆分及合并。已有实体权威可自动迁入子 Cell，合并前迁出。 |
| Code Changes | 增加测量规划、持久调度游标、迁入及创建围栏、拓扑进度及取消。 |
| Architecture Decisions | 拆分原子发布几何、回执和持久任务。合并先守住待移除权威的入口，确认工作索引为空后发布几何。 |
| Test Results | 原生多 Worker 验证自动拆分、真实权威转移、调度器进程重启及排空合并。竞态回归验证进程换代、丢回执、创建与迁入竞争和旧围栏拒绝。 |
| Benchmark Results | 标准 MMO 的两轮本机正式窗口均通过固定供给及 18 Hz。 [发布复验](../benchmark/phase-9-mmo-release-recheck.md) · [一致性验收](../benchmark/phase-9-sticky-measured-balance.md) |
| Known Limitations | 每个命名空间逐个执行标量移交。动态 Cell 重启沿用原 NodeID。 |
| Risks | 待移除 Worker 的入站请求暂缓。热点吞吐、排空恢复及物理故障域需在正式工作负载下验证。 |
| Next Phase | 在实际部署配置下复核持续工作负载、物理故障域及应用尾延迟。 |

### Phase 9 · 持续容量与在途调度者故障

| 项 | 结果 |
|---|---|
| Completed | 发布可复现的标准 MMO 长窗驱动与严格离线核验。完成独立调度者在排空占用移交槽时硬停的真实进程验收。 |
| Code Changes | 增加显式持续时间、分段节拍复算和原生租约接管回归。 |
| Architecture Decisions | 保留原固定供给及成功 Tick 门槛。用精确迁移槽、调度租约和原 ChangeID 验证故障恢复。 |
| Test Results | Python 单元、全库短竞态和定向原生子进程竞态通过。正常业务命令在被阻住的移交窗口中仍可提交。 [进程证据](../benchmark/phase-9-sticky-measured-balance.md#在途排空中的调度器硬停) |
| Benchmark Results | 两次十分钟标准 MMO 均未通过固定供给及节拍。保留 30 秒的样本其后端文件峰值更低，长窗仍降速。 [原始结果](../benchmark/phase-9-mmo-soak.md) |
| Known Limitations | 数据来自同一台主机的两个串行样本。调度者故障用例的 etcd 保持在线。 |
| Risks | 运动采样与提交在长窗同时变慢。现场故障域、生产恢复目标和持续容量仍需验证。 |
| Next Phase | 减少每 Tick 持久写入及 MVCC 版本开销，按同一套长窗门槛复测。 |

### Phase 9 · 固定独立权威的紧凑运动页

| 项 | 结果 |
|---|---|
| Completed | 新命名空间可采用有界持久运动页。普通命令、计时器、显式迁移及恢复继续提交完整状态。 |
| Code Changes | 增加格式引导、运动页编解码、基行和页的同快照合成、工作索引物理比较证明和固定供给对照工具。 |
| Architecture Decisions | 固定拓扑与模式一起引导。纯运动只更新相应页。权威 CAS 比较基行和页，任何完整状态提交都会使旧覆盖失效。 [架构](../architecture/compact-motion-storage.md) · [ADR](../adr/0037-compact-motion-authority.md) |
| Test Results | 真实 etcd 覆盖同页单写、竞争拒绝和提交后丢回执。双 Worker 原生竞态覆盖跨区 AOI、命令路由、硬停恢复、显式移交及旧二进制拒绝。全库短竞态、静态检查、Go 1.23.0 构建和 Python 工具测试通过。 |
| Benchmark Results | 同一构建两组十分钟对照均未通过固定供给和 18 Hz 门槛。紧凑页组的单副本 PUT 速率实测下降 90.054763%。 [长窗数据](../benchmark/phase-9-compact-motion-soak.md) |
| Known Limitations | 限固定 Sticky 独立布局的新命名空间。拓扑变更、备用接管、格式升级和历史失效条目清理仍待接入。 |
| Risks | 同页共享修订可放大并发标量冲突。页合成及 MVCC 成本需通过持续负载判断。 |
| Next Phase | 已复测分页、标记增量和合批余量。合批构建满足短窗固定供给，17.611908 Hz 仍低于门槛。继续减少输入占用和存储压力。 [短窗数据](../benchmark/phase-9-compact-motion-tuning.md) |

速度输入复用同一份精确读取及 CAS 围栏。标准 120 秒窗口通过。60 秒 MVCC 保留组的十分钟窗口未通过。改为 30 秒后在同一构建完成 120/120 轮，最慢 Worker 为 18.005820 Hz。最后一分钟低于全窗阈值。 [短窗和长窗复验](../benchmark/phase-9-compact-velocity-capacity.md)

### Phase 9 · 紧凑运动存储的带载备用接管

| 项 | 结果 |
|---|---|
| Completed | 固定独立权威的紧凑页支持租约备用，接管保留原 Gateway 会话、跨区 AOI 和原计时器。 |
| Code Changes | 增加独立持久模式、接管下的同快照运动页合成、诊断入口及带载工具选项。 |
| Architecture Decisions | 同 Cell 备用名单与几何固定。每批暂存物化最新完整状态，路由发布切换权威可用性。 [ADR](../adr/0038-compact-motion-standby.md) |
| Test Results | 三成员原生进程验证硬停、发布前冻结、发布确认丢失、原会话续用和旧写拒绝。Linux 普通卷离线复核通过，计时器保留原截止时间且结算回执唯一。 |
| Benchmark Results | 5,000 实体样本完成 24/24 轮和 6,144 次输入。记录 12 个应用错误，原会话恢复观测上界为 4.061545537 秒。结果已用两种方式验证。 [验证记录](../benchmark/phase-9-compact-motion-standby.md) |
| Known Limitations | 紧凑备用接管使用固定几何。带载证据来自一台主机及一次故障。 |
| Risks | 混合操作的阶段写入预算、长时间历史运动页占用及跨物理故障域恢复仍需验证。 |
| Next Phase | 复核长窗节拍及持久页保留，使用获授权的独立故障域验收主机级故障。 |

### Phase 9 · 紧凑运动页的离线灾难恢复

| 项 | 结果 |
|---|---|
| Completed | 在独立恢复集群从快照取回仅存在于运动页的最新位置和版本。 |
| Code Changes | 紧凑模式支持 `worldctl` 预留实体 ID。已满足的预留请求仍对序列及模式执行原子比较。 |
| Architecture Decisions | 使用同一快照保留物理基行、运动页及切点回执。新 Worker 在新围栏下从已恢复的逻辑状态推进。 |
| Test Results | 普通及子进程竞态测试均通过。验证三成员新集群、revision bump、切点前后回执、只读预留重试、避免 ID 重用和原计时器一次结算。 [原生证据](../benchmark/phase-9-compact-motion-checkpoint.md) |
| Benchmark Results | 本样本验证一致性和恢复流程，未以带载条件测量 RTO。 |
| Known Limitations | 本机固定紧凑布局。已发布过备用接管的紧凑布局仍缺单独的离线恢复样本。 |
| Risks | 恢复依赖独立端点、新集群身份及提前隔离旧写者。异地取回和生产时间目标待现场验收。 |
| Next Phase | 复核 etcd 批次压缩与长窗稳定性，保留物理多节点及独立故障域的验收入口。 |

### Phase 9 · 十分钟压缩批量复测

| 项 | 结果 |
|---|---|
| Completed | 使用两个同构建的 Linux 普通卷长窗口，对照默认 etcd 批量与 250 批量。 |
| Code Changes | 每投票成员采集数据库批次暂停、索引压缩暂停及数据库压缩总耗时，核验器保留全窗和分钟切片。 |
| Architecture Decisions | 保留全窗节拍和发压门槛，压缩直方图用于诊断。 |
| Test Results | 指标采集和旧证据兼容通过工具测试，两个长窗口保留真实失败。 |
| Benchmark Results | 默认组最慢为 18.267550 Hz，其中一轮超出时隙。250 组最慢为 15.936688 Hz，21 轮超出时隙。两组应用错误均为 0。数据已用两种方式验证。 [实测](../benchmark/phase-9-compact-motion-compaction-batch.md) |
| Known Limitations | 两组各一个串行样本，宿主机和物理存储共享。 |
| Risks | 本机长窗节拍对存储和运动锁竞争敏感。现场容量及尾延迟仍需实际部署证据。 |
| Next Phase | 按部署环境核对持续节拍与独立故障域。 |

### Phase 9 · 双主机部署与整组故障验收

| 项 | 结果 |
|---|---|
| Completed | 生成 Mac 与 Windows 的独立 Compose 部署，完成本机双地址链路及三组容器整组硬停验收。 |
| Code Changes | 增加隔离部署生成器、组级故障验收、证书与拓扑单测及 CI 入口。 |
| Architecture Decisions | 测试世界使用独立 mTLS、可达地址和私有数据目录。记录应用层整组故障与真实物理宿主故障的证据。 |
| Test Results | 普通布局完成跨 Compose 移交。紧凑布局完成原 Gateway 会话恢复。三组分别失去 Leader 和活动 Worker 后，经剩余多数派提交新值且保留已确认回执。Python 工具、部署工具和全库短竞态通过。 [双配置实测](../benchmark/phase-9-two-host-compose-local.md) · [整组实测](../benchmark/phase-9-container-host-loss.md) |
| Benchmark Results | 15 秒历史保留组低于全窗节拍。30 秒复测通过全窗节拍及轮次启动延迟，仍有一轮超出时隙。 [30 秒复测](../benchmark/phase-9-compact-motion-retention-30-recheck.md) |
| Known Limitations | 新部署配置和故障样本在单物理宿主验证。Gateway 位于逻辑故障组之外。 |
| Risks | 实际双机 LAN 路径、目标环境容量与多物理故障域中的恢复指标仍需现场验证。 |
| Next Phase | 在两台授权且可达的物理主机复验跨机移交和一侧整机接管，使用独立发压端对照。 |

### Phase 9 · Windows 独立发压与物理双机预检

| 项 | 结果 |
|---|---|
| Completed | 修复 Windows OpenSSH 私钥权限，完成跨主机发压及容器网络预检。 |
| Code Changes | 新增验收记录。 |
| Architecture Decisions | 使用 Windows 原生 Bot、Mac 原生 Worker 和本机 etcd 验证独立发压。 |
| Test Results | 小规模容量预检通过。Windows 来宾的 etcd 通过 Raft 发布成员信息，宿主机 HTTPS 就绪入口可达。 |
| Benchmark Results | 完整容量复测完成 39／120 轮，最慢 Worker 为 4.408578 Hz。数据已用两种方式验证。 [实测](../benchmark/phase-9-windows-ssh-capacity.md) |
| Known Limitations | Mac 容器和 Windows 来宾访问 Windows 宿主机发布的 etcd 入口超时。 |
| Risks | 原生存储与 SSH 转发同时变化，各自的性能影响仍待量化。 |
| Next Phase | 建立两机容器双向可达的测试网络，按同一 Linux 卷配置比较独立发压。 |

### Phase 9 · 双物理主机 NAT 接管与持续容量复测

| 项 | 结果 |
|---|---|
| Completed | 使用两台物理主机验证跨机观察、按位置移交及 Windows 容器组退出后的原 Gateway 会话恢复。 |
| Code Changes | 新增独立 NAT 转发配置、Compose 内部路由、TLS 断流识别、租约续期的端点时限分配及紧凑运动页确认复用。 |
| Architecture Decisions | Windows 测试虚机保持 NAT。Mac 端保留两个 etcd 投票成员。NAT 测试使用 9 秒成员租约和端到端 TLS。 |
| Test Results | 双机回执保留和接管通过。调优后的双机 MMO 严格节拍验收通过。Go 短测、竞态、静态检查与 Python 验收工具测试通过。分布式包分组复跑的 98 个顶层测试通过，依赖旧版二进制的可选子用例跳过。 |
| Benchmark Results | 双机恢复观测上界为 13.974941821 秒。双机最慢 Worker 为 19.121988 Hz。十分钟基行提示试验的最慢 Worker 为 15.623882 Hz。Windows ext4 完整窗口的最慢 Worker 为 10.108831 Hz。两组均未达到容量门槛。 [实际测试](../benchmark/phase-9-two-host-nat-recheck.md) |
| Known Limitations | 注入的是 Windows 容器组故障。目标长窗容量尚未通过。 |
| Risks | 读样本、运动事务及存储尾延迟仍会影响节拍。两台物理宿主的投票布局只提供 Windows 侧退出后的多数派。 |
| Next Phase | 继续降低长窗的权威采样和运动事务耗时，在第三个独立故障域加入后验收任意物理主机退出后的持续写入。 |


## Phase 9 紧凑运动采样复测

| 项目 | 状态 |
|---|---|
| Completed | 实现并验证有界读取合并、锁前预读、独立及组合短测，并完成读取合并的十分钟复测。 |
| Code Changes | 两项可选实现、指标和重放工具位于 `research/compact-motion-read-path`。 |
| Architecture Decisions | 读取合并沿用 96 项事务预算。锁前样本按本地写入代数验证，权威提交继续使用原有围栏。 |
| Test Results | 全库短测、全库竞态短测、`go vet`、Python 工具和原生 etcd 定向竞态测试通过。 |
| Benchmark Results | 十分钟读取合并组完成 120/120 轮、120,000 次输入和等量观察，应用错误为零，43 轮超出时隙，最慢 Worker 为 15.192055 Hz。已用两种方式验证。 |
| Known Limitations | 全窗仍低于 18 Hz。单次同机构建对照不足以估计融合方案独立的性能效应。 |
| Risks | 锁前预读在活跃 Worker 上回退 85.471311%。长窗 Raft 重新选举使全窗存储延迟不适合用于稳定 Leader 对照。 |
| Next Phase | 容量验收仍处于 Phase 9。两项配置保留在研究分支。 [复测报告](../benchmark/phase-9-compact-read-path.md) |


## Phase 9 紧凑运动页级围栏

| 项目 | 状态 |
|---|---|
| Completed | 完成页级写入围栏原型、同构建短窗对照和十分钟原门槛复测。 |
| Code Changes | `research/compact-motion-page-guards` 包含新命名空间模式、有界纯运动提交和验收计数器。 |
| Architecture Decisions | 基行改变时同事务推进页级围栏。纯位移比较页、围栏、成员、拓扑及模式。迁移同时推进源和目标围栏，未知结果依原规则对账。 [ADR](../adr/0039-compact-motion-page-guards.md) |
| Test Results | Go 全库短测和竞态短测、`go vet`、Python 工具及原生 etcd 定向竞态测试通过。 |
| Benchmark Results | 短窗提交次数从 1.987620 降至每活跃 Tick 1 次，最慢 Worker 从 14.144507 升至 17.647226 Hz。长窗保持每 Tick 1 次，完成 58/120 轮，最慢 Worker 为 6.718547 Hz。数据已用两种方式验证。 |
| Known Limitations | 原型限定固定拓扑的新命名空间。十分钟容量验收仍未通过。 |
| Risks | 长窗采样、WAL 同步和后端提交耗时均高于页级短窗。每组短窗各一轮，本次没有匹配的十分钟基线。 |
| Next Phase | 页级围栏实现保留在研究分支，容量验收保留在 Phase 9。 [复测报告](../benchmark/phase-9-compact-motion-page-guards.md) |

## Phase 9 MMO 十分钟持续容量

| 项目 | 状态 |
|---|---|
| Completed | 通过原门槛的单物理主机十分钟容量验收。 |
| Code Changes | `research/guard-proved-motion-capacity` 包含当前围栏证明的基行复用、同 Tick 速度提交、有界路由提示、确认后缓存更新与 V2 无损页编码。 |
| Architecture Decisions | V2 在独立的新命名空间启用。现有权威围栏及 etcd WAL 同步写入规则继续适用。 [采样和提交 ADR](../adr/0040-guard-proved-motion-tick.md) · [编码 ADR](../adr/0041-motion-page-wire-v2.md) |
| Test Results | 全库 Go 短测、竞态短测、`go vet`、224 个 Python 测试和原生 etcd 定向竞态测试通过。V1、V2 均通过跨权威迁移与丢失确认场景。 |
| Benchmark Results | 完成 120/120 轮，输入及观察各 120,000 次。应用和 Tick 错误均为零，超出时隙为零，最慢 Worker 为 19.919610 Hz，最大轮次启动延迟 8.956085 ms。已用两种方式验证。 [容量证据](../benchmark/phase-9-guard-proved-motion-capacity.md) |
| Known Limitations | 本次结果为单 Mac、普通 Btrfs 持久卷、固定独立权威场景的一个正式窗口。 |
| Risks | V2 需要所有接入该命名空间的 Worker 与管理读端支持新格式。 |
| Next Phase | 多物理故障域及目标部署容量沿用独立验收。 |

## Phase 9 V2 同 Cell 带载接管与快照恢复

| 项目 | 状态 |
|---|---|
| Completed | 在固定独立权威中组合 V2 页级围栏与同 Cell 备用，完成本机原生接管、Linux 带载接管和离线快照恢复。 |
| Code Changes | 主线以显式配置提供 V2 和同 Cell 备用组合，包含独立存储格式标记、旧路由提示清除、带载夹具及新旧格式原生回归。 |
| Architecture Decisions | 暂存基行原子推进源和目标页围栏。新拓扑发布仍是备用取得写入权威的线性化点。 [ADR](../adr/0042-guarded-motion-standby.md) |
| Test Results | 全库原生测试及 98 个顶层分布式用例通过，旧版二进制可选子用例跳过。V1/V2 接管和快照恢复竞态测试、全库短竞态、`go vet`、Go 1.23.0 构建和 228 个工具测试通过。 |
| Benchmark Results | 5,000 实体的带载接管完成 24/24 轮，故障前回执保留 2/2，原会话恢复上界 4.630111866 秒，全窗应用错误 37 次。同构建普通卷的十分钟复测超时隙 8 轮，NOCOW 组通过全部 120 轮，最慢 Worker 为 19.892820 Hz。已用两种方式验证。 [实测](../benchmark/phase-9-guarded-motion-standby.md) |
| Known Limitations | 本机夹具注入单个 Worker 进程退出。V2 组合使用新命名空间及固定几何。 |
| Risks | 目标环境故障恢复取决于投票布局、存活入口、网络与存储。 |
| Next Phase | 在实际故障域测量整机退出后持续写入和业务 RPO/RTO，并继续等负载容量对照。 |

## Phase 9 单宿主等负载 Worker 矩阵

| 项目 | 结果 |
|---|---|
| Completed | 同一发布候选的 MMO 与 SLG 完成 1、2、4、8 Worker 的 20 Hz 本机持久卷对照。 |
| Code Changes | 增加矩阵运行器和离线核验。每组检查启动参数、二进制摘要、三投票成员、卷状态、固定供给和逐 Worker 成功 Tick。 |
| Architecture Decisions | 同 Profile 只改变 Worker 数量，保留同一分布、种子、存储耐久配置和固定供给。逐轮核对摄像机与抵达轮询，单独对账行军业务状态。 |
| Test Results | 230 个 Python 工具用例通过，覆盖矩阵参数一致性及失败卷清理。 |
| Benchmark Results | 八组全部通过。MMO 各组每类操作完成 6,144 次输入及观察，SLG 各组完成 15,000 次摄像机观察及 3,000 次抵达轮询。应用错误为零。已用两种方式验证。 [矩阵与复现](../benchmark/phase-9-durable-scaling-matrix.md) |
| Known Limitations | 各组运行一次，使用同一物理宿主、固定负载及 20 Hz 目标。 |
| Risks | 物理主机容量受独立存储、网络和部署限制，需在目标环境测量。 |
| Next Phase | 对照 10 Hz、30 Hz，补齐更高实体档和物理故障域验证。 |

## Phase 9 10 Hz 与 30 Hz 节拍补验

| 项目 | 结果 |
|---|---|
| Completed | MMO 与 SLG 在 10 Hz、30 Hz 各运行 1 和 8 Worker，八组固定供给全部通过。 |
| Code Changes | 归档同一构建的测量证据和复现入口。 |
| Architecture Decisions | 与 20 Hz 矩阵共用二进制、持久卷类型和负载配置。10 Hz、30 Hz 的成功 Tick 门槛分别为 9 Hz、27 Hz。 |
| Test Results | 每组均无超时隙、应用错误或 Tick 失败。 |
| Benchmark Results | 30 Hz 单 Worker MMO 成功 Tick 为 27.261179 Hz，八 Worker 的最慢值为 28.104559 Hz。SLG 对应为 29.997194 Hz 与 29.999982 Hz。数据已用两种方式验证。 [节拍补验](../benchmark/phase-9-durable-scaling-rates.md) |
| Known Limitations | 10 Hz 与 30 Hz 的 2 和 4 Worker 组待测。 |
| Risks | 30 Hz 单 Worker 的 MMO 结果接近门槛，目标部署仍需实测。 |
| Next Phase | 增加普通卷十分钟 I/O 诊断和大实体档 AOI 建帧对照。 |

## Phase 9 普通卷十分钟容量复验

| 项目 | 结果 |
|---|---|
| Completed | 采用普通 Btrfs WAL 与后端持久卷，通过原 10,000 实体十分钟容量门槛。 |
| Code Changes | 容量工具增加显式 Linux I/O 采样及离线核验。 |
| Architecture Decisions | 单独采样持久路径诊断，沿用同步写入、固定供给和原验收门槛。数据在窗口退出后落盘。 |
| Test Results | 235 个 Python 工具用例通过。容量驱动及离线核验均通过。 |
| Benchmark Results | 完成 120/120 轮，输入和观察各 120,000 次。应用和 Tick 错误及超时隙均为零。最慢 Worker 为 19.807958 Hz。已用两种方式验证。 [普通卷复测](../benchmark/phase-9-ordinary-volume-io.md) |
| Known Limitations | 此 Linux 环境提供块设备累计计数。PSI 及可归因 cgroup 数据缺失。 |
| Risks | 该次正式窗口未复现上次的存储同步长尾。现场容量和物理故障域另行验收。 |
| Next Phase | 完成更高密度的 AOI 建帧测量，保留目标部署容量与故障域的独立门槛。 |

## Phase 9 大规模 MMO AOI 建帧

| 项目 | 结果 |
|---|---|
| Completed | 完成十万和百万实体的进程内 AOI 对照。百万实体的四路并行候选通过固定时隙。 |
| Code Changes | PointTree 进行有界中位选择，预算耗尽时排序。新增同轴并列、坏枢轴和规模基准。 |
| Architecture Decisions | 坐标和 EntityID 保持严格全序，维持树形、范围查询及结果隔离语义。 |
| Test Results | 空间索引和 MMO Profile 定向竞态、全库短竞态及 `go vet` 通过。 |
| Benchmark Results | 百万实体的四路候选完成 12/12 轮，应用错误和超时隙为零，累计返回 61,440,000 项。原索引同并行度超出时隙 4 轮。观察阶段 P99 下降 37.079974%。已用两种方式验证。 [AOI 证据](../benchmark/phase-9-pointtree-frame.md) |
| Known Limitations | 样本使用同一进程的八个 Cell，60 秒固定供给。 |
| Risks | 全世界共享帧的候选内存和网络成本随规模增长，须独立纳入持久部署压测。 |
| Next Phase | 最新合并构建已复测通过原十分钟门槛，最慢 Worker 为 19.883363 Hz。目标物理故障域及持久大规模网络负载待单独测量。 [最终复测](../benchmark/phase-9-ordinary-volume-io.md#合并-aoi-优化后的最终复测) |

## Phase 9 持久化 MMO 十万实体中档

| 项目 | 结果 |
|---|---|
| Completed | 在普通 Btrfs 持久卷完成 100,000 实体建档，并采集完整正式时间窗。正式容量仍未通过。 |
| Code Changes | 容量驱动可配置负载规模与建档预算，共享 AOI 使用分页入口，V2 运动页支持分批消费速度命令和有界库存证明。 |
| Architecture Decisions | 页提交、路由、AOI 与库存延续权威身份、版本及已确认写入边界。实验保持 5 秒供给时隙和 18 Hz 节拍门槛。 |
| Test Results | 工具与运动页、库存证明、AOI 分页定向竞态通过。 |
| Benchmark Results | 8/24 轮，43,322 次输入和 40,000 次观察，最慢 Worker 为 5.924046 Hz。所有 8 次完整共享帧成功。已用两种方式验证。 [正式窗口证据](../benchmark/phase-9-durable-mmo-100k.md) |
| Known Limitations | 本次中档使用单宿主和 120 秒窗口。现有发布构建的 10,000 实体十分钟数据另见普通卷复测。 |
| Risks | 正式阶段的库存采样和运动事务消耗已超过单 Tick 的时间预算。 |
| Next Phase | 按事务预算合并同页写入，复测相同中档，并保留原十分钟回归门槛。 |

## Phase 9 持久 MMO 的宽页与清单证明

| 项目 | 结果 |
|---|---|
| Completed | 用相同十万实体固定供给完成宽页和工作清单证明的正式对照，容量仍未通过。 |
| Code Changes | 512-ID 页、有界稀疏投影、冷实体延迟复制和持久清单版本戳在研究分支。 |
| Architecture Decisions | 物理布局按命名空间固定，清单版本戳与工作标记同一事务提交。旧布局保留独立模式。 |
| Test Results | 定向迁移、待命恢复、事务预算和丢确认回归通过。组合短竞态、Go vet 和 Python 工具测试通过。 |
| Benchmark Results | 加入清单证明后完成 18/24 轮，95,000 次输入无错误，最慢 Worker 为 9.616289 Hz。库存 Marker 阶段由约 59–67 ms 降到约 15–26 ms。已用两种方式验证。 [对照结果](../benchmark/phase-9-durable-mmo-100k.md#持久工作清单版本戳) |
| Known Limitations | 使用一台 Linux 容器宿主和 120 秒正式窗口。原十分钟门槛以已通过的 10,000 实体发布构建为准。 |
| Risks | 世界边缘 Worker 的批次回退偏高。首次从静止启动的命令仍有标量写压力。 |
| Next Phase | 使用同一负载测静止启动合批、复用冷缓存，并验证边界 Stop 与不适合合批的速度输入。 |

## Phase 9 持久 MMO 的清单 Watch 与主节点写路由

| 项目 | 结果 |
|---|---|
| Completed | 按相同固定供给完成 24/24 轮，输入、观察和共享帧均无应用错误。容量门槛仍未通过。 |
| Code Changes | 研究构建以同集群连续 Watch 补齐清单证明，投票主节点写路由以既有多数派验证的主节点提示首发。 |
| Architecture Decisions | 局部或过期 Watch 证据触发原采样。首次写入结果不确定时保留原单次请求语义。 |
| Test Results | Go 短竞态、Go vet 和 Python 工具测试通过。三投票节点定向测试覆盖 leader 变化、写入响应丢失和少数派。 |
| Benchmark Results | 各 120,000 次输入和观察，5/8 个 Worker 达到 18 Hz，最慢 16.110742 Hz。2 轮超出时隙。数据已用两种方式验证。 [正式对照](../benchmark/phase-9-durable-mmo-100k.md#清单-watch-证明与投票主节点写路由) |
| Known Limitations | 使用单宿主的 120 秒窗口。两项优化在同一对照组启用。 |
| Risks | 余下三个 Worker 距节拍门槛不同，边缘库存采样与长轮仍需定位。 |
| Next Phase | 单独验证已确认的同集群事务能否推进完整清单缓存。 |

## Phase 9 持久 MMO 的写入确认清单

| 项目 | 结果 |
|---|---|
| Completed | 固定供给下完成建档及正式窗口，输入和观察均无应用错误。容量仍未通过。 |
| Code Changes | 冷启动和停止路径的同集群事务确认可推进清单，保留 Worker 侧证据。 |
| Architecture Decisions | 比较与确认均涉及准确的清单戳、原集群及缓存身份。未知结果终止加速路径。 |
| Test Results | Go 短竞态、Go vet 和 Python 工具测试通过，涵盖旧版本及迟到确认。 |
| Benchmark Results | 24/24 轮，120,000 次输入与等量观察，最慢 Worker 为 16.190391 Hz。Watch 证明尝试由 2,494 次降到 7 次。3 轮超出时隙。数据已用两种方式验证。 [对照结果](../benchmark/phase-9-durable-mmo-100k.md#按已确认事务推进清单) |
| Known Limitations | 容量在单宿主测得，需要更长窗口确认稳定性。 |
| Risks | 余下瓶颈集中在运动提交、边缘实体规范读取和长轮尾部。 |
| Next Phase | 缩小共享 AOI 分配，测量长轮阶段，验证冷启动守卫对同页未改变行的精确复用。 |

## Phase 9 持久 MMO 的冷启动同页缓存与 AOI 分配

| 项目 | 结果 |
|---|---|
| Completed | 单机普通持久卷完成同等供给复测，容量仍未通过。 |
| Code Changes | 冷启动同事务确认后可推进同页未更改记录的守卫证据。共享 AOI 结果按实长分配，增加超时隙诊断。 |
| Architecture Decisions | 同集群精确读和冷写比较共同约束同页缓存复用。旧快照、资源上限和未知确认处理沿用既有规则。 |
| Test Results | Go 短竞态、Go vet 与 Python 工具测试通过。三个原生投票成员的成功与丢确认路径竞态重复通过。 |
| Benchmark Results | 完成 24/24 轮，输入和观察各 120,000 次，零应用或 Tick 错误。最慢 Worker 17.094619 Hz，剩 1 轮超时隙，Bot 分配量下降 40.375715%。已用两种方式验证。 [正式对照](../benchmark/phase-9-durable-mmo-100k.md#冷启动同页缓存与共享-aoi-分配) |
| Known Limitations | 同页混有刚停止实体时仍可能补读整页。容量窗口为单宿主的 120 秒。 |
| Risks | 输入与观察阶段的尾部可在同一轮叠加。库存解码和运动提交成本仍占用边缘 Worker 预算。 |
| Next Phase | 按桶复用未变化的冷库存，复用同一速度命令在一次 Tick 内的准备结果。 |

## Phase 9 十万实体持久 MMO 短窗容量通过

| 项目 | 结果 |
|---|---|
| Completed | 十万实体、八 Worker、三个 etcd 投票者、普通 Btrfs 持久卷通过 120 秒固定供给验收。 |
| Code Changes | 冷库存按桶复用，速度命令规划复用，容量驱动验证每个 Worker 的配置。 |
| Architecture Decisions | 已证明完整的清单仍逐行比较版本。准备结果只复用于原始权威采样及同一 Tick，现有持久事务比较不变。 |
| Test Results | Go 短竞态、Go vet 和 Python 工具测试通过。 |
| Benchmark Results | 24/24 轮，120,000 次输入与等量观察，零时隙、应用或 Tick 错误，最慢 Worker 18.299388 Hz，最大起始延迟 5.104088 ms。数据已用两种方式验证。 [正式窗口](../benchmark/phase-9-durable-mmo-100k.md#分片冷库存和速度命令计划复用通过短窗) |
| Known Limitations | 当前结果来自一个物理宿主和一个 120 秒窗口。 |
| Risks | 长窗口的存储尾延迟和容量稳定性待测。 |
| Next Phase | 同一构建和相同速率复测 600 秒。 |

## Phase 9 十万实体持久 MMO 普通卷长窗

| 项目 | 结果 |
|---|---|
| Completed | 同一候选、负载和门槛完成 600 秒正式复验，普通卷容量未通过。 |
| Code Changes | 正式运行沿用短窗通过的二进制及配置。 |
| Architecture Decisions | 保留请求确认、持久同步和固定节拍，长窗用于测量数据增长与周期存储工作。 |
| Test Results | 原构建另通过 Go 1.23.0 短测试、Go 竞态、Go vet 和 Python 工具测试。 |
| Benchmark Results | 120/120 轮，输入和观察各 600,000 次，53 次输入错误，20 轮超时隙，最慢 14.614241 Hz。数据已用两种方式验证。 [长窗结果](../benchmark/phase-9-durable-mmo-100k.md#同一构建普通卷十分钟扩展) |
| Known Limitations | 单宿主的三投票者共享物理存储。 |
| Risks | 长窗后段存储采样和运动提交同步变慢，客户端等待与队列积压集中在世界边缘。 |
| Next Phase | 复测可核验的隔离 Btrfs NOCOW 卷配置。 |

## Phase 9 十万实体持久 MMO NOCOW 双卷

| 项目 | 结果 |
|---|---|
| Completed | 同一构建的 Btrfs NOCOW 双卷完成 600 秒对照，容量未通过。 |
| Code Changes | 容量工具支持显式 NOCOW 卷，并核验文件继承标志。 |
| Architecture Decisions | 原写入同步和固定负载维持一致，分离运行时源码与对照工具。 |
| Test Results | 容量与 WAL 核验相关 Python 测试通过。 |
| Benchmark Results | 120/120 轮，输入和观察各 600,000 次，161 次输入错误，24 轮超时隙，最慢 14.671916 Hz。数据已用两种方式验证。 [NOCOW 长窗](../benchmark/phase-9-durable-mmo-100k.md#同一构建-nocow-双卷十分钟对照) |
| Known Limitations | 两个卷在同一物理宿主，未单独测量卷属性。 |
| Risks | 长窗后段的 MVCC 后端与同步延迟依旧升高。 |
| Next Phase | 用本机原生 APFS 持久目录复验相同三投票节点与固定供给。 |

## Phase 9 十万实体持久 MMO 原生 APFS

| 项目 | 结果 |
|---|---|
| Completed | 本机原生三投票者完成 600 秒对照，容量未通过。 |
| Code Changes | 原生容量驱动复用容器工况，校验每个成员的 APFS 文件、实际启动参数和证据。 |
| Architecture Decisions | 使用同一运行时源码及固定供给，按执行环境区分结果。 |
| Test Results | 原生回环三投票者启动、存储证据及定向工具回归通过。 |
| Benchmark Results | 119/120 轮，599,688 次输入和 595,000 次观察，256 次输入错误，51 轮超时隙，最慢 10.074554 Hz。数据已用两种方式验证。 [原生对照](../benchmark/phase-9-durable-mmo-100k.md#本机原生-apfs-十分钟对照) |
| Known Limitations | 数据目录彼此独立，底层物理存储仍共享。 |
| Risks | 两种运行环境均出现长窗中的持久后端积压。 |
| Next Phase | 在普通 Btrfs 复验无损速度回执与同事务旧运动条目清理。 |

## Phase 9 十万实体持久 MMO 减写组合

| 项目 | 结果 |
|---|---|
| Completed | 普通 Btrfs 持久卷完成同一 600 秒窗口，容量未通过。 |
| Code Changes | 研究构建引入新命名空间的紧凑速度回执，以及已确认运动事务中的过期条目清理。 |
| Architecture Decisions | 保留原回执键、完整命令与 Float64 位模式。页清理不新增事务或页写。 |
| Test Results | Go 短竞态、Go vet、Python 工具和定向丢确认测试通过。 |
| Benchmark Results | 118/120 轮，31 轮超时隙，最慢 14.919565 Hz，5 次 Tick 失败。数据已用两种方式验证。 [减写对照](../benchmark/phase-9-durable-mmo-100k.md#紧凑速度回执与过期运动条目清理) |
| Known Limitations | 两项优化在同一窗口启用。单次共享存储样本无法分离各自收益。 |
| Risks | 长窗末段的存储事务超时仍会影响 Tick 与输入。 |
| Next Phase | 同一二进制按单因子对照调整 etcd 物理压缩批大小。 |

## Phase 9 十万实体 MMO 压缩批大小对照

| 项目 | 结果 |
|---|---|
| Completed | 同一减写二进制完成普通 Btrfs 的 600 秒单因子对照，容量仍未通过。 |
| Code Changes | 矩阵支持显式 etcd 压缩批大小，并复核每个投票进程的实际启动参数。 |
| Architecture Decisions | 保留 30 秒保留期、fsync 和固定供给。夹具记录实际容量脚本哈希。 |
| Test Results | 容量、etcd 实际启动参数和夹具核验测试通过。 |
| Benchmark Results | 120/120 轮，各 600,000 次输入和观察，零应用及 Tick 错误，最慢 Worker 16.484297 Hz，9 轮超时隙。数据已用两种方式验证。 [单因子对照](../benchmark/phase-9-durable-mmo-100k.md#同一减写构建的-etcd-压缩批大小对照) |
| Known Limitations | 单物理宿主，默认组与调整组各运行一次。 |
| Risks | 后段节拍低于门槛，存储写入压力仍在。 |
| Next Phase | 在相同压缩批大小及供给下验证 V3 无损运动页。 |

## Phase 9 十万实体 MMO 无损运动页长窗

| 项目 | 结果 |
|---|---|
| Completed | 独立 V3 持久布局完成 600 秒全供给复验，容量仍未通过。 |
| Code Changes | 使用保留全部原值的页编码，增加真实页的输出字节和回退采样。 |
| Architecture Decisions | 新布局与旧 Worker 隔离，兼容读取本布局回退写入的宽 V2。 |
| Test Results | Go 短竞态、Go vet、工具回归、原生三投票者移交和快照恢复通过。 |
| Benchmark Results | 120/120 轮，零应用与 Tick 错误，六个 Worker 达门槛，最慢 17.094662 Hz，2 轮超时隙，页编码下降 12.424150%。数据已用两种方式验证。 [V3 长窗](../benchmark/phase-9-durable-mmo-100k.md#v3-无损运动页十分钟实测) |
| Known Limitations | 单宿主测量，页编码指标还包含后来未提交的编码。 |
| Risks | 边缘 Worker 的 Tick 积压与输入尾延迟仍可能叠加。 |
| Next Phase | 在同一固定供给下验证有界追赶、速度队列和共享帧输出开销。 |

## Phase 9 十万实体 MMO 的 Tick 追赶和输入批量

| 项目 | 结果 |
|---|---|
| Completed | 观察页预编码、可选 28 条速度请求队列和有限 Tick 追赶 |
| Code Changes | 本地研究分支 `research/durable-mmo-round-tail`，运行时 `d2bcfd8` |
| Architecture Decisions | 真正完成的串行模拟才计入成功 Tick。写入比较、原子性和事务预算沿用 |
| Test Results | 全库短竞态、Go vet、Python 工具测试通过 |
| Benchmark Results | 十分钟完成 120/120 轮，输入和观察各 600,000 次，应用与 Tick 错误均为零。最慢 17.759060 Hz，四轮超时隙。已用两种方式验证 |
| Known Limitations | 两个边缘 Worker 低于 18 Hz，最大启动延迟超过 250 ms |
| Risks | 长窗后段共享存储停顿，多轮尾延迟可积累 |
| Next Phase | 保持同一构建和负载，单独复测压缩批大小 2,000 |

[容量实测](../benchmark/phase-9-durable-mmo-100k.md#有限-tick-追赶速度批上限及观察编码)

## Phase 9 十万实体 MMO 的 2,000 压缩批对照

| 项目 | 结果 |
|---|---|
| Completed | 同构建验证 etcd 压缩批大小 2,000 |
| Code Changes | 沿用 `d2bcfd8` 及原复测工具 |
| Architecture Decisions | 仅更改每批压缩处理的修订数，保留同步写入 |
| Test Results | 三投票成员启动参数、二进制哈希、工作负载和门槛经验证 |
| Benchmark Results | 十分钟 120/120，输入和观察各 600,000 次，应用和 Tick 错误零，四轮超时，最慢 17.256135 Hz。已用两种方式验证 |
| Known Limitations | 批大小增加未达到容量门槛 |
| Risks | 后段累计压缩时间及单轮延迟仍偏高 |
| Next Phase | 对照压缩批次间隔和运动页无损编码 |

[容量实测](../benchmark/phase-9-durable-mmo-100k.md#同一构建的-2000-压缩批次对照)

## Phase 9 十万实体 MMO 的压缩批间隔对照

| 项目 | 结果 |
|---|---|
| Completed | 同构建验证 1,500 批、15 ms 批间隔 |
| Code Changes | 同构建参数及哈希检查工具，提交 `9b1e013` |
| Architecture Decisions | 在投票成员保留同步写入和 30 秒 MVCC 历史 |
| Test Results | 工具测试、三投票成员原始启动参数和控制组复核通过 |
| Benchmark Results | 120/120，输入和观察各 600,000 次，应用和 Tick 零错误。两轮超时，最慢 16.902932 Hz。已用两种方式验证 |
| Known Limitations | 三个 Worker 低于 18 Hz，启动延迟超过 250 ms |
| Risks | 长窗口仍出现存储尾延迟 |
| Next Phase | 回到 10 ms，复测有界观察供应者并行 |

[容量实测](../benchmark/phase-9-durable-mmo-100k.md#同一构建的-15-ms-批间隔对照)

## Phase 9 十万实体 MMO 的并行观察供应者

| 项目 | 结果 |
|---|---|
| Completed | 可选完整观察分页供应者并行 |
| Code Changes | 本地研究分支 `research/durable-mmo-query-fanout`，提交 `f0c191a` |
| Architecture Decisions | 最多两个供应者并行，沿用原候选顺序和拓扑收尾校验 |
| Test Results | 定向回归、全库短竞态、Go vet、Python 工具测试通过 |
| Benchmark Results | 120/120，输入和观察各 600,000 次，应用和 Tick 零错误。六轮超时，最慢 16.671435 Hz。已用两种方式验证 |
| Known Limitations | 帧 P99 下降，P95、成功节拍和超时轮数均低于基线表现 |
| Risks | 持久写入长尾仍决定后段容量 |
| Next Phase | 保持原串行观察，验证 etcd KV 原生协议 |

[容量实测](../benchmark/phase-9-durable-mmo-100k.md#完整观察页的有界并行)

## Phase 9 十万实体 MMO 的原生 etcd KV 传输

| 项目 | 结果 |
|---|---|
| Completed | 可选原生精确线性读及原子写事务，缺省保留 JSON |
| Code Changes | 本地研究分支 `research/durable-mmo-native-etcd-kv`，提交 `ea6ea2d` |
| Architecture Decisions | 复用现有选路及围栏，调用发出后未知结果禁止跨端点或跨协议重放 |
| Test Results | 原生与缺省回归、定向竞态、Go vet、工具测试、真实双向 TLS 及丢 ACK、三投票短窗通过 |
| Benchmark Results | 十分钟 120/120，输入和观察各 600,000 次，应用和 Tick 零错误。三轮超时，最慢 17.424181 Hz。已用两种方式验证 |
| Known Limitations | 两个边缘 Worker 低于 18 Hz，原生传输仍遇到存储长尾 |
| Risks | 建档加速单次观测无法分离选举 Leader 差异，跨机容量需另测 |
| Next Phase | 在最接近通过的运行时采集设备及压力指标，并对照隔离 NOCOW 卷 |

[容量实测](../benchmark/phase-9-durable-mmo-100k.md#原生-etcd-kv-传输)

## Phase 9 十万实体 MMO 持久卷诊断

| 项目 | 结果 |
|---|---|
| Completed | 比较普通与双卷 NOCOW，同步采集 Linux 虚拟块设备 |
| Code Changes | 工具分支的 I/O 采样和 NOCOW 文件取证，运行时沿用 `d2bcfd8` |
| Architecture Decisions | 使用新隔离卷，保持 WAL 同步、三投票及原门槛 |
| Test Results | 工具定向测试、前置继承及后置数据库与 WAL 文件 flags 核验 |
| Benchmark Results | 两组均未通过。普通卷 95/120、8.743820 Hz，NOCOW 80/120、7.481014 Hz。已用两种方式验证 |
| Known Limitations | 来宾缺 PSI 和明确 cgroup 归因，宿主有额外并发负载 |
| Risks | 不能从本次样本单独估计宿主介质效果 |
| Next Phase | 普通卷验证减少页负载的有界固定步重放 |

[容量实测](../benchmark/phase-9-durable-mmo-100k.md#普通卷及-nocow-卷的-io-诊断)

## Phase 9 十万实体 MMO 的 V5 相对运动页

| 项目 | 结果 |
|---|---|
| Completed | 相对步数与绝对坐标的混合页、固定和备用独立命名空间 |
| Code Changes | 本地研究分支 `research/durable-mmo-relative-pages`，构建 `b7138b0` |
| Architecture Decisions | 限定原固定步长和基行证明，原围栏、热命令回执和同步页事务保持 |
| Test Results | 全库短竞态、Go vet、fuzz、工具测试和三投票迁移、确认丢失与快照恢复通过 |
| Benchmark Results | 120/120，输入和观察各 600,000 次，应用与 Tick 错误均零。平均页编码减少 37.122970%。44 轮超时，最慢 12.896253 Hz。已用两种方式验证 |
| Known Limitations | 读取按基行重新重放，每 Tick 的工作随步数增加 |
| Risks | 存储减写需要与热读重放 CPU 共同评估 |
| Next Phase | 验证有界重放前缀缓存 |

[容量实测](../benchmark/phase-9-durable-mmo-100k.md#v5-相对运动页)

## Phase 9 十万实体 MMO 的 V5 读取重放缓存

| 项目 | 结果 |
|---|---|
| Completed | 保留位精确重放并有界复用已经验证的前缀 |
| Code Changes | 本地研究分支 `research/durable-mmo-relative-replay-cache`，构建 `f5a93c9` |
| Architecture Decisions | 继续在原校验点确认基行、围栏、版本及世界边界 |
| Test Results | 定向竞态、真三投票迁移、ACK 丢失、快照恢复和对照微基准通过 |
| Benchmark Results | 正式 83/120，最慢 7.778836 Hz。缓存覆盖率 98.371313%。已用两种方式验证 |
| Known Limitations | 本轮未通过，宿主负载与建档速度相对于历史样本存在差异 |
| Risks | 复用收益需要在可比较环境下做端到端确认 |
| Next Phase | 保留当前验收门槛，独立 Windows 虚机 ext4 工况复测 |

[容量实测](../benchmark/phase-9-durable-mmo-100k.md#v5-有界重放前缀缓存)

### Phase 9 · Windows ext4 十万实体十分钟验收

| 项目 | 结果 |
|---|---|
| Completed | 100,000 实体的持久化 MMO 按原固定供给及全窗节拍门槛通过。 |
| Code Changes | 使用 `research/durable-mmo-round-tail` 的 `d2bcfd8`，含预编码观察页、28 项有界速度合批和有限补 Tick。修正隔离虚机夹具的属主后重试。 |
| Architecture Decisions | 沿用 V3 无损页、围栏事务、固定独立权威及三个同步投票成员。数据库和 WAL 使用普通 ext4 卷。 |
| Test Results | 全库 Go 短竞态、`go vet` 和 Python 工具测试通过，试验卷清理及虚机资源恢复已核验。 |
| Benchmark Results | 120/120 轮。输入和观察各 600,000 次，应用错误、Tick 错误、超时隙、漏轮与中断均为零。最慢 Worker 18.209461 Hz，最大轮次起始延迟 4.556593 ms。已用两种方式验证。 [正式结果](../benchmark/phase-9-durable-mmo-100k.md#windows-ext4-十分钟验收) |
| Known Limitations | 通过结果覆盖 Windows 单物理宿主及指定试验配置。末分钟的最慢节拍为 16.889298 Hz。 |
| Risks | 不同宿主和故障域仍需独立取样。 |
| Next Phase | 目标部署的长时容量、空间跟随 SLG 及整机离线写入验收沿各自场景继续。 |

### Phase 9 · 主线观察分页编码

| 项目 | 结果 |
|---|---|
| Completed | 把已通过十万实体 Windows 场景的观察预编码路径纳入主线。 |
| Code Changes | Worker 在游标发布前一次编码完整响应，重试复用相同字节。分别保留观察构建、分页及复制请求的边界检查。 |
| Architecture Decisions | 保持原游标协议、拓扑修订校验、TTL 和页大小上限。 |
| Test Results | 全库短竞态、Go 静态检查及原生 etcd/Worker 定向竞态通过。 |
| Benchmark Results | 十万条合成视图的编码中位耗时由 76.888056 ms 降至 54.896514 ms，分配字节下降 58.007722%。已用两种方式验证。 [实测](../benchmark/phase-9-durable-mmo-100k.md#主线观察分页回归) |
| Known Limitations | 合成基准测量编码成本。正式容量报告绑定对应的运行配置与完整构建。 |
| Risks | 生产工作负载的实体分布、观察范围和订阅组合影响编码占比。 |
| Next Phase | 继续验证空间跟随 SLG 的到期迁移及 Chunk 模拟所有权。 |

### Phase 5 / 8 · 持久 Chunk 模拟状态

| 项目 | 结果 |
|---|---|
| Completed | Chunk 模拟状态随地图计算归属接续，独立于稳定地图载荷。 |
| Code Changes | 新增当前 Worker 专用的 Chunk 模拟状态读写接口。写事务同时比较活动成员及实例、拓扑、固定网格、命名空间模式和版本。 |
| Architecture Decisions | 完全覆盖 Chunk 的活动 Cell 才可写。冻结、跨 Cell 或旧绑定被拒。拓扑变更后，同一 ChunkID 延续原版本。 |
| Test Results | 全库短竞态、Go 静态检查通过。原生 etcd 回归覆盖并发首次写、改界改派、WAL 重启、checkpoint 切点和旧绑定拒写。整组逻辑故障回归均保留原 Gateway 会话及持久回执。 [Chunk 协议和实测](../protocols/chunk-simulation.md) · [逻辑组复测](../benchmark/phase-9-container-host-loss.md#主线组合复测) |
| Benchmark Results | 本次验证状态正确性和接管。 |
| Known Limitations | Chunk 接口提交单个 Chunk 的模拟状态。跨集群恢复使用现有离线切换流程。 |
| Risks | 真实物理故障域及 Gateway 入口恢复受部署布局约束。 |
| Next Phase | 空间跟随 SLG 的到期调度与目标部署验收继续。 |

### Phase 9 · 本机空间跟随 SLG 容量通过

| 项目 | 结果 |
|---|---|
| Completed | 110,000 实体的空间跟随 SLG 在本机普通持久卷通过严格固定供给。 |
| Code Changes | V5 可选目标提交、投影分页和有界追赶，加入原 MigrationID 的一次超时重试。公开 Profile 读取使用分离的公开快照。 |
| Architecture Decisions | 目标事务和源回执确认保持独立。重发复用原准备修订、Epoch、Fence 与业务摘要。确认发现回迁新 Epoch 时，后续 Tick 重新采样。 |
| Test Results | 全库短竞态、静态检查、工具测试及原生多进程回归通过。注入首个目标调用超时，真实存储仍只有一条回执。 [组合回归](../benchmark/phase-9-slg-release-composed-test.txt) |
| Benchmark Results | 3/3 轮，最慢 Worker 19.542804 Hz，最大启动延迟 27.938110 ms。应用和 Tick 错误及超时隙均为零。已用两种方式验证。 [正式复测](../benchmark/phase-9-event-ready-batch.md#mac-空间跟随-slg-标准档通过) |
| Known Limitations | 容量证据绑定研究构建和本机物理故障域。正式窗口没有触发重试。 |
| Risks | 物理部署的存储尾部、LAN、法定人数和可用入口各需验证。 |
| Next Phase | 主线 `8c53f0a` 已在本机复跑通过。物理部署容量和整机失效继续验收。 [主线复测](../benchmark/phase-9-event-ready-batch.md#主线同供给复测) |

### Phase 9 · 补齐持久容量节拍矩阵

| 项目 | 结果 |
|---|---|
| Completed | 主线补测两种 Profile 在 10、30 Hz 的 2、4 Worker 组合。 |
| Code Changes | 归档原命令、固定供给、存储布局、二进制和原始计数摘要。 |
| Architecture Decisions | 沿用三投票同步写入和普通持久卷。每个 Profile 与节拍组合保持等负载。 |
| Test Results | 八组独立世界的验收器及计数复算均通过。所有试验卷已回收。 |
| Benchmark Results | MMO 各完成 24/24 轮，SLG 各完成 3/3 轮。应用错误、Tick 失败和超时隙均为零。数据已用两种方式验证。 [分组实测](../benchmark/phase-9-durable-scaling-rates.md#主线中间规模补测) |
| Known Limitations | 这一批使用单物理宿主与当前构建，历史首尾规模使用各自记录的构建。 |
| Risks | 增加工作集和跨物理主机后，仍需分别验证活跃链路和存储时延。 |
| Next Phase | 以同一候选构建复核两条已通过的高容量路径，验证入口与故障组一起停止后的持续提交。 |

### Phase 9 · 故障组入口随主机组下线

| 项目 | 结果 |
|---|---|
| Completed | 完成三个逻辑故障组带 Gateway 下线及原多数派持续写入的容器演练。 |
| Code Changes | 演练增加各故障组独立入口、失效入口输入留证和存活入口新会话写入核验。 |
| Architecture Decisions | 每组一个投票成员。每个活动 Cell 的备用 Worker 位于另一个故障组。 |
| Test Results | 三组分别执行四容器硬停，两个存活入口各有新会话持久回执。原存活会话、已下线入口回执和集群身份均有独立复核。 |
| Benchmark Results | 存活入口原会话的观测恢复上界为 6.452373914、6.893806381 和 6.939312040 s。数据已用两种方式验证。 [实测与验证方法](../benchmark/phase-9-container-host-loss.md#入口随故障组下线实测) |
| Known Limitations | 容器共享单一物理宿主，观测值对应隔离试验。 |
| Risks | 真实跨机链路和入口选择由目标部署决定。 |
| Next Phase | 在三个独立物理故障域复验。 |

### Phase 9 · 同源 MMO 与 SLG 正式容量

| 项目 | 结果 |
|---|---|
| Completed | 发布候选完成同二进制、同历史供给的两个独立正式窗口。 |
| Code Changes | 候选组合保留 V3 运动和 V5 事件分页。主线归档原生命令、两个窗口及原始计数摘要。 |
| Architecture Decisions | MMO 使用固定独立权威，SLG 使用空间跟随权威。每组八个 Worker 和三个同步投票成员。 |
| Test Results | 候选通过原生进程、快照恢复、移交回执重放、全库短竞态和 Go 静态检查。 |
| Benchmark Results | SLG 通过，最慢 19.511421 Hz。MMO 完成 120/120 轮且零错误，最慢 16.719725 Hz，六轮超时隙。已用两种方式验证。 [正式报告](../benchmark/phase-9-composed-mmo-slg.md) |
| Known Limitations | 两组测试均在一台物理 Mac。Windows Ubuntu 来宾连接尚未恢复。 |
| Risks | MMO 后半程存储提交长尾增加，后续需要同构建、等供给介质对照。 |
| Next Phase | 保持原门槛完成存储对照和同源联合验收。 |

### Phase 9 · 同构建 NOCOW 对照

| 项目 | 结果 |
|---|---|
| Completed | 同一候选的普通卷和 NOCOW 卷均完成十分钟观测。 |
| Code Changes | 独立工具记录实际数据库和 WAL 文件属性，主线归档控制和处理两组证据。 |
| Architecture Decisions | 保持原固定供给、三投票同步和运行时二进制。 |
| Test Results | 工具 151 项定向测试通过，验收器确认三个成员实际文件属性。 |
| Benchmark Results | NOCOW 组完成 118/120 轮，55 轮超出时隙，最慢 13.625068 Hz。已用两种方式验证。 [对照](../benchmark/phase-9-composed-mmo-slg.md#同一-mmo-构建的-btrfs-nocow-对照) |
| Known Limitations | 单物理宿主，两组各运行一次且 Leader 不同。 |
| Risks | 后端提交及输入尾延迟仍影响固定时隙。 |
| Next Phase | 在普通卷隔离 etcd 后端批量提交间隔，保留原压缩批次和供给。 |

### Phase 9 · etcd 后端提交间隔对照

| 项目 | 结果 |
|---|---|
| Completed | 同一 `3075f41` MMO 构建完成普通 Btrfs 卷的 150 ms 后端提交间隔对照。 |
| Code Changes | 独立工具 `8422b3d` 增加可选的后端提交间隔，逐成员核验实参。主线归档对照证据。 |
| Architecture Decisions | 保留三投票同步、压缩参数、运行时二进制和 600 秒固定供给。 |
| Test Results | 36 项定向 Python 测试通过。正式记录确认三个投票成员都使用 150 ms。 |
| Benchmark Results | 74/120 轮，输入 374,437 次及 1,161 次错误，5 次 Tick 失败，31 轮超时隙。最慢 8.176813 Hz，第 8–10 分钟后端提交 P99 在 256–512 ms 桶。数据已用两种方式验证。 [对照](../benchmark/phase-9-composed-mmo-slg.md#同一-mmo-构建的后端提交间隔对照) |
| Known Limitations | 同一物理宿主，两组各运行一次，Leader 不同。 |
| Risks | 全窗口节拍和按时供给均未通过。 |
| Next Phase | 发布保留 etcd 默认提交间隔。 |

### Phase 9 · Windows 原生持久恢复与 MMO 冒烟

| 项目 | 结果 |
|---|---|
| Completed | Windows NTFS 上验证三投票写入、硬重启及 MMO 小规模冒烟。 |
| Code Changes | 独立实验运行器接入预构建 Windows 二进制、NTFS 及 Win32 进程证据。 |
| Architecture Decisions | 宿主回环，测试目录限定 ACL，保留三投票与同步持久化。 |
| Test Results | 三投票均读回同一确认修订，三个成员身份保持。冒烟三轮和工具离线复验通过。 |
| Benchmark Results | 48 次输入和 48 次观察无错误，最慢 20.001260 Hz。已用两种方式验证。 [Windows 原生证据](../benchmark/phase-9-windows-native-mmo.md) |
| Known Limitations | 该证据覆盖单宿主与小规模。Hyper-V Ubuntu 来宾仍无可观测 IPv4。 |
| Risks | 宿主 NTFS 正式容量受实际存储尾延迟影响。 |
| Next Phase | 归档相同源码的十万实体正式窗口。 |

### Phase 9 · MMO 与空间跟随 SLG 组合候选

两个 Profile 在同一源码中保留各自持久路径。MMO 使用 V3 无损运动页、紧凑回执及带守卫的运动输入。空间跟随 SLG 使用 V5 到期索引、分页投影及目标提交。各模式使用独立命名空间。固定 Tick 和单线 Hybrid 与 V5 EventDriven 使用同一个有界追赶调度，事件路径依据实际执行时间判定到期。公开复制共用原子补丁入口，完整库存的回退按需读取公开组件。 [组合容量与实测范围](../benchmark/phase-9-composed-mmo-slg.md)

### Phase 9 · Windows NTFS 首次正式容量

| 项目 | 结果 |
|---|---|
| Completed | 同源候选完成 Windows 原生十万实体正式十分钟观测。 |
| Code Changes | 归档 Windows 原生命令、二进制、固定供给和实际存储证据。 |
| Architecture Decisions | 三票在同一 NVMe NTFS 上同步提交，维持原合格门槛。 |
| Test Results | 三票全窗保持原 Leader 和进程身份，两个临时存储目录已回收。 |
| Benchmark Results | 120/120 轮，最慢 18.269236 Hz，17 轮超时隙、29 次应用错误和 7 次 Tick 失败。验收未通过。已用两种方式验证。 [记录](../benchmark/phase-9-windows-native-mmo.md#十万实体正式窗口) |
| Known Limitations | 单 Windows 宿主，投票成员共享本地存储。 |
| Risks | 三票物理压缩重叠时发生存储提交长尾。 |
| Next Phase | 用相同构建与供给复测，并准备物理盘分离对照。 |

### Phase 9 · Windows 原生 MMO 十分钟复跑通过

| 项目 | 结果 |
|---|---|
| Completed | 同一引擎源码分别通过 Windows MMO 与 Linux SLG 的原正式容量工况。 |
| Code Changes | 合并 V3 MMO 与 V5 空间跟随 SLG 路径，保留各持久命名空间和运行选项。 |
| Architecture Decisions | Windows 使用原生 NTFS 的三同步投票部署。Linux SLG 保留普通持久卷和空间跟随权威。 |
| Test Results | 全库短竞态、Go vet、273 项工具测试和原生 etcd 定向回归通过。 [合并树输出](../benchmark/phase-9-composed-release-regression.txt) |
| Benchmark Results | Windows MMO 十分钟完成 120/120 轮，输入与观察各 600,000 次，最慢 19.731572 Hz。Linux SLG 3/3 轮，最慢 19.511421 Hz。两组均无应用或 Tick 错误，已用两种方式验证。 [Windows 正式](../benchmark/phase-9-windows-native-mmo.md#同参数复跑通过) · [SLG 正式](../benchmark/phase-9-composed-mmo-slg.md#同源固定供给) |
| Known Limitations | 两个正式窗口分别运行在单一物理宿主。Mac Btrfs 上同档 MMO 和 Windows 首轮亦保留未通过记录。 |
| Risks | 部署环境需要持续容量和实际单域故障演练。 |
| Next Phase | 在三个独立投票故障域验证任意物理宿主退出后继续写入。 |

### Phase 9 · 故障后精确回执的投票成员身份

| 项目 | 结果 |
|---|---|
| Completed | A、B、C 三组入口和 Worker 硬停后，各由两个原投票成员验证回执和新写入。 |
| Code Changes | `worldctl` 输出同一次事务的成员身份。组级容器验收独立核验原始证据，CI 要求回执具有明确的成员身份。 |
| Architecture Decisions | 回执成员只取自返回回执数据的外层事务。保留旧档案兼容。紧凑运动回执按其现有编码校验。 |
| Test Results | 真实三投票进程及容器三组故障通过。全库短竞态、静态检查和 279 项 Python 测试通过。全库普通测试通过，包括真实进程的分布式套件。 [Go 执行记录](../benchmark/phase-9-serving-member-full-go.txt) |
| Benchmark Results | 原会话恢复观测上界为 6.602287015、6.839962456、7.258604425 秒。已用两种方式验证。 |
| Known Limitations | 容器运行在同一台物理宿主。 |
| Risks | 现场公网或机间延迟、物理断电及客户端入口切换影响恢复时间。 |
| Next Phase | 取得三个相互独立的投票故障域后，逐台复验。 [复测及证据](../benchmark/phase-9-container-host-loss.md#回执读取成员身份复测) |

### Phase 9 · 一万活跃输入的缓存与稀疏发布

| 项目 | 结果 |
|---|---|
| Completed | Windows 原生两轮固定供给，独立核验超时与热点阶段。 |
| Code Changes | 两个行数上限从 1,024 调至 2,048，热基行缓存继续受 2 MiB 约束。 |
| Architecture Decisions | 基行复用继续校验页守卫、身份和修订，稀疏投影继续保留有界回退。 |
| Test Results | 完整 Go 回归、短竞态、原生 1,280 实体缓存和稀疏超限回退用例通过。 |
| Benchmark Results | 十万总实体、一万输入者和一万观察者档由 74/120 轮增至 90/120 轮，最慢 Worker 由 7.870550 增至 12.246644 Hz。已用两种方式验证。 |
| Known Limitations | 两个扩容样本均低于 18 Hz 且有输入错误。 |
| Risks | 每 Worker 每 Tick 的同步运动提交仍拆为两笔，边缘移动的缓存重验证成本较高。 |
| Next Phase | 同档复验按已采样页计算事务预算的候选。 [扩容证据](../benchmark/phase-9-windows-native-mmo.md#提高有界缓存和稀疏发布容量) |

### Phase 9 · 有围栏的宽页合批

| 项目 | 结果 |
|---|---|
| Completed | 在原生三投票及第三轮 Windows 正式供给验证采样预算。 |
| Code Changes | 既有宽页策略可显式按已采样页计算候选预算。 |
| Architecture Decisions | 预算不足或证明缺失时保留原拆批与围栏，实际提交仍核对事务限制。 |
| Test Results | 原生 20 宽页、短竞态、工具核验和静态检查通过。 |
| Benchmark Results | 94/120 轮，最慢成功 Tick 13.610882 Hz，热运动提交约一笔每 Tick。已用两种方式验证。 |
| Known Limitations | 扩容未通过严格门槛，出现一帧观察错误。 |
| Risks | 边缘冷速度提交、回读和后端处理尾部继续影响节拍。 |
| Next Phase | 复验已确认的停止移动基行复用。 [正式证据](../benchmark/phase-9-windows-native-mmo.md#用已采样页控制运动事务预算) |

### Phase 9 · 原生双机扩展档与长连接采样

| 项目 | 结果 |
|---|---|
| Completed | 在 Mac 与 Windows 各运行四个原生 Worker，完成两次 100,000 实体扩展档正式窗口。 |
| Code Changes | 核验夹具支持逐宿主进程、同一配置、实际成员身份和回环长连接计数，已在研究分支保存。 |
| Architecture Decisions | Windows 单独承载三票同步存储。两侧独立进程与证据并存，接管核验按实际故障域单列。 |
| Test Results | 原生双机冒烟、Worker 受控退出和长连接复验通过。正式量级保留全部失败样本。 |
| Benchmark Results | 两次完成 92/120 和 109/120 轮，最慢 Worker 为 14.385471 与 16.346234 Hz。后一次 Worker 与 etcd 采样无错误，Tick 错误为零。计数和节拍已用两种方式验证。 |
| Known Limitations | 两次双机扩展容量均未达标。任意物理宿主掉线后的持续写入仍待实际独立域验收。 |
| Risks | Windows 世界边界的运动提交与冷速度工作仍是尾部负载。探测复用和 Worker 放置同时变化，尚无法分离两项效果。 |
| Next Phase | 独立复验等面积、同 Chunk 边界的外侧 Cell 布局。 [双机正式结果](../benchmark/phase-9-windows-native-mmo.md#外侧-worker-留存储主机并复用采样连接) |

### Phase 9 · 等面积双机 Worker 放置对照

| 项目 | 结果 |
|---|---|
| Completed | 在同一几何、构建、固定供给和硬件上对照 4+4 与 6+2 放置。 |
| Code Changes | 独立夹具增加六个 Mac Worker、两个 Windows Worker 的放置与严格核验。 |
| Architecture Decisions | Windows 保持三个同步投票成员和 Bot，两个边界 Worker 转到 Mac。 |
| Test Results | 216 项夹具与容量工具测试及原生双机冒烟通过。正式窗口经原验收器和离线复算判定未通过。 |
| Benchmark Results | 70/120 轮。最慢 Worker 为 16.582070 Hz，输入错误 6,672 次，Tick 与采样错误为零。计数与节拍已用两种方式验证。 [验收证据](../benchmark/phase-9-native-split-mac-six-10k.json) |
| Known Limitations | 发压经 Windows 本地 SSH 转发访问六个 Mac Worker。全窗存在 WAL 同步及发压尾延迟。 |
| Risks | 共享传输与存储盘延迟均可能影响固定发压以及多个 Worker 的节拍。 |
| Next Phase | 复验发压端放置与同步 WAL 的物理盘。 |

### Phase 9 · 双机同步 WAL 换盘

| 项目 | 结果 |
|---|---|
| Completed | 使用同一 6+2 布局验证两个 Windows NVMe 物理盘交换角色。 |
| Code Changes | 实验夹具新增显式盘位选择，验证前后成员文件、物理卷、私有 ACL 和试验目录清理。 |
| Architecture Decisions | 保留三票同步写入，以独立物理卷验证 I 盘 WAL、C 盘后端。 |
| Test Results | 109 项工具测试及原生冒烟通过。正式严格核验与独立复算均未通过。 |
| Benchmark Results | 完成 67/120 轮，最慢 16.501925 Hz，7,130 次输入错误，42 次 Tick 失败。计数与节拍已用两种方式验证。 [完整摘要](../benchmark/phase-9-native-split-mac-six-wal-swap-10k.json) |
| Known Limitations | 第 9–10 分钟可用 etcd 直方图，独立物理盘采样缺失。 |
| Risks | WAL 同步尾延迟下降的同时，后端提交尾部和发压时隙退化。 |
| Next Phase | 将同源 Bot 移至 Mac，复验原盘位与 6+2 布局。 |

### Phase 9 · 原生 Mac 发压端

| 项目 | 结果 |
|---|---|
| Completed | 将同源 Bot 移至 Mac，运行正式 100,000 实体双机窗口。 |
| Code Changes | 独立夹具绑定跨主机窗口、进程身份、Bot 原始报告和回传。修复 Windows 标记中继的 LF 编码。 |
| Architecture Decisions | 六个 Mac Worker 就地接收 Bot 输入。Windows 保留两个 Worker、C 盘 WAL、I 盘后端及三个同步投票成员。 |
| Test Results | 初始冒烟在标记核验失败。修复后的 149 项容量工具测试与实机冒烟通过。 |
| Benchmark Results | 119/120 轮，280 次输入错误，最慢 16.964203 Hz。Tick 与采样错误为零。已用两种方式验证。 [完整窗口](../benchmark/phase-9-native-split-mac-six-mac-bot-10k.json) |
| Known Limitations | 首分钟共享 WAL 延迟尖峰。九分钟诊断和全窗验收分别保存。 |
| Risks | WAL 波动可在固定窗口开头形成持续起始迟滞。 |
| Next Phase | 在 I 盘上使用独立私有目录承载 WAL 和后端，评估写队列与后端尾部。 |

### Phase 9 · 双机 Mac Bot 同盘存储对照

| 项目 | 结果 |
|---|---|
| Completed | 在同一 6+2 和 Mac Bot 配置验证 Windows I 盘同时承载 WAL 和后端。 |
| Code Changes | 增加显式同盘夹具，按角色核对目录 ACL、实际文件和物理卷。 |
| Architecture Decisions | WAL 与后端使用独立私有目录，保留三票同步提交。 |
| Test Results | 323 项工具测试及双机冒烟通过。正式门槛未通过。 |
| Benchmark Results | 97/120 轮，239 次输入错误，最慢 13.957342 Hz，零 Tick 与指标采样错误。计数和节拍已用两种方式验证。 [正式窗口](../benchmark/phase-9-native-split-mac-six-i-storage-10k.json) |
| Known Limitations | 两组 Leader 不同，各有一次全窗样本。 |
| Risks | 同一物理盘承载两种写入时，实际运动提交和取样延迟上升。 |
| Next Phase | 确认第三块 SSD 的同步写入延迟，复验存储隔离。 |

### Phase 9 · 独立 H 盘 WAL

| 项目 | 结果 |
|---|---|
| Completed | 在原 6+2 Mac Bot 工况分别使用 Windows H 盘同步 WAL 和 I 盘后端。 |
| Code Changes | 独立夹具核验非系统 SSD、三块物理盘、成员实际文件和各根目录 ACL。 |
| Architecture Decisions | 通过独立磁盘隔离 WAL、数据后端与 C 盘报告。 |
| Test Results | 325 项工具测试、原生冒烟及正式节拍门槛通过。固定供给门槛未通过。 |
| Benchmark Results | 118/120 轮，256 次输入错误，最慢 18.056283 Hz，Tick 与采样错误为零。已用两种方式验证。 [正式结果](../benchmark/phase-9-native-split-mac-six-h-wal-10k.json) |
| Known Limitations | 各配置正式窗口各一次。后段后台压缩与供给超时重叠。 |
| Risks | 同步持久写入的尾延迟和背景压缩继续影响供给。 |
| Next Phase | 同 H/I 配置验证原生 gRPC KV，仅改变 Worker 存储传输。 |


### Phase 9 · 双机原生 gRPC KV

| 项目 | 结果 |
|---|---|
| Completed | 在相同 H 盘 WAL、I 盘后端、Mac Bot 与 6+2 布局运行 gRPC 短烟及完整扩展档。 |
| Code Changes | 研究分支 `research/bdd-native-etcd-kv` 增加 opt-in Worker KV；夹具限制原 Bot 的私有配置视图。 |
| Architecture Decisions | 精确读及事务保持同一原生响应的集群与成员证明，写入继续比较旧围栏。 |
| Test Results | 修正 Bot 配置兼容后，原生双机冒烟、八 Worker 原生传输证据、全窗应用量、错误及节拍门槛通过。时隙门槛未通过。 |
| Benchmark Results | 120/120 轮，输入和观察各 1,200,000 次，最慢 19.042004 Hz，零应用、Tick 与采样错误，11 轮超时隙。数据已用两种方式验证。 [正式结果](../benchmark/phase-9-native-split-mac-six-h-wal-native-kv-10k.json) |
| Known Limitations | 完整窗口各组只有一轮，Leader 不同。gRPC Worker 与 Bot 为独立锁定产物。 |
| Risks | 物理压缩与供给阶段尾延迟重叠。 |
| Next Phase | 保留同一构建与供给，验证 5 ms 压缩批次间隔。 |


### Phase 9 · 缩短物理压缩批次间隔

| 项目 | 结果 |
|---|---|
| Completed | 用相同 gRPC Worker、原 Mac Bot 和同步 H/I 布局对照 10 ms 与 5 ms。 |
| Code Changes | 研究夹具显式向三个 etcd 成员传递 5 ms 并复核实际命令。 |
| Architecture Decisions | 保留同步 WAL、30 秒历史及 1,500 项压缩批量。 |
| Test Results | 330 项工具测试及实机冒烟通过。正式试验的节拍门槛通过，供给和时隙未通过。 |
| Benchmark Results | 119/120 轮，27 轮超时隙，一次观察帧截止，最低 18.539270 Hz。数据已用两种方式验证。 [正式结果](../benchmark/phase-9-native-split-compaction-5ms.json) |
| Known Limitations | 两组各一轮，Leader 不同。 |
| Risks | 更短后台作业耗时与更高前台事务尾延迟同现。 |
| Next Phase | 恢复 10 ms，仅验证守卫路由缓存变更。 |


### Phase 9 · 路由缓存扩容与时钟证据

| 项目 | 结果 |
|---|---|
| Completed | 16K 缓存 Bot 与原 10 ms、gRPC Worker、同步 H/I 持久布局完成实际 600 秒负载。 |
| Code Changes | 16K 缓存及回归已合入主线，研究夹具单独修复收尾时钟探测及原始证据保留。 |
| Architecture Decisions | 使用原固定供给时钟和相同 250 ms 跨机时差上限。 |
| Test Results | 实机冒烟通过。正式时钟及收尾证据未完成。 |
| Benchmark Results | 原始 Bot 帧完成 120/120 轮，输入和观察各 1,200,000 次，零错误，零超时隙。原始 Tick 最慢 19.196113 Hz。数据已用两种方式验证。 [未完整验收的证据](../benchmark/phase-9-native-split-route-hints16k-incomplete.json) |
| Known Limitations | 原始 Tick 可复算，但缺少正式时差界定、收尾进程和资源完整证明。 |
| Risks | 物理时钟漂移会阻止跨机证据封存。 |
| Next Phase | 恢复两机正常时间同步，以修正后的夹具复跑同一负载。 |


### Phase 9 · Windows 本地发压备选

| 项目 | 结果 |
|---|---|
| Completed | 同源 16K Bot 的 Windows 本地进程完成冒烟与 600 秒正式窗口。 |
| Code Changes | 独立夹具固定 Windows Bot 和 Windows 本地 PID、开始标记及原始输出。 |
| Architecture Decisions | 由 Windows 同一个运行时钟提供发压和采样，保留原业务负载、八 Worker 与三同步投票。 |
| Test Results | 双机冒烟和正式 Tick 门槛通过。正式供给与时隙失败。 |
| Benchmark Results | 82/120 轮，83 轮超时隙，8,590 次输入错误，最慢 19.316515 Hz。已用两种方式验证。 [正式结果](../benchmark/phase-9-native-split-windows-bot-hints16k.json) |
| Known Limitations | 完整 Windows 本地 16K 窗口只有一轮。 |
| Risks | Windows 发压到六个 Mac Worker 的转发请求尾延迟。 |
| Next Phase | 对原性能达标的 Mac Bot 设计具有原始证据的跨机因果窗口。 |


### Phase 9 · 双机因果采样窗口

| 项目 | 结果 |
|---|---|
| Completed | 同时保留原始 Bot 墙钟和 Windows 原始单调采样的双机实机取证。 |
| Code Changes | 研究分支 `research/mmo-native-t-edges-causal-clock` 增加窗口探测、原始证据及保守节拍。 |
| Architecture Decisions | 不改系统时钟，实际供给和槽位判断使用原 Bot；节拍按完整 600 秒分母核验。 |
| Test Results | 355 项工具测试和实机冒烟通过。正式资源、八 Worker 同实例及原生传输证据通过。 |
| Benchmark Results | 120/120 轮，输入和观察各 1,200,000 次，应用、Tick 和采样错误为零，最低 19.263333 Hz。存在一轮 9.849250 ms 超时，严格未通过。已用两种方式验证。 [正式结果](../benchmark/phase-9-native-split-causal-clock-10k.json) |
| Known Limitations | 首个完整因果窗口仍保留一轮尾延迟失败。 |
| Risks | 五秒时隙内输入和观察尾延迟仍可能叠加超限。 |
| Next Phase | 固定同一构建、场景与门槛复测。 |


### Phase 9 · 双机扩展 MMO 容量验收通过

| 项目 | 结果 |
|---|---|
| Completed | 双机原生固定扩展档完成严格 600 秒容量验收。 |
| Code Changes | 主线包含 16K 守卫路由及选配原生 KV。正式夹具和验收二进制的源码版本另行固定。 |
| Architecture Decisions | H/I 持久存储分盘、三同步投票、六 Mac 与两 Windows Worker、Mac 16K Bot。 |
| Test Results | 定向竞态、全库默认回归、默认与原生模块静态检查通过。实机正式复跑的供给、身份、原生传输和采样门槛通过。 |
| Benchmark Results | 100,000 实体，10,000 移动者和 10,000 观察者。120/120 轮，输入和观察各 1,200,000 次，零超时隙与错误，最低 19.183333 Hz。最大启动延迟 2.157083 ms。已用两种方式验证。 [复跑证据](../benchmark/phase-9-native-split-causal-clock-10k-recheck.json) |
| Known Limitations | 同配置两次完整因果窗中首轮有一次超时。结果对应固定构建、布局和硬件。 |
| Risks | 生产环境的物理投票故障域及持续尾延迟受部署约束。 |
| Next Phase | 任意物理宿主退出后的持续写入，需要第三个独立投票故障域及实机证据。 |

### Phase 9 · 原投票成员取证

| 项目 | 结果 |
|---|---|
| Completed | 完成故障前后 mTLS 采集、原投票身份核对及本机轮换演练。 |
| Code Changes | 新增 `tools/etcd_quorum_audit.py`、判定逻辑测试和 Linux 多主机部署取证命令。 |
| Architecture Decisions | 从每个存活端点分别读取完整投票成员表，按故障前的集群、成员和连线配置核对。TCP 观测和物理隔离分别取证。 |
| Test Results | 本机轮换硬停每个 etcd 进程均通过，覆盖 Leader 重新选举和两个存活端点的新提交读取。全套 Python 工具测试通过。 [演练记录](../benchmark/phase-9-etcd-quorum-audit.md) |
| Benchmark Results | 容量沿用双机严格通过的原有实测窗口。 [容量证据](../benchmark/phase-9-native-split-causal-clock-10k-recheck.json) |
| Known Limitations | 本机演练覆盖 etcd 进程故障。整机验收还需物理隔离、存活 Gateway 和业务回执证据。 |
| Risks | 现场需在候选故障域之外观测。任一故障域退出后，余下成员需保有独立磁盘、网络及客户端入口。 |
| Next Phase | 在获准的三个独立物理故障域逐台注入并记录端到端恢复。 |

### Phase 9 · 三故障域部署配置

| 项目 | 结果 |
|---|---|
| Completed | 从三台主机地址生成按域分发的专用 World 配置，覆盖三个投票成员、三个入口及跨域备用。 |
| Code Changes | 部署生成器、Worker 实例单元、共用三 Cell 布局、配置回归及 CI。 |
| Architecture Decisions | 同域角色在一个 IPv4 上使用独立端口，活动 Worker 和自己的备用 Worker 分处不同域，Gateway 使用跨域发现地址。 |
| Test Results | systemd 单元验证、工具回归以及生成配置的本机 Docker 逐组硬停通过。两个原存活成员分别读取已确认及新业务回执。 [演练报告](../benchmark/phase-9-three-domain-deployment.md) |
| Benchmark Results | 存活入口原会话恢复的本机观测上界最大为 7.795361565 秒，已用两种方式验证。 |
| Known Limitations | 生成器需要实际 DNS 与签发的证书。演练范围为单宿主 Docker。 |
| Risks | 现场部署核对独立物理故障域、投票磁盘和存活的客户端入口。 |
| Next Phase | 使用生成配置在三个获准物理域逐台执行端到端故障验收。 |

### Phase 9 · 人工整域故障验收

| 项目 | 结果 |
|---|---|
| Completed | 对生成的拓扑启动单轮人工整域故障验收，复用已验证的会话序列、围栏与精确回执检查。 |
| Code Changes | 增加 `tools/host_loss_acceptance.py`、拓扑回归以及运行命令。 |
| Architecture Decisions | 先建立失效入口和存活入口的会话，由 nonce 绑定申请与许可。探测工具核对投票与入口，设施操作者执行故障。 |
| Test Results | 本机 Docker 三组独立硬停通过，保持在线的故障标记对照被拒绝，Python 工具及部署配置测试通过。 |
| Benchmark Results | 客户端原会话恢复上界、投票身份和业务回执均已归档和独立复算。 [演练数据](../benchmark/phase-9-operator-host-loss.md) |
| Known Limitations | 恢复时间为本机演练观测，现场物理隔离由独立设施记录。 |
| Risks | 现场恢复依赖原多数派，以及跨故障域可达的入口和备用 Worker。 |
| Next Phase | 在三个获准独立物理域运行同一验收，归档设施记录和实际客户端恢复时间。 |

### Phase 9 · V2 带载连续故障

| 项目 | 结果 |
|---|---|
| Completed | 在固定 MMO 发压窗先硬停存储 Leader，再硬停主 Worker。验证了原投票多数派、原 Gateway 会话、旧围栏和定时器。 |
| Code Changes | 带载恢复工具支持 `--leader-first`，离线工具核对进程、原成员、业务时间和故障间运动提交。 |
| Architecture Decisions | 故障只作用于回环夹具自身进程。存储恢复需由原多数派读取旧值及确认新写入，才能继续主 Worker 故障。 |
| Test Results | 本机组合恢复验收及 Python 工具回归通过。首次整批复用检查未通过，复跑保留该检查。 |
| Benchmark Results | 24/24 轮，37 次应用错误。原会话恢复观测上界 4.385659775 秒。数据已用两种方式验证。 [实测报告](../benchmark/phase-9-v2-loaded-quorum-loss.md) |
| Known Limitations | 本机两次进程故障。满负载整机退出仍待现场测量。 |
| Risks | 全发压窗口记录了输入和观察失败。 |
| Next Phase | 使用目标负载与真实物理故障域完成逐台故障验收。 |

### Phase 9 · MMO 固定时隙恢复

| 项目 | 结果 |
|---|---|
| Completed | 在实际连续进程故障中完成绝对时隙内的 MMO 输入与整帧恢复验收。 |
| Code Changes | Bot 增加 `-mmo-round-recovery`，独立记录应用层重放计数。带载夹具和复核脚本支持同规格对照。 |
| Architecture Decisions | 首次供给完整派发后只重放暂时不可用的输入，保留原操作 ID、速度和目标；整帧按原权限重新获取。 |
| Test Results | 全库短测、定向 Go 竞态与 Python 工具测试通过。 |
| Benchmark Results | 同构建关闭组 40 次应用错误，启用组零应用错误及零轮次超时，24/24 轮。计数已用两种方式验证。 [实测](../benchmark/phase-9-mmo-slot-recovery.md) |
| Known Limitations | 复跑覆盖本机 5,000 实体的进程故障。 |
| Risks | 对照中启用组的输入阶段最大耗时与 HTTP 请求数增加，均按原时隙计入。 |
| Next Phase | 在目标容量和物理故障域中复验客户端恢复及供给。 |

### Phase 9 · 万实体固定时隙带载恢复

| 项目 | 结果 |
|---|---|
| Completed | 万实体 MMO 本机连续终止 Leader 和活动 Worker 的严格验收通过。 |
| Code Changes | 合并备用扫描控制读取，扩大有索引分页，缩短备用探测，复用紧凑运动页的物理证据。工具核对全窗节拍及完整观察供给。 |
| Architecture Decisions | 保留租约失效、CAS 围栏及最终拓扑发布。索引仅提供位置提示，数据库校验基行、运动页及进度。分批重试独立处理迁移副本。 |
| Test Results | 陈旧运动页使整批 CAS 被拒绝。超预算减半回归在旧构建中复现了永久终态回执缺失，修复后通过。全库 Go 回归、原生候选接续、V1/V2 接管、旧版本写者围栏、定向竞态、静态检查及 306 项 Python 工具测试均通过。 |
| Benchmark Results | 10,000 实体，1,000 移动者及 1,000 观察者。24/24 轮，输入和观察各 24,000 次，零应用错误和轮次超时。恢复上界 3.889076372 秒，其余 Worker 最低 19.450000 Hz。已用两种方式验证。 [实测](../benchmark/phase-9-loaded-recovery-10k.md) |
| Known Limitations | 样本使用单宿主 Docker。已验十万实体双机容量与本轮故障验收使用不同的固定负载。 |
| Risks | 受影响 Cell 的写入等待租约失效和串行接管，记录更大或持久化尾延迟升高会增加暂停。 |
| Next Phase | 测量更大受影响 Cell 的接管时隙。第三个独立投票故障域可用后，验证任意物理宿主退出时的端到端写入。 |

### Phase 9 · 扩大受影响 Cell 的接管验收

| 项目 | 结果 |
|---|---|
| Completed | 新增 25,000 实体严格带载故障档，并归档普通卷、NOCOW、原生 gRPC 对照。四轮严格供给均未通过。 |
| Code Changes | 主线接入较大负载档、接管计数校验和可复核的存储与传输选项。紧凑分页候选位于 `research/phase9-loaded-recovery-25k`。 |
| Architecture Decisions | 候选在全部权威及持久围栏内使用已确认的游标修订推进，并按物理列表核算事务限额。失去确认时从存储恢复。 |
| Test Results | Python 工具全量回归通过，万实体严格证据重放一致。候选的 Go 权威及 Worker 回归与中间批次丢确认的原生 etcd 回归通过。 |
| Benchmark Results | 源 Cell 持有 3,104 实体。最短新写入恢复上界 5.759616183 秒，完成 23/24 轮、95 次应用错误。原回执、接管计数及定时器核验通过。供给、确认和节拍已用两种方式验证。 [结果及复现](../benchmark/phase-9-loaded-recovery-25k.md) |
| Known Limitations | 结果来自同一宿主机的独立回环进程。候选性能取证仍需重复样本。 |
| Risks | 处理批次与读取涉及不同的持久路径。普通 Btrfs 样本显示多数派写入延迟可能令多个 Worker 的租约同时到期。 |
| Next Phase | 采集分批接管的各阶段耗时，再验证合并读取或并行处理的收益。物理故障验收需要第三个独立投票故障域。 |

### Phase 9 · 并行接管通过 25,000 实体门槛

| 项目 | 结果 |
|---|---|
| Completed | 在本机隔离容器中通过 25,000 实体严格带载两次故障场景。 |
| Code Changes | 增加接管分阶段计时。紧凑运动页使用有界并行移交失联源记录，合并持久游标检查点。 |
| Architecture Decisions | 每个子批保留权威和物理状态围栏。子批确认齐备才推进游标。不确定结果从持久游标恢复。最终路由和回执单独原子发布。 |
| Test Results | 定向竞态回归覆盖子批明确拒绝、落盘后丢确认及后续窗口丢确认。真实三票 etcd 回归同时覆盖子批和最终发布确认丢失，核对原 Gateway 会话及一次 Epoch 更新。备用接管与故障转移分布式测试、引擎与存储回归、Go 静态检查及 Python 工具测试通过。 |
| Benchmark Results | 24/24 轮，输入和观察各 24,000 次，零应用错误和超时轮，最低 19.608333 Hz。原会话首笔写入恢复上界 3.874731974 秒，受影响 Cell 接管前后均为 3,104 个权威实体。已用两种方式验证。 [完整证据及前置失败样本](../benchmark/phase-9-standby-phases.md) |
| Known Limitations | 样本在同一物理宿主上完成，名义负载持续 120 秒。 |
| Risks | 多个投票成员共享底层存储。接管的尾延迟与故障后的多数派写入能力受实际故障域和存储调度影响。 |
| Next Phase | 在独立物理投票故障域验证任意宿主退出后仍可持续写入，并复核实际 RTO。 |

### Phase 9 · 确认租约失效后的监督恢复

| 项目 | 结果 |
|---|---|
| Completed | Worker 在确认自己丧失租约及成员资格后退出。真实 Compose 环境由 Docker 自动重启并恢复其权威 Cell。 |
| Code Changes | Worker 的 Tick 与后台任务共享可带原因取消的上下文。启用租约的 Worker 按终止原因退出。HA Compose 为 Worker 配置失败重启。 |
| Architecture Decisions | 租约确认与线性成员读共同决定退出。新进程以新的 incarnation 注册，恢复事务继续受拓扑、成员、Epoch 和 Fence 限制。 |
| Test Results | 定向竞态、存储断链、失去多数派、进程暂停后自然过期、无备用时原地恢复及备用已发布后旧路由拒写通过。引擎、存储和静态检查通过。早期协议兼容子用例因缺少预编译旧 Worker 跳过。 |
| Benchmark Results | Compose 撤销租约后 1.319587750 秒确认新写入。同一提交的 25,000 实体回归完成 24/24 轮，应用错误为零，最低 19.675 Hz。已用两种方式验证。 [恢复与回归证据](../benchmark/phase-9-worker-lease-restart.md) |
| Known Limitations | 自动重启样本针对单宿主内的一次租约撤销。端到端恢复耗时由进程监督、存储和业务路由共同决定。 |
| Risks | 多数派不可用时，确认及新的业务提交需要等待存储恢复。 |
| Next Phase | 继续验证部署故障域覆盖。任意一台物理主机退出后的持续写入仍需第三个独立投票故障域。 |

### Phase 9 · 25,000 实体十分钟带载故障

| 项目 | 结果 |
|---|---|
| Completed | 新增长窗夹具及严格离线复核。首次全程样本通过恢复正确性核验，严格供给尚未通过。 |
| Code Changes | 固定 600 秒供给，按模式校验两次故障时隙和持久计时器截止时间，保留原 Gateway 会话的时间证据。 |
| Architecture Decisions | 故障前的见证有界等待独立配置，沿用故障后的恢复时限。继续核对线性多数派、权威围栏及真实成功 Tick。 |
| Test Results | Python 工具全量回归、Go 见证竞态回归通过，两份历史短窗的验证结果逐字节一致。 |
| Benchmark Results | 119/120 轮，64 次应用错误，首笔新写入恢复上界 5.912645134 秒，全窗最低 18.933333 Hz。3,104 个权威实体接续，持久定时器单次结算。已用两种方式验证。 [证据及复现](../benchmark/phase-9-recovery-25k-soak.md) |
| Known Limitations | 单物理宿主、同一工作量的首次十分钟带载故障样本。 |
| Risks | 失去投票成员后，两个存活成员的物理压缩重合可与正常读写及接管竞争。 |
| Next Phase | 保留固定发压、故障时点及通过门槛，对照备用写入路由及存储压缩。实际整机故障仍待独立物理域。 |

### Phase 9 · 备用 Worker 优先写入 Leader

| 项目 | 结果 |
|---|---|
| Completed | 完成同一十分钟工作量的备用写入对照，验证实际路径和接管后的权威状态。 |
| Code Changes | 新增备用专用发压开关，采集完整启动参数、接管前后指标和成功写入 ACK 计数。 |
| Architecture Decisions | 优先写入沿用已存在的 Leader 提示和事务重试限制。未确认结果继续通过读侧恢复。该优化由备用 Worker 单独显式启用。 |
| Test Results | 322 项 Python 工具回归及 Go 计数器、事务不确定性、监控生命周期的定向竞态测试通过。两份已有长短窗的离线输出逐字节一致。 |
| Benchmark Results | 119/120 轮，33 次应用错误，最低 19.608333 Hz。原会话首笔新写入为 4.410574553 秒，备用优先路径确认计数增长 155。数据已用两种方式验证。 [实测](../benchmark/phase-9-recovery-25k-soak.md#仅备用-worker-优先写入-leader) |
| Known Limitations | 源 Worker 停机所在轮的输入与观察未全部完成，严格供给未通过。 |
| Risks | 双投票成员物理压缩与接管并行，单次对照存在后端负载波动。 |
| Next Phase | 保持原配置和故障时隙，对照合并源标记读取的接管实现。 |

### Phase 9 · 合并备用接管的源标记读取

| 项目 | 结果 |
|---|---|
| Completed | 通过 25,000 实体、十分钟、固定供给的 Leader 与 Worker 连续故障验收。 |
| Code Changes | 源标记合并为每个持久检查点一次有界线性读，保留原有实体读取批量、并发和写事务预算。 |
| Architecture Decisions | 源范围围栏阻止新增标记。各实体读写继续验证最新权威，所有子批确认后推进检查点。短页按返回的最后一个标记推进，`more` 保留余下扫描。 |
| Test Results | 全库短竞态、Go 静态检查、检查点丢失确认和短页恢复回归通过。真实三投票 etcd 的紧凑 V1、Guarded V2 接管与旧 Worker 拒写子进程竞态回归通过。 |
| Benchmark Results | 120/120 轮，输入和观察各 120,000 次，零应用错误及超时隙，最低全窗节拍 19.763333 Hz。源标记读取从 23 次降到 4 次，原会话首笔新写入用时 4.070533005 秒。数据已用两种方式验证。 [实测](../benchmark/phase-9-recovery-25k-soak.md#合并源标记读取后通过十分钟严格验收) |
| Known Limitations | 通过样本来自单宿主 Linux 容器。运行时计数器累计记录 6 次内部 Tick 失败，成功节拍满足原门槛。 |
| Risks | 恢复尾延迟受底层同步写入及压缩调度影响。实际物理环境需独立测量。 |
| Next Phase | 具备第三个独立物理投票故障域后，完成任意一台物理宿主掉线时的持续写入验收。 |

### Phase 9 · 整组掉线时序与全世界写入

| 项目 | 结果 |
|---|---|
| Completed | 三个本机逻辑组轮换硬停均通过，保留被测组备用 Worker 的反例被拒绝。 |
| Code Changes | 在会话恢复前以原 IP 核对目标域两个 Worker、Gateway 和投票成员，写入前后再次验证目标入口和两个 Worker。加入两个未换主 Cell 的独立写入及回执核验。 |
| Architecture Decisions | 沿用故障 nonce、原投票成员身份和原权威回执。恢复上界包含故障后的端口观测，故障动作仍由操作者执行。 |
| Test Results | Python 工具全量回归通过。使用单宿主 Docker 网络命名空间执行全组硬停和部分停机。独立复核再次核对原始故障时序和回执。 |
| Benchmark Results | A、B、C 原会话恢复上界分别为 7.747678377、7.300393293、7.578780782 秒。各轮三个 Cell 都可提交，两个原存活投票成员读回相同回执。数据已用两种方式验证。 [实测](../benchmark/phase-9-operator-host-loss.md#全部角色下线与各-cell-写入) |
| Known Limitations | TCP 观测覆盖验收采样点，实际物理隔离依赖现场设施的独立记录。 |
| Risks | 两个物理故障域无法用三票多数派覆盖任意一个域退出。 |
| Next Phase | 在第三个独立且已授权的物理投票故障域就绪后运行同一验收。 |

### Phase 9 · 整组故障现场产物离线复核

| 项目 | 结果 |
|---|---|
| Completed | 可从保存的三域拓扑、Mesh 布局、原投票观测及客户端回执独立复核一次故障。 |
| Code Changes | 新增离线复核工具，沿用 Gateway 原始帧、投票观测和精确回执协议。线上模式保留 DNS 及端口探测。 |
| Architecture Decisions | 用原始观测重建成员、时序和回执。离线工具绑定本轮拓扑、原地址与 World/Space，读取布局所需的 Mesh 字段。 |
| Test Results | Python 工具全量测试通过。实测 A、B、C 成功轮通过离线复核，实际部分停机与七份独立篡改对照均被拒绝。 |
| Benchmark Results | 原始恢复上界、每轮三个可写 Cell 与四个新会话已用两种方式验证。 [原始产物复核](../benchmark/phase-9-operator-host-loss.md#现场产物离线复核) |
| Known Limitations | 离线工具证明已记录的应用与投票观测。物理隔离由独立设施记录证明。 |
| Risks | 现场需要归档同轮原始目录、相应部署布局和真实物理故障证据。 |
| Next Phase | 在第三个独立物理投票故障域上线后执行现场轮换，并复核保存的产物。 |

### Phase 9 · Cell 集合兴趣区域

| 项目 | 结果 |
|---|---|
| Completed | 本地和分布式查询支持不连续 Cell 集合。保留观察可共享选中范围的远端订阅。 |
| Code Changes | 兴趣层从分区快照构造半开子区域。Space 查询选中子区域，Mesh 查询及保留观察复用现有候选协议。 |
| Architecture Decisions | 区域固定在创建时的几何快照。拓扑改界后可用新布局和同一组 CellID 重新构造。旧协议与超过候选预算的请求可回退到精确过滤。 |
| Test Results | 全库短竞态、Go 静态检查及真实 Worker 接管和保留订阅回归通过。原生进程和传输级测试均核对半开边界、未选间隙和远端订阅。本地测试覆盖改界后保留原几何或重建选择。 |
| Benchmark Results | 本轮以边界、远端引用和不可达未选 Worker 的功能验收为准。 [真实进程用例](../../tests/distributed/cell_set_aoi_test.go) |
| Known Limitations | 采用旧协议或超过候选预算时，外包络查询可能触达间隙中的 Worker。位置与权威解耦时，可能需要从任一权威 Worker 取候选。 |
| Risks | 频繁改界时，跟随 CellID 的应用应使用新布局重新建立观察区域。 |
| Next Phase | 继续保留实际物理投票故障域的现场验收。 |

### Phase 9 · 持久行军暂停、续行和变速

| 项目 | 结果 |
|---|---|
| Completed | SLG Profile 支持冻结、续行及运行中加减速。Worker 重启后可读回暂停余程，续行可跨区。 |
| Code Changes | 通过 `Pause`、`Resume` 和 `ChangeSpeed` 生成现有模拟计划，原子替换路线组件、插值位置和行军定时器组。 |
| Architecture Decisions | 续行保留原余程时长，变速从当前插值位置重算。暂停使用原停止状态加可选余程字段，旧 Profile 仍显示冻结位置。 |
| Test Results | 确定性时钟、权限、重复 ID、清除旧计时器和旧格式兼容通过。全库短竞态、`go vet` 及原生双 Worker 进程竞态回归通过。 |
| Benchmark Results | 原生回归以持久状态及提交日志两种方式验证：取消的事件均未结算，有效事件各结算一次。 [用例](../../tests/distributed/slg_march_control_test.go) |
| Known Limitations | 变速和暂停适用于尚有余程的活动路线。历史已终止的路线无余程可续行。 |
| Risks | 并发路线改动仍需处理原版本冲突和原 ID 回放。 |
| Next Phase | 继续保留实际物理投票故障域的现场验收。 |

### Phase 9 · SLG 跨区战斗条件结算

| 项目 | 结果 |
|---|---|
| Completed | SLG 本地和 Mesh 战斗统一使用权威源锚点与目标条件提交。 |
| Code Changes | 从权威读取源部队并绑定已准备命令，提交复用核心条件结算协议。缺少条件接口的 Runtime 返回能力错误。 |
| Architecture Decisions | 同一模拟时刻插值双方。目标事务复核源修订、Epoch、成员、拓扑和目标公开版本。原操作 ID 重放先核对持久回执。 |
| Test Results | 本地测试覆盖源移动、暂停、所有者变化、目标版本冲突、旧能力和旧回执。真实双 Worker 验证源跨区后旧锚点被拒绝、提交确认丢失后重放及唯一目标回执。全库短竞态、`go vet` 和原生条件结算竞态回归通过。 |
| Benchmark Results | 目标状态及持久日志两种方式验证仅结算一次，过期操作无回执。 [真实进程用例](../../tests/distributed/slg_cross_cell_battle_test.go) |
| Known Limitations | 距离以采样模拟时刻为准。本原语结算单一目标。 |
| Risks | 自定义 Runtime 接入战斗需提供权威条件结算。 |
| Next Phase | 继续保留实际物理投票故障域的现场验收。 |

### Phase 9 · Chunk 集合与拓扑空间查询

| 项目 | 结果 |
|---|---|
| Completed | 在本地 Real/Ghost 查询和 Mesh 中使用通用 Chunk 集合。提供已提交布局的相交 Cell 和边邻接查询。 |
| Code Changes | 增加 `interest.ChunkSet`、二进制浮点网格边界转换及 Space 查询。Mesh 复用已有子区域及保留观察协议。 |
| Architecture Decisions | Chunk 选择绑定稳定网格。边邻接要求公共边界有正长度、支持 T 型交会。浮点区间按可表示闭边界查询。 |
| Test Results | 精确有理数分别核算区间端点和网格归属。全库短竞态、静态检查及真实 etcd 多 Worker 定向竞态通过。测试覆盖改界、Real/Ghost 查询、未选中 Worker 停机、远端更新和共享引用释放。 |
| Benchmark Results | 稀疏本地对照的子区域查询中位数为 9,522 ns/op，外包络加过滤为 1,488,445 ns/op。结果已用两种方式验证。 [方法和样本](../benchmark/results.md#本地不连续-chunk-查询) |
| Known Limitations | 早期协议或超过候选预算时使用外包络加精确过滤，该路径可能访问间隙 Worker。 |
| Risks | 固定独立权威的候选必须覆盖可能持有被选实体的供应者。 |
| Next Phase | 具备第三个独立物理投票故障域后，执行任意物理宿主下线后的写入验收。 |

### Phase 9 · 大范围 Chunk 位图路由

| 项目 | 结果 |
|---|---|
| Completed | 超出矩形预算的通用 Chunk 选区可通过位图读取和保留订阅。空间跟随权威的读取可跳过位图无交集的 Worker。 |
| Code Changes | 按需生成稳定 Chunk 位图。候选路由对每个 Cell 裁剪外包络并检测已置位区间，兼容旧节点拒绝位图后的精确外包络回退。 |
| Architecture Decisions | 普通、分页及保留观察复用原位图协议。独立权威和可在远端投影视图的全局类型继续覆盖全部潜在供应者。坐标换算超限时保守保留候选。 |
| Test Results | 逐 Chunk 枚举校验位图相交。隔离基线的三 Worker 用例在间隙 Worker 被硬停后读失败，修复后普通查询及保留观察能读选中远端新增实体。真实 etcd 子进程竞态覆盖共享及释放订阅。全库短竞态、静态检查、Go 1.23.0 定向测试及旧协议 HTTP 回归通过。 |
| Benchmark Results | 本轮采用故障前后功能对照。位图选择包含 258 个 Chunk，输入计数及线上置位数已用两种方式验证。 [回归](../../tests/distributed/chunk_set_aoi_test.go) |
| Known Limitations | 超过位图跨度预算或遇到旧协议时仍用外包络加精确过滤。后续网络请求可能依赖间隙中的 Worker。 |
| Risks | 固定独立权威和全局投影的供应者范围不由存储位置推断。 |
| Next Phase | 具备第三个独立物理投票故障域后，验证任意物理宿主下线后的写入。 |

### Phase 9 · 同一 Hybrid 世界的分 Cell 节拍

| 项目 | 结果 |
|---|---|
| Completed | 同一世界的 Cell 可使用不同的 Tick 和事件周期。跨区后采用目标步长，原绝对期限与回执不变。 |
| Code Changes | 新增按 Cell 的 Mesh 配置和周期指标。Worker 在事件调度、标量和批量运动、移交中使用所属 Cell 的配置。均衡器按每个报告的 Cell 周期校验其新鲜度。 |
| Architecture Decisions | 无单独配置的 Cell 继承全局值。Cell 可预配置为独立事件周期或组合轮次。节拍在 Worker 启动时固定，同一 Cell 的备用进程读取同一配置。 |
| Test Results | 隔离基线忽略 Cell 步长，迁移位置和公开版本错位。修复后的真实 etcd 双 Worker 验证源和目标各自推进、定时器移交并在目标单次结算、旧权威拒写。全库短竞态、Go 静态检查和既有 Hybrid 原生竞态回归通过。 |
| Benchmark Results | 原生回归采集双方实际 Tick 和事件轮询，并从已持久迁移位置及公开版本分别核对运动步长。该测试验证节拍和移交语义。 [原生用例](../../tests/distributed/cell_cadence_test.go) |
| Known Limitations | 节拍为部署配置。变更后需要以新配置启动相关 Worker。独立事件周期沿用持久 Worker 的调度模型。 |
| Risks | 运维时须同步同一 Cell 的主备配置。时钟偏差和存储延迟仍影响实际到期执行时间。 |
| Next Phase | 具备第三个独立物理投票故障域后，验证任意物理宿主下线后的写入。 |

### Phase 9 · 主线十分钟连续故障与业务回执复验

| 项目 | 结果 |
|---|---|
| Completed | 主线构建通过 25,000 实体的十分钟固定供给及两次计划故障。原会话读写证据关联到同一原投票多数派。 |
| Code Changes | Leader 故障夹具和离线校验增加对两个原存活成员的精确业务回执读取。新构建记录采集器源文件摘要。 |
| Architecture Decisions | 在持久定时器核验后采集，各原存活成员执行一次有界线性一致读。以同次读响应的成员身份和预定时序核对业务回执。 |
| Test Results | 实测补采原会话两条旧回执和一条新回执，旧 Fence 拒写且定时器只结算一次。Python 工具全量回归通过。历史验收产物可按原结果重放。 |
| Benchmark Results | 120/120 轮，输入和观察各 120,000 次，零应用错误及超时隙。最低成功 Tick 为 19.773333 Hz，原会话新写恢复用时 3.389129295 秒。数据已用两种方式验证。 [本轮证据](../benchmark/phase-9-recovery-25k-soak-864a8a3.json) |
| Known Limitations | 本轮故障在单宿主 Linux 容器内执行。 |
| Risks | 物理故障后的可用性仍取决于独立投票成员和存活的入口。 |
| Next Phase | 在第三个独立物理投票故障域可用后，逐台验证物理宿主掉线后的持续写入。 |

### Phase 9 · 自动回执采集端到端复验

| 项目 | 结果 |
|---|---|
| Completed | 主线原生夹具在本机万实体双故障负载窗口内自动产出原 Gateway 回执证据，并通过离线复核。 |
| Code Changes | 归档构建、正式负载、故障时序、原投票成员和离线反例证据。 |
| Architecture Decisions | 使用原先的 120 秒固定供给及故障时隙，沿用已验的同步存储与备用优先写入配置。 |
| Test Results | 两个原存活成员返回相同精确回执。删除证据文件与替换成员身份的离线反例均被拒绝。 |
| Benchmark Results | 完成 24/24 轮，输入和观察各 24,000 次，无应用错误及超时隙。最低成功 Tick 为 19.750000 Hz，原会话新写恢复用时 3.292745565 秒。已用两种方式验证。 [本轮证据](../benchmark/phase-9-loaded-recovery-10k-automatic-gateway.json) |
| Known Limitations | 本次验收的进程和存储在本机隔离容器中运行。 |
| Risks | 实际物理故障域的恢复须取证。 |
| Next Phase | 在第三个独立物理投票故障域可用后，逐台验证物理宿主掉线后的持续写入。 |

### Phase 9 · 本地 SLG 摄像机候选查询

| 项目 | 结果 |
|---|---|
| Completed | 本地 SLG 摄像机使用精确矩形候选或有界 Chunk 位图，并保留视口外存储的行军锚点。 |
| Code Changes | Space 增加实体类别索引。重叠候选在复制公开字段前按实体 ID 去重。本地 Profile 实现两个候选查询接口。 |
| Architecture Decisions | 空间与类别索引在同一读锁内合并，授权、插值和 LOD 由 Profile 处理。 |
| Test Results | 通过全库短竞态、静态检查、Go 1.23 定向测试及真实 etcd 跨 Worker 摄像机回归。 |
| Benchmark Results | 本地微基准中位数为 6,589 ns/op，全图扫描为 2,487,928 ns/op。持久 Mesh 的本机标准 SLG 复验完成 110,000 实体、3/3 轮，最慢成功节拍 19.128292 Hz，应用与 Tick 错误和超时隙均为零。已用两种方式验证。 [实测](../benchmark/phase-9-local-slg-candidates.md) |
| Known Limitations | 部队候选仍覆盖整个 Space。持久容量工况在一台物理宿主上运行。 |
| Risks | 大量全局部队会增加观察投影开销。 |
| Next Phase | 在第三个独立物理投票故障域可用后，逐台验证物理宿主掉线后的持续写入。 |

### Phase 9 · 持久 Mesh 副本选择索引

| 项目 | 结果 |
|---|---|
| Completed | Worker 可为本地持久查询及远端重置启用空间桶与类别索引，支持矩形并集和稀疏位图。 |
| Code Changes | Feed 在同一发布锁维护索引、快照和历史。查询预算考虑桶探测及候选行数。超出预算时使用已发布状态扫描。 |
| Architecture Decisions | Mesh JSON 配置控制启用。全局部队候选按类别取得，Profile 继续执行轨迹插值和权限检查。 |
| Test Results | 原生 etcd 和真实 Worker 验证远端重置、同代次增量、离开删除和摄像机跨区投影。全库短竞态、Go 1.23.0 定向测试和静态检查通过。 |
| Benchmark Results | 13,750 副本工况的小视口从 195,686 ns/op 降至 33,655 ns/op，稀疏位图从 183,701 ns/op 降至 35,831 ns/op。跨桶批量发布增加 25.616466% 耗时。已用两种方式验证。 [测量与命令](../benchmark/phase-9-replica-spatial-index.md) |
| Known Limitations | 宽视口回退，已发布位置超出网格坐标后该 Worker 在重启前使用扫描。 |
| Risks | 高频跨桶移动会增加索引维护开销。 |
| Next Phase | 在第三个独立物理投票故障域可用后，逐台验证物理宿主掉线后的持续写入。 |

### Phase 9 · 副本索引实载及全域分页

| 项目 | 结果 |
|---|---|
| Completed | 将副本选择计数接入真实 Worker 容量验证，执行同构建索引开关对照，并在标准全图负载复验分页优先。 |
| Code Changes | 增加本地与远端重置分路径指标和聚焦摄像机夹具。SLG 全域快照复用 MMO 的分页优先接口。 |
| Architecture Decisions | 聚焦视口沿用原种子和行军供给。正式验收区分实际索引命中和扫描回退。完整快照采用既有分页及旧端点兼容。 |
| Test Results | 全库短竞态、静态检查、Go 1.23 定向测试、Python 工具测试及原生跨 Worker 回归通过。新核验器可读取历史标准产物。 |
| Benchmark Results | 聚焦对照两组均通过，索引组的 21 次远端重置及 3 次本地选择命中。110,000 实体全图开关两组未过节拍。分页优先复验消除 3 次超限请求，最慢 Worker 为 15.807907 Hz，窗口内发生重新选主。已用两种方式验证。 [五组证据](../benchmark/phase-9-replica-index-capacity.md) |
| Known Limitations | 标准视口全部回退扫描。分页节省观察工作，当前全图节拍和稳定 Leader 门槛仍未通过。 |
| Risks | 存储时延和实体期限任务成本需要分离。聚焦快照每组只有三个延迟样本。 |
| Next Phase | 优化标准档实体期限处理与存储耗时。物理宿主下线验收需要第三个独立投票故障域。 |

## Phase 9 · V5 到期路由标准容量

| 项目 | 结果 |
|---|---|
| Completed | 当前空间跟随 SLG 的 110,000 实体标准档通过。 |
| Code Changes | 到期跨 Cell 移交可复用 Worker 已观测的拓扑。容量夹具核对拓扑提示和 etcd Leader 读写选路的正式窗口证据。 |
| Architecture Decisions | 仅以已发布拓扑选择候选 Cell，原 Prepare 的实体、成员和拓扑校验继续约束冻结提交。已确认 Prepare 尚未发起或尚未写入时才可刷新路径。 |
| Test Results | 全库短竞态、真实 etcd 拓扑及成员故障定向测试、真实 Worker 宕机后恢复、静态检查与工具测试通过。 |
| Benchmark Results | 180 秒内 3/3 轮，最慢 Worker 18.615615 Hz，零应用、Tick 错误及超时隙。 [实测与复现](../benchmark/phase-9-slg-timer-route-capacity.md) |
| Known Limitations | 同宿主三投票成员的结果对应已记录的硬件、存储介质及配置。 |
| Risks | 本次正式通过组同时启用读写优先，单项收益与宿主 I/O 差异尚待独立对照。 |
| Next Phase | 独立物理投票故障域上的持续写入验收。 |

### Phase 9 · Windows H 盘备用并行冷读带载验收

| 项目 | 结果 |
|---|---|
| Completed | 完成 25,000 实体、600 秒、先硬停 Leader 再硬停源 Worker 的 H 盘固定 VHDX 复测。 |
| Code Changes | 仅备用 Worker 可配置冷读并行度，夹具核对备用实际启动配置、前后计数与主 Worker 的隔离。 |
| Architecture Decisions | 保留三同步投票、原故障时序、围栏事务及固定供给门槛，来宾 WAL 和数据库挂载使用独立 H 盘 ext4。 |
| Test Results | Python 和 Ruby 独立核对原多数派回执、原 Gateway 会话、3,104 实体接管、旧 Fence 拒写、定时器单次结算和试验环境回滚。 |
| Benchmark Results | 备用激活前零批、接管后确认 37 批。七个未停机 Worker 最低 19.478333 Hz，首笔新写入恢复上界 4.980979734 秒。完成 119/120 轮，109 次逻辑操作错误，严格容量未通过。 [实测及复现](../benchmark/phase-9-recovery-25k-soak.md#windows-h-盘备用并行冷读复测) |
| Known Limitations | 同一构建也提高了检查点批次并发上限。三票共享一个物理宿主。 |
| Risks | 源 Worker 故障轮仍可中断，现有两轮不足以确定各优化对尾延迟的影响。 |
| Next Phase | 延续原负载及判定门槛复测恢复路径。待第三个独立投票故障域可用后，进行物理宿主轮换退出验收。 |

### Phase 9 · Windows H 盘守卫输入直连备援验收

| 项目 | 结果 |
|---|---|
| Completed | 完成 25,000 实体、600 秒、先硬停 Leader 再硬停源 Worker 的 H 盘固定 VHDX 对照。 |
| Code Changes | 固定供给 Bot 可使用独立备援地址，报告符合目标实体、地址、节点、Epoch 和实例校验的直连权威响应。 |
| Architecture Decisions | Gateway 保留原普通入口，备援列表限于守卫输入。三名原投票成员继续同步持久化，固定供给采用原门槛。 |
| Test Results | Python 与 Ruby 两种方式核对直连权威响应、原会话回执、3,104 实体接管、旧 Fence、定时器单次结算及环境回滚。 |
| Benchmark Results | 直连备援确认 6,747 次。七个未停机 Worker 最低 19.366667 Hz。完成 119/120 轮，118 次逻辑错误，严格容量未通过。 [实测与复现](../benchmark/phase-9-recovery-25k-soak.md#windows-h-盘守卫输入直连备援复测) |
| Known Limitations | 当前对照各一轮，原投票成员共享物理宿主。 |
| Risks | 源 Worker 故障轮仍有输入及观察缺口。 |
| Next Phase | 独立验证存储可达的旧权威在提前接管期间会被围栏拒写。第三个独立投票故障域可用后再验收真实物理宿主退出。 |

### Phase 9 · Windows H 盘提前围栏带载验收

| 项目 | 结果 |
|---|---|
| Completed | Windows H 盘 25,000 实体、600 秒严格容量验收通过。 |
| Code Changes | 备用按可配置的传输失败宽限期判定，只有事务确认后计一次提前围栏。夹具记录实际配置、前后指标和原始接管日志。 |
| Architecture Decisions | 在一个已绑定集群和成员版本的存储事务中删除源注册并保留接管记录。几何、三票同步持久化、负载供给和故障时序沿用原标准。 |
| Test Results | Python 与 Ruby 核对原多数派、原会话、旧 Fence、定时器与 H 盘回滚。三票真实进程回归和定向竞态验证源仍可达时的拒写和自退。 |
| Benchmark Results | 120/120 轮，零错误和超时隙。最慢的未停机 Worker 为 19.306667 Hz，原会话恢复上界 3.837322904 秒，提前围栏计数 0→1。 [实测与复现](../benchmark/phase-9-recovery-25k-soak.md#windows-h-盘一秒探测提前围栏复测) |
| Known Limitations | 三名投票成员共用一台物理宿主。原始证据只给出发布后确认围栏的日志时段。 |
| Risks | 探活链路长期失联可触发提前围栏。已验证原权威在存储仍可达情形下安全拒写，现场传输和故障域仍需复验。 |
| Next Phase | 第三个独立投票故障域可用后，执行物理宿主轮换退出并核对存活入口持续写入。 |

### Phase 9 · 本机 72,000 实体持久 MMO

| 项目 | 结果 |
|---|---|
| Completed | 持久 sticky MMO 在一个 APFS 宿主上通过两个 Worker 的 120 秒固定供给。实际跨 Worker 分页可汇集超过旧公开聚合预算的快照。 |
| Code Changes | 增加显式整图供应者协议和真实 Bot 路径计数。每 Worker 冷缓存可显式扩到 65,536 行。 |
| Architecture Decisions | 整图读取只使用配置内端点，前后确认同一集群、拓扑与供应者修订。每个游标仍受原预算约束。保持存储同步提交和 Worker 门槛。 |
| Test Results | 本机原生三票及两个真实 Worker 验证旧公开聚合超限、新路径得到完整公开投影、Epoch 去重和游标释放。 |
| Benchmark Results | 对照最慢约 0.960914 Hz。扩大缓存组最慢 19.472440 Hz，24/24 轮，输入和观察各 24,000 次，无错误及超时隙。已用两种方式验证。 [实测与复现](../benchmark/phase-9-durable-mmo-72k-apfs.md) |
| Known Limitations | 本轮使用一台物理宿主及 120 秒窗口。这个规模的十分钟、百万实体及独立物理故障域仍需实测。 |
| Risks | 更高实体密度仍受每 Worker 的冷缓存、标记保留和整图复制成本约束。 |
| Next Phase | 在更大范围复测持续负载，并在第三个独立投票故障域可用后执行逐宿主退出验收。 |

### Phase 9 · 双物理主机应用网络分区

| 项目 | 结果 |
|---|---|
| Completed | Mac 和 Windows 专用来宾之间完成双向应用网络分区、原会话接管及原三票复通。 |
| Code Changes | 本轮新增复现步骤、脱敏结果与原始回执校验摘要。 |
| Architecture Decisions | 同步 etcd 保留原三票及 2+1 物理布局。注入限制为专用应用转发与两个来宾容器的网络命名空间。 |
| Test Results | Windows 原 Leader 所在少数派拒写，Mac 原两票互相核对新写入；复通后三票均核对已确认数据。原 Gateway 会话保留两条回执，恢复输入生成一条新回执。 |
| Benchmark Results | 原会话首笔新写入 16.059212324 秒，恢复上界 16.167424282 秒。已用两种方式验证。 [实测与复现](../benchmark/phase-9-two-physical-host-partition.md) |
| Known Limitations | 两台物理宿主在试验中持续运行，采用单会话故障工况。 |
| Risks | Mac 失联会同时失去两票。 |
| Next Phase | 在第三个独立物理投票故障域可用后做逐台整机退出验收。 |


### Phase 9 · 三台物理主机上的应用容器组轮换停机

| 项目 | 结果 |
|---|---|
| Completed | 验证三台物理宿主部署下的应用容器组停机和原多数派持续写入。 |
| Code Changes | 增加离线复核和脱敏归档工具，保留失败轮次和原始文件摘要。 |
| Architecture Decisions | 原三票同步持久化，故障时由同一集群的两个存活成员读回原回执。每个 Cell 的备用 Worker 部署在不同于主 Worker 的宿主。 |
| Test Results | A、B、C 三轮均验证目标应用端口关闭、同一 Gateway 会话恢复、旧回执不变和两份幸存入口的全 Cell 新写入。 |
| Benchmark Results | 记录原会话恢复上界和各轮证据。 [实测与复现](../benchmark/phase-9-three-host-container-rotation.md) |
| Known Limitations | 试验故障范围是应用容器及其测试发布端口。 |
| Risks | 物理宿主和全部外部网络链路的真实退出仍须独立取证。 |
| Next Phase | 在已授权的隔离环境按设施签名要求完成逐宿主物理故障验收。 |

### Phase 9 · 扩大稀疏投影候选集和动态分片回归

| 项目 | 结果 |
|---|---|
| Completed | 在可选稀疏投影发布路径用有界位图匹配已证明的索引成员。验证自动拆分与合并期间的真实 MMO 输入及会话连续性。 |
| Code Changes | 复用投影锁内的位图，ID 较分散时走原有二分查找。增加同一 Gateway 会话在真实 Worker 自动拆合之间越界和更新的回归。 |
| Architecture Decisions | 精确索引成员、投影水位和权威围栏沿用原契约。 |
| Test Results | 全库短测试、投影定向竞态、自动拆合原生测试及两轮定向竞态通过。 |
| Benchmark Results | 单 Worker 的 125,000 候选投影发布微基准下降 68.827712%。已用两种方式验证。 [数据](../benchmark/phase-9-projection-inventory.md) |
| Known Limitations | 自动拆合回归走逐实体规范记录存储。高容量运动页仍限制动态改界。 |
| Risks | 高候选规模的持久化负载还需检查供应端分页和存储尾延迟。 |
| Next Phase | 扩大实际容量窗口并保留原节拍和时隙门槛。 |

### Phase 9 · 有界批量建档和整图快照聚合

| 项目 | 结果 |
|---|---|
| Completed | 可选持久 MMO 夹具按顺序批建静止实体。逐供应者合并已有序的整图快照。 |
| Code Changes | 建档保存幂等回执、封存同一授权并等待所有 Worker 投影。快照仍按权威 Epoch 和公开版本去重。 |
| Architecture Decisions | 夹具入口要求专用空 World 和两种既有运维凭据。快照保留集群、拓扑和成员复核。 |
| Test Results | 全库短测试、静态检查及 377 项 Python 测试通过。三投票原生 etcd 回归覆盖双 Worker 和八 Worker 的批次、封存与投影屏障。 |
| Benchmark Results | 八路百万唯一 ID 的聚合微基准前后均核对完整输出。 [数据](../benchmark/phase-9-supplier-aggregate-merge.md) |
| Known Limitations | 建档过程只覆盖固定独立权威。整个 Bot 建档中断后，用新的隔离 World 重试。百万行聚合尚未代表百万实体负载窗口。 |
| Risks | 供应端分页、整体 GC、真实持久化尾延迟仍需联合测量。 |
| Next Phase | 在同步三投票配置完成较大规模的真实固定供给窗口。 |

在同一两核 Linux 来宾，两组分别建齐 2,048 个实体。批量组建档耗时从 331.082331 秒降至 55.297863 秒。两组各完成 24 轮，但最慢 Worker 均低于 18 Hz。耗时及节拍已用两种方式验证。 [实测](../benchmark/phase-9-mmo-setup-batch.md)

同一 Windows 原生引擎和同步 NTFS 分盘环境完成两组 250,000 实体夹具。两 Worker 组未通过，最慢 11.806264 Hz。四 Worker 组通过 120 秒严格窗口，最慢 18.706621 Hz，输入和观察各 60,000 次且零错误。数据已用两种方式验证。 [实测](../benchmark/phase-9-windows-native-250k.md)

### Phase 9 · 扩大冷启动与稳态试验

| 项目 | 结果 |
|---|---|
| Completed | 记录 Mac 250,000 实体对照及 Windows 百万实体冷启动两组结果。 |
| Code Changes | 增加独立的已建立 AOI 工况和有界的投影退订例外检查，默认配置维持原样。 |
| Architecture Decisions | 初始全量同步留有独立证据。正式窗口的固定供给、权威及可见性围栏沿用原契约。 |
| Test Results | 全库短测试、静态检查、382 项 Python 测试及定向竞态回归通过。 |
| Benchmark Results | Mac 优化组完成 24/24 轮，节拍与时隙未通过。Windows 单机百万优化组完成 10/24 轮，节拍与轮次未通过。 [Mac](../benchmark/phase-9-mac-native-250k.md) · [Windows](../benchmark/phase-9-windows-native-million.md) |
| Known Limitations | 百万实体冷启动暂缺严格通过样本。 |
| Risks | 多宿主路径的事务延迟及稳态节拍仍需实际测量。 |
| Next Phase | 验证同一百万供给在原生双宿主及已建立 AOI 下的节拍。 |

### Phase 9 · 运动分类和双机取证

| 项目 | 结果 |
|---|---|
| Completed | 运动分类跳过已有静止证明的槽位，macOS 压测工具增加原生子进程采样。 |
| Code Changes | 工作样本提供按序的候选区间。资源采样在 `ps` 缺失或无法执行时读取已启动子进程的累计 CPU 与 RSS。 |
| Architecture Decisions | 冷实体起步仍查完整样本，权威写入及恢复走原围栏。原生采样按来源标记。 |
| Test Results | 全库短测试、静态检查、定向竞态及 387 项 Python 测试通过。 |
| Benchmark Results | 125,000 条记录的候选遍历中位数为 103.922 µs 与 8.417 µs。已用两种方式验证。 [局部微基准](../benchmark/phase-9-stamped-cold-reuse.md#运动候选遍历) |
| Known Limitations | 双机百万组有一次在正式启动信号后因沙箱采样失败而中断。没有正式评分。 [取证](../benchmark/phase-9-native-split-million.md#取证中断) |
| Risks | 整 Tick 的影响取决于冷库存可复用比例及权威存储耗时。 |
| Next Phase | 用采样预检和原容量门槛完成双宿主复测。 |

### Phase 9 · 双物理宿主百万实体正式窗口

| 项目 | 结果 |
|---|---|
| Completed | 双机放置与已建立 AOI 的取证通过，完成严格容量窗口。 |
| Code Changes | 本次正式窗口使用原封存引擎构建，实际进程证据由 Darwin 原生接口采集。 |
| Architecture Decisions | Windows 承担 Bot 与三个同步投票成员，Mac 和 Windows 各四个原生 Worker。 |
| Test Results | 独立核验通过实例身份、原生资源采集、初始观察与首轮增量。 |
| Benchmark Results | 建齐百万实体，严格容量 13/24 轮，最慢 8.312729 Hz。已用两种方式验证。 [实测](../benchmark/phase-9-native-split-million.md#正式窗口) |
| Known Limitations | 输入和 Worker 节拍未达门槛，观察帧零错误。 |
| Risks | 慢权威队列与每 Tick CPU 成本会同时约束输入阶段。 |
| Next Phase | 在现有权威和事务预算下测量静止布局、发布与命令队列优化。 |

### Phase 9 · 持久冷热路径与分批输入

| 项目 | 结果 |
|---|---|
| Completed | 合并已确认名册布局复用、稳定静止区间发布及按物理页分批的速度输入。 |
| Code Changes | 复用只接纳有双发布凭证且原本需要精确读取的槽位更新。发布和负载统计复用冷区间。可选模式每 Tick 接纳最多 48 条输入。 |
| Architecture Decisions | 单笔事务维持 28 条输入和原物理预算。冷启动或结果不明使用原逐行发布检查。 |
| Test Results | 全库短测试、静态检查、定向竞态及 388 项 Python 测试通过。三投票原生回归核对单 Tick 的 48 条精确命令回执。 |
| Benchmark Results | 本地 125,000 行布局处理、发布和负载统计均记录配对微基准。 [冷热路径](../benchmark/phase-9-stamped-cold-reuse.md) · [分批输入](../benchmark/phase-9-velocity-cohorts.md) |
| Known Limitations | 同页输入仍受物理页上限和背压约束，真正发布量从正式窗口计量。 |
| Risks | 状态频繁变化会使冷区间回退，更多合法输入可能增加事务和发布耗时。 |
| Next Phase | 以同样的双机百万实体负载、时隙和节拍门槛复测组合版本。 |

同一 Windows 原生四 Worker 250,000 实体档完成 600 秒严格验收。120/120 轮，输入和观察各 300,000 次，全部成功，最慢 Worker 18.672057 Hz。数据已用两种方式验证。 [十分钟结果](../benchmark/phase-9-windows-native-250k.md#十分钟验收)

同一双物理宿主的百万实体组合优化组完成 16/24 轮，最慢 9.691526 Hz，170,000 次输入全部成功，仍有时隙和 Tick 缺口。每 Tick 多批提交及冷布局复用均有正式计数。数据已用两种方式验证。 [组合复测](../benchmark/phase-9-native-split-million.md#八-worker-组合优化复测)

### Phase 9 · 稳态采样缓冲及观察索引

| 项目 | 结果 |
|---|---|
| Completed | 实现可回退的静止缓冲保留、有界冷槽更新和已校验的观察索引。 |
| Code Changes | 采样依赖新围栏和布局证明，冷槽更新读取真实物理页，MMO 整图帧查询复用不可变坐标索引。 |
| Architecture Decisions | 权威事务、清单校验、权限及断代恢复沿用既有契约。增量缓存分别限制复制预算和空间覆盖大小。 |
| Test Results | 全库短测试、静态检查及 388 项 Python 测试通过。三投票原生竞态测试核对初始 AOI、增量重置及精确命令回执。 |
| Benchmark Results | 在百万单帧局部样本中，帧物化中位耗时从 712.630042 ms 降至 20.390042 ms。冷采样另有配对结果。 [AOI](../benchmark/phase-9-supplier-delta.md#复用观察空间索引) · [采样](../benchmark/phase-9-stamped-cold-reuse.md#保留已发布缓冲与更新冷槽) |
| Known Limitations | 局部基准只覆盖内存路径，供应者清单和网络传输仍在正常流程。 |
| Risks | 冷证明变化及覆盖索引超限会增加完整重建次数。 |
| Next Phase | 保留相同容量门槛并对比实际运行中的轮次、Worker 节拍和冷路径计数。 |

同一 `8d83698` 构建扩展到十六 Worker 后，百万档仍未通过。完成 15/24 轮，最慢 10.680807 Hz，完成轮观察阶段中位 3.559850 秒。已用两种方式验证。 [同构建扩容](../benchmark/phase-9-native-split-million.md#同构建增至十六-worker)

### Phase 9 · 投影发布一致性

| 项目 | 结果 |
|---|---|
| Completed | 已证明的布局直接后继和已确认冷输入可继续使用稀疏发布。全量发布拒绝时回退本地状态。 |
| Code Changes | 冷输入接收已确认槽位列表和原围栏，直接后继绑定同一成员和拓扑。全量发布在锁内登记改动，拒绝时逆序回滚。 |
| Architecture Decisions | 稀疏路径继续验证完整范围和已知例外。全量发布成功后才推进范围水位。 |
| Test Results | 全库短测试、静态检查、390 项 Python 测试及四个相关 Go 包竞态通过。测试复现发布拒绝，核对同修订重试、重复 ID 回滚和超限回退。 |
| Benchmark Results | 125,000 行、1,250 个热实体和四个已确认冷输入的本地中位耗时为 7.876614 ms 与 5.718896 ms。已用两种方式验证。 [配对结果](../benchmark/phase-9-stamped-cold-reuse.md) |
| Known Limitations | 当前配对测量覆盖发布和负载统计，正式端到端收益需复测。 |
| Risks | 全量变更时的回滚列表大小随实际变更量增长，过大的临时列表在发布后释放。 |
| Next Phase | 复测百万固定供给并继续检查同步存储等待。 |

同一双机十六 Worker 布局的 `97596c6` 将百万档提高到 22/24 轮，完成轮观察阶段中位耗时降至 1.019743 秒。最慢 Worker 为 11.626461 Hz，严格验收仍未通过。已用两种方式验证。 [观察索引与冷采样复测](../benchmark/phase-9-native-split-million.md#十六-worker-观察索引与冷采样复测)

同一源码的十六 Worker 原生 gRPC 对照在 120 秒内完成 24/24 轮。仍有 8 轮超出时隙、134 次输入报错，最慢 Worker 为 14.389944 Hz，严格容量未通过。轮次、节拍和原生请求数已用两种方式验证。 [原生 gRPC 对照](../benchmark/phase-9-native-split-million.md#十六-worker-原生-grpc-对照)

4×4 分区与已确认脏槽投影的原生 gRPC 组完成百万档 24/24 轮。十六个 Worker 均达到 18 Hz，最慢为 18.020861 Hz。8 轮超出时隙且出现 458 次输入报错，严格容量未通过。已用两种方式验证。 [4×4 复测](../benchmark/phase-9-native-split-million.md#native-grpc-grid16)

在 4×4 组启用冷、热移动合批后，正式窗口确认 3,898 次合并提交，最慢 Worker 为 18.318619 Hz。完成 23/24 轮，276 次输入报错中有 274 次传输超时，严格容量未通过。已用两种方式验证。 [冷、热移动合批复测](../benchmark/phase-9-native-split-million.md#冷热移动合批复测)

同一 4×4 与合批配置分离五条转发通道后，完成 24/24 轮，输入和观察各 240,000 次，零错误。剩余一轮超出时隙 226.148 ms，最慢 Worker 17.666025 Hz，严格容量未通过。结果已用两种方式验证。 [独立转发通道复测](../benchmark/phase-9-native-split-million.md#独立转发通道复测)

五通道 60 秒保留组完成 24/24 轮且全按时，最大启动时差 1.264100 ms，输入和观察各 240,000 次，零错误。仅 Windows `node-12` 的 17.929259 Hz 低于门槛。录得三投票实际生效参数，关键数据已用两种方式验证。 [60 秒历史保留对照](../benchmark/phase-9-native-split-million.md#同构建-60-秒历史保留对照)


### Phase 9 · 双机百万实体严格验收

| 项目 | 结果 |
| --- | --- |
| Completed | 百万实体正式窗口通过。三台物理主机上的容器组轮换停机已单独通过。 |
| Code Changes | 合批冷、热受围栏移动输入，增设有界 Worker 队列时序与 Bot HTTP 阶段采样，归档逐组真实数据。 |
| Architecture Decisions | 使用 4×4 Chunk 对齐分区、每机八个 Worker、原生 gRPC KV、五条隔离转发和 60 秒历史保留。两对 Cell 交换宿主归属。 |
| Test Results | Go 全库短测试、静态检查、定向竞态、三投票成员原生事务回归和 391 项 Python 工具测试通过。World Kernel、MMO 和 SLG 运行示例通过。双机放置及容量由 Python 和 Ruby 独立复核。 |
| Benchmark Results | 120 秒内 24/24 轮按时完成，输入和观察各 240,000 次，零错误，最慢 18.232732 Hz。250,000 实体的 600 秒窗口另有通过样本。 [百万档](../benchmark/phase-9-native-split-million.md#million-pass) · [十分钟档](../benchmark/phase-9-windows-native-250k.md#十分钟验收) |
| Known Limitations | 百万实体结果使用已建立 AOI、两台物理计算宿主及单宿主三投票存储。整机断电和全部物理链路隔离仍待现场验收。 |
| Risks | 超出本轮范围的负载、存储故障域和业务 RPO/RTO 以目标环境实测为准。 |
| Next Phase | 依据实际部署环境开展现场设施验收。 [三宿主操作手册](../../deployments/ha/multi-host/README.md#执行端到端故障验收) |
