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

完整门槛见[实施计划](implementation-plan.md)。
