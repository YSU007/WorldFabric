# Phase 1 本地微基准

2026-11-27，Apple M4，32 GB，macOS 26.5 arm64，Go 1.27.1。执行 `make bench`。各包串行、单 P、三次测量。下表为三次样本中位数，已用 Python Decimal 统计和 Shell 数值排序两种方式验证。 [原始输出](phase-1-go-test-bench.txt)。

| 场景 | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| 单实体位置更新，索引桶内 | 30.07 | 0 | 0 |
| 10,000 个空间点，矩形查询返回 289 个 | 7,693 | 0 | 0 |
| 256 个事件的调度与弹出 | 23,678 | 8,193 | 256 |
| 1,024 实体，单观察者稳定圆形 AOI | 28,749 | 24,568 | 11 |
| 1,024 个移动实体，一次 Tick | 73,666 | 2,053 | 17 |

稳定 AOI 首轮观测为 208 allocs/op，生成变更帧时才复制对应视图后为 11 allocs/op。这里的单 P 微基准用于本地回归。网络、容量、延迟分位数和分布式开销待对应阶段测量。

代码样本指纹为 `264ef56d72431fd6a8844e66b5181429fc83ce26828a816ff4f090b854d686c2`，对应引入本报告的 Phase 1 提交。核对命令如下。

```sh
LC_ALL=C find engine cmd -type f -name '*.go' | LC_ALL=C sort | xargs shasum -a 256 | shasum -a 256
```

[Phase 5 分批拓扑、目标换代与发布故障样本](phase-5-bounded-topology-results.md)

[Phase 8 存储多数派与快照恢复观测](phase-8-results.md)

[Phase 9 场景、压力和剖析结果](phase-9-results.md)

[Phase 9 批量观测、热点扩大规模与移动提交复测](phase-9-batch-results.md)

[Phase 9 大于单帧的回环观察协议样本](phase-9-pages-loopback.txt)

[Phase 9 租约过期、备用接管与多数派故障样本](phase-9-standby-loopback.txt)

[Phase 8 原生 etcd 分批接管、候选重启及丢回执样本](phase-8-staged-failover-results.md)

[Phase 9 接管更新后的集中跨区 MMO 持续节拍](phase-9-staged-failover-mmo-gate.md)

[Phase 9 几何分批更新后的集中跨区 MMO 持续节拍](phase-9-bounded-geometry-mmo-gate.md)

[Phase 9 持久 Worker 读取范围与多 Owner 微基准](scoped-worker-scan-native.txt)

[Phase 9 最终回环 Worker 矩阵、本地持续负载和初次失败复测](phase-9-integrated-results.md)

[Phase 9 持久移交、并行发压及扩大规模复测](phase-9-handoff-results.md)

[Phase 9 运动批次冲突、冷记录扫描与 Worker 实际节拍](phase-9-motion-cadence.md)

[Phase 9 工作索引修订证明、热点复测和短程行军](phase-9-revisioned-work-results.md)

[Phase 9 同 Cell 运动、原生合批移交与热点 Tick](phase-9-cross-handoff-results.md)

[Phase 9 直接提交、目标只读激活和 Worker 复测](phase-9-readonly-activation-results.md)

[Phase 9 权威速度输入、请求数与持续节点节拍](phase-9-velocity-input-results.md)

[Phase 9 一次读取准备运动移交及节点节拍](phase-9-fused-preparation-results.md)

[Phase 9 固定 Tick 运动事务、容量拒写与持续节拍](phase-9-atomic-motion-results.md)

[Phase 9 单实体原子移交、V2 固定采样与持续热区](phase-9-singleton-and-work-sample-results.md)

[Phase 9 权威输入路由、历史终态与多数派故障](phase-9-authority-routing-and-history-results.md)

[Phase 9 同 Cell 运动、回执回放、SLG 逾期任务恢复与 5,000 实体回环](phase-9-motion-journal-scale-results.md)

[Phase 9 多边界负载、工作索引续页和键控创建](phase-9-multi-edge-and-keyed-spawn-results.md)

[Phase 8/9 持久 Join 预留、领取故障与正式 Tick 阶段观测](phase-9-pending-join-and-stage-window-results.md)

[Phase 9 移交 Prepare 分段和单 Worker、SLG 规模对照](phase-9-handoff-prepare-window-results.md)

[Phase 9 正式负载窗内的回环 Worker CPU 剖析](phase-9-loopback-worker-cpu-results.md)

[Phase 9 批量移交 Prepare 读取与回环候选实验](phase-9-prepare-read-experiment.md)

[Phase 9 四 Worker MMO 的热点 CPU 和同窗持久阶段](phase-9-mmo-hot-worker-profile.md)

[Phase 9 跨区 Commit 的 Ready 值比较、故障与节拍](phase-9-ready-value-cas-results.md)

[Phase 9 增量公开投影、较宽运动批次及四 Worker 单变量对照](phase-9-sparse-publication-experiment.md)

[Phase 9 目标 Ready 单事务及节点消息大小](phase-9-sealed-ready-experiment.md)

[Phase 9 实体锁槽、并行激活和目标 Ready 的全链路对照](phase-9-stripes-activation-ready-results.md)

[Phase 9 本机持久世界 TLS 验收](phase-9-local-tls-results.md)

[Phase 9 10,000 实体 SLG 本机八 Worker](phase-9-slg-10000-loopback-results.md)

[Phase 9 本机三成员 etcd 容量与多数派恢复](phase-9-quorum-capacity-results.md)

[Phase 9 MMO 原子速度输入的原生与整机对照](phase-9-guarded-velocity-results.md)

[Phase 9 SLG 摄像机候选与跨 Cell 轨迹验证](phase-9-camera-candidates-results.md)

[Phase 9 三成员 etcd 端点轮转与固定端点对照](phase-9-etcd-routing-native-results.md)

[Phase 9 活 Worker 存储断链、重连及旧权威拒写](phase-9-live-store-partition-results.md)

[Phase 9 SLG Chunk 覆盖与 5,000 摄像机](phase-9-camera-chunk-coverage-results.md)

[Phase 9 三成员紧凑运动页原生对照](phase-9-compact-motion-page-native-results.md)

[Phase 9 Peer Ready 仅确认的存储、分配及热点复测](phase-9-ready-ack-results.md)

[Phase 9 目标侧原子完成运动移交](phase-9-target-finalize-results.md)

[Phase 9 MMO 权威行编码字节与原生试点](phase-9-mmo-record-encoding.md)

[Phase 9 固定 Tick 纯运动直交原生与热点对照](phase-9-direct-handoff-results.md)

[Phase 9 持久 Tick 与速度输入的分段计量](phase-9-tick-attribution-results.md)

[Phase 9 融合工作索引读取](phase-9-fused-work-tick-results.md)

[Phase 9 工作索引增量证明与等量发压](phase-9-work-marker-delta-results.md)

[Phase 9 同 Cell 运动并行提交与反序复测](phase-9-parallel-motion-results.md)

[Phase 9 同 Cell 运动事务批量上限](phase-9-motion-batch-size-results.md)

[Phase 9 94 行运动容量下的守卫输入合批](phase-9-sized-guarded-velocity-results.md)

[Phase 9 94 行运动容量的八 Worker 回环结果](phase-9-motion-size-scale8-results.md)

[Phase 9 八 Worker 的工作取样分段](phase-9-work-sample-attribution-8-results.md)

[Phase 9 运动锁前经围栏核验的工作预读](phase-9-speculative-inventory-results.md)

[Phase 9 94 行运动容量下的融合工作读取](phase-9-fused-read-94-results.md)

[Phase 9 发布版融合读取的八 Worker 持续窗口](phase-9-fused-release-scale8-results.md)

[Phase 9 主 Worker 硬停后网关会话的恢复与回执对账](phase-9-gateway-failover-results.md)

[Phase 9 etcd JSON 与原生 gRPC 的三投票成员对照](phase-9-etcd-native-transport-results.md)

[Phase 9 融合读取内的工作标记增量证明及八 Worker 对照](phase-9-fused-marker-delta-results.md)

[Phase 9 守卫输入与同 Cell 运动共享事务的原生故障证明](phase-9-guarded-motion-results.md)

[Phase 9 共享运动提交的 Worker 丢确认与八 Worker 对照](phase-9-guarded-motion-worker-results.md)

- [固定移交序列、公开投影和八 Worker 等量发压](phase-9-handoff-projection-results.md)

- [原生存储修订证明与逐行写入](phase-9-storage-proof-results.md)

- [Worker 热行修订复用对照](phase-9-revision-hinted-runtime-results.md)

- [逐行运动写入与并发速度对照](phase-9-row-cas-runtime-results.md)

- [八 Worker 十分钟回环发压及存储健康](phase-9-loopback-soak-results.md)

- [周期均衡调度者接管](phase-9-balancer-failover-results.md)

- [etcd 历史保留的十分钟对照](phase-9-retention-soak-results.md)

- [工作范围恢复与 Worker 取证](phase-9-live-recovery-evidence.md)

- [到期跨区迁移、热行直接复用及每角色资源观测](phase-9-typed-motion-and-timer-handoff.md)。热行候选的整机节拍下降，保留在研究分支。两个本机 Profile 的逐进程和逐投票成员烟测产物已归档。

- [本机投票成员并行度试验](phase-9-etcd-role-pilot.md)。降低 etcd 并行度的等量窗口减少平均 CPU 和输入 P99，最慢 Worker 节拍仍低于观测门槛。

- [供应端租约与 SLG 等量窗口](phase-9-supplier-replica-leases.md)。真实 Gateway 核对共享及失联时到期回收，四 Worker SLG 对照记录摄像机快照与租约指标。


- [线性一致 Chunk 缓存](phase-9-proved-chunk-cache.md)。记录原生存储请求数、响应体积、分位延迟、分配及跨 Worker 刷新。

- [投票成员 WAL 损坏补员](phase-8-damaged-voter-results.md)和[真实 Compose 存储链路分区](phase-9-compose-partition-results.md)。保留在线多数派、拒写、恢复和重放证据。

- [持久 Hybrid 共用到期采样](phase-9-shared-hybrid-sampling.md)。原生用例验证同轮先结算再推进，四 Worker 对照记录相同发压量下的事件与运动节拍。

- [持久 Worker 固定 Tick 错峰](phase-9-worker-tick-phase-results.md)。记录原生跨区验收、同计时器的相位诊断及八 Worker 等量发压。

- [Linux 回环 WAL 介质与普通卷长窗口](phase-9-wal-media-results.md)。三投票成员全程同一后端卷类型，比较 Btrfs 与 tmpfs 的 WAL，同步记录等量发压与普通卷的多边界、集中热点容量。

- [Linux 普通卷的带压原会话恢复](phase-9-linux-loaded-recovery-results.md)。八 Worker 的两组 MMO 故障试验记录 4.501 秒和 4.964 秒的原会话恢复上界，以及背景请求错误、权威回执和旧写入围栏。

- [Linux 普通卷 10,000 实体 MMO 容量](phase-9-linux-10k-mmo.md)。三个 120 秒窗口记录默认配额拒写、历史保留及放宽临时配额后的持续 Tick 瓶颈，保留缺发和失败结果。

- [超出融合预算的同修订补读](phase-9-oversized-fused-work.md)。同修订补读扩大可融合范围。两组固定供给验收未通过，候选在研究分支。

- [Linux 普通卷的双批运动提交复测](phase-9-linux-parallel-motion.md)。同一构建下并行组缩短同 Cell 提交阶段。两组 10,000 实体样本仍低于 18 Hz。

- [扩大单次融合读取预算](phase-9-linux-wide-fused-work.md)。192 操作组在 10,000 实体场景缩短工作采样，保留外层写入围栏。两组均低于容量门槛。

- [跨运动批次复用热行修订](phase-9-linux-tick-motion-hints.md)。隔离候选在 10,000 实体的本机对照增加热行复用，最慢成功 Tick 下降，均未通过容量门槛。

- [Linux 三投票成员 SLG 固定供给](phase-9-linux-slg-capacity.md)。11,000 实体和 5,000 个摄像机在普通卷上完成三个固定轮次，最慢 Worker 为 19.980 Hz，应用错误为零。

- [追加投影与 SLG 标准档建档](phase-9-linux-slg-setup.md)。记录追加投影微基准和标准档第一次建档的瓶颈，首轮未进入正式发压。

- [Linux 标准 SLG 建档与正式供给](phase-9-linux-slg-standard-results.md)。一轮完成 110,000 个实体建档，正式窗口暴露增量键序缺陷，保留失败观测和修复回归。

- [Linux 标准 SLG 排序修复复测](phase-9-linux-slg-standard-corrected.md)。110,000 个实体全部建档，首次完整轮完成，正式窗口 Worker 零失败，固定供给及成功 Tick 门槛仍未通过。

- [单条公开投影更新](phase-9-slg-single-projection-update.md)。同构建两组中档 SLG 均通过，开启组首轮行军提交耗时略降，候选保留在研究分支。

- [跨区迁出标记缺席证明](phase-9-linux-event-marker-departures.md)。中档 SLG 两组均通过，启用组的完整标记回读降至零。

- [持久实体创建的守卫读取](phase-9-coherent-create-read.md)。原生 etcd 基准中成功创建的总存储请求从五次减至三次。

- [本地 HexGrid 查询](phase-9-local-hex-grid.md)。同一闭矩形负载下 Grid 和 HexGrid 均零分配，保留实际耗时。

- [Linux 标准 SLG 迁出证明](phase-9-linux-slg-standard-departures.md)。完成 110,000 实体建档，正式窗口的迁出全量回读为零，固定供给和节拍门槛仍未通过。

- [持久 SLG 定时器工作缓存](phase-9-event-timer-work-cache.md)。中档样本两组均完成固定供给，启用组规范读取键降至 1,665,638。

- [到期定时器直接准备移交](phase-9-direct-event-timer-transfer.md)。中档两组移交次数相同，启用组移交均值降至 28.127 ms。

- [标准 SLG 的 V3 定时器缓存与快速移交组合](phase-9-linux-slg-standard-combined.md)

- [10,000 实体 MMO 的 etcd Leader 线性读优先对照](phase-9-etcd-leader-read-preference.md)

- [从 Ready 直接提交的 SLG 中档对照](phase-9-event-timer-ready-contrast.md)

- [事件工作标记 Watch](phase-9-event-marker-watch.md)。中档固定供给下每个 Worker 的标记阶段均值均下降，两组通过节拍门槛。

- [V4 已结算 SLG 事件工作缓存](phase-9-event-settled-work-cache.md)。中档两组通过固定供给，启用组规范键精确读取由 1,663,752 次降至 6,053 次。

- [SLG 锚点计划入口](phase-9-event-anchored-plans.md)。中档首轮 1,000 次提交耗时由 2.539 秒降到 1.894 秒，两组完成三轮。

- [计时器移交 Ready 合批对照](phase-9-event-ready-batch.md)。中档只确认一个两实体批次，候选保留在研究分支。

- [标准 SLG 的 V4、Watch 与锚点计划组合](phase-9-linux-slg-standard-v4-watch.md)。完成 110,000 实体建档和三轮中的两轮，最慢 Worker 为 3.054 Hz，仍未通过固定供给及节拍。

- [复用运动写入确认的 MMO 速度守卫](phase-9-mmo-motion-ack-velocity.md)。启用组发满计划输入，最慢 Worker 为 12.549 Hz，两组未达到固定供给与 18 Hz。

[Phase 9 到期计时器只读激活的原生与中档 Linux 对照](phase-9-event-read-only-activation.md)

[Phase 9 持久事件期限索引、库存刷新及结算延迟](phase-9-event-deadline-linux.md)

[Phase 9 期限调度与只读激活的 Linux 标准 SLG](phase-9-linux-slg-standard-deadline.md)

[Phase 9 发布构建的标准 MMO 复验](phase-9-mmo-release-recheck.md)

[Phase 9 标准 MMO 十分钟持续压测](phase-9-mmo-soak.md)

[Phase 9 页级围栏采样复用与同 Tick 速度输入的 MMO 容量复测](phase-9-guard-proved-motion-capacity.md)

[Phase 9 V2 运动页的同 Cell 带载接管与快照恢复](phase-9-guarded-motion-standby.md)

[Phase 9 单宿主 20 Hz 的 MMO 与 SLG 等负载矩阵](phase-9-durable-scaling-matrix.md)

[Phase 9 本机 10 Hz 与 30 Hz 的持久容量对照](phase-9-durable-scaling-rates.md)

[Phase 9 普通 Btrfs 十分钟严格复测与同步路径诊断](phase-9-ordinary-volume-io.md)

[Phase 9 十万及百万实体 MMO 的 AOI 建帧](phase-9-pointtree-frame.md)

[Phase 9 十万实体持久化 MMO 的建档和固定供给](phase-9-durable-mmo-100k.md)

[Phase 9 本机 72,000 实体持久 MMO 缓存对照与逐 Worker 分页](phase-9-durable-mmo-72k-apfs.md)

[Phase 9 · 25,000 实体备用接管计时与严格通过样本](phase-9-standby-phases.md)

[Phase 9 · Worker 租约失效后的自动重启](phase-9-worker-lease-restart.md)

[Phase 9 · 25,000 实体十分钟双故障与严格供给通过](phase-9-recovery-25k-soak.md#合并源标记读取后通过十分钟严格验收)

[Phase 9 · Windows H 盘 25,000 实体双故障复测](phase-9-recovery-25k-soak.md#windows-h-盘固定-vhdx-复测)

[Phase 9 · 双物理主机应用网络分区验收](phase-9-two-physical-host-partition.md)

[Phase 9 · 三台物理主机的应用容器组轮换停机](phase-9-three-host-container-rotation.md)

[Phase 9 · 稀疏投影候选集微基准](phase-9-projection-inventory.md)

[Phase 9 · 百万行供应者快照的进程内聚合](phase-9-supplier-aggregate-merge.md)

[Phase 9 · 持久 MMO 批量建档对照](phase-9-mmo-setup-batch.md)

[Phase 9 · Windows 250,000 实体两／四 Worker 容量](phase-9-windows-native-250k.md)

[Phase 9 · 已校验的静止实体布局](phase-9-stamped-cold-reuse.md) · [供应者整图增量](phase-9-supplier-delta.md) · [物理页分批输入](phase-9-velocity-cohorts.md)

[Phase 9 · Mac 250,000 实体对照](phase-9-mac-native-250k.md) · [Windows 百万实体冷启动](phase-9-windows-native-million.md) · [双物理宿主百万实体对照与通过记录](phase-9-native-split-million.md#million-pass)

## 本地不连续 Chunk 查询

Apple M4、macOS 26.5、darwin/arm64、Go 1.27.1、`GOMAXPROCS=2`。单 Space 布置 16,384 个整数坐标实体，查询两个对角 Chunk。两组必须返回同样的 128 个 ID 和位置。数据来自本地内存索引。

```sh
GOMAXPROCS=2 go test ./engine/world -run '^$' \
  -bench '^BenchmarkDisconnectedChunkSet$' -benchtime=300ms -count=3
```

| 路径 | 三次 ns/op | 中位 ns/op | B/op | allocs/op |
|---|---:|---:|---:|---:|
| 子区域索引 | 9507、9522、9589 | 9,522 | 10,232 | 9 |
| 外包络查询后精确过滤 | 1475229、1491918、1488445 | 1,488,445 | 1,406,200 | 21 |

时间中位数与结果计数已用两种方式验证。该工作负载的外包络几乎覆盖整个 Space。网络、持久化和其他分布形态应分别测量。 [对照代码](../../engine/world/chunk_set_test.go)
