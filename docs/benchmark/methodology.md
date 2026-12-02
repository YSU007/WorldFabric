# 性能验证方法

Phase 1 在相同机器执行固定布局的空间查询、稳定 AOI、实体更新、无事件 Tick 和堆调度微基准，记录 Go、OS/CPU、场景大小、吞吐计算输入、分配和原始结果。微基准用于回归比较。

后续用固定种子生成 MMO 均匀、游走、跨区、聚集与 SLG 摄像机拖动、缩放、行军、到达批次。规模按需求逐级增加，单机与多机保持总载荷相同。保存 Git SHA、硬件、CPU/内存/GC、P50/P95/P99/P99.9 延迟、Tick Lag、网络字节和故障窗口。按系统隔离 Spatial/AOI/复制/迁移/Chunk/调度/Tick/分片/RPC 成本，并用 pprof 与 Runtime Trace 定位热点。


## 场景驱动与真实 Worker

`cmd/bot` 复用 MMO 和 SLG Profile。固定种子、布局、模拟间隔和观察者规模可重复。MMO 基线只让配置的 movers 发送移动意图，其他 NPC 保持静止。增加 `-npc-patrol` 可单独测 NPC 巡逻产生的模拟与通信成本。SLG 的 movers 加入行军，其他地图实体保持静止。按操作计算离散 P50、P95、P99 和 P99.9，并独立报告样本数和错误。固定样本模式在进程内逻辑步进，`-duration` 模式按墙钟发起回合。所有比率来自本次测量的实际时长和成功次数。

```sh
go run ./cmd/bot -scenario mmo -distribution cross -cells 4 \
  -entities 1000 -observers 100 -movers 100 -tick-hz 20 -samples 20 -seed 42

go run ./cmd/bot -scenario slg -distribution arrivals -cells 4 \
  -entities 1000 -observers 100 -movers 50 -tick-hz 20 -samples 12 -seed 42

tools/capacity.py --output /tmp/dwe-run --workers 1 2 4 8 \
  --entities 48 --observers 8 --movers 8 --duration 3s \
  --mmo-distribution cross --slg-distribution pan
```

`cross` 将移动者和观察者集中在一条最长的共享边上。`cross-all` 按启动时的拓扑将玩家轮转分配到不同 Worker 之间的相邻 Cell 边，进程内多 Cell 时使用全部 Cell 共享边。单 Cell 时玩家沿世界中心的虚拟边往返。比较节点数量时显式固定分布参数。

`tools/capacity.py` 使用 Python 标准库和本机 etcd 二进制，为每个场景建立临时 KV 和独立 Worker，采集各进程的前后 Prometheus 样本。报告目录必须是新目录。物理多主机部署可用 `cmd/bot -mesh path -worlds http://worker-a:8080,http://worker-b:8080 -duration 30s`。该模式会创建测试实体，使用专用世界。报告的 Worker 数来自启动时的拓扑与成员发现。容量脚本和矩阵工具可显式使用 `--workers 16`，默认矩阵仍为 1、2、4 和 8。跨主机运行时在独立发压机采集同一时间窗的进程指标。

`tools/capacity.py --mmo-setup-spawn-batch` 可在专用空世界中按序批量建档静止 NPC。需同时启用 `--durable-sticky-ownership` 和 `--revisioned-work-index`，并使用固定拓扑及全部 Worker 直连端点。使用 Bot 直连时，Worker 和 Bot 的 Mesh 配置需启用 `durable_setup_spawn_batch` 并配置独立的 peer 和 admin 凭证，Bot 使用 `-mmo-setup-spawn-batch`。建档入口须同时通过两种凭证校验。世界在保留操作中提交期望玩家数和实体总数，最后一批事务永久封存该次建档。建档中断后，使用新的专用空世界重测。玩家仍按顺序走原准入路径，NPC 按原随机序列和 ID 顺序分批，每批至多 24 个且规范行编码总量至多 384 KiB。Bot 等待全部 Worker 在同一存储集群确认最终封存版本已发布，再开始正式发压窗。报告单列建档批次与投影屏障，正式回合、输入、观察和 Worker 节拍门槛沿用原配置。

默认每个场景使用一个 etcd 成员。增加 `--etcd-members 3` 可在同一主机启动三名投票成员，各自保存数据并监听独立的回环端点。工具等待所有成员就绪，将全部客户端端点交给每个 Worker，并把配置写入场景目录的 `etcd-layout.json`。对照多数派开销时，保持 Worker 数、场景、种子和负载参数一致。可在运行中使用 `etcdctl member list` 和 `etcdctl endpoint status` 核对实际成员与 leader。回环成员共享主机资源和故障域。

临时 etcd 集群可用 `--etcd-retention-seconds` 启用固定时长的周期 MVCC 压缩。选项写入 `etcd-layout.json`，对照时应记录保留窗口、最大后端文件、实际占用和配额。用同一应用输入序列比较多个压缩周期。 [etcd 维护文档](https://etcd.io/docs/v3.7/op-guide/maintenance/#history-compaction-v3-api-key-value-database)

通过 `cmd/bot -batch-aoi` 共享每轮的公开世界采集，报告分别计量建帧和观测。MMO 的 `-aoi-limit` 控制每人最多可见项，默认无限制。要比较算法，固定这个值并核对返回项和结算结果。容量脚本也接受 `--batch-aoi`、`--aoi-limit` 和 `--npc-patrol`。用 `--samples` 重现固定回合数的持久测试，回合仍按配置节拍发起。

用 `cmd/bot -round-interval 5s` 或 `tools/capacity.py --round-interval 5s` 设置独立发压间隔。Worker Tick 频率由 `--tick-hz` 设置。发压回合依次运行，按负载起点安排绝对开始时刻。与 `--duration` 一起使用时，计划包含起点和截止前的每个间隔。报告覆盖完整请求时窗，包括最后一轮后的空档。截止时取消仍在执行的操作，报告分别保留未发起、发起但未完成、超过各自时隙三类计数。

容量脚本在显式间隔模式生成 `bot-schedule.json`，将在回合不完整、时隙超限或 MMO 实际输入数与计划不一致时判失败。`--max-bot-start-lag-ms` 可增加最大开始延迟限制。对照试验可用 `--duration 60s --round-interval 5s --max-bot-start-lag-ms 250`。该组合计划 12 回合，256 个 mover 应发起 3,072 次输入。对照时检查两组的调度门槛及 Worker 节拍报告。

持久 SLG 计划在事务中保留每个定时器的绝对截止时刻。权威 Worker 在恢复或正常轮询时处理已到期任务。默认批量到达场景包含 0.25 单位的短路线，在 32 单位/秒下轨迹时间为 7.8125 ms。该数据用于验证高密度抵达。摄像机分页性能可用平移场景单独测量。

MMO 的 `cmd/bot -parallelism N` 或 `tools/capacity.py --parallelism N` 为输入和观察阶段分别限制在途操作。默认值为 1。每回合保留输入、Step 和观察的顺序，按实体生成相同种子的意图。报告的 `mmo_phase_latency_ns` 衡量整个输入和观察阶段的墙钟时间，观察阶段含可选快照采集。`workload.operations.*.latency_ns` 仍记录单次已发出操作的调用延迟。对比服务容量时记录并行度和 Worker 指标，以区分发压端排队和服务端成本。正式 MMO 操作失败时，`error_classes` 按发起方取消、发起方截止、传输超时、Mesh HTTP 状态或未知错误计数。重试按最终结果计入原操作。报告继续保留首条错误和原耗时统计。

启用 Worker 速度合批时，`motion_tick_velocity_age` 在正式采样中记录排队阶段的耗时总和与次数。阶段从入队到认领或退出，以及从认领到发布、错误或标量回退退出。`motion_tick_velocity_admission_rejects` 记录取消、停机和队列满。原始 Prometheus 快照保留直方图桶。队列时间在本地结果可用时停止计量。

使用 `tools/capacity.py --guarded-input-http-trace` 可采集正式窗口直连 MMO 守卫请求的连接获取与首字节等待。报告在 `guarded_input_http` 中按配置路由序号记录固定直方图及错误。首字节耗时包含传输和远端处理，可与 Worker 队列耗时对照。

Mesh SLG 的 `--slg-troop-parallelism` 可对 `pan` 和 `zoom` 提交有界行军请求和抵达轮询。显式设为 1 的串行对照与较高并发使用同一预生成规则。每轮按固定顺序记录提交、轮询和相机阶段的计划、实际、确认及错误，保留中断阶段。迟到观察是在计划截止时间之后仍返回在途的线性一致读取。一次查询发现已抵达时，观察时间包含查询频率的影响。最多保留 256 轮明细并报告省略数量。普通卷预设和独立验收命令见 [Linux SLG 容量](phase-9-linux-slg-capacity.md#复现)。

进程内 Cell 数是分区规模。独立 Worker 数是运行单元数量。两者分开记录。bot 的 CPU、内存、堆分配和 GC 统计覆盖发压进程，进程内模式也包含引擎。分布式下另外采集 Worker 指标，入口统计只计算 HTTP 实际应用载荷字节。相同载荷比较需固定硬件、部署方式、世界尺寸、分布、种子和观测时间。初次启动和实体创建属于 setup，吞吐报告分开列出。会话网关、TLS、跨机 RTT、真实业务资源消耗需要目标系统的独立实验。

[剖析命令](profiling.md) · [已观测结果](results.md)

### 测量 Worker Tick 节拍

同 Cell 的持久运动批默认最多包含 64 个实体。用 `--durable-motion-batch-size 64` 与 `--durable-motion-batch-size 94` 在同一二进制内做对照，保持轮次间隔、有效输入计数和其他参数一致。比较列表最多 96 项，其中两项校验成员和拓扑。写入项与编码字节仍受各自限制。配置可在 Worker 的 `dwe_world_durable_motion_batch_size` 指标核验，实际批大小和拆分从运动批计数推算。

回环容量测试可用 `--tick-sample-ms 250` 采集 Worker Tick。该参数默认关闭。脚本按 Worker 将计数及每次采集的时间区间写入 `worker-ticks.jsonl`，原有前后 Prometheus 样本继续作为全程诊断。bot 的 `workload_started_unix_ns` 和 `workload_ended_unix_ns` 限定负载阶段，排除建图、生成实体和日志收尾。脚本仅使用完整落入该区间的采样，以首末成功采样的单调时钟中点间距计算尝试和成功 Tick 的平均频率。采样覆盖率、采样间隔和失败次数见 `worker-cadence.json`。计数回退和无法测量的窗口会明确标记。

Worker 暴露 `dwe_world_motion_lock_wait_seconds` 时，同一次抓取会保存 `tick` 和 `command` 路径的累计等待次数和秒数。`worker-cadence.json` 的 `motion_lock_wait` 对同一窗口的首尾值取差，给出等待样本数和算术均值 `mean_seconds`。Command 等待从取得实体 stripe 锁后开始。均值无法反映尾延迟，零样本时为 `null`。旧 Worker 缺少指标时省略该诊断，窗口内数据缺失或计数回退时标记不可用。Tick 验收继续只使用节拍和覆盖率相关数据。

相同窗口可附带 `durable_tick_stages`、`handoff_batch_stages` 与 `handoff_batch_prepare` 的样本增量及均值。各阶段使用各自的事件次数。批量移交 Prepare 的分段指标分别测分段锁等待和锁内存储工作。旧 Worker 缺少可选指标时省略相应组。

持久 SLG 的副本索引对照在驱动和验收器使用相同的场景选项。两组可同时设置 `--slg-focused-cameras --slg-chunk-coverage`，使摄像机在启动布局的跨区点附近取样并发送有界位图。聚焦沿用各轮摄像机的随机输入和缩放序列，维持原行军与实体分布。焦点在相邻三个 Chunk 间循环。对照组只在 Worker 的 `--replica-spatial-index` 开关上有差异。

验收从 `worker-ticks.jsonl` 的正式窗口同时计算本地投影和远端重置的索引与扫描数。开关状态与启动参数及 Bot 报告分别核对。宽域工况允许出现零索引命中，计数作为实际查询路径的证据。对照回退或索引命中时，使用 Worker 前后 Prometheus 快照核对窗口外活动。

采样器在 `go_runtime` 保存每个 Worker 进程的累计堆分配字节、已完成 GC 次数、GC 壁钟暂停和 Go CPU 类估计。窗口报告给出逐项增量，缺报和计数回退单独标记。GC CPU 总量包括按 `GOMAXPROCS` 加权的暂停与空闲标记。扣除这两项可估计占用应用运行资源的标记时间。CPU 类时间可与同一进程的 Go 可用 CPU 类时间比较。壁钟暂停用于评价停顿延迟，系统 CPU 用于评价主机占用。旧证据中缺少的指标保持缺省。

固定发压可用 `python3 tools/worker_tick_round_phase.py <scenario-dir>` 分析轮内节拍和阶段耗时。工具要求同一分段内的完整抓取，可用重复的 `--worker` 选择热点节点。结果供定位锁等待、读取及运动提交开销，完整窗口的每 Worker 门槛单独核对。 [八 Worker 实测](phase-9-fused-release-scale8-results.md#发压轮内分段)

WAL 驱动按 Docker 守护进程的 Linux 架构构建本机容器内的引擎，支持 arm64 和 amd64。传入相同架构的 Linux etcd 二进制。

Linux 标准 MMO 可在 `wal_media_experiment.py` 和 `verify_wal_media.py` 同时传入 `--mmo-duration-seconds`，保持其余场景参数和固定供给门槛。核验从显式时长推导计划轮次、输入与观察数，并检查实际启动参数和报告窗口。省略时使用原 120 秒预设。设备初始化偏慢时，可在同两条命令显式传入 `--mmo-setup-budget-seconds`，范围 120–600 秒，默认 120 秒。该设置只增加 Bot 进程的准备和收尾预算。核验继续检查实际负载窗口、每轮供给、时隙和节拍。

用 `python3 -B tools/worker_cadence.py <scenario-dir> --segment-seconds 60` 按连续、不重叠的区间独立重算节拍。区间必须完整覆盖 Bot 负载窗口，由各 Worker 的完整采样和单调时钟计量。横跨边界的采样排除。输出显示每段覆盖、失败及最低节拍门槛的诊断。正式验收也核对完整窗口。

Mesh 中的 bot 回合包括输入、观察和应用处理。它的 `profile_tick` 计量 Profile 的调用，Worker Tick 频率由各节点的后台模拟循环独立采集。对比两者可以识别发压回合不足、服务端 Tick 降速以及内部 Tick 失败。配置 `--min-worker-tick-hz N` 可在产物落盘后以各 Worker 的最低成功频率验收，需覆盖至少 80% 的负载窗口且无窗口内抓取错误。这个门槛仅评估该次回环下的平均 Worker 节拍。

```sh
GOMAXPROCS=4 tools/capacity.py --output /tmp/dwe-cadence --workers 2 4 \
  --scenarios mmo --entities 1000 --observers 128 --movers 128 --duration 15s \
  --mmo-distribution cross --parallelism 16 --batch-aoi --aoi-limit 512 \
  --scoped-work-index --tick-hz 20 --tick-sample-ms 250 --min-worker-tick-hz 18
```

### 区分本机进程与存储开销

使用 `--worker-gomaxprocs`、`--etcd-gomaxprocs` 或 `--bot-gomaxprocs` 单独覆盖对应角色的 `GOMAXPROCS`。省略选项时进程继承启动环境。测试单个角色的影响时，保留对照组的发压参数、采样配置及其他角色设置，每次指定一个新输出目录。配置记录在各场景目录的 `process-limits.json`。

```sh
tools/capacity.py --output /tmp/dwe-resources --workers 8 --scenarios mmo --etcd-members 3 \
  --entities 5000 --observers 128 --movers 128 --duration 30s --round-interval 5s \
  --mmo-distribution cross --parallelism 16 --batch-aoi --aoi-limit 512 \
  --scoped-work-index --tick-hz 20 --tick-sample-ms 250 \
  --etcd-sample-ms 2000 --process-sample-ms 2000
```

两个资源采样选项默认关闭。开启后，脚本在 bot 负载窗口内依次抓取各 etcd 成员的 Raft、WAL 和后端指标，使用一次批量 `ps` 读取各进程的累计 CPU 时间和 RSS。macOS 上 `ps` 缺失或受沙箱限制无法执行时，夹具通过 `proc_pid_rusage` V2 查询自己启动的进程，并按 Mach 时间基准将累计 CPU 时间转换为纳秒。该路径的原始样本标记 `sample_source: darwin_proc_pid_rusage_v2`。各场景的 `resource-samples.jsonl` 保存完整落入窗口的原始样本、墙钟和单调时钟时间戳。样本缓存在内存，窗口结束后写盘。用累计 CPU 时间差除以单调时钟中点间距，可得到该进程在采样区间平均占用的 CPU 核数。检查 `resource-observation.json` 的成员覆盖、采样错误和截断状态后再比较。

Linux 固定容量复测可在 `wal_media_experiment.py` 与 `verify_wal_media.py` 使用相同的 `--linux-io-sample-ms 1000`。该选项开启独立线程，在实际 Bot 工作窗口内对齐采集 I/O PSI 和块设备累计计数。只有能够确认夹具共享的 cgroup v2 时才采集其 I/O，未取得的数据附原因。PSI 和块设备计数代表 Linux 内核的全局活动。夹具在正式窗口结束后写入 `linux-io-samples.jsonl` 和 `linux-io-observation.json`。容量供给、同步持久化和成功 Tick 门槛保持原样。

Linux 普通卷的 WAL 验证额外保存每个 etcd 投票成员的索引压缩暂停、数据库批次暂停和数据库压缩总耗时。核验按完整 Bot 窗口和 60 秒切片，从完整落入区间的首末采样计算增量，保留实际覆盖率、采样边界及毫秒分位数所在桶。直方图在操作完成时记录样本。数据库批次暂停指标包含提交等开销，可用于比较暂停分布。对照压缩批量时固定保留和休眠参数，并分别检查单批尾部、压缩总耗时、固定供给和 Worker 节拍。旧证据可缺少该组诊断。 [核验实现](../../tools/verify_wal_media.py)

可在 `wal_media_experiment.py` 和 `verify_wal_media.py` 同时添加 `--btrfs-nocow`，对单组 `durable-cross-10k A1` 测试 Btrfs 的原地数据写入。驱动为 WAL 和后端各创建一个独立空卷，在启动 etcd 前设定 `chattr +C`，将卷根、子目录和新文件的标记写入 `storage-layout.json` 并清理探针。核验要求显式选用该模式，检查两卷确为 Btrfs、标记继承、初始化脚本及容器实参。etcd 同步写入和既定负载门槛保持原样。该模式关闭测试卷中新文件的 Btrfs 数据校验和压缩，应单独报告，断电恢复另行验证。 [Btrfs Scrub](https://btrfs.readthedocs.io/en/stable/Scrub.html) · [Btrfs 压缩](https://btrfs.readthedocs.io/en/stable/Compression.html)

使用紧凑运动页和运动标记增量的 10,000 实体试验可在驱动和核验两端同时添加 `--sticky-motion-base-hints`。核验从 Worker 的窗口样本确认有请求采用基行修订证明，并单独记录复用行及回退次数。标准负载和节拍门槛沿用常规配置。

同一构建中，带基行修订提示的对照组可单独加入 `--sticky-motion-compact-read-fusion` 或 `--sticky-motion-prelock-read`。两条命令使用相同的处理组选项、固定供给和存储设置。前者需要窗口内出现融合采取证据，后者需要窗口内出现锁前样本采用证据。记录原始计数、锁等待和持锁时长。建档预算可以用 `--mmo-setup-budget-seconds 240` 单独延长。正式窗口、固定时隙和 18 Hz 要求保持一致。
