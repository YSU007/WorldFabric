# 发布验收

本页记录 Phase 0–9 的可验证交付与部署边界。常规入口见 [README](../../README.md)，过程证据见[阶段进度](progress.md)。

## 当前组合验证

**双机百万实体 MMO 通过严格容量验收。** Mac 和 Windows 共 16 个原生 Worker。120 秒内 24/24 轮按时完成，输入和观察各 240,000 次，零错误。最慢 Worker 为 18.232732 Hz，最大启动时差 1.390300 ms。数据已用两种方式验证。 [通过样本与部署参数](../benchmark/phase-9-native-split-million.md#million-pass)

**当前标准 SLG 通过严格容量验收。** 本机 Linux arm64 的八个 Worker 和三个同步 etcd 投票成员运行 110,000 实体、10,000 支部队及 5,000 个摄像机。180 秒内 3/3 轮均按时完成，零应用和 Tick 错误，最慢 Worker 为 18.615615 Hz。启用了 V5 到期路由提示及 etcd Leader 读写优先。节拍与次数已用两种方式验证。 [本轮实测与复现](../benchmark/phase-9-slg-timer-route-capacity.md)

**双机扩展 MMO 通过严格容量验收。** 100,000 实体，10,000 移动者和 10,000 观察者。600 秒内 120/120 轮，输入和观察各 1,200,000 次，零超时隙、应用、Tick 和采样错误。最慢 Worker 的完整窗口保守节拍为 19.183333 Hz，最大轮次启动延迟 2.157083 ms。相同配置前一窗有一次 9.849250 ms 超时。两轮已用两种方式验证。 [正式复跑](../benchmark/phase-9-native-split-causal-clock-10k-recheck.json) · [配置及复现](../benchmark/phase-9-windows-native-mmo.md#扩展-mmo-容量通过)

独立发布候选 `3075f41` 组合已验收的 MMO 与 SLG 代码路径，已通过原生持久恢复、真实 Worker 移交和全库短竞态。同一 Linux arm64 构建的标准 SLG 正式窗口通过，最慢 Worker 为 19.511421 Hz。100,000 实体 MMO 十分钟窗口完成全部供给，节拍与时隙未通过，最慢为 16.719725 Hz。两个结果已用两种方式验证。同引擎及发压的 NOCOW 组完成 118/120 轮，最慢 13.625068 Hz，未通过。 [候选及核验](../benchmark/phase-9-composed-mmo-slg.md)

Windows 原生 NTFS 通过三投票硬重启恢复及 100,000 实体 MMO 十分钟严格复跑。复跑完成 120/120 轮，无应用或 Tick 错误，最慢 Worker 为 19.731572 Hz。相同源码的 Linux arm64 构建通过正式 SLG 工况。两次 Windows 窗口的实际差异已归档。合并树与正式验收的 Go 源码和模块一致，并通过全库短竞态、静态检查、273 项工具测试及原生 etcd 定向回归。 [Windows 原生验收](../benchmark/phase-9-windows-native-mmo.md)

后续容量试验分别验证原 5,000 移动者／观察者档与扩展的各 10,000 档。新构建在 Mac Docker 复跑原档完成 110/120 轮，最慢 Worker 为 11.584696 Hz。Mac 与 Windows 各四个 Worker 的双机扩展档在边界 Worker 留在 Windows 并复用指标连接后完成 109/120 轮，最慢 Worker 为 16.346234 Hz，记录 256 次输入错误及零 Tick、采样错误。两组计数和节拍已用两种方式验证。历史通过结果仍由相应固定构建和部署条件界定。 [Mac 原档复验](../benchmark/phase-9-mac-mmo-paged-retest.json) · [双机扩展档](../benchmark/phase-9-native-split-persistent-10k.json)

保留等面积布局后，将两个边界 Worker 从 Windows 移至 Mac。该 6+2 组完成 70/120 轮，最慢 Worker 为 16.582070 Hz，记录 6,672 次输入错误。原发压进程和三票同步存储在 Windows。全窗采样显示 Leader WAL 同步尾延迟与两侧 Worker 节拍在部分分钟同时退化。计数、节拍和存储采样已用两种方式验证。 [双机 6+2 扩展档](../benchmark/phase-9-native-split-mac-six-10k.json)

同一 6+2 方案把 Bot 移至 Mac 后完成 119/120 轮，输入错误从 6,672 次降至 280 次。最慢 Worker 为 16.964203 Hz，仍低于 18 Hz。首分钟记录 WAL 盘写入尖峰。计数及节拍已用两种方式验证。 [Mac Bot 正式窗口](../benchmark/phase-9-native-split-mac-six-mac-bot-10k.json)

将同步 WAL 移至独立 H 盘后，扩展档八个 Worker 均达到 18 Hz，最低为 18.056283 Hz。固定供给完成 118/120 轮，记录 256 次输入错误。严格窗口仍未通过。15 段连续超时隙的首轮与后台压缩区间重叠。数据已用两种方式验证。 [H 盘正式窗口](../benchmark/phase-9-native-split-mac-six-h-wal-10k.json)

同一存储布局和发压构建改用 Worker 原生 gRPC KV 后，扩展档完成 120/120 轮，输入和观察各 1,200,000 次，应用、采样和 Tick 错误为零。最慢 Worker 为 19.042004 Hz。11 轮超时隙，最大启动延迟 822.817625 ms，严格验收仍未通过。所有超时段的首轮都始于后台压缩。数据已用两种方式验证。 [双机原生 gRPC](../benchmark/phase-9-native-split-mac-six-h-wal-native-kv-10k.json)

gRPC 的 5 ms 压缩间隔组完成 119/120 轮，27 轮超时隙，最后一轮观察截止。最慢 Worker 为 18.539270 Hz。最后完整压缩缩短，窗口的供给和时隙门槛仍失败。数据已用两种方式验证。 [压缩间隔对照](../benchmark/phase-9-native-split-compaction-5ms.json)

16K 路由缓存组恢复默认压缩间隔，原始报告完成 120/120 轮，输入及观察各 1,200,000 次，零错误、零超时隙，原始 Worker 指标最慢 19.196113 Hz。已用两种方式验证。收尾跨机时差界定失败，该轮严格验收未完成。 [16K 原始证据](../benchmark/phase-9-native-split-route-hints16k-incomplete.json)

使用 Windows 本地 16K Bot 的同钟组完成 82/120 轮，83 轮超时隙，8,590 次输入错误。八个 Worker 的节拍门槛通过，供给门槛失败。已用两种方式验证。 [本地发压对照](../benchmark/phase-9-native-split-windows-bot-hints16k.json)

Mac 16K Bot 通过因果窗口的正式取证，输入和观察各 1,200,000 次，120/120 轮，零应用、Tick 和采样错误，最慢全窗保守节拍为 19.263333 Hz。一轮超过五秒时隙 9.849250 ms，严格容量仍未通过。数据已用两种方式验证。 [因果完整取证](../benchmark/phase-9-native-split-causal-clock-10k.json)

SLG 本机标准档在 `f3a1764` 再次通过。110,000 实体在 180 秒内完成 3/3 轮，零应用错误、Tick 错误及超时隙，最慢 Worker 为 19.128292 Hz。另以同一进程内世界对照摄像机候选索引与全图扫描。两组结果均已用两种方式验证。 [容量与本地微基准](../benchmark/phase-9-local-slg-candidates.md)

持久 Worker 可选择启用副本空间索引。真实 Worker 验证矩形和 Chunk 位图重置、同代次增量及视野外轨迹锚点。13,750 行候选微基准的小视口和稀疏位图中位耗时分别下降 82.8% 和 80.5%，跨桶发布增加约 25.6%。数据已用两种方式验证。 [基准与原生回归](../benchmark/phase-9-replica-spatial-index.md)

副本索引实载对照的 11,000 实体聚焦组全部通过，索引组的 21 次远端重置和 3 次本地读取均命中。110,000 实体标准全图在同构建索引开关两组分别为 15.799054 Hz 和 15.142205 Hz，均未过节拍。分页优先消除了普通响应超限重读，本地扫描从 6 次降至 3 次。正式复验最慢 15.807907 Hz，窗口内发生重新选主。各组计数及节拍已用两种方式验证。 [实载验收与复现](../benchmark/phase-9-replica-index-capacity.md)

容器故障域的三组轮换严格通过。每次均从两个存活投票成员独立核对已确认回执和新写入。任意物理宿主退出后的持续写入验收需要第三个独立存储投票故障域。 [容器三组证据](../benchmark/phase-9-container-host-loss.md)

整机演练的投票成员采集工具已通过本机三成员 mTLS etcd 轮换硬停。两个存活端分别报告原三成员配置，并各自线性读取到新提交。现场仍需记录物理隔离及端到端 Gateway 证据。 [采集步骤](../../deployments/ha/multi-host/README.md#记录故障前后的投票成员) · [本机演练](../benchmark/phase-9-etcd-quorum-audit.md)

三故障域配置可生成独立的 etcd、Gateway 与双 Worker 实例。同一组角色共享一个 IPv4 和互异端口。使用生成配置在本机 Docker 逐组硬停，每轮完成原投票集选主、存活入口会话恢复及两个入口的新写入。物理隔离待现场验收。 [部署步骤](../../deployments/ha/multi-host/README.md#生成并部署三故障域配置) · [生成配置实测](../benchmark/phase-9-three-domain-deployment.md)

现场工具已在单宿主 Docker 逐组通过人工许可、原投票身份和 Gateway 精确回执联合验收。目标在线的对照轮仅提供故障完成标记时被拒绝。实际整机退出需独立设施证据。 [人工验收命令](../../deployments/ha/multi-host/README.md#执行端到端故障验收) · [演练数据](../benchmark/phase-9-operator-host-loss.md)

现场工具进一步检查目标域两个 Worker、Gateway 和投票端先全部不可达，再采集原会话恢复。单宿主三个逻辑组轮换均通过，三个 Cell 都有新回执，两个存活投票端读回一致结果。目标域备用 Worker 仍在线的反例在采集恢复回执前被拒绝。结果已用两种方式验证。 [完整角色与各 Cell 复测](../benchmark/phase-9-operator-host-loss.md#全部角色下线与各-cell-写入)

现场产物可离线复核。三个逻辑组的原始目录通过成员、故障时序、恢复会话及三个 Cell 回执校验。实际部分停机与七份独立篡改均被拒绝。 [离线复核数据](../benchmark/phase-9-operator-host-loss.md#现场产物离线复核)

V2 带载组合已在本机硬停 etcd Leader，再硬停主 Worker。原投票多数派确认新写入后，未受影响 Worker 继续 Tick 和提交运动。原 Gateway 会话恢复、旧围栏拒写及定时器单次结算均通过。固定供给完成 24/24 轮，记录 37 次全窗应用错误。数据已用两种方式验证。 [连续故障证据](../benchmark/phase-9-v2-loaded-quorum-loss.md)

同一带载组合中，用同一构建对照固定时隙的 MMO 客户端重放。关闭组记录 40 次应用错误；启用组完成 24/24 轮，6,144 次输入及 6,144 次观察，零应用错误和轮次超时。恢复时间和计数已用两种方式验证。 [时隙恢复对照](../benchmark/phase-9-mmo-slot-recovery.md)

万实体带载连续故障通过严格供给验收。固定负载包含 1,000 移动者和 1,000 观察者。本机先硬停 etcd Leader，再硬停活动 Worker。最终构建完成 24/24 轮，输入和观察各 24,000 次，应用错误和轮次超时为零。原 Gateway 会话的首笔新写入恢复上界为 3.889076372 秒，七个未受停机影响的 Worker 中最低为 19.450000 Hz。计数、节拍及恢复时间已用两种方式验证。 [万实体对照与复现](../benchmark/phase-9-loaded-recovery-10k.md)

25,000 实体档的源 Cell 持有 3,104 个权威实体。早期四轮完整供给均未通过。合并检查点的后续构建完成 24/24 轮，输入与观察各 24,000 次，应用错误与超时轮为零。原 Gateway 会话写入恢复上界为 3.874731974 秒，原多数派、接管计数、旧权威围栏和定时器核验通过。 [早期对照](../benchmark/phase-9-loaded-recovery-25k.md) · [严格通过证据](../benchmark/phase-9-standby-phases.md)

同负载延长为 600 秒后，首次样本通过多数派、原 Gateway 会话、权威计数和定时器核验，完成 119/120 轮。源 Worker 故障所在轮超过固定时隙。全窗最低成功 Tick 仍达到 18 Hz，完整供给未通过。 [长窗实测](../benchmark/phase-9-recovery-25k-soak.md)

仅为备用 Worker 启用 Leader 优先写入后，原 Gateway 会话首笔新写入用时 4.410574553 秒，最低全窗成功 Tick 为 19.608333 Hz。仍有 32 次输入及 1 次观察帧错误，完成 119/120 轮，严格供给未通过。结果已用两种方式验证。 [备用写入对照](../benchmark/phase-9-recovery-25k-soak.md#仅备用-worker-优先写入-leader)

合并源标记读取后，同一 25,000 实体工况已通过十分钟严格验收。Leader 和主 Worker 依次硬停，120/120 轮，输入及观察各 120,000 次，零应用错误及超时隙，最低全窗成功 Tick 为 19.763333 Hz。原 Gateway 会话的首笔新写入用时 4.070533005 秒，接管 3,104 个权威实体，旧围栏拒写，持久定时器单次结算。结果已用两种方式验证。 [十分钟严格通过](../benchmark/phase-9-recovery-25k-soak.md#合并源标记读取后通过十分钟严格验收)

主线 `864a8a3` 的本机 25,000 实体十分钟连续故障复验完成全部 120 轮，输入和观察各 120,000 次，应用错误及超时隙均为零，最低全窗成功 Tick 为 19.773333 Hz。原 Gateway 会话的首笔新写入用时 3.389129295 秒。两个原存活投票成员在正式负载窗口内分别线性读取原会话两条旧回执及一条新回执，内容与摘要一致。结果已用两种方式验证。 [主线复验与构建证据](../benchmark/phase-9-recovery-25k-soak.md#主线复验及原-gateway-业务回执)

Windows H 盘固定 VHDX 的 25,000 实体十分钟复测通过独立存储挂载核验和原 Gateway 会话恢复。七个未停机 Worker 的最低全窗成功 Tick 为 19.591667 Hz。正式供给完成 119/120 轮，记录 144 次逻辑操作错误，严格容量未通过。原多数派回执、围栏及定时器核验通过，试验盘已删除且虚机恢复原配置。所有票位于同一物理宿主。任意物理宿主退出后继续写入仍需第三个独立投票故障域。 [Windows H 盘实测](../benchmark/phase-9-recovery-25k-soak.md#windows-h-盘固定-vhdx-复测)

同一 Windows H 盘工况在 `37ee88b` 下验证备用 Worker 接管后确认 37 批并行冷读，原 Gateway 会话首笔写入恢复上界为 4.980979734 秒。七个未停机 Worker 最低为 19.478333 Hz，完成 119/120 轮并记录 109 次逻辑操作错误，严格容量仍未通过。原多数派回执、围栏和定时器核验通过，试验 VHDX 已删除，虚机恢复原配置。 [备用并行冷读实测](../benchmark/phase-9-recovery-25k-soak.md#windows-h-盘备用并行冷读复测)

Windows H 盘构建 `0e5f2a1` 在固定负载下确认 6,747 次守卫输入直连备援权威响应，原 Gateway 会话、原多数派回执、围栏和定时器均通过核验。共完成 119/120 轮，记录 117 次输入错误及 1 次观察帧错误，严格容量仍未通过。试验 VHDX 已清理，虚机恢复原配置。 [守卫输入直连实测](../benchmark/phase-9-recovery-25k-soak.md#windows-h-盘守卫输入直连备援复测)

Windows H 盘构建 `8e3aab5` 启用一秒源探测后通过 25,000 实体十分钟严格验收。完成 120/120 轮，输入和观察各 120,000 次，应用错误与超时隙均为零。七个未停机 Worker 最低 19.306667 Hz，原 Gateway 会话首笔新写入恢复上界 3.837322904 秒，正式窗口确认一次提前围栏。原多数派、原会话回执、旧 Fence、定时器及试验环境回滚已用两种方式验证。真实物理宿主退出后的持续写入仍待第三个独立投票故障域。 [一秒探测实测](../benchmark/phase-9-recovery-25k-soak.md#windows-h-盘一秒探测提前围栏复测)

主线 `aeed4f5` 的万实体短窗复验验证了夹具在正式负载中自动采集业务回执。24/24 轮，输入和观察各 24,000 次，应用错误与超时隙均为零，最低成功 Tick 为 19.750000 Hz。原会话写入恢复用时 3.292745565 秒。缺失必需回执文件和冒用另一存活成员身份的两个离线反例均被拒绝。数据已用两种方式验证。 [自动采集实测](../benchmark/phase-9-loaded-recovery-10k.md#自动采集原-gateway-回执)

早期一个普通卷样本出现存活 Worker 租约集体到期。本机真实三成员 etcd 验证单个 Worker 确认失去租约后的自动恢复。Compose 重启同一容器，新 incarnation 加载原权威 Cell，Epoch 只增加一次，旧路由被拒，原回执仍可重放。进程回归同时覆盖失去多数派时保持存活与恢复存储连接后退出。 [租约失效与自动重启](../benchmark/phase-9-worker-lease-restart.md)

同一 MMO 构建在普通卷的 150 ms 后端提交间隔组完成 74/120 轮，最慢 Worker 为 8.176813 Hz，记录 5 次 Tick 失败和 31 轮超时隙。第 8–10 分钟 Leader 后端提交 P99 落入 256–512 ms 桶。两组各运行一次，Leader 不同。发布保留默认间隔。 [提交间隔对照](../benchmark/phase-9-composed-mmo-slg.md#同一-mmo-构建的后端提交间隔对照)

页级围栏的 V2 组合支持新命名空间内的同 Cell 备用。Linux 容器带载试验强制终止主 Worker，原 Gateway 会话恢复的观测上界为 4.630111866 秒，故障前两条确认回执保留。120 秒窗口完成 24 轮并记录 37 次应用错误。原生三成员 etcd 的 V1、V2 快照恢复均验证原切点回执和定时器单次结算。 [接管与恢复报告](../benchmark/phase-9-guarded-motion-standby.md)

合并构建采用 Btrfs NOCOW 持久卷，600 秒标准 MMO 窗口通过原固定供给及 18 Hz 门槛，最慢 Worker 为 19.892820 Hz。普通卷对照完成全部轮次，仍有超时隙和输入错误。全库原生及定向竞态验证通过。 [发布构建复测](../benchmark/phase-9-guarded-motion-standby.md#合并构建复测)

相同 Go 源码以普通 Btrfs 持久卷在开启 I/O 诊断后再次复测，十分钟完成 120/120 轮，输入和观察各 120,000 次，应用和 Tick 错误及超时隙均为零。最慢 Worker 为 19.807958 Hz，三个成员无慢 WAL 同步日志。数据已用两种方式验证。 [普通卷复测](../benchmark/phase-9-ordinary-volume-io.md)

合并 AOI 建帧优化后，普通持久卷重复通过十分钟门槛。完整供给和原错误门槛均通过，最慢 Worker 为 19.883363 Hz。已用两种方式验证。 [最终普通卷复测](../benchmark/phase-9-ordinary-volume-io.md#合并-aoi-优化后的最终复测)

十万实体的十分钟持久化 MMO 已通过 Windows Hyper-V Linux 容器的正式验收。候选 `d2bcfd8` 使用普通 ext4、八个 Worker、三个同步投票成员，完成 120/120 轮，输入及观察各 600,000 次，错误和超时隙均为零。最慢 Worker 全窗成功节拍为 18.209461 Hz，最大轮次起始延迟为 4.556593 ms。数据已用两种方式验证。该证据归于固定独立权威、单物理故障域和指定硬件配置。 [正式结果与复现](../benchmark/phase-9-durable-mmo-100k.md#windows-ext4-十分钟验收)

同一发布候选在普通持久卷验证 1、2、4、8 Worker 的 MMO 和 SLG 等负载运行。20 Hz 的八组均通过固定供给和 18 Hz 成功 Tick 门槛。同构建的 10 Hz、30 Hz 随后各补验 1 和 8 Worker。后续主线 `020c0b8` 补齐两种 Profile 的 2 和 4 Worker，八组均完成原固定供给。每组应用错误为零。数据已用两种方式验证。 [20 Hz 等负载矩阵](../benchmark/phase-9-durable-scaling-matrix.md) · [10 Hz 与 30 Hz 补验](../benchmark/phase-9-durable-scaling-rates.md)

PointTree 的中位选择降低 MMO AOI 建帧成本。百万实体进程内热点的四路并行候选完成全部固定轮次，应用错误及超时隙均为零。同并行度的逐层排序对照记录四轮超时隙。数据已用两种方式验证。网络、持久存储和物理节点扩展单独验收。 [AOI 大规模对照](../benchmark/phase-9-pointtree-frame.md)

固定独立权威的 V2 无损运动页与提交后基行缓存更新组合，通过单台 Mac 容器集群的十分钟严格 MMO 容量验收。八个 Worker 与三个 etcd 投票成员使用普通 Btrfs 持久卷，WAL 保持同步写入。10,000 实体场景完成 120/120 轮，输入和观察各 120,000 次，超时隙和应用错误均为零，最慢 Worker 为 19.919610 Hz。数据已用两种方式验证。该组合在研究分支 `research/guard-proved-motion-capacity` 中显式启用，并使用新的固定布局命名空间。 [容量报告与复现](../benchmark/phase-9-guard-proved-motion-capacity.md)

早期固定独立权威的紧凑运动页实验在原生 etcd 与双 Worker 中验证了共享页分批、围栏、进程重启、跨区 AOI 和显式移交。早期两组十分钟对照均未通过固定供给与 18 Hz。合批优化完成短窗固定供给，随后加入速度输入优化及 30 秒 MVCC 保留的十分钟组通过全窗门槛。60 秒保留组及部分一分钟分段仍低于门槛。 [长窗对照](../benchmark/phase-9-compact-motion-soak.md) · [短窗调优](../benchmark/phase-9-compact-motion-tuning.md) · [早期通过样本](../benchmark/phase-9-compact-velocity-capacity.md)

V1 紧凑运动页可配置同 Cell 备用。原生三成员 etcd 的真实进程演练覆盖最新位置恢复、路由发布确认丢失、原 Gateway 会话与跨区观察者、旧主拒写和备用页推进。模式使用固定几何及独立命名空间。Linux 普通卷演练的原会话恢复观测上界为 4.061545537 秒，全窗完成 6,144 次输入并记录 12 个应用错误。结果已用两种方式验证。 [接管验收](../benchmark/phase-9-compact-motion-standby.md)

V1 紧凑模式的离线快照保留只存在于运动页的最新位置和版本。新三成员集群恢复后，切点回执对账、旧实体 ID 高水位预留和 Worker 换代后的计时器结算通过原生与竞态测试。 [快照恢复](../benchmark/phase-9-compact-motion-checkpoint.md)

本机十分钟复测固定 30 秒 MVCC 保留。默认压缩批量的全窗节拍通过，发压时隙失败。250 批量同时触发时隙与节拍门槛。容量基线仍需多次复现并保留分段结果。 [压缩批量对照](../benchmark/phase-9-compact-motion-compaction-batch.md)

本机全库原生重跑完成，分布式包 98 个顶层用例均通过。短竞态、静态检查、Go 1.23.0 构建、工具测试及三个示例也通过。普通及竞态命令的包超时增加至 20 分钟，CI 为完整执行设置独立时限。用例数及包清单已用两种方式验证。 [本机校验](../benchmark/phase-9-final-local-verification.txt)

标准 MMO 十分钟持续压测完成两轮，均未达到固定供给和 18 Hz 门槛。60 秒、30 秒 MVCC 保留组的全窗最慢 Worker分别为 12.988680 Hz 和 13.123781 Hz。逐分钟节拍、实际完成量及压缩记录已用两种方式核对。独立权威的原生故障测试另证实在途排空占用迁移槽时，调度租约丢失后可继续完成原 ChangeID。 [持续压测](../benchmark/phase-9-mmo-soak.md) · [在途排空硬停](../benchmark/phase-9-sticky-measured-balance.md#在途排空中的调度器硬停)

发布构建 `2fbba30` 的标准 MMO 复验沿用固定独立权威和规范行预读。两轮均通过固定供给和 18 Hz 门槛。最慢 Worker 分别为 18.951186 Hz 和 18.840695 Hz，计数与节拍已用两种方式验证。独立权威自动拆合、排空和调度重启通过原生进程验收，全库常规及短竞态回归通过。 [标准 MMO 复验](../benchmark/phase-9-mmo-release-recheck.md) · [自动均衡与全库回归](../benchmark/phase-9-sticky-measured-balance.md)

本机组合以 `6983aba8630b1ce4aab495e0386c57484b67c6df` 为验证源，已通过全库普通、竞态、静态检查、示例、模糊测试、Python 工具测试和 Go 1.23.0 构建。真实 Worker、网关和 etcd 的定向竞态验收覆盖 SLG 期限与只读激活、持久空间归属、旧围栏拒绝和跨权威读条件结算。随后提交的 `worldctl inspect-placement` 单独通过命令包竞态测试和原生 etcd 换代检查。 [全库验证日志](../benchmark/phase-9-v5-placement-settlement-composed.txt) · [命令验证](../benchmark/phase-9-durable-placement-verify.txt) · [随后提交的短测与最低版本构建](../benchmark/phase-9-placement-cli-head-verify.txt)

固定独立权威的本机标准 SLG 建档 110,000 实体，完成计划轮次，最慢成功 Tick 为 19.847426 Hz，通过 18 Hz 门槛。较早的空间跟随权威 V5 标量实验完成三轮固定供给，最慢 Worker 为 10.025759 Hz，严格验收未通过。两组的构建及权威策略各有配置记录。另一次同构建的标准 MMO 对照完成各组固定供给，空间跟随和固定独立权威的最慢成功 Tick 分别为 13.020910 Hz 和 17.494647 Hz，均低于 18 Hz。计数及节拍已用两种方式验证。 [标准 SLG](../benchmark/phase-9-slg-standard-sticky.md) · [V5 标量实验](../benchmark/phase-9-linux-slg-standard-deadline.md) · [标准 MMO 对照](../benchmark/phase-9-mmo-sticky-pair.md)

后续空间跟随权威候选 `c2629f1` 及主线构建 `8c53f0a` 已在本机普通持久卷完成 110,000 实体标准档。两次各三轮按时完成，最慢 Worker 分别为 19.542804 Hz 与 19.669636 Hz，应用及 Tick 错误均为零。已用两种方式验证。 [标准档与主线复测](../benchmark/phase-9-event-ready-batch.md#mac-空间跟随-slg-标准档通过)

显式启用标记增量和规范行预读后，10,000 实体 MMO 的两个本机窗口均按时完成固定供给，最慢成功 Tick 为 18.824383 Hz 和 18.161851 Hz，通过 18 Hz 门槛。第二个预读窗口的批量观察帧尾延迟较高。两次结果已用两种方式验证。 [预读对照](../benchmark/phase-9-mmo-sticky-marker-prefetch.md)

独立权威、显式移交、备用接管与可选边界发布的组合通过全库原生进程回归。测试分别加载静态障碍前和独立权威前的旧 Worker。短竞态、定向原生竞态、静态检查及最低 Go 版本构建通过。 [组合回归](../benchmark/phase-9-sticky-composed-regression.txt) · [备用接管](../benchmark/phase-9-durable-sticky-standby.txt)

操作员 Gateway 演练增加独立离线核验，可从保存的探测帧、实例身份和持久回执重算原会话恢复。稳定多机发压可使用 `worldctl` 校验见证的精确命令回执。两条流程均通过原生本机验收，物理主机及现场故障动作由部署环境举证。 [接管与回执复核](../benchmark/phase-9-operator-acceptance.md#原始回执与离线复核)

灾难恢复演练使用实际备份和恢复脚本，在两组独立本机三成员 etcd 集群中记录快照前后确认的精确回执。普通恢复和带 revision bump 的恢复均在启动 Worker 前通过离线对账。 [快照切点实测](../benchmark/phase-9-live-recovery-evidence.md#精确回执对账)

多主机 Linux 部署已提供 etcd、Worker、备用 Worker 和 Gateway 的原生 TLS 配置。本机使用部署示例通过三成员 mTLS 选主、跨 Cell 权威交接、原 HTTPS 会话连续性和精确回执复核。 [按主机分发配置](../../deployments/ha/multi-host/README.md) · [原生 TLS 故障验收](../benchmark/phase-9-native-multihost-tls.md)

同一 TLS 部署样本已通过连续故障。本机在 etcd leader 硬停后维持多数派，再硬停活动 Worker。原 Gateway 会话在已注册备用实例接管后恢复，旧围栏、输入去重和计时器单次结算均有证据。 [连续故障](../benchmark/phase-9-native-multihost-tls.md#存储选主后的同-cell-接管)

分主机配置已通过独立 Linux 网络命名空间验证。容器内使用独立地址、DNS SAN、客户端 mTLS 和 Raft mTLS。三轮连续故障保留同一个 etcd 集群 ID，每轮保留原 Gateway 会话和两条精确回执。数据已用两种方式验证。 [验收日志和复现](../benchmark/phase-9-tls-distinct-network-results.md)

同一分主机配置的 mTLS 快照实测覆盖关闭全部源成员、在独立地址及新证书下建立恢复集群、在启动 Worker 前核对切点及预留已分配 ID。新集群拒绝旧客户端凭据，工作节点用新实例恢复保留实体并提交新命令。 [离线恢复复现](../benchmark/phase-9-tls-checkpoint-results.md)

原生 TLS 带载演练将 Gateway 会话接管与固定供给窗口绑定。5,000 实体档在 120 秒内发出 6,144 次输入，应用错误为零。512 实体档记录 34 个全窗口应用错误。两档均验证故障前后成功输入和持久回执，数据已用两种方式验证。 [带载复现与原始证据](../benchmark/phase-9-tls-loaded-results.md)

Mac 与 Windows 双物理主机通过 Linux 容器部署验证了同世界跨机观察、按位置移交和权威回执。另一个紧凑布局试验强停 Windows 侧 Worker 与 etcd 领导成员容器，Windows 宿主继续运行。Mac 上的两个投票成员恢复提交，备用 Worker 接续原 Gateway 会话并保留已确认回执。原会话恢复观测上界为 13.974941821 秒，以故障许可为计时起点。数据已用两种方式验证。 [双物理主机证据](../benchmark/phase-9-two-host-nat-recheck.md#双机功能和故障)

| 验收项 | 当前证据 |
|---|---|
| 1. 一张地图跨物理节点 | Mac 与 Windows 物理宿主上的独立 Worker 在同一世界完成跨机观察及权威移交。 [双机实测](../benchmark/phase-9-two-host-nat-recheck.md#双机功能和故障) |
| 2. Chunk 与 Cell 解耦 | 固定 Chunk、动态 Cell、拓扑改派和快照恢复均有集成测试。持久 Chunk 加载可按预算保留载荷，并用集群身份及当前键修订重验证。独立的 Chunk 模拟状态按当前 Cell 和 Worker 实例写入。原生 etcd 与真实 Worker 验证改界、改派、进程换代恢复及旧绑定拒写。 [原生缓存证据](../benchmark/phase-9-proved-chunk-cache.md) · [Chunk 模拟状态协议](../protocols/chunk-simulation.md) |
| 3. 独立可迁移权威 | 权威目录持有 Node、Cell、Epoch 和 Fence。真实 Worker 完成跨区、目标就绪及恢复提交。 |
| 4. 自动 Real/Ghost 生命周期 | 进程内边界、显式句柄、区域订阅及路径预测共享 Ghost 生命周期。远端区域快照、版本化差量及区域缓存淘汰有程序化测试。原生进程测试验证供应端租约的共享、主动释放和失联回收。 可选边界 Ghost 在客户端订阅前主动建立远端快照。真实网关消费、版本化移除与 Worker 换代已验证。 [边界 Ghost](../architecture/real-ghost.md#worker-主动维护边界-ghost) [供应端验收](../benchmark/phase-9-supplier-replica-leases.md) [本地来源与拓扑回归](../benchmark/phase-9-local-ghost-interest.md) |
| 5. 跨 Cell 与跨节点 AOI | 回环多 Worker 查询、迁移期间去重、丢包与重同步，以及大于单帧的分页通过测试。MMO Gateway 的回环用例验证两个会话共享同一远端区域及逐级释放。 [进程证据](../benchmark/phase-9-gateway-retained-regions.md) |
| 6. 迁移期间客户端会话连续 | 真实 Worker 换主时，存活的 MMO Gateway 保持原会话和路由。可按空闲租期从目标权威回收实体与会话容量。 可恢复 Join 支持 Gateway 重启后找回未领取实体，未领取定时器随权威处理。 仅配置一个入口的网关在权威移交后仍通过当前所有者验证业务条件。 [恢复用例](../benchmark/phase-9-pending-join-and-stage-window-results.md#gateway-故障测试) · [守卫路由验收](../benchmark/phase-9-guarded-ingress-native.txt) · [未确认可靠帧跨区重传](../benchmark/phase-9-handoff-projection-results.md#gateway-帧重传) |
| 7. 防止双权威写入 | 持久事务比较实体、成员和拓扑修订。迁移随机序列及真实进程故障测试覆盖旧实例、丢响应和重复结算。固定 Tick 合批覆盖源在 Ready 前后宕机，及目标在 Commit 后、激活前宕机。Ready 后在线目标接续原迁移。进程重启后旧权威仍被拒绝。SLG 跨区战斗验证源移交后拒绝过期结算，回复丢失后返回已有回执。 [原生条件提交](../../tests/distributed/slg_cross_cell_battle_test.go) |
| 8. 拆分、合并和重分配 | 小事务支持 Split、Merge、Reassign 和 Drain。真实 etcd 与独立 Worker 已验证 128 实体的分批 Split→Merge，以及同 NodeID 目标换代和不同 NodeID 改派。四 Worker 验证四象限拆分、同 ChangeID 恢复和合回。两个保持 CellID 的 Worker 验证了连续移动 Chunk 对齐边界、并发计划拒绝及围栏。持久管理员可新增 NodeID，并在排空注销后永久退役动态或预配置节点。独立权威可在新命名空间启用矩形拆分和排空合并，原生验收验证权威、Chunk、回执、重启和配置备用接管。 [生命周期](../../deployments/ha/README.md#动态-worker-注册与退役) [移动边界证据](../benchmark/phase-5-native-chunk-boundary.md) [四象限证据](../benchmark/phase-5-native-quad-results.md) [独立权威证据](../benchmark/phase-9-sticky-cell-resize.md) |
| 9. 按实际负载调度 | 真实 Worker 的待处理事件采样在实体数固定时触发超限 Split，按照持久分批发布。 随后真实 Worker 验证待处理事件消退后的合并，及三投票成员 Leader 故障后延续分批拆分。 启用租约调度角色时，备用 Worker 在首选 Worker 强制退出后以实时负载发起并完成新的拆分。 新建独立权威世界可启用测量驱动的拆分及合并。原生进程验证现存权威迁到子 Worker，调度器重启后排空回迁，再发布合并。自动拓扑提交核对负载报告实例与采样拓扑修订，独立 Hybrid 事件轮次参与压力评估。 [负载与拆分证据](../benchmark/phase-5-bounded-topology-results.md#实际负载驱动的拆分) · [拆分故障与合并](../benchmark/phase-9-measured-topology-results.md) · [调度者接管](../benchmark/phase-9-balancer-failover-results.md) · [独立权威自动调度](../benchmark/phase-9-sticky-measured-balance.md) |
| 10. MMO Fixed Tick | 玩家移动、巡逻、跨区授权和 Gateway 示例使用固定 Tick。可选静态障碍在本地与原生 Worker 验证同 Cell 停速和跨界权威。 [运动约束证据](../benchmark/phase-6-motion-constraints.md) |
| 11. SLG Event-driven | 轨迹、关键点、计划替换与到期后提交在共享内核上执行。可选静态矩形导航生成由同一持久计划执行的途经点。真实进程验证暂停后重启、续行、变速跨区和定时器单次结算。 [绕行验收](../benchmark/phase-7-hybrid-navigation-and-coordinator.md#静态绕行) · [原生行军控制回归](../../tests/distributed/slg_march_control_test.go) |
| 12. Hybrid | 本地混合时钟与持久 Worker 的运动和事件路径有测试。原生显式 Hybrid 世界同时运行两种 Profile，验证两次 SLG 到期之间的 MMO 推进，以及双方跨区和事件去重。 可选独立事件周期有快慢两组真实 Worker 证据，本机固定发压分别记录两个系统的实际节拍。同一世界可按 Cell 配置，原生双 Worker 验证异质节拍、目标步长和移交定时器单次结算。 [混合验收](../benchmark/phase-7-hybrid-navigation-and-coordinator.md#显式-hybrid-双-profile) · [独立节拍](../benchmark/phase-7-independent-hybrid-cadence.md) · [可选共用采样](../benchmark/phase-9-shared-hybrid-sampling.md) · [不同 Cell 节拍和跨区计时器用例](../../tests/distributed/cell_cadence_test.go) |
| 13. Camera AOI 与 LOD | 矩形、圆形、多边形、Chunk 和 Cell 集合已实现。球体和视锥的 XY 截面可参与跨 Cell 精确过滤。SLG 用可配置层级投影与聚合，战争迷雾先于投影执行。原生 Worker 验证保留的矩形、不连续 Chunk 与不连续 Cell 订阅、远端轨迹插值和 TTL 回收。 超过矩形候选预算的 Chunk 位图可避开间隙 Worker，原生回归覆盖选中结果与订阅共享。 [SLG 订阅证据](../benchmark/phase-9-slg-retained-camera.md) · [Cell 集合用例](../../tests/distributed/cell_set_aoi_test.go) · [Chunk 集合用例](../../tests/distributed/chunk_set_aoi_test.go) |
| 14. 持久任务和恢复 | Chunk、快照、命令日志、ID 高水位和计时器存在持久恢复程序。启用 V2 工作索引与热行证明的存储恢复到新三成员集群，切点回执与计时器通过实测。日志支持固定快照与有界归并，迁移终态可按原 MigrationID 查询。到期 SLG 定时器在跨区提交响应丢失及两端重启后保持一次结算。 [定时器移交证据](../benchmark/phase-9-typed-motion-and-timer-handoff.md#到期定时器触发权威移交) · [恢复协议](../architecture/persistence-recovery.md) · [恢复证据](../benchmark/phase-9-live-recovery-evidence.md#快照恢复) |
| 15. 可验证故障恢复 | 真实 etcd 多数派故障、离线快照、配额拒写。Coordinator 强制停机时，etcd 持久 Worker 继续跨区提交和查询。 [重启验收](../benchmark/phase-7-hybrid-navigation-and-coordinator.md#coordinator-硬重启) 原生投票成员 WAL 损坏后保持多数派写入，通过 learner 恢复投票人数。 [存储故障证据](../benchmark/phase-8-damaged-voter-results.md) 在途运动移交丢弃 Commit 响应并失去多数派，恢复后核对原迁移、单次位移、计时器、旧 Fence 和业务回执。租约模式验证 Kill 后接管、旧实例拒写、少数派禁止接管、源租约丢失后的 Ready 移交，以及候选分批扫描中和发布前被杀后按同一 ChangeID 恢复，含同 NodeID 重启与其他同 Cell 候选接替。操作员验收入口用原 Gateway 会话、线性一致回执和探测时钟验证硬停后的接管。 [演练证据](../benchmark/phase-9-operator-acceptance.md) |
| 16. 两种 Profile 共用内核 | `make demo` 运行 World Kernel、MMO 和 SLG 示例。 |
| 17. 自动测试、压测、故障注入 | 单元、集成、真实进程、竞态、模糊、故障测试与 pprof、Trace、场景工具可复现。固定 Tick 与跨 Worker 移交有原生 OTLP 因果链验证。 [追踪证据](../benchmark/phase-9-worker-handoff-traces.md) |
| 18. 多节点部署配置 | Compose 可启动多个 Worker 和三成员 etcd。Linux systemd 提供按主机角色分发的 TLS 配置，已通过 Linux 单元校验、本机原生进程与独立 Linux 网络命名空间验收。远端负载工具绑定 Worker 实例，校验实际供给和持久回执。容器存储网络分区与原生 TLS 部署有 CI 入口。 [多主机配置](../../deployments/ha/multi-host/README.md) · [容器故障验收](../benchmark/phase-9-compose-partition-results.md) · [远端验收](../../deployments/ha/README.md#已部署多主机验收) |
| 19. 许可与来源 | 项目采用 Apache-2.0。独立 Go 实现、研究引用与第三方运行时来源已有记录。 [来源与许可](../research/license-analysis.md) |
| 20. 成熟度用实证约束 | 保留逐场景的分位数、原始测量、失败和容量条件。目标部署的具体容量、实际整机故障与业务 RPO/RTO 按现场工况测量。 |


双主机 Compose 生成器支持在 Mac 和 Windows 分别运行 Linux 容器。单宿主验证覆盖双 Compose 映射地址、mTLS、跨 Cell 持久移交和紧凑模式接管。三个单宿主逻辑组分别注入整组硬停，验证剩余多数派继续提交和存活 Gateway 原会话恢复。启用每组独立入口后，三轮同时停掉该组 Gateway，两个存活入口都完成新会话写入，两个存活投票端均线性读取到新回执。实际整机故障仍需在目标环境验证。 [双配置实测](../benchmark/phase-9-two-host-compose-local.md) · [逻辑组硬停实测](../benchmark/phase-9-container-host-loss.md)

同一构建的容量补测使用 15 秒和 30 秒 MVCC 历史保留。15 秒组的节拍及固定时隙均未通过。30 秒组通过全窗节拍和启动延迟，仍有一轮超出时隙。 [15 秒复测](../benchmark/phase-9-compact-motion-retention-15.md) · [30 秒复测](../benchmark/phase-9-compact-motion-retention-30-recheck.md)

合入观察分页与 Chunk 模拟所有权后的主线组合 `257595f` 通过 Go 1.23.11 全库短测和现行 Go 工具链的全库普通测试。本机提供原生 etcd 3.7.1。另行执行的定向竞态覆盖 Chunk 改派、快照切点与旧绑定，以及 MMO／SLG 的跨区观察。 [全库记录](../benchmark/phase-9-current-composed-go.txt) · [Chunk 原生竞态](../benchmark/phase-9-chunk-simulation-verification.txt)

单宿主 Docker 在三个逻辑故障组轮流停掉入口、投票 Leader 和组内 Worker。两个存活入口均可新建会话和提交，原存活入口的会话继续服务。逐成员精确回执读取使用同一次事务返回的成员身份，在线及独立离线校验均通过。 [回执成员实测](../benchmark/phase-9-container-host-loss.md#回执读取成员身份复测)

三域离线汇总已复验三轮原始容器产物，兼容无会话繁忙计数且原始探针重算为零的旧报告。现场可将受信设施方签名的物理资产、隔离时段及原始设施记录与本轮故障许可绑定。设施签名路径已经用合成记录验证，包括拒绝早于原始许可 UTC 时间的签名隔离事件。 [汇总复验](../benchmark/phase-9-operator-host-loss.md#三域汇总复验)

Mac 与 Windows 双物理主机已完成双向应用网络分区实测。Windows 原 Leader 所在少数派拒写，Mac 原两票继续提交，复通后原三票读回相同修订。原 Gateway 会话恢复上界为 16.167424282 秒，保留两条已确认回执。结果已用两种方式验证。 [实测与适用范围](../benchmark/phase-9-two-physical-host-partition.md)

Mac 与两台 Windows 各部署一个投票成员、一个 Gateway 和两个 Worker。三个应用容器组轮流停机，每轮两个原存活投票端均读回原回执和三个 Cell 的新写入。原 Gateway 会话恢复上界分别为 8.790608678、18.000315461 和 11.080147496 秒，均通过 30 秒门槛。已用两种方式验证。 [三宿主轮换](../benchmark/phase-9-three-host-container-rotation.md)

Mac 与 Windows 各四个原生 Worker 建齐 1,000,000 实体。已建立 AOI 的首个正式帧完成八路增量，120 秒窗口完成 13/24 轮，最慢 Worker 为 8.312729 Hz，容量未通过。窗口中三个同步投票成员部署于 Windows。计数和节拍已用两种方式验证。 [双物理宿主实测](../benchmark/phase-9-native-split-million.md#正式窗口)

Windows 原生四 Worker 的 250,000 实体档已通过 600 秒验收。完成 120/120 轮，输入和观察各 300,000 次，零错误，最慢 Worker 为 18.672057 Hz。运行三个同步投票成员，后端与 WAL 分盘。数据已用两种方式验证。 [十分钟容量](../benchmark/phase-9-windows-native-250k.md#十分钟验收)

同供给的 `8d83698` 组合将双机百万档提高至 16/24 轮及最慢 9.691526 Hz，仍低于严格容量门槛。170,000 次输入全部成功。正式窗口证实八个 Worker 均有单 Tick 确认超过 28 条输入。计数与节拍已用两种方式验证。 [组合复测](../benchmark/phase-9-native-split-million.md#八-worker-组合优化复测)

同构建将双机布局扩到十六 Worker 后，百万档完成 15/24 轮，最慢 Worker 为 10.680807 Hz，容量仍未通过。已用两种方式验证。 [扩容对照](../benchmark/phase-9-native-split-million.md#同构建增至十六-worker)

`97596c6` 在同一十六 Worker 布局中完成百万档的 22/24 轮，完成轮观察中位耗时 1.019743 秒。最慢 Worker 为 11.626461 Hz，仍低于门槛。轮次、阶段耗时和节拍已用两种方式验证。 [组合优化对照](../benchmark/phase-9-native-split-million.md#十六-worker-观察索引与冷采样复测)

同一源码的十六 Worker 原生 gRPC 对照在 120 秒内完成 24/24 轮。仍有 8 轮超出时隙、134 次输入报错，最慢 Worker 为 14.389944 Hz，严格容量未通过。轮次、节拍和原生请求数已用两种方式验证。 [原生 gRPC 对照](../benchmark/phase-9-native-split-million.md#十六-worker-原生-grpc-对照)

4×4 分区与已确认脏槽投影的原生 gRPC 组完成百万档 24/24 轮。十六个 Worker 均达到 18 Hz，最慢为 18.020861 Hz。8 轮超出时隙且出现 458 次输入报错，严格容量未通过。已用两种方式验证。 [4×4 复测](../benchmark/phase-9-native-split-million.md#native-grpc-grid16)

在 4×4 组启用冷、热移动合批后，正式窗口确认 3,898 次合并提交，最慢 Worker 为 18.318619 Hz。完成 23/24 轮，276 次输入报错中有 274 次传输超时，严格容量未通过。已用两种方式验证。 [冷、热移动合批复测](../benchmark/phase-9-native-split-million.md#冷热移动合批复测)

同一 4×4 与合批配置分离五条转发通道后，完成 24/24 轮，输入和观察各 240,000 次，零错误。剩余一轮超出时隙 226.148 ms，最慢 Worker 17.666025 Hz，严格容量未通过。结果已用两种方式验证。 [独立转发通道复测](../benchmark/phase-9-native-split-million.md#独立转发通道复测)

五通道 60 秒保留组完成 24/24 轮且全按时，最大启动时差 1.264100 ms，输入和观察各 240,000 次，零错误。仅 Windows `node-12` 的 17.929259 Hz 低于门槛。录得三投票实际生效参数，关键数据已用两种方式验证。 [60 秒历史保留对照](../benchmark/phase-9-native-split-million.md#同构建-60-秒历史保留对照)

## 发布边界

- 任意一台物理主机退出后继续写入，要求剩余投票成员保有多数派，并有存活的 Gateway 与 Worker 入口。三台物理宿主已完成逐组停机。整机断电或全部外部链路隔离，以及恢复后三个原投票端一致读回，仍须按现场流程实测。 [三宿主运行手册](../../deployments/ha/multi-host/README.md#执行端到端故障验收)
- V2 无损运动页的十分钟严格通过样本覆盖单台物理主机和固定独立权威。V2 带载连续进程故障在本机有独立证据。目标部署的业务 RPO/RTO 和实际整机故障仍需实测。本机矩阵已覆盖 10、20 和 30 Hz 的 1、2、4、8 Worker 固定供给，各阶段记录对应构建。已建立 AOI 的双机百万实体窗口覆盖 120 秒。其他硬件、分布与更长负载需按目标部署独立测量。 [本机容量证据](../benchmark/phase-9-guard-proved-motion-capacity.md) · [连续故障](../benchmark/phase-9-v2-loaded-quorum-loss.md) · [性能验证方法](../benchmark/methodology.md)
- 当前引擎主要使用二维布局。内置碰撞覆盖静态矩形和速度驱动的移动点。静态导航使用有界候选角点图。动态导航、移动物体碰撞、复杂 AI、多实体战斗事务及三维空间仍属于扩展范围。示例验证单目标权威结算。
- 同一 Gateway 进程可在 Worker 换主后维持会话。启用空闲租期后可在实体当前权威完成自动清理。Gateway 的进程级高可用和外部身份恢复需要产品接入。
- MMO 和 SLG 的批量观察可共享一次采集。SLG 已知摄像机按视口及 Chunk 并集收窄静态候选，较多视口默认完整采集，可显式启用有界 Chunk 位图，并采集全 Space 的部队候选供轨迹插值。超出位图预算或旧 Worker 时可回到完整取样。Mesh 可对大范围观察分批传输。全局候选规模、快照总预算和到期事件密度会约束持久部署。
- Durable Worker 轮询记录执行到期事件和权威恢复。可启用作用域索引缩小每个 Worker 的读取范围，V1 每轮逐键确认冷记录。显式启用 V2 后可从线性一致工作索引快照复用有相同修订证明的冷行，升级需要停止旧写者。单实体后端载荷、完整候选布局及回执的单事务上限、历史回执长期保留均进入容量预算。 [读取范围及升级](../architecture/durable-worker-index.md)
- 部署在独立故障域时，需要环境内验证 TLS、物理磁盘故障、跨机网络分区、长期负载、业务 RPO/RTO 与客户端体验。当前的回环与容器结果提供复现基线。热点容量门槛使用负载窗口内实际成功的 Worker Tick 频率，最新 1,000 实体集中跨区的 120 秒回环样本通过了该门槛，同参数的较短样本仍有未通过情况。 [最新热点节拍压测](../benchmark/phase-9-authority-routing-and-history-results.md#回环持续负载) 随后扩展为 5,000 实体、256 个运动实体和 256 个观察者。两 Worker 和四 Worker 的集中跨区 MMO 均有热点 Worker 低于 18 Hz。 [扩大工作集复测](../benchmark/phase-9-motion-journal-scale-results.md#5000-实体持续回环) 5,000 实体的四、八 Worker 多边界场景有更多节点实际参与移交，两组均未通过节拍门槛。 [多边界复测](../benchmark/phase-9-multi-edge-and-keyed-spawn-results.md#多边界-mmo)

- 原生 etcd 和独立 Worker 进程验证了 128 个实体的同 Cell 分批接管。新进程可用原 NodeID，其他同 Cell 候选在前任租约失效后也可接续。覆盖部分和全部记录已预备的中断。整个 World/Space 按计划串行接管。生产级的多故障域和客户端暂停时间待验收。 [接管证据](../benchmark/phase-8-staged-failover-results.md) · [决策与限制](../adr/0012-staged-standby-failover.md)

- 源 Worker 的紧凑运动批可用一次事务核对目标持久 Ready 并切换权威。三成员 etcd 停掉多数派并丢弃该事务的成功回包后，已核对唯一终态、旧 Fence 拒写、计时器和业务回执。原生大批次回归验证 64 KiB 比较预算及经典分支。发布版本在四、八 Worker 的 5,000 实体 MMO 复测中，最慢 Worker 分别为 15.133 和 16.032 Hz，仍低于 18 Hz 门槛。 [原生故障及容量数据](../benchmark/phase-9-ready-value-cas-results.md)
- 本机 5,000 实体 SLG 的单 Worker 和八 Worker 样本通过节拍门槛，观察到持久行军抵达。相同主机的两、四 Worker 样本来自较早版本。 [本机 SLG 结果](../benchmark/phase-9-handoff-prepare-window-results.md#单-worker-与-slg-对照) 扩大到 10,000 实体后，八 Worker 仍通过节拍门槛。 [扩大规模](../benchmark/phase-9-slg-10000-loopback-results.md)

- 最新本机候选的受控投影与同 Cell 原生事务成本下降。5,000 实体的全链路对照未通过 18 Hz 工程门槛，运行路径维持发布版。目标 Ready 的单事务实验增加了节点间完整权威行的传输，仍处于研究阶段。 [本机对照](../benchmark/phase-9-sparse-publication-experiment.md) · [Ready 样本](../benchmark/phase-9-sealed-ready-experiment.md)

- 持久 Worker 的权威锁槽已扩大，保持 CAS 和运动屏障。真实进程测试覆盖批量移交丢回执、旧节点端点以及活跃 Gateway 会话。四 Worker 实测最慢节拍为 15.184 Hz。 [锁槽对照](../benchmark/phase-9-stripes-activation-ready-results.md)

- 本机已用真实 etcd 和独立 Worker 验证 mTLS、HTTPS 跨 Cell 迁移、端点信任失效时的持久状态保护与恢复后的命令去重。多物理节点和生产证书策略仍待独立验收。 [TLS 验收](../benchmark/phase-9-local-tls-results.md)

- 本机三成员 etcd 可驱动两个 Profile 的持续场景。10,000 实体 SLG 的八 Worker 样本通过 18 Hz 工程门槛。5,000 实体 MMO 的四 Worker 样本最慢为 3.278 Hz。真实 leader 失效、多数派恢复及过期事件复测通过。物理故障域仍待验收。 [三成员容量与恢复](../benchmark/phase-9-quorum-capacity-results.md)

- 权威速度前置条件减少热路径的 Worker 和存储调用。5,000 实体四 Worker MMO 对照最慢 Worker 为 15.618 Hz，工程门槛仍待通过。相同本机的 SLG 摄像机候选降低了快照耗时并通过 10,000 实体门槛。三原生投票成员的端点研究保留了原选路和一致性策略。 [MMO 与回执](../benchmark/phase-9-guarded-velocity-results.md) · [摄像机候选](../benchmark/phase-9-camera-candidates-results.md) · [端点对照](../benchmark/phase-9-etcd-routing-native-results.md)

- 活 Worker 的本机专属存储连接断开时，备用 Worker 在租约过期后接管。原进程重连时拒绝旧 Epoch/Fence，断链命令按原 ID 只结算一次。三成员 MMO 当前合并版本的最慢节拍为 2.832 Hz，仍低于工程门槛。 [活 Worker 断链](../benchmark/phase-9-live-store-partition-results.md) · [三成员 MMO 复测](../benchmark/phase-9-guarded-velocity-results.md#三投票成员复测)

- 本机 10,000 实体、5,000 摄像机的完整采集和 Chunk 位图样本通过节拍门槛。相同单成员场景中，完整采集 P95 为 32.931 ms，位图为 94.429 ms。大型摄像机选择默认使用完整采集，位图可按链路预算显式启用。三投票成员样本的完整采集最慢 Worker 为 19.654 Hz，位图为 19.724 Hz。 [摄像机窗口](../benchmark/phase-9-camera-chunk-coverage-results.md)
- 三投票成员下的紧凑运动页在 4 KiB 私有部分样本中将每步 PUT 值由 385,480 B 降至 4,624 B。默认运行路径使用完整权威行。可选固定拓扑的运行时已用真实 etcd 验证页合成及跨区恢复。 [隔离写入对照](../benchmark/phase-9-compact-motion-page-native-results.md)

- 批量 Peer Ready 复用原持久事务，直接返回结果状态。三投票成员原生对照验证分配下降，每步两次存储事务。真实故障回归通过。本机 5,000 实体 MMO 复测最慢 Worker 为 3.130 Hz，仍低于 18 Hz 门槛。 [原生对照与正式窗口](../benchmark/phase-9-ready-ack-results.md)

- 固定 Tick 的目标侧批移交可显式启用。Prepare 后少一次复制写，真实多数派故障验证了唯一终态和旧 Fence 拒写。三投票成员 5,000 实体 MMO 成对样本的最慢 Worker 为 3.050 与 3.741 Hz，两组低于 18 Hz 门槛。 [原生故障和回环对照](../benchmark/phase-9-target-finalize-results.md)

- 纯运动直交的原生存储请求由六次降为四次。三投票成员热点对照的最慢 Worker 由 3.647 降至 2.964 Hz，保留为隔离研究。主分支修复同节点回迁后旧 Epoch 的慢 Tick 额外推进。 [试验及故障验证](../benchmark/phase-9-direct-handoff-results.md)

- 守卫速度合批可减少原生存储请求。扩大入口覆盖后的本机热点对照仍低于 Worker 节拍门槛，且合批完成的输入较少。常规 Worker 维持逐条提交。 [守卫速度合批对照](../benchmark/phase-9-guarded-cohort-results.md)

- 等量发压下，最新发布路径完成 3,072 次输入且未出现应用错误，本机最慢 Worker 为 7.561 Hz。18 Hz 目标和独立物理故障域仍待验收。 [完整发压和修复记录](../benchmark/phase-9-guarded-cohort-paced-results.md)

- 工作索引增量读取能减少稳定成员样本的响应量。三投票成员、相同发压量的跨区样本中，最慢 Worker 从 7.300 降至 7.166 Hz。两组应用错误为零，已用两种方式验证。运行时继续使用 V2 全量范围读取，候选保留为隔离研究。 [索引协议和正式窗口](../benchmark/phase-9-work-marker-delta-results.md)

- 同 Cell 运动事务的批容量可设为 64–94。采用 94 行时，四 Worker、三本机投票成员的两次等量对照中，最慢 Worker 分别从 7.287 到 11.867 Hz、从 8.546 到 11.670 Hz。两轮确认的运动步数增加，输入 P99 缩短，18 Hz 门槛仍待通过。 [原生拆批与容量实测](../benchmark/phase-9-motion-batch-size-results.md) · [并行批次研究](../benchmark/phase-9-parallel-motion-results.md)

- 94 行批容量配置的发布二进制在本机八 Worker 样本完成相同发压，应用错误为零，最慢 Worker 为 7.973 Hz。正式窗口仍低于 18 Hz。热节点取样均值高于此前本机四 Worker 样本。 [八 Worker 结果](../benchmark/phase-9-motion-size-scale8-results.md) · [守卫输入合批对照](../benchmark/phase-9-sized-guarded-velocity-results.md)

- V2 工作索引提供显式融合读取。两次本机四 Worker 固定发压中，最慢节点从 9.982 到 11.760 Hz、从 11.889 到 12.288 Hz。输入 P99 两轮均下降。所有样本仍低于每 Worker 18 Hz，跨物理故障域验证待执行。 [融合样本](../benchmark/phase-9-fused-read-94-results.md)

- 启用融合读取和 94 行运动批的发布二进制完成八 Worker 同机 120 秒窗口。6,144 次输入的应用错误为零，最慢 Worker 为 9.568 Hz，整组未通过 18 Hz 工程门槛。末段运动锁等待接近零，热点 Worker 加权节拍仍低于门槛。 [持续样本](../benchmark/phase-9-fused-release-scale8-results.md)

- 本机原生三成员的主 Worker 硬停验收覆盖了真实网关会话。七轮保留 14 条已确认输入回执，原会话恢复首条新输入的中位数为 3.414 秒，有效位置帧间隔的中位数为 3.401 秒。回执和区间已用两种方式验证。独立故障域和设计负载下的恢复验收仍待执行。 [网关恢复样本](../benchmark/phase-9-gateway-failover-results.md)

- 原生 gRPC 在本机三投票成员的同 leader 对照中降低了工作取样耗时与消息体积。证据覆盖串行夹具，运行时继续使用 JSON Gateway。 [原生传输对照](../benchmark/phase-9-etcd-native-transport-results.md)

- 融合事务的增量标记读取已在本机八 Worker 正反序复测。最慢 Worker 从 8.766 到 8.870 Hz、从 8.944 到 9.209 Hz，所有组低于 18 Hz。数据已用两种方式验证。候选留在研究分支。 [完整对照](../benchmark/phase-9-fused-marker-delta-results.md)

- Worker 共享守卫输入已通过原生烟测与丢确认回归。两个八 Worker 等量窗口内，最慢 Worker 降至 4.842 和 4.992 Hz，输入 P99 同时增加。数据已用两种方式验证。运行时沿用现有独立提交。 [完整对照](../benchmark/phase-9-guarded-motion-worker-results.md)

- 目标侧移交的一致确认可供源端投影复用，受控移交每轮少一次线性一致读取。公开投影校验完整快照后直接复制公开组件。八 Worker 等量对照中，两轮最慢 Worker 分别从 8.962 到 10.102 Hz、从 9.362 到 10.057 Hz，均低于 18 Hz。数据已用两种方式验证。 [固定序列及正式窗口](../benchmark/phase-9-handoff-projection-results.md)

- 固定和混合 Tick 可显式启用热行修订证明。八 Worker 的两个等量窗口中，最慢节点从 8.302 到 9.717 Hz、从 8.794 到 9.801 Hz。应用错误为零，18 Hz 目标仍待达到。数据已用两种方式验证。 [发压与配置](../benchmark/phase-9-revision-hinted-runtime-results.md)

- 热行直接复用已验证记录的八 Worker 对照降低了解码耗时，两轮最慢 Worker 分别为 8.550 和 10.237 Hz，低于对应基线。数据已用两种方式验证。候选保留在研究分支。 [等量发压与测试](../benchmark/phase-9-typed-motion-and-timer-handoff.md#八-worker-等量发压)

- 逐行运动写入的本机三组对照已覆盖并发速度命令。放开该命令的等待后，最慢 Worker 为 5.779 Hz、跳过 2,007 行，研究分支保留。 [三组对照](../benchmark/phase-9-row-cas-runtime-results.md)

- 热行配置的本机十分钟窗口完成 15,360 次输入，应用与 Tick 失败均为零。最慢 Worker 为 10.954 Hz。三个投票成员在探测中保持同一 Leader 和任期，默认保留配置的最大后端文件增长至 1,424,146,432 B。数据已用两种方式验证。 [十分钟发压与存储探测](../benchmark/phase-9-loopback-soak-results.md)

- 使用相同 Go 运行时的两次本机十分钟发压各完成 15,360 次输入，应用和 Tick 失败为零。60 秒周期保留场景最后探测的最大后端文件及实际占用分别为 320,552,960 B 和 189,300,736 B，最慢 Worker 为 10.638 Hz。数据已用两种方式验证。 [存储保留对照](../benchmark/phase-9-retention-soak-results.md)

- 持久 Worker 错峰的本机八 Worker 等量复测中，最慢节拍由 9.050 到 9.245 Hz、由 8.715 到 8.901 Hz。各组均低于每 Worker 18 Hz。四 Worker 追踪观察到近邻起点变少，采样阶段重叠时长高于发布调度。候选留在研究分支。 [错峰对照](../benchmark/phase-9-worker-tick-phase-results.md)

- 同一台机器的 Linux 容器中，普通 Btrfs WAL 和后端卷支撑三个 etcd 投票成员。八 Worker、5,000 实体、256 运动实体与 256 观察者的 120 秒多边界和集中热点场景各完成 6,144 次输入，应用错误为零，最慢节拍分别为 19.271 和 19.646 Hz。两个窗口内各四个 30 秒段均超过 18 Hz，节拍和输入计数已双重核验。 [Linux 普通卷与 WAL 介质对照](../benchmark/phase-9-wal-media-results.md)

- 同一规模的 Linux 普通卷故障场景验证真实 Worker 强制终止后保留原 Gateway 会话，两组恢复上界分别为 4.501 秒和 4.964 秒。故障前回执均保留，旧写入被拒绝。Bot 分别记录 19 和 95 个错误。相邻 Worker 的跨区移交受阻，同 Cell 运动持续。独立物理故障域和部署环境的恢复目标仍待验收。 [带压恢复证据](../benchmark/phase-9-linux-loaded-recovery-results.md)

- Linux 普通卷的 10,000 实体 MMO 档未通过容量门槛。两个 2 GiB 配额窗口均出现拒写，4 GiB 的临时配额窗口仍有 7 个超时隙，最慢 Worker 为 12.616 Hz。 [10,000 实体档容量](../benchmark/phase-9-linux-10k-mmo.md)

- 10,000 实体的两项隔离候选均未通过本机容量门槛。较宽融合读取缩短采样。跨批收集增加热行复用后，成功节拍仍下降。保留空缺的最后一轮和实际输入差异。 [融合预算对照](../benchmark/phase-9-linux-wide-fused-work.md) · [跨批修订对照](../benchmark/phase-9-linux-tick-motion-hints.md)

- Linux 普通卷的 11,000 实体 SLG 场景完成三个固定供给轮次，覆盖 5,000 个摄像机和三个 etcd 投票成员。最慢成功 Tick 为 19.980 Hz，应用错误为零。 [SLG 固定供给证据](../benchmark/phase-9-linux-slg-capacity.md)

- 标准 SLG 档首轮在确认建档 46,430 个实体后主动结束。增量候选随后完成 110,000 个实体建档，并暴露十六进制键排序缺陷。正式窗口未通过，排序已修复并通过定向验证。 [首轮准备指标](../benchmark/phase-9-linux-slg-setup.md) · [标准档实测](../benchmark/phase-9-linux-slg-standard-results.md)

- 排序修复后重新运行标准 SLG，首轮完整，正式窗口 Worker Tick 失败为零。最慢成功节拍为 1.837 Hz，固定供给与节拍门槛仍未通过。 [修复复测](../benchmark/phase-9-linux-slg-standard-corrected.md)

- 迁出标记缺席证明在中档 Linux SLG 对照中减少完整回读，两组均通过节拍和固定供给。标准 110,000 实体档全量回读也为零，完成一轮，最慢成功 Tick 为 2.418 Hz。固定供给及节拍门槛仍未通过。 [中档对照](../benchmark/phase-9-linux-event-marker-departures.md) · [标准档](../benchmark/phase-9-linux-slg-standard-departures.md)

[实际容量与性能观测](../benchmark/results.md) · [HA 运维](../../deployments/ha/README.md) · [诊断接口](../architecture/observability.md)

- SLG 可选择 V3 事件工作缓存和到期跨区移交的快速准备路径。真实进程验证离线切换后继续执行原持久行军，组合构建通过全量普通和竞态回归。独立中档对照记录了读取、移交和可见抵达量。两项配置默认关闭。 [缓存](../benchmark/phase-9-event-timer-work-cache.md) · [移交](../benchmark/phase-9-direct-event-timer-transfer.md) · [组合回归](../benchmark/phase-9-event-timer-combined-native.txt)

- V3 缓存与快速移交的标准 SLG 组合建档完成。最慢 Worker 为 3.216 Hz，固定供给只完成首轮。精确返回中的终态静止行占 97.0259%，这一读取类别及逐实体移交成本仍待降低。 [标准档证据](../benchmark/phase-9-linux-slg-standard-combined.md)

- 本机 Linux 10,000 实体 MMO 可选用近期的 etcd Leader 路由提示，线性一致性仍由存储保证。启用组完成全部计划输入，最慢 Worker 为 12.040 Hz。两组均未达到固定轮次和 18 Hz。 [容量对照与选举验证](../benchmark/phase-9-etcd-leader-read-preference.md)

- EventDriven Worker 可显式启用可证明的工作标记 Watch，保留原增量回退。八 Worker 本机中档对照的标记阶段均值中位数由 2.578 ms 降至 1.274 ms，两组通过固定供给与节拍。 [Watch 验收](../benchmark/phase-9-event-marker-watch.md)

- 可选 V4 工作缓存按完整标记证明复用已结算静止行，离线升级验证原定时器单次结算和旧围栏拒写。中档两组完成固定供给，规范键读取下降 99.636184%，已用两种方式验证。 [V4 验收](../benchmark/phase-9-event-settled-work-cache.md)

- 可选锚点计划入口使用单次线性一致批读取与原子提交。中档两组完成固定供给，首轮相同 1,000 个计划的提交阶段缩短 25.391270%，全窗提交 P99 由 37.053 ms 至 39.605 ms。 [锚点入口验收](../benchmark/phase-9-event-anchored-plans.md)

- 标准 SLG 的 V4、Watch 与锚点计划复测确认 110,000 条建档，完成三轮中的两轮。首轮 10,000 次提交从前次 140.614 s 到 88.958 s，最慢成功 Tick 为 3.054 Hz。计数及节拍已用两种方式验证。固定供给和 18 Hz 仍待达到。 [标准组合实测](../benchmark/phase-9-linux-slg-standard-v4-watch.md)

- 持久 MMO 可显式复用已确认运动写入打开速度守卫快路径。10,000 实体启用组发满计划输入，最慢 Worker 为 12.549 Hz，固定轮次及 18 Hz 仍待达到。 [守卫实测](../benchmark/phase-9-mmo-motion-ack-velocity.md)

- 持久 EventDriven Worker 可显式启用只读目标激活。本机中档两组均通过固定供给和节拍，逐实体移交均值从 27.949 ms 降至 25.164 ms。真实 Worker 和 etcd 验证原回执与 Committed 修订保持一致。 [只读激活实测](../benchmark/phase-9-event-read-only-activation.md)

- 持久 EventDriven Worker 可显式启用 V5 期限索引。直接读取到期和恢复候选，独立维护完整投影；原生竞态 Worker 验证离线升级与丢 Commit 应答后单次结算。本机中档两组完成固定发压，启用组轮次采样均值的中位数下降 36.347432%，逐实体移交均值增加 22.559343%。 [索引、窗口与故障证据](../benchmark/phase-9-event-deadline-linux.md)

- 组合启用期限索引与只读激活后，标准 SLG 首次完成三轮固定供给，最慢 Worker 为 10.026 Hz。正式窗口记录标量 Ready 超时。逐实体移交和成功节拍仍需扩展。 [标准组合](../benchmark/phase-9-linux-slg-standard-deadline.md)

- 进程内 Space 支持可注入的独立权威策略。跨 Cell 位置更新、显式转移、旧权威拒绝、同 Cell 查询去重及拓扑更替已有竞态测试。持久存储可在同一线性一致读中显式提供几何与空间归属信息。默认持久 Worker 继续按位置移交权威。 [权威契约](../architecture/ownership.md) · [原生验证](../benchmark/phase-9-durable-placement-verify.txt)

- SLG 到期移交合批研究完成标准档固定供给，最慢 Worker 为 10.185 Hz。候选留在研究分支。 [标准档合批结果](../benchmark/phase-9-linux-slg-standard-cohort.md)

- MMO 宽读取、宽写入及两者组合均未完成全部 24 轮或 18 Hz 门槛。三个候选的输入 P99 高于控制组，方案留在研究分支。 [四组隔离对照](../benchmark/phase-9-mmo-width-factorial.md)

- MMO Gateway 可显式启用读条件结算。真实进程覆盖仅西侧入口、提交到东侧权威、攻击者迁移后回执重放。原生 etcd 覆盖成功响应丢失及目标仅更新一次。 [跨权威结算](../protocols/conditioned-settlement.md)

- SLG 研究分支的有界期限流水线已通过同构建中档对照。三窗口组保持 19.922 Hz 和零应用错误，结算后的观察与排队情况单独采样。标准档有 47.358692% 定时信号遇到窗口上限，正式窗未通过。运行路径仍选用标量 V5。 [中档结果](../benchmark/phase-9-slg-deadline-pipeline-medium.md) · [标准档结果](../benchmark/phase-9-slg-deadline-pipeline-standard.md)

- 持久空间候选目录原型在独立研究分支通过原生 etcd 分页、迁移和删除验证。目录显式刷新，保留为后续缩小供应者范围的候选。 [范围与升级条件](../architecture/durable-independent-placement.md)

- SLG 三窗口读前去重跳过 24,562 次规范行读取，标准档完成 2/3 轮，最慢 Worker 为 8.731939 Hz。候选保留研究分支。 [读前去重标准档](../benchmark/phase-9-slg-deadline-selective-standard.md)

- 持久 Worker 可为新世界启用固定布局独立权威。原生测试覆盖跨界固定运动、其他 Worker 查询、远程 Gateway 观察、同 NodeID 换代、过期任务补执行和旧写拒绝。固定布局的空间索引路由与动态几何仍待实现。 [运行与部署约束](../architecture/durable-independent-placement.md)

- 持久独立模式支持管理员显式移交权威。真实进程验证空间坐标保持、旧权威拒写、失去回复后重放、后续移交后重放，以及未就绪时保留 ABORTED 证据。 [显式移交协议](../protocols/authority-offload.md) · [组合复测](../benchmark/phase-9-durable-sticky-native.txt)

- 所有 Worker 使用同一固定布局和备用名单的新世界，支持独立权威的同 Cell 备用接管。真实 etcd 验证阶段事务中断、备用改派和发布应答丢失。独立 Worker 验证原权威租约确实到期，几何外实体与持久 SLG 定时任务由备用权威继续处理。 [接管契约](../architecture/sticky-standby-storage.md) · [证据](../benchmark/phase-9-durable-sticky-standby.txt)

- 独立权威新世界可显式启用矩形边界发布，保持现有权威映射。原生 Worker 验证边界版本更新、跨 Cell AOI、旧版复制请求失效、新实体按布局路由以及固定 Chunk 数据连续性。拆合模式已通过矩形拆分、排空合并及拆分后的备用接管验收。 [边界发布协议](../architecture/sticky-boundary-edit.md) · [拆合验收](../benchmark/phase-9-sticky-cell-resize.md)

- 同一构建的 10,000 实体 MMO 位置跟随与固定独立权威样本均完成计划的 24,000 次输入，应用错误为零。最慢成功 Tick 分别为 13.020910 Hz 与 17.494647 Hz，均低于 18 Hz。两组输入 P99 分别为 150.058424 ms 和 106.974788 ms，P99.9 分别为 345.069763 ms 和 438.695197 ms。数据已用两种方式验证。 [标准 MMO 同构建对照](../benchmark/phase-9-mmo-sticky-pair.md)

- 独立权威新世界可在同一配置组合边界调整与同 Cell 备用接管。真实进程完成边界调整、Primary 强制终止、备用接管、备用进程重启和再次改边界。旧实例写入被拒绝，跨 Cell AOI 及新实体路由使用当前几何。真 etcd 的故障注入复验丢回执、未就绪移交终止及后续几何改动。 [运行契约](../architecture/sticky-geometry-standby.md) · [原生及全库回归](../benchmark/phase-9-sticky-combined-standby.txt)

- 固定独立 MMO 的工作标记 Watch 通过定向故障回归。同构建正式对照的两组均完成计划，启用组最慢成功 Tick 为 17.108166 Hz。候选及证据保留于本地研究分支。 [对照及失败门槛](../benchmark/phase-9-mmo-sticky-watch.md)

- 同一构建的默认和固定独立权威均通过本机带载备用接管。强制终止 Worker 后，原 Gateway 会话分别在 4.464406 秒和 4.355713 秒的观测上界内恢复。两组的旧权威均被拒绝，备用 Worker 在新 Epoch 结算一次到期任务。错误数按整个固定工作窗口统计，分别为 23 和 11。数据已用两种方式验证。 [带载接管证据](../benchmark/phase-9-linux-loaded-sticky-standby.md)

- 标准 MMO 的固定独立权威标记增量对照中，两次增量运行按时完成 24 轮和 24,000 次输入。最慢成功 Tick 为 18.794145 Hz 与 17.990125 Hz。研究分支保留同一集群的容量证据。两次基线各有一轮超出时隙，固定供给门槛未通过。数据已用两种方式验证。 [正反序对照](../benchmark/phase-9-mmo-sticky-marker-delta.md)

- 存储集群身份校验后的 MMO 增量对照中，三个窗口均完成按时供给，最慢成功 Tick 依次为 18.007376 Hz、16.099068 Hz 和 17.579348 Hz。受控响应验证更换存储集群后的基线失效。候选保留研究分支，数据已用两种方式验证。 [补强后的对照](../benchmark/phase-9-mmo-sticky-cluster-guard.md)

- 标记增量及有界规范行预读随发布分支提供显式开关。正反序固定供给、原生 etcd 竞态、旧 Worker 兼容和全库进程回归已核对。跨物理节点及生产尾延迟须按实际部署验证。 [运行契约](../architecture/durable-worker-index.md#独立权威的运动标记增量与预读) · [过程证据](../benchmark/phase-9-mmo-sticky-marker-prefetch.txt)
