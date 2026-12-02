# Phase 9 · 25,000 实体 MMO 带载连续故障

`sticky-cross-25k` 保留万实体档的 1,000 个移动者、1,000 个观察者、20 Hz 模拟频率及五秒时隙。总实体数提高到 25,000，在进程硬停前要求源 Worker 的实际权威实体至少为 2,500。八个活动 Worker 与一个同 Cell 备用通过三个同步 etcd 投票成员运行。发压持续 120 秒，第 20 秒停 Leader，第 40 秒停源 Worker，第 90 秒到期见证定时器。场景使用 Mac 上隔离的 Linux arm64 容器。

严格复核检查完整时间窗、零应用错误和超时，以及七个未停机 Worker 的保守 Tick 频率至少为 18 Hz。故障证据另行核对原多数派、持久回执、原 Gateway 会话、旧权威拒写、跨空间位置保留及定时器单次结算。增大的准备预算只用于创建实体至发压开始之前。

## 接管候选

本轮候选实现保存在 `research/phase9-loaded-recovery-25k`。原始运行的源码提交和各二进制摘要见后面的数据文件。

紧凑记录先翻译为物理比较和写入，再分别核算两个列表。每个列表以 96 项为上限，计入命名空间围栏、运动页、组围栏与工作索引的实际开销。保留 768 KiB 的批次字节预算，单条超大实体由后端限额判定。常见紧凑场景每批最多 30 条，触及限额时缩小本批。非紧凑作用域和旧版扫描沿用各自的原有分页规则。

同一个 etcd 集群内，已确认一批的事务修订作为下一批的持久游标比较项，可复用已经核对的拓扑、成员及围栏。后续分批及发布仍在各自事务里比较所有条件。结果不明时退出本次调用，下一次从持久游标重读。真实 etcd 回归让第二批在提交后丢失响应，核对第三批继续推进，全部实体仅切换一次 Epoch，并且发布前受影响权威继续被围栏。该路径依赖部署的 etcd 端点属于同一集群。

## 实测

| 构建及存储 | 首笔新写入恢复上界 | 完成轮次 | 输入 / 观察尝试 | 应用错误 | 超时轮 | 接管核验 |
|---|---:|---:|---:|---:|---:|---|
| 原实现，普通 Btrfs `742e9d5` | 6.092519268 秒 | 23 / 24 | 24,000 / 23,000 | 103 | 1 | 回执及定时器通过，权威实体计数均为 3,104 |
| 优化，普通 Btrfs `5f9fe08` | 7.963354469 秒 | 11 / 24 | 24,000 / 11,000 | 12,118 | 13 | 本轮定时器证据未完成 |
| 优化，NOCOW Btrfs `9a7b772` | 5.759616183 秒 | 23 / 24 | 24,000 / 23,000 | 95 | 1 | 回执及定时器通过，权威实体计数均为 3,104 |
| 优化，NOCOW Btrfs 与原生 gRPC `8b82df1` | 6.894863635 秒 | 23 / 24 | 24,000 / 23,000 | 114 | 1 | 回执及定时器通过，权威实体计数均为 3,104 |

普通卷基准的分批接管至拓扑提交耗时 2.686847998 秒。普通卷优化轮中，etcd 记录 2.886826297 秒的同步写延迟，随后七个幸存原 Worker 与备用的成员租约均到期。该轮保留 Gateway 首笔新写入及 Bot 原始数据，整轮故障验收失败。这两轮受不同的存储延迟影响。

NOCOW 组在新建的 WAL 卷和后端卷上验证根目录、子目录与实际文件的属性继承，并用 etcd 启动参数和多数派回执核对同步持久化。接管至拓扑提交耗时 2.687260997 秒，七个未停机 Worker 的最低全窗节拍为 19.200000 Hz。

同类 NOCOW 卷的原生 gRPC 组在源和备用上均报告原生精确读与事务写入，最低全窗节拍为 19.266667 Hz，接管至拓扑提交耗时 3.986194550 秒。两种传输各完成一次 NOCOW 样本。四轮严格验收均未通过。已用 Python 验收工具及 Ruby 原始证据复算供给、恢复和节拍。普通卷优化轮的运行报告另用逐操作计数与原始探针核对。 [原始证据摘要和校验值](phase-9-loaded-recovery-25k.json)

下一轮需要分别计量控制读取、标记分页、物理记录读取、CAS 及确认丢失后的重试。普通卷的租约集体到期也暴露了存储延迟恢复后 Worker 仍处于围栏状态的运行风险。现有实验运行在同一宿主机内，整机故障验收依赖独立投票故障域。后续在原门槛下完成各阶段测量及并行批次验收。 [分阶段耗时及严格通过样本](phase-9-standby-phases.md)

## 复现

~~~sh
python3 -B tools/loaded_recovery_experiment.py --source "$PWD" --output "$dwe_out" \
    --etcd "$dwe_etcd" --etcdctl "$dwe_etcdctl" --mode sticky-cross-25k \
    --sticky-motion-pages --guarded-motion-v2 --leader-first --mmo-round-recovery
python3 -B tools/verify_loaded_recovery.py "$dwe_out" "$dwe_out/verified.json" sticky-cross-25k \
    --sticky-motion-pages --guarded-motion-v2 --leader-first --mmo-round-recovery --require-complete-offer
~~~

输出目录须为新的私有目录，etcd 与 etcdctl 使用同一 Linux arm64 发行版本。

对照使用 NOCOW 时，执行和复核命令均加 `--btrfs-nocow`。原生 gRPC 组再同时加 `--etcd-native-kv`，Worker 使用固定的 `etcdgrpc.mod` 和 `etcdgrpc` 构建标签。复核要求真实的原生请求计数。阶段的原生丢确认测试运行 `go test -count=1 ./tests/distributed -run '^TestNativeStickyMotionPageStandbyRecoversLatestPageAndGatewaySessions$/^guarded-wire-v2$'`，在候选提交上验证三批中第二批确认丢失。
