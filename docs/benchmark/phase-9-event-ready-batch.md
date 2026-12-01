# 到期计时器移交的 Ready 合批

研究分支 `research/event-timer-ready-batch` 的固定构建为 `1cb669640c10a96ded69fe678588d89a1a59efd5`。候选通过保留的 Tick 工作槽收集同目标 incarnation 和几何版本的 Ready 通知。目标事务验证源、目标成员及各条规范记录。丢失或畸形确认时，源核对原 MigrationID 的当前规范阶段再恢复。普通移交事务承担权威切换、投影和收据提交。

真实 etcd 的四条并发同目标微基准只计目标 Ready 阶段。每批平均耗时从 13.700 ms 到 9.177 ms。存储 HTTP 请求从 16 次到 2 次，节点间请求从 4 次到 1 次。原生故障测试验证批量确认丢失后每条计时器保留原迁移和一条回执。 [原生及窗口核验](phase-9-event-ready-batch-verify.txt)

## Linux 中档固定供给

Apple M4 上的 OrbStack Linux arm64，八个 Worker、三个 etcd 3.7.1 投票成员及普通 Btrfs WAL 与后端卷。两组共用同一构建，每组建档 11,000 实体，每轮 5,000 个摄像机，三轮间隔 60 秒，正式窗口 180 秒。两组均启用 V3 定时器缓存和快速移交准备。

| 指标 | 逐实体 Ready | 启用 Ready 合批 |
|---|---:|---:|
| 完整轮次 | 3 | 3 |
| Bot 行军尝试 / 错误 | 1,422 / 0 | 1,423 / 0 |
| Bot 观察到的抵达 | 957 | 958 |
| 逐实体移交尝试 / 错误 | 1,047 / 0 | 1,047 / 0 |
| 逐实体移交平均耗时 | 27.319 ms | 26.857 ms |
| 最慢 Worker 成功 Tick | 19.997882 Hz | 19.999172 Hz |
| 收集到的单条 / 两条批次 | — | 49 / 1 |
| 获批的多条批次 / 实体 | — | 1 / 2 |
| 平均形成等待 | — | 2.127 ms |

两组完成固定供给并通过 18 Hz。候选在该负载只形成一个多实体批次，逐实体移交均值差为 1.690955%。这对样本不足以确定整链路收益。次数、节拍与均值差已用两种方式验证。候选保留在研究分支。 [双组摘要](phase-9-event-ready-batch.json)

## 复现

~~~sh
git switch --detach 1cb669640c10a96ded69fe678588d89a1a59efd5
for arm in off on; do
    if [ "$arm" = on ]; then
        set -- --durable-event-timer-ready-batch
    else
        set --
    fi
    python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
        --output "$test_dir/ready-source-$arm" --mode durable-slg --slg-size intermediate \
        --work-cache-rows 16384 --event-work-marker-delta --event-work-marker-departures \
        --slg-troop-parallelism 8 --event-timer-work-cache --durable-event-timer-transfer "$@" || break
    python3 -B tools/verify_slg_capacity.py "$test_dir/ready-source-$arm" "$test_dir/ready-source-$arm.json" \
        --slg-size intermediate --slg-troop-parallelism 8 \
        --event-timer-work-cache --durable-event-timer-transfer "$@" || break
done
~~~

## V5 期限索引与 Ready 合批

研究分支 `research/event-timer-ready-v5` 的 `4e3387f` 将目标恢复标记与 Ready 同事务写入。每个实体独立提交权威切换、计时器回执和业务日志。原生 etcd 3.7.1 故障回归覆盖 Ready 应答丢失后按原 MigrationID 恢复、每实体一次结算和目标只读激活。

四条同目标记录的原生 Ready 微基准使用单个投票成员，每次包含六轮，两组各重复两次。中位耗时从 15.678333 ms 降至 10.4695905 ms，下降 33.222553%。每次存储 HTTP 请求从 16 降至 2，节点间请求从 4 降至 1。

同一候选在 Mac 的 Linux arm64 容器验证中档空间跟随 SLG。八个 Worker 和三个同步投票成员使用普通持久卷。11000 个实体建档完成，包含 1000 支部队及每轮 5000 个观察者。正式 180 秒完成 3/3 轮，无应用、Tick 或时隙错误。最慢 Worker 为 19.984851 Hz，最大轮次启动延迟为 35.889402 ms。窗口内确认了 5 个多实体 Ready 批，覆盖 10 条记录。计数、节拍及微基准数据已用两种方式验证。 [实际命令、原始摘要及 SHA-256](phase-9-event-ready-v5-intermediate.json)

## Windows ext4 标准档

同一 V5 Ready-only 构建 `4e3387f` 在 Windows Hyper-V Ubuntu amd64 复测 110,000 实体、10,000 支部队、每轮 5,000 个观察者。与 [Windows 完整移交合批组](phase-9-linux-slg-standard-cohort.md#windows-ext4-标准档) 使用同样的普通 ext4 卷、三个同步投票成员与固定供给。两组运行不同二进制，采样 Leader 也不同。

正式 180 秒完成 1/3 轮，有一轮中断及一轮漏轮。首轮 10,000 条行军确认耗时 119.746436429 秒。正式窗行军提交 12,557 次，应用错误 8 次，Tick 失败 4 次，最慢 Worker 为 3.954611 Hz。报告确认 101 个多实体 Ready 批，共 203 条记录。首分钟 Leader 的 WAL 同步 P99 位于 32–64 ms 桶，后端提交 P99 位于 512–1,024 ms 桶，随后两分钟的后端提交 P99 位于 16–32 ms 桶。验收未通过，虚机资源和试验卷已恢复。计数与节拍已用两种方式验证。 [执行参数、原始测量摘要及校验](phase-9-windows-slg-standard-ready-v5.json)

## V5 单实体目标提交中档

`research/event-timer-target-finalize-v5` 的 `d80c635` 将同一实体的目标 Ready 与权威 Commit 合成一次围栏事务。每个实体继续使用原 MigrationID，保留独立的提交修订及原计时器回执。定向原生故障测试覆盖目标成员换代、拓扑冻结、提交回包丢失、计时器耗尽后库存恢复及再次回迁。若确认返回本 Worker 的更新 Epoch，原 Tick 发布最新状态并停止处理剩余计时器，下一轮重新取样该权威。

Mac Linux arm64 容器中档完成 3/3 轮，八 Worker、三同步投票成员、11,000 实体、1,000 支部队。行军提交 1,427 次，无应用、Tick 或时隙错误。最慢 Worker 为 19.995353 Hz，最大启动延迟 30.475770 ms。源端发起及确认各 1,049 次，目标端实测确认提交 1,049 次，未知结果和兼容回退为零。计数及节拍已用两种方式验证。 [中档实测和原始摘要](phase-9-slg-target-finalize-v5-intermediate.json)

## V5 单实体目标提交标准档

构建 `d80c635` 在 Mac Linux arm64 容器运行十一万实体标准空间跟随 SLG。八个 Worker 及三个同步投票成员使用普通 Btrfs 卷，计划维持 180 秒、3 个 60 秒时隙、10,000 部队及每轮 5,000 个观察者。

| 指标 | 实测 |
|---|---:|
| 建档实体 | 110,000，零错误 |
| 完整轮次 | 3/3，零超时隙 |
| 首轮行军提交和整轮耗时 | 51.627124719 s ／ 56.552379885 s |
| 行军提交 / 应用错误 | 14,118 / 0 |
| 抵达查询、三档 LOD、共享帧 | 30,000、各 5,000、3 |
| 最慢 Worker 全窗成功节拍 | 13.135506 Hz |
| Tick 失败 | 1 |
| 最大轮次启动延迟 | 1.172475 ms |
| 严格门槛 | 未通过 |

目标提交路径共发起 10,667 次，源端确认和目标端确定提交各 10,666 次，1 次结果未确认，旧端点回退为零。唯一 Tick 错误包含目标调用超时和确认冲突。最慢节点的采样、实体任务及发布阶段均值分别为 9.645706 ms、30.895749 ms、6.738931 ms。各分钟 Leader 的后端提交 P99 落在 64–128 ms 桶。该构建与本机完整合批旧档的实际行军数、存储环境及 Leader 有差别，因此分别记录实测。计数与节拍已用两种方式验证。 [标准结果及原始证据摘要](phase-9-slg-target-finalize-v5-standard.json)

## V5 有界追赶标准对照

`c750389` 在同一 Mac、普通 Btrfs 和相同负载复测，只追加 `--worker-tick-catchup`。执行器每个保留截止均运行实际 V5 Worker Tick，按真实时间读取到期任务。原生测试核对了失败计数、取消退出和原计时器回执。

| 指标 | 原目标提交 | 加有界追赶 |
|---|---:|---:|
| 正式轮次和超时隙 | 3/3，0 | 3/3，1 |
| 首轮行军阶段／完整轮次 | 51.627124719／56.552379885 s | 57.962798544／63.388721796 s |
| 行军和应用错误 | 14,118／0 | 14,422／0 |
| 最慢 Worker 节拍 | 13.135506 Hz | 12.429238 Hz |
| Tick 失败 | 1 | 0 |
| 最大轮次启动延迟 | 1.172475 ms | 3,389.165588 ms |

追赶组记录 5,000 个保留截止和 10,353 个丢弃截止。Leader 均为 capacity-0，追赶组头两分钟后端提交 P99 位于 256–512 ms 桶，原组为 64–128 ms 桶。两个正式窗口各跑一次，行军完成量及存储尾部延迟均有差异。追赶组未通过容量门槛，保留为独立研究开关。数据已用两种方式验证。 [供给、差分计数和实测](phase-9-slg-target-finalize-catchup-standard.json)

## Windows ext4 V5 目标提交标准档

`d80c635` 在同一台 Windows Hyper-V Ubuntu amd64 测试虚机上完成 180 秒固定供给窗口。使用普通 ext4 和三个同步投票成员，运行 110,000 实体、10,000 支部队、每轮 5,000 个观察者。8 vCPU、10 GiB 固定内存只用于该隔离虚机试验。核验结束后，虚机恢复原 CPU、内存和运行状态，两只试验卷均已清理。

| 指标 | 目标提交 |
|---|---:|
| 完成／计划轮次 | 2／3 |
| 超时隙／中断轮次 | 3／1 |
| 最大轮次启动延迟 | 58,656.707726 ms |
| 首轮行军／完整轮次耗时 | 83.460326878／106.136896875 s |
| 行军请求／应用错误 | 14,432／8 |
| 最慢 Worker 节拍 | 7.400157 Hz |
| Tick 失败 | 0 |

正式窗口记录 9,429 个源请求、9,427 个源确认和 9,428 个目标提交。各端按照本地时间采样，窗口边界可截断同一次移交的不同阶段。Leader 三分钟的 WAL fsync P99 均处于 8–16 ms 桶，后端提交 P99 依次处于 8–16、16–32、16–32 ms 桶。该组的长轮次与低节拍在这些存储尾延迟桶下仍出现，后续需检查 Worker 作业和投影成本。客体和宿主独立验证器结果一致，窗口计数已用两种方式验证。 [存储、轮次和校验](phase-9-windows-slg-target-finalize-standard.json)

前两轮行军启动分别确认全部 10,000 和 4,287 个请求，第三轮在窗口截止时中断。Bot 日志记录截止时间超限，第三轮有 8 个返回错误的请求。三个正式分钟采得的 Worker、etcd 和 Bot 进程 CPU 平均合计为 6.075238、6.679400 和 6.727137 个逻辑核。node-0 分别为 0.612773、0.607107 和 0.616240 个逻辑核。核算采用单调时钟的窗口端点差及逐样本差，两种方法一致。

## Mac 分页、有界追赶与目标提交

`53a52b0` 相较 `c750389` 只增加 `--event-deadline-paged-projection`，保持八 Worker、三同步投票成员、普通 Btrfs 和固定标准供给。最慢 Worker 实际完成 19.699835 Hz。首轮启动耗时 18.283803803 s，完整轮次耗时 20.812872224 s。三轮按时完成，最大起始延迟 25.034178 ms，全部 13,675 个行军请求和三万次抵达查询均无应用错误。观察到 32,967 次分页发布和 35,468 个实体变更。

唯一门槛失败为 node-7 一次 Tick 错误。目标 HTTP 请求达到它的一秒截止期限，源端首次线性查询未取得该次移交的持久提交证据。Leader 为 capacity-2，后端 P99 依次位于 32–64、8–16、8–16 ms 桶。非分页组的 Leader 为 capacity-0，存储尾延迟不同，不能把全部差值归因于分页。正式窗和计数已用两种方式验证。 [供给、时钟与计数](phase-9-slg-target-finalize-paged-standard.json)

公开 Profile 查询现在直接从持久快照生成分离的公开视图，保留规范读取、公开字段筛选和两种版本。Apple M4 的五次本地投影微基准中位耗时由 429.8 降为 224.3 ns/op，每次分配由 1,504 降为 680 B，分配次数由 15 降为 7。此基准只运行对象投影，未测量网络到端的请求收益。数值已用两种方式验证。 [原始测量与竞态回归](phase-9-profile-view-projection.txt)
