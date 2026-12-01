# 同一构建的 MMO 与 SLG 发布候选

`release/composed-mmo-slg` 分支的 `3075f41` 由 `020c0b8` 和 `d2bcfd8` 两条路径组合。前者包含本机通过的空间跟随权威 SLG，后者包含 Windows ext4 通过的独立权威 MMO 及 V3 无损运动页。两类配置沿用原命名空间契约、存储事务及回执围栏。

组合实现统一了单线 Tick 追赶配置、命令参数和指标。V3 运动页按命名空间独立准入，V5 定时器只在对应的事件配置启用。投影保留 V5 稀疏分页以及 MMO 冷组件按需取值。原生首轮组合检查发现，配置读取早于命令行注入存储端点，V5 Worker 被提前拒绝。修复把存储要求放到 Worker 初始化阶段，使用 CLI 或配置文件传入权威地址的路径均可启动。

修复后原生 etcd 与独立进程验收通过。包括 V1、V2 及 V3 无损运动页的快照恢复，V5 有界追赶与目标移交组合，SLG 丢提交回执后的进程恢复，以及 Chunk 模拟状态按活动 Cell 改派。全库短竞态和静态检查均通过。 [原生及短竞态输出](phase-9-composed-mmo-slg-native.txt)

## 同源固定供给

两个场景的 `worldd`、`bot` 和 etcd 二进制 SHA-256 逐项相同，阶段实际发压参数分别与各自的历史正式供给逐字一致。运行环境为单台 Mac 上的 Linux arm64 容器。每个场景独立运行八个 Worker、三个 etcd 3.7.1 同步投票成员和两个普通 Btrfs 测试卷。两个场景的四个测试卷均已回收。 [实际命令、各 Worker 计数和原始文件 SHA-256](phase-9-composed-mmo-slg.json)

| 场景 | 正式窗口 | 轮次 | 应用与 Tick 错误 | 最慢 Worker | 超时隙 | 最大启动延迟 | 验收 |
|---|---:|---:|---:|---:|---:|---:|---|
| 100,000 实体独立权威 MMO | 600 s | 120/120 | 0 | 16.719725 Hz | 6 | 379.271944 ms | 未通过 |
| 110,000 实体空间跟随 SLG | 180 s | 3/3 | 0 | 19.511421 Hz | 0 | 25.862317 ms | 通过 |

MMO 输入和观察各 600,000 次，共完成 120 次共享观察帧。五个 Worker 的全窗节拍低于 18 Hz，最大启动延迟超过 250 ms。SLG 完成三个缩放档各 5,000 次查询、三个共享观察快照、30,000 次抵达查询和 13,742 次行军命令。Bot 观察到 9,594 次抵达，报告结束时有 4,148 支部队仍在行军。正式核验器与原始 Tick 样本及轮次数据的独立计算一致，已用两种方式验证。 [历史 MMO 正式窗口](phase-9-durable-mmo-100k.md#windows-ext4-十分钟验收) · [历史 SLG 正式窗口](phase-9-event-ready-batch.md#主线同供给复测)

MMO 的同一个 etcd Leader 在第 1 至第 10 分钟，后端提交 P99 从 16–32 ms 桶升至 64–128 ms 桶。最慢的 `node-7` 在这两分钟内，工作索引采样均值从 7.270 ms 增至 25.633 ms，运动批次从 12.259 ms 增至 34.713 ms，投影发布从 2.504 ms 增至 4.654 ms。两个场景各运行一次，且窗口和存储负载不同。候选分支保留用于下一轮存储对照。 [整窗与分钟差分](phase-9-composed-mmo-slg.json)

## 同一 MMO 构建的 Btrfs NOCOW 对照

工具 `83b6832` 使用同一候选的 `worldd`、`bot` 和 etcd，维持相同三投票、WAL 同步、压缩参数、发压量及验收门槛。两个新卷使用 NOCOW。预检覆盖卷根和探针文件。etcd 停止后核验三个投票成员的实际数据库及全部仍存在的 WAL 文件，均带 `C` 标记。两个试验卷已回收。 [文件属性、原始摘要及工具参数](phase-9-composed-mmo-slg.json)

| 介质 | 完成轮次 | 输入次数及错误 | 观察次数及错误 | Tick 错误 | 最慢 Worker | 超时隙 | 最大起始延迟 |
|---|---:|---|---|---:|---:|---:|---:|
| 普通 Btrfs | 120/120 | 600,000 / 0 | 600,000 / 0 | 0 | 16.719725 Hz | 6 | 379.271944 ms |
| Btrfs NOCOW | 118/120 | 591,307 / 256 | 590,000 / 0 | 0 | 13.625068 Hz | 55 | 21,766.399977 ms |

NOCOW 组的建档和发现耗时 602.352279607 s，错误为零。第六分钟最慢 Worker 为 6.642158 Hz，Leader 后端提交 P99 落在 128–256 ms 桶。两个试验按序运行各一次，实际 Leader 分别为 `capacity-1` 和 `capacity-2`。本轮未通过，使用普通卷作为下一个单变量对照。所有轮次、请求和 Tick 速率已用两种方式验证。

## 同一 MMO 构建的后端提交间隔对照

独立工具 `8422b3d` 运行 `3075f41` 构建的 `worldd` 和 `bot`。两个窗口的 `worldd`、`bot` 与 etcd 二进制摘要逐项一致，均采用普通 Btrfs 卷、三个投票成员、同步 WAL、30 秒 MVCC 保留期、1,500 项压缩批和同一 600 秒固定供给。对照使用 etcd 3.7.1 默认的 100 ms 后端提交间隔。处理组的供给计划只增加 `--etcd-backend-batch-interval-ms 150`，三个投票成员的实际启动日志均记录 150 ms。 [两组配置、命令与原始文件摘要](phase-9-composed-mmo-slg.json)

| 后端提交间隔 | 完成轮次 | 输入次数及错误 | 观察次数及错误 | Tick 失败 | 最慢 Worker | 超时隙 | 最大启动延迟 |
|---|---:|---|---|---:|---:|---:|---:|
| 默认 100 ms | 120/120 | 600,000 / 0 | 600,000 / 0 | 0 | 16.719725 Hz | 6 | 379.271944 ms |
| 150 ms | 74/120 | 374,437 / 1,161 | 355,000 / 0 | 5 | 8.176813 Hz | 31 | 181,595.422854 ms |

150 ms 组完成 100,000 个实体建档及发现，耗时 644.216810601 s，错误为零。正式窗口启动 75 轮，其中 1 轮中断，另有 45 轮未启动。共享观察帧请求 74 次，其中 3 次失败。第 8–10 分钟 Leader 的后端提交 P99 均落在 256–512 ms 桶，对照组同期分别落在 32–64、32–64 和 64–128 ms 桶。轮次、操作计数、节拍和直方图差分已用两种方式验证。

两组在同一宿主上按序各运行一次，Leader 分别为 `capacity-1` 和 `capacity-2`。本次观测无法单独归因于间隔设置。150 ms 组未通过，发布配置保留默认间隔。两个临时卷已回收。

## 投影发布微基准

使用同一 Apple M4、Go 1.27.1、`GOMAXPROCS=1`，按 `d2bcfd8`、`3075f41`、`3075f41`、`d2bcfd8` 的顺序运行仓库原有的 `BenchmarkInstallScopedMotionProjection`。每个顺序段各取六个样本，单样本 25 次调用。每份构建的表值是十二个样本的中位数。此基准使用 12,500 个实体与 625 个运动实体的本地投影。

| 路径 | d2bcfd8 ms/op | 3075f41 ms/op | 变化 µs/op | 每次分配数 |
|---|---:|---:|---:|---:|
| 全量发布 | 6.005229 | 6.0750825 | +69.8535 | 4,422 |
| 稀疏发布 | 1.600088 | 1.623674 | +23.586 | 4,402 |

每次分配字节在两个路径均增加 24 B。中位数由统计函数和排序后的有理数分别计算，已用两种方式验证。使用 `go test -c -trimpath ./internal/meshnode` 各自构建测试二进制，再按上列顺序执行 `-test.run '^$' -test.bench '^BenchmarkInstallScopedMotionProjection$' -test.benchmem -test.benchtime=25x -test.count=6`。 [原始测试输出](phase-9-composed-mmo-publication.txt)

## 复现

使用候选提交的干净检出作为 `dwe_src`。指定 Linux arm64 etcd 3.7.1 路径 `dwe_etcd`、独立的空输出目标 `dwe_out` 和本报告随附的 JSON 路径 `dwe_evidence`。将 `dwe_profile` 设为 `mmo` 或 `slg`。驱动结束后复跑该场景的核验器，两个退出状态只要有一个非零就保留失败。

```sh
python3 -B - "$dwe_evidence" "$dwe_profile" "$dwe_src" "$dwe_etcd" "$dwe_out" <<'PYTHON'
import json
from pathlib import Path
import subprocess
import sys

evidence, profile, source, etcd, output = sys.argv[1:]
case = json.loads(Path(evidence).read_text())["cases"][profile]
paths = {"{source}": source, "{etcd}": etcd, "{output}": output}
args = [paths.get(arg, arg) for arg in case["driver_argv"]]
driver = Path(source) / "tools" / case["driver"]
driver_exit = subprocess.call([sys.executable, "-B", str(driver), *args])
verifier = Path(source) / "tools" / case["verifier"]
verify_args = [arg.replace("{output}", output) for arg in case["verifier_argv"]]
verify_exit = subprocess.call([sys.executable, "-B", str(verifier), *verify_args])
raise SystemExit(driver_exit or verify_exit)
PYTHON
```

MMO 驱动执行矩阵核验并记录 `matrix-verified.json`。SLG 驱动生成原始记录。用同一候选检出的 `verify_slg_capacity.py` 核验标准规模、部队并行度和与发压一致的 V5 选项。原始容量命令和门槛结果在报告 JSON 中保留。NOCOW 组使用 `research/scaling-persistent-nocow` 的独立工具检出执行 JSON 的 `mmo_nocow.driver_argv`，保持构建来源为 `3075f41`。

150 ms 组从独立工具提交 `8422b3d` 执行 `tools/capacity_scaling.py`。用 JSON 的 `mmo_backend_batch_150ms.driver_argv` 替换占位路径，`{source}` 指向干净的 `3075f41` 检出。使用记录的 `verifier_argv` 复核该输出目录。

## 同源码 Windows 原生 MMO 容量

相同提交 `3075f41` 的 Windows amd64 构建通过 100,000 实体 MMO 的 600 秒严格复跑。输入和观察各 600,000 次，应用和 Tick 错误为零，最慢 Worker 为 19.731572 Hz。该源码的 Linux arm64 构建已经通过 110,000 实体空间跟随 SLG 的正式窗口。两份验收分别保存对应平台、可执行文件和原始证据。 [Windows 原生复跑](phase-9-windows-native-mmo.md#同参数复跑通过) · [合并树回归](phase-9-composed-release-regression.txt)

## Windows 来宾连接

Windows 宿主的固定密钥 SSH 可用。专用 Ubuntu 虚机启动且报告心跳，原交换机的宿主接口存在，来宾地址列表和匹配网卡的邻居表仍为空。固定密钥的链路本地探测失败。使用已校验的临时 NoCloud 介质显式请求原网卡 DHCP 后，来宾 SSH 仍不可用。Hyper-V 已确认恢复原启动介质、CPU 和内存，Windows 双工况正式复测等待来宾连接恢复。 [NoCloud 本地动态网络配置](https://docs.cloud-init.io/en/latest/reference/datasources/nocloud.html) · [Netplan DHCP 标识配置](https://netplan.readthedocs.io/en/stable/netplan-yaml/#dhcp-identifier)

## 分页与 Tick 缓冲上线后的本机容量复验

Mac Docker 使用干净源码 `5524866` 的 Linux arm64 构建。两次均使用 Btrfs 私有 WAL 和后端卷，以原标准配置请求 100,000 个实体、5,000 个移动者与 5,000 个观察者。验收仍要求 600 秒、120 轮、最慢 Worker 至少 18 Hz、每轮起始延迟不超过 250 ms。两次二进制摘要一致，独立复核确认原发压参数逐项一致。

首轮在 334.884626542 秒确认了 41,805 个实体，一次建档请求在等待响应头时超时，未进入正式窗口。复跑完成全部建档，用时 642.214353795 秒。正式窗口完成 110/120 轮，输入 555,000 次、观察 550,000 次。共享观察帧错误一次，Tick 错误六次。最慢 Worker 为 11.584696 Hz，最大起始延迟为 44.717640520 秒，严格验收未通过。两个试验的私有存储卷均已回收。

复跑第六分钟 Leader 的后端提交 P99 进入 128–256 ms 桶。第六、七、九、十分钟的 WAL 同步 P99 位于 32–64 ms 桶。这些是同窗观测，单次数据无法分离运行环境与引擎改动各自的影响。建档、轮次、错误及节拍已用两种方式验证。 [原始摘要与分钟数据](phase-9-mac-mmo-paged-retest.json)
