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

MMO 驱动执行矩阵核验并记录 `matrix-verified.json`。SLG 驱动生成原始记录。用同一候选检出的 `verify_slg_capacity.py` 核验标准规模、部队并行度和与发压一致的 V5 选项。原始容量命令和门槛结果在报告 JSON 中保留。 NOCOW 组使用 `research/scaling-persistent-nocow` 的独立工具检出执行 JSON 的 `mmo_nocow.driver_argv`，保持构建来源为 `3075f41`。

## Windows 来宾连接

Windows 宿主的固定密钥 SSH 可用。专用 Ubuntu 虚机启动且报告心跳，原交换机的宿主接口存在，来宾地址列表和匹配网卡的邻居表仍为空。固定密钥的链路本地探测失败。使用已校验的临时 NoCloud 介质显式请求原网卡 DHCP 后，来宾 SSH 仍不可用。Hyper-V 已确认恢复原启动介质、CPU 和内存，Windows 双工况正式复测等待来宾连接恢复。 [NoCloud 本地动态网络配置](https://docs.cloud-init.io/en/latest/reference/datasources/nocloud.html) · [Netplan DHCP 标识配置](https://netplan.readthedocs.io/en/stable/netplan-yaml/#dhcp-identifier)
