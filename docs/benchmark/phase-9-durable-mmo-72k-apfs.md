# Phase 9 · 本机 72,000 实体持久 MMO 冷缓存对照

2026-12-02 在一台 macOS 26.5 arm64 主机上运行两个原生 Worker 进程和三个 etcd 3.7.1 投票进程。使用 Go 1.27.1、10 个逻辑 CPU、APFS 上各自的数据库与 WAL 目录、默认同步持久化和 30 秒 MVCC 保留。两组均使用固定独立权威、种子 42、`walk`、72,000 实体、1,000 个移动玩家和 1,000 个观察者。Worker 目标为 20 Hz，原验收要求每个 Worker 至少 18 Hz。Bot 在 120 秒内每 5 秒发出一轮，要求 24 轮完整执行、无应用错误及超时隙、最大开始延迟 250 ms。两组均启用按供应者读取整图和工作标记证明，标量冷行开关保持关闭。[机器可读证据与原始文件摘要](phase-9-durable-mmo-72k-apfs.json)

## 同负载结果

| 指标 | 16,384 行 · `5d44bda` | 65,536 行 · `22e5545` |
| --- | ---: | ---: |
| 建档实体 / 错误 | 72,000 / 0 | 72,000 / 0 |
| 建档耗时 (s) | 1,139.700743 | 1,016.236184 |
| 完成 / 计划轮次 | 6 / 24 | 24 / 24 |
| 漏发 / 中断 / 超时隙 | 17 / 1 / 7 | 0 / 0 / 0 |
| 输入尝试 / 错误 | 7,000 / 889 | 24,000 / 0 |
| 观察尝试 / 错误 | 6,000 / 0 | 24,000 / 0 |
| 经供应者名册确认的整图快照 | 6 | 24 |
| 最大开始延迟 (ms) | 75,461.395000 | 3.088875 |
| Worker 成功 Tick (Hz) | 0.960914 / 0.960918 | 19.472440 / 19.556010 |
| Worker Tick 失败 / 采集错误 | 0 / 0 | 0 / 0 |
| 判定 | 未通过 | 通过 |

两组调度、供给和存储参数相同。候选构建 `22e5545` 将显式设置的行数同时用于冷缓存、完整标记保留和 Worker 专属临时缓冲的上限，按行数保留有界的编码字节预算。对照的冷缓存均为 16,384 行，每 Tick 两个 Worker 分别读取约 36,061.93 与 35,937.66 个标记，全部来自完整前缀扫描。候选的整窗完整标记回读为零，按原名册围栏通过 2,330/2,331 和 2,340/2,341 次证明。各自出现的一次 Watch 失败均由增量范围读取完成证明。每 Tick 权威记录值由 19,684.57 / 19,559.80 降到 0.214 / 0.197，取样均值从 1,014.28 / 1,016.00 ms 降到 19.34 / 19.11 ms。候选的同 Cell 运动批均值为 19.36 / 19.30 ms，发布均值为 4.63 / 4.66 ms。

结果使用两种方式验证。仓库验收器从窗口内首末读数计算成功 Tick、校验 Bot 回合。独立脚本逐相邻样本求和并用整数比复算频率，再用操作次数、错误和已确认整图数交叉核对回合。候选正式窗口分别覆盖 119,707,645,521 ns 和 119,707,444,354 ns。全部原始文件摘要在 JSON 中保留。两组的系统进程采样都因本机不允许调用 `ps` 缺少 60 次记录，etcd 采样和 Worker 节拍采样均有记录。磁盘守护线为 3.25 GiB，候选最低自由字节为 3,971,342,336，守护未触发。两组结束后各自的临时数据库和 WAL 目录由夹具清理。

适用范围是这一台宿主上的两个 Worker 和 120 秒固定供给。百万实体、这个规模的十分钟持续负载，以及独立物理故障域上的容量与故障恢复仍待验收。候选构建的单 Worker 配置上限为 65,536 行，百万实体均衡分到八个 Worker 时平均每 Worker 为 125,000 行。

## 复现容量对照

在包含本报告的仓库运行下面的命令。控制组和候选组各用一份独立目录。控制组 `REV` 和 `ROWS` 使用下列值。候选组改为 `22e5545a040a0305d10897d063d27818fe8913e9` 和 `65536`。JSON 保存原命令的全部参数，只有输出路径、WAL 路径和行数需要代入。需预装 Go、Python 3 和原生 etcd 3.7.1。在同一 APFS 文件系统下保留至少 3.25 GiB 安全余量。本次候选从开始到最低自由空间的差为 2,328,657,920 字节，实际复测还应给这个消耗留出空间。

```sh
AUDIT="$PWD/docs/benchmark/phase-9-durable-mmo-72k-apfs.json"
REV=5d44bda434ef08167e7bdedc3bec232d1b8ca182
ROWS=16384
LAB=$(mktemp -d)
git clone -q --shared . "$LAB/source"
git -C "$LAB/source" switch -q --detach "$REV"

python3 -B - "$AUDIT" "$LAB" "$ROWS" <<'PY'
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

plan, lab, rows = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]
for child in ('tmp', 'wal'):
    (lab / child).mkdir(mode=0o700)
values = {'{output}': str(lab/'capacity'), '{wal_root}': str(lab/'wal'), '{work_cache_rows}': rows}
evidence = json.loads(plan.read_bytes())
args = [values.get(arg, arg) for arg in evidence['native_capacity_argv_template']]
floor = evidence['storage']['disk_stop_floor_bytes']

def available_bytes():
    disk = os.statvfs(lab)
    return disk.f_frsize * disk.f_bavail

if available_bytes() <= floor:
    raise SystemExit('insufficient disk headroom')
env = {**os.environ, 'TMPDIR': str(lab/'tmp')}
with (lab/'disk.jsonl').open('w', buffering=1) as disk_log:
    child = subprocess.Popen([sys.executable, '-B', 'tools/capacity.py', *args],
                             cwd=lab/'source', env=env, start_new_session=True)
    while child.poll() is None:
        free = available_bytes()
        print(json.dumps({'unix_ns': time.time_ns(), 'available_bytes': free}), file=disk_log)
        if free <= floor:
            os.killpg(child.pid, signal.SIGTERM)
            try:
                child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(child.pid, signal.SIGKILL)
                child.wait()
            raise SystemExit('disk safety stop')
        time.sleep(1)
    raise SystemExit(child.wait())
PY

python3 -B "$LAB/source/tools/worker_cadence.py" "$LAB/capacity/mmo-2" --segment-seconds 120
```

## 逐 Worker 分页协议回归

在 `5d44bda` 的原生三票 etcd 与两个 Worker HTTP 端点上，旧公开 `/v2/query/page` 对合成负载返回 `503 observation_limit`。新路径完整汇集 800 个公开实体，覆盖同坐标实体、高于 JavaScript 安全整数的 ID、不同 Epoch 的重复副本及游标释放。两个供应者实际发送 35,021,916 与 35,021,755 字节，合计 70,043,671 字节。各游标继续遵循 67,108,864 字节和 20 页上限。以两种方式核对总字节，并由测试独立核对公开聚合拒绝与分供给成功。真实 Bot 的 64 实体冒烟运行完整执行两轮、8 次输入和 8 次观察，使用两次经复核的整图快照，零错误。

测试仅注入公开副本，以压缩验证传输上限所需的实体数；容量 A/B 由真实 Bot 建档。协议保持公开分页格式和预算。启用的可信 Profile 使用配置内的供应者端点，前后校验同一存储集群、拓扑和成员修订，按 Epoch、公开版本和原 Cell 顺序去重。[协议](../protocols/aoi-subscription.md#固定权威整图快照)

从控制组的干净工作树运行以下端到端测试。每个投票进程使用本次独立目录及回环端口，测试退出后关闭进程。

```sh
GOMAXPROCS=2 PYTHONPATH=tools python3 -B - <<'PY'
from contextlib import ExitStack
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

import capacity

with tempfile.TemporaryDirectory() as temporary, ExitStack() as voters:
    root = Path(temporary)
    ports = capacity.addresses(6)
    endpoints = capacity.start_etcd(voters, shutil.which('etcd'), root, root, ports[:3], ports[3:])
    subprocess.run(['go', 'test', '-p', '1', '-count=1', '-run',
                    '^TestNativeSupplierSnapshotExceedsAggregateBudget$', '-v', './internal/meshnode'],
                   env={**os.environ, 'DWE_TEST_ETCD': ','.join(endpoints)}, check=True)
PY
```
