# SLG 副本索引实载验收

2026-12-02 在单台 Apple M4 的 OrbStack Linux arm64 容器中运行。索引开关对照使用 `f10b81e8c12585fa6e6feff42de8ae0a4580b123` 的同一 Worker 和 Bot 构建。各组使用相同的 Linux etcd 3.7.1 二进制，各自启动八个 Worker、三个同步投票成员和两个普通 Btrfs 测试卷。固定使用 4096 × 4096 地图、16 单位 Chunk、种子 42、20 Hz 配置 Tick、180 秒负载窗口和 60 秒时隙。验收要求每轮完成、零应用与 Tick 错误、Worker 成功 Tick 至少 18 Hz，轮次启动延迟不超过 250 ms。

## 聚焦摄像机对照

两组使用 11,000 实体，其中 1,000 支部队，另有 5,000 个摄像机。摄像机按轮在启动布局的跨区点附近取样，并启用 Chunk 位图策略。相同的种子、三档缩放、固定供给和存储设置在两个独立集群中按序运行。处理组启用 `replica_spatial_index`。

| 指标 | 扫描组 | 索引组 |
|---|---:|---:|
| 正式轮次 | 3/3 | 3/3 |
| 应用错误、Tick 错误、超时隙 | 均为 0 | 均为 0 |
| 最慢 Worker 成功节拍 | 19.972499 Hz | 19.990182 Hz |
| 远端重置经扫描／索引 | 21 / 0 | 0 / 21 |
| 本地选择经扫描／索引 | 3 / 0 | 0 / 3 |
| 摄像机快照 P50 | 36.146146 ms | 26.897969 ms |
| 摄像机快照最大耗时 | 36.815494 ms | 41.145369 ms |
| 行军命令／抵达查询 | 1,421 / 3,000 | 1,427 / 3,000 |
| 摄像机查询／共享快照 | 15,000 / 3 | 15,000 / 3 |

两组均通过。快照中位耗时下降 25.6%，最大耗时上升 11.8%。每组的快照延迟来自三次调用。行军供给采用相同的种子及执行策略，Bot 根据各轮实际抵达观察决定下轮可发起的命令数。正式核验器、独立原始样本脚本及前后 Prometheus 快照的选择计数一致。两种方式核验了计数、节拍及延迟变化。

## 标准全图对照

两组分别使用 110,000 实体、10,000 支部队和 5,000 个分散摄像机。两次测试完成 3/3 轮，均无应用、Tick 错误及超时隙。最慢 Worker 分别为开启索引时的 15.799054 Hz 与关闭索引时的 15.142205 Hz，两组均低于 18 Hz 门槛。

两组都记录了 21 次远端扫描重置及 6 次本地扫描，索引命中为零。两组全窗 Leader WAL P99 均落在 8–16 ms 桶，后端提交 P99 分别落在开启索引时的 64–128 ms 桶和关闭索引时的 128–256 ms 桶。最慢时段涉及实体任务与存储延迟，当前顺序对照不足以分离其成因。 [历史标准通过记录](phase-9-local-slg-candidates.md#持久-mesh-标准容量复验)

两组实际各有 3 次普通查询遇到响应超限后转向分页。两个 Prometheus 请求计数口径一致。分页优先复验复用 MMO 已有的快照接口，在 SLG 全图读取时直接请求分页。早期节点缺少分页接口时查询原端点。

## 分页优先复验

`6277a5a` 沿用同一标准工况、存储形态和索引配置。普通全图请求由 3 次降至 0 次，成功分页请求仍为 12 次，本地扫描由 6 次降至 3 次，远端扫描重置仍为 21 次。摄像机快照 P50 从同配置索引组的 2,441.899209 ms 降至 1,658.054311 ms，两次各有 3 个快照样本。

复验完成 3/3 轮，零应用与 Tick 错误及超时隙。最慢 Worker 为 15.807907 Hz，仍低于 18 Hz 门槛。窗口开始约 18.476 秒后失去 Leader，约 19.824 秒后重新选主。各投票成员的累计选主次数和原始 Raft 日志独立证实了该次事件。该轮也未通过存储稳定性核验。请求、节拍及时间计算已用两种方式核验。

[构建、逐组命令、失败条件、样本摘要及原始文件 SHA-256](phase-9-replica-index-capacity.json)

## 复现

使用 `f10b81e` 的干净检出作为 `dwe_src`，使用 `6277a5a` 的干净检出作为 `dwe_paged_src`。提供 Linux arm64 etcd 可执行文件 `dwe_etcd`、独立空输出根目录 `dwe_out` 和本报告随附的 JSON 文件 `dwe_evidence`。以下命令逐组启动独立测试卷，保留各组验收结果。

```sh
python3 -B - "$dwe_src" "$dwe_paged_src" "$dwe_etcd" "$dwe_out" "$dwe_evidence" <<'PY'
from pathlib import Path
import json
import subprocess
import sys

original, paged, etcd, out, evidence = sys.argv[1:]
matrix = json.loads(Path(evidence).read_text())
sources = {
    matrix["source_builds"]["index_comparison"]["commit"]: original,
    matrix["source_builds"]["paged_retest"]["commit"]: paged,
}
out = Path(out).resolve()
out.mkdir(parents=True)
failed = False
for name, case in matrix["cases"].items():
    source = Path(sources[case["source_commit"]]).resolve()
    values = {"{source}": str(source), "{etcd}": str(Path(etcd).resolve()),
              "{output}": str(out / name)}
    for program, key in (("wal_media_experiment.py", "driver_argv"),
                         ("verify_slg_capacity.py", "verifier_argv")):
        args = []
        for word in case[key]:
            for token, value in values.items():
                word = word.replace(token, value)
            args.append(word)
        tool = Path(values["{source}"]) / "tools" / program
        code = subprocess.call([sys.executable, "-B", str(tool), *args])
        print(name, program, code, flush=True)
        failed = failed or code != 0
raise SystemExit(int(failed))
PY
```
