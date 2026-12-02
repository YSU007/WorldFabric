# SLG 到期路由与标准容量验收

2026-12-02 在单台 Apple M4 的 OrbStack Linux arm64 环境按顺序运行两组独立容器。各组用八个 Worker、三个同步 etcd 3.7.1 投票成员、普通 Btrfs WAL 与后端卷。负载采用 4096 × 4096 地图、16 单位 Chunk、种子 42、110,000 个实体、10,000 支部队、5,000 个摄像机和空间跟随权威。固定正式窗口为 180 秒，三轮各占 60 秒。Worker 配置 20 Hz，成功节拍门槛为每 Worker 18 Hz。

| 指标 | 拓扑提示 `695bcc4` | 修复版拓扑提示与 Leader 读写优先 `49859ce` |
|---|---:|---:|
| 严格验收 | 未通过 | 通过 |
| 完成轮次 | 3/3 | 3/3 |
| 应用错误、Tick 错误、超时隙 | 均为 0 | 均为 0 |
| 最慢 Worker 成功节拍 | 15.902795 Hz | 18.615615 Hz |
| 轮次最大启动延迟 | 81.784834 ms | 20.651845 ms |
| 通过提示省下的拓扑读取 | 10,167 | 10,102 |
| 目标完成确认／未决 | 10,167 / 0 | 10,102 / 0 |
| 抵达查询／摄像机查询 | 30,000 / 15,000 | 30,000 / 15,000 |
| Leader WAL 同步 P99 桶 | 8–16 ms | 8–16 ms |
| Leader 后端提交 P99 桶 | 64–128 ms | 32–64 ms |

双组的三个投票成员在各自正式窗内均保持稳定。启用 Leader 偏好的组中，八个 Worker 都在窗内报告读写提示活跃，合计 34,579 次写入由提示指定的端点首次确认。该度量报告首选写入确认及读取提示活跃状态。两组负载使用相同发压规则，根据已观察的抵达结果续排行军，实际行军请求为 13,497 和 13,159 次。

Worker 以各自完整窗内的成功计数和两次抓取的单调时钟中点差计节拍。Python 验收使用计数首尾差，Ruby 独立累计相邻样本并对照抓取窗外侧的 Prometheus 计数。Raft 日志和投票成员采样独立核对了选举状态。轮次与计数已用两种方式验证。

正式通过组包含拓扑提示修复和 Leader 读写偏好，且两组各运行一次，Leader 分别为 `capacity-1` 和 `capacity-2`。本次对照记录配置组合的验收结果。读偏好、写偏好和宿主 I/O 各自的容量贡献仍待隔离测量。 [构建摘要、完整命令与原始证据 SHA-256](phase-9-slg-timer-route-capacity.json)

## 权威边界与回归

启用 `durable_event_timer_topology_hint` 时，V5 源 Worker 从最近发布的拓扑选择候选目标 Cell。Prepare 在权威存储中校验当前拓扑修订、源和目标成员实例、实体修订、Epoch、Fence、迁移标记和业务回执。CAS 是冻结的提交点。收到不确定的 Prepare 结果时按原 MigrationID 核实。源拓扑过期且同一读取证明 Prepare 尚未写入时，重新取得拓扑。旧目标在进入 Prepare 前已注销的场景只刷新一次，重新路由需观察到拓扑修订变化。

内存与真实 etcd 的定向竞态测试覆盖边界变更、拓扑冻结、旧来源代次、注销目标、丢提交回包和未决回读。边界变化后，目标原 Cell 已不再包含目的地的用例保持原 Epoch 并结算一次。布局仍未变化的用例保留原定时器。独立 Worker 进程测试覆盖分页发布、目标完成和源进程宕机后的回执恢复。全库短竞态、静态检查和工具测试通过。 [权威移交契约](../protocols/authority-handoff.md)

## 复现

检出通过的引擎提交 `49859ce0bd478741355c9e2afa7bd8690cb935a5`。设置 `dwe_etcd` 为已固定版本的 Linux arm64 etcd 可执行文件，`dwe_out` 为新输出目录，`dwe_evidence` 为本页随附的 JSON 文件。两个命令使用同一份证据中的参数。

```sh
python3 -B - "$dwe_etcd" "$dwe_out" "$dwe_evidence" <<'PY'
from pathlib import Path
import json
import subprocess
import sys

etcd, output, evidence = (str(Path(arg).resolve()) for arg in sys.argv[1:])
case = json.loads(Path(evidence).read_text())["cases"]["fixed-leader"]
values = {"{source}": str(Path.cwd()), "{etcd}": etcd,
          "{output}": output, "{output}-verified.json": output + "-verified.json"}
for stage, program in (("driver", "wal_media_experiment.py"), ("verifier", "verify_slg_capacity.py")):
    args = [values.get(arg, arg) for arg in case["commands"][stage]]
    subprocess.run([sys.executable, "-B", f"tools/{program}", *args], check=True)
PY
```
