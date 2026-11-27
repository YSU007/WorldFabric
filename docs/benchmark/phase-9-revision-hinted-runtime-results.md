# 热行修订复用的 Worker 对照

2026-11-28，Apple M4、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1。同一二进制 `073db4b`，用运行时配置切换是否复用已确认运动行。八 Worker、三个本机投票成员，5,000 实体、256 运动实体和 256 观察者，多边界 MMO，目标侧运动移交，融合取样及 94 行运动批。按基线、候选、候选、基线执行，种子 42。

四组均完成 60 秒窗口中的 12 轮、3,072 次输入及 6,168 次应用操作。最大开始滞后不超过 2.102 ms，应用错误和窗口内 Worker Tick 失败均为零。热节点融合读取取自节点 1–7 正式窗口，按读取次数加权。

| 次序 | 版本 | 最慢 Worker Hz | 输入 P99 ms | 确认运动步数 | 热节点融合读取 ms/轮 |
|---|---|---:|---:|---:|---:|
| 正序 | 基线 | 8.302 | 340.711 | 133,520 | 28.783 |
| 正序 | 候选 | 9.717 | 319.344 | 153,019 | 28.299 |
| 反序 | 候选 | 9.801 | 349.181 | 153,887 | 27.639 |
| 反序 | 基线 | 8.794 | 348.242 | 136,979 | 28.512 |

两个候选窗分别验证并复用 146,060 / 152,844 和 147,172 / 153,677 个候选行。运行窗未触发事务回退。定向竞态覆盖成员换代、跨 Cell 迁移、缺键回退、提交结果不确定和样本修订校验。两个 Worker 的烟测完成 160 次输入、应用错误为零，复用了 5,444 / 5,734 个候选行。

两对样本的最低成功节拍及确认运动步数均增加，输入 P99 变化方向不同。将候选作为显式配置提供。当前八 Worker 场景仍低于每 Worker 18 Hz，物理部署和更高负载待验。使用同量输入的时序对照，Worker 实际运动步骤和迁移序列由当次调度产生。

所有窗口计数、持续期、最慢节拍及输入 P99 已用两种方式验证。 [窗口原始记录](phase-9-revision-hinted-runtime-windows.json) · [成员快照](phase-9-revision-hinted-runtime-members.json) · [发压记录](phase-9-revision-hinted-runtime-schedules.json) · [证明计数](phase-9-revision-hinted-runtime-counters.tsv) · [烟测](phase-9-revision-hinted-runtime-smoke.json)

复用[上一轮八 Worker 运行命令](phase-9-handoff-projection-results.md#八-worker-等量发压)，候选增加 `--revision-hinted-work-tick-read`。

## 回归

`make verify`、演示、Go 1.23 短测、Linux amd64/arm64 构建、移交模糊测试和 Python 工具测试通过。 [执行日志](phase-9-revision-hinted-runtime-verify.txt)
