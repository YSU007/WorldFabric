# 十分钟发压中的 etcd 历史保留

2026-11-28，Apple M4、macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1。默认存储夹具在 `108cdd3` 运行，周期保留夹具使用 Go 源码相同的 `6eeeea8`。两组均使用八 Worker、三个本机投票成员、1,000 实体、128 运动实体、128 观察者、热行复用、目标侧移交和 94 行运动批。

第二组以 `--etcd-retention-seconds 60` 启用周期历史保留模式。两组分别完成 600 秒、120 轮、15,360 次输入和 30,960 次应用操作。两组应用错误和窗口内 Worker Tick 失败均为零。两个窗口各有 20 次成员探测，各自持续看到同一组三个投票成员、Leader 和任期。配置及测量口径见原始窗口。 [默认配置窗口](phase-9-loopback-soak-results.md) · [周期保留原始窗口](phase-9-retention-soak-window.json) · [成员探测](phase-9-retention-soak-quorum.json) · [发压](phase-9-retention-soak-schedule.json)

| 指标 | 默认历史配置 | 60 秒周期保留 |
|---|---:|---:|
| 首次探测最大后端文件 B | 37,502,976 | 38,289,408 |
| 最后探测最大后端文件 B | 1,424,146,432 | 320,552,960 |
| 最后探测最大实际占用 B | 1,424,146,432 | 189,300,736 |
| 配额 B/成员 | 2,147,483,648 | 2,147,483,648 |
| 最慢 Worker Hz | 10.954 | 10.638 |
| 输入 P99 ms | 358.102 | 517.665 |
| 确认运动步数 | 881,298 | 841,171 |

三个存储成员均记录九次有记录回收的共同压缩修订。当前读取成功，历史修订 2 被各成员明确拒绝。两种存储配置仅各测一次，输入尾延迟变化还需复测和独立物理环境验收。两个窗口均低于每 Worker 18 Hz 的工程目标。该回环样本同时受主机资源和工作集影响。 [压缩日志](phase-9-retention-soak-compaction.json) · [历史读取](phase-9-retention-soak-reads.txt) · [分钟序列](phase-9-retention-soak-minutes.tsv)

节拍、操作数、压缩位点、探测和文件字节已用两种方式验证。启用周期压缩的本机容量命令采用[默认十分钟命令](phase-9-loopback-soak-results.md)并增加 `--etcd-retention-seconds 60`。线上保留窗口要结合固定修订读取时长、独立备份和实际回执保留，后端文件和实际占用分开监控。 [etcd 维护说明](https://etcd.io/docs/v3.7/op-guide/maintenance/)
