# 本机 MMO 存储角色并行度试验

Apple M4、macOS arm64、Go 1.27.1、原生 etcd 3.7.1，源码 `cecb5d1`。八个 Worker、三个同机投票成员，5,000 实体、256 个运动实体和 256 个观察者。按顺序各执行一次 60 秒窗口，种子、输入规划、融合读取、热行证明、移交及运动批配置相同。两个窗口共用相同的采样开关和间隔。只将 etcd 的进程并行度从 4 调到 2，Worker 和 Bot 均保持为 4。

两个窗口各完成 12 轮、3,072 次输入及 6,168 次应用操作。应用与 Tick 错误均为零。每个投票成员在正式窗口内有 30 次采样，两个集群各自在窗口内保持同一 Leader。两个程序分开核算输入、节拍、CPU、直方图增量和耗时。数据已用两种方式验证。

| etcd 并行度 | 最慢 Worker Hz | 输入 P99 ms | etcd 平均 CPU 核当量 | Worker 平均 CPU 核当量 | Bot 平均 CPU 核当量 |
|---:|---:|---:|---:|---:|---:|
| 4 | 9.053 | 345.023 | 0.776 | 0.478 | 0.028 |
| 2 | 8.595 | 328.406 | 0.641 | 0.456 | 0.028 |

CPU 核当量以各角色累计 CPU 时间增量除以进程样本的墙钟间距，表示同角色进程的合计平均 CPU 时间。

| etcd 并行度 | 三成员 WAL fsync 均值范围 ms | WAL P99 桶上界 ms | 三成员后端提交均值范围 ms | 后端提交 P99 桶上界范围 ms |
|---:|---:|---:|---:|---:|
| 4 | 9.187–10.621 | 32 | 26.617–27.763 | 64–128 |
| 2 | 8.748–10.022 | 32 | 23.921–24.739 | 64 |

为每个投票成员用首末计数差计算直方图，P99 报告覆盖该分位数的最小桶上界。降低 etcd 并行度的样本消耗较少的平均 CPU，输入尾延迟缩短，最慢 Worker 节拍下降。单对本机窗口用于定位后续测量范围。各投票成员共享磁盘和主机资源，当前无独立磁盘或故障域的对照证据。

复用[八 Worker 配置](phase-9-handoff-projection-results.md#八-worker-等量发压)，两组增加 `--revision-hinted-work-tick-read --worker-gomaxprocs 4 --bot-gomaxprocs 4 --etcd-sample-ms 2000 --process-sample-ms 2000`，分别设置 `--etcd-gomaxprocs 4` 与 `--etcd-gomaxprocs 2`。

[原始窗口及采样](phase-9-etcd-role-pilot-windows.json) · [独立核算](phase-9-etcd-role-pilot-verify.txt)
