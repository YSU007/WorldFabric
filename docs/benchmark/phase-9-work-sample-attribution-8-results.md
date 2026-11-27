# 八 Worker 的持久工作取样分段

2026-11-28，Apple M4、macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1。观测提交 `f52ba04487a3fe13b2886d88736652bde2aca3f4` 基于发布代码，增加工作索引阶段指标。八个独立 Worker 和三个原生 etcd 投票成员位于同一主机。运动批上限为 94。跨多条 Cell 边界的 5,000 实体样本有 256 个运动实体及 256 个观察者。60 秒内完成 12 轮、3,072 次输入和 6,168 次应用操作，应用错误为零。

| Worker | 取样 ms | 等运动锁 ms | 索引范围适配器 ms | 精确读适配器 ms | 本地解码归并 ms |
|---|---:|---:|---:|---:|---:|
| node-0 | 60.580 | 1.842 | 29.337 | 4.345 | 0.823 |
| node-1 | 83.673 | 28.558 | 25.687 | 28.028 | 1.355 |
| node-2 | 81.346 | 27.634 | 25.585 | 26.827 | 1.312 |
| node-3 | 83.146 | 28.860 | 25.677 | 27.296 | 1.270 |
| node-4 | 82.481 | 27.899 | 27.279 | 25.972 | 1.292 |
| node-5 | 84.669 | 28.277 | 28.392 | 26.598 | 1.367 |
| node-6 | 86.541 | 28.738 | 27.250 | 29.109 | 1.339 |
| node-7 | 87.377 | 28.560 | 27.520 | 29.753 | 1.401 |

表中时间为各 Worker 在正式窗口首尾完整样本的阶段平均。适配器测量包含请求、等待与响应处理。精确读累加本轮串行的精确查询。本地阶段测范围读取完成后的索引函数耗时，再扣除精确读取适配器时间，包含本地处理与调度。另有独立的拓扑与成员验证，阶段均值按各自采样次数计算。热节点的两类存储读取和等锁均占用较多时间。样本最慢 Worker 为 6.911 Hz，未达到每个 Worker 18 Hz 的门槛。该样本使用诊断代码提供阶段证据，发布二进制的独立测量见[八 Worker 基线](phase-9-motion-size-scale8-results.md)。

发压、节拍、投票成员和阶段耗时已用两种方式验证。实现保存在 `research/work-sample-attribution-94`。 [正式窗口](phase-9-work-sample-attribution-8-window.json) · [发压证据](phase-9-work-sample-attribution-8-schedules.json) · [原生投票成员](phase-9-work-sample-attribution-8-members.json) · [定向竞态](phase-9-work-sample-attribution-8-race.txt)

切换至观测提交后，可用[八 Worker 基线的命令](phase-9-motion-size-scale8-results.md#复现)复现。时序采样记录 `work_tick_sample`，其中含 `marker_range`、`canonical_read`、`decode_merge` 的累计观测。
