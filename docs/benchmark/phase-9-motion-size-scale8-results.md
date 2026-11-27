# 94 行运动容量的八 Worker 回环结果

2026-11-28，Apple M4、macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1。发布提交 `7700d5840d4d8e74c8489f6f2fffd0119a894571`。本轮在同一主机上启动八个独立 Worker 和三个原生 etcd 投票成员。创建 5,000 个实体。运动实体和观察者各 256 个，使用跨多条 Cell 边界的负载。持续 60 秒，每 5 秒发出一轮。Worker 配置 20 Hz，单 Worker 验收为 18 Hz。

沿用四 Worker 对照的输入数、实体数、观察者数、随机种子、持久合批设置及同 Cell 上限 94。四 Worker 对照使用 `2b396961cb5d5c7c112ad633742f65e1250f28d5`。两个提交之间的应用、协议、Profile、容量工具及 Go 模块与当前样本一致。四 Worker 的两个 94 行样本中，最慢 Worker 分别为 11.867 和 11.670 Hz。 [四 Worker 配对](phase-9-motion-batch-size-results.md)

## 正式窗口

| Worker | 成功 Tick Hz | 已确认实体运动步数 |
|---|---:|---:|
| node-0 | 14.854 | 94 |
| node-1 | 8.056 | 17,554 |
| node-2 | 8.124 | 17,780 |
| node-3 | 8.241 | 18,016 |
| node-4 | 7.973 | 17,437 |
| node-5 | 8.107 | 17,206 |
| node-6 | 8.191 | 17,337 |
| node-7 | 8.846 | 18,575 |

正式窗口完成 12 轮、3,072 次输入和 6,168 次应用操作，应用错误为零。输入 P95 为 289.681 ms，P99 为 344.440 ms。窗口确认 3,468 批和 123,999 个实体运动步，未记录拆批及未知提交。最慢 Worker 为 7.973 Hz，所有 Worker 均低于工程门槛。node-1 至 node-7 的取样阶段均值为 74.545 至 78.477 ms。样本表明同机增加 Worker 时，本次负载的取样阶段开销上升。无法从该结果单独确定物理多机扩展效率。

发压、运行配置、成员身份、采样、毫秒换算及计数已用两种方式验证。 [窗口及诊断](phase-9-motion-size-scale8-window.json) · [固定轮次](phase-9-motion-size-scale8-schedules.json) · [原生投票成员](phase-9-motion-size-scale8-members.json)

## 复现

切换到报告记录的发布提交，使用[批容量报告中的命令](phase-9-motion-batch-size-results.md#复现)，将 Worker 数设为 8，添加 `--durable-motion-batch-size 94`，并为本样本指定独立输出目录。
