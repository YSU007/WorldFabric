# SLG 中档分页投影对照

同一构建 `f72a160b701642b7ebcda20d804d7591b418f0d7` 在本机 OrbStack Linux arm64 上串行运行。两组使用八个 Worker、三个 etcd 3.7.1 投票节点和普通 Btrfs 卷。每组建档 11,000 实体并执行三轮计划负载。两组均使用 V5 期限索引、Watch、锚点计划、快速到期移交和只读激活。 [配对结果](phase-9-slg-paged-projection-medium.json)

| 指标 | 平面投影 | 分页投影 |
|---|---:|---:|
| 完成轮次 | 3/3 | 3/3 |
| Worker Tick 失败 | 0 | 0 |
| 最慢 Worker 成功 Tick | 19.996023340 Hz | 19.838305490 Hz |
| Worker 发布平均耗时的中位数 | 0.106762894 ms | 0.047177721 ms |
| 行军请求 / Bot 错误 | 1,427 / 0 | 1,428 / 0 |
| 观测抵达 / 窗口结束在途 | 956 / 471 | 958 / 470 |

发布耗时下降 55.810751%，最慢成功节拍下降 0.788746%。两组达到了本机 18 Hz 门槛。分页组实际观察到 3,600 次稀疏发布和 3,629 条修改。节拍、发布耗时和计数已用两种方式验证。一次串行运行中实际发压和结束状态略有差异，容量结论限定在本机中档。候选保留在 `research/paged-event-projection`。 [独立核验](phase-9-slg-paged-projection-medium-independent.json) · [校验记录](phase-9-slg-paged-projection-medium-verify.txt)

复用 [期限索引场景](phase-9-linux-slg-standard-deadline.md) 的发压与校验命令，从该研究提交构建。两组均用 `--slg-size intermediate`。分页组的两个命令均添加 `--event-deadline-paged-projection`。每个正式窗口按 Worker 进程内单调时钟采样，成功 Tick 使用尝试计数减失败计数。发布耗时使用计数器和总耗时差分，再取各 Worker 均值的中位数。
