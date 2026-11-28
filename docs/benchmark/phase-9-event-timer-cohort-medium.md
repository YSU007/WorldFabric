# 按目标成组的到期移交

研究开关 `durable_event_timer_cohorts` 依赖 V5 到期索引和到期移交快速准备。源按每个实体当前最早到期的跨区计时器和目标 Cell 成组，最多八项。准备事务复查当前成员、拓扑、每条规范行、原计时器和回执键。释放锁槽后向目标发送 Ready。Ready、Committing、Committed 分别由共同的围栏及逐行检查提交。目标只读激活确认每条原回执和当前目标围栏，再发布快照。 [Worker 执行](../../internal/meshnode/event_timer_cohort_execution.go) · [权威事务](../../internal/authority/migration_timer_cohort.go)

明确的准备拒绝允许走现有逐实体路径。未知结果在本轮按原迁移 ID、原定时器回执和规范状态对账。后续轮次可继续提名，规范行修订和回执缺席比较防止重复结算。混合版本可用逐实体 Ready 和恢复，不要求新协议在旧进程上存在。

同一提交 revision 可包含多条回执。启用任何合批写入前，下游先切到 `ReplayJournalFrom` 或 `worldctl -cursor-mode` 并持久化三元组游标。原整数游标在共享 revision 之前结束。 [日志契约](../adr/0007-durable-checkpoint-and-journal.md)

## 11,000 实体同构建

精确构建 `6ecbc53de44aeb1e0ac4f60c6fabed115319c827`。Apple M4 上的 OrbStack Linux arm64，八个 Worker、三个 etcd 投票成员、普通 Btrfs 卷。两组均启用 V5、只读标量激活、Watch 和锚点计划。正式窗口为 180 秒。

| 指标 | 关闭 | 启用 |
|---|---:|---:|
| 完成轮次 | 3/3 | 3/3 |
| 行军提交 / 错误 | 1,427 / 0 | 1,427 / 0 |
| Bot 抵达 / 在途 | 956 / 471 | 956 / 471 |
| 最慢 Worker 成功 Tick | 19.978546 Hz | 19.991257 Hz |
| 总移交尝试 / 错误 | 1,049 / 0 | 1,049 / 0 |
| 移交平均耗时 | 29.895416 ms | 30.535685 ms |
| 合批尝试 / 参与实体 / 对账回退 | 0 / 0 / 0 | 7 / 14 / 0 |
| 同窗目标 Ready / Activate 成功 | 0 / 0 | 7 / 7 |

两组通过全部中档门槛。启用组仅有 14 个实体参与合批，整体移交均值未下降。同一原始计数按首尾及逐采样差值两种方式验证。原生 Worker 测试验证四个实体共享提交 revision，源在 Commit 应答被截留时退出，重启后仍可按原顺序读取四条独立回执。标准档已验证。 [标准档](phase-9-linux-slg-standard-cohort.md) [摘要](phase-9-event-timer-cohort-medium.json) · [原始核验](phase-9-event-timer-cohort-verify.txt)
