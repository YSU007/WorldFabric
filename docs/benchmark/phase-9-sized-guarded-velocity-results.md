# 94 行运动容量下的守卫输入合批

2026-11-28，Apple M4、macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1。隔离提交 `fdc32e47f892df75a6cea1762a43453a9cd54b37` 基于通过全量回归的批容量代码。两组构建同一提交，均启用 `--durable-motion-batch-size 94`。

同一 Worker 可将不同实体的守卫速度请求组成有界事务，逐实体核对身份、条件、已有回执和权威状态。现有直接入口、转发到自有权威、单入口转发到远端权威，均在当前权威入口使用队列。明确未提交的比较冲突或限额可逐条处理。派发前取消可确认无派发，派发后结果未知时以原命令 ID 对账。同一事务可写入多个回执，逐条消费使用 `worldctl journal -cursor-mode`。定向竞态覆盖条件拒绝、同实体顺序、转发、取消及丢确认。 [竞态](phase-9-sized-guarded-velocity-race.txt) · [工具测试](phase-9-sized-guarded-velocity-tools.txt)

## 等量对照

两组各启动 4 个本机独立 Worker 和 3 个原生 etcd 投票成员，各有 5,000 实体、256 个运动实体和 256 个观察者。每 5 秒独立触发一轮，持续 60 秒。Worker 配置 20 Hz，验收要求每个 Worker 实际成功节拍达到 18 Hz。

| 指标 | 逐条输入 | 合批输入 |
|---|---:|---:|
| 输入操作 | 3,072 | 3,072 |
| 应用操作 | 6,168 | 6,168 |
| 应用错误 | 0 | 0 |
| node-0 成功 Tick Hz | 17.462 | 15.881 |
| node-1 成功 Tick Hz | 12.215 | 11.643 |
| node-2 成功 Tick Hz | 12.316 | 12.195 |
| node-3 成功 Tick Hz | 12.717 | 13.201 |
| 输入 P95 ms | 273.187 | 375.190 |
| 输入 P99 ms | 489.928 | 569.464 |
| 已确认运动批 | 2,236 | 2,767 |
| 已确认实体运动步数 | 188,166 | 187,762 |
| 拆批 | 0 | 0 |
| 未知提交 | 0 | 0 |

两组均完成全部 12 轮。首尾诊断含准备阶段，合批组观察到 823 个多条事务组、2,741 个批内请求和 338 个单条派发，没有队列满拒绝或回退。合批组的热点采样均值下降，运动提交和跨区慢任务耗时增加。最慢 Worker 和输入 P99 没有改善，两组均低于节拍门槛。该实现保存在 `research/sized-guarded-velocity`。采样、输入数、实际配置、节拍和运动计数已用两种方式验证。 [正式窗口](phase-9-sized-guarded-velocity-windows.json) · [发压计划](phase-9-sized-guarded-velocity-schedules.json) · [真实投票成员](phase-9-sized-guarded-velocity-members.json)

## 复现

切换到 `fdc32e47f892df75a6cea1762a43453a9cd54b37` 后，使用[批容量报告中的同一负载命令](phase-9-motion-batch-size-results.md#复现)。两组各用新的输出目录并添加 `--durable-motion-batch-size 94`。合批组再添加 `--durable-guarded-velocity-batch`。
