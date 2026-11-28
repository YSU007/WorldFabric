# 紧凑速度输入的本机容量复验

同一构建 `07bd67d5ceed34a25c3fda0a2538db7c9578d91e` 使用本机 OrbStack Linux arm64，八个 Worker、三个 etcd 3.7.1 成员及新建独立卷。各组均启用固定 Sticky 权威、紧凑页、工作标记增量及 leader 优先读。场景为 10,000 实体，含 1,000 个运动者和 1,000 个观察者。配置 20 Hz Tick 和 5 秒固定发压时隙。两个十分钟样本的二进制摘要相同，参数差异为周期 MVCC 保留。 [数据、二进制和原始证据摘要](phase-9-compact-velocity-capacity.json)

| 指标 | 120 秒，保留 60 秒 | 600 秒，保留 60 秒 | 600 秒，保留 30 秒 |
|---|---:|---:|---:|
| 完成轮次 | 24/24 | 119/120 | 120/120 |
| 实际输入 | 24,000 | 120,000 | 120,000 |
| 应用错误 | 0 | 1 | 0 |
| 最慢 Worker 全窗成功 Tick | 19.513358 Hz | 16.642302 Hz | 18.005820 Hz |
| Worker Tick 失败 | 0 | 0 | 0 |
| 固定供给和全窗节拍验收 | 通过 | 未通过 | 通过 |

保留 60 秒的十分钟组在第三分钟降至 17.079866 Hz，第九分钟降至 14.340864 Hz。周期压缩耗时增长与节拍下降同时出现。保留 30 秒组的最后一分钟为 16.877671 Hz，全窗结果仅略高于阈值。台数、供给窗口、最慢 Worker 与分段结果均保留在数据中。输入和轮次使用 Bot 事件及报告核对，节拍使用采样增量和首末计数核对，均已用两种方式验证。

速度命令的原生 etcd 竞态回归验证同节点一次精确读取及其 CAS。测试令另一份运动页先提交，确认落败的 CAS 留不下业务回执，也覆盖丢成功回执重放、守卫检查和移交后的远端路由。原生双 Worker 继续验证跨 Cell 可见性、硬停恢复及显式迁移。 [存储契约](../architecture/compact-motion-storage.md) · [实际测试输出](phase-9-compact-motion-verification.txt)

按[长窗对照的复现命令](phase-9-compact-motion-soak.md#复现)，在驱动和核验都添加 `--sticky-motion-pages --sticky-motion-marker-delta`。按表选择 `--mmo-duration-seconds` 和 `--etcd-retention-seconds`。命令使用各自独立的输出目录。


压缩批量验证另使用构建 `40626c6`，将每批设为 250。驱动与核验均添加 `--etcd-compaction-batch-limit 250`，核验三个投票成员的实际启动命令。120 秒完成 24/24 轮和 24,000 次输入，最慢 Worker 为 19.418293 Hz，应用错误和 Tick 失败均为 0，结果已用两种方式验证。etcd 3.7.1 的默认压缩批量为 1,000，每批持有后端事务锁，批间释放。本组验证参数生效及短窗容量。 [etcd 3.7.1 默认参数](https://github.com/etcd-io/etcd/blob/v3.7.1/server/storage/mvcc/kvstore.go#L39-L43) · [压缩循环](https://github.com/etcd-io/etcd/blob/v3.7.1/server/storage/mvcc/kvstore_compaction.go#L38-L88)
