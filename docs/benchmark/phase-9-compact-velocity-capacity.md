# 紧凑速度输入的本机容量复验

同一构建 `07bd67d5ceed34a25c3fda0a2538db7c9578d91e` 使用本机 OrbStack Linux arm64，八个 Worker、三个 etcd 3.7.1 成员及新建独立卷。两组均启用固定 Sticky 权威、紧凑页、工作标记增量及 leader 优先读。场景为 10,000 实体，含 1,000 个运动者和 1,000 个观察者。配置 20 Hz Tick、5 秒固定发压时隙和 60 秒周期 MVCC 保留。 [数据、二进制和原始证据摘要](phase-9-compact-velocity-capacity.json)

| 指标 | 120 秒 | 600 秒 |
|---|---:|---:|
| 完成轮次 | 24/24 | 119/120 |
| 实际输入 | 24,000 | 120,000 |
| 应用错误 | 0 | 1 |
| 最慢 Worker 成功 Tick | 19.513358 Hz | 16.642302 Hz |
| Worker Tick 失败 | 0 | 0 |
| 固定供给和节拍验收 | 通过 | 未通过 |

十分钟组的前两分钟均高于 18 Hz。第三分钟降至 17.079866 Hz，第九分钟降至 14.340864 Hz。压缩窗口和逐 Worker 时间数据见原始摘要。实测同时出现周期压缩耗时增长和节拍下降。输入和轮次使用 Bot 事件及报告核对，节拍使用采样增量和首末计数核对，均已用两种方式验证。

速度命令的原生 etcd 竞态回归验证同节点一次精确读取及其 CAS。测试令另一份运动页先提交，确认落败的 CAS 留不下业务回执，也覆盖丢成功回执重放、守卫检查和移交后的远端路由。原生双 Worker 继续验证跨 Cell 可见性、硬停恢复及显式迁移。 [存储契约](../architecture/compact-motion-storage.md) · [实际测试输出](phase-9-compact-motion-verification.txt)

按[长窗对照的复现命令](phase-9-compact-motion-soak.md#复现)，在驱动和核验都添加 `--sticky-motion-pages --sticky-motion-marker-delta`。按表选择 `--mmo-duration-seconds`。命令使用各自独立的输出目录。
