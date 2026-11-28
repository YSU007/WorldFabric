# ADR 0029 进程内空间归属与权威归属

- 背景为同一空间对象在位置更新时可以继续由原权威处理。区域索引、Ghost 观察和写权比较使用不同事实。
- 选项包括移动同时更换权威、固定权威和可注入的确定性选择。默认保留位置决定权威的兼容行为。
- 决定由空间索引记录当前位置的 Cell，由权威元组记录写入 Cell 和 Epoch。可选策略在空间写锁内选择权威。显式转移比较原权威，提交在同一锁内更新 Epoch 和镜像元数据。
- 代价为拓扑变更需同时验证空间落点和权威 Cell。预备失败时保留旧布局、实体状态和两个归属。Ghost 的 Owner 来自权威元组。实际空间查询对同 Cell 的索引命中和镜像去重。
- 原生持久 Worker 暂沿用位置关联的归属，独立模式需升级权威记录和空间索引的发布水位。 [持久边界](../architecture/durable-ownership-placement.md)
- 进程内已验证跨区移动、空间查询、Ghost、同 Epoch 并发转移、待处理事件保持、拓扑退役和旧写入拒绝。 [API 契约](../architecture/ownership.md) · [验证日志](../benchmark/phase-9-local-ownership-verify.txt)
