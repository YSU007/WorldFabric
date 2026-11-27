# ADR 0002 · 进程内多 Cell 的权威边界

| 项目 | 记录 |
|---|---|
| Context / Problem | 同一 Space 需覆盖多个计算区域。跨区移动需保持定时任务、观察连续性和唯一实体。 |
| Options | 每 Cell 各自处理消息交接。或在 Space 写入屏障内同时更新两个 Cell 的索引和权威记录。 |
| Decision | Phase 2 采用 Space 写入屏障。每个 Cell 持有 Real 与 Ghost 空间索引。实体保留同一记录，权威目录同时更新 Cell 与 Epoch。 |
| Rationale | 进程内转移没有网络不确定性，可直接验证身份、空间和复制语义。 |
| Trade-offs | Cell 之间共享 Space 互斥锁。位置索引分开，模拟仍一次推进。 |
| Consequences | 全域查询扫描相交 Cell 的 Real。Cell 查询使用本地 Real 和边界 Ghost。私有组件和调度保持在权威执行边界。 |
| Validation | 精确覆盖 fuzz。双侧 AOI 无重复 Enter。定时任务跨界生效。并发读写和两端索引一致。 |
| Revisit | Phase 3 使用物理节点和远程订阅。Phase 4 引入带 fencing 的网络权威交接。 |
