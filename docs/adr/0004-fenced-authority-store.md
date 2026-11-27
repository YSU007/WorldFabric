# ADR 0004 · 权威、计时器和命令回执单事务提交

| 项目 | 记录 |
|---|---|
| Context / Problem | 固定 mesh 的内存目录不能在 ACK 丢失、节点换代和重复消费时证明写入唯一性。 |
| Options | 由节点内存协调交接。或把所有权和实体数据放在同一组线性一致 CAS 事务。 |
| Decision | Durable 模式通过抽象 KV 使用 etcd v3 JSON Gateway。成员 incarnation、实体修订版本、Epoch 和 fencing token 为事务前置条件。 |
| Rationale | 迁移线性化点和数据写入共享同一边界。命令回执与状态原子更新。未决事务可线性读确认。 |
| Trade-offs | Durable 模式的每次权威变化都需要存储 RTT。KV 暂无连续内存中的高频 ECS 热路径。 |
| Consequences | Worker 启动和恢复读取持久成员与快照。网络不可用时暂停相关写入。业务层可保留原 CommandID 重试。 |
| Validation | 实际 etcd 进程 CAS、响应丢失、SIGKILL 后继续、迁移故障和旧 token 拒绝。 |
| Revisit | 增加所有者范围索引、观察存储变更和独立大状态存储时，需要保持同一原子 fencing 语义。 |

外部运行时选用 etcd 3.7.1。Go 客户端仅使用标准库，接口语义见 [etcd API](https://etcd.io/docs/v3.7/learning/api/) 与 [etcd JSON Gateway](https://etcd.io/docs/v3.7/dev-guide/api_grpc_gateway/)。

## 原生传输复核

官方 gRPC 客户端在本机三投票成员的同 leader、同等事务对照中减少了消息体和取样耗时。固定 follower 复测的工作取样同样缩短，37 行运动批的 CAS 耗时上升。候选适配器保存在独立微基准模块，主模块沿用 HTTP JSON。切换生产传输前需补齐租约、分页、历史读取、端点故障转移和结果未知语义。尤其要验证已发送 CAS 丢确认时的返回和重试行为，以及现有 Go 最低版本的部署契约。 [三投票成员对照](../benchmark/phase-9-etcd-native-transport-results.md)
