# ADR-017 生产 Worker 准入与退役

## 背景

持久 Runtime 已支持给新 Worker 预留身份和布局候选位置。底层 Mesh 管理口使用全局管理令牌。连接 Studio 或独立客户端时需要按作用域和动作授权。

## 决策

通过独立 Management v1 动作复用现有 `Node.AdmitNode` 及原子成员预留。请求限定实例、World、Space、Worker、Cell 和可选故障域。Studio、wfctl 和独立客户端提交完整确认。上游和 Studio 必须分别授权，Studio 先持久保存操作审计。

预留使用原有的 Worker ID、成员和拓扑条件写入。相同目标可以复查原预留，其他绑定和已退役身份返回冲突。请求 ID 用于审计。实际进程启动由部署流程负责，启用新空间归属由现有拓扑协议完成。

退役使用单独动作和权限。只有已登记、无活动分配且已脱离的 Worker 可以被永久围栏。运行中的拓扑或恢复事务可拒绝退役。规范记录保留历史 Cell、故障域及重试语义。固定 Sticky 布局省略这两种成员操作的能力。

## 影响

保留原 Mesh 请求、响应、成员键和事务。准入及退役只在显式授权请求路径上运行，不增加模拟 Tick、视口或指标采样工作。Studio 审计沿用连接的已有限额。非 Sticky、固定及可扩容 Sticky 的持久结果，以及 mTLS 和 Chromium 验收见 [V277](../verification-evidence.md#v277-生产-worker-准入) 与 [V291](../verification-evidence.md#v291-生产退役与控制组合)。
