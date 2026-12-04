# ADR-009 持久 World 的创建事件

## 背景

本地内核在创建 World 时可直接发布生命周期事件。持久 Mesh 中多个 Worker 可以同时打开同一 World，已有 World 的 Worker 重启也会再次经过启动入口。解释 World 创建需要一个有一致性保证的事实。

## 决策

以空持久命名空间中首次成功的拓扑比较写入为依据。Coupled 和 Sticky 使用原有存储事务及围栏，并捕获该次写入的确认时间和 revision。成功应答的 Store 临时保存一条证据，管理事件环启用时由对应 Worker 取走并发布一次。旧版数据补建拓扑和读回确认的未知写入保留其原有行为及事件语义。

## 影响

存储协议、键格式、校验和权威行为保持兼容。启动事务在支持的存储后端返回实际 revision，监控有界状态仅为单条元数据。采集沿用启动事务的应答，临时证据随 Store 留在进程内。发布范围是配置过生命周期采集的 Worker Management 流，受该流的容量与代际约束。Mesh 个别节点的停止或重启继续使用 Worker 事件。持久 World 的全局关闭需要实际的 World 操作语义。

## 验证

真实 etcd 的 Coupled 和 Sticky 测试核对两个 Worker 合计只产生一条原生创建事件，事件 revision 对应同一实际存储键。重启创建者产生新的源代际，现有 World 继续存在。覆盖丢失 Sticky 写入应答的隔离事务测试也通过。见 [V125](../verification-evidence.md)。
