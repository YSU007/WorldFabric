# ADR 024 World 总量采用独立 Space 样本

## 背景

现有瓦片和详细视口均按单个 Space 查询。拥有多 Space 的 World 需要独立的总量查询。不同 Space 可以拥有重叠且彼此独立的坐标范围。

## 决策

Runtime 在现有 Space 读锁下读取逻辑实体目录长度、拓扑版本、固定 Tick 移动成员、命令队列及观察游标数量。Management 顺序采样并发送独立边界、时间、计数和缺失来源。已知小计保留，完整覆盖时为 World 总量。每个 Space 允许一次有界采样，接口限制最多 64 个 Space，两端均核对作用域。Studio 和 wfctl 同时消费该接口。原有根瓦片保持 Space 语义。

## 取舍

总量来自各 Space 的独立时间，没有全局快照锁或跨 Space 事务保证。读取成本与 Space 数量相关，复用现有目录和计数且无模拟写入。缺失 Space 保留缺省状态。各 Space 的边界各自报告。生产需要 World 授权与诊断角色。

## 验证

[E116](../interactive-world-observation/verification-evidence.md#e116-真实全-world-的多-space-计数) 覆盖真实 Space、部分采样、认证、CLI、浏览器以及至十万实体的计数基准。
