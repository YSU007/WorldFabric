# ADR-016 有界生产 Trace 采集窗口

状态为已采用。2026-12-04。

## 背景

持续保留生产诊断会占用 Worker 的 CPU 和内存。故障调查需要在指定进程打开短时采集，并在结束后查询已保留的 Trace。管理端还要让请求方确认目标、重试收到确认慢的请求，并能核对谁开启了采集。

## 决策

- Worker 支持在受控 Management 监听器下启动按需保留模式。进程默认关闭采集窗口，授权操作可为当前 Worker 打开 5 至 60 秒的一个窗口。
- 采集复用现有 OpenTelemetry 插桩、传输上下文及 4,096 Span 事件缓冲。仅保留开始和结束时间都在窗口内的 Span，已有保留时间继续为五分钟。外部配置的 OTLP 导出独立工作。
- 启用窗口需要生产 mTLS、独立的动作授权和实际 Worker 身份。Studio 再核对证书主体的连接级授权，持久记录请求和 Worker 回执。
- 运行中以进程代际、World、Space 和 Worker 作为作用域。相同请求在当前进程内重试获得原时间区间，重叠窗口拒绝。回执保留至窗口结束后五分钟，最多 64 条。
- 平时的读取权限和开启窗口的动作授权分别授予。进程换代后，旧作用域失效。启用后会保留同一安全诊断字段集，采集一直维持已有日志脱敏规则。

## 备选方案与影响

持续启用本地 Trace 适用于专用诊断环境，生产可以让固定窗口提供确定的上限。集中式动态采样提供集群级控制，需要现有 Runtime 之外的控制平面。当前窗口采用进程内配置和独立审计。常驻模式和窗口模式共用已有读取接口；捕获窗口不涉及游戏输入、持久化写入或权威迁移。

**Production capture.** A dedicated mTLS action starts one bounded capture on the exact Worker instance. The acknowledgement records the start and end, and reuse of the same request ID preserves those times for the receipt lifetime. Regular OTLP export continues independently. [Verification](../verification-evidence.md#v196-production-限时-trace-采集)
