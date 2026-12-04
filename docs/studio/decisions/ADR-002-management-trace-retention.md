# ADR-002 管理接口中的有界 Trace 保留

状态为已采用。适用于持久 Worker 与 Gateway。

## 背景

Runtime 已使用 W3C Trace Context 和 OpenTelemetry。开发环境需要在未部署外部 Collector 时从原生事件查阅实际 Span，生产观测仍可能要求向已有 Collector 导出。

## 决策

在原有 Span 完成入口上增加可选的进程内保留。启用后，管理接口读取已有 Span 的安全投影。Gateway 和 Worker 仍通过现有受信请求规则传播上下文。权威事务新增的 Span 使用同一上下文和导出路径。

外部 Collector 能提供跨进程长留存和查询，适合独立部署。本机保留适合诊断当前连接，对 Collector 无硬依赖，因此同时保留二者。

## 兼容性与隔离

管理默认绑定 loopback。调用端传递 World 和 Space，Studio 验证当前实例、来源和进程代际。Trace 协议以可选字段区分 Gateway 或 Worker，原 Worker 字段继续传输。HTTP 服务端只公开静态注册路由名，并使用公开状态代码。任意 Span 属性、请求正文和凭据不进入管理投影。

每个进程保留容量、查询窗口及单次响应均有固定上限。竞争写入可以放弃并计数。进程重启重新建立本地留存，缺少父级或来源时前端保持不完整调用链。完整聚合和长期存储适用外部 Collector。还需建立含活跃观察与多个消费者的隔离性能预算。 [Management API](../../management-api/README.md) · [验收证据](../verification-evidence.md)
