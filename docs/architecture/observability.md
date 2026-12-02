# 运行观测

`worldd`、`gatewayd`、`coordinatord` 可通过 `-ops-listen` 或 `DWE_OPS_LISTEN` 启用独立 HTTP 监听器。当前数据面继续提供 liveness，World Worker 的 `/readyz` 还检查当前 incarnation 与协调路径。运行地址、节点和故障通过结构化日志记录。

```sh
DWE_JOIN_TOKEN=local-token go run ./cmd/gatewayd \
  -listen 127.0.0.1:8090 -ops-listen 127.0.0.1:9090 -pprof
curl --fail http://127.0.0.1:9090/metrics
```

## Prometheus 指标

| 数据 | 指标示例 |
|---|---|
| HTTP 请求、错误和累计延迟桶 | `dwe_http_requests_total`、`dwe_http_request_errors_total`、`dwe_http_request_duration_seconds_bucket` |
| 实体、缓存副本与待处理计时器 | `dwe_world_real_entities`、`dwe_world_cached_ghosts`、`dwe_world_pending_timers` |
| Chunk 缓存的载荷、条目及线性一致命中 | `dwe_world_chunk_cache_bytes`、`dwe_world_chunk_cache_entries`、`dwe_world_chunk_cache_hits_total`、`dwe_world_chunk_cache_loads_total` |
| Cell 生效的 Tick 和独立事件周期 | `dwe_world_configured_cadence_seconds{lane="tick"}`、`dwe_world_configured_cadence_seconds{lane="event_poll"}` |
| 最近一次处理耗时与调度滞后 | `dwe_world_latest_tick_seconds`、`dwe_world_latest_tick_lag_seconds` |
| 共享 Hybrid 轮次 | `dwe_world_hybrid_coalesced_passes_total` |
| 独立 Hybrid 事件轮询 | `dwe_world_event_polls_total`、`dwe_world_event_poll_failures_total`、`dwe_world_latest_event_poll_seconds`、`dwe_world_latest_event_poll_lag_seconds` |
| 持久 Tick 阶段耗时与失败原因 | `dwe_world_durable_tick_stage_duration_seconds`、`dwe_world_durable_tick_stage_failures_total` |
| 同 Cell 批量运动回执与分批 | `dwe_world_motion_batch_acknowledged_total`、`dwe_world_motion_batch_rows_acknowledged_total`、`dwe_world_motion_batch_splits_total`、`dwe_world_motion_batch_unknown_total` |
| Tick 批量移交阶段和 Prepare 分段耗时 | `dwe_world_handoff_batch_stage_duration_seconds`、`dwe_world_handoff_batch_prepare_duration_seconds` |
| 生效的同 Cell 运动实体批上限 | `dwe_world_durable_motion_batch_size` |
| 工作索引范围、权威精读及融合采样 | `dwe_world_work_tick_sample_stage_duration_seconds`、`dwe_world_work_tick_sample_items_total`、`dwe_world_work_tick_fusion_total` |
| 持久运动锁等待 | `dwe_world_motion_lock_wait_seconds` |
| 跨区调用、复制字节与迁移 | `dwe_world_cross_rpc_total`、`dwe_world_replica_bytes_total`、`dwe_world_handoffs_total` |
| 运行时累计 CPU、内存分配与 GC | `dwe_go_cpu_user_seconds_total`、`dwe_go_heap_allocated_bytes_total`、`dwe_go_gc_pause_seconds_total` |
| 会话与遥测丢弃 | `dwe_gateway_sessions`、`dwe_trace_spans_dropped_total` |

HTTP 标签来自固定路由模式与状态，避免记录实体、用户、令牌及任意请求 URI。迁移计数和时间测量源 Worker 发起的尝试。Ghost Gauge 按缓存条目统计，一个实体被多个区域缓存时可出现多次。复制字节来自已编码的服务间副本帧。它与 bot 统计的应用载荷分别测量。[Prometheus 文本格式](https://prometheus.io/docs/instrumenting/exposition_formats/)

持久 Tick 区分工作集采样（`sample`）、同 Cell 批量运动（`motion_batch`）、逐实体任务（`entity_jobs`）和本地投影发布（`publish`）。每阶段的直方图记录已执行的尝试，失败尝试也计入耗时。失败原因使用固定标签。单次阶段尝试可计入多个原因，同一原因在该阶段只计一次。整个 Tick 的失败次数以 `dwe_world_tick_failures_total` 为准。两种口径分别用于定位阶段和计算 Tick 失败率。 运动锁直方图按 `path="tick"` 和 `path="command"` 记录。前者测 Tick 取得排他锁的时间，后者从命令取得实体分段锁之后开始计量共享锁等待。既有 `sample` 阶段时间仍包含取得排他锁的时间。

启用独立 Hybrid 事件轮询时，事件尝试和失败另计。只有已通过当前 Cell 准入的轮次进入相应尝试计数。固定 Tick 阶段、融合工作采样和运动锁等待指标维持原有 Tick 口径。事件轮询以 `world.event_poll` 为根 span，随后记录采样、实体任务和投影发布阶段。

启用共用采样后，单次 Prometheus 采样同时读取两类次数、失败和共享次数。共享轮次用 `world.tick` 根 span 和运动的阶段指标，记录共同耗时，并按各自的到期时间测量滞后。容量工具将共享次数保存到 `worker-ticks.jsonl` 的 `hybrid_cadence.coalesced_passes`。由运动次数加事件次数再减共享次数可还原已准入的实际轮次。

批量移交的源节点分别记录 Prepare、Ready、Commit 与 Activate 尝试。Prepare 另按 `part="stripe_wait"` 和 `part="authority_store"` 记录等待分段锁与持锁期间的存储工作。源节点放锁后记录样本。

## OpenTelemetry 与剖析

`-otlp-traces` 或 `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` 指向完整的 OTLP HTTP JSON 入口，例如 `http://127.0.0.1:4318/v1/traces`。开启后记录 HTTP 服务端 span 并向可信服务转发 W3C trace context。World 和 Coordinator 先校验服务凭据再接收上游 context。会话入口从本地建立 trace。Exporter 使用有界队列，导出失败和过量时递增丢弃计数。它导出 HTTP trace 和 Worker 操作样本。业务日志和 Prometheus 指标使用各自协议。[OTLP 规范](https://opentelemetry.io/docs/specs/otlp/)

固定 Tick 产生 `world.tick` 根 span。持久 Worker 在其下记录工作集取样、同 Cell 运动、实体任务和投影发布。运动触发单实体或成批权威移交时，源端操作 span、HTTP 客户端及目标 Worker 的认证 Ready 请求共享一条 trace。批量结果需要对账时，记录 `world.handoff.reconcile`。自动拓扑和接管轮询沿用原 HTTP 观测。

同一 `service.name=worldd` 下，Collector 可用启动时生成的 `service.instance.id` 区分运行实例。Worker span 只携带固定操作名和状态码。未配置端点时 Worker span 不分配 context。可信上游的未采样决定在本地阶段和下游 HTTP 调用保留。 [本机进程证据](../benchmark/phase-9-worker-handoff-traces.md) · [OpenTelemetry 资源规范](https://opentelemetry.io/docs/specs/semconv/resource/service/)

`-pprof` 在运维监听器上启用 Go 诊断路由。监听器在部署中由私有管理网络访问。可重复离线采集 CPU、Heap、Mutex、Block 和 Runtime Trace 见[性能剖析](../benchmark/profiling.md)。

已使用独立 OpenTelemetry Collector 0.166.0 的本地 HTTP 接收器和 debug exporter 验证 Gateway span。Gateway 与 World 的 Prometheus 输出已通过 prometheus-client 0.22.1 的文本解析器。两者均为验收工具。

同 Cell 运动指标记录已返回成功结果的批调用及实体步数，包含世界边界停止速度的步。未知结果单列计数，可能已由后端提交。分批计数只记录明确未生效而拆小的调用，含比较冲突和事务限额。跨 Cell 移交仍使用独立指标。容量工具在 `worker-ticks.jsonl` 的 `motion_batches` 字段同步保存这些计数，便于用同一个正式窗口核对 Tick 节拍与运动提交量。旧版本缺少该字段。
