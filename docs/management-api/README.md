# WorldFabric Management API v1

管理服务独立于玩家 Gateway 和 Studio。Go 消费者可以直接实现或使用 `management/v1.Backend`。内嵌 World 的适配器位于 `management/local`。

## HTTP

前缀为 `/management/v1`。开发监听器要求字面值 loopback 地址。同机客户端可调用以下路径。

| 方法 | 路径 | 返回 |
| --- | --- | --- |
| GET | `/capabilities` | 实例和世界标识、版本、运行模式、Profile、空间、拓扑、图层、诊断及限制 |
| GET | `/snapshot` | 单个运行实例的视口页 |
| GET | `/viewport` | 可选的扩展视口快照 |
| GET | `/viewport/wide` | 可选的宽视口分段快照 |
| GET | `/observe` | 版本化 NDJSON 视口观测流 |
| GET | `/events` | 有界原生事件页，按适配器能力启用 |
| GET | `/events/watch` | 版本化 NDJSON 原生事件订阅，按适配器能力启用 |
| GET | `/traces/{traceId}` | 获取当前 Worker 保留的真实 Span，按适配器能力启用 |
| GET | `/chunk/{x}/{y}` | 已保存地图 Chunk 的规范版本、载荷长度和来源 |
| GET | `/spatial/chunks/{x}/{y}` | 受支持 Space 内实体的单 Chunk 实际计数 |
| GET | `/spatial/chunks` | 受支持 Space 内同一采样的有界矩形 Chunk 计数 |
| GET | `/entity/{id}` | 实体版本、空间和权威、公开组件及适配器提供的 Ghost、计时器与迁移元数据 |
| GET | `/entity/{id}/ghosts` | 具备能力的 Worker 当前持有的实体边界 Ghost 元数据 |
| GET | `/entity/{id}/receipt?command=...` | 已声明能力的持久 Worker 可按 v2 命令的原始 Command ID 读取真实回执 |
| GET | `/topology` | 节点布局、角色、连接状态和就绪采样 |
| GET | `/storage` | 从 Worker 读取其实际配置的 etcd 客户端端点状态 |
| GET | `/diagnostics` | 当前采样指标和单位、类型、来源、作用域 |
| POST | `/control` | 默认返回 HTTP 501 和 `unsupported`，授权持久 Worker 可执行已声明的受控操作 |

读请求可带发现返回的 `instance`。Go 客户端使用 `Client.WithInstance`。本机监听器在读取或开启流之前校验该值，Runtime 替换时旧实例返回 HTTP 503 和 `unavailable`。受保护监听器按原权限规则返回 HTTP 403。客户端应重新发现，在确认 World 和 Space 后建立新的快照与事件基线。省略 `instance` 的旧客户端可继续访问当前实例。

快照、实体和诊断都要求单个 `world` 和单个 `space`。重复的范围或快照筛选参数返回 `invalid_query`。快照要求闭合矩形 `bounds=minX,minY,maxX,maxY`，可指定 `cell`、`authorityCell`、`kind`。仅声明 Worker 能力的适配器处理 `worker`。设置 `limit` 指定每页实体数，范围为 1 至 512。返回 `next` 时，保留同样的过滤参数并设置 `after=next` 读取下一页。

```sh
curl 'http://127.0.0.1:8092/management/v1/capabilities'
curl 'http://127.0.0.1:8092/management/v1/snapshot?world=example&space=overworld&bounds=-12,-12,12,12&limit=100'
```

`/capabilities` 的 `engineVersion` 表示 Runtime 构建版本，`profileVersion` 表示宿主声明的 Profile 契约版本。由 Profile 对规则或公开数据契约的兼容性负责。未发布版本时该字段缺省。观测录像保留实际声明，旧版管理客户端可读取原有字段。

嵌入式宿主可声明 `profile.<profile>.<name>` 命名空间内的 Counter 和 Gauge。`capabilities.diagnostics` 包含这些指标名，`/diagnostics` 返回当前 Space 实际采样值。扩展样本包含真实实例、Space 作用域和采样时间；未获得样本时省略该项。Profile 可通过公开实体组件附加版本化观察数据。 [扩展接口](../studio/extension-guide.md#自定义-profile)

实体 ID、版本、Epoch、Tick 与逻辑纳秒是十进制字符串。采样时间以 UTC RFC 3339 表示。组件是 Base64 编码的公开组件字节。大组件集合会设置 `componentsOmitted`。嵌入式快照在一个 Space 读锁下采样。Mesh 快照来自实际 Worker 的公开发布，精确读取可返回更新的规范记录。部分字段可能只在精确查询可用。分页读取不同时间点的状态，因此实体会在查询范围内外移动。视口需要有界候选扫描。标准快照最多检查 8,192 项工作单元。工作量包括索引桶或候选，返回上限独立计算。未声明空间索引的旧 Worker 在投影视图大于预算时拒绝该读。

错误响应包括 `code` 和 `message`。若达到空间扫描预算则返回 HTTP 422。常规响应上限为 2 MiB。独立单次 Management 读使用两秒服务端期限。嵌入式空间写入持锁时，读取可按期限退出，响应 HTTP 504，正在执行的写入保留原事务语义。持久 Worker 的已发布投影读取也可在锁争用时按期限退出。调用方也可用 Go Context 提前取消。

声明 `entity-boundary-ghosts` 的 Worker 提供精确实体的边界复制视图。读取复用已提交及尚未过期的邻接区域保留结果。响应包含保持副本的 Worker 和 Cell、实际供应源、Epoch 和公开视图版本。来源记录自身采样时间和覆盖状态。Studio 聚合逐个标记已配置来源的 `complete`、`partial`、`unsupported` 或 `unavailable`。单节点的完整状态仅覆盖其已配置边界条带。此读取不新建区域保留或玩家 AOI。实体规范状态仍由普通详情获得。

声明 `chunk-population` 的进程内 Space 可调用 `GET /management/v1/spatial/chunks/{x}/{y}?world=W&space=S`。使用普通 Chunk 整数坐标，在统一空间索引读锁下采集落在该 Chunk 的逻辑实体。响应提供实际边界、Space 拓扑版本、采样时间与十进制计数。没有保存地图记录的空 Chunk 也可读。跨 Cell 空间索引使用同一总工作预算，超限或超时返回对应错误。此接口需要诊断权限。

同一能力提供 `GET /management/v1/spatial/chunks?world=W&space=S&x=X&y=Y&width=N&height=M`。窗口最多 64 个 Chunk，按从低 Y 行开始、每行先低 X 的顺序返回。所有 Chunk 共用一次采样、一份拓扑版本与同一个候选扫描工作预算。越界、超预算和超时报告明确错误。

The batched `/spatial/chunks` endpoint uses signed `x` and `y` as the origin. It returns up to 64 exact per-Chunk counts in row-major order from one topology sample. The entire window shares a query budget and requires diagnostics authorization.

The optional `chunk-population` capability returns exact logical counts for physical map Chunks, including empty Chunks without map records. Local results reflect one live Space sample. Aligned durable Spaces with an enabled committed tile provider query the existing committed index at its matching level. They include both `storageCluster` and `storageRevision` as decimal strings. These results describe committed state, including when an assigned Worker is unreachable. Other durable layouts can continue to use the regular tile endpoints. The single-Chunk read is available through wfctl.

持久 Space 在正式瓦片索引的某层与 Chunk 网格完全对齐时可声明该能力。物理 Chunk 使用二的幂大小、对齐的双轴边界，并要求实际提供方具备相应深度。持久响应额外返回十进制字符串 `storageCluster` 和 `storageRevision`。提交状态、采样时间与 Worker 连通性可分别判断。

```bash
wfctl chunks population -runtime http://127.0.0.1:8092 -world example -space overworld -grid=-2,1
```

声明 `chunk-metadata` 的进程内 Runtime 和持久 Worker 支持精确 Chunk 检查。请求显式选择 World 和 Space，路径包含有符号网格坐标。只有实际保存的地图记录有版本。未知坐标或无记录时返回 404，运行模式不支持时返回 501。读取使用规范地图存储，返回 `local-map-state` 或 `durable-map-state`、采样时间、十进制版本和字节数。载荷字节属于地图读写契约，无原始字节或写入能力随管理路由公开。

```sh
wfctl chunks inspect -runtime http://127.0.0.1:8092 -world example -space overworld -grid=-2,1
```

生产 Viewer 使用获准实例的凭据读取相同元数据，连接还应用 mTLS。示例坐标须已有正式 Runtime 写入。

独立观测流沿用快照的作用域和筛选，初次发出完整 Snapshot。后一行包含 Delta、序号及其前序。拓扑版本切换时发出新 Snapshot。流结束后重新建立基线。

```sh
curl -N 'http://127.0.0.1:8092/management/v1/observe?world=example&space=overworld&bounds=-12,-12,12,12'
```

声明 `expanded-viewport` 的嵌入式 Runtime 支持 `GET /management/v1/viewport`。该入口沿用矩形和作用域过滤，默认最多返回 1024 项，可用 `limit` 请求更少。返回的全部实体来自同一 Space 读锁下的采样，Tick 与拓扑版本标识本次投影。存在 `next` 表明投影截断，客户端需要缩小范围或调整过滤。此入口拒绝分页游标。生产访问沿用 Management 的认证、实例与 World 授权、限流、查询工作量和响应大小上限。

声明 `wide-viewport` 的 Runtime 提供 `GET /management/v1/viewport/wide`，一次读取最多 10,000 项。嵌入式 Runtime 使用同一逻辑 Tick 和模拟时间。独立持久 Worker 使用同一已发布投影及其 `projectionSequence`，返回的总量范围为该 Worker 投影，精确实体查询可能更新。接受原来的 World、Space、矩形及实体过滤，不接收 `after`。响应为 `application/x-ndjson`，首行含 v1 版本、快照元数据及 `entityCount`，其后每行是最多 512 个连续按 EntityID 排序的实体。实体完整前不可应用快照，`next` 表示达到实体上限。单行不超过原响应预算，整次响应最多 8 MiB，宽视口每个监听器同时只处理一项。官方 Go 客户端通过 `WideViewport` 读取和校验完整投影。Studio 只有在源声明该能力且实例匹配时才接受 `wide=1`。宽视口 WebSocket 帧的上限为 8 MiB，标准和扩展视口继续沿用 2 MiB 上限。

聚合 Studio 在所有配置 Worker 支持宽视口时声明可用。每个独立 Management 读都绑定相应实例，聚合采集保留最早的样本时间。多个 Worker 的投影没有共享的 Tick、序列或规范总量。指定单个 Worker 时可读该来源独立的投影序列和总量。来源不可用或同 Epoch 出现冲突时终止当前流，实例变更后的完整快照使用新实例作用域。

持久 Worker 通过 `handoff.outcome.committed` 和 `handoff.outcome.aborted` 发布所属进程收到持久事务确认的移交终态数。批量事务按变更成员计数。重放和不确定的事务响应保持原计数，进程重启建立新计数。`handoff.attempts` 和 `handoff.errors` 记录已有 Worker 执行路径的调用尝试及调用错误。需要查询单次事务时读取对应的实体迁移证据或持久回执。 [计数契约](../studio/decisions/ADR-007-acknowledged-handoff-outcomes.md)

嵌入式 `observers.open` 按当前 Space 报告打开游标数。Mesh 的 `worker.observer.retained` 报告持有至少一项已提交远程区域引用的观察者数。`worker.observer.references` 和 `worker.observer.regions` 分别报告已提交的引用数和当前保留区域条目数，Gateway 会话沿用 `gateway.sessions`。上述 Gauge 来自各自的持有者。 [观察诊断契约](../studio/decisions/ADR-008-observer-diagnostics.md)


### 授权 Worker 观测录制

持久 Worker 可通过 `-management-control -management-recording` 在 Production mTLS 启用 `POST /management/v1/control/recording-capture`。再为 Operator 或 Administrator 显式授予 `capture-observation`。缺省关闭。浏览器还需要 Studio 连接级的 `recordingConnections`，以及该连接独立的上游控制凭据。

操作需精确确认当前实例、World、Space、Worker、视口、帧数和采样间隔。只读发布投影，最多 128 个可见实体、2 至 6 帧和 250 至 400 毫秒的采样间隔。每个监听器只处理一个录制。断开或期限结束取消采样。越界、截断、拓扑变化和权限不符不会得到成功归档。归档与 Studio Replay 使用同一 SHA-256 格式。审计保存动作、目标、状态及请求标识，归档内容只交付请求方。重复发起会按当时的 Runtime 状态采集新样本。

```sh
wfctl recordings capture-managed -runtime https://127.0.0.1:8261   -ca-file ca.pem -client-cert-file operator.pem -client-key-file operator-key.pem -token-file operator.token   -instance "$INSTANCE" -worker west -bounds=-10,-2,-6,2 -frames 4 -interval 250ms   -request-id operator-viewport-1 -confirm 'west/-10,-2,-6,2/4/250ms' > observation.json
wfctl recordings inspect -file observation.json
```

## 版本与兼容性

客户端通过 `GET /management/v1/capabilities` 检查 `apiVersion`、连接作用域及实际可用能力。当前服务在 Management 响应提供 `WorldFabric-Management-Version: v1`，包括已认证连接返回的错误和 NDJSON。较早的 v1 服务可以省略版本头，客户端仍校验发现响应的 `apiVersion` 及事件各自的 `schemaVersion`。显式版本冲突返回客户端 `unsupported`，并且不会向调用方交付该响应的事件。

同一 API 主版本保持现有字段的含义、类型、路径和稳定错误码。向响应添加可选成员和能力时，消费者可忽略未知字段，并应以发现响应决定可选入口。现有必需字段、游标和安全数值格式变化属于破坏性变更，需在新主版本路径发布。未提供的可选值保持缺省，消费者不应推断具体数值。生产写入使用当前版本声明的严格请求结构。查错使用 HTTP 状态及 `code`，`message` 用于展示。通常的类型错误为 `invalid_query`，授权失败为 `permission_denied`，超过请求体限制为 `request_too_large`，查询超时为 `timeout`，超出查询工作量预算为 `budget_exceeded`。

弃用须在版本文档中列出受影响的契约、替代入口和迁移方法。在同时提供替代入口期间，服务按弃用规则发布 `Deprecation`。有明确下线日期时使用 `Sunset`。现有 v1 客户端在 v1 保留期内可继续使用原入口。删除或修改破坏性行为在新的主版本路径生效。目前没有已公告弃用的 v1 路径。

双向测试采用独立 Beacon Runtime 和 wfctl 的前后版本。同一个夹具验证版本头存在或缺省时，旧客户端对新服务、新客户端对旧服务均可读取规范实体和实际原生事件。保留的旧二进制与当前二进制可使用 `tools/studio-management-compatibility.py` 复验。生产 mTLS 与版本化错误测试入口为 `go test -race ./internal/managementhttp`。

## Studio 聚合

`/studio/v1/stream` 使用浏览器同源 WebSocket。首先由管理 API 发现实例，然后使用同样的视口参数及 `instance` 订阅。每个连接从序号 1 发初始 Snapshot。正常 Delta 以 `base` 指向上一序号。重新连接或拓扑版本变化会重建基线。使用 `streamId` 和序号处理重复消息，序列缺口应关闭连接并重订阅。

事件类型为 `observed.enter`、`observed.leave`、`observed.spatial.changed` 和 `observed.authority.changed`。Enter 和 Leave 表示在此视口样本内的成员变化，会包含视口、分页窗口和过滤条件的影响。事件顺序只在单一订阅内成立。相邻样本之间的迁移阶段和快速变化可能不可见。宽视口中的单帧推导事件有上限。若超过，Delta 的 `derivedDropped` 表示省略数量，完整状态差量仍传送。原生事件使用独立的 Runtime 订阅。

Studio 输出 `wideMotionDelta: true` 时，可同时请求 `wide=1&motion=1`。协商后 `delta.moves` 每行携带已有实体的 `id`、`position`、可选 `version` 及 `viewVersion`。原有 base/sequence 规则继续适用。一个实体在同一 Delta 中最多使用移动、完整 upsert 或 remove 中的一种。遇到缺失实体或冲突时重新连接，使用完整 Snapshot 恢复。标准、旧宽视口和独立 Management NDJSON 使用原编码。

Studio 可合并同一 World / Space 的多个 Worker 发布页。当相同实体的发布重叠时，采用较新的 Epoch。各 Worker 的捕获没有共同 Tick。聚合视口只统计加载项，单一 Worker 可以报告自己的发布数量。定时器清单注明本地计划分组或持久存储作用域。


精确回执通过现有权威存储接口读取，包含提交结果、Worker、Epoch 和版本等可用字段。缺失回执返回 `found=false`。

## 生产限时 Trace 采集

在需要按需本地保留的 Worker 上开启 `-management-trace-window` 与生产 `-management-control`。启动配置校验 mTLS 和访问配置，同一 Worker 只启用一种本地采集策略。独立授权的调用者可通过 `POST /management/v1/control/trace-capture` 开启 5 至 60 秒的固定窗口。请求显式指定 World、Space、Instance、Worker、时长和相同的确认目标，按 `start-trace-capture` 动作分配权限。

```sh
wfctl admin start-trace-capture -runtime https://127.0.0.1:8099 \
  -ca-file ca.pem -client-cert-file operator.pem -client-key-file operator.key -token-file capture.token \
  -world mesh-demo -space overworld -instance "$INSTANCE" -worker east -duration-seconds 15 \
  -request-id investigation-42 -confirm east/15
```

结果包含证实开始和结束的时间。当前实例在窗口结束后五分钟内保留原回执，重复相同请求获得相同时间区间。新的请求在已有活动窗口时返回冲突。具备独立 Trace 读取权限的主体可以继续查阅保留的结果。

Use a dedicated `start-trace-capture` grant to open a short capture on an explicitly scoped Worker. The existing Trace query contract serves retained results to principals with Trace read access. Duration and capture ownership are validated by the Worker. [Design and limits](../studio/decisions/ADR-016-production-trace-capture-windows.md)

## 原生运行时事件

启用了 `-management-listen` 的持久 Worker 通过 `GET /management/v1/events` 提供原生迁移阶段与持久实体重挂载、创建和删除、定时器、命令和 Worker 生命周期事件。使用 capabilities 中的 `eventSources` 查找可读的 Worker。Studio 通过同源 `/studio/v1/events` 请求指定 Worker，另要求当前连接的 `instance`。直接管理请求无需 Studio。

```sh
curl -G 'http://127.0.0.1:8092/management/v1/events' \
  --data-urlencode 'world=example' --data-urlencode 'space=overworld' \
  --data-urlencode 'worker=west' --data-urlencode 'limit=32'
```

必须指定 `world` 和 `space`。支持按 `worker`、`type`、`entity`、`cell`、`migration`、`command`、`trace` 精确过滤。`cell` 精确匹配事件的主 Cell 或相关 Cell。`cellId` 保留事件发生的位置，`relatedCells` 列出 Runtime 包络提供的其他关联 Cell，例如移交目标或独立权威 Cell。`wfctl events watch -cell east` 与 Studio 的 Cell 过滤使用相同语义。Command 使用玩家或管理客户端提交的原始 Command ID，仅在迁移关联此类命令时存在。`limit` 默认及上限为 128。实例与世界范围不匹配时返回 `not_found`，当前模式未声明能力时返回 `unsupported`。

首个请求从仍保留的最早位置开始。续读使用响应 `next` 中的 `generation`、`sequence` 和 `dropped` 分别作为查询参数 `generation`、`after` 和 `dropped`。游标按 Worker 与过滤条件保存，过滤条件变化时重新开始。即使无匹配项也更新游标。响应 `more` 表示还有保留记录可继续扫描。以 EventID 去重。 同一来源按已保留序号读取。在途的较早发布会暂时保留续读位置，后续轮询可以从该处继续。因槽复用真正丢失的序号通过采集缺口报告。

| Gap | 含义 |
| --- | --- |
| `generation_changed` | Worker incarnation 或请求源代际改变，游标从当前历史重新建立 |
| `overwritten` | 客户端落后于固定容量历史，返回仍保留的数据 |
| `capture_incomplete` | 缓冲竞争或事务结果未知，`next.dropped` 给出累计未确认采集次数 |
| `cursor_ahead` | 客户端游标超出当前来源进度，返回仍保留的数据 |

迁移事件类型为 `authority.handoff.stage`，来源为 `native.runtime`，其中 `workerId` 为执行阶段事务的节点，`payload.authority` 为该事务后持有权威的节点。事件上的 `timestamp` 是本机确认并收集到事务结果的时间，`collectedAt` 是服务返回此页时的时间。存储 revision 适用于同一存储集群的证据关联，无全局排序承诺。历史为每 Worker 512 条诊断数据，完整业务状态由快照重建，历史迁移状态与回执从相应规范读入口获得。现有 `observed.*` 事件标记为 `sample.derived`。

`eventOrigin` 表示发布来源。`eventClass` 表示记录语义。`native.runtime` 可携带 `lifecycle` 或 `diagnostic`。例如已确认的移交状态属于生命周期，Ready RPC 失败、围栏拒绝、定时器失败和成员丢失属于诊断。`sample.derived` 配合 `observation` 表示两次采样推导的变化。早期 v1 端点或旧录像缺少分类时，分类保持未知。`management.audit` 与 `audit` 通过授权审计入口读取。原生事件允许同一进程从保留游标重连。发生历史覆盖、采集丢失或进程切换时，使用新快照恢复观察，并查询已保存的权威或回执记录核对业务结果。诊断和采样历史只在现有保留或录制范围内恢复。

持久 Coupled Worker 的 `topology.geometry.published` 表示暂存几何的最终事务已确认。事件使用变更 ID 作为 `correlationId`，提供新旧拓扑版本、事务 `revision` 和 `rewrittenRecords`。重写记录数按阶段实际写入统计，重新暂存可能再次计入同一实体。若最终事务的应答丢失，续读报告采集缺口，现行拓扑及持久回执可独立核对。成功重放、准备阶段、未提交请求及空变更均不产生该发布事件。

持久 Worker 的 `entity.state.changed` 表示已确认的标量状态版本增长。事件含当前状态版本、原生空间 Cell 和发生节点。负载包含 `previousStateVersion`、`viewVersion`、独立权威 Cell 和后端提供的提交 revision。命令触发时沿用已有 CommandID 及实际 Trace Context。组分内容及请求输入不进入事件负载。


同一节点以新 incarnation 重挂载持久实体并成功推进 Epoch 后，发出 `authority.persistence.recovered`。负载包含事务 revision 和旧 Epoch，信封包含新 Epoch。`type=authority.persistence.recovered` 可筛选此类事件。

`entity.created` 与 `entity.deleted` 源自已确认的持久化事务，包括普通或幂等创建、批量创建、删除 tombstone。实体可见性由各观测作用域决定。删除可能保留原有 StateVersion，可用事件类型与已知事务 revision 区分。只有事务路径返回实际 revision 时才携带该值。

`timer.scheduled`、`timer.cancelled` 和 `timer.fired` 源于已确认的定时器写入、替换、取消或到期事务。事件负载包含 TimerID、适用分组、原定截止时间和可用 revision。触发结果为 `applied` 或 `skipped`。移交保留定时器时不重复发出计划事件。触发本身造成移交时，事件携带 MigrationID 并关联同一确认事务。

启用边界 Ghost 保留的持久 Worker 在发布真实边界复制区时记录 `ghost.created`、`ghost.updated` 和 `ghost.removed`，其作用域为 `boundary_hold`。接收 Worker、供给 Worker、Cell、Epoch 和公开 ViewVersion 分别保留。边界持有丢失会报告本地副本移除。逻辑实体的销毁由独立实体事件表达。

区域观察读取成功并提交 Worker 持有集后记录 `observer.created`。已提交的供给范围失效且替代范围提交时，记录 `observer.resynced`。已建立的观察被显式释放、到期或由 Worker 清理时记录 `observer.closed`。这些事件标记为 `regional_hold`，公开的 ObserverRef 是 Worker 内的诊断关联 ID。玩家的最终可见性由 Gateway 和 Profile 决定。


标量权威移交在已有持久迁移的 Ready 请求失败时发布 `authority.handoff.ready.failed`。记录来源与目标 Worker、迁移 ID、命令关联和可用 Trace。`payload.reason` 是固定原因码，收到非成功 HTTP 响应时另含 `peerStatus`。它表示请求未获成功回执，持久结果由后续阶段或命令回执确认。如果上一笔可见迁移已持久中止，且同一实体收到相同命令 ID 和输入摘要，新的成功准备事务会在阶段负载中带 `previousMigrationId`。按 `command` 查询可关联两次迁移。

目标 Worker 确认已发布迁入记录时发出 `authority.activation.confirmed`。适用路径包括普通激活通知、源节点提交的批量通知、由目标提交的批量移交、只读定时器激活和由目标提交的定时迁移。事件保留实际作用域、MigrationID、Epoch、投影 revision 和公开 ViewVersion。具有对应输入时保留 CommandID 与实际 Trace。`payload.method` 区分真实执行路径。`payload.revision` 是本次验证的规范记录，`publicationRevision` 是被确认的已发布记录。该事件描述投影确认，并可与先前的持久提交及回执对账。重复激活请求可能产生新的确认记录。持久 Work 盘点首次发布尚未在本地投影出现的目标 Epoch 时，发出 `method=work_reconciliation`。它使用盘点确认的规范记录和目标进程作用域，可由 MigrationID 连到先前移交。该方式不携带旧 RPC 的 TraceID。已存在的同 Epoch 投影更新不重复产生盘点激活记录。

源 Worker 在已确认提交后的激活通知被拒绝、超时或取消时记录 `authority.activation.notice.failed`。诊断保留真实 HTTP 状态、存储确认阶段及 revision，支持按实体、CommandID、MigrationID 和 TraceID 关联。目标可以从规范存储独立完成发布，存在目标确认时可按 `payload.method` 判断实际走过的路径。客户端以规范回执和目标视口确认最终结果。

声明 `event-filter-timer` 的事件来源支持以 `timer` 精确过滤分页和 NDJSON 续读，也可同时限定实体、事件类型或 Worker。事件的可选 `timerId` 位于包络，原负载字段保留。持久 Timer 检查保留真实分组，计划替换造成的新建和取消在负载中标记 `operationScope: "plan"`，直接调度标记 `schedule`。旧路由的 Timer 拒绝仍引用实际处理 Trace。CLI 使用 `wfctl events watch -entity <entity-id> -timer <timer-id>`。持久 Timer 的应用版本条件失效后，由同一已确认事务消费 Timer 并保留 `skipped` 回执。原 `timer.fired` 结算记录继续可读，新增 `timer.failed` 诊断提供 `version_conflict` 及同一真实修订。

### 非持久 Mesh

启用 Management 事件后，固定分配的非持久 Worker 发布实际进程启动和结束、实体创建、状态变化、删除、权威路由拒绝及受支持的区域观察生命周期。实体事件来自持有 Worker 的 Space，包含真实 Epoch、状态版本和逻辑时间。此模式没有持久 revision、跨 Worker 权威移交、持久定时器和命令收据。Worker 重启更换事件代际，不恢复原进程中的实体。

### 直接订阅

声明 `native-event-watch` 的管理监听器支持 `GET /management/v1/events/watch`。查询参数和游标沿用有限事件页，响应为逐行 `EventPage` NDJSON。无匹配事件时也发送空页，携带最新已扫描位置。使用 `management/v1.Client.WatchEvents` 可按 Context 取消，并保存已处理页面的 `next` 用于重连。

单个管理监听器最多容纳四个事件订阅。每次连接最长 90 秒，单次写入最多等待 2 秒。慢消费者或读失败会导致流关闭。独立视口流保留自己的配额及状态基线。

持久命令诊断按 `command` 查询原始 CommandID。标准命令入口的 `command.accepted` 表示入口完成基本校验。只有带回执的事务得到确认后才有 `command.committed`。真实命中既有回执会发出 `command.replayed`。确定的冲突、围栏、版本或目标错误会发出 `command.rejected`，负载为固定原因码。网络故障造成的未知结果保留为采集缺口，并通过正式回执查询核对。标准持久命令和 Sticky 守卫速度入口使用相同的生命周期类型。守卫 Tick 的已确认批次沿用实际命令收据的 version 和 revision，原因码为 `guarded_tick_receipt_confirmed`。同事务中的后续运动可能推进实体当前版本。守卫输入的持久结果与观察投影分别确认，消费者可通过正式回执查询复核。

`worker.started` 与 `worker.stopped` 表示 Worker 模拟循环的实际进入与退出。自主进程终止可能没有退出事件。 `worker.membership.lost` 表示已证实的成员记录丢失或由合法 Standby 围栏。 `authority.standby.takeover` 表示已确认发布同 Cell 的接管拓扑，包含原 Worker、Standby、配置拓扑版本及变更关联 ID。成员事件采用观察或存储确认时间。

声明 `event-filter-operation` 的持久 Worker 以 `operation=schedule|plan` 和 `operationId` 精确过滤实况事件、游标分页及 NDJSON。入口、事务提交、去重重放和已确定拒绝均使用正式 Runtime 事件。新包络通过 `operation` 与 `operationId` 标注原作用域，普通游戏命令仍使用 `commandId`。命令提交的 revision 与对应独立持久回执一致。查询例为 `wfctl events watch -operation plan -operation-id <id>`。

### 进程内来源

启用生命周期采集并注册进程内 Profile `Local` 后，原生流提供 `Apply`、`ApplyConditioned`、`Schedule` 和 `SubmitPlan` 的接收、内存回执提交、重放和拒绝。按 `command` 传入 Profile 实际交给 Runtime 的 CommandID，可结合 EntityID 精确过滤。Profile 可以先把客户端请求 ID 转换为运行时 ID。负载的 `operationScope` 为 `apply`、`schedule` 或 `plan`，同一实体和 ID 可以在各自作用域内独立使用。回执事件携带 UTC 发生时间。调度的 `outcome=scheduled` 表示已成功入队，实际执行由带逻辑时间的定时器事件确认。

进程内调度和计划定时器沿用原生 TimerID，并携带入队或计划操作的 CommandID 及作用域。计划替换导致取消时，原定时器的 CommandID 保持原值，新计划 ID 写入 `correlationId`。直接使用 Space 调度且未提供操作标识的定时器仍按 TimerID 查询。

当嵌入式 World 在创建时启用 `CaptureLifecycle`，其管理能力发现列出 `local` 事件源。同一 API 按 World / Space 访问，并可用 `worker=local` 指定来源。该来源的事件不会设置物理 Worker 标识，权威以逻辑 Cell 表达。每个 Space 独立分配 generation。实际事务和模拟时间按 `logicalTick`、`simTimeNs` 和 `topologyVersion` 传输，计时器截止使用 `deadlineNs`。

进程内 `topology.geometry.published` 来源于 Space 已完成的拓扑替换。负载分别提供实际改变空间 Cell 的数量及实际改变权威的数量，并保留可能为零的值。新旧拓扑版本和逻辑时间来自该 Space。

已接入 World 创建、Space 模拟循环、实体生命周期、实际空间与本地权威变更、旧 Epoch 拒绝、定时器、Ghost 和内核 Observer 的真实事件。Observer AOI 事件表示已授权游标的 Enter/Leave，并标记由 Resync 产生的新基线。Observer 创建、重同步、显式关闭与玩家会话的生命周期分别独立。采用玩家 Profile 专用观测链的模式仍需逐一接入和验收。


持久 Sticky Tick 的分页运动可在事务确认后发出 `spatial.cell.changed`。事件包含实际经过的 Cell、独立的 Authority Cell、Epoch、状态版本、拓扑版本与事务 revision。持续 Cell 内运动通过状态观测流呈现。无对应命令或迁移时相应 ID 缺省。

持久命令或 Timer 调度明确被 Worker 的路由围栏或权威检查拒绝时，发出 `authority.rejected`。`previousCell` 和 `previousEpoch` 表示被拒绝请求携带的值。命令保留 CommandID，Timer 调度在载荷中保留 `timerId`。两类事件随实际 Trace 和 Span 发布，权威归属仍通过实体查询确认。原因使用 `route_fence_mismatch` 或 `authority_fenced`。

`worker.recovered` 表示该 Worker 进程代际首次观测到确认的持久实体重挂载。它带同一重挂载的修订、实体、Epoch 和 Trace。每个代际最多产生一次 Worker 标记，后续每个已确认的实体仍有自己的 `authority.persistence.recovered`。无持久实体重挂载的启动只产生 `worker.started`。备用节点接管仍使用独立事件。

续读游标以来源代际为边界。同一代际的每个事件序列严格前进，已消费的事件不可再次出现在后续页。代际变化通过 `generation_changed` 声明，超前游标通过 `cursor_ahead` 声明。连续 Watch 每次回调成功后才更新消费游标。回调中断时，客户端可以传入上一次成功消费的游标重新接入。

### 同 Cell 持久运动的精确事件

持久固定或混合 Tick 的 Worker 可通过 `-management-motion-entities 12,34` 为最多 16 个正整数实体 ID 保留精确的 `entity.state.changed` 原生事件。此设置由 Worker 启动配置控制。Management capability `native-motion-entity-events` 表示当前信源支持按已配置的实体发布该诊断。普通的实体和命令事件、跨 Cell 迁移事件以及 `-management-motion-events` 的 Tick 批次汇总仍使用各自的语义和留存方式。

只在真实事务返回持久 revision 后发布选中实体的前后状态版本、空间 Cell、权威 Cell、Epoch 和 Trace。自主 Tick 的事件不会填入客户端命令 ID。保留使用 Worker 原有的有界诊断事件环，源换代与历史覆盖按已有游标协议处理。浏览器通过 Event Timeline 按实体过滤，可从选中事件进入真实 Tick Trace。

**Exact durable motion capture.** Start a durable fixed- or hybrid-tick Worker with `-management-motion-entities 12,34` to publish acknowledged state changes for those entity IDs. At most 16 IDs can be configured per Worker. The event includes its durable revision, prior state version, spatial and authority Cell, Epoch and retained Trace when tracing is enabled. Normal observation and the separate batch summary can continue independently. [Executable acceptance](../studio/verification-evidence.md#v194-同-cell-真实持久状态事件)

### 共用事件包络

当前事件记录提供 `schemaVersion`、`eventId`、`type`、`eventOrigin`、`eventClass`、`worldId` 和 `spaceId`。可确认读取或产生记录的进程时提供 `instanceId`。流式记录提供 `sourceId`、`sourceGeneration`、`sequence` 和 `timestamp`。事件关联字段只在能核对来源时提供。持久业务回执与操作审计采用精确查询和独立保留，统一识别字段，无流序号。授权审计的类型为 `management.control.operation`，`timestamp` 是 Studio 记录操作意图的时间，兼容成员 `at` 保留同一个值。业务回执未存时间时省略。无法确认事件之间的因果或全局顺序时，消费者使用来源顺序及规范的操作关联。

快照比较形成的 `sample.derived` 事件使用新一次实际 `sampledAt`、该流代际和序号。可用时保留该次样本的 `logicalTick`、`simTimeNs` 和 `topologyVersion`。实体状态版本取自用于差异判断的实体样本，`observed.leave` 使用上一次可见的状态版本。采样记录只提供观察到的变化及范围，产生变化的实际命令、迁移和 Trace 通过原生事件核对。

### 持久业务记录

启用 `command-receipt` 的持久 Worker 可通过 `GET /management/v1/entity/{id}/receipt` 按 World、Space、Entity 和 Command ID 精确读取回执。已存在的回执可携带 `event`，其中 `eventOrigin=persistent.business`、`eventClass=business`、`type=business.command.receipt`。ID 由同一次规范读取的存储集群身份、World、Space、Entity、Command 和保存 revision 绑定。同一存储中的同一回执经不同 Worker 或正常重启读取时，事件 ID 保持。`instanceId` 是读取节点代际，随读取节点改变。持久记录没有存储发生时间，响应省略时间。原生捕获窗口过期后仍可直接核验已保存的回执。响应只给出已有的结果元数据，不暴露输入载荷或内部存储 ID。早期 v1 端点可省略 `event`，缺少回执时返回 `found=false` 且无事件。Studio 在 Entity Inspector 读取，CLI 使用 `wfctl entities receipt`。对外访问保持精确查询，受当前 Management 连接与作用域权限约束。Go 客户端可使用 `Receipt.SameOutcome` 比较规范回执及双方都提供的稳定业务 ID，读取进程代际可变化。

持久 Worker 宣告 `operation-receipt` 时，可在相同精确查询上指定 `operation=schedule` 或 `operation=plan`，仍以 `command` 参数传入公开 ID。普通命令沿用省略 `operation` 的原请求及兼容业务 ID。已保存的调度与计划回执使用 `business.operation.receipt`，载有 `operation` 和 `operationId`。同一实体在各作用域可使用同一文本 ID。调度回执证明入队提交，执行结果由 Timer 事件确认。Studio 实体详情按能力显示选择项。wfctl 使用 `wfctl entities receipt -entity <id> -command <id> -operation schedule`。

## Trace 查询

Worker 同时配置 `-mesh`、本机 `-management-listen` 和 `-management-traces` 后，能力列表包含 `trace-query`。Gateway 同时配置管理监听和 `-management-traces` 后提供等价的 Trace 读取。调用 `GET /management/v1/traces/{traceId}?world=...&space=...&source=...` 可读取指定来源。旧有 `worker` 参数继续支持 Worker 作用域。两种参数只能选其一。关联查询可先使用原生 `/events` 的 `command`、`migration`、`entity` 或 `trace` 过滤条件。Studio 请求还要求当前 `instance`。管理接口保留已有的 loopback 限制。

同一 OpenTelemetry Span 可经 OTLP 导出和本地查询。已有追踪的内部根 Span 采用全采样，受信任的跨 Worker 请求继承父级采样标记。本地进程最多保留最近 4,096 个 Span，且查询只返回近五分钟数据。每个来源每次最多返回 128 个匹配。Span 以纳秒的十进制字符串返回，包含实际父级 ID、操作、节点、HTTP 状态和错误状态。返回不包含通用 Span 属性、请求正文或凭据。HTTP 客户端未获得响应且有真实传输错误时可附带 `transportError`，当前枚举为 `timeout`、`canceled` 和 `transport_error`。该分类独立于 Runtime 持久操作的提交结果。

`sources` 提供每个存储来源的身份、角色、采集时间、保留窗口、覆盖或竞争丢失计数及查询截断标记。进程重启丢失本地缓存。同一 Trace 的部分节点可能未保留结果。来源仍能从内存环确认曾保留该 Trace、且有匹配 Span 超过时间窗口时，会返回 `expired: true`。查询返回在窗口内的 Span。容量覆盖仍通过来源计数报告，无法从计数推定某个 Trace ID 的结果。Studio 按采集来源聚合真实 Gateway 到 Worker 调用链，服务端 Span 可包含静态注册路径，客户端 Span 省略动态请求地址。 单实体操作的 Span 可以携带十进制字符串 `entityId`，对应已有 OTLP 的 `worldfabric.entity.id`。认证通过的 Gateway Span 关联其玩家，跨 Worker 命令、标量移交和持久事务继承当前单实体作用范围。批量 Span 可通过相关原生事件查询实体。旧响应允许省略该字段。 Trace 记录常规 etcd JSON 请求的范围读、读事务和写事务尝试，以及可选原生 gRPC 的读事务和写事务尝试。实际耗时沿用 Span 的起止时间。存储请求的 key、值和地址不会进入 Span 属性，事务条件拒绝仍以 Runtime 的权威结果判断。

### 从原生事件查找 Trace

`GET /management/v1/traces/associations` 接受 `world`、`space` 和一个确切的 `command`、`migration`、`correlation` 或十进制 `entity`。使用 `worker` 指定单一事件来源，`limit` 设置当页最多读取的原生事件。响应包含当前 World、Space、来源、去重的 `traceIds`、原生事件游标 `next`、`more`、`gap`、`overwritten` 与采集时间。通过回传同源的 `generation`、`after`、`dropped` 继续读取。关系来自该源仍保留的原生事件。有关联的 Span 可通过 `GET /management/v1/traces/{trace}` 查询，Span 仍有独立的采样和保留边界。

通过 `trace-associations` 发现该查询。Production 要求 Trace 读取授权。关联响应只包含 Trace ID 和分页元数据，遵守与其他事件读请求相同的源缓冲和查询范围。

```sh
wfctl traces search -runtime http://127.0.0.1:8092 -worker west -command accepted-command
wfctl traces inspect -runtime http://127.0.0.1:8092 -trace "$TRACE_ID"
```

## Worker 拓扑与就绪

查询 `GET /management/v1/topology?world=...&space=...`，适用于宣告 `cluster-topology` 的 Worker。返回当前 Cell 分配版本、来源和采样时间。持久模式使用规范存储中的拓扑，其他 Mesh 模式报告已配置布局。响应同时包含此 Worker 的实例、构建修订、角色和就绪状态。备用 Worker 在登记有效时就绪，正式接管后报告为 Worker。持久活跃 Worker 可附加 `authority` 计数样本，来自已发布的权威工作盘点，并附原始采样时间与对应的拓扑版本。持久 Worker 也可通过 `observedRpc` 返回最近一分钟内选定命令转发和移交 RPC 的成功确认，包含两端进程代际、操作及确认时间。目录注册仍由 `links` 表达，Worker 确认是有界的操作观察。活跃 Worker 的就绪采样使用成员身份和当前发布代际，不触发恢复或权威激活。

Studio 从显式配置的管理端点聚合当前 Worker，并验证最近确认的 Worker 身份和实例代际。端点不可达时仍可报告其他节点的实际状态。对不可达或未配置管理端点的节点，就绪字段缺省。同版本布局冲突时，聚合不返回 Cell 分配。Studio 视口仍使用严格的实例和拓扑一致性约束。持久 Worker 仍是当前成员，但活动拓扑已无该节点的分配时，其 Snapshot 返回该拓扑版本与空投影。仍有分配且冻结的 Worker 继续返回不可用。空投影不用于表达失联、成员身份不匹配或拓扑冲突。适用部署还可以添加 Gateway 与 Coordinator 的独立诊断。Router 和独立网络连通性仍依赖当前部署提供的观测能力。

存储诊断 `GET /management/v1/storage` 可附带 `membership`。Worker 使用已有存储凭据，从同一集群的已响应配置端点发起有界线性一致读取。成员以十进制字符串 ID、启动登记状态及投票角色表达，另附响应端点槽位及采样时刻。成员登记状态与实时可达性各有来源。集群分歧、不可读或超出报告范围时，成员清单缺省。响应省略 etcd 成员名称和任意服务地址。

## Go 进程指标

`/diagnostics` 给出采样时间、来源、作用域、类型和单位。Worker 的 Go 进程指标以 Worker ID 为作用域。进程内 Runtime 以 `hosted-process` 表示整个宿主，其共享进程可能同时运行 Studio 服务。

`runtime.go.cpu.*_seconds` 为 Go Runtime 估计的累积 CPU 类别，Studio 按连续且完整的可用和空闲样本计算忙碌比例。`runtime.go.memory.mapped` 和 `runtime.go.memory.heap_released` 记录 Go 映射及已归还的堆内存。这些指标的测量范围为 Go Runtime。进程诊断还提供实际 Goroutine 数及完成的 GC 周期。

Darwin 和 Linux 的 `runtime.process.cpu.*_seconds` 来自进程 `getrusage`。Studio 对两次同代际测量取差，活跃核数是区间内 CPU 秒除以实时时间。`runtime.process.memory.peak_rss` 为进程历史峰值。Linux 还提供来自 procfs 的当前驻留内存估计 `runtime.process.memory.rss`。同进程运行 Studio 与 Runtime 时两者共享这些指标的测量范围。

`runtime.go.gc.pauses` 是进程启动以来实际暂停时长的分布。桶区间左闭右开，`from`、`to` 和 `count` 使用字符串，边界允许无穷值。相邻原生桶合并为最多 20 个桶，`value` 表示总样本数。缺少测量能力的指标省略。

## Gateway 玩家观测

`gatewayd -management-listen 127.0.0.1:8263 -management-id gateway` 在独立本机监听器启用管理读接口。Query 能力包含事件和指标，世界快照及实体查询使用 Worker。
Gateway 发布 `observer.created`、`observer.resynced`、`observer.closed`、`aoi.enter` 和 `aoi.leave`，作用域为 `player_projection`。首次成功提交已授权观察帧时开立观察，显式离场或空闲失效时关闭。开立和关闭以会话稳定的诊断引用和玩家实体关联，分别带 `first_projection`、`player_left` 或 `idle_timeout` 原因。区域持有与持久实体清理保留各自的事件及查询。事件记录服务端提交的已授权 Profile 投影，带目标与观察者实体 ID、会话内稳定的诊断关联及适用的公开视图版本。首次看到实体才记录 Enter，离开已提交投影时记录 Leave。同一可见集合的重复请求不重复生成 Enter。Gateway 独立提供实际会话统计和 Go 进程指标。

进程内 Studio SLG 场景中的正式 Profile 相机也发布 `player_projection` 观察事件，原因为 `slg_troop_camera`。相机绑定拥有该部队的玩家。成功提交后的可见集合同时服从实际相机位置和 Profile 可见性规则。切换到管理视图后可按实体查询原生进入和离开，并从同一观察引用确认归属。该场景的观察源为本地 Space。

使用 `worldd -management-replica-entities 12,34` 可为最多 16 个明确实体启用区域 Ghost 诊断。能力字段 `regional-replica-events` 表示这一来源已启用。Worker 在真实区域观察持有提交后发布 `ghost.created`、`ghost.updated` 和 `ghost.removed`，负载作用域为 `regional_hold`。同一份持有由多个请求者共用时只有一个副本引用，最后释放后记录移除。返回实际持有和供给 Worker、权威 Cell、Epoch、视图版本和不透明 `replicaRef`。匿名区域缓存、边界持有和玩家投影分别使用各自的语义。

Studio 使用重复的 `-gateway-management` 配置 Gateway 来源。仅合并与主连接匹配的 World 和 Space，并拒绝重复的来源 ID。Gateway 节点的 Connected 表示管理接口可用。指标和事件校验该节点的代际，避免重启前后的采样混合。游戏接口继续使用原会话凭据。

## Coordinator 目录诊断

`coordinatord -management-listen 127.0.0.1:8264 -management-id coordinator` 启用独立本机管理监听。查询 `/topology` 和 `/diagnostics` 可读取真实的目录就绪状态、注册节点、注册数和活动目录授予数。拓扑中的 `directory.registration` 表示 Worker 已向该目录登记。在使用 etcd 管理权威的部署中，规范 Worker 拓扑仍来自持久 Runtime。目录关系与当前 Worker 网络连通和数据面就绪分别展示。

通过 studiod 的 `-coordinator-management` 注册同一 World 和 Space 的 Coordinator。可以为目录进程额外启用 `-management-traces`。已有效配置的 Gateway 与 Coordinator 管理来源共用有界的独立诊断连接。

## 权威存储端点

持久 Worker 可宣告 `storage-status`。查询 `GET /management/v1/storage?world=...&space=...`，读取 Worker 使用的实际已配置 etcd 客户端端点。最多并行查看八个端点，进程内短时复用结果。请求只允许固定的只读状态操作，并沿用该 Worker 的存储连接和凭据。调用方不能传入新的端点。响应以配置槽位标识端点，无端点地址或存储凭据。

可响应的端点报告 etcd 的真实集群 ID、成员 ID、其所报告的 Leader、版本、Learner 和问题数量。探测耗时描述查询状态接口的往返时间。成员未响应时，身份、版本及耗时字段省略，报告标记为部分可用。不同集群 ID 会明确标记为不一致。Studio 显示采样时间和提供该观测的 Worker。端点状态不表达整个 etcd 集群的法定多数或线上业务事务延迟。

同一次 etcd 状态应答可以携带可选的 `dbSizeBytes` 和 `dbInUseBytes`，单位为字节，作为十进制字符串传输，按响应成员分别报告。字段表示数据库文件大小和实际在用的后端页。缺失、不一致或失联时省略。Cluster Explorer 显示原样大小和采样时间。进程 RSS、映射驻留和业务配额采用独立测量。

启用 Worker 管理监听时，`/diagnostics` 独立采集权威写入路径向存储提交事务的耗时。`storage.authority_txn.completed` 统计完成的存储调用，包含比较条件失败的应答。`storage.authority_txn.backend_errors` 统计存储调用返回的错误。`storage.authority_txn.total_duration` 累加耗时，`storage.authority_txn.latest_duration` 表示最近完成的调用。耗时以纳秒计。首次样本前缺省最近耗时。计数随 Worker 重启复位，独立采样，清晰区分事务耗时与端点探测。单次耗时包含存储客户端处理及重试，不包含写前检查或备选诊断读取。


## 受保护的生产监听

Runtime 可显式启用独立 Production Management HTTPS 监听，基于 Bearer 身份、World 范围和角色授权。配置客户端 CA 后拒绝缺少可信客户端证书的连接。CLI 支持独立 TLS 信任、客户端证书和凭据文件。

协议返回 401（`unauthenticated`）、403（`permission_denied`）、429（`rate_limited`）和超长请求限制。已授权客户端通过 `/capabilities` 查看服务端实际公布的可用查询。 [配置和审计边界](../studio/security.md)

### 取消暂存拓扑变更

显式启用控制的受保护持久 Worker 提供 `POST /management/v1/control?world=...&space=...&instance=...`。已获操作授权的客户端可在 `capabilities.control` 中发现 `cancel-topology`。请求为 `application/json`，需要明确的当前实例及相同的 `changeId` 和 `confirmChangeId`。

```json
{"action":"cancel-topology","changeId":"planned-split","confirmChangeId":"planned-split"}
```

操作仅支持非 Sticky 的持久暂存拓扑变更。Runtime 按原有持久拓扑协议释放保留并保存取消回执。改动已写入规范权威记录时返回 409（`conflict`），找不到变更返回 404（`not_found`）。调用方在传输结果未知时可用同一 ChangeID 重试。成功返回对应实例、World、Space、操作、变更 ID 和 `outcome: "canceled"`。当前接口范围见 [部署权限](../studio/security.md)。

正式 Sticky Worker 可宣告受控动作 `offload-authority`。`POST /management/v1/control/authority-offload?world=...&space=...&instance=...` 只在显式允许写入的 Production mTLS 监听器面向获得该动作授权的 Operator 或 Administrator。请求带 `migrationId` 和 `entityId`、`sourceEpoch`、`targetWorker`、`targetCell`，并在 `confirm` 对象中重复四项目标字段。实体 ID 和 Epoch 使用十进制字符串。目的 Worker 和 Cell 必须与规范拓扑匹配。

此动作使用现有 Runtime Sticky 权威迁移和围栏。成功及中止均返回规范的终态收据，包含原迁移 ID、原生事件使用的 `runtimeMigrationId`、`outcome`、实际目标 Epoch、几何版本及持久 revision。中止时保持原实体的规范权威。相同请求重读同一终态，改变同一迁移 ID 的参数或使用旧 Epoch 发起新迁移返回冲突。直接审计保留主体、实例、目标、预期 Epoch、动作 ID 摘要和实际结局。无权限的动作不出现在能力列表。

### 准入持久 Worker

获得独立 `admit-worker` 权限的客户端可在支持动态成员的持久 Worker 上调用 `POST /management/v1/control/node-admission?world=...&space=...&instance=...`。请求体指定待预留的 Worker、Cell、可选故障域和审计请求 ID。确认对象须与整个目标相同。

```json
{
  "workerId": "new-worker",
  "cellId": "spare-cell",
  "zone": "zone-a",
  "requestId": "maintenance-42",
  "confirm": {"workerId": "new-worker", "cellId": "spare-cell", "zone": "zone-a"}
}
```

Runtime 使用成员和拓扑围栏持久预留该 Worker ID。相同的 Worker、Cell 与故障域可重复查询预留结果。已经退役的 Worker、配置已有的 Worker 或同 ID 的其他预留返回冲突。成功回执携带请求的实例、World、Space、目标、请求 ID 和 `outcome: "admitted"`。预留成功后可以按部署流程启动 Worker。激活 Cell 或发布拓扑须走独立的 Runtime 操作。

### 退役持久 Worker

获得独立 `retire-worker` 权限的客户端可在支持动态成员的持久 Worker 上调用 `POST /management/v1/control/node-retirement?world=...&space=...&instance=...`。退役永久围栏该 Worker ID。先移出活动拓扑并等待 Worker 脱离成员，再提交与目标相同的确认 ID。

```json
{"workerId":"new-worker","confirmWorkerId":"new-worker","requestId":"retirement-42"}
```

成功返回实例、World、Space、Worker ID、原 Cell、可选故障域、请求 ID 和 `outcome: "retired"`。完全相同的请求可复查持久结果。未知 Worker 返回 404，仍在活动拓扑或仍连接的 Worker 返回 409。固定 Sticky 布局不宣告该能力。

### 排空持久 Worker

非 Sticky 持久 Worker 可在已授权 Production mTLS 连接上宣告 `drain-worker`。使用 `POST /management/v1/control/node-drain?world=...&space=...&instance=...`，并提交显式拓扑版本、源 Worker 和 Cell、目的 Worker 和 Cell、请求 ID 以及与目标一致的确认对象。

```json
{
  "expectedVersion": "1",
  "sourceWorker": "west",
  "sourceCell": "west",
  "targetWorker": "east",
  "targetCell": "east",
  "requestId": "maintenance-42",
  "confirm": {
    "expectedVersion": "1",
    "sourceWorker": "west",
    "sourceCell": "west",
    "targetWorker": "east",
    "targetCell": "east"
  }
}
```

源和目的 Cell 须共享完整边界，且分别由指定的 Worker 持有。操作按现有暂存合并协议迁移实体权威和持久工作，发布目标拓扑并保留源进程供后续维护。拓扑版本变化、Worker 不匹配及并发变更可返回 409。失去响应后用相同请求复查。成功回执包含 `outcome: "drained"`、新拓扑版本和关联原生事件的 `changeId`。非持久和 Sticky 模式不宣告该能力。版本字段使用十进制字符串。

在支持的 Worker 上，获得诊断权限的客户端可查询 `GET /management/v1/control/topology?world=...&space=...&instance=...`。能力名称为 `topology-progress`。响应报告当前待处理变更、正式阶段、预期拓扑版本、已处理记录数和开始时间。没有待处理变更时返回 404。观察结果会随 Runtime 推进变化，取消仍由命令路径重新验证。

原生事件分页和续读支持精确的 `correlation` 过滤。值与响应中的 `correlationId` 一致。移交事件沿用已有 Runtime 迁移标识作为关联值。Studio 可根据获准来源的原生事件查询相关 Trace 和实体。独立 CLI 使用 `wfctl events watch -correlation <id>`。

Trace 查询的可选 `analysis` 字段包含实际父 Span 支持的关键路径估计、根 Span 长度、有效覆盖纳秒数和可定位的 Span ID。算法从父区间扣除子区间并集，再选取覆盖时长最高且互不重叠的子路径。重叠、时间落在父区间外、来源失联、容量覆盖及缺失因果分别标记。该估计描述采集到的墙钟区间，不能证明异步任务是否阻塞上游。独立来源的缺失远端父项可在 Studio 聚合后补全。

可选的 Span `links` 返回实际 OpenTelemetry Trace ID 和 Span ID。Gateway 在正式接入或领取会话时保存已采样的接入关联。随后同一会话的观测投影 Span 链接到接入，原生 AOI 事件关联当前投影 Span。Studio 可以跳转到该 Trace。链接不改变同步父子关系，关键路径估计只使用已知父区间。

### 移除持久实体

持久 Worker 可在已授权 Production mTLS 连接上宣告 `despawn-entity`。提交 `POST /management/v1/control/entity-despawn?world=...&space=...&instance=...`。从实体详情读取准确的 Entity ID、权威 Worker、权威 Cell、Epoch 和 State Version，向当前权威 Worker 提交。请求中的 `confirm` 必须与这五项完全一致。

```json
{
  "entityId": "21",
  "workerId": "east",
  "cellId": "east",
  "expectedEpoch": "2",
  "expectedVersion": "7",
  "requestId": "isolated-removal-21",
  "confirm": {
    "entityId": "21",
    "workerId": "east",
    "cellId": "east",
    "expectedEpoch": "2",
    "expectedVersion": "7"
  }
}
```

Runtime 使用正式持久 Despawn 事务写入 tombstone、清理该实体的未执行定时器并提交独立回执。回执包含确认的原目标和十进制字符串 `revision`，`outcome` 为 `despawned`。同一实体、同一请求 ID 和完整目标重试会获得同一 revision。已提交的请求可在 Worker 重启后用新实例范围重试。同实体重用请求 ID 后改变确认目标、使用过期 Epoch、过期 State Version 或错误 Worker 时返回 409。成功后正式实体查询返回 404。玩家命令回执与管理请求 ID 分开存储。

```sh
wfctl admin despawn-entity -runtime https://127.0.0.1:8443 \
  -token-file operator.token -ca-file server-ca.pem -client-cert-file operator.pem \
  -client-key-file operator-key.pem -world example -space overworld -instance runtime-instance \
  -request-id isolated-removal-21 -entity 21 -worker east -cell east \
  -expected-epoch 2 -expected-version 7 -confirm 21/east/east/2/7
```

Production Studio 可从 World Administration 检查该实体并确认移除，操作历史保留准确目标和持久 revision。授权详见 [生产安全](../studio/security.md#studio-的管理工作空间)。

For durable runtimes, the `despawn-entity` permission applies the existing authoritative despawn to one confirmed entity. It requires the current Worker, Cell, Epoch and state version. The tombstone, pending timer cancellation and operation receipt are committed through the Runtime. Retrying the exact request returns the same commit revision.

### Runtime 服务端连接字节

启用 Management 或 Ops 监听时，Mesh Worker、Gateway 和 Coordinator 报告 `runtime.service.socket.received_bytes` 与 `runtime.service.socket.sent_bytes`。两项均为该进程已接收的 Runtime 服务端 TCP 连接上的累计字节，包含 HTTP 协议字节和启用时的 TLS 记录。单独的 Management、Ops 监听以及 Runtime 发起的客户端连接使用自己的传输层。数据来源为 `net.service_listener`，单位为 `byte`。Studio 使用同一进程代际相邻的有效计数和真实采样间隔计算 `service.socket.receive_rate` 与 `service.socket.send_rate`，单位为 `byte/second`。未配置采样时省略指标。

macOS 启用 cgo 的构建从本进程的 `proc_pidinfo(PROC_PIDTASKINFO)` 提供当前 RSS，来源为 `os.libproc.taskinfo`。Linux 的来源为 `os.procfs.statm`。当前与峰值 RSS 各保留一条独立的字节指标，后者仍通过 `getrusage` 提供。macOS 纯 Go 构建保留峰值指标。

Cluster Topology 节点可选 `routingMode` 用于呈现实际部署的嵌入式职责。Worker 的 `entity-authority` 使用实体权威解析，接入 Mesh 的 Gateway 使用 `mesh-ingress`。Gateway 的独立 Topology 响应包含当前进程代际和构建版本，其下游 Worker 就绪状态由对应 Worker 报告。实际确认的 Worker RPC 仍通过 `observedRpc` 输出。

Mesh Gateway 的 `ingressHealth` 统计从该进程到已配置服务入口的 `GET /healthz` 可达性，最多并行探测 16 个入口，复用同一秒内的结果。响应包括配置数、探测数、HTTP 200 数和原始采样时间。探测使用配置好的地址，禁止跟随重定向。Worker 的权威 Readiness 继续来自各自的 Management Topology，Coordinator 报告自身目录就绪状态。

`worldd -management-events=false` 可在保留 Management 检查与诊断时关闭原生事件采集，适用于独立进程内 World 和持久 Worker。默认开启。关闭后能力中省略原生事件访问，事件查询返回 `unsupported`。Worker 的 `-management-motion-events` 依赖原生事件；`-management-traces` 控制独立的本地 Trace 保留。 [采集开销对照](../studio/verification-evidence.md#v145-原生事件和-trace-同负载对照)

持久 Sticky 权威卸载的阶段、目标激活及通知失败可带 `payload.authorityOnly: true`。该字段从规范迁移意图生成，表示变更权威且保持实体位置，原有 MigrationID 与 CorrelationID 保留。 [真实验收](../studio/verification-evidence.md#v148-sticky-权威卸载)

### 发布审阅后的拓扑方案

具备暂存布局协议的非 Sticky 持久 Worker，及启用动态几何的持久 Sticky Worker，可通过 `POST /management/v1/control/topology-apply` 发布几何变更。使用已有的 Production mTLS、显式 `-management-control` 及主体的 `apply-topology` 授权。查询包含准确的 `world`、`space`、`instance`。请求体包含两个完全相同的对象 `plan` 和 `confirm`。每个对象如下。

```json
{
  "changeId": "split-west",
  "expectedVersion": "7",
  "assignments": [
    {"worker": "west", "cell": "west", "bounds": {"Min":{"X":-16,"Y":-8},"Max":{"X":-4,"Y":8}}},
    {"worker": "middle", "cell": "middle", "bounds": {"Min":{"X":-4,"Y":-8},"Max":{"X":0,"Y":8}}},
    {"worker": "east", "cell": "east", "bounds": {"Min":{"X":0,"Y":-8},"Max":{"X":16,"Y":8}}}
  ]
}
```

版本为十进制字符串，`assignments` 包含变更后的完整布局，每项可携带 `zone`。示例依赖对应世界边界与已登记的节点及 Cell。Runtime 仍以成员资格、有效布局、当前版本、既有持久过渡和权威围栏决定是否可提交。已完成返回 `outcome=published`、变更 ID 和规范的新拓扑版本。相同方案与变更 ID 可复查原始结果。遇到请求中断或超时，可先读当前拓扑与进度，再在当前实例范围重试同一方案。非 Sticky 暂存进度可使用 `topology-progress` 查询。Sticky 已绑定权威使用 Runtime 原有的原子几何协议，实体跨空间 Cell 后仍维持该协议中的 Sticky 权威。仅固定几何的 Sticky 运行模式不声明发布能力。浏览器与 CLI 均提供明确确认。

```sh
wfctl admin apply-topology -runtime "$WF_MANAGEMENT_ORIGIN" \
  -ca-file "$WF_MANAGEMENT_CA" -client-cert-file "$WF_MANAGEMENT_CERT" \
  -client-key-file "$WF_MANAGEMENT_KEY" -token-file "$WF_MANAGEMENT_TOKEN_FILE" \
  -world "$WF_WORLD" -space "$WF_SPACE" -instance "$WF_INSTANCE" \
  -plan reviewed-topology.json -confirm-plan reviewed-topology.json
```

[真实持久拓扑发布验收](../studio/verification-evidence.md#v244-正式拓扑发布和持久回执)

### 替换暂存拓扑目的节点

支持非 Sticky 持久 Worker 的 Production Management。操作名为 `retarget-topology`，请求路径为 `POST /management/v1/control/topology-retarget`。查询必须传入实际 `world`、`space` 和 `instance`。请求含 `changeId`、`failedWorker` 和 `replacementWorker`。在 `confirm` 中复述同一组字段。

持久拓扑协议检查原目的成员已经失效、替换成员当前有效且位于同一 Cell。进度推进和最终几何发布仍由原事务恢复器完成。收到 `retargeted` 时，替换已经记录或由同一历史请求回执确认。最终发布结果在实际拓扑和原生 `topology.geometry.published` 事件中查询。原方案 ID 保持可重试。未获动作授权返回 403。活跃原成员和不同 Cell 目标返回冲突。

```sh
wfctl admin retarget-topology -runtime "$WF_MANAGEMENT_ORIGIN" \
  -ca-file "$WF_MANAGEMENT_CA" -client-cert-file "$WF_MANAGEMENT_CERT" \
  -client-key-file "$WF_MANAGEMENT_KEY" -token-file "$WF_MANAGEMENT_TOKEN_FILE" \
  -world "$WF_WORLD" -space "$WF_SPACE" -instance "$WF_INSTANCE" \
  -change-id "$WF_CHANGE" -failed-worker "$WF_FAILED_WORKER" -replacement-worker "$WF_REPLACEMENT_WORKER" \
  -confirm-change-id "$WF_CHANGE" -confirm-failed-worker "$WF_FAILED_WORKER" \
  -confirm-replacement-worker "$WF_REPLACEMENT_WORKER"
```

## Spatial tiles

`GET /management/v1/spatial/tiles?world=W&space=S&level=4&x=0&y=0&width=16&height=16`

Discovers support through the `spatial-tiles` query and the Space's `spatialTileDepth`. World and Space are required. The default window is the root tile covering the Space. Each request returns up to 256 complete tiles at one level in row-major order. Counts are exact for an enabled single-process Space and its requested tile window. Replicas remain separate. `logicalCount` on the envelope covers the entire Space. Counts and revisions use decimal JSON strings. The response includes the instance, World, Space, Bounds, topology version, sample time and coverage. Revisions are scoped to the selected instance and Space. Requests support the standard instance fence, timeout and cancellation. Protected listeners require diagnostics permission and the principal's World / Space access.

Worker listeners can enable this endpoint with `spatial_tile_depth`. Discovery uses `worker-spatial-tiles`. Pass `worker=W` to select a Worker publication. It returns `coverage: worker`, `consistency: worker-publication`, `projectedCount`, and one Worker source with its instance, publication sequence, tile revision and sample time. An empty Worker publication omits the zero `projectedCount`; it includes no logical World total.

WorldFabric Studio exposes fixed-ownership Mesh aggregation through its scoped proxy. The reusable `v1.MergeFixedWorkerTiles` function combines independently sampled, disjoint Worker publications. `coverage: partial` returns the sum of observed sources and their names plus the missing Workers. `sampledAt` is the earliest source-reported sample time. The aggregate revision identifies a set of source revisions. Durable Workers still supply independent projection pages for per-Worker inspection.

### Committed durable Space tiles

Run one durable Worker with `-management-committed-tiles`, a configured `spatial_tile_depth` and its normal Management listener. Discover the `committed-spatial-tiles` query and pass `view=committed` to the finite or streaming endpoint. The CLI equivalent is `wfctl worlds overview -committed`; use `worlds tiles` for a bounded window and `worlds observe` for NDJSON. This view is scoped to a configured World and Space and cannot be combined with a Worker filter.

Discover `committed-authority-spatial-tiles` to use `view=committed&authority=east`. The response echoes `authorityNode`, and both the Space and tile logical counts include only records whose committed authority is that node. A zero result means no committed records matched at that revision. The provider can be a different Worker. The filter applies to finite windows, coordinate pages and NDJSON subscriptions. Use `wfctl worlds overview -authority east` or add the same flag to `worlds tiles` and `worlds observe`. This flag selects the committed view and cannot be combined with Worker or kind filtering. The filter keeps the same diagnostics permission and World / Space restrictions.

Discover `committed-spatial-tile-movers` for `view=committed&population=committed-movers`. Finite tiles, region reads, and NDJSON count live logical entities with nonzero effective committed velocity. The Space and tile counts use one storage revision, including position resolved from compact motion and excluding Ghost replicas. Routes without a stored velocity do not contribute. This population cannot be combined with Worker, kind, authority, or grouping selectors. Use `wfctl worlds overview -population committed-movers`, or the same flag with `worlds tiles` or `worlds observe`. The normal scoped diagnostics permission applies.

For durable EventDriven Workers, `committed-spatial-tile-plan-movers` provides `view=committed&population=committed-position-movers`. It counts each live target with a queued position command once at its effective committed position. The sample uses one storage revision across finite tiles, region reads and NDJSON. Use `wfctl worlds overview -population committed-position-movers`. The established diagnostics permissions and query limits apply.

If discovery includes `spatial-authority-counts`, `view=committed&group=authority` also returns the Space-wide `authorityCounts` array in the same sample. Each entry carries a `nodeId` and a decimal `count`. The values sum to `logicalCount`, with an empty array for an empty Space. The groups cover the Space independently of the tile window. This grouping applies to unfiltered committed reads only. It is available on finite, region and stream reads, with a bound of 512 configured authority nodes.

If discovery includes `spatial-region-authority-counts`, use `view=committed&group=region-authority` for finite windows. The response sets `authorityCountsScope` to `tile-window`. The groups are counted over the complete tiles in the returned page at its sampled storage revision. An empty array means zero committed entities in that window. `logicalCount` still covers the unfiltered Space. Product cost is bounded by 8,192 authority-by-tile reads and the existing page and node limits. This grouping is unavailable on the watch endpoint. It can be used with the bounded region query and `wfctl worlds tiles -group-region-authority`. With a validated Cell layout, the same sample also returns `spatialWorkerCounts.workers`, grouped by the configured owner of each entity’s physical Cell. With sticky authority these populations can differ.

When discovery includes `spatial-region-timer-counts`, a finite `view=committed&group=region-timers` tile or region query returns `regionalPersistentTimers` as a decimal string. The number counts committed pending timers on live target entities located in the returned tiles at the sampled revision. It may exceed the logical entity count. This grouping requires diagnostics access and is unavailable on the watch endpoint.



If discovery includes `spatial-cell-counts`, a finite unfiltered committed root request accepts `view=committed&group=cell`. The optional `cellPopulations` list on the World Overview and requested list on the grouped root include the entire configured Cell roster within a limit of 64 Cells. Each row contains `cellId`, `spatialCount` and `authorityCount`. Both decimal-string count columns sum independently to the root `logicalCount`. Spatial counts follow effective positions, while authority counts follow committed placement. Target preparation and Ghost replicas contribute zero. Grouping is available on the finite root and uses the same diagnostic permission and scope restrictions. Unsupported grouping returns the standard unsupported error. World Overview still supports the total when the group is unavailable.

受支持的本地和持久 Space 可在世界概览提供空间与权威 Cell 的独立计数。持久分组使用同一实际存储修订。客户可通过 Management Go Client 的 `WorldOverview` 或 `TileQuery.GroupCells`，以及 `wfctl worlds overview -all-spaces` 读取实际 JSON。

A response with `consistency: committed-authority` represents one committed storage revision. `revision` carries the storage revision and `storageClusterId` identifies its lineage. Both use decimal JSON strings. `coverage: complete` describes the committed Space records. The named source identifies the process that materialized them. Worker availability and simulation progress have separate status. The Studio Mesh connection uses this view for full Space aggregation when offered by a configured source.

The sample includes effective positions from compact motion pages at the same revision. The sampler processes at most 1,048,576 durable records, including tombstones. It uses bounded refreshes and can report unavailable during a freeze, rebuild or storage outage. Its observation timestamp is the start of the sample. See [ADR-021](../studio/decisions/ADR-021-durable-authority-spatial-tiles.md) for resource limits and deployment behavior.

The committed materializer reports per-Worker counters `spatial.tiles.committed.cache_hits` and `spatial.tiles.committed.cache_misses`. A hit serves a usable retained sample. A miss waits for a refresh and can ultimately return an error. Invalid queries are rejected before either counter. The optional gauge `spatial.tiles.committed.materialization_delay` measures nanoseconds from reading a source sample to making that sample available. The optional `spatial.tiles.committed.revision_lag` gauge reports the latest validated Store revision selected by this materializer minus the published revision in the same lineage. It is measured in revisions and can include other writes in that Store. Zero means the materializer has caught up to its latest observed revision. A Worker without a usable publication omits both gauges. An incremental materializer also exposes `spatial.tiles.committed.last_changed_leaves`, the distinct leaf tiles affected by its latest change to placement, kind, or authority counts. The metric timestamp identifies the publication of that change. Cold reads and full rebuilds have no incremental leaf sample. Production diagnostics retain the existing scope and permission checks.

持久化物化提供各 Worker 的缓存命中、缺失及物化延迟。缺失表示首读无法使用保留样本。延迟从源采样开始计至样本可用，单位为纳秒。可用样本缺失时不返回延迟。

Single-process Space configurations can opt into synchronous index timing with `SpaceConfig.SpatialTileTiming`. The standalone managed example accepts `-management-tile-update-timing`. The resulting per-Space counters are `spatial.tiles.maintenance.operations` and `spatial.tiles.maintenance.elapsed`, in operations and nanoseconds. One operation measures one successful index update group. The metrics are absent for Spaces with timing disabled.

For a region request, `spatial-tile-zoom` permits `zoom` in place of `level`. The positive finite hint is CSS pixels per world unit. The server chooses a level targeting at least 24 pixels on the shorter tile edge, clamped to the Space's current available depth. The response includes the selected `level` and supported `tileDepth`. Keep the hint, bounds and topology fixed when following `next`. Use `wfctl worlds tiles -bounds ... -zoom .5`. Fixed-window NDJSON uses an explicit level.

### Spatial tile subscriptions

`GET /management/v1/spatial/tiles/watch` accepts the same window and instance parameters. Discover it through `spatial-tile-stream`. Studio offers the same frames at `/studio/v1/spatial/tiles/watch`, scoped to the selected connection. Protected subscriptions require diagnostics permission.

The response is NDJSON. Each frame contains `type`, `streamId`, decimal `sequence` and `page`. The first frame has sequence 1 and a complete tile window. A `delta` adds a decimal `base` equal to the previous sequence. Its tile array contains absolute replacements in row-major order, including counts that became zero. Its page-level metadata covers the full window and source sample, even when the tile array is empty. Topology or geometry changes require a full snapshot. A new Runtime instance ends a pinned subscription. Open a fresh stream after disconnect or a rejected sequence and apply its first snapshot.

The server samples at most once per second per stream and keeps no replay history. It allows four concurrent streams per Management listener or Studio endpoint, with at most two per protected principal. Each page is limited to 256 tiles, each frame to 2 MiB, each read and write to two seconds, and each stream to 90 seconds. Cancellation releases the slot. Existing finite reads remain available.

Use Go `Client.WatchSpatialTiles` for validated wire frames and reconstructed pages. To request a finite NDJSON sample from the CLI:

```bash
wfctl worlds observe -runtime http://127.0.0.1:17001 -level 4 -tiles-wide 16 -tiles-high 16 -frames 2 -timeout 5s
```

See [spatial aggregation](../studio/interactive-world-observation/spatial-aggregation.md).

## Debug observer inspection

`GET /management/v1/observers/debug?world=W&space=S` lists active Runtime Debug Observer IDs. Add `observer=ID` to request the defaults, effective configuration, configuration revision, anchor and last sampled membership of a specific observer. Discovery uses `debug-observers` and the Space's `debugObservers` flag. The endpoint reads the last committed sample with its timestamp. IDs and revisions are decimal JSON strings. The protected listener requires the diagnostics permission and World / Space access. The endpoint exposes temporary Debug Observers owned by the selected Runtime or Mesh Gateway. A managed cursor also includes its lease deadline.

### Enabled Debug Observer density

Use `GET /management/v1/observers/debug?world=W&space=S&density=true` when discovery advertises `debug-observer-density`. It returns the current topology revision, up to 64 configured Cells and retained sample timestamps. The per-Cell counts plus `unassigned` sum to `total`. Only active enabled Debug Observer centers contribute. Do not combine this mode with an Observer ID, a target, or a comparison. Existing diagnostics and scope restrictions apply.

本地 Runtime 可查询已启用 Debug Observer 的独立保留中心。返回当前拓扑和各中心采样时间，并单列世界外中心。生产调用仍受诊断与 World、Space、实例权限约束。独立 Gateway 可通过实际 Mesh 路由拓扑定位其保留 Debug Observer 中心。Studio 配置 Gateway 作为依赖诊断源后可按源选择图层，每份报告归属指定 Gateway 实例。

### Compare retained Runtime samples

Backends advertising `debug-observer-comparison` accept two to four distinct decimal IDs as repeated `compare` arguments on the inspection endpoint. For example, call `GET /management/v1/observers/debug?instance=I&world=W&space=S&compare=1&compare=2`. Comparison and single-observer inspection are mutually exclusive. The existing diagnostics permission and instance, World and Space limits apply.

`comparison.consistency` is `retained-observer-samples`. `oldestSampleAt` and `newestSampleAt` cover the independently retained samples. `sharedMembers` is their intersection, and each row's `difference` contains that row's member IDs outside the intersection. Rows follow request order. If any observer closes or its lease expires, the endpoint returns `not_found` for the whole request. Reading a comparison leaves the underlying samples unchanged.

Each observer can include `diagnostics.membershipWindow` with the two actual sample times and membership enter/leave counts. The first sample has no window. Resync baselines do not add synthetic membership changes to those counts. `samplingDurationNs` is a decimal-string elapsed time for the Runtime sample, including membership reconciliation. `memberSource` reports `logical-entity-index` for these local Debug Observers. The Mesh Gateway uses `mesh-public-runtime-query` for authorized public Runtime region samples. Both sources provide sample elapsed time. A per-observer network metric is unavailable for these diagnostic cursors.

### Inspect native Debug Observer history

A Space advertising Debug Observers can expose `debug-observer-events` when its native journal is enabled. Use `debugObserver=ID` with `/management/v1/events` or `/management/v1/events/watch`. The filter selects one local Debug Observer in the requested instance, World and Space. The diagnostics permission is required on protected direct and Studio routes. The same event paging, resume cursor and gap semantics apply.

In this scoped read, `observer.configuration.changed` includes `previousConfiguration`, `effectiveConfiguration`, `previouslyOverridden` and `overridden` alongside the accepted `configurationRevision`. The values come from the Runtime's accepted transition. A rejected operation reports its reason and the current revision. Unscoped event reads retain their existing payload. History is bounded by the Runtime journal and can include a closed Observer until those entries expire.

## Debug observer control

`POST /management/v1/observers/debug/control?instance=I&world=W&space=S` accepts a bounded JSON command. A listener serving a Runtime that opts in to managed Debug Observers exposes the `debug-observer` action only after explicit server enablement and a matching World and role grant over mTLS. For the standalone `worldd` example, use `-management-control -management-debug-observer-control` with the production TLS and access options. An Operator or Administrator entry must name `debug-observer` in its allowed control list.

| Action | Fields beyond `action` | Runtime behavior |
|---|---|---|
| `create` | `requestId`, `target` or `position`, `configuration` | Starts one five-minute diagnostic lease. Retrying identical inputs returns the same active observer. |
| `configure` | `id`, `expectedRevision`, `configuration` | Applies the complete override and returns actual membership changes. |
| `reset` | `id`, `expectedRevision` | Restores the observer's creation defaults. |
| `resync` | `id` | Reconciles a fresh membership snapshot with its current configuration. |
| `remove` | `id`, `expectedRevision` | Closes the diagnostic observer and releases its quota. |

IDs and revisions are decimal JSON strings. Leases belong to a single Runtime instance and Space. Operations on a stale revision return `conflict`. The creation key is retained for the active lease. A conflicting retry returns `conflict`. Readers and writers use the existing Management authorization, resource budgets and audit. This interface uses the Management inspection policy for temporary diagnostic observers. Player visibility continues to be managed through the game Profile.

A Mesh `gatewayd` additionally requires `-management-debug-observer-max-extent`. This budget limits the radius or either rectangle half-extent including hysteresis. The same observer actions and `wfctl observers` commands apply. An entity anchor can follow authority across Workers on resampling. The host retains the last successful complete region sample. Data is sampled across the Mesh, and lease state ends on Gateway shutdown.

启用跨 Worker 调试观察时，在 Mesh Gateway 的生产 mTLS Management 配置中显式授权 `debug-observer`，并设置 `-management-debug-observer-max-extent`。预算包含迟滞，租约有效期为五分钟并绑定进程、World 和 Space。重采样使用真实 Runtime，目标实体迁移后跟随新权威。观察者状态随 Gateway 生命周期回收。

Production Studio can discover Observer reads from trusted `observerGateways` configured on a connection. Use authenticated Management client settings for the Gateway and a diagnostics credential. Studio selects the Gateway by node ID and process instance in the same World and Space. The Studio bridge grants reads to diagnostics principals. To enable temporary Debug Observer writes through Studio, configure a separate Gateway control token, a Studio certificate grant, and a private audit file. See the [Production Studio configuration](../studio/interactive-world-observation/observer-configuration.md#production-studio).

Production Studio 可通过单个连接的 `observerGateways` 发现受信任的 mTLS Gateway。只读连接使用受限诊断凭据，按 World、Space、Gateway 节点和进程代际绑定。Viewer 不获得受保护的观察数据。显式授权 Studio 后，临时调试租约写入仍使用 Gateway 的正式 Management 接口。

A backend advertising `debug-observer-periodic` accepts optional `configuration.updateIntervalMs`. Omission or zero selects manual sampling. Values from 250 to 5000 are accepted as whole milliseconds. The effective configuration and scoped native history include the accepted nonzero interval. The management lease registry schedules the same Runtime sampler after the previous sample finishes. Four continuously sampled leases are allowed per registry. Each scheduled read has at most 180 ms and cannot outlive its lease. An unsuccessful read preserves the last successful sample and its timestamp. Disabling, removing or expiring the lease stops future reads. These reads never renew leases. Changes use the same revision check and control rules as geometry edits.

A managed periodic Observer can include `sampling`. It reports `scheduled`, `succeeded`, `timed_out` or `unavailable`. When present, `lastAttemptAt` is the completion time of the last reported attempt. The Observer's `sampledAt` still refers to the last successfully retained membership. A failed attempt does not advance the sampled time or configuration revision. Older clients may ignore the optional field.

For CLI examples and Studio operation, see [Runtime Debug Observer](../studio/interactive-world-observation/observer-configuration.md).

## Player Observer configuration

`GET /management/v1/observers/player?instance=I&world=W&space=S&entity=ID` returns the joined player's actual Profile defaults, field overrides, effective configuration and revision. Discover support through `player-observer` and the Space's `playerObservers` flag. Protected reads require diagnostics permission. The result identifies the instance, World, Space and player entity. Credentials and diagnostics visibility follow the configured scope.

`POST /management/v1/observers/player/control?instance=I&world=W&space=S` accepts the following commands.

```json
{"action":"configure","entityId":"1","expectedRevision":"1","override":{"radius":12,"hysteresis":0,"maxEntities":32}}
```

```json
{"action":"reset","entityId":"1","expectedRevision":"2"}
```

Omitted fields in `configure` inherit Profile defaults. This command replaces the existing override. `reset` removes every override. Entity IDs and revisions are decimal JSON strings. A semantic no-op retains the current revision. An outdated revision returns `conflict`. The limited Profile rejects values outside its bounds and continues to enforce its existing visibility rules. Success returns the effective configuration accepted by the Runtime. It applies to future observation samples, and a sample already in progress may complete with its original revision.

An authorized listener advertising `playerObserverRequestRetries: true` accepts an optional `requestId` on either command. Values contain 1–64 ASCII letters, digits, hyphens or underscores. During the same player session, repeating the most recent tagged request with the same original revision and override recovers its configuration with `replayed: true`, without advancing the revision or publishing another configuration change. Reusing that key with a different request returns `conflict`. A newer configuration invalidates the previous receipt. The Profile holds one receipt per player, and a new player session starts without one. Authorization, scope checks and request admission apply on each attempt. Legacy commands can omit the field and keep revision-only behavior.

`playerObserverRequestRetries: true` 表示已获写权限的调用方可在 `configure` 或 `reset` 中提供可选 `requestId`。在当前玩家会话中，重复最近一次已标识的相同请求会收到 `replayed: true` 和已经接受的配置。每次重试均检查实例、作用域、权限和请求额度。提交更新的配置后，上一份凭据不可用于恢复旧写入。

The direct Management listener requires a Runtime host to register an opt-in Profile in the relevant Space. It additionally requires production mTLS, `-management-control`, `-management-player-observer-control` and an explicit `configure-player-observer` grant for an Operator or Administrator. The Runtime host must bind the Profile before starting the Management listener. An unconfigured production listener remains read-only. The Studio Sandbox and explicitly authorized production Gateway connections can edit the same player configuration. Debug Observer control has a separate grant.

`gatewayd` 可通过上述生产 mTLS 授权启用同一控制接口，并要求 `-management-player-observer-max-outer-radius` 为有限且容纳当前 Profile 默认外圈的显式上限。成员数使用 `-max-visible` 的约束。覆盖留在当前托管玩家的 Gateway 会话，支持同会话跨 Worker 权威迁移。下次真实游戏观察采用生效修订，配置操作本身不触发投影。

`gatewayd` opts into the same production mTLS operation with the two control flags and an explicit finite `-management-player-observer-max-outer-radius` that includes the Profile default exit radius. The session's `-max-visible` caps the member limit. An override stays with its hosting Gateway session across Worker authority migration. The next gameplay observation uses the accepted revision. Scoped native history records configuration changes and policy rejections, with traces available to independently authorized readers.

The entity-relative, circular MMO Observer keeps its revision and override for the lifetime of the joined player or Gateway session. The optional `configuration.samplingMode: "on-request"` identifies sampling on the next gameplay observation or resync. A Management read returns the available retained membership and does not initiate gameplay sampling. Older responses may omit this field. Use a separate Debug Observer for bounded periodic sampling in MMO or SLG. See [Player Observer configuration](../studio/interactive-world-observation/observer-configuration.md#玩家-observer).

MMO 玩家观察通过真实游戏观察或重同步触发。`configuration.samplingMode` 为可选字段，`on-request` 表示按游戏请求采样。Management 查询读取已留存的成员。旧响应可省略此字段。SLG 使用独立 Debug Observer，支持在租约预算内配置周期采样。

### Production Studio Player Observer control

Studio can forward the existing v1 Player Observer control to an explicitly configured Gateway after separate mTLS principal authorization. The Studio endpoint requires `X-WorldFabric-Confirm-Player-Observer` with `sourceInstance/action/entityId/expectedRevision` and returns the effective Runtime configuration. The independent Gateway Management contract and its revision checks are unchanged. Operator audit history records operation status, applied revision and whether Management replayed an accepted receipt.

### Retained Player Observer center density

Call `GET /management/v1/observers/player/density?instance=I&world=W&space=S` or `wfctl observers player-density -runtime ORIGIN -world W -space S` when discovery advertises `player-observer-density`. The protected listener requires diagnostics and access to the requested scope. Local MMO and authorized Mesh Gateways expose up to 128 previously captured projection centers across up to 64 configured Cells. A Gateway response covers only its admitted sessions. `openSessions` equals `centers.total + unobservedSessions`. Busy, uncaptured, and unregistered overflow sessions contribute only to the open count. Closed projections are removed and the report contains no player identity. `centers` includes the topology revision, oldest and newest sample times, Cell counts and `unassigned`. Sources are independently retained and use no common simulation tick.

本地 MMO 和启用玩家观测的 Mesh Gateway 支持按 Cell 汇总已保留的玩家观察投影中心。未采样、超出注册上限和当次不可读取的会话归入 `unobservedSessions`。结果包含各采样时间区间及拓扑版本。该接口仍受实例、World、Space 及诊断角色约束。

### Regional Observer center density

Backends advertising `observer-density-region` accept the optional `bounds=minX,minY,maxX,maxY` on both Debug density and Player density endpoints. With `bounds`, `centers.region` or `density.region` returns the exact closed World-coordinate rectangle and a count of retained enabled centers outside it. For Player density, `openSessions` equals the sum of in-region sampled centers, sampled centers outside the region, and `unobservedSessions`. `unassigned` still refers to in-region centers outside the configured Cell layout. The Diagnostics scope applies to the entire response. Both `wfctl observers density` and `wfctl observers player-density` accept `-bounds`.

区域参数使用闭合矩形坐标。服务端过滤保留中心并返回实际统计范围。查询范围与拓扑、World、Space、实例和诊断权限同时绑定。

### Native Player Observer history

Discover `player-observer-events` when the Profile and Space publish to a native journal. Use `playerObserver=ID` on `/management/v1/events` or `/management/v1/events/watch` to select one player's Observer in the scoped World and Space. The ID is the joined player's decimal entity ID. An explicit diagnostics grant is required on protected Management and Studio listeners. This filter is separate from `debugObserver`, and requests combining both are invalid.

Accepted native configuration changes include previous and effective AOI values and the accepted revision. Runtime rejections include the current revision and a reason. Unfiltered event reads carry event metadata while configuration details require the Observer filter. Actual player membership, creation, resync and closure use the same restricted history. Membership events carry the actual observer sample sequence, the configuration revision used to generate that sample, and the affected entity ID. The sample sequence and journal cursor serve independent purposes. A resync replaces the baseline and emits a resync event without reporting synthetic entries. The cursor, gap and retention semantics are the same as the local native stream. Resume after disconnect using the returned cursor. A Gateway that advertises this capability exposes committed player projection events. Set `worker` to the Gateway capability `nodeId`, and use its own instance scope for direct Management requests. Gateway events carry a per-session anonymous reference and the actual positional observation sequence. Configuration revisions are available on supported in-process Profile projections. The same diagnostics grant protects the scoped Gateway read on authenticated listeners.

```bash
wfctl events watch -player-observer 1 -pages 1 -runtime "$WF_MANAGEMENT_URL" \
  -token-file "$WF_TOKEN_FILE" -ca-file "$WF_CA_FILE" -client-cert-file "$WF_CLIENT_CERT" \
  -client-key-file "$WF_CLIENT_KEY" -instance "$WF_INSTANCE" -world "$WF_WORLD" -space "$WF_SPACE"
```

### Player observation Worker

When available, `membership.workerRead.workerId` identifies the Worker that answered the accepted candidate query. A Gateway's scoped `playerObserver` history carries the same value as `payload.observationWorkerId` for its actual projection events. `sourceId` identifies the publishing Gateway. An entity's authority and any boundary replica supplier have separate semantics. The Worker field is optional across mixed-version and fallback paths. Read access follows the existing diagnostics and scope requirements.

`membership.workerRead.workerId` 标识实际提供保留观测的 Worker。限定玩家的原生 AOI 历史在适用事件中返回对应的 `payload.observationWorkerId`。Gateway 发布源、边界 Ghost 来源和实体权威各自使用原有字段。旧版本或回退路径允许缺省。

The optional decimal string `membership.workerRead.replicaResponseBytes` measures the application response bodies of peer replica requests that served this observation. It includes accepted snapshot pages. It excludes transport bytes, failed responses, release acknowledgements and background shared replication. A measured zero is reported as `"0"`, including when a held boundary view avoids this request's peer reads. Legacy Workers may omit the measurement.

可选的十进制字符串 `membership.workerRead.replicaResponseBytes` 表示服务于本次观察的前台副本响应应用正文，包含实际接受的快照页。失败响应、释放确认、底层传输和后台共享复制独立计量。实际无前台副本读取时返回 `"0"`。旧 Worker 可以缺省。

The optional `membership.exclusions` object comes from the completed MMO projection. Its unsigned counts are `outsideEffectiveRegion`, `visibilityPolicy`, and `entityLimit`. They are mutually exclusive selection stages over the candidates returned to the Profile. Omission means that the source does not report them. The existing diagnostics permission applies.

可选的 `membership.exclusions` 包含实际 MMO 投影按生效区域、Profile 可见性策略和实体上限排除的候选数。三项互斥，统计范围是 Profile 本次接收的 Runtime 查询候选。没有相关诊断的来源可以省略该字段。沿用诊断读取权限。

### Observer 操作关联 / Observer operation correlation

显式限定且经授权的 Observer 历史可返回 `operationId`。Debug Observer 在同一次配置中直接产生的配置与成员事件共享此标识。接受、冲突和拒绝的不同尝试各有独立标识。独立玩家观测按采样所用的配置修订关联。事件范围外请求和限流拒绝在进入 Runtime 前处理。

Authorized, Observer-scoped history may include `operationId`. A Debug Observer update shares one identifier across its synchronous configuration and membership events. Distinct accepted or rejected attempts receive distinct identifiers. Independent player samples remain associated by the configuration revision used. Requests rejected before reaching the Runtime follow the existing access and audit contracts.

### 本地 Player Observer 配置 Trace / Local Player Observer configuration traces

支持正式 Player Observer 控制的本地宿主可设置 `local.PlayerObserverBinding.RetainConfigurationTraces`，通过已有 `trace-query` 读取真实 Profile 配置 span。来源为 `source=local`、`role=runtime`，由宿主实例及注册 Space 定域。已有 Trace 读取权限、五分钟保留期及有界缓存继续适用。标准 Sandbox MMO 默认启用此功能。

宿主可以显式在 `local.PlayerObserverBinding.Sample` 注册已运行的真实投影。具备诊断权限的客户端通过同一 GET 路径和 `player-observer-membership` 能力读取可选 `membership`。字段包括投影 ID、采样序号、采样所用修订、采样时间、处理耗时、按数值排序的成员 ID，以及本次实际加入、离开和是否重同步。配置宿主可在修订更新后仍返回上一次实际采样，客户端可通过修订判断。重同步返回完整基线，入退计数为零。读取最多 1,024 个成员，投影忙、未采样或超限时省略字段。观察读取不增加采样序号，不开放额外控制权限。

Hosts can explicitly bind an existing Runtime projection with `local.PlayerObserverBinding.Sample`. Scoped diagnostics readers can discover `player-observer-membership` and retrieve the optional latest completed `membership` from the same GET route. Its revision and sample time identify the observed configuration. The capped read does not drive the projection. Resync reports a fresh baseline without transition counts.

Gateway 的相同接口也支持正式玩家观察配置与最近已提交的成员样本。若 Gateway Profile 支持带有效配置的真实投影，返回 `player-observer-membership`。Gateway 采样在正常游戏投影完成后提交，仍领先于客户端 ACK。成员与真实游戏流共用同一集合，无需额外触发查询。重同步时提供完整基线。

The same route on a compatible Gateway exposes the most recent committed player projection and the configuration used by it. This sample represents the server commit before client acknowledgement. The Gateway publishes the same projection identity and configuration revision in its native observation events.

本地 MMO 和 Gateway 在同一投影的相邻有效样本上返回可选的 `membership.transitionFrom`。它是上次已提交样本的采样时间。与当前 `sampledAt` 的时间差表示本次实际 Enter 与 Leave 的观察窗口。首帧、重同步与不连续的投影省略此字段。旧读端可忽略该字段。

On local MMO and Gateway, consecutive valid samples of the same projection can include `membership.transitionFrom`. This is the sampling time of the previous committed sample. Its interval to the current `sampledAt` is the scope of the actual Enter and Leave counts. Initial, resync and discontinuous samples omit the field. Older readers can ignore the field.


Local hosts with Player Observer control can opt in using `local.PlayerObserverBinding.RetainConfigurationTraces`. The existing trace query returns real Profile configuration spans for `source=local`, `role=runtime`, scoped to the hosting instance and registered Space. The same trace read permissions and bounded five-minute retention apply. The standard Sandbox MMO enables the binding.

### Spatial tiles by entity kind

With the `spatial-tile-kinds` query capability, `spaces[].spatialTileKinds` lists the exact categories indexed by each Space. Use `?kind=npc` on the existing tile query or NDJSON watch route. The optional `entityKind` in each page names the category counted by `logicalCount`. Its revision is independent of the unfiltered aggregate and other categories. The existing diagnostics permission, exact instance pin, configured TLS access and per-principal budgets apply. Unconfigured categories and the current Mesh adapters return the standard unsupported error.

单进程 Space 通过能力发现列出实际索引种类。可对 `/spatial/tiles` 或 `/spatial/tiles/watch` 追加 `kind=npc`，也可用 `wfctl worlds overview -kind npc`、`worlds tiles -kind npc` 或 `worlds observe -kind npc`。响应 `entityKind` 标示计数范围。未知种类不会被报告为空世界。保留现有诊断权限和查询配额。

The optional `spaces[].playerObserverEventSources` lists native sources that support the scoped history route for that Space. A Studio connection can merge the attached Gateway sources after checking World, Space, node identity and generation. Protected listeners expose this field to diagnostics readers.

### Coordinate regions and pagination / 坐标区域与分页

Discover `spatial-tile-region` before querying `GET /management/v1/spatial/tiles` by world coordinates. Pass `bounds=minX,minY,maxX,maxY`, `level`, and an optional `limit` between 1 and 256. Each response contains the clipped `regionBounds`, the row-major `offset`, and the existing tile page fields. If it contains `next`, pass it as `offset` with the prior `topologyVersion` as `topology` and repeat the original scope, bounds, filters, level, and limit. A topology change produces a conflict and requires a fresh page. Boundaries are inclusive. Tile counts cover the complete intersecting tiles. `logicalCount` retains the existing source scope, and page revisions can change as the Runtime advances.

先发现 `spatial-tile-region`，再使用世界坐标查询 `GET /management/v1/spatial/tiles`。通过 `bounds` 提供世界坐标，`limit` 的上限为 256。读取下一页时带上 `next`、上一页的拓扑版本和原查询范围。边缘瓦片保留完整计数，分页过程每页独立采样，拓扑改变时从第一页重新开始。该查询沿用瓦片诊断权限、服务端时限与页预算。

```bash
wfctl worlds tiles -level 4 -bounds 0,0,256000,128000 -tile-limit 8
# Continue using -tile-offset and -tile-topology from the response.
```

### Scheduled mover tiles / 已调度移动实体瓦片

Event-driven Spaces that enable the plan mover index advertise `spatial-tile-plan-movers` and `spaces[].spatialTilePlanMovers`. Use `population=scheduled-position-movers` with finite tiles, region queries, and the tile watch. A live logical entity contributes one count at its current position while it has a queued position command. The population has an independent revision and the scoped diagnostics permission. For CLI access, use `wfctl worlds overview -population scheduled-position-movers`.

Fixed-tick hosts may opt in with `SpaceConfig.SpatialTileMovers`. Authorized callers discover `spatial-tile-movers` and `spaces[].spatialTileMovers`. Pass `population=scheduled-movers` to spatial tiles, bounds queries, or the NDJSON tile watch. The envelope carries the population and its exact Space total. Each tile counts live logical entities scheduled for nonzero velocity updates. Revisions are independent of the all-entity or kind views. A motion constraint can temporarily prevent a scheduled entity from moving. This population is exclusive of Worker, committed, and entity kind selectors.

固定 Tick 宿主可以显式启用此索引。使用 `wfctl worlds overview -population scheduled-movers` 读取整个 Space，`worlds tiles` 与 `worlds observe` 支持同一筛选。返回本次调度集合、瓦片计数与独立修订。沿用分层观察权限、查询窗口和连接预算。未启用的 Space 和 Mesh 发布返回 Unsupported。

### Boundary Ghost regions / 边界副本区域

When a durable Worker advertises `boundary-ghost-regions`, `GET /management/v1/spatial/boundary-ghosts?world=W&space=S` reads the Worker-owned retained boundary strips with supplier identity, exact bounds, and the count of public replicas. A Worker reports at most eight selected strips. The optional decimal `replicaCount` is absent when the strip cannot be sampled. A present zero represents an empty sampled strip. The endpoint requires diagnostics permission and respects the existing World, Space, instance and timeout limits.

Studio 在同名工具接口合并各实际 Worker 的区域和来源状态。每个 Worker 保留独立样本，副本数不纳入逻辑实体总数。接口只读取已持有区域，不创建新租约或改变玩家投影。

### World population / 全 World 的逻辑实体计数

`GET /management/v1/worlds/overview?world=W&instance=I` is a diagnostic route when capability discovery advertises `world-overview`. The route authenticates the entire World. Each row reports a Space's logical entities, bounds, topology version, sampling time, local pending command count, and open observer count. Fixed-tick Spaces additionally report the population scheduled for motion. Counts use decimal strings. The response names any Space that exceeded the per-source sampling budget and exposes the known subtotal. Space samples are independent.

The optional decimal `scheduledMovers` field counts the local fixed-tick mobility roster. An EventDriven Space with the position-plan index reports `plannedMovers` as the number of live targets with at least one queued move. A committed sample with a complete supported Cell roster reports `plannedMovers` for the supported EventDriven observation mode, or `committedMovers` for logical entities with nonzero committed velocity. Both the grouped root and the resulting World Overview use the same committed revision. Missing fields indicate the sample has no corresponding count. Ghost replicas are excluded.

事件驱动模式按存在待执行位置指令的逻辑实体计数，多个指令只计一个实体。已提交速度计数使用有效的持久位置记录。同一条 World Overview 数据在 `wfctl worlds overview -all-spaces` 中保留该字段。

A local Space advertising `positioned-timer-population` can report decimal `positionedTimers` and each Cell's decimal `pendingTimers` in this response. The two levels describe the same sample. The total covers queued commands whose live targets can be located. `pendingCommands` covers the whole scheduler queue and can include entries for despawned targets. The route retains diagnostic authorization. A trusted reader selects a World using the existing instance fence.

本地时间聚合按真实调度目标当前位置归入各 Cell，和权威、Ghost 及未来目的地分开。受 World Overview 的诊断权限限制。

A committed sample with a complete Cell roster can include `workerId` on each Cell and `workerPopulations` on the Space. The Worker rows sum the two count columns for the owning Cells from that same sample. Each column sums to `logicalCount`. The rows express placements at a stored revision, and connection health stays separate.

单进程 World 可以通过此正式接口与 `wfctl worlds overview -all-spaces` 读取最多 64 个 Space。默认 CLI overview 保持原有 Space 根瓦片语义。全 World 成功样本不依赖瓦片配置，诊断角色和 World 实例校验适用于该路由。

## Live World Sandbox

环回 Sandbox 接口 `/studio/v1/live-world` 编排会话。各持久化 Worker 通过标准 Management v1 提供世界聚合、实体、原生事件及 Trace。玩家观察诊断样本来自该会话的实际 MMO Observer 或真实 Gateway 观察流。 [Live World 会话说明](../studio/live-world-sandbox/world-session.md)

Live World 的本机控制面沿用 Studio 的受管 Sandbox 授权。下表使用 `/studio/v1/live-world` 作为前缀。

| 调用 | 契约 |
| --- | --- |
| `GET /` | 返回地图、场景注册表及当前受管会话。会话分别报告成功加入的 Player、打开的观察者、已采样数和最近五秒采样数。 |
| `POST /` | 校验配置并异步创建、启动隔离世界。较高 Player、Worker 或 Observer 预算需要明确确认。 |
| `POST /{id}/bots` | 暂停或恢复自动输入。Runtime Tick 继续。 |
| `POST /{id}/reset` | `confirm: true` 后异步重新建立相同配置的新会话。轮询列表查询新 ID。 |
| `DELETE /{id}` | 异步停止当前受管会话。 |
| `DELETE /{id}/record` | 仅移除已停止且资源已回收的记录，保留审计历史。 |
| `GET /{id}/players` | 以 `offset`、`limit` 分页读取实际加入的 Player，最多 128 条，返回连接模式与后续偏移。 |
| `GET /{id}/players/{entity}` | 读取标准 Management 实体详情，限定当前正在运行的同一沙盘与 Player 类型。 |
| `GET /player-view` | 按 instance、world、space、entity 读取最近一次真实 Player 观察。每一帧都包含该序号的完整实际成员。 |
| `POST /player-view`、`DELETE /player-view` | 创建或释放有界的 Player 观察预留。客户端使用 16 字节十六进制 consumer ID 共享实际观察投影。 |

以上 GET 根路径使用去掉末尾斜杠的完整前缀。外部 Runtime 使用现有连接及读权限，不具有沙盘控制能力。 [运行和 CLI 示例](../studio/live-world-sandbox/world-session.md)
