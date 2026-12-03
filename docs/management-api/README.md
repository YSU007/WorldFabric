# WorldFabric Management API v1

管理服务独立于玩家 Gateway 和 Studio。Go 消费者可以直接实现或使用 `management/v1.Backend)。内嵌 World 的适配器位于 `management/local`。

## HTTP

前缀为 `/management/v1`。开发监听器要求字面值 loopback 地址。同机客户端可调用以下路径。

| 方法 | 路径 | 返回 |
| --- | --- | --- |
| GET | `/capabilities` | 实例和世界标识、版本、运行模式、Profile、空间、拓扑、图层、诊断及限制 |
| GET | `/snapshot` | 单个运行实例的视口页 |
| GET | `/observe` | 版本化 NDJSON 视口观测流 |
| GET | `/entity/{id}` | 实体版本、空间和权威、公开组件及适配器提供的 Ghost、计时器与迁移元数据 |
| GET | `/entity/{id}/receipt?command=...` | 已声明能力的持久 Worker 可按 v2 命令的原始 Command ID 读取真实回执 |
| GET | `/diagnostics` | 当前采样指标和单位、类型、来源、作用域 |
| POST | `/control` | 当前返回 HTTP 501 和 `unsupported` |

快照、实体和诊断都要求 `world` 和 `space`。快照要求闭合矩形 `bounds=minX,minY,maxX,maxY`，可指定 `cell`、`authorityCell`、`kind`。仅声明 Worker 能力的适配器处理 `worker`。设置 `limit` 指定每页实体数，范围为 1 至 512。返回 `next` 时，保留同样的过滤参数并设置 `after=next` 读取下一页。

```sh
curl 'http://127.0.0.1:8092/management/v1/capabilities'
curl 'http://127.0.0.1:8092/management/v1/snapshot?world=example&space=overworld&bounds=-12,-12,12,12&limit=100'
```

实体 ID、版本、Epoch、Tick 与逻辑纳秒是十进制字符串。采样时间以 UTC RFC 3339 表示。组件是 Base64 编码的公开组件字节。大组件集合会设置 `componentsOmitted`。嵌入式快照在一个 Space 读锁下采样。Mesh 快照来自实际 Worker 的公开发布，精确读取可返回更新的规范记录。部分字段可能只在精确查询可用。分页读取不同时间点的状态，因此实体会在查询范围内外移动。方式有界的索引之外不提供视口查询。

错误响应包括 `code` 和 `message`。若达到空间扫描预算则返回 HTTP 422。常规响应上限为 2 MiB。可直接使用 Go Context 取消查询。

独立观测流沿用快照的作用域和筛选，初次发出完整 Snapshot。后一行包含 Delta、序号及其前序。拓扑版本切换时发出新 Snapshot。流结束后重新建立基线。

```sh
curl -N 'http://127.0.0.1:8092/management/v1/observe?world=example&space=overworld&bounds=-12,-12,12,12'
```

## Studio 聚合

`/studio/v1/stream` 使用浏览器同源 WebSocket。首先由管理 API 发现实例，然后使用同样的视口参数及 `instance` 订阅。每个连接从序号 1 发初始 Snapshot。正常 Delta 以 `base` 指向上一序号。重新连接或拓扑版本变化会重建基线。使用 `streamId` 和序号处理重复消息，序列缺口应关闭连接并重订阅。

事件类型为 `observed.enter`、`observed.leave`、`observed.spatial.changed` 和 `observed.authority.changed`。Enter 和 Leave 表示在此视口样本内的成员变化，会包含视口、分页窗口和过滤条件的影响。事件顺序只在单一订阅内成立。相邻样本之间的迁移阶段和快速变化可能不可见。

Studio 可合并同一 World / Space 的多个 Worker 发布页。当相同实体的发布重叠时，采用较新的 Epoch。各 Worker 的捕获没有共同 Tick。聚合视口只统计加载项，单一 Worker 可以报告自己的发布数量。定时器清单注明本地计划分组或持久存储作用域。


精确回执通过现有权威存储接口读取，包含提交结果、Worker、Epoch 和版本等可用字段。缺失回执返回 `found=false`。
