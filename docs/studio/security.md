# 访问与部署边界

默认的 Runtime Management 和 Studio 开发服务绑定字面值 loopback。上游地址由进程配置指定。浏览器管理流和命令要求同源，场景变更限显式启用的 Sandbox。生产 Management 以独立 HTTPS 监听提供受权限限制的只读访问。

| 模式 | 当前权限 |
| --- | --- |
| Sandbox | 本地 Studio 观察、隔离场景、正式 Profile 命令、测试和受限实验 |
| Development | 本地观察启动配置中的 Runtime。可显式启用受认证的 TLS Management |
| Production | 独立 Runtime Management 和 Studio 的带认证只读查询。按角色、连接和 World 检查权限 |

场景命令绑定活动场景实例和真实 actor。重置后旧实例请求会被拒绝。玩家 AOI 通过独立游戏授权和响应通路。Chaos Lab 只持有自身实验子进程的操作句柄。

## 生产 Management 监听

`worldd`、`gatewayd` 和 `coordinatord` 使用同一监听配置。启动时提供访问配置、TLS 证书和私钥。提供客户端 CA 时启用 mTLS，客户端同时用 Bearer 凭据标识授权主体。

```sh
worldd -management-listen 127.0.0.1:8443 -management-mode production \
  -management-access-file access.json -management-cert-file server.pem \
  -management-key-file server-key.pem -management-client-ca-file client-ca.pem

wfctl capabilities -runtime https://127.0.0.1:8443 -token-file viewer.token \
  -ca-file server-ca.pem -client-cert-file client.pem -client-key-file client-key.pem
```

访问配置的根字段为 `principals`。每个主体有唯一的 `id`、`role`、Bearer 凭据的十六进制 SHA-256 `tokenSha256`，以及获准访问的 `worlds`。客户端从受保护的文件读取实际凭据。TLS 校验服务端地址。连接显式直连配置的 Origin，并拒绝重定向。

| 角色 | 生产 Management 只读权限 |
| --- | --- |
| Viewer | 能力、实体、视口、回执及原生事件 |
| Developer | Viewer 权限并可查询诊断和 Trace |
| Tester | Viewer 权限并可查询诊断 |
| Operator | Viewer 权限、诊断及显式授予的控制操作 |
| Administrator | 当前全部只读权限及显式授予的控制操作 |

服务端核对 World、Space 和显式实例范围。未授权读取、越级访问及缺少操作授权的写入在服务端拒绝。审计记录主体、操作、World 和 HTTP 结果。日志使用进程结构化输出。连接、并发、请求频率、查询长度和超时均受限制。Studio 的生产监听也独立配置。

复现命令及实际 TLS、mTLS、权限、跨源与跨 World 的负向测试见 [V42](verification-evidence.md)。

## Production Studio

```sh
studiod -listen 127.0.0.1:8444 -assets web/studio/dist -production-config studio.json
```

配置根字段为 `certFile`、`keyFile`、`clientCaFile`、`connections` 和 `principals`。连接包含 `id`、`label`、独立 Management HTTPS `origin` 和 `tokenFile`，可选 `caFile`、`certFile`、`keyFile`。每个浏览器主体包含 `id`、`role`、客户端证书 DER 的十六进制 SHA-256 `certificateSha256` 及获准访问的 `connections`。需要远程访问时，显式将监听地址配置为相应的字面值 IP，证书须覆盖浏览器访问地址。客户端在浏览器证书存储中选择匹配证书。

浏览器只能读取获准的连接 ID、标签及当前能力。上游凭据由服务端持有并绑定 HTTPS Origin。切换连接时重新订阅视口，并按连接、World、Space、实例清理先前状态。两层服务均执行范围和权限检查。Production 默认只读。场景、Chaos 和 Load 路由关闭。生产连接支持独立 Management 端点和经核验的 Worker 集群。

生产 Studio 对同一登录主体最多承载六个同时请求。每个连接最多承载八条视口流。建立及采样视口共享后台节拍，两次操作至少间隔 100 毫秒。每个 Management 主体仍适用其自身每秒 24 次的上游请求限额。多个 Studio 实例使用同一上游身份时配额共享。直接调用禁止的实验和未授予的管理接口返回 HTTP 403。真实断开后的配额回收、跨主体读取及 HTTPS 重定向隔离见 [V130](verification-evidence.md)。

复现命令为 `make studio-production-e2e`。本机三个独立 worldd、临时证书及 Chromium 验证同名和不同名 World 隔离。 [V88](verification-evidence.md#v88-production-多-world-隔离)

### 聚合持久 Worker

每套集群单独登记一个连接。连接提供 `id`、`label`、`storageClusterId` 和 `workers`。`storageClusterId` 使用受信 Management `GET /management/v1/storage` 中的实际存储集群 ID，采用十进制字符串。`workers` 为两个到八个独立的 Management HTTPS 客户端配置，各自含 `origin` 和 `tokenFile`，根据环境提供 `caFile`、`certFile`、`keyFile`。上游读取主体需要诊断权限。浏览器主体依旧按连接授予权限。

Studio 验证每个 Worker 的实例、World、Space、拓扑和响应端点报告的存储身份，再采集和聚合。每个读取绑定来源的进程代际。证据最多缓存一秒。存储身份缺失、证据不匹配或聚合发现失败时，该连接返回不可用状态。独立端点仍可按现有配置查看单 Worker，并使用已明确授予的管理操作。聚合连接只读。 [真实双集群验收](verification-evidence.md#v89-production-多集群验收)

### 授权的 Runtime 控制

独立持久 Worker 的 Management 监听默认只读。启用状态需要额外的 `-management-control`、Production 模式和客户端 CA。为 Operator 或 Administrator 显式配置 `"control":["cancel-topology"]` 才会向该主体发布写能力。浏览器写入口也默认关闭。

```sh
wfctl admin cancel-topology -runtime https://127.0.0.1:8443 \
  -token-file operator.token -ca-file server-ca.pem \
  -client-cert-file operator.pem -client-key-file operator-key.pem \
  -world "$WORLD_ID" -space "$SPACE_ID" -instance "$INSTANCE_ID" \
  -change-id "$CHANGE_ID" -confirm-change-id "$CHANGE_ID"
```

操作影响当前 Worker 所属 World 和 Space 的指定暂存计划。Runtime 已写入规范权威时拒绝取消。先从获授权的端点读取并核对目标实例和变更。Runtime 持久回执与 Management 结构化日志用于核对执行结果。独立进程验收见 [V44](verification-evidence.md)。

### Studio 的管理工作空间

要在指定连接启用取消操作，在连接配置另设 `controlTokenFile`，与只读 `tokenFile` 使用独立凭据。浏览器主体须为 Operator 或 Administrator，且在 `controlConnections` 中显式获准该连接。浏览器客户端证书与两个上游凭据均须通过各自监听器校验。只读凭据需有诊断查询授权，Studio 才能读取当前暂存计划。

在持久 Sticky 连接使用权威迁移时，上游写凭据须授予 `offload-authority`，Studio 浏览器主体在 `offloadConnections` 中登记该连接。原 `controlConnections` 对应拓扑取消。两种操作由服务端分别检查。工作空间读取真实实体、权威 Epoch 及当前已分配的目的 Cell 和 Worker，操作前再次确认目标。浏览器看到的结果来自 Runtime 终态收据，未知结果下保留原迁移 ID 重试。已审核的原生迁移可直接进入 Event Timeline。 [V159](verification-evidence.md#v159-studio-生产权威迁移与审计)

支持动态成员的持久连接可授予 Worker 准入。上游授予 `admit-worker`，浏览器主体在 `admissionConnections` 中登记同一连接。Studio 展示 World、Space、实例及完整 Worker、Cell 和可选故障域。重新输入 Worker ID 确认后，服务端比较全部已审阅字段，再由 Runtime 持久预留。启动 Worker 由部署流程执行。Studio 审计保留作用域、主体、准确目标和结果，直接 Management 日志保存请求 ID 的摘要。 [接口契约](../management-api/README.md#准入持久-worker)

Worker 退役需要不同的上游动作 `retire-worker` 及浏览器主体的 `retirementConnections`。Studio 同时展示作用域、目标和退役的永久影响，要求再次输入精确 Worker ID。Runtime 对活动拓扑和成员状态执行原子校验。退役请求无法启动、停止或重配进程。直接 Management 日志含原预留位置，Studio 的持久控制审计保留作用域、目标 Worker、主体和结果。 [接口契约](../management-api/README.md#退役持久-worker)

非 Sticky 持久连接排空 Worker 时，上游写凭据必须单独授予 `drain-worker`，浏览器主体在 `drainConnections` 中登记该连接。排空会影响两个相邻 Cell 的可用性，Studio 要求确认当前拓扑版本、源和目的各自的 Worker 与 Cell。Runtime 暂存合并发布后返回 `drained`。审计保留主体、作用域、原请求 ID、规范拓扑变更 ID 和确认版本。 [V174](verification-evidence.md#v174-真实-production-worker-排空)

正式拓扑发布需在上游主体独立授予 `apply-topology`，Studio 操作员也必须在 `topologyApplyConnections` 登记对应连接。生产写入仍要求证书、受控上游身份、同 Origin、精确实例和已确认的完整布局。发布请求最多 32 KiB、16 项 Cell 分配。审计保存范围、操作主体、计划摘要、预期版本、分配数和最终版本。两种持久协议共享此入口授权。启用动态几何的 Sticky Worker 独立核验成员和迁移围栏，非 Sticky Worker 使用暂存协议。收到应答中断时，复查保留原方案和变更 ID。

暂存拓扑目标替换要求上游显式授予 `retarget-topology`，浏览器主体另在 `retargetConnections` 中登记该连接。管理视图从实时拓扑进度读取已存在的变更 ID，同时确认失效和替换节点。Runtime 检查源目标租约及同 Cell 成员资格。Studio 审计记录准确的目标和结果，正式上游审计记录目标和变更 ID 摘要。


工作空间从 Runtime 读取真实拓扑变更 ID 和推进阶段。执行前显示 World、Space、当前实例及操作影响，并要求输入相同的变更 ID。近期操作列表按连接及实例隔离，记录操作时间、主体、动作、变更和 HTTP 结果。有控制凭据的独立连接可配置 `auditFile`，由单个 Studio 进程在受保护的目录中独占写入。记录以 `management.audit` 标记。Studio 在调用 Runtime 前同步写入审计记录，失败时拒绝操作。结果确认后更新该条记录的 HTTP 状态。崩溃留下的未确认记录仍可查询，规范执行结果由 Runtime 回执核对。文件最多保留该连接的最近 64 项，读历史按当前实例、World 和 Space 筛选。文件应由 Linux 或 macOS 的 Studio 进程独占，权限为 `0600`。进程结构化日志同时覆盖授权和拒绝。 [V45](verification-evidence.md)

持久审计、写入失败拒绝和真实 Studio 重启的验收入口为 `make studio-production-control-e2e`。 [V94](verification-evidence.md#v94-production-持久审计)

实体移除默认关闭。需在 Runtime 的 Operator 或 Administrator 主体单独授予 `despawn-entity`，并用有此权限的独立写凭据配置连接。浏览器主体在 `despawnConnections` 中显式登记该连接。操作只能提交给实体当前权威 Worker，服务端核对 World、Space、实例、实体、Worker、Cell、Epoch、State Version 和确认副本。成功会永久移除该实体并取消待执行定时器。审计保留主体、目标、请求与实际提交 revision。 [接口与复现](../management-api/README.md#移除持久实体)

### Production 角色权限

证书或令牌先确立主体，再按角色、配置的 World 或连接、实际能力和动作授权判断。Production 的实验入口对所有角色关闭。Management 与 Studio 分别校验请求。

| 角色 | 实体与观测读取 | 诊断 | Trace | 取消暂存拓扑 |
| --- | --- | --- | --- | --- |
| Viewer | 已分配范围 | 禁止 | 禁止 | 禁止 |
| Developer | 已分配范围 | 支持时读取 | 支持时读取 | 禁止 |
| Tester | 已分配范围 | 支持时读取 | 禁止 | 禁止 |
| Operator | 已分配范围 | 支持时读取 | 禁止 | 显式动作和连接授权 |
| Administrator | 已分配范围 | 支持时读取 | 支持时读取 | 显式动作和连接授权 |

当前已验的生产写入动作包括非 Sticky 暂存拓扑取消和 Sticky 权威迁移。主体须获得具体操作授权，Runtime 再校验模式、目标与确认。 [真实角色验收](verification-evidence.md#v147-真实生产角色权限矩阵)

## 生产 Trace 采集授权

连接级 `traceCaptureConnections` 与 Worker 的 `start-trace-capture` 权限都需要明确配置。动作使用独立的控制凭据，认证后核对 Worker、实例、World、Space 和时间窗口。管理代理审计写入请求、调用者、目标和结果；Worker 日志使用请求 ID 摘要。Trace 读取仍通过既有角色权限。 [部署与范围](decisions/ADR-016-production-trace-capture-windows.md)

Use the Studio client certificate grant and upstream Management action grant together. The Worker enforces the receipt lifetime, capture duration, endpoint identity and single active capture. Trace query remains governed by the existing read policy.


### 生产 Worker 观测录制

`capture-observation` 需要 Worker 的 Production mTLS、控制及录制开关，和精确 World 的动作授予。Studio 另验浏览器证书的 `recordingConnections`，同时使用独立的上游控制凭据。控制入口限定一个活跃录制、128 个可见实体和有限帧。客户端关闭请求可中止。审计写入已确认目标和结果，不保存归档数据。Viewer 的普通只读权限不开放该控制入口。 [V214 实测](verification-evidence.md#v214-生产受控观测录制)
