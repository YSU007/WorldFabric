# Runtime Debug Observer

单进程 Space 可用 `DebugObserverLimit` 开启独立的调试观察游标。调用方显式传入初始配置、观察锚点和可信可见性策略。锚点可跟随同一个 Space 的实体或固定在世界坐标，偏移随配置生效。调试游标只采样该 Space 的 canonical placement，经过配置几何、迟滞、可见性及数量上限后生成真实 Membership 和 Enter / Leave。

圆的退出半径增加迟滞距离。矩形沿两条坐标轴分别向每侧增加迟滞距离。新加入需要满足进入区域，已有成员可以在退出区域内保留。Max Entities 在可见性之后应用，数量超限时按中心距离和实体 ID 排序，其他游戏会话继续使用原有观察入口。

`Configure` 使用预期修订和完整配置替换，并在同一次游标操作里协调 Membership。传入 nil 恢复创建默认值。采样、配置和关闭按游标串行，读者拿到分离的 Membership。过期修订、无效配置或超预算查询均保留最后一次有效结果。配置和成员变化沿用有界 Runtime 事件流并携带配置修订。可见性策略接收该次采样的投影，调用发生在 Space 读锁释放后。

本地配置存于 Runtime 会话内存，调用方在会话结束时关闭游标。Space 配额最多允许 32 个游标，每个游标最多保留 512 个成员。空间查询复用索引的工作预算。受支持的 Gateway 提供独立的跨 Worker 调试游标和 MMO 玩家配置，能力及授权由每个来源分别声明。

## Runtime usage

A trusted consumer creates and owns a diagnostic cursor, samples it explicitly, and closes it on session exit. The cursor exposes effective configuration and membership from the same accepted operation. Observe and configure are serialized and carry a configuration revision. The diagnostics registry cannot change the configuration of a player or the Studio viewport.

See [Runtime verification](verification-evidence.md) and the [acceptance matrix](acceptance-matrix.md) for the scope currently covered.

Management API v1 支持 [调试观察者只读查询](../../management-api/README.md#debug-observer-inspection)。响应保留最后一次真实采样及修订，Viewer 无法发现或查询该能力。

`wfctl observers list` 和 `wfctl observers inspect -observer ID` 复用相同读取契约与凭据范围。多个 Space 时使用 `-space` 选择。读取测试使用实际 Runtime Debug Observer 及本机 HTTP。

## Studio 和命令行

在 Studio Sandbox 展开 Inspector 的 **Debug Observers**。选中真实实体时可创建跟随该实体的游标，未选中时可在 Space 中心创建。**Edit AOI** 打开地图手柄及数值输入。拖动或输入改变草稿的边界，**Apply AOI** 使用当前修订提交，返回的成员和进入、离开来自实际 Runtime。**Cancel edit** 或画布内的 Escape 取消草稿。**Resample** 重新采样当前成员。**Reset** 恢复创建默认值。**Close Observer** 释放当前游标。

Studio 地图从最后一次 Runtime 采样读取生效区域。支持周期采样的来源可选择按需或 250–5000 毫秒更新。有效租期为五分钟，暂停编辑不会续期。服务端和命令行写入要求显式授权。Studio Production 默认只读，远程写入配置见文末。

命令行写入复用同一份 [Management 命令格式](../../management-api/README.md#debug-observer-control)，需要同时提供 `-instance`、`-world`、`-space` 和 `-request`。例如：

```json
{"action":"create","requestId":"review-area-1","position":{"X":0,"Y":0},"configuration":{"shape":"circle","radius":12,"hysteresis":2,"offset":{"X":0,"Y":0},"maxEntities":64,"enabled":true}}
```

```bash
wfctl observers create -runtime "$WF_RUNTIME" -instance "$WF_INSTANCE" -world "$WF_WORLD" -space "$WF_SPACE" \
  -ca-file "$WF_CA" -client-cert-file "$WF_CERT" -client-key-file "$WF_KEY" -token-file "$WF_TOKEN" -request observer.json
```

有授权的调用者可依次使用 `configure`、`reset`、`resync` 和 `remove`。创建的调试游标、已应用配置及其可见集合保留在运行时内存，并在租约到期或宿主停止时释放。

## 比较同一 Space 的 Debug Observer

展开 Inspector 的 **Debug Observers → Compare Observers**，选择两个至四个游标，然后点击 **Compare samples**。地图在 AOI 图层标有 A 至 D，对应检查器的游标。检查器提供每个游标的生效形状、迟滞、修订、成员数量，以及所有游标共有的 ID 和每个游标在共有集合之外的 ID。切换至 **Player AOI** 时，浏览器清除诊断叠加，玩家数据继续由 Profile 提供。

比较使用同一 Runtime 实例、同一 World 和 Space 中各游标已保存的样本。报告给出最早与最晚采样时间。要更新某个游标的成员，可在检查器中对其执行 **Resample**，再点击 **Compare samples**。进入与离开速率由该游标最近两次样本间的成员变化和实际时差计算。重同步帧中的基线通知不会计为新的成员进入。耗时涵盖 Runtime 采样和成员协调。此游标从逻辑实体索引读取，无需 Ghost；网络同步开销显示为 Unavailable。当前比较范围为本地 Debug Observer。

```bash
wfctl observers compare -runtime http://127.0.0.1:8099 -world mmo-seamless -space overworld -ids 1,2
```

## 查看配置历史

检查单个 Debug Observer 后，点击 **Find Observer events**。Event Timeline 展示该游标在当前 Space 的原生事件。打开 `observer.configuration.changed` 查看修改前后的生效值和配置来源。事件保留、序号和缺口沿用 Runtime 的有界日志。**Show all events** 返回普通事件流。

```bash
wfctl events watch -runtime http://127.0.0.1:8099 -world mmo-seamless -space overworld -debug-observer 1 -pages 1
```

## 运行本地 Observer 回归

在 **Test Lab** 选择 **Debug Observer configuration**。同一场景也可通过 wfctl 或 Go 测试运行。场景创建独立的 MMO Runtime，验证半径、迟滞、成员上限、跨 Cell 比较、并发配置冲突、重同步、玩家隔离、目标移动及本地权威切换。报告提供原生 Observer、AOI 与权威事件，并验证游标释放。

```bash
go run ./cmd/wfctl scenarios run -id debug-observer-configuration -junit /tmp/debug-observer-configuration.xml
go test ./scenario/standard -run TestDebugObserverScenarioUsesSharedRunner
```

该场景覆盖单进程 MMO 的 Debug Observer。跨 Worker 的 Observer 行为使用独立部署验收。

## 玩家 Observer

本地 MMO Sandbox 提供真实玩家圆形 AOI。选择 **Player AOI** 查看当前玩家，或在 **Admin** 观察模式选中玩家实体。检查器显示 Profile 默认值、按字段覆盖、生效值和修订。点 **Edit player AOI** 或在地图获得焦点后按 P。拖动圆形预览的半径手柄，或用 Inspector 输入数值。实线与状态表显示 Runtime 已生效的值，虚线及手柄显示草稿。Enter 或 Apply 提交后等待实际 Runtime 确认。Escape 或 Cancel 丢弃草稿，Reset 恢复 Profile 默认值。可在 Inspector 配置步长。默认用 [ / ] 调整，Shift 使用十倍步长，Alt 使用十分之一步长。Player Control 与 AOI 编辑模式互斥，观察回放提供只读检查。

观察圆以玩家实体为锚点，位置由 Runtime 提供。对已可见的实体，退出半径为生效进入半径加迟滞。MMO Profile 的可见性规则仍适用于每次采样。成员集继续来自原玩家观察路径。检查器只有在样本修订与显示配置吻合时才显示对应的成员数量。

有写权限的 Profile 必须提供正的容量预算，退出半径与成员数均受限。未启用该策略的 Profile 提供只读查询。写入按玩家保存，服务端核对期望修订。覆盖随当前玩家的加入生命周期保存。场景卸载、玩家离开后重新加入及 Runtime 重启会开始新的配置周期。摄像机与 Debug Observer 使用各自的观察契约。

`wfctl` 通过与 Studio 相同的 [Management 契约](../../management-api/README.md#player-observer-configuration) 查询或提交。独立生产写入需要 Runtime 主动注册 MMO Profile、mTLS 及单独授权。以下命令以该宿主的已配置地址、凭据和精确范围为参数。

```bash
wfctl observers player -entity 1 -runtime "$WF_MANAGEMENT_URL" -token-file "$WF_TOKEN_FILE" \
  -ca-file "$WF_CA_FILE" -client-cert-file "$WF_CLIENT_CERT" -client-key-file "$WF_CLIENT_KEY" \
  -instance "$WF_INSTANCE" -world "$WF_WORLD" -space "$WF_SPACE"
wfctl observers configure-player -request player-update.json -runtime "$WF_MANAGEMENT_URL" \
  -token-file "$WF_TOKEN_FILE" -ca-file "$WF_CA_FILE" -client-cert-file "$WF_CLIENT_CERT" \
  -client-key-file "$WF_CLIENT_KEY" -instance "$WF_INSTANCE" -world "$WF_WORLD" -space "$WF_SPACE"
```

请求文件可以加入 `"requestId":"observer-review-1"`。Management 能力发现返回 `playerObserverRequestRetries: true` 时，重新提交相同文件可恢复当前会话最近一次带标识的结果。返回 `replayed: true` 时，Runtime 保持已接受修订。更新的生效配置会使上一份凭据失效。移交后同一 Gateway 会话继续保留玩家配置，关掉会话后新会话重新开始。

重置使用 `wfctl observers reset-player` 及 `action: reset` 的 JSON 文件。切换 **Admin** 并选择玩家实体后，点击 **Player Observer history** 查看真实 Runtime 接受或拒绝的配置操作，展开已接受操作可查看前后生效值。熟悉命令行的读者可使用 [原生玩家事件契约](../../management-api/README.md#native-player-observer-history)。每个玩家样本附带真实配置修订及采样序号。实际 Enter 和 Leave 列入同一原生历史；重同步替换完整成员基线，保留迟滞状态。玩家配置变更可关联原生 Trace。跨 Worker 的 Gateway 会话可继续使用授权配置，可信项目场景可以声明配置、重置及成员断言。矩形编辑由 Debug Observer 提供。

English summary. The local MMO Sandbox can apply session-scoped radius, hysteresis and membership overrides to the actual Player Observer. Unset fields inherit Profile defaults. The Profile retains control of visibility. Independent Management writes are opt-in and scoped by instance, World, Space and role over mTLS. The opt-in Gateway provides scoped Production control and request-key retry support. A repeated accepted configuration returns its current revision to the authorized caller.

## 玩家配置回归场景

Test Lab 选择 **Player Observer configuration**，在独立真实 MMO Sandbox 中复验默认配置、迟滞、成员容量、并发写入、重置和原生 Enter / Leave。已启用的探索场景拥有独立的 Runtime。兼容退出报告包含 JSON、JUnit 及 Runtime 证据。

```bash
wfctl scenarios run -id player-observer-configuration -junit /tmp/player-observer-configuration.xml
```

## Sandbox Debug Observer 矩形编辑

选择 Rectangle 后，上方手柄调整高度，右侧手柄调整宽度，中间手柄移动观察锚点的偏移。预览内边界用来观察进入范围，外边界在宽和高的两侧各增加 Hysteresis 世界单位。移动手柄只更新本地草稿。指针失去捕获或窗口失焦会恢复本次拖动前的草稿。按 Enter 或 Apply 由 Runtime 确认，界面借助实际修订和有效配置显示变更。

## 保存可复验的玩家 AOI 配置

在 Sandbox MMO 的场景玩家检查器，对已生效的配置选择 **Export AOI scenario**。下载的 `worldfabric-player-aoi.json` 包含当前标准场景、Profile 覆盖与实际配置断言。正在编辑时先应用或取消。导出只包含配置及场景标识，成员期望与游戏动作可以在可信项目目录中单独声明。

```bash
go run ./cmd/wfctl scenarios run -catalog worldfabric-player-aoi.json -id project-player-aoi
```

可信 v1 项目目录可用 `configure-player-aoi`、`reset-player-aoi`、`assert-player-aoi`、`assert-player-membership` 和 `assert-world-tiles`。成员 ID 及预期瓦片总数以十进制字符串传输。`configuration.spatialTileDepth` 在隔离场景中启用实际 Runtime Tile 索引。参见 [可直接运行的场景配置](../../../scenario/standard/testdata/project-catalog.json)里的 `project-observer-and-tiles`。

`await-player-membership` 等待 Runtime 返回完全相同的成员 ID 集合，适合接在真实移动命令之后。可设置 `timeoutMs`，范围 100–30,000 毫秒，默认 4 秒，并受整个场景的取消与超时约束。失败报告保留最近一次成员集及配置版本。

在标准 Sandbox MMO 的原生配置事件中打开 **Inspect trace**，可查看 Profile 执行配置的实际操作时长、范围和结果。过期修订产生错误 span。在本地 Management 适配器上，配置跟踪必须由宿主显式启用，按 Runtime 实例隔离，沿用现有五分钟和 4,096 span 的容量上限。

### 录制 Observer 配置与成员事件

在能够读取相应 Observer 事件的连接中，从 Observer 检查流程选中对象。打开 Replay，勾选 **Include Player Observer #… events** 或 **Include Debug Observer #… events**，再开始录制。授权范围、Instance、World 和 Space 均沿用正式事件接口。修改选择或连接后需对新对象重新选择。单份录制固定跟踪启动时选中的 Observer，并保留其原生配置、成员事件与 Trace 引用。

回放时可搜索 `observer.configuration.changed`，在历史记录中展开 **Previous AOI** 和 **Effective AOI**，也可查看对应的进入和离开事件。

编辑玩家 AOI 时，草稿固定使用进入编辑时的配置修订。已取得同一玩家的更新投影时，检查器显示实际生效修订。若其他客户端先提交，旧草稿保留供查看，Apply 和对应键位停止提交。取消后可从最新配置重新开始。

玩家配置成功后，当前检查器会话提供 **Undo** 和 **Redo**。每次都会通过正式控制入口提交补偿更新，成功后产生新的 Runtime 修订。检查器最多保留 16 项已接受的操作，其他客户端推进版本时暂停原历史。关闭会话会清除这份本地历史。适用范围为 Sandbox MMO 的玩家 Observer。

### 已完成的玩家投影诊断

Inspector 显示最近一次可用样本的可见成员数、进入和离开数、采样时间及投影耗时。只有样本的配置修订与当前检查配置一致时才展示该结果。Management 和 wfctl 也可读取同一投影的真实成员 ID。修改配置后可能暂时仍只有前一修订的样本，客户端应依据各自版本与时间展示。投影耗时包括 Profile 查询与成员协调，单位为纳秒。单次进出记录不等于每秒速率或同步流量。

The current inspection shows completed projection samples from the Runtime. Configuration and sample revisions are independent. The diagnostic reading does not trigger a new simulation sample.

Player AOI 地图启用 AOI 图层时，近期进入显示圆环，离开显示叉号。离开位置取上一份已授权的玩家样本。标记在短时间后消失，不参与实体选择。切换视图、丢失样本或断开会话时清理暂存标记。显示样本受到玩家原有可见性策略保护。

选择记录指定 Observer 后，观测档案还会在收到视口帧时保留该 Observer 最近一次已知 Runtime 样本的生效边界，包括中心、采样时间、修订和迟滞。原生事件仍独立记录。回放地图使用历史中心，圆形和矩形的退出边界以虚线表示。旧档案或当前没有匹配样本的帧仍可正常播放。

### Gateway 玩家观察历史

在 Gateway 提供正式 Management 端点且发现 `player-observer-events` 时，可按实际玩家实体查找该 Gateway 已提交的投影历史。指定当前 Gateway 的 capability `nodeId`。结果包含授权的进入、离开、首帧、重同步及观察关闭。每份实际投影有采样序号，多个会话使用独立匿名引用。事件日志 ID 和游标用于续读。投影配置写入仍适用前文说明。

```bash
wfctl events watch -runtime "$WF_GATEWAY_MANAGEMENT_URL" -worker "$WF_GATEWAY_ID" \
  -player-observer "$WF_PLAYER_ENTITY" -pages 1
```

以受信管理连接打开 Studio，选择带有可用 Gateway 观察来源的玩家后，可通过 **Open Player Observer history** 查看该玩家的原生事件。列表按当前 World、Space、玩家及 Gateway 分页。切换到其他玩家后建立独立历史。

### Observer 诊断指标

Profiler 通过已有诊断权限读取 `observers.debug.open`、`observers.debug.configuration.{updates,rejections}` 及 `observers.player.configuration.{updates,rejections}`。活跃数量是已注册的 Debug 游标 gauge。成功与拒绝是 Runtime 生命周期累计计数。配置无变化的重试保留当前修订和计数。传输授权拒绝继续归入相应权限或审计记录。指标遵循 World、Space 和实例作用域。Runtime 重建后，累计值从当前进程内状态重新开始。

Gateway Management 宣告 `player-observer` 时，正式读取可返回当前已加入玩家在该 Gateway 实际生效的 Profile 配置与修订。建议使用 `wfctl observers player -runtime "$WF_GATEWAY_MANAGEMENT_URL" -entity "$WF_PLAYER_ENTITY"`，并按连接配置要求提供 World、Space 边界和诊断凭据。会话关闭后，配置查询返回未找到。分布式写入继续依照实际公开授权范围。

Gateway 已完成一次玩家观察后，可通过同一个 Management 路径读取其最近一次已提交的成员。读取不会触发投影，成员采样修订可能早于当前配置修订。客户端可按 `projectionId`、`sequence`、`sampledAt` 和 `revision` 区分。实时投影忙或样本超过 1,024 条时省略成员。

### Gateway 玩家配置控制

在生产模式管理监听器显式同时启用 `-management-control`、`-management-player-observer-control` 和 `-management-player-observer-max-outer-radius`，并配置双向 TLS 和绑定 World 的 `configure-player-observer` 授权。最大外圈须容纳当前 Profile 默认半径与迟滞。成员预算沿用 `-max-visible`。wfctl 的 `configure-player` 和 `reset-player` 使用正式管理接口，携带确切实例、World、Space 和预期修订。

覆盖仅存活于承载玩家的 Gateway Profile，会话内 Worker 权威迁移保留覆盖。在下次真实游戏观察或重同步时，采用最新已提交的配置。关闭会话、重启 Gateway 及连接到不同 Gateway 采用新的 Profile 会话生命周期。Gateway 发布真实的配置接受及拒绝事件，诊断和 Trace 保留各自的授权。

MMO uses gameplay observation and resync requests to capture Player Observer membership. When available, the Inspector shows **On game observation request**, backed by the Profile's `samplingMode` field. The Inspector reads retained membership. Choose a separate Debug Observer for periodic sampling. The SLG Profile offers the independent Debug Observer workflow.

Inspector 的 **Membership update** 依据 MMO Profile 返回的 `samplingMode` 显示按游戏请求采样。当前管理读取展示已留存的成员。周期采样使用独立 Debug Observer，SLG 也使用此流程。

附加并发现真实 Gateway 后，Studio 的 Entity Inspector 可读取对应 Gateway 当前已提交的玩家配置和成员。Gateway 使用独立诊断权限，返回值保留它自己的实例代际。浏览器按明确的来源、实例、World、Space 和 Entity 请求。历史只打开同一来源。多个 Gateway 可通过面板选择，切换后丢弃旧来源的响应。Studio 在具备独立写凭据及证书授权时，通过正式 Gateway 管理入口更新玩家配置。

### Observer 查找 / Finding observers

Inspector 选择真实实体后，启用 **Observers for selected entity** 可列出所有以该实体为锚点的本地 Debug Observer。搜索框按 Observer ID 筛选列表。固定世界位置的 Debug Observer 仍可在完整列表查看。既有 Player Observer 继续使用独立的 Profile 观测接口。

Discover `debug-observer-target` before adding `target=<entityId>` to `GET /management/v1/observers/debug`. The bounded result contains sorted IDs and the target from the requested Runtime scope. The filter is available on the list operation. The CLI equivalent is `wfctl observers list -entity <entityId>`. The existing diagnostics permission applies.

### 比较玩家与调试投影

在同一个 World 与 Space 的管理视图打开 **Debug Observers → Compare Observers**。加入所选的玩家来源或直接勾选 Debug Observer，共选择两至四个投影。Player Observer 使用对应源的正式 Management 读取，只有成员修订与当前配置一致时参与。每份样本保留采样时间、配置修订和来源。面板比较实际成员交集与差集并显示可用的观测开销。调试区域和支持几何的玩家投影都可在地图叠加。玩家几何来自同一份已提交样本，菱形表示采样锚点，实线表示进入边界，虚线表示退出边界。切换到玩家视角会关闭管理侧对比，保留游戏投影自身的数据边界。

玩家行从同一授权投影的两个连续采样读取实际 Enter 与 Leave 数量，除以对应时长。首帧、重同步、序列中断或时长不足一毫秒时显示 Unavailable。调试行仍使用连续 Debug Observer 样本。速率代表各自最新的有效采样区间。

Gateway 来源另提供最近一次已提交观察响应的 `payloadBytes`。Management 返回安全十进制字符串，Studio 按字节显示。该值来自已编码游戏响应的正文，仅代表应用载荷。HTTP 或 TLS 封装、客户端确认、网络重传及 Worker 间 Ghost 同步流量各有独立语义。没有传输或旧版本服务未报告时，保持 Unavailable。

当前 Worker 同时支持可选的 `workerRead`。其中 `boundaryContributions` 是本次候选读取采用的有效边界副本贡献次数，`boundaryCandidates` 是采用的过滤前候选数，`candidatePayloadBytes` 是 Worker 返回的候选消息正文。Viewer 和游戏客户端继续依照原权限；无诊断能力的 Worker 可以正常返回游戏投影。启用新版本协商时，`boundaryMembers` 返回由边界副本实际提供且进入同一份已提交玩家投影的十进制实体 ID。空数组表示该次实际投影无此成员。旧 Worker、未知归因或候选超过 128 项时省略该字段。地图在已有实体位置上用方框标识，比较面板保留实际成员计数。复制传输字节和连接封装开销继续独立测量。

在有授权 Gateway 诊断源、无 Debug 观察游标的 Mesh 上，Entity Inspector 直接提供 **Compare Observers**。选择一个玩家并加入，然后继续选择其他玩家。比较按所选源实例分别验证各个实际游戏投影及采样修订，可跨当前 Space 内的 Worker 管辖范围。玩家各自的游戏会话和投影仍然独立。

### 历史观测成员

在本地授权的 **Observation Replay** 中，可选择记录当前 Player 或 Debug Observer 的事件。录制保留同一采样的生效区域及有界成员标识。历史地图仅在已录制的视口里标出成员，可独立展开 ID 列表。可用已录制成员使用稳定的无符号十进制标识。缺少此字段的旧档案继续提供原有回放。

### 跨 Worker 调试投影

跨 Worker Runtime 读路径支持临时 Debug Observer。投影共享 Runtime 形状、迟滞与容量语义，使用被授权的 Mesh 空间读取构建真实成员，保留修订与最后一次采样。使用实体锚点时，区域读取前后检查锚点。来源不可用或锚点移动时保留先前样本，后续可重试。投影由调用方显式采样和销毁，生命周期随宿主，玩家 Profile 和会话独立。见 [ADR 023](../decisions/ADR-023-mesh-debug-observer-projection.md) 与 [E111](verification-evidence.md#e111-真正的跨-worker-debug-observer-runtime)。

具备生产 mTLS 和显式 Debug Observer 操作授权的 Mesh Gateway，可经过标准接口与 wfctl 创建、配置、重同步和关闭调试租约。启动时配置 `-management-control -management-debug-observer-control -management-debug-observer-max-extent 16`，数值按诊断空间尺度设定，限制包含迟滞的单轴半宽或半径。诊断源 `mesh-public-runtime-query` 复用实际授权逻辑实体读取。五分钟租约绑定 Gateway 进程、World 和 Space，复用配置修订检查与有限容量。Gateway 重启后回收，玩家配置与持久化状态保持独立。见 [E112](verification-evidence.md#e112-跨-worker-debug-observer-management-和-wfctl)。

Mesh Gateway 广告 `debug-observer-events` 时，可在事件 API 以 `debugObserver` 精确读取原生调试观察历史。使用独立日志代际和既有分页游标。范围包含观察创建、配置变更与拒绝、启停、样本成员变化、显式 Resync 和关闭。启用 Management Trace 时，实际配置和该次真实成员响应可关联到同一 Gateway 操作。诊断客户端以事件来源 Gateway 区分此独立日志与玩家投影日志。见 [E114](verification-evidence.md#e114-跨-worker-debug-observer-原生生命周期及-trace)。

### Mesh Debug Observer recording / 分布式调试观察者录制

在具备诊断权限的 Studio 中检查所选的 Gateway Debug Observer，打开 **Replay** 并选中 **Include Debug Observer #ID events**，再开始录制。归档保留当前 World、Space、实际 Gateway ID 和进程实例、授权成员样本、配置形状及限定游标的原生事件。历史区域和选中的真实观察成员在录制画面其数据可用时重放。生产 Studio 的该路径只读。观察档案保持与旧版本兼容；包含具体 Gateway 来源的新档案会校验独立进程及游标身份。用 `wfctl recordings inspect -file FILE` 可以独立验收该格式。

For a connected Mesh Gateway, explicit Observer recording preserves the exact source and process incarnation. Native configuration and membership evidence remains scoped to that Observer. The browser and wfctl both validate the source against the recorded Space. The replay renderer uses archived samples.

### Gateway Profiler / Gateway 指标

`gateway.debug_observer` 是实际提供游标的 Gateway 进程。其 `observers.debug.open` 仅计未过期租约；两个配置操作计数器来自游标实际发出的配置改变和拒绝。传输层授权拒绝由独立审计记录。Studio 的生产 Profiler 仅为诊断角色读取预先配置并验证过的 Gateway 指标。来源或进程代际变化时，样本历史按进程分别显示。

These gauges and counters are read from the Runtime-hosted Gateway and remain separate from Worker tick or player metrics. The Gateway process must opt in to Debug Observer controls.

### Export and replay a Debug AOI scenario / 导出调试观察场景

在内建 Sandbox 场景选择已生效的 Debug Observer，在 Inspector 点击 **Export AOI scenario**。支持固定坐标、当前场景 actor 和 target 锚点。导出的 v1 项目文件记录创建默认值及实际覆写，断言重建后的生效配置并关闭观察者。导出只使用 Runtime 已接受的状态。当前世界的动态成员可从录制查看；项目用例可以另写已知初始数据的 `members` 断言。

```bash
wfctl scenarios run -catalog debug-aoi-1.json -id debug-aoi-1 -junit /tmp/debug-aoi.xml
go run ./cmd/studiod -sandbox -scenario-catalog debug-aoi-1.json
```

在使用第二条命令启动的 Sandbox 中通过 Test Lab 选择该用例。可信项目目录支持 `create-debug-observer`、`configure-debug-observer`、`reset-debug-observer`、`resync-debug-observer`、`assert-debug-observer` 和 `remove-debug-observer`。使用稳定的场景内 alias。所有实际配置、修订及成员都取自 Runtime 的 Management 契约。

The export recreates a validated configuration in the corresponding isolated, built-in world. It preserves either the original fixed anchor or a scenario entity alias. Live membership and trajectory remain independent of the exported fixture state.

也可从 **Commands** 搜索 **Export Debug AOI scenario**。当前 Inspector 必须选择可导出的调试观察者，并退出有效配置草稿。Player Observer 的导出命令显示为 **Export Player AOI scenario**。

**Membership reconciliation** 以整数纳秒显示真实 Runtime 对已授权成员的排序、集合变化和投影增量耗时。该子区间不含地理查询、Worker 网络、事件发送和浏览器渲染。**Sample elapsed** 仍显示实际整体采样。旧 Management 源省略新字段时显示 Unavailable。

### 周期 Debug Observer

Sandbox Inspector 的 **Update interval** 支持手动及 250–5000 毫秒的常用档位。Management 和 wfctl 接受区间内的整毫秒。Apply 后显示 Runtime 确认的生效间隔。选中的 Inspector 只读取留存快照。自动采样由 Management 租约调度，通过同一 Runtime 游标获取真实成员。对照观察者仍以各自的实际采样时间比较。停用、移除、租约到期和宿主停止会结束定时采样。重置恢复创建时的采样模式。

See [ADR-025](../decisions/ADR-025-bounded-debug-observer-sampling.md) for cadence limits, read deadlines and the isolation from player sampling.

共享场景 `await-debug-membership` 用只读查询等待已启用周期采样的 Debug Observer 返回完全匹配的成员集。它接受空数组验证区域无人，使用与 `await-player-membership` 一样的超时范围。参考 `project-periodic-debug-observer`，它在真实移动后等待固定锚点区域变空，随后检查跨 Cell 并关闭隔离租约。

Inspector 的 **Periodic sampling** 分别说明等待、成功、超时和不可用。超时或来源不可用沿用上一次成功结果并明确标注。**Sampled** 仍指最近一次成功的采样。新周期成功时同步真实成员。

## Production Studio

A configured Studio connection can forward temporary Debug Observer writes to one or more of its existing `observerGateways`. Each `observerControls` entry binds the same HTTPS origin to an expected Gateway node ID and a separate write token file. The Gateway must also enable `debug-observer` and authorize that token for the exact World and Space. Store the certificate and token files outside the static assets directory.

```json
{
  "id": "world-a",
  "observerControls": [
    {
      "source": "debug-gateway",
      "origin": "https://127.0.0.1:9444",
      "tokenFile": "/etc/worldfabric/credentials/debug-control.token"
    }
  ],
  "auditFile": "/var/lib/worldfabric/audit/world-a.json"
}
```

Merge these fields into a complete Production connection with the same origin configured in `observerGateways`. An Operator or Administrator certificate principal also needs `"debugObserverConnections": ["world-a"]` and ordinary connection access. The Inspector discovers permission via `spaces[].debugObserverSources[].canConfigure`. The browser supplies the World Runtime instance and the selected Gateway instance. Studio validates both instances and uses the separately configured server credential. Revision checks, lease limits and effective configuration remain Gateway functions. The private operation journal and World Administration view record the Studio principal, Gateway, operation, accepted revision and HTTP result. A Debug-only grant reveals only Debug operation rows.

生产工作台默认只读。启用远程调试需要固定只读 Gateway、单独写凭据、工作台证书授权和本地私有审计文件。写请求核对世界实例、Gateway 节点与 Gateway 进程代际。Inspector 通过 Capability 决定可编辑状态。调试写入只能修改临时租约。玩家观察配置由游戏 Profile 和现有正式权限路径维护。

### Undo and redo / 撤销与重做

An editable Debug or Player Observer keeps up to 16 accepted edits in its current Inspector session. Each reversal or replay sends a normal configure or reset request with the current Runtime revision. An external change invalidates the session history when detected, and the Runtime rejects a stale request before the panel reloads valid state.

Debug 和 Player Observer 的撤销与重做都按照当前 Runtime 配置修订提交。检测到外部修改后，检查器清空过期记录并重新加载。一条历史操作只对应一次正式配置或重置请求。

### Managed distributed scenario / 托管分布式场景

Select **Debug Observer configuration during Worker handoff** in Test Lab, or use the managed binary installation with wfctl. The scenario owns a local etcd, Coordinator, Gateway and two Workers. It changes a fixed Debug Observer during an actual held TargetReady transition, confirms a published receipt after authority moves, verifies Developer write rejection and then checks the real new membership, resync and native Trace before process cleanup.

```bash
make studio-chaos-binaries
go run ./cmd/wfctl scenarios run -sandbox-binaries web/studio/.build/chaos   -id debug-observer-cross-worker-handoff -junit /tmp/debug-observer-handoff.xml
```

该场景通过临时回环 mTLS 访问正式 Management API。配置在实际 TargetReady 阶段由 Gateway 接受，后续观察覆盖真正完成权威交接的实体。测试执行、权限校验、证据采集及清理使用同一受管场景。

### Debug Observer density through wfctl / 通过 CLI 检查调试观察者密度

`wfctl observers density -runtime https://127.0.0.1:PORT -world WORLD -space SPACE` reads the bounded Local Management density report. Use the standard Management credentials for the deployment. Studio and wfctl consume the same versioned report.

该透视按最近已生效的中心所在 Cell 计数。返回拓扑修订、采样时间和范围外中心数。各中心的保留样本具有独立采样时间。支持范围由 `debug-observer-density` 声明。

### Retained Player Observer centers / 玩家观察者保留中心

Studio can draw retained Player Observer centers by Cell for Local MMO and a selected Mesh Gateway. The diagnostics report counts completed projections and separately reports open sessions without a usable registered sample. Multiple projections of one player count as separate sessions. The report carries no player identifiers and is unavailable in the player view.

从支持 `player-observer-density` 的本地 MMO Runtime 或 Mesh Gateway 读取 `wfctl observers player-density -world W -space S`。使用 `-runtime` 和适用的 mTLS 选项选择目标。诊断角色通过已有授权读取。每次查询至多读取 128 个保留中心，不执行新的游戏观察或修改其 Membership。未完成观察、注册上限以外的会话及忙碌时无法读取的会话均单列。此数据是多个带实际采样时间的投影。

### Authorized Player Observer writes in Production / 生产玩家 AOI

Production can explicitly grant Player Observer writes through an existing scoped Gateway. An Operator needs a connection grant and the Gateway must advertise the control capability to its dedicated write credential. The Studio requires confirmation of the source instance, action, entity and current revision. Audit history records the targeted operation and revision outcome.

生产配置通过 `playerObserverControls` 为既有 `observerGateways` 中的源配置独立写入凭据，并通过 `playerObserverConnections` 授予指定身份。Player 与 Debug 的写入凭据、授权及审计可见性各自独立。Studio 按实际源能力开放编辑。Apply、重置、Undo、Redo 均使用同一授权检查和目标确认，随后由 Gateway 的 Profile 策略及修订检查执行。请求获接受后，实际玩家成员仍由下一次游戏采样产生。

The open Gateway inspector refreshes the authorized retained projection every two seconds, with at most one outstanding background request. It pauses when collapsed, hidden, writing, or selecting a different source. The inspector waits for the matching configuration revision and displays an unavailable state if the read fails. This refresh reads the completed projection and does not request a new game sample.

展开的 Gateway 检查器每两秒读取保留的、已授权的玩家投影，同一时间最多一个后台读取。折叠、页面隐藏、提交或切换观察源时取消该读取。检查器仅显示与当前配置修订匹配的成员。读取失败时显示不可用，游戏采样仍由游戏客户端触发。

A Player recording can include the selected Gateway's retained projection and native events. Import and CLI inspection verify the Gateway instance, profile Observer identity, World and Space. Replay uses the recorded shape and membership and disables live AOI edits.

生产玩家 AOI 录制可以包含所选 Gateway 的实际保留投影和原生事件。回放使用归档的区域和成员。浏览器与 wfctl 都验证来源实例、观察者 ID、World 和 Space。回放工作区禁用真实 AOI 编辑。

### MMO AOI 排除统计 / MMO AOI exclusions

具备该诊断的 MMO Player Observer 保留实际投影的候选排除统计。Runtime 按生效进入或退出区域、Profile Visibility Policy、Max Entities 依次评估，每个已由 Runtime 查询返回的候选最多计入一项。Inspector 和管理视角的 AOI 图例可显示相同样本的统计。统计字段只有数量。受控游戏视角中的实体和位置仍来自授权投影。未采样或没有对应诊断的场景显示 Unavailable。

MMO's retained projection can report the count excluded at each of the three selection stages. The Management route requires diagnostics access. Counts describe the Runtime candidate set for that sample, and the game stream only carries the authorized projection. [Runtime, browser and access verification](verification-evidence.md#e346-mmo-投影的实际排除候选统计)
