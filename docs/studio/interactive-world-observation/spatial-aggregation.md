# 分层空间瓦片

每个已启用的 Space 用自己的 Bounds 划分瓦片。零级覆盖整个 Space，层级 `L` 有 `2^L` 行与列，坐标向 X、Y 正方向增长。返回顺序为先行后列，左下边界归该瓦片，内部最大边界归邻瓦片。镜像 World / Space 数据使用各自的独立索引。

`SpatialTileDepth` 可按 Space 配置为 1 至 10，取零时关闭。只有非空瓦片占用索引条目。产生、移除和跨叶移动时更新计数，跨级更新到共同祖先为止。拓扑版本单独返回。瓦片修订只跟踪实体数及空间分布。

观察 API 返回同一 Space 读取临界区的一致快照。根瓦片来自 canonical 实体目录。Ghost 和已加载视口实体分别有各自的观测语义。时间戳表示快照时间，`coverage: complete` 表示已返回区内统计完整，非整图请求仍然可以取得同一时点的 Space 总数。每页最多 256 个瓦片。

标准 SLG 沙盒默认启用 Runtime 瓦片及 city、troop 类型索引。事件驱动工况可在 World Explorer 启用 Auto LOD，然后按 ID 查询部队的权威、路线组件和待执行计划定时器。固定 Tick 的速度调度计数仍由各模式的 Capability 表达。 [真实 Chromium 证据](verification-evidence.md#e293-slg-全图聚合下的真实实体检查)

## Worker 与固定归属 Mesh

配置 `spatial_tile_depth` 启用真实 Worker 发布瓦片。实体移入、移出和跨瓦片移动从 Feed 已接受的同一批变化更新。Ghost 从独立缓存观测。带有权威迁移的持久化 Worker 提供带修订的 `projectedCount`；固定归属 Mesh 在实际覆盖的 Worker 上合并互斥统计。部分失联时列出缺失来源，缺失 Cell 在地图标明。同一请求没有可用来源时返回不可用。

每个 Worker 保留自身实例、索引修订、发布序号与采样时间。合计不代表同一时刻的分布式状态。见 [ADR-020](../decisions/ADR-020-worker-publication-spatial-tiles.md)。

## 持久化 Space 权威样本

在一个持久化 Worker 上启用 `-management-committed-tiles`。`view=committed` 在同一 Store 修订读取权威拓扑、实体与适用的压缩运动页。每个实体只计其已提交位置。Studio 分别显示已提交计数和连接状态。配置的采样 Worker 可达、权威 Store 可读时，其他 Worker 停止后仍可观测完整的已提交 Space。

```bash
wfctl worlds overview -runtime http://127.0.0.1:17001 -committed
make studio-committed-tiles-e2e
```

能力 `committed-authority-spatial-tiles` 支持按已提交权威节点过滤，`view=committed&authority=east` 返回同修订的整 Space 与瓦片计数，以及 `authorityNode`。查询节点和采样 Worker 可不同。缺少匹配的已提交条目时返回零。固定网格瓦片、坐标分页和 NDJSON 使用相同语义。CLI 可传入 `-authority east`。Worker 发布量仍通过 `-worker east` 单独查询。托管监听器要求诊断权限和现有 World、Space 授权。

带有 `spatial-authority-counts` 能力的持久化 Mesh 可以请求 `group=authority`。World Explorer 的 Committed authority distribution 使用与瓦片相同的已提交修订显示整 Space 各权威节点的逻辑实体计数。独立的 Provider 字段表示观测来源。最多支持 512 个已配置权威节点。已提交范围和权限边界与同一瓦片流一致。

发现 `spatial-region-authority-counts` 时，使用 `view=committed&group=region-authority` 请求当前完整瓦片窗口的已提交权威分组。分组与瓦片共享一个存储修订。`authorityCountsScope=tile-window`，空数组表示该窗口没有逻辑实体，`logicalCount` 保持 Space 总量。有限查询最多执行 8,192 次「权威节点 × 瓦片」读取。可从 World Explorer 中展开 Tile window authority distribution，或执行 `wfctl worlds tiles -runtime "$WF_MANAGEMENT_URL" -group-region-authority -level 2 -tiles-wide 2`。 存在可验证的 Cell 布局时，同页返回 `spatialWorkerCounts.workers`。黏性权威跨 Cell 时，两组统计允许不同。

发现 `committed-spatial-tile-movers` 时，`view=committed&population=committed-movers` 查询实际持久化有效速度非零的逻辑实体。有限瓦片、区域查询与 NDJSON 使用同一修订的有效位置和速度，排除 Ghost。在 Studio 中选择 Mover density 或运行 `wfctl worlds overview -runtime "$WF_MANAGEMENT_URL" -population committed-movers`。已录制视图保留此筛选。没有持久速度的事件路线不纳入该统计。 [实测](verification-evidence.md#e287-持久双-worker-移动者瓦片订阅和回放)

具备 `spatial-region-timer-counts` 能力的持久化 Worker 接受 `view=committed&group=region-timers`。返回的 `regionalPersistentTimers` 统计已提交且待执行的定时器，按当前目标实体的持久化位置归入完整瓦片，和同页实体计数共享一个修订。查询是有限的，支持空间区域选择。用 `wfctl worlds tiles -runtime "$WF_MANAGEMENT_URL" -group-region-timers -level 2 -tiles-wide 2` 独立读取。



完整计数来自已提交数据。Worker 的未提交模拟进度、Worker 视角和失联诊断有独立语义。资源上限和对账机制见 [ADR-021](../decisions/ADR-021-durable-authority-spatial-tiles.md)。

## Management API and CLI

Use the normal Management authentication, instance selection and World / Space scope. The endpoint requires the diagnostics permission when exposed by the protected listener. Viewer principals do not discover tile depth or read aggregates.

```bash
wfctl worlds overview -runtime http://127.0.0.1:17001
wfctl worlds tiles -runtime http://127.0.0.1:17001 -level 4 -tiles-wide 16 -tiles-high 16
```

See [Management API v1](../../management-api/README.md#spatial-tiles) for the wire contract and [verification evidence](verification-evidence.md) for the reference Runtime.

## Studio Auto LOD

World Explorer 会在当前 Space 支持分层查询时提供 Auto LOD。远景以真实 Runtime 瓦片为数据源，近景恢复原有详细实体订阅。中间区间采用不同的进出阈值，减少视图在临界缩放处反复切换。按 Home 可回到全图。统计注明 Space 范围、瓦片层级、瓦片数量和逻辑实体总数。远景通过有界订阅接收首张快照及后续变化瓦片，完整视口关闭时取消订阅。每个窗口最多 256 个瓦片。选定实体仍可通过正式检查接口查看。

The Studio proxy follows the selected instance, World and Space. Production uses the diagnostics privilege for aggregate data. Each browser request belongs to the current tile window. Changes in the viewport or instance cancel the superseded request. Each reopened window starts with a fresh stream generation. A missing or repeated sequence invalidates the baseline and triggers a fresh snapshot. Capability discovery selects the available world or Worker view. The Studio server can sample an older Management endpoint through its finite tile reads. Entity type and Cell filters keep their existing detailed-observation semantics.

已验证独立 `worldd` 和真实 Chromium，见 [E08](verification-evidence.md#e08-studio-自动-lod)。

## 瓦片与详细视口交接

若新瓦片窗口或详细视口基线尚未到达，地图可在当前 Instance、World、Space、拓扑和观察范围内短暂保留最后一页有交集的真实瓦片。状态显示过期及等待目标，样本最多保留五秒。权限拒绝会清空样本。确认新详细快照后，地图以一次状态切换移除瓦片并显示实体。没有可用的上一页时显示加载状态。Studio 继续取消旧的瓦片或详细流。

## 详细视口的密度与查询预算

Auto LOD 利用覆盖当前视口的完整 Runtime 瓦片，计算相交 Tile 的逻辑实体计数和。这个值是可能进入详细视口的保守上界。预算沿用当前详细视口模式的配置。密度触发聚合后，上界降到预算的 80% 才退出，以减少来回切换。部分覆盖和 Worker 投影的计数继续以服务端的 Coverage 语义显示。

即使密度可接受，Runtime 仍可因空间查询扫描工作过大而拒绝当前视口。Studio 仅对被拒绝的同范围及同详细模式回退到聚合。继续缩小或改变视口会重新评估。用户可从 Inspector 精确检查已知实体。

视口发布同时包含当前画布的 CSS 像素宽高。客户端以 24 像素作为每轴的瓦片预算单位，计算数量后限制在 1–256。小画布可采用更粗一级，仍完整覆盖对应地图范围。服务端预算和协议限制保持适用。

### 初次打开超大地图

支持空间聚合的 Space，按空间边界和 Chunk 尺寸估算范围。范围超过 4,096 个 Chunk 时，World Explorer 默认打开 Auto LOD，从全局真实瓦片开始。用户可以切换 Auto LOD。这里的阈值只决定初始显示方式。权限、服务端查询预算、密度反馈和视口阈值继续独立生效。

### 录制和回放

在聚合数据就绪后，于 Replay 选择 **Record aggregates**。在常规详细视口可用 **Record viewport**。缩放切换数据源时，会写入新流的实际快照，随后继续记录限定窗口内的真实增量。档案回放显示实际瓦片、覆盖语义、缺失 Worker 元数据、采样时间和保存的 LOD，可在详细实体与瓦片之间按时间轴定位。

包含瓦片的导出采用 Observation Recording v3。详细视口档案仍可用 v2，保留 v1 和 v2 读取。与原有录制共用 4 MiB 数据与 240 帧上限。SHA-256 校验和加上版本、范围、瓦片预算和连续性验证覆盖内容损坏。使用以下命令检查浏览器导出的原文件。

```bash
go run ./cmd/wfctl recordings inspect -file worldfabric-observation.json
```

## 实体类型分类瓦片

单进程宿主可在 Space 启用 `SpatialTileDepth` 并配置至多 16 个 `SpatialTileKinds`。每个分类复用原有网格的不可变坐标边界，另有稀疏计数及独立修订。只在原有逻辑实体创建、跨瓦片运动、删除时更新所登记分类。没有遍历全 Space 或把 Ghost 加入分类。没有预分配空瓦片。普通未过滤查询仍读取全 Space。分类查询在 `entityKind` 明示同范围分类统计。

画布的 **Entity type filter** 提示已索引分类。全图模式可实时切换这些分类，未知类型保留详细视口查询。切换分类结束原订阅，旧数据不能覆盖新分类。现有 Mesh 和已提交存储聚合不接受分类参数。正式订阅、CLI、归档及生产诊断权限沿用相同协议。

在共享场景中可给 `assert-world-tiles` 传 `entityKind`。字段为空时检查全 Space，设置时检查通过 Capability Discovery 暴露的分类。示例见 [项目场景](../../../scenario/standard/testdata/project-catalog.json)。

The local Runtime can materialize exact per-kind tile counts with an explicit list per Space. Filtered pages and recordings retain the category in their scope. Unfiltered totals remain available through the same Management route. The Mesh modes currently expose their existing unfiltered aggregates.

浏览器在当前观察作用域暂存最近四个瓦片窗口，使用单调时间限制旧窗口为五秒。返回同一瓦片窗口优先展示其实际旧样本，带过期状态并重新请求正式基线。连接、World、Space、拓扑、Worker、提交视图、分类或权限切换会清理对应缓存。缓存仅用于浏览器表现，新订阅继续执行受限的 Runtime 查询。

### 持久化瓦片提供者接管

同一 Studio 集群可连接多台启用了 `-management-committed-tiles` 的 Worker。当前来源失联时，在现有查询预算内尝试另一个已经配置的来源。生产连接使用部署指定的存储 Cluster ID。开发连接在首次成功样本中固定实际存储谱系。拒绝不同谱系或低于已发布修订的候选，拒绝的权限不会通过改走其他提供者绕开。统一公开深度使用已配置提供者支持的最小值。

来源切换时原生瓦片传输发送新基线，地图显示实际 Provider、修订、采样及独立连接状态。已预热、同修订的备用可以保留连续流。落后的备用须刷新后才可用，客户端按现有规则重连。

### 局部细节与实时聚合 / Local detail over live aggregates

启用 Auto LOD 后，聚合视图中的 Local detail 可在地图中心叠加真实实体。细节区宽和高最多为当前裁剪视口的四分之一，同时各轴最多八个 Chunk。完整 Runtime 瓦片覆盖提供区域真实数量的上界，超出标准视口 512 实体限制时保留聚合并显示状态。中键平移或缩放后，旧详情范围失效，由新订阅的快照恢复。选中实体可继续通过原检查接口精确观察。

Enable **Local detail** in the aggregate view to draw a bounded live Runtime viewport at the camera center. Its width and height each remain within a quarter of the clipped view and eight chunks. The existing standard viewport enforces its 512-entity limit alongside the tile coverage check. Overview counts retain their aggregate scope. Each new camera region waits for its own detail baseline. Recording retains the aggregate track.

已提交视图中可打开 **Committed authority distribution** 并选择一个节点。地图用节点颜色显示服务端筛选后的真实瓦片，状态栏标明该节点的计数。选择 **Clear authority filter** 返回完整 Space。筛选时暂停未按权威过滤的普通详细视口。观察录制及回放保留筛选节点。

## 同修订实体类型分布

支持 `spatial-tile-kind-counts` 的本地 Space，可用有限 `group=kind` 查询读取当前瓦片页的分类和 `other` 汇总。已配置分类即使计数为零也会出现。分类及未归类实体合计等于返回页瓦片的逻辑实体数量。`logicalCount` 继续表示完整 Space 的总数。World 坐标分页中的每页给出其完整瓦片的分布及独立采样修订。读取最多 16 个配置分类、256 个 Tile，复用已有增量索引并在同一 Runtime 读锁采集，遍历与实体总数无关。有限 API 使用既有诊断授权，分类组当前覆盖单进程原子 Space。

```bash
wfctl worlds overview -runtime "$WF_MANAGEMENT_URL" -group-kinds
wfctl worlds tiles -runtime "$WF_MANAGEMENT_URL" -level 2 -tiles-wide 2 -tiles-high 1 -group-kinds
```

Studio 全景与区域聚合可展开 **Entity type distribution**。面板显示用于统计的采样修订和时间。选择分类可切换已有的精确分类密度图。

### 已提交权威窗口的实体分类

在启用已提交瓦片观测的持久化 Mesh 配置中，可设置 `committed_spatial_tile_kinds`，最多 16 个类型。各观测提供者应使用一致的类型配置。空间分类与主计数来源是同一持久化修订，按实际已提交逻辑记录计算。Ready 期间不计入目标预备记录，提交时跟随权威对象，压缩运动读取当前有效位置。下线的 Worker 不会把已提交对象清空。分类与未归类余量按所请求的完整 Tile 页统计。浏览器聚合视图保留该范围、采样时间与修订。

```bash
wfctl worlds overview -runtime "$WF_MANAGEMENT_URL" -committed -group-kinds
```

具备正式拓扑诊断能力时，全景可展开 **Cluster health**。该区域使用相同 World、Space 和连接的实际拓扑探测，标明节点就绪、无法访问及部分样本。健康采样和瓦片各自保留时间。持久化全图在 Worker 掉线时可以继续显示其已提交实体。

### 已提交类型区域与可视覆盖

持久化 Mesh 节点启用并公布匹配的有限类型索引后，可使用 `view=committed&kind=<kind>` 执行空间瓦片查询、带页码的区域查询和实时订阅。命令行示例为 `wfctl worlds tiles -runtime <management-origin> -committed -kind <kind>`。聚合来源共享存储谱系和单一持久化修订，旧来源在未公布筛选能力时不参与这项读取。未配置类型保留详细观察，已配置但为空的类型返回精确零。筛选结果与分组权限沿用 Management 的诊断授权。

世界地图仅对当前采样瓦片覆盖范围绘制标记。单斜线标记正在等待新样本时保留的历史范围，最长保留五秒。交叉区域是 Runtime 明确报告的未连接 Worker 归属区与当前采样及视口的交集。已提交数据和当前集群健康分别报告。

### 已调度移动实体

固定 Tick Space 可通过 `SpatialTileMovers` 启用同一稀疏网格上的独立计数。启停使用真实非零速度调度成员，位置来自当前逻辑实体。受地图约束而暂时不位移的已调度实体仍计入。瞬时位移、事件驱动队列和副本各有独立语义。仅当授权能力与 Space 启用状态同时满足时，World Explorer 的 Auto LOD 提供 **Mover density**。

展开 **Aggregate sample** 可比较当前范围的 Space 总量与本次实际返回瓦片内的小计。固定归属样本说明读取了独立的 Worker 发布。持久化样本说明按单一存储修订精确计数。故障时，已知计数和缺失来源按实际样本展示。保留的旧窗口保留原采样时间和旧样本标记。

**Ghost density** 使用 Worker 已持有的边界区域。每条边带的面积来自真实查询，颜色反映同一图层中实际副本数除以区域面积后的相对密度。已确认空边带保留轮廓。已知边带失联时画交叉线，并省略计数。范围限于部署启用及已选择的边带，独立于世界逻辑实体计数和玩家授权成员。

### World 与 Space 计数

单进程 World 可通过 `/management/v1/worlds/overview` 和 `wfctl worlds overview -all-spaces` 读取全部 Space 的逻辑实体计数。各 Space 保留自己的界址、拓扑版本和采样时间。完整覆盖时显示 World 总量，部分覆盖时显示已知总量及缺失 Space。各 Space 独立采样，没有全 World 事务时钟。Ghost 和详细浏览器数据不参与逻辑计数。具有多个 Space 且获得诊断授权时，World Explorer 工具栏以 **World population** 显示并可切换实际 Space。

The World population route reports one authoritative sample per Space. A partial response carries the known subtotal and missing Space IDs. Comparison timestamps belong to their individual Space samples. Existing tile and viewport entries continue to describe a single Space.

### Active spatial tile metrics / 活动瓦片指标

`spatial.tiles.active` 是单进程主层级索引或单个 Worker 发布中全部非空层级格数，含非空根。空且可用的索引返回零。未启用、未就绪或 Worker 拓扑不一致时省略。 `spatial.committed.tiles.active` 是提供者实际物化的可用持久化样本，采用原始样本时间，不触发额外存储读取。多个 Worker 读到同一持久化世界时仍分别显示各自来源，无需合计。类别和权威辅助索引不加入主索引格数。

These gauges count occupied coordinates across the available hierarchy levels, including the occupied root. The top-level committed gauge reports a provider's retained authoritative sample with its original timestamp. An unavailable sample produces no current gauge.

### Tile query duration / 瓦片页查询耗时

在 Profiler 选择 `studio.observation.tiles.query_duration`，可查看实际成功瓦片 JSON 查询的毫秒分布。时间涵盖 Studio 查找受授权来源、完成上游查询和服务端写入。作用域为连接实例、World 和 Space。拒绝、取消、写入出错及空历史不会成为成功耗时。浏览器传输与绘制、观测流及 Runtime tick 各自独立计量。

The bounded histogram measures successful scoped tile JSON requests at the Studio server. Runtime work, network transfer and browser rendering have independent measurements.

共享场景的 `record-tile-revision` 保存当前实例及 Space 中完整 Level 1 瓦片页。后续 `assert-tile-revision` 通过 `tileBaseline` 引用前置步骤，并要求页修订前进且至少一个瓦片的真实计数变化。两步须使用相同的 `entityKind`。它遵循现有 Management 页修订契约。单个瓦片没有单独的修订字段。

### Committed tile diagnostics / 持久瓦片诊断

Each nominated Worker owns its materialization and publishes one pair of cache counters. The cache is internal to the authorized Management backend. A warm read uses a usable sample at a real storage revision. A cold or stale read records a miss before waiting for refresh. Counter resets are scoped to the Worker instance. The last materialization delay measures from source sampling to publication within that process. It cannot identify how old an upstream commit is or how much data another Worker has processed.

双 Worker 真值以各自存储谱系和发布时刻解释。固定 Runtime 的同步瓦片维护时间与持久化物化阶段独立计量。现有生产诊断权限适用于两类指标。

### World overview from Mesh sources / Mesh 世界概览

With a complete fixed-ownership roster, Studio reports the exact observed logical Space population from the unfiltered root tile. A Worker outage makes that Space missing in the World report even when separate regional tile reads can still return partial data. A durable Space derives its overview from the committed root at a recorded revision, independent of another Worker's health. A nominated Worker also exposes the standard Management World Overview interface to wfctl. Pending-command and Observer counts are absent when the materializer does not measure them.

固定归属 Mesh 只在归属范围完整时将整个 Space 纳入总量。持久化 Mesh 由已提交根瓦片提供真实计数，可在另一 Worker 失联期间继续更新。世界级数据的来源修订与运行节点健康各自独立验证。

### Cross-runtime Production World overview / 跨 Runtime 的 Production World 概览

`worldRosters` is an optional Production Studio configuration. Each World entry enumerates two to eight fixed `connection` / `space` pairs. Each named connection must expose exactly the configured single Space and World through the versioned Management contract. Studio queries with bound server-owned credentials and returns a known subtotal, per-Space lineage and missing Space IDs. Access requires diagnostics and grants for every listed connection. A principal with only one connection sees only its normal standalone result. Switching Spaces starts a new normal Management connection scope.

```json
{
  "worldRosters": [{
    "world": "mesh-demo",
    "sources": [
      {"connection": "surface", "space": "surface"},
      {"connection": "caverns", "space": "caverns"}
    ]
  }]
}
```

由服务端显式配置同一 World 的不同持久 Space。各 Space 保留自己的拓扑、采样时间、存储修订和 Management 源实例。跨 Space 没有共用事务时钟。停机一侧的 Space 报告为缺失。跨 Runtime 名单由 Studio 聚合，Runtime Management 与直接 wfctl 继续提供其连接实际拥有的 World 范围。

### Runtime Cell census / 正式 Cell 双计数

Local World Overview can include exact spatial and authority counts for each configured Cell in the same Space sample. The roster includes Cells with a verified zero count. Sticky ownership can keep authority in one Cell while the entity contributes to the spatial count in another Cell. A canonical entity contributes once to each dimension. For more than 64 Cells or identifiers that exceed the wire budget, the optional census is absent while the Space total remains available.

本地 Runtime 同步维护空间 Cell 与权威 Cell 的独立计数。保持同一权威的实体跨界时，只有空间计数改变。Ghost 不进入任一逻辑计数。World Explorer 在全 Space 概览中展示服务端回传的两列计数。Profiler 的视口样本继续明确标识可见范围。

Durable Spaces with committed tiles also provide a bounded Cell census from one storage revision. The reader combines the committed topology, effective motion data and authority placement before updating the totals. A Ready target adds zero entries. After Commit, the canonical entity contributes once to each dimension. The census can be served by a healthy provider from the same storage lineage during a Worker outage. Connectivity stays visible separately.

持久 Space 从同一存储修订读取已提交拓扑、有效运动和权威位置。正式有限查询使用 `view=committed&group=cell`，自动概览携带相同计数。只在公开 `spatial-cell-counts` 能力且全 Cell 名册符合预算时提供分组，按现有 Production 诊断及 World/Space 权限管理。

When the committed Cell roster identifies its owning Workers, World Overview also returns a separate Worker distribution for that Space. The two count columns come from the same stored topology and root rather than from contact with currently connected Workers. A failed node can still have committed placements. Studio scopes its retained overview to the selected connection, instance, World and expected Space roster.

持久名册可明确各 Cell 的 Worker 归属时，服务端同时给出全 Space Worker 双分布。某节点离线仍可拥有已提交实体，连接健康在独立状态中展示。连接和世界切换期间旧样本不显示在新范围。

### Positioned pending timers / 已定位待执行定时器

Local Runtime reports pending scheduled commands grouped by the live target's current spatial Cell. The reported count moves with the target and follows topology changes. Authority ownership, replicas and the destination of a future command leave this tally unchanged. A queued command with a despawned target remains in the scheduler under the existing lifecycle and is excluded from the positioned subtotal. Management advertises `positioned-timer-population`, includes `positionedTimers` for a sampled Space, and includes `pendingTimers` for every Cell in its bounded roster.

单进程正式概览可返回待执行命令的空间 Cell 分布。地图 **Timer hotspots** 显示有排队命令的目标区域和合计。已卸载目标无法定位，保留其原队列生命周期。地图从同一个受权限保护的 World Overview 读取，无详情实体扫描。分布式持久 Timer 尚无同修订的空间热点聚合。

### Debug Observer distribution / 调试观察者分布

The Local Management query groups enabled Debug Observers by the Cell containing their last accepted AOI center. It includes the topology revision, coverage of the configured Cell roster and the oldest and newest retained center timestamps. A valid center outside the Space is reported separately. Draft previews do not enter the observation. The data model treats separately sampled centers as independent.

本地 Studio 的 **Debug Observer density** 图层依据正式 Runtime 查询渲染各 Cell 的已启用调试观察者数。显示保留样本时间，未生效草稿不会改变热点。已关闭或失效租约的游标排除在外。本地 MMO 玩家观察者图层使用正式 `player-observer-density` 接口单独统计，保留独立的采样和权限语义。持久 Mesh 的 Debug 图层可选择独立 Gateway，并且仅在源实例及路由拓扑版本匹配时绘制。玩家 Observer 图层也可以选择独立 Gateway，合计以该源的保留投影为准。跨 Gateway 汇总仍待补充。

### Committed timer hotspots / 已提交持久计时器热点

A supported committed tile source carries `persistentTimers` on the complete, unfiltered `group=cell` root and on the corresponding World Overview Space sample. Counts reflect scheduled commands from the same committed authority records and storage revision as the census. For sticky authority, the target's effective position decides the Cell. Source changes within the same storage lineage preserve these semantics.

Studio 在 **Timer hotspots** 显示各 Cell 的已提交持久计时器。权威尚在准备时按原记录统计，提交后按新的实际空间位置统计，计时器执行或目标移除后更新。当前最多覆盖 64 个 Cell。旧聚合来源可省略此统计。此字段与本地 `pendingCommands` 或 `positionedTimers` 分开，详见联合验收 E161。

### Worker Tick Lag 图层

经过授权的 Studio 可通过诊断报告读取有时间戳、有就绪状态的 Worker Tick Lag Gauge。图层按拓扑配置的 Cell 所有权投影同一 Worker 样本。旧样本、未知来源和不可用 Worker 区域具有缺测标记。浏览器读取可取消，至多一个请求进行中。见 E164/T293。

当当前源支持 `observer-density-region` 时，图层可切换为按当前视口统计。区域限定条件由 Runtime 侧对保留中心执行。区域外已采样、源内未采样及在配置 Cell 外的中心各自表达。区内图层使用区内 Cell 或可见交集，不将区外中心扩散到画布。


### Fixed Mesh coverage scenario / 固定 Mesh 覆盖场景

The `fixed-mesh-spatial-coverage` scenario verifies complete, partial, and restored observations. It launches a disposable Coordinator and two fixed-ownership Workers. The observed counts are 2, 1, and 2. Only the partial observation lists East as missing. The restarted Worker has a new instance and receives a fresh marker for the restored sample. Run the same scenario as a managed Test Lab case or use wfctl.

固定归属场景启动隔离的 Coordinator 和两台 Worker，实际停止 East，再启动新代际。验收依次读取完整、部分和恢复后的真实瓦片与计数。部分覆盖只标记 East 缺失。重启后通过新的 East 实体恢复完整覆盖。Test Lab 和 wfctl 使用同一入口。

```sh
make studio-chaos-binaries
go run ./cmd/wfctl scenarios run -sandbox-binaries "$PWD/web/studio/.build/chaos"   -id fixed-mesh-spatial-coverage -junit /tmp/worldfabric-spatial-coverage.xml
```


### 持久化聚合诊断 / Committed aggregation diagnostics

`spatial.tiles.committed.revision_lag` 表示后台观察器已验证的目标 Store 修订与可用样本修订之差。诊断同时提供 `spatial.tiles.committed.materialization_delay`，单位为纳秒，衡量开始取样至完成发布。缺少有效样本时省略这两个 Gauge。该水位复用现有 Store 响应，遵守原管理权限及范围。多个命名空间共享 Store 时，修订差可包含其他写入。

The committed materializer exposes the revision gap between its latest validated Store read and its current usable publication. It also reports the elapsed time from the beginning of that read to publication. Both gauges come from the authority observer and are omitted when a usable sample is unavailable.


### 浏览器绘制预算 / Browser submission budget

活跃地图在远景瓦片超过 64 块时采集实际 CPU 提交耗时。连续六帧达到 20 毫秒会临时将查询上限降至 64 块。至少等待十秒，再根据连续十二帧低于或等于 8 毫秒的恢复样本回到画布常规预算。数据仍来自真实 Runtime 请求。地图状态提示预算变更，保留统计覆盖与逻辑总量。此行为只影响远景瓦片粒度。详细视口使用正式 Runtime 的原预算。

Studio can temporarily request a coarser aggregate window when actual map submission remains slow. The active map shows when its render budget reduces tile detail. Recovery uses a separate threshold and cooldown. Runtime totals and detail-query budgets retain their existing semantics. See [E261](verification-evidence.md#e261-浏览器实际-cpu-负载反馈驱动-runtime-瓦片预算).


### 平移窗口预取 / Tile prefetch while panning

观察页请求为当前视口多取一圈瓦片。平移过程中，当前同作用域的实时瓦片页有覆盖且可留出四分之一瓦片时，复用该请求。接近预留边沿时换到下一有界页。观察粒度变化、旧页大于当前预算或不再有效时重新取样。

The server page includes tile overscan. Panning retains a fresh, same-scope window that covers the camera and a quarter-tile reserve without exceeding the current query size. Near the reserve boundary, Studio starts the next bounded request while the current coverage still reaches the camera.

## World Overview 的实际移动者

本地 Space 在采样逻辑总数的同一读锁内获得已调度的速度人口，或按已排队位置指令的去重目标计数。持久 EventDriven 空间在完整 Cell 根聚合中读取同一已提交修订的计划移动者；持久其他受支持模式提供非零已提交速度的逻辑实体数。派生统计不改变位置、计时器或玩家可见性。旧响应或缺少合适源时省略字段。各 Space 按已有规则独立采样。 [真实 Runtime 与 Chromium](verification-evidence.md#e317-全世界观察面板的真实移动者)

The World Overview counts local scheduled or planned movers under the same read lock as the Space total. The durable path reads planned targets or logical entities with nonzero committed velocity from the same stored revision as the complete Cell census. Multiple queued position commands count their target once. A missing value means the sample did not provide a mover count. The World Overview retains independent timestamps across Spaces.

## Bounded Chunk density / 有界 Chunk 密度

本地 Runtime 可以用同一采样和工作限额读取最多 64 个物理 Chunk。Studio 在当前 Space 支持、用户已获诊断权限且足够接近时，将 **Chunk density** 图层绑定到真实批量查询。全景继续使用服务端稀疏瓦片，已加载视口的密度在回退时单独标示。移动相机换代会取消旧读取并校验实例、World、Space、拓扑与窗口。不同发布源不会混入同一页面。

At a close camera scale, **Chunk density** uses a bounded Runtime query for supported local Spaces with diagnostics grants. Its legend reports the number of sampled Chunks and the sample time. The view cancels superseded queries and checks their scope. Overview tiles and loaded-viewport density follow their respective source contracts. [Browser and wire evidence](verification-evidence.md#e326-真实批量-chunk-密度图层)

持久化 Chunk 计数复用已提交的稀疏瓦片树。只有物理 Chunk 与树的一层精确对齐时，Capability 才声明该能力。单个窗口只读一个存储修订及最多 64 个计数，不扫描实体或 Ghost。节点失联时保留同一存储谱系和适用拓扑，对详情连通状态单独标示。非对齐的持久布局继续使用常规聚合瓦片。 [真实跨 Worker 验收](verification-evidence.md#e329-持久化物理-chunk)

Durable Chunk density represents committed physical locations at one storage revision. When the physical grid aligns exactly with a configured tile level, the existing sparse index answers both single-Chunk and window queries. Worker connectivity and committed sample age remain separate.
