# 能力审计

审计基点为 `7641c56a1504be6f00226e99f5b2476d0e1605cb`。既有 Developer Platform 的验收记录见 [原矩阵](../acceptance-matrix.md)。本表按专项契约评估新增语义。

| 能力 | 基线状态 | 源码与证据 |
|---|---|---|
| Space 实体、Cell、Chunk、Ghost | Implemented and Verified | `engine/world/{space,cell,topology,query}.go` 维护单进程实体目录、空间归属及独立 Ghost。 |
| 当前 MMO AOI 与 SLG 可见性 | Implemented and Verified | `profiles/mmo/observe.go` 以玩家为中心计算迟滞并执行配置中的可见性策略。`profiles/slg` 使用 Profile 授权的相机和可见性。 |
| Observer Pull / Resync | Implemented and Verified | `engine/world/observer.go` 和 `engine/interest` 管理本地观察游标和 Enter / Leave。 |
| Observer 配置与查询 | Missing | 现有游标不提供按 Observer 读取或提交带版本的配置。 |
| 标准、扩展及万实体宽视口 | Implemented and Verified | Local 和 Mesh Management Adapter 已有真实分页及原子宽视口请求，性能前置测量见 E01。 |
| 全区空间聚合 | Missing | 现有 Chunk Density Overview 从当前加载信息聚合。服务器端分层 Tile 需要额外的真实全区统计。 |
| 多 Worker 详细视图 | Implemented and Verified | `management/mesh` 已通过来源、拓扑与 Epoch 处理实体视图合并。分层聚合需要自己的跨节点口径。 |
| 百万实体局部观测 | Implemented and Verified | 原验收验证局部视口，专项要求另行覆盖全世界完整统计。 |
| Camera、框选和实体跟随 | Partially Implemented | 现有 PixiJS Renderer 有变换和交互入口，大坐标与适用范围待重新验证。 |
| 分层订阅、自动切换和服务端 Tile | Missing | 现有视口模式需要显式切换。 |
| 键鼠、文本编辑隔离 | Partially Implemented | 现有地图及前端控件有各自的事件处理，缺少统一优先级、状态和冲突检查。 |
| Action Registry、可配置 Keymap、Command Palette | Missing | 当前快捷键行为分布在工作区和渲染代码。 |
| 生产安全边界 | Implemented and Verified | `internal/managementhttp` 提供 TLS、授权、World / Space 范围、限流及审计。新增权限还须按端点验证。 |

## 玩家 Observer 增量复核

| 能力 | 状态 | 当前证据 |
|---|---|---|
| 单进程 MMO 玩家配置模型、默认值、覆盖和重置 | Implemented and Verified | 真实 MMO 配置进入直接观察及共享帧。采样与并发写入使用可核对的独立修订。E23。 |
| 独立 Management 读写、CLI 及生产授权 | Implemented and Verified | 真实 loopback mTLS 验证角色、范围、默认只读、单独控制授权和审计。E23。 |
| Studio MMO Sandbox 数值编辑 | Implemented and Verified | Chromium 验证实际生效配置、取消、重置和玩家成员集。E23。 |
| 玩家 Observer 原生配置事件 | Implemented and Verified | 实际 Runtime 接受及拒绝，带配置修订、Operator 之外的诊断读取校验和 CLI、Timeline。E24。 |
| 玩家 Observer 成员样本、原生事件和重同步 | Implemented and Verified | 实际 Runtime 输出关联 Enter、Leave、配置修订及采样序号。受限诊断权限和慢读取缺口见 E25。 |
| 本地 MMO 玩家圆形 AOI Gizmo | Implemented and Verified | 拖动、配置步长、取消、单次提交及回放隔离见 E27。 |
| 玩家 Observer 配置关联 Trace | Missing | 原生配置及实际成员事件已实现，操作级 Span 继续跟踪。 |
| SLG 和跨 Worker 的玩家 Observer 控制 | Unsupported | 当前绑定由选择启用的单进程 MMO Profile 提供。 |

## 分类观测与录制增量复核

| 能力 | 状态 | 证据与范围 |
|---|---|---|
| 玩家配置原生 Trace | Implemented and Verified | E40 正式 Runtime span、作用域及关联事件。 |
| 玩家成员与采样耗时 | Implemented and Verified | E47 真实投影、mTLS、CLI 与实际修订。 |
| 带相机与 Observer 区域的实际录制 | Implemented and Verified | E48、E50，正式浏览器和 wfctl 档案。|
| 服务端分类瓦片及地图筛选 | Implemented and Verified | E51 单进程预配置种类。独立修订、角色校验、CLI、活体流及回放。 |
| 分类统计共享场景 | Implemented and Verified | E52 实际 Runtime、wfctl、JUnit 和 Test Lab。 |
| Mesh 分类与完整分类分布 | Partially Implemented | 本地可按一类查询，多 Worker 分类、同一采样的完整分布待实施。 |

| Gateway 原生玩家历史 | Implemented and Verified | E53，实际双 Worker 与单进程 Gateway 的观察提交、玩家筛选、重同步和游标隔离。 |


## 当前验收复核 2026-12-08

以下条目更新前面的阶段性观察。原始 Git 基线与改动前基准仍由 E01 保留。

| 范围 | 已审阅入口 | 当前评估 |
|---|---|---|
| 仓库约定、版本和产品边界 | 根 `AGENTS.md`、`git status --porcelain=v1`、中英文 README、Studio 完整契约、原验收矩阵、实施状态、交付报告、预算、原始证据与 ADR 018–025 | Implemented and Verified。现有平台文档与本专项矩阵分别维护。 |
| Runtime 与 Profile | `engine/{world,spatial,interest,profile}`、`profiles/{mmo,slg}`，重点检查 Space、Cell、Chunk、Ghost、Observer 游标、MMO 可见性和 SLG 投影 | Implemented and Verified。受支持本地和 Gateway 的能力由实际配置决定。实际 SLG 可见性策略保留在 Profile。 |
| 观测接口、适配器及服务 | `management/{local,worker,gateway,v1}` 和 `internal/studio`，包含独立 Management API、Mesh 来源、Studio Server、Load Lab 与 Mesh Load Lab | Implemented and Verified。单进程、固定归属和持久运行已用专项范围内的真实测试覆盖。 |
| 浏览器交互审计 | `web/studio/src/{renderer,interaction,actions,keymap,camera,connection,store}.ts`、`main.tsx`、`Inspector.tsx` 和 `Explorer.tsx` | Implemented and Verified。核对鼠标选择、框选、平移、滚轮、跟随、场景输入、键位、焦点、Inspector 表单、面板、输入冲突与偏好。对应浏览器证据见 E18、E216、E235。 |
| 双浏览器观察开销 | `tests/distributed/large_committed_spatial_tiles_test.go`、`web/studio/tests/committed-spatial-tiles.spec.ts`、性能预算和真实阶段报告 | Partially Implemented。已获得原始的频繁切换分段对照。生产阈值与持续性能改进仍在验证。 |
| Windows 原生快捷键 | `.github/workflows/go-ci.yml` 的 `studio-windows-input` | Implemented and Verified。实际 Windows AMD64 与原生 Chromium 通过键位、焦点和真实玩家输入隔离，CI 入口保持。见 E280。 |
| 实机触控板验证 | 浏览器手势测试和原生机器的实际输入能力 | Implemented and Verified。Mac 实机手势生成可信平移和捏合，同一真实 Chromium 记录事件与地图响应。见 E281。 |
| 未开放的能力 | Management 的 Capability Discovery、SLG Profile 和生产 Viewer 策略 | Unsupported。未启用或未授权的控制由服务端拒绝。 |
| 仍缺少的证据 | 当前专项验收矩阵中 Pending 项 | Missing。存在页面、类或配置的条目继续依据实际验收各自分类。 |

## 2026-12-09 工程复核

| 重点 | 当前状态 | 证据 |
|---|---|---|
| 受控 MMO Player 与独立 Debug Observer | Implemented and Verified | 本地和 Gateway 使用正式权限及修订，浏览器核对真实成员和排除统计。E340、E343、E346。 |
| 稀疏聚合及失联覆盖 | Implemented and Verified | 已提交统计与独立健康来源保留各自语义。真实 Forwarding 和百万全区分别见 E345、E201。 |
| 键位及坐标读数 | Implemented and Verified | 真实 Linux XKB、macOS 触控板、Windows 修饰键；两处坐标由同一个渲染帧更新。E280、E281、E341、E351。 |
| 回放 | Implemented and Verified | 观察档案、单进程输入和检查点验证使用公开接口。真实分布式场景的复跑通过源断言说明范围。E123、E347。 |
| 真实视口基线 | Implemented and Verified | 单视口 10,000 和已启用增量索引的四 Worker 参考配置。E54、E350。 |
| 单视口 25,000 扩展实验 | Implemented and Verified | 隔离 Runtime 和 Metal Chromium 在 100,000 实体世界中连续三轮核对完整视口和运动流，E354。正式 Wide 保持 10,000。 |
| 单视口 50,000 可选扩展 | Pending | 单列适用高资源专项。 |
| 不规则 World 边界 | Unsupported | 当前 Space、Cell 和瓦片使用轴对齐 Bounds，空间观察使用正式 Runtime 的实际几何。 |
| 条件性实时 AOI 写入 | Unsupported | 当前流程采用显式 Apply。实际持续拖动、取消、复位和写入边界见 E343。 |
| 快捷键序列的条件条款 | Unsupported | 方案选用可重绑组合键和 Command Palette。默认及自定义入口见交互参考。 |

已知边界及实际复现方式见[交付报告](final-delivery-report.md)和[专项矩阵](acceptance-matrix.md)。
