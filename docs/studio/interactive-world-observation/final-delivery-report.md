# Interactive World Observation 交付报告

## Executive Summary

世界探索工作台已接入 Runtime 的分层聚合、Observer 配置与实际成员、统一键盘映射。强制验收和最终工程复核已通过。验收状态以[专项需求矩阵](acceptance-matrix.md)为准。

The verified release candidate supports Runtime-driven world exploration, scoped observer configuration, and configurable Studio input. Final engineering review and mandatory acceptance passed. The acceptance matrix records the verified scope and applicability of each result.

## AOI Architecture

MMO Profile 负责真实玩家默认值、覆盖、许可预算、修订和可见性策略。玩家观察使用真实进入区、迟滞和生效容量。独立 Debug Observer 使用受限租约、圆形或矩形区域和独立生命周期。Studio 提交前展示几何草稿，经正式权限和乐观并发检查后，由 Runtime 写入并返回实际配置。Management 保留实际样本，提供观察 Worker、入退、边界 Ghost、候选排除原因和前台副本应用正文。后台共享复制按 Worker 计量。

[模型及权限](observer-configuration.md) · [真实双观察者成本](verification-evidence.md#e340-两个真实-gateway-player-observer-的-ghost-和同步成本) · [连续拖动与零写入](verification-evidence.md#e343-高频-aoi-预览及持久空间定期收敛) · [正式排除统计](verification-evidence.md#e346-mmo-投影的实际排除候选统计)

## Spatial Aggregation Architecture

Runtime 使用有界稀疏空间瓦片。单进程由同一 Space 快照提供事实。固定归属 Mesh 报告带来源的 Worker 样本和覆盖。持久 Mesh 依据同一存储谱系和已提交修订调整稀疏索引。TargetReady 保留原实体计数，提交及 Forwarding 唯一地归入目标瓦片。故障后可以从同谱系且达到修订要求的备用提供者读取。健康、采样时间、覆盖及存储一致性各按自身来源报告。Ghost 使用独立诊断数据。

Studio 在全图模式订阅聚合。镜头拉近时根据屏幕预算、密度和 Runtime 能力切换详细数据。聚合与详细订阅各自有代次、取消和预算。选中实体可通过独立 Management 请求检查。GPU 接收相机相对坐标。

[聚合协议](spatial-aggregation.md) · [大坐标](camera-and-coordinate-system.md) · [实际迁移与故障](verification-evidence.md#e345-forwarding-阶段的真实持久聚合)

## World Observation Capacity

| 项目 | 配置或实际规模 | 证据 |
|---|---|---|
| 地图尺寸 | 方形稀疏地图验证 1,000,000 × 1,000,000 世界单位。聚合实验覆盖 1,024,000 × 512,000。 | [四档方形地图](verification-evidence.md#e264-四档真实方形世界坐标和稀疏成本) · [持久百万聚合](verification-evidence.md#e201-持久百万全-space-的实际浏览器验收) |
| 坐标范围 | 真实双 Worker 样本的 X 从 10¹² 至 10¹² + 10⁶，Y 从 −2 × 10¹² 至 −2 × 10¹² + 250,000。验证迁移、详细查询和点击。 | [Mesh 大坐标](verification-evidence.md#e142-真实-mesh-大坐标及浏览器命中) |
| 全图实体 | 单进程全图实测 10,000,000 个静止逻辑实体。持久双 Worker 在 Chromium 实测 1,000,000 个实体的全 Space。 | [千万实验](verification-evidence.md#e122-千万实体全-space-专项入口和实际实验) · [持久百万](verification-evidence.md#e201-持久百万全-space-的实际浏览器验收) |
| 详细视口 | Wide 上限 10,000。真实十万实体世界的浏览器实测 10,000 个活动实体。 | [正式宽视口](verification-evidence.md#e54-金属渲染后端的万实体详细视口验证) · [25,000 扩展实验](verification-evidence.md#e354-隔离-25000-实体详细视口实验) |
| Worker | 双 Worker 验证聚合、持久化权威迁移和故障。四 Worker 参考负载验证 Runtime、Management 和 Studio Live。 | [双 Worker](verification-evidence.md#e345-forwarding-阶段的真实持久聚合) · [四 Worker](verification-evidence.md#e350-原-500-ms-的四-worker-分层预算复验) |
| 瓦片 | 单页或订阅窗口上限 256 个瓦片，最大配置深度 10。对齐的已提交物理 Chunk 每批最多 64 个。 | [实际响应](verification-evidence.md#e303-已测聚合帧预算驱动地图粒度) · [Chunk 验收记录](verification-evidence.md) |

实际验证值适用于表中给出的模式和环境。横向容量及高资源扩展见[性能预算](performance-budget.md)。

## Studio Interaction

全局操作、探索、AOI、玩家控制、Replay、文本和模态使用统一输入上下文。相机高频坐标通过渲染帧更新。快捷键可编辑、导入、导出和恢复。Command Palette 使用同一 Action Registry 和权限判断。

[操作与键位表](interaction-system.md) · [Linux AZERTY](verification-evidence.md#e341-linux-原生-azerty-物理与字符键位) · [macOS 触控板](verification-evidence.md#e281-真实-mac-触控板的平移与捏合) · [Windows Chromium](verification-evidence.md#e280-windows-原生-chromium-的-studio-键位验收)

## Actual User Experience

真实 Chromium 从全图聚合进入近景详情，选择并聚焦实体，检查对应 Observer，拖动 AOI、核对预览、提交并查看实际成员变化。原生事件和 Trace 回链到实际操作。两个 Gateway 样本可比较成员及前台副本正文。录制可保存受支持相机和瓦片状态并重放。输入重执行使用隔离 Runtime。确定性验证以归档检查点比较。

[实际浏览器流程](verification-evidence.md) · [双观察者截图](evidence/player-replica-comparison-e340.png) · [排除统计截图](evidence/actual-player-observer-exclusions-e346.png)

## Performance Report

- 四 Worker 对照在 Apple M4、隔离 Linux arm64、CPU 0–7、8 GiB、Go 1.23.0 和 etcd 3.7.1 环境中执行。原 500 ms 时隙和 20 秒负载保持。逐阶段保存实际 Tick、延迟、进程资源及应用层字节。两次 Studio Live 均收到 79 个变化增量，部分帧为零。 [分层对照](verification-evidence.md#e350-原-500-ms-的四-worker-分层预算复验)
- 相同地图及 LOD 的十万、百万、千万静止实体系列，聚合首帧正文分别为 27,296、27,458、27,620 B。千万实验的整体进程树 RSS 峰值为 4,873,519,104 B，包含构建或测试进程及共享映射。 [测量方法](performance-budget.md#e122-同视口十万百万与千万静态实体)
- Apple Metal Chromium 在真实万活动实体详细视口分别采集合成器展示反馈、帧回调、GPU 绘制、流量和资源。 [宽视口](verification-evidence.md#e54-金属渲染后端的万实体详细视口验证) · [展示反馈](verification-evidence.md#e327-chromium-展示反馈)
- 四 Worker 增量索引对照测出实际工作标记读取减少。Management 与 Studio 开关对照保留独立 Runtime 基线、真实应用正文及先前超期。 [索引对照](verification-evidence.md#e344-四-worker-启用现有增量工作索引的对照) · [预算与开销](performance-budget.md)

- 隔离候选三轮实测 25,000 个活动视口实体，应用正文 10.69–11.34 MB/s，渲染提交 5.80–6.15 次/s。正式 Wide 上限维持 10,000。 [原始数据及复现](verification-evidence.md#e354-隔离-25000-实体详细视口实验)

## Security Report

Management v1 按作用域、能力和角色限制读取及控制。Production 使用独立诊断权限与显式授权。真实 mTLS 验证 Viewer、跨 World、跨实例、旧修订及只读场景。正式玩家观察与管理诊断保持隔离。时间、并发、分页、响应字节、记录及实验资源均受正式额度约束。

[权限和负向测试](acceptance-matrix.md) · [生产观测来源](verification-evidence.md#e337-生产观测来源授权和全量浏览器复验) · [玩家诊断隔离](verification-evidence.md#e346-mmo-投影的实际排除候选统计)

## Test Evidence

最新冻结源码的完整引擎普通、竞态及静态分析均通过。真实分布式包普通执行 1057.267 s，竞态执行 1053.758 s。Studio 后端、55 项 Vitest 和 80 项默认 Chromium 通过。真实 Windows、触控板和实际系统布局的浏览器证据单列。 [完整 Go 回归](verification-evidence.md#e352-最终冻结源码的完整-go-回归) · [Studio 回归](verification-evidence.md#e356-studio-完整浏览器及工程范围复核)

[证据索引](verification-evidence.md) · [产物校验清单](evidence-manifest.json)

## Keymap Reference

[完整默认操作及偏好](interaction-system.md)收录鼠标、触控板和键盘。Studio 内的快捷键面板可查询当前方案，命令面板可查看动作及可用状态。

## Known Limitations

- 正式 Wide 支持 10,000 个详细实体。隔离候选验证了 25,000 实体的数据完整性和短窗口开销。可选 50,000 试验待运行。
- 千万实体记录覆盖静态单进程完整聚合。动态和多 Worker 的同规模试验单列。
- 确定性回放的实测范围为本地固定 Tick Profile。分布式实验按实际回执、事件、权威和明确断言重新执行。
- 前台副本响应按应用正文计量。共享 Ghost 复制按 Worker 统计。
- 500 ms 结果的适用范围是已记录的宿主、资源、配置和负载。原默认配置的超期证据保留在预算文档。

## Acceptance Matrix

[专项矩阵](acceptance-matrix.md)保留各需求的实现、测试、适用范围和证据。[原 Developer Platform 矩阵](../acceptance-matrix.md)继续独立维护。

专项清单全部通过。明细中保留尚未采用的条件条款、不适用条款及可选规模。其中地图使用相机相对坐标，快捷键采用可重绑组合键与命令面板，AOI 通过显式 Apply 更新，空间边界采用轴对齐几何。可选 50,000 详细实体试验待运行。全体工作受外部阻塞的应急条款未触发。

## Run Instructions

    make studio
    make studio-test
    make studio-e2e
    make verify GO_TEST_TIMEOUT=35m
    make studio-hierarchical-benchmark WF_STUDIO_BENCH_ENTITIES=1000000 WF_STUDIO_BENCH_MOVERS=0
    go run ./cmd/wfctl replay record -seed 1729 > /tmp/worldfabric-simulation.json
    jq '.plan' /tmp/worldfabric-simulation.json | go run ./cmd/wfctl replay execute -plan -

持久分布式启动和专项实验参数见[运行及验证记录](verification-evidence.md)。
