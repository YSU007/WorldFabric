# 验证证据

## UX-01 原版基线

原版 Studio 通过真实隔离 Runtime 启动。可复查 [原版页面截图及数据](capability-audit.md)。

## UX-09 浏览器垂直切片

Chromium 从首页进入世界创建流程，选择开放世界、跨分区移动、双工作节点和 24 名玩家，完成资源审阅并启动真实世界。运行环境为本地 Studio Server、etcd、Coordinator、Gateway 和 Worker。验收通过界面操作，另读取管理接口核对实际会话、轮次和停止结果。[运行记录](evidence/bilingual-runtime.json) · [英文启动审阅](evidence/launch-review-en-1280.png)

## UX-13 沙盒实验

在实时世界中从实验工作空间验证当前真实世界，并在验证期间切换语言。断言通过后通过界面下载报告。关闭实时世界后，从首页进入回归测试，选择 SLG 场景，执行断言、检查结果、下载 JSON 并重跑。两轮独立实验均完成跨分区指令并通过断言，各自生成不同的运行实例。浏览器用例于 2026-12-10 23:58 CST 通过。[实时世界验证报告](evidence/live-world-report.json) · [独立实验报告](evidence/experiment-report.json)

## UX-16 双语运行连续性

在真实玩家 AOI 几何与成员视图可见时切换语言。Chromium 校验相同 Canvas DOM 元素、相同缩放和玩家、玩家 AOI 与跟随状态保持、采样序列继续增长，且切换未创建新的 AOI 订阅消费者。通过同一键位切换跟随，并使用英文与中文术语搜索命令。诊断页切换语言后保留事件筛选，实际运行的验证任务切换语言后完成。刷新恢复语言偏好和同一玩家。用例于 2026-12-11 00:13 CST 通过。[运行记录](evidence/bilingual-runtime.json) · [中文命令面板](evidence/command-palette-zh-1280.png)

| 分辨率 | 英文 | 简体中文 |
| --- | --- | --- |
| 1280 × 720 | [AOI](evidence/actual-player-aoi-en-1280.png) | [AOI](evidence/actual-player-aoi-zh-1280.png) |
| 1440 × 900 | [AOI](evidence/actual-player-aoi-en-1440.png) | [AOI](evidence/actual-player-aoi-zh-1440.png) |
| 1920 × 1080 | [AOI](evidence/actual-player-aoi-en-1920.png) | [AOI](evidence/actual-player-aoi-zh-1920.png) |

完整文案覆盖和其它工作空间的多尺寸视觉审查由独立门槛跟踪。

## UX-10 / UX-11 真实权威迁移与关联诊断

Chromium 在一个 100 玩家环境中跟随 #7，确认同一玩家在权威纪元递增后切换空间分区和工作节点。浏览器验证实际 AOI 半径应用后可观测离开及重新进入，时间线显示提交的真实权威迁移。随后通过事件打开关联 Trace，从跨度跳至预填工作节点和时间窗口的性能分析器，再返回同一玩家。已有回归还执行了隔离工作节点重启、刷新恢复和收尾停止，用例于 2026-12-11 00:07 CST 通过。复验中切换语言，调用追踪 ID 与跨度对应的时间范围均保持。[英文迁移 Trace](evidence/live-world-migration-trace.png) · [中文迁移 Trace](evidence/live-world-migration-trace-zh.png) · [英文关联指标](evidence/live-world-trace-worker-metrics.png) · [中文关联指标](evidence/live-world-trace-worker-metrics-zh.png)

## UX-12 集群工作节点调查

Chromium 从 Infrastructure 选择真实工作节点，检查其空间分区，点击一个分区将地图定位并启用分区筛选。浏览器后退恢复工作节点，检查实际权威归属分布，并通过该节点进入其真实 Runtime 指标表。用例于 2026-12-11 00:07 CST 通过。[工作节点、分区与权威样本](evidence/worker-cells-and-authority-en.png)

## UX-14 录制库和历史事件

使用真实 MMO 场景采集视口和权威迁移。Chromium 从录制工作空间打开录制库，按世界筛选，打开已保存的归档，校验完整性，定位时间轴，选择实体并检查已录制的权威事件证据。另验证设备容量限制与记录到期处理。用例于 2026-12-11 00:15 CST 通过。复验在切换中文后仍保持归档实体与已展开事件。[英文回放](evidence/saved-recording-event-en.png) · [中文回放](evidence/saved-recording-event-zh.png)

## UX-15 授权管理和审计

Chromium 从首页进入管理工作空间，选择已注册的实例连接，核对世界和空间，审阅实际拓扑变更并输入精确确认值。真实隔离 mTLS 集群执行操作，界面显示取消结果及审计记录。专用测试还验证未授权作用域、错误目标和审计不可用时的拒绝行为。首次用例于 2026-12-11 00:15 CST 通过。后续复验在英文中输入错误目标，切至中文后确认输入与拒绝状态保持，再在中文界面使用正确目标执行真实取消并检查审计。该复验通过。[English 审阅](evidence/administration-operation-review-en.png) · [中文审阅](evidence/administration-operation-review-zh.png) · [English 审计](evidence/administration-audited-result-en.png) · [中文审计](evidence/administration-audited-result-zh.png)

## 回归命令

2026-12-11 完整执行 `make verify`（普通 Go 测试、完整 race 测试和 vet）、`go test -race -short ./...` 及独立 `go vet ./...`，均通过。另有 Studio 前端单元、资源覆盖和类型检查。末轮运行完整默认浏览器回归。最终涉及的键位、本地化报告、场景用途、录制和调用追踪改动另行定向复验。资源及前端测试 69 项通过。默认浏览器 81 项通过，物理键盘、触控板、原生标签焦点和 GPU 计时依照既有环境开关跳过。托管世界浏览器 4 项通过，显式开启的高资源和开销对照两项未在该默认命令中运行。

托管世界的 Go 持久化专项也已通过。原并发 Gateway 镜像测试的固定采样窗口短于默认输入周期。用例现在在既有超时内等待实际序列推进，继续要求两个并发读者均看到进展。定向竞态复验和完整专项均通过。场景库用途筛选从实际 Sandbox 目录获取可选场景，浏览器验证兴趣区域用途的筛选并执行了随后验证任务。

## Chromium 的实时渲染和归档基准

Darwin 上运行仓库的 Chromium 浏览器基准，启用浏览器 CDP 采样，并配置真实 Runtime 种子世界。视口快照、移动实体增量、浏览器帧回调、传输字节和堆样本来自现有基准采集。视口基准和 wfctl 真实录制检查均通过。全局聚合和宽视口检查依赖独立的大世界基准配置。

- [视口与运行时 JSON](evidence/browser-runtime-performance.json)

## 大世界聚合、导航及安全

Chromium 从真实种子 Runtime 观测十万静态实体，核对全图空间瓦片计数、地图实际绘制颜色、超出视口预算时继续聚合、缩放后的详细观测。独立对比记录了相机平移和缩放期间的传输、Runtime CPU 和驻留内存、浏览器线程用时及堆采样。交互期间瓦片并发请求上限和详细观测连接上限均经测试。执行了四个对应测试。持续双浏览器、施加 CPU 压力和帧网络预算的三个独立开关本次未开启。[整图聚合](evidence/large-world-aggregates.json) · [绘制样本](evidence/large-world-density.png) · [相机导航对比](evidence/large-world-camera-performance.json)

浏览器端校验了语言切换期间没有额外 AOI 消费者、Canvas 实例和视口连续，以及跨作用域深链接被重新校验。生产隔离用例校验了 mTLS 授权、错误目标拒绝、操作审计和审计不可用时的安全失败。

## 双语视觉复现

`make studio-ux-e2e` 启动真实隔离 Runtime。用例在指定视口截图，并断言页面没有水平溢出。地图上的实时 AOI、首页运行世界、事件和工作节点均来自该 Runtime。设置与向导展示当前可用配置。

| 界面 | English | 简体中文 |
| --- | --- | --- |
| 首页与运行世界 | [English](evidence/home-running-world-en.png) | [中文](evidence/home-running-world-zh.png) |
| 启动前检查 | [English](evidence/launch-review-en-1280.png) | [中文](evidence/launch-review-zh-1280.png) |
| 实体事件时间线 | [English](evidence/entity-event-timeline-en-1280.png) | [中文](evidence/entity-event-timeline-zh-1280.png) |
| 设置 | [English](evidence/settings-en-1920.png) | [中文](evidence/settings-zh-1920.png) |
| 基础设施与权威分布 | [English](evidence/worker-cells-and-authority-en.png) | [中文](evidence/worker-cells-and-authority-zh.png) |
| 真实测试结果 | [English](evidence/test-lab-report-en-1440.png) | [中文](evidence/test-lab-report-zh-1440.png) |
| 录制库 | [English](evidence/recordings-en-1440.png) | [中文](evidence/recordings-zh-1440.png) |
| 连接及管理范围 | [English](evidence/administration-en-1440.png) | [中文](evidence/administration-zh-1440.png) |

视觉审查修复了操作系统语言显示在 JSON 文件选择按钮上的问题，也修复了实验报告把步骤名称套用到固定宽度状态列导致的折行和重叠。复验增加了中文步骤行高度与页面水平溢出断言。既有键盘检查验证焦点环、命令面板关闭后焦点恢复和面板键盘调整。

## 国际化资源与键位

类型检查和资源用例核对了全 Studio 的静态 JSX 文案、公共可访问属性、双语插值、重复或未使用资源、错误代码与语言偏好。真实 Chromium 复验了中文导入无效 Keymap 的提示、双语命令检索和原有自定义按键载入。运行更改期间的权限、世界标识和绑定经由同一 Action Registry 读取。[中文键位校验](evidence/keymap-validation-zh-1920.png) · [国际化说明](internationalization.md)
