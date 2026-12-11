# UX 与国际化验收矩阵

已验证数除以矩阵门槛总数计算百分比。每项验证注明浏览器、运行模式或测试命令。

| ID | 门槛 | 证据 | 状态 |
| --- | --- | --- | --- |
| UX-01 | 原始契约、持续目标、原版运行审计、能力清单与截图 | [现状审计](capability-audit.md) | Verified |
| UX-02 | 七个业务域和设置、应用 Shell、路由、旧入口及能力约束 | [路由和权限模型](workspace-context.md)，真实浏览器导航，路由单测 | Verified |
| UX-03 | 首页、快速开始、真实运行世界、最近配置和场景说明 | [浏览器垂直切片](verification-evidence.md)，运行世界和当前会话端到端断言 | Verified |
| UX-04 | 实时世界地图、图层、面板、检查器、AOI、键盘交互 | [真实玩家与 AOI](verification-evidence.md#ux-16-双语运行连续性)，存量按键、图层、检查器和键盘缩放浏览器用例 | Verified |
| UX-05 | 上下文穿透、深链接、返回与刷新、作用域隔离 | [上下文模型](workspace-context.md)，真实链接、浏览器前进和后退及无效作用域断言 | Verified |
| UX-06 | 基础设施、诊断、实验、录制和管理具备完整业务入口及联动 | [工作空间流程](user-workflows.md)，真实浏览器 C–G 与保留的报告、授权和审计入口 | Verified |
| UX-07 | 双语资源、术语、Intl、错误、检查工具和完整文本覆盖 | [国际化、资源自动校验和键位](verification-evidence.md#国际化资源与键位) | Verified |
| UX-08 | 语言即时切换、偏好及会话连续性、命令面板、键位及权限 | [双语运行连续性](verification-evidence.md#ux-16-双语运行连续性)，命令搜索和绑定断言 | Verified |
| UX-09 | A 从首页启动真实世界 | [浏览器垂直切片](verification-evidence.md) | Verified |
| UX-10 | B 玩家跟随、兴趣区域与跨分区权威迁移 | [Chromium 真实运行验收](verification-evidence.md#ux-10--ux-11-真实权威迁移与关联诊断) | Verified |
| UX-11 | C 事件、Trace、Worker 指标与返回 | [Chromium 真实运行验收](verification-evidence.md#ux-10--ux-11-真实权威迁移与关联诊断) | Verified |
| UX-12 | D 工作节点、分区定位、权威与指标 | [Chromium 真实运行验收](verification-evidence.md#ux-12-集群工作节点调查) | Verified |
| UX-13 | E 选择、配置、运行、断言、报告及重跑 | [沙盒实验浏览器验收](verification-evidence.md#ux-13-沙盒实验) | Verified |
| UX-14 | F 录制库、回放、定位、实体与事件 | [真实浏览器验收](verification-evidence.md#ux-14-录制库和历史事件) | Verified |
| UX-15 | G 管理连接、审阅、确认、结果及审计 | [真实浏览器验收](verification-evidence.md#ux-15-授权管理和审计) | Verified |
| UX-16 | H 浏览器中英切换、运行连续性、诊断和实验及刷新恢复 | [双语运行连续性](verification-evidence.md#ux-16-双语运行连续性) | Verified |
| UX-17 | 双语多尺寸视觉、无障碍与键盘复验 | [真实双语截图和交互断言](verification-evidence.md#双语视觉复现) | Verified |
| UX-18 | Runtime、订阅与相机性能；安全和权限检查 | [真实性能与权限证据](verification-evidence.md#大世界聚合导航及安全) | Verified |
| UX-19 | 既有与新增测试、全部适用回归 | [默认、托管世界与补充回归](verification-evidence.md#回归命令) | Verified |
| UX-20 | 中英文用户指南、验收证据、贡献指南与最终报告 | [交付记录与文档](final-delivery-report.md) | Verified |
