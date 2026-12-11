# 项目工作约定

默认中文，优先使用 Go 标准库。按 docs/roadmap/implementation-plan.md 的阶段门槛推进。新增实现需附真实验收结果。外部资料以固定提交和源码定位为依据，研究引用与代码依赖分别记录。迁移、拓扑或持久化相关修改必须保持权威写入与版本不变量。

Studio 的完整契约、验收矩阵及进度分别见 `docs/studio/COMPLETION_GOAL.md`、`docs/studio/acceptance-matrix.md` 和 `docs/studio/implementation-status.md`。保持 Management Interface 依赖 Runtime 的单向边界，Studio 通过 Management Interface 读取权威状态。推导观测与原生事件保留来源语义。新增 Runtime 观测需具备有界资源和对应真实运行证据。

Studio 交互式世界观测专项以 `docs/studio/goals/interactive-world-observation.md` 为准。实现前查阅 `docs/studio/interactive-world-observation/implementation-status.md` 和专项验收矩阵。Runtime 负责权威 Observer 和聚合结果，Studio 摄像机、预览与真实游戏输入保持独立。可复现证据与支持范围见专项验收矩阵和交付报告。

Live World Sandbox 的专项契约和验收见 `docs/studio/goals/live-world-sandbox.md` 和 `docs/studio/live-world-sandbox/acceptance-matrix.md`。会话生命周期独立于浏览器。Player、Observer 和 Gateway Session 分别统计。纯 Player AOI 仅使用实际玩家观察样本。

Studio 工作空间与国际化重构遵循 `docs/studio/goals/ux-architecture-and-i18n.md`。实施状态和验证门槛维护在 `docs/studio/ux-architecture/`。新增可见文案使用稳定语义键及简体中文和英文资源，原始运行时证据保持来源语义。语言偏好独立于工作空间及管理连接。
