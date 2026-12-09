# Live World Sandbox 实施状态

持久化目标依据 [Live World Sandbox 契约](../goals/live-world-sandbox.md)。旧 Developer Platform 与 Interactive World Observation 的验收状态独立维护。

## 依赖与当前范围

1. 已记录能力审计与现有 Mesh Load 基线。
2. 先验证持续的隔离 Mesh、真实 MMO Join/Input、会话取消及清理。
3. 复用 Studio Cluster 和 World Explorer，从 Launcher 进入同一个真实会话，补全全局聚合、显示状态和生命周期控制。
4. 在真实会话内实现与视口无关的任意 Player 解析、连续跟随及实际 Player AOI，验证原生权威迁移和重同步。
5. 接入现有工具链，并完成分布式、浏览器、容量、安全和稳定性验收。

本专项的 [验收矩阵](acceptance-matrix.md) 记录各需求状态，[验证证据](verification-evidence.md) 记录可复现结果。

## 当前工作区

已经验证真实启动、同一会话重连、实际 Player AOI、MMO 移动、跨 Worker 权威迁移及浏览器继续跟随。AOI 预览保留 Runtime revision，应用后实际 Observer 样本确认新 revision。另有原生 Enter / Leave、真实 Gateway Bot、同会话 Test Lab 和 wfctl 生命周期证据。

单个 Studio 进程最多同时运行一个托管 Live World，默认租期四小时。当前每 Worker 一个 Cell。八 Worker 实际验证 1,000 个 MMO Player 与 1,000 个实际 Observer。四 Worker 真实 10,000 MMO Player 已完成两轮驱动和全世界权威聚合，Chromium 实测 256 个 Tile、完整覆盖，实际选择 Player #2048 并读取其 Observer。该负载打开 256 个 Observer。

## 延续记录

- 已有受管 Worker 重启及真实 Observer 租约的 race 测试。浏览器复测按同一 Session/World/Space 保留导航，使用新的 Runtime 观测代际。
- 已通过 Chromium 录制和回放真实 Player AOI，实际导出的 v4 归档经 wfctl 校验。管理聚合与 v1–v3 既有录制格式分别保留。
- 历史压缩后的 30 分钟真实 Chromium 稳定性测试通过，60 分钟真实 Chromium 稳定性复跑已通过。100 个真实 MMO Player 和 100 个真实 Observer 保持稳定，审计确认四个子进程回收。隔离 gameplay 连接池和同 ID 有界重试后的万级容量测试通过，共 20,000 次接受输入。

专项第 23 节的 96 个强制验收项全部具备验证证据。10,000 Player 的实际观察负载为 256 个 Observer，1,000 Player 全员观察独立实测。
