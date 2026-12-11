# Studio 重构前能力审计

基线提交 `18881d9d4657491ba4df34d31caba6fd53a0ee67`。工作树初始干净。启动原版 `studiod -sandbox -chaos-binaries`，用 Chromium 从启动器提交配置，进入真实双工作节点、100 玩家世界。通过检查器选中随机玩家，跟随、切换实际 Player AOI、打开时间线并停止会话。[运行记录](evidence/baseline.json)

## 页面与工具清单

重构前应用使用根页面与 React 本地面板状态。表中的入口均在根页面，同一连接及空间由 Studio 顶栏选择。场景、故障和负载均经过 Sandbox 服务检查，生产能力由服务端主体和连接配置约束。Studio 没有正式翻译资源，以下工具原有界面均以英文为主。

| 工具或页面 | 原入口与用户任务 | 实际数据与前置条件 | 状态及联动 | 原有测试 |
| --- | --- | --- | --- | --- |
| Live World Sandbox | 空闲启动器或顶栏弹窗。配置、启动、暂停、重置、停止 | `/live-world`，隔离 Sandbox、可信二进制和 etcd | 服务端单托管会话，浏览器最近配置，启动后连接 Management | `live-world.spec.ts`、`internal/studio/live_world_test.go` |
| World Explorer | 已连接默认中心地图。缩放、平移、聚合、世界与空间定位 | Management 视口流、Tile 与有界聚合，按连接与空间验证 | Pixi 摄像机及本地 Zustand，Home/F/T 与现有世界 Action | `live.spec.ts`、`committed-spatial-tiles.spec.ts`、`spatial-benchmark.spec.ts` |
| 图层、实体列表与摄像机工具 | 左侧图层和地图菜单。寻找并定位数据 | 声明图层及各 Worker 实际观测，书签保存在浏览器 | 共享图层、视口、选择与相机历史 | `large-coordinate.spec.ts`、`camera.test.ts`、`cameraBookmarks.test.ts` |
| Entity Inspector | 右侧。按 ID 查找、选择、跟随、查看证据 | 已授权实体读取、权威回执、各来源 Observer、Ghost | Zustand 选择；时间线和 Trace 支持关联 ID | `live.spec.ts`、`regional-replica.spec.ts` |
| Player/Debug AOI | 地图工具栏、检查器及底部诊断。观察成员、编辑预览 | 原生玩家观察者与调试观察者是不同数据来源。实时会话继续使用实际玩家样本 | 地图和检查器共享 AOI/草稿；控制写入依照 revision、能力和权限 | `live-world.spec.ts`、`mesh-debug-observers.spec.ts` |
| Cluster Explorer | 左侧 Cluster Explorer 或底部 Topology。查看节点、空间分区、权威和恢复 | `/topology` 与 `/storage`，正式管理目录和原生采样 | 可过滤同一地图、打开事件和 Worker 指标 | `mesh.spec.ts`、`worker-recovery.spec.ts` |
| Profiler | 左侧 Profiler 或底部 Diagnostics。定位指标和热区 | `/diagnostics`、`/diagnostics/history`、视口与浏览器采样。按来源提供 | 可由 Worker 指标进入，能回到地图 Cell | `live.spec.ts`、`render-benchmark.spec.ts` |
| Event Timeline | 底部默认面板。查询、过滤并检查来源与缺口 | `/events` 和视口推导事件，分别展示语义和覆盖 | 局部过滤及观察者来源。检查器、节点、Trace 可传入 ID | `live.spec.ts`、`trace-retention.spec.ts` |
| Trace Explorer | 底部面板。用 Trace/Command/Migration/Entity ID 查找、查看 Span | Management Trace 保留与关联索引 | 当前 Trace 搜索为局部状态，能回查实体、事件和节点 | `trace-clock.spec.ts`、`trace-retention.spec.ts` |
| Playground | 底部面板及无 Runtime 的 Sandbox。加载场景、发送已授权的游戏输入 | `/scenarios`、`/scenario`、`/command`，需要 Sandbox | 场景有实际 Runtime，Player Control 使用租约 | `live.spec.ts`、`custom-profile.spec.ts` |
| Test Lab | 底部面板。选场景或套件、验证、查看报告和 JUnit | `/verify/watch`、历史与目录接口，Sandbox | 可验证当前实时会话，支持来源关联的录制 | `live.spec.ts`、`live-world.spec.ts`、Go Scenario 测试 |
| Load / Mesh Load | 底部面板。运行有界负载、测量和导出 | `/load`、`/load/mesh`；持续实时世界测量使用独立采样 | 活动由服务端管理，组件或服务保存报告 | `live.spec.ts`、`live-world.spec.ts` |
| Chaos / Worker Recovery | 底部面板或 Playground。检查和注入可用故障 | `/chaos`、托管 Worker 重启；能力来自隔离环境 | 保留确认、进度、结果及 Sandbox 审计 | `chaos.spec.ts`、`worker-recovery.spec.ts` |
| Recording / Replay | 底部 Replay 和 Player AOI 录制。导入、记录、定位、回放 | Runtime 样本及浏览器录制归档，按生产授权范围校验。Simulation 走专用 Sandbox API | 本地播放、实体选择和存档；回放专用按键上下文 | `recording.test.ts`、`live-world.spec.ts`、`stability.spec.ts` |
| World Administration | 生产模式左侧入口。查看审计、挑选授权控制动作 | `/connections`、`/admin/*`。TLS 主体、目标作用域、确认、审计均由服务端校验 | 操作依赖世界、空间及预览状态。有事件、节点和回放联动 | `administration.spec.ts`、`production-clusters.spec.ts` |
| Commands / Shortcuts | 顶栏、F2、平台主修饰键+K。搜索、执行、调整键位 | 单 Action Registry 与 Input Context；能力由已注册 handler 判定 | Keymap 和导航偏好持久保存在浏览器 | `keymap.test.ts`、`interaction.test.ts`、原生键盘验收 |
| wfctl | 独立命令行 | 保持与 Management / Studio 生命周期契约 | CLI 与 Web 共用真实数据语义 | `cmd/wfctl` Go 测试和既有验收矩阵 |

## 现状证据与设计输入

- [启动器](evidence/launcher.png) 将地图、场景与规模同时铺开。缺少资源审阅步骤。
- [地图](evidence/world.png) 同时用左侧工作区和底部页签展示诊断入口。长期任务、诊断和回放争用底部面板。
- [Player AOI](evidence/player-aoi.png) 使用实际玩家可见范围。切换后现有底部页签限制诊断入口；现有会话本身无需重建。
- [事件时间线](evidence/events.png) 已有可直接复用的 ID 联动。仅在单个工作组件内存储过滤与关联，缺少浏览器返回和深链接。
- 连接能力变更、来源缺失、部分 Trace 和陈旧样本都有现有语义。应沿用同一服务端授权和错误证据。
- GitNexus 索引未包含此仓库。调用关系通过前端入口、服务器路由及现有测试交叉核实。

历史验收依据 [Studio](../acceptance-matrix.md)、[交互世界观测](../interactive-world-observation/acceptance-matrix.md) 和 [实时世界沙盘](../live-world-sandbox/acceptance-matrix.md)。这些记录用于确定回归范围。本轮证据单独记录。
