# Interactive World Observation 实施依赖

[完整契约](../goals/interactive-world-observation.md)定义范围。[专项矩阵](acceptance-matrix.md)记录逐条状态和证据编号。[实施状态](implementation-status.md)保留已验证的路径与当前限制。

```mermaid
flowchart TD
    A[工作区审计与性能基线] --> B[Observer Runtime 和正式 Management]
    A --> C[稀疏聚合 Runtime 和正式 Management]
    B --> D[诊断权限 原生事件 Trace]
    C --> E[版本化 Tile 订阅和覆盖]
    D --> F[检查器 Gizmo 观察对比]
    E --> G[相机 层级切换 地图诊断]
    A --> H[Input Router Action Registry Keymap]
    H --> F
    H --> G
    F --> I[CLI 场景 录制与回放]
    G --> I
    I --> J[真实分布式 安全 性能 浏览器回归]
    J --> K[最终工程审查]
```

| 路径 | 当前基础 | 下一验收边界 |
|---|---|---|
| Observer → Management → Studio | 本地及显式启用的持久化 Mesh Gateway 具备 Observer 查询、原生事件、诊断和独立授权。Sandbox 有真实配置预览、提交、导出和共享测试。 | 跨 Worker 生命周期、重连、权限和相关原生事件已取得对应证据。继续验证剩余运行模式、可持续采样负载及 Profile 差异。 |
| 聚合 → 订阅 → 相机 | 单进程及受支持的 Mesh 有正式瓦片查询、代次、覆盖与增量。本地千万静态实体已实际通过完整 Space 浏览器验收。 | 持久化双 Worker 的百万全图、混合粒度覆盖及过期行为已经验证。继续验证真实频繁切换的开销，并维持万实体详细视口。 |
| 输入 → 工作区 → E2E | 已注册相机、选择、AOI、回放、工作区和 Sandbox 玩家动作。真实 Chromium 失焦能释放键盘和引擎移动。 | 原生文档隐藏、焦点释放、实机触控板和 Windows 原生 Chromium 均已验证。继续复核实际非 US 键盘和最近实现的持续性能。 |
| 实验 → 报告 → 交付 | 已有 CLI、真实 Chromium、已归档报告与独立工作区完整回归。录制保留真实来源、成员及聚合数据。 | 按矩阵完成剩余性能与平台专项，并对最终变更重新执行架构、正确性及现场验证。 |

## Validation entry points

| Task | Command |
|---|---|
| Acceptance counters | `python3 tools/studio_acceptance.py --interactive` |
| Engine regression | `make verify GO_TEST_TIMEOUT=35m` |
| Studio contracts and default browser suite | `make studio-test` and `make studio-e2e` |
| Durable aggregation and recovery | `make studio-committed-tiles-e2e` |
| Full Space observation at the optional high-resource tier | `make studio-ten-million-world-benchmark` |
| Shared AOI scenario | `wfctl scenarios run -catalog scenario/standard/testdata/project-catalog.json -id project-debug-observer` |

Record the target revision or dirty snapshot, run mode, command, actual results and evidence location. A browser or CLI integration example applies only to the Runtime modes and authorization used in its verification.
