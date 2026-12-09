# Live World browser acceptance

Run the browser tests against the product entry point and its managed, local Sandbox processes.

```sh
make studio-build
npm --prefix web/studio exec -- playwright install chromium
make -o studio-build studio-live-world-e2e
```

Use a separate audit path and port when running suites concurrently. The following runs the optional, higher-resource browser load from the same Launcher.

```sh
WF_STUDIO_CHAOS_PORT=18220 \
WF_STUDIO_CHAOS_AUDIT=/tmp/worldfabric-live-large-audit.json \
WF_STUDIO_LIVE_LARGE=1 make -o studio-build studio-live-world-e2e
```

| Contract §17 step | Procedure and current evidence |
| --- | --- |
| 1–4 Open, select map and preset, launch | Use the Live World Launcher and watch the authoritative readiness and join progress. Browser tests exercise the Random Walk and Cross-cell Traffic presets. |
| 5–7 Enter, move, explore | Home on the real global map, then wheel-zoom into a detailed viewport. The browser waits for real positions and verifies the return to committed aggregates. |
| 8–9 Select and follow | Choose an admitted Player by ID or Random Player. F centers the selected Player. T follows it across detail, aggregate and Player AOI views. |
| 10–11 Actual AOI changes | Compare a single actual sample with its Management diagnostic membership, which originates from the same Profile projection. The dense preset shows a position/version update and native Enter/Leave. |
| 12–14 Handoff and inspection | The controlled Cross-cell Traffic scenario demonstrates the two real Workers, immutable ID, actual Cell, Authority and Epoch changes, followed by Timeline and Trace inspection. |
| 15 AOI editing | Inspect actual configuration, change the preview, and verify that only Apply advances Profile revision. Confirm the resulting membership and geometry. |
| 16–18 Continue, switch, reconnect | Return to Global View or another workspace while the same session runs. Reload reconnects the session and resets transient selection. A network error in the actual AOI read establishes a fresh membership baseline. The diagnostic panel counts Studio resynchronizations for the current subscription. |
| 19–20 Pause, resume, stop | Pause suppresses bot movement while Runtime ticks continue. The local browser can stop the managed session; process and temporary storage cleanup are verified in the real-process suite. |

The continuous 100-Player browser walkthrough uses Cross-cell Traffic to exercise a reproducible real handoff. It covers both map selection and ID selection, the same session through a native handoff and Worker restart, and cleanup. Random Walk and the larger capacity tests remain separately recorded. [Verification evidence](verification-evidence.md)

## 中文操作

运行 `make studio`，选择地图和场景并配置 Worker、Player 及 Observer 数量。100 Player 快速启动适合日常操作。进入地图后按 Home 查看实际全局聚合，使用滚轮放大，利用 Inspector 查找或随机选择真实 Player；按 F 定位、按 T 跟随。Player AOI 显示该玩家实际观察。进入事件历史时先返回管理视角。

要观察稳定复现的迁移，从 Launcher 选择 Cross-cell Traffic。玩家到达空间边界后，可在同一 Inspector 核对实际 Spatial Cell、Authority 与 Epoch，并从事件和 Trace 查阅 Runtime 决策。在 AOI 配置面板中预览修改，Apply 交由 Profile 校验并执行。Pause bot movement 暂停自动输入；Stop world 回收当前沙盘。 [实际验收证据](verification-evidence.md)
