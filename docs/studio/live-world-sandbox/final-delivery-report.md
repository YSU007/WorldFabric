# Live World Sandbox delivery report

## Executive summary

Live World Sandbox starts and operates a persistent multi-Worker WorldFabric session from Studio. World Explorer, the Player Inspector, actual Player AOI, Timeline, Trace, Profiler, Test Lab, Load Lab, Chaos Lab and Recording support the same session. All 96 mandatory checklist items have verification evidence. The [acceptance matrix](acceptance-matrix.md) links each item to the executed verification.

Studio 可以从统一 Launcher 启动真实持久化世界，应用既有地图交互和键位，在同一 Session 观察 MMO Player、实际可见成员、权威迁移和运行状态。当前接受结果以专项矩阵为准。

## Live World session architecture

The Sandbox provisions isolated etcd, Coordinator and Worker processes. Optional Gateway bots connect through the game protocol. `studiod` owns the world and lease. Stopping the session cancels input and observation, joins children and removes the temporary world. External Management connections keep their existing access policy. [Architecture](architecture.md)

## Player population and behavior

The MMO Profile admits Players through its Game API. A bounded workload sends seeded behavior through the same input contract. Joined Players, accepted commands, committed movers, opened or sampled Player Observers and actual Gateway sessions have separate counters. In Sandbox, a short-lived keyboard lease serializes human input with the server-driven bot. [Maps, scenarios and configuration](world-session.md)

## Live World Explorer and tracking

The existing Pixi map uses authoritative committed tiles and detailed viewport streams. A bounded exact-entity read keeps a selected Player independent of the viewport. The logical session and entity identity survive a changed Worker generation. Focus, Follow and camera navigation use Studio's shared actions. [Browser walkthrough](end-to-end.md)

## Actual Player AOI and authority migration

The browser reads a retained full membership frame of the actual MMO Observer. Gateway bots consume and acknowledge the real protocol while Studio reads the retained projection. The pure AOI map uses only that membership. The separate management Timeline and Trace show actual Worker, Epoch and native handoff events. AOI edits use the existing Profile policy and version checks. [AOI and migration evidence](verification-evidence.md)

## Capacity and performance

The reference environment was Apple M4 with 10 CPU cores and 32 GiB RAM, macOS arm64, Go 1.27.1, etcd 3.7.1, and Chromium 159.0.8154.6 using SwiftShader for the recorded browser runs. [Performance report](performance-budget.md)

| Scenario | Map | Workers / Cells | Admitted MMO Players | Observer evidence |
| --- | --- | ---: | ---: | --- |
| Interactive and stability | Open World, 10,000 × 10,000 | 2 / 2 | 100 | 100 actual observers throughout the 30- and 60-minute runs |
| Full observer experiment | Open World, 10,000 × 10,000 | 8 / 8 | 1,000 | All 1,000 sampled; 923 sampled in the final five seconds of the second experiment |
| High-load movement | Open World, 10,000 × 10,000 | 4 / 4 | 10,000 | 256 opened during two fully accepted behavior rounds |
| Largest coordinates tested | Custom, 1,000,000 × 640,000 with negative X origin | 2 / 2 | 10 | Real Runtime AOI Stress preset |

The 10,000-Player Runtime test recorded 9,447 committed movers at the initial sample and 9,372 and 9,334 in subsequent samples. Chromium independently observed a complete 10,000-player world using 256 tiles, then inspected Player #2048 through the actual Observer. The first run sampled 9,142 committed movers. The illustrated repeat sampled 9,005 and reported 240 recently sampled Observers. A separate Gateway test verified a protocol-connected session and its actual observed membership. [Capacity evidence](verification-evidence.md)

The 60-minute Chromium run measured 3,636.124 seconds on one session with two Workers and 100 active observers. It accepted 146,500 input commands with zero rejections. The stored audit shows both Workers, Coordinator and etcd exited after the session stopped. [Stability data](evidence/stability-60-summary.json)

## User experience and test evidence

The evidence includes screenshots from the [live map](evidence/live-world-global.png), [Player AOI](evidence/live-world-player-aoi.png) [migration trace](evidence/live-world-migration-trace.png), [10,000 Player world](evidence/live-10000-global.png) and [Player #2048 AOI](evidence/live-10000-player-aoi.png). The full Go verification, Linux Go 1.23 native multi-process race checks, 81 existing Studio browser checks and four dedicated default browser checks passed. The [verification record](verification-evidence.md) provides commands, revisions, actual output and each run's limits.

## Security and resource lifecycle

The mutation interface is scoped to a trusted local Sandbox origin. Resource bounds and higher-load confirmation precede launch. Control validates the session, selected Player or logical Worker. Practical negative and race tests cover the Sandbox boundary, independent ownership and process teardown. An actual lease-expiry test verified both Workers shut down with zero ready Workers afterwards. [Management API](../../management-api/README.md#live-world-sandbox)

## Run instructions

Run `make studio` with Go, Node.js and etcd available. Start Quick Start, choose a Player, press F to focus and T to follow, then switch to **Player AOI**. See the [bilingual guide](world-session.md) and the [browser test commands](end-to-end.md).

## Known limits

The current durable Mesh assigns one Cell per Worker. The 10,000-Player profile configures 256 background observers. The fully sampled higher observer mode was measured with 1,000 MMO Players. The optional 100,000 and 1,000,000 real Player tiers have no acceptance measurements. [Tracked gates](implementation-status.md)
