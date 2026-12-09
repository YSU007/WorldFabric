# Live World Sandbox

## 启动与探索

安装 Go、受支持的 Node.js 和本机 `etcd`。运行 `make studio`，打开 `http://127.0.0.1:8090`，选择 Live World 的地图与场景。默认启动两个 Worker 和 100 个实际 MMO Player。启动器显示 Worker 就绪和实际 MMO Join 进度。缺少 etcd 时，运行原有本地 Playground。

进入 World Explorer 后，Home 查看全世界，滚轮缩放。用 Inspector 按 Player ID 查找，或点击 **Random Player**。T 启用或关闭跟随。**Player AOI** 展示实际 MMO Observer 的最近样本，**Global View** 恢复管理视角。

顶栏 **Live World** 打开会话管理。**Pause bot movement** 通过正式 MMO 输入清除自动玩家速度，Runtime Tick 和观察继续。Reset 使用同一配置和种子创建新的世界及会话 ID。浏览器刷新后重新接入服务器持有的原会话。当前浏览器临时选择会随刷新重置。

## Start and explore

Put `etcd` on PATH, run `make studio` and open `http://127.0.0.1:8090`. Select a map and scenario. Quick Start provisions two persistent Workers and joins 100 real MMO Players. Use Home to fit the world, the wheel to zoom, and the Inspector to find a Player by ID. Use T to toggle Follow and **Player AOI** to inspect that Player’s actual Observer membership. Click **Global View** to return to the management view.

The top-bar **Live World** button opens the session controls. Pausing bot movement keeps Runtime ticks and observer processing active. Reset provisions a new world with the same configuration and seed. A browser refresh reconnects to the server-owned session and resets transient selection.

## CLI

Use the browser and CLI against the same Studio process. Add `-studio` before the session ID for an alternate loopback port.

```sh
go run ./cmd/wfctl sessions start
go run ./cmd/wfctl sessions list
go run ./cmd/wfctl sessions inspect "$session"
go run ./cmd/wfctl sessions pause "$session"
go run ./cmd/wfctl sessions resume "$session"
go run ./cmd/wfctl sessions reset -confirm "$session"
go run ./cmd/wfctl sessions stop "$new_session"
# Wait until sessions inspect reports stopped.
go run ./cmd/wfctl sessions remove "$new_session"
```

Choose a prior launch under Recent configurations, or export the configuration to reuse it with `sessions start -config world.json`. Recent configurations stay in browser preferences. The launcher keeps up to five successful submissions. Higher resource configurations require `-confirm-high-load`.

## Session boundary

One Studio process hosts one Live World at a time. The Sandbox starts binaries from its configured local directory and uses dedicated loopback endpoints, credentials and temporary etcd state. Each Worker currently owns one Cell. Stop, lease expiry and Studio shutdown release owned resources.

Successful MMO admissions, committed spatial Players, committed movers, open Player Observers and Gateway sessions are independent counts. Optional protocol bots join through Gateway and consume its actual observations. Server-driven bots use the MMO Profile Join and Input contract. The Player view reads retained samples without consuming the Player’s cursor. Details are recorded in the [acceptance matrix](acceptance-matrix.md) and [test evidence](verification-evidence.md).

## Evidence and recovery

在 Player AOI 面板可录制真实观察样本，再到 Replay 回看。可使用 `wfctl recordings inspect -file player-aoi.json` 检查归档。Chaos Lab 允许在同一隔离会话确认并重启其管理的 Worker。中断时查看样本和覆盖状态，待实际观察恢复后继续探索。

Use Player trail in Global View to inspect the selected Player’s most recent samples. The line breaks across an observation interruption. A square marks a sampled Worker or Epoch change. In Player AOI, record the actual membership frames and open them in Replay. For a server-driven Player, use Take Player control to suspend its automated movement and use the shared keyboard controls. Escape returns control to the behavior workload. Use `wfctl recordings inspect -file player-aoi.json` to validate the archive. Chaos Lab can restart one Worker belonging to the current isolated session after confirmation. [Architecture and limits](architecture.md)

[Performance and tested capacity](performance-budget.md)

## 玩家与操作入口

全局地图放大到详细视口后，在 Inspector 的 Viewport Players 按空间 Cell、权威 Worker 或 Runtime 上报的移动状态筛选。可以从已加载范围选择最接近 Cell 边界的 Player。

在当前沙盘使用 `wfctl players list -limit 64 "$session"` 分页读取真实准入记录，用 `wfctl players inspect "$session" "$entity"` 读取权威实体详情。列表中的 Player 模式分别表示 server-driven 与 protocol-connected。已完成的准入按服务器注册记录统计，当前状态以权威实体响应为准。

会话操作在 **Commands** 中支持搜索和自定义键位。高资源启动、停止、重置、重新启动和删除记录均使用界面的同一确认流程。平台只允许控制 Studio 自己编排的隔离沙盘。使用已有附加连接时，按现有 Management 权限查看外部 Runtime。

The Launcher and Command Palette share session actions and confirmation. Use `wfctl players list -limit 64 "$session"` to page through joined Players and `wfctl players inspect "$session" "$entity"` for current authoritative state. The existing connection configuration supports externally managed runtimes and preserves their own access policy.

[Browser walkthrough and commands](end-to-end.md)

选择 **Quick Start**、**Small World** 或 **Large World** 可先载入规模参数，界面会在启动前确认高资源场景。相同正式配置可由 CLI 启动。 [万 Player 可重复配置](../../../scenario/sandbox/testdata/living-mmo-world.json)

```sh
go run ./cmd/wfctl sessions start -confirm-high-load -config scenario/sandbox/testdata/living-mmo-world.json
```
