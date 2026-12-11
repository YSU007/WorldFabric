# WorldFabric Studio

Studio is the WorldFabric workbench for inspecting live game worlds, explaining distributed operations and running controlled experiments. It reads the Runtime through the versioned Management API. The same API serves wfctl, Go tools and independent clients. [中文](README.md) · [Final delivery and acceptance report](final-delivery-report.md)

## Product and architecture

Run `make studio` with `etcd` on PATH. Choose **Create Live World** from Home, select a map, scenario and scale, then review the resources and launch. In World Explorer, select a player and use **Follow** and **Player AOI** to observe their actual interest area. [Configuration, CLI and verification](live-world-sandbox/world-session.md)

Use the toolbar language menu to switch between English and Simplified Chinese during a session. The language preference is saved in the browser. See the [workspace implementation status](ux-architecture/implementation-status.md) for the current translation and acceptance coverage.

Studio supports eight developer tasks that cover observation, inspection, explanation, tracing, experiments, verification, replay and operations. It combines observation, authoring and verification through a common Runtime contract. Game clients use player APIs for their own scope. The Runtime owns simulation, authority, persistence and recovery. Management serves formal inspection, observability and authorized control. Studio coordinates connections, displays source-aware data, and manages isolated tests and recordings. [Architecture and dependency boundaries](architecture.md)

Open **Commands** with Ctrl/Cmd+K to find navigation, layer and workspace actions. Use **Shortcuts** to inspect or customize the keymap. [World Explorer and Keymap reference](interactive-world-observation/interaction-system.md)

## Start and connect

Use the Go version in `go.mod` and a supported Node version from `web/studio/package.json`. Run commands from the repository root.

| Use case | Command | Access |
| --- | --- | --- |
| Embedded Sandbox | `make studio` | `http://127.0.0.1:8090`, with Live World provisioning when etcd is available |
| Web development | `make studio-dev` | `http://127.0.0.1:5173`, with management requests proxied to Studio |
| Local persistent Mesh | `make studio-mesh` | Studio on 8090, player Gateway on 8270 |
| Managed experiments | `make studio-chaos` | Studio on 8090 with a trusted local experiment bundle |
| Standalone build | `make studio-build` | `web/studio/.build/studiod` and `web/studio/dist/` |

The managed Mesh and Chaos entrances require etcd on PATH. For an independent local connection, start one Runtime with a Management listener, build Studio, then attach to its Management origin.

```sh
go run ./cmd/worldd -management-listen 127.0.0.1:8092
```

```sh
make studio-build
web/studio/.build/studiod -listen 127.0.0.1:8090 \
  -assets web/studio/dist -runtime http://127.0.0.1:8092
```

Use one `-runtime` argument per compatible Worker when building a local multi-Worker view. Production connections use a separate authenticated configuration. [Deployment](deployment.md) · [Security and role configuration](security.md)

## Inspect and diagnose

| Workspace | What it exposes |
| --- | --- |
| World Explorer | Runtime entities, Cells, Chunks, spatial occupancy, ownership, AOI and optional Profile layers. A wide map can use the current Chunk density when zoomed out. |
| Entity Inspector | Spatial Cell, authority Worker and Cell, Epoch, state versions, public components, timer or receipt details supported by the Runtime. |
| Cluster Explorer | Configured assignments and observed Worker, Gateway, Coordinator and storage status within the connection. Missing and stale sources are reported separately. |
| Event Timeline | Native events, sample-derived observations, time and source semantics, filtering, export, history gaps and viewport resync. |
| Trace Explorer | Real retained spans by Trace ID or by related operation and entity. The waterfall reports missing parents, source freshness and available timing. |
| Profiler | Runtime counters, gauges, histograms and pressure indicators. The Browser Rendering panel separately samples map frames, CPU submission time and available browser memory. |

In an MMO Sandbox, use the Playground directional buttons to cross a Cell boundary. Select the same entity on the map or from Timeline and compare the spatial Cell, authority Cell and Epoch. In the Sticky SLG scenario, a troop can move across Cells while the original authority remains responsible.

For bounded local trace retention, start the Mesh using `WF_STUDIO_MANAGEMENT_TRACES=1 make studio-mesh`. Production can be configured with authorized capture windows on a specific Worker. Follow **Inspect trace** in Timeline to open the span associated with an actual Runtime event. [Event and Trace contracts](../management-api/README.md)

## Run, verify and record

- **Playground and Test Lab** use a shared Scenario Framework. Test Lab presents real steps and assertions, retains recent results and offers JSON or JUnit from the same execution. Registered Go and JSON scenarios follow the extension contract. Run `performance-regression` here or through wfctl to verify actual Tick and Management viewport budgets on a bounded local fixture. The local suite checks AOI membership transitions, the original Cell’s Ghost and a single damage commit after retry. The **Idempotent Command** and **AOI and Ghost** presets use the same MMO profile and Scenario Framework. **Large Scale World** starts a separate managed Load Lab World. **Worker Failure and Recovery** opens the corresponding Chaos experiment when the trusted process bundle is available.
- **Chaos Lab** starts a disposable cluster for the configured experiment. Supported experiments cover Worker crash and restart, Standby takeover, storage outage, migration interruption, a Worker link failure and the surviving Gateway session. It captures the actual process lifecycle, topology, events, assertions and permitted traces.
- **Load Lab** measures comparable local Runtime, Management and Studio phases. With a trusted Sandbox bundle, it also supports managed durable Mesh workloads with 1, 2, 4 or 8 Workers, configurable active movers and AOI, bounded progress and separate timings. Reports preserve the measured configuration and stated time budget.
- **Recording and Replay** captures observed Snapshot, Delta and available diagnostic feeds and verifies archive integrity on playback. The fixed-tick in-process Simulation re-execution path runs real inputs through the Runtime, compares state digests and reports the first difference.

```sh
go build -o /tmp/wfctl ./cmd/wfctl
/tmp/wfctl scenarios run -id mmo-seamless
/tmp/wfctl tests run -suite local-regressions -junit /tmp/worldfabric-studio.xml
/tmp/wfctl replay record -seed 1729 > /tmp/worldfabric-simulation.json
/tmp/wfctl replay verify -file /tmp/worldfabric-simulation.json
jq '.plan' /tmp/worldfabric-simulation.json | /tmp/wfctl replay execute -plan -
```

`replay execute` runs the bounded plan in a fresh local Runtime and reports the executed steps and final digest. `replay verify` compares the archived checkpoints. Studio offers both actions separately.

The simulation log records a fixed-tick local Runtime. Running a managed multi-Worker scenario again is input re-execution. Its new run verifies receipts, authority and Runtime events. A distributed execution has no determinism guarantee. [Scenario and Profile extension contracts](extension-guide.md) · [Performance methods and measured ranges](performance-budget.md)

Use `wfctl replay record -plan PATH` to archive a fixed-tick input plan from an external tool. Start from the default archive’s `.plan` and supply values in the supported input fields. Use `-plan -` to read from standard input. [Input plan verification](verification-evidence.md#v397-固定-tick-外部输入归档)


## Production administration

Production connections default to read access. Each client certificate is authorized for explicit connections, with a distinct credential for permitted upstream mutations. World Administration exposes the action grants that both hops accept. Verified operations cover pending topology cancellation, reviewed topology publication, authority offload, Worker admission, retirement and drain, exact entity removal, temporary Trace capture and bounded Worker viewport recording. Publication uses each Runtime’s supported geometry protocol and supports checking the original receipt after a lost response. Each operation validates its Runtime scope and records its observed outcome. Browser recording history stays within the current authorized connection, World, Space and Runtime instance. The acceptance matrix tracks broader World lifecycle operations and deployment-specific coverage. [Management API](../management-api/README.md) · [Production security](security.md#production-studio)

On a durable connection with an explicit admission grant, World Administration can reserve a Worker ID, a Cell, and an optional failure domain. Review the target and type the Worker ID to confirm. Start the Worker through the deployment workflow.

Production read roles are Viewer, Developer, Tester, Operator and Administrator. Viewer can inspect scoped state. Developer and Administrator can also query retained traces. Developer, Tester, Operator and Administrator can read scoped diagnostics. Operator and Administrator can perform explicitly granted actions. Sandbox experiments use a server-configured local mode and an isolated process bundle. [Permissions and operating modes](security.md)

## CLI and verification

```sh
/tmp/wfctl capabilities -runtime http://127.0.0.1:8092
/tmp/wfctl worlds list -runtime http://127.0.0.1:8092
/tmp/wfctl diagnostics report -runtime http://127.0.0.1:8092 -max-age 30s
make studio-test
make studio-e2e
make studio-mesh-e2e
make studio-chaos-e2e
make studio-production-e2e
```

wfctl returns JSON for inspection and reports, and NDJSON for event watching. Use `wfctl traces search -worker west -command COMMAND_ID` on a compatible Management connection. Its scoped native references use the same source cursor as event watch. Resume uses the last emitted page cursor and its source generation. Use an explicit World, Space and instance for control. Exit codes are 0 for success, 1 for a failed request or run, 2 for invalid arguments and 130 for cancellation.

The exact platform contract, requirement matrix and reproducible evidence provide the current completion state. [Architecture](architecture.md) · [Contract](COMPLETION_GOAL.md) · [Acceptance matrix](acceptance-matrix.md) · [Evidence](verification-evidence.md) · [Troubleshooting](troubleshooting.md)

Use `wfctl recordings capture -runtime http://127.0.0.1:8099 -bounds 0,0,32,16 -frames 8 -interval 500ms > observation.json` to capture the authorized viewport through the Management API. Choose a rectangle inside the current World and Space. Open the checksummed archive with **Import JSON** in Recording & Replay, or inspect it with `wfctl recordings inspect -file observation.json`. CLI capture includes snapshots, deltas and viewport-derived events. It fails if the viewport is truncated, the instance changes or the request times out.

## Interactive world observation

Enabled single-process Spaces expose exact full-Space entity totals. Supported local and Mesh connections offer bounded hierarchical tile snapshots and deltas through the Management API or Studio. In a durable Mesh, enable `-management-committed-tiles` on the designated Worker to observe the whole committed Space at a single storage revision. See the [acceptance matrix](interactive-world-observation/acceptance-matrix.md) and [spatial aggregation guide](interactive-world-observation/spatial-aggregation.md) for verified coverage and limits.

A durable Mesh can register a backup tile provider from the same storage lineage. The map identifies the current provider and its sample, independently of the connection status. Attach a diagnostic Gateway to inspect its actual Player Observer configuration, committed membership and scoped native history. Authorized Gateway changes use the protected Management API. [Player Observer configuration](interactive-world-observation/observer-configuration.md)


In a built-in MMO Sandbox, focus the map and press **Home** to fit the Space. Use the wheel to zoom through aggregate tiles into detailed observation. Search or click a loaded entity. **F** focuses it and **T** toggles following. Open **World population** in the map toolbar for full-Space counts and coverage independent of the visible viewport. The view reports stale or partial observations with their source. A supported Space also reports its scheduled or planned movers, or the count of logical entities with nonzero committed velocity. Each count belongs to its displayed Space sample.

In the Inspector, open **Debug Observers** to create a temporary debug lease, or open **Player Observer configuration** for a supported MMO player. Edit the available fields or drag the gizmo, then use **Apply** to submit the preview. The Inspector shows the accepted Runtime revision and the available actual membership. **Cancel** discards the preview. The MMO Player Observer samples on gameplay requests. Periodic debug sampling uses a separate lease. Sandbox can export the accepted configuration as a reusable scene for wfctl or Test Lab. Production reads and writes follow the selected source and server grants. [Observer grants, CLI and scenarios](interactive-world-observation/observer-configuration.md)

Use **Commands** to search actions and **Shortcuts** to edit, import or export a Keymap. Use the corresponding toolbar or Inspector button for non-keyboard access. **Player Control** is a distinct Sandbox mode. [Keymap and input modes](interactive-world-observation/interaction-system.md) · [Camera and coordinate precision](interactive-world-observation/camera-and-coordinate-system.md)

See the [specialized architecture](interactive-world-observation/architecture.md), [scale and resource budget](interactive-world-observation/performance-budget.md) and [reproducible evidence](interactive-world-observation/verification-evidence.md) for the supported modes. See the [delivery report](interactive-world-observation/final-delivery-report.md) for verified scale and acceptance scope. To reproduce the optional ten-million stationary-entity local aggregation run, use `make studio-ten-million-world-benchmark` after installing Chromium for Playwright.
