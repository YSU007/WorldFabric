# WorldFabric

English · [简体中文](README.zh-CN.md)

WorldFabric is a Go engine for persistent, distributed game worlds. It runs MMO and strategy (SLG) simulation on a shared runtime, from an in-process world to a multi-process deployment backed by etcd.

## Highlights

- **Cross-Cell authority handoff.** Workers transfer entities, pending timers, and command receipts as ownership moves. Etcd transactions fence stale owners, and command receipts let clients safely retry supported operations. Selected layouts can keep authority on a Worker while an entity moves across spatial Cells. [Ownership and recovery](docs/architecture/ownership.md)
- **Spatial views with bounded updates.** Subscribe to circular or rectangular areas of interest (AOI), receive filtered snapshots and deltas, and use stable Chunk addresses for spatial data. The MMO profile adds movement, combat, and observation through a dedicated session Gateway. [MMO profile](docs/architecture/mmo-profile.md)
- **Persistent strategy simulation.** Model cities, resources, and marching troops. Route changes replace pending timers, and cameras can display troops along their routes using fog-of-war and zoom-level policies. [SLG profile](docs/architecture/slg-profile.md)

## Quick start

With Go 1.23 or later, run the in-process cross-Cell demo.

```sh
git clone https://github.com/YSU007/WorldFabric.git
cd WorldFabric
go run ./examples/multi_cell
```

Follow one entity as its authoritative Cell changes and both sides receive AOI updates.

| Command | What to look for |
| --- | --- |
| `go run ./cmd/worldd` | An in-memory world emits JSON Lines for snapshots, visibility changes, movement, and timers. |
| `go run ./examples/mmo_world` | A player moves across Cells and attacks an NPC. |
| `go run ./examples/slg_world` | A troop marches across Cells and replaying a battle command settles it once. |
| `go run ./examples/slg_world -sticky-authority` | A troop moves to a different spatial Cell while keeping its original authority Cell. |
| `go run ./examples/slg_world -plan-route` | The server plans a detour around a static obstacle. |

## WorldFabric Studio

With `etcd` on PATH, `make studio` opens the Live World launcher. It starts an isolated multi-Worker MMO world where you can follow a Player and inspect that Player’s actual AOI. [Live World Sandbox guide](docs/studio/live-world-sandbox/world-session.md)

With Go 1.23+ and Node 22.12+ on a supported Node release, run `make studio` and open `http://127.0.0.1:8090`. The workbench connects to the live engine to inspect Cells, entities, authority, and replicas. A local Sandbox includes MMO movement and SLG marching. For attach mode, development hot reload, and current limits, see the [Studio guide](docs/studio/README.en.md).

wfctl, Scenario Framework, Trace, Replay, Chaos Lab, Load Lab, and Production Management use the same live Runtime and versioned Management API. [Delivery and acceptance report](docs/studio/final-delivery-report.md)

Use Auto LOD to explore full-Space aggregates and detailed viewports, inspect supported Observer configurations, and customize Studio commands and keys. [Interactive world observation](docs/studio/README.en.md#interactive-world-observation) · [Verified scope and measurements](docs/studio/interactive-world-observation/final-delivery-report.md)

## Architecture and deployment

The session Gateway owns client sessions and observation cursors. Workers run simulation and own authoritative writes. In durable mode, etcd validates authority, stores state and receipts, and supports recovery. The in-process option embeds simulation and spatial APIs in a Go process. [Architecture overview](docs/architecture/overview.md)

| Deployment | Guide |
| --- | --- |
| Local multi-process mesh | [Two-Cell Compose setup](deployments/mesh/README.md) |
| Persistent MMO with a session Gateway | [MMO deployment](deployments/mmo/README.md) |
| Durable authority and recovery | [Etcd-backed authority](deployments/authority/README.md) · [Quorum, standby, and snapshot recovery](deployments/ha/README.md) |
| Multiple hosts with TLS | [Multi-host deployment](deployments/ha/multi-host/README.md) |
| Native etcd KV transport | [Optional gRPC build, configuration, and verification](docs/benchmark/phase-9-etcd-native-kv-candidate.md) |

## Measured capacity

A recorded **1,000,000-entity** test passed after initial AOI synchronization. Across **16 Workers on two physical hosts**, all **24 rounds** completed on schedule in a **120-second** window. The run processed **240,000 movement inputs** and **240,000 observations** with no application or Tick errors. The lowest successful Worker Tick rate was **18.233 Hz**. All etcd voters in this capacity test ran on the Windows host. [Test setup and results](docs/benchmark/phase-9-native-split-million.md#million-pass) · [Machine-readable evidence](docs/benchmark/phase-9-native-split-million-pass.json)

The benchmark archive includes test conditions and failed runs. Use the commit map to find the published source snapshot corresponding to an original benchmark revision. [Benchmark index](docs/benchmark/results.md) · [Benchmark commit map](docs/research/published-commit-ids.tsv)

## Development

Run `go test -short ./...` for a quick check. With `etcd`, `etcdctl`, and `etcdutl` on your PATH, `make verify` runs the full Go tests, race detector, and vet. Use `make fuzz` for the fuzz suite and `make bench` for package benchmarks.

[World API](engine/world) · [Topology and authority](docs/architecture/runtime-topology.md) · [Observability](docs/architecture/observability.md) · [Release evidence](docs/roadmap/release-review.md)

## License

[Apache License 2.0](LICENSE)
