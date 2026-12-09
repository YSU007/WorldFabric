# Live World Sandbox architecture

## Session and ownership

A Studio Sandbox process owns at most one Live World. The existing sandbox process manager allocates loopback endpoints, separate credentials, and a temporary data directory before launching etcd, Coordinator, Workers and an optional Gateway. Studio retains the session through browser disconnection. Stop cancels the server context and joins owned workloads and processes before releasing the exclusivity lease.

Only the sandbox’s loopback, same-origin management client may start a session or request recovery. Requests contain typed scale settings and logical Worker IDs. Process paths are selected from the configured binary manifest. The session permits four controlled Worker restarts. Process lifecycle records use ordinals and logical role names.

Managed Live World storage uses etcd periodic history compaction with 30-second retention. This limits superseded MVCC data while retaining the default capacity protection. Committed state and durable receipts retain their existing Runtime semantics. Data already compacted may require a fresh observation baseline. The scope, experiment results and remaining scale limits are in the [verification evidence](verification-evidence.md).

## Player and observation provenance

The workload uses the MMO Profile and the mesh Game API for Join and Input. Runtime resolves Cell, authority and Epoch. The behavior driver submits a bounded number of concurrent operations, produces repeatable behavior from the seed and reports real admissions, accepted inputs and failures. Server-driven players and real protocol-connected Gateway bots have separate counters.

Global observation follows the existing Management interface and committed spatial index. The Player AOI view reads a snapshot from the actual MMO Player Observer or protocol consumer. Reads leave the gameplay cursor alone. Four additional time-limited MMO Observers can be opened for actively examined players outside the steady workload. Explicit activation is authorized and bounded. The observer sampler owns capture, resync and cleanup.

Logical UI identity uses the hosted session, World, Space and selected Entity ID. It survives a Worker generation change while stale entity and map data are cleared. Runtime generation and Epoch still govern stream validation. Follow is restored from new authoritative samples, and the pure Player AOI canvas receives only the retained actual Player view.

## Recording

The ordinary management recording retains its existing v1, v2 and v3 formats. A Live Player AOI recording uses v4 and carries the session ID, actual MMO samples, explicit gaps and sampled camera bounds. It contains a single Player’s observed frames and preserves the usual byte and time limits. Replay validates the archive digest before importing a recording. The same format is supported by `wfctl recordings inspect`.

## Movement and control ownership

Control mode obtains a short lease on a server-driven Player. The workload and user share the normal MMO Input entry point. The workload skips the leased entity while the user submits fenced, sequenced commands. Lease expiry stops the manual input before automatic movement resumes. Gateway bots use the separate, ordinary game protocol client path.

Opening a Player view creates or refreshes a bounded read reservation for that browser consumer. Releasing it drops only the consumer's reference. Workload-owned projections keep running. The settings and actual geometry remain separate from the management viewport; the Player-only map paints the actual retained membership.

## Engineering review

- **Runtime and identity.** MMO admission and input use the Profile and authoritative Worker routing. Entity ID, World and Space identify the selection; the Studio session scopes its lifetime. The tracked read consults authority independently of the viewport. The browser renders actual positions and marks a transition or missing sample. LIVE-004, LIVE-021, LIVE-024.
- **AOI semantics.** Studio reads retained membership from the actual observer. Server-driven workload sampling and Gateway game consumption remain responsible for producing updates. The isolated player-only renderer cannot query the administrator detail stream. Concurrent API readers receive the same retained sample. Missing data requires a fresh baseline. LIVE-005, LIVE-023, LIVE-026.
- **Distribution and performance.** The world summary consumes committed counts, Worker samples and coverage. The detailed viewport preserves its original limit. The 10,000-player browser needs 256 tiles for the full map in the recorded test. The selected-observer scheduler prioritizes four bounded extra leases without expanding the population of running game clients. LIVE-020, LIVE-022, LIVE-025.
- **Lifecycle and security.** Only the trusted Sandbox can start or mutate an owned session. Connection refresh changes observation state and preserves the session. Stop and lease expiry join the process tree. Runtime startup failure, cancellation, independent process ownership and user control expiry have isolated regression coverage. LIVE-006, LIVE-012, LIVE-026.
- **Compatibility.** The Runtime architecture check has no dependency on Studio packages. Existing observation archive versions remain readable. The new v4 metadata is optional and the macOS full Go regression and Linux Go 1.23 short regression both passed. LIVE-026.
