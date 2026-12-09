# Live World capacity and performance

## Measured reference

Tests use Apple M4 with 10 CPU cores and 34,359,738,368 bytes of RAM, macOS arm64, Go 1.27.1, etcd 3.7.1 and Chromium 159.0.8154.6 with SwiftShader for recorded browser runs. The workspace baseline is `54585ba3` plus the Live World changes. See [verification evidence](verification-evidence.md) for commands, precise configurations, scope and failed runs.

| Runtime experiment | Workers | MMO Players | Open Player Observers | Measured result |
| --- | ---: | ---: | ---: | --- |
| Functional interactive run | 2 | 100 | 100 | 33 diagnostic samples over 1,830.103 s, 67,300 accepted input commands, 0 rejected |
| Browser stability | 2 | 100 | 100 | 64 samples over 3,636.124 s, 146,500 accepted inputs and zero rejected inputs |
| Small live world | 4 | 1,000 | 100 | Two verified input rounds and 998 committed movers at each post-round sample |
| Large live world | 4 | 10,000 | 256 | Two verified input rounds and 10,000 logical Players across complete committed aggregate reads |
| Large browser exploration | 4 | 10,000 | 256 | Complete world overview in 256 tiles; 9,142 committed movers and authoritative Player #2048 AOI |
| Full observer stress | 8 | 1,000 | 1,000 | All 1,000 completed a sample; 923 had a sample in the final five seconds after selected-Observer prioritization |

Player counts represent successful MMO admissions. Committed movers are sampled durable simulation state. Accepted input counts represent command receipts. Observer opening, first completed sample, five-second freshness and Gateway session state each use separate counters.

The 30-minute browser run measured Worker RSS ranges of 36,552,704–40,321,024 bytes and 32,800,768–35,979,264 bytes, based on raw diagnostics. Maximum observed latest-tick duration was 177.659 ms and 125.293 ms respectively. These are maxima of individual sampled latest-tick values. Browser JavaScript heap-use samples ranged from 25,896,136 to 70,173,808 bytes, with reloads during the test. No frame callback statistic is used as a display-frame measurement. [Raw-derived resource summary](evidence/stability-100-summary.json)

## Boundaries

- The default launches two Workers, 100 server-driven MMO Players, 100 observations and a 50 ms tick. The large measured test uses a 1,000 ms tick, 256 observers and a higher-resource configuration requiring explicit confirmation.
- The live session uses a dedicated HTTP gameplay client with 12 connections per Worker host and bounded idempotent input retries. The Management client retains a separate connection pool.
- Four additional selected-Player Observer leases, eight Studio consumers per shared lease and a two-minute expiry bound optional workloads. Disconnect cleanup can release a reservation early. The same underlying Player projection serves its current consumers.
- The isolated Live World etcd enables 30-second periodic history compaction. The default storage capacity protection remains active. This bounds revision history while the live data set and durable receipt retention remain properties of Runtime.
- The current Worker topology supports one Cell per assigned Worker. Reference scenarios with more Cells than Workers require a different Runtime topology contract. The Launcher uses the supported topology and reports its actual Cell count.

The seven-mode observation comparison is recorded in the [measurement summary](evidence/observation-overhead-summary.json). It used five diagnostic reads per phase in the same 100-Player session. Median sampled latest-tick duration ranged from 11.102 to 23.355 ms across the tested modes. Short-window diagnostic variation and differences in behavior timing may affect these values. The 60-minute test recorded Worker RSS ranges of 38,305,792–40,337,408 and 33,685,504–36,175,872 bytes. The first and last quarter median RSS values were 39,411,712 and 39,297,024 bytes on the first Worker and 34,988,032 and 35,045,376 bytes on the second. Browser heap samples cover periodic reloads. [Long-run resource evidence](evidence/stability-60-summary.json)
