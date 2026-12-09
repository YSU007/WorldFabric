# ADR-025 Manage bounded periodic Debug Observer samples

Accepted 2026-12-08.

Previously managed observers reconciled membership when created, configured or explicitly resampled. This limited observation during movement. Observers must keep the same Runtime membership, region, authorization and native transition rules under continuous sampling.

The existing Management lease registry schedules optional samples for managed Debug Observers. The Runtime owns the validated cadence configuration and applies the same revision, geometry and member reconciliation contracts. The registry bounds each scope by its lifetime and permits four periodic leases per registry. A lease has one outstanding callback and sampled data remains authoritative to the last successful sample. The next interval starts after completion, limiting the impact of slow backend reads. A sample has a 180 ms deadline and uses the same synchronization boundary as explicit operations. Failed reads retain the preceding sample. Disabled, expired and removed leases stop scheduling. Manual sampling remains the default for existing clients.

An interval in the simulation tick would couple a diagnostic capability to game scheduling. Making Studio refresh the engine would give browser lifetime and client concurrency control over sampling. Studio uses a cancelable, read-only request for its selected retained sample. The five-minute lease and the existing permission gates are unchanged. Player game consumers retain their own Profile sampling lifecycle. The API carries exact requested milliseconds, with a bounded interval and optional field for compatibility.

The registry serializes management controls with periodic samples. Under simultaneous use, a management request can wait for the current sample within its request context. Real Worker latency, timer lag and the observed sampling overhead remain separately measurable.
