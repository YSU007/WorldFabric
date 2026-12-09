# ADR 026 — Scoped Observer operation correlation

## Context

Observer history already exposes the accepted configuration revision. A failed update can share that revision with any number of earlier or later attempts. A Debug Observer update also emits membership and lifecycle events during the same Runtime operation. Tracing may be disabled or sampled out.

## Decision

The Runtime assigns an opaque `observer-` identifier when it produces the events for a configuration attempt. All events emitted synchronously by a Debug Observer configuration attempt share that value. The MMO Profile forwards the same identifier when it reports its decision to the local journal or a Gateway journal. Independent player observation requests continue to record the revision actually used to sample membership.

Management v1 exposes the optional `operationId` only in history explicitly scoped to the authorized Observer. The identifier is diagnostic. Authorization, optimistic concurrency, trace collection, command receipts, and idempotency retain their existing contracts. An entropy error omits the optional field and leaves configuration behavior intact.

## Effects

Wire compatibility is preserved through the existing optional event field. Each diagnostic attempt uses a fixed-size identifier. Normal simulation ticks and passive sampling do not generate new identifiers. Event retention follows the existing bounded Runtime journal. Unscoped feeds and generic audit records continue to apply their existing redaction rules.
