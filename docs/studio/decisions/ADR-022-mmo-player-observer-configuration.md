# ADR-022 — MMO Player Observer configuration

## Decision

The MMO Profile owns the Player Observer specification and per-joined-player overrides. Existing direct, session and shared-frame MMO observation paths read a single immutable configuration per projection. A projection with configuration metadata returns the revision it actually used. It can finish after a newer revision has been accepted.

The first revision inherits the Profile defaults. In an opted-in Profile, changing the effective fields or their inheritance advances the revision under the existing per-player coordination boundary. The Profile keeps its visibility function and owns the bounds for exit radius and membership. The Profile releases the override with the joined player. Its default observation behavior applies when the host has no configuration policy.

Management registers an explicit Profile binding in the matching Space. Diagnostics permission controls reads. A production control host must enable this action over mTLS and grant it separately from Debug Observer control. The Studio Sandbox reuses the same command and validation contract. Its browser keeps draft edits locally until submission.

## Alternatives

Using Debug Observer membership for a player would bypass the existing Profile filtering and conflate diagnostic and gameplay state. Storing configuration in the Gateway would limit callers to gateway sessions and duplicate Profile rules across projection paths. Persisting overrides would require a durable player contract, ownership transfer and recovery semantics beyond the current scoped runtime state.

## Compatibility and cost

Query and control routes and the Sandbox projection fields are additive. Existing gameplay payloads retain their contracts. The normal observation path keeps its existing spatial query and visibility filter. Enabled Profiles read a per-player atomic pointer, with immutable state allocated on an accepted configuration change. Unconfigured Profiles use the default values. The bounded benchmark and real tests are recorded in the [specialized evidence](../interactive-world-observation/verification-evidence.md).

The in-process and Gateway-hosted MMO Profile share this decision. The Gateway's optional Management host records actual Profile configuration decisions in its bounded native journal. It links the same diagnostics-only session reference to already committed gameplay membership samples. A Management read copies the last accepted member set within its diagnostic cap. It does not advance the gameplay stream.

The distributed operation requires separate production mTLS controls and a configured maximum exit radius. The same Profile session keeps its settings when authority moves between Workers. Joining a different Gateway or restarting the hosting Gateway starts a new session. See the [real migration and TLS acceptance](../interactive-world-observation/verification-evidence.md#e63-持久化双-worker-玩家-aoi-授权控制).

## Sampled geometry

The optional projection geometry carries the anchor and entry and exit radii from the player position read and settings actually used by the Profile. The same geometry accompanies the retained management membership and may differ from a later configuration or entity read. Preserve the existing projection interface for other Profiles. Locally hosted projections and the Gateway management journal use the same diagnostic path. A Profile without geometry continues to return its existing membership response.

This extension adds one small value to the projection and one optional JSON field to authorized management samples. It performs no additional entity query or stream, and gameplay responses have no added fields. The map renders the supplied region and continues to use the authorized membership rather than deriving it from the drawing. [Runtime and browser evidence](../interactive-world-observation/verification-evidence.md#e101-同一真实投影的-aoi-锚点与实际边界).
