import { z } from 'zod'

const decimal = z.string().regex(/^(0|[1-9][0-9]{0,19})$/)
const time = z.iso.datetime({ offset: true })
export const vec = z.object({ X: z.number(), Y: z.number() })
const bounds = z.object({ Min: vec, Max: vec })
export type Vec = z.infer<typeof vec>
export type Bounds = z.infer<typeof bounds>

const definition = z.object({
  id: z.string(), name: z.string(), description: z.string(), mode: z.string(),
  requires: z.array(z.string()), instructions: z.string(), expected: z.string(),
})
export const definitionsSchema = z.array(definition)
export type Definition = z.infer<typeof definition>
export const verificationDefinitionsSchema = z.array(z.object({
  id: z.string(), name: z.string(), managed: z.boolean().optional(),
  description: z.string().optional(), tags: z.array(z.string()).optional(),
}))
export type VerificationDefinition = z.infer<typeof verificationDefinitionsSchema>[number]

export const scenarioSchema = z.object({
  definition, instanceId: z.string(), actor: decimal, target: decimal.optional(), commands: z.array(z.string()),
  playerPerspective: z.enum(['mmo-aoi', 'slg-fog']).optional(),
})
export type Scenario = z.infer<typeof scenarioSchema>

const observerSourceSchema = z.object({ id: z.string().min(1).max(128), instanceId: z.string().min(1).max(128), history: z.boolean().optional(), density: z.boolean().optional(), densityRegion: z.boolean().optional(), canConfigure: z.boolean().optional() })

export const spaceSchema = z.object({
  id: z.string(), bounds, topologyVersion: decimal, chunkPopulation: z.boolean().optional(), chunkSize: z.number().positive(), cadence: z.string(),
  cells: z.array(z.object({ id: z.string(), bounds, worker: z.string().optional() })),
  layers: z.array(z.string()),
  spatialTileMovers: z.boolean().optional(),
  spatialTilePlanMovers: z.boolean().optional(),
  spatialTileDepth: z.number().int().min(1).max(10).optional(),
  spatialTileKinds: z.array(z.string().min(1).max(64)).max(16).optional(),
  committedSpatialTileKinds: z.array(z.string().min(1).max(64)).max(16).optional(),
  debugObservers: z.boolean().optional(), debugObserverSources: z.array(observerSourceSchema).max(4).optional(),
  playerObservers: z.boolean().optional(),
  playerObserverEventSources: z.array(z.string()).max(12).optional(),
  playerObserverSources: z.array(observerSourceSchema).max(4).optional(),
})
export type Space = z.infer<typeof spaceSchema>
export const chunkPopulationSchema = z.object({
  instanceId: z.string(), worldId: z.string(), spaceId: z.string(),
  x: z.string().regex(/^-?\d+$/), y: z.string().regex(/^-?\d+$/),
  topologyVersion: decimal, logicalCount: decimal, bounds, sampledAt: time,
  storageCluster: decimal.optional(), storageRevision: decimal.optional(),
})
export type ChunkPopulation = z.infer<typeof chunkPopulationSchema>
export const chunkPopulationPageSchema = chunkPopulationSchema.omit({ x: true, y: true, logicalCount: true, bounds: true }).extend({
  chunks: z.array(chunkPopulationSchema.pick({ x: true, y: true, bounds: true, logicalCount: true })).min(1).max(64),
})
export type ChunkPopulationPage = z.infer<typeof chunkPopulationPageSchema>
export type ObserverSource = z.infer<typeof observerSourceSchema>
export type PlayerObserverSource = ObserverSource
export const worldOverviewSchema = z.object({
  instanceId: z.string(), worldId: z.string(), consistency: z.literal('independent-space-samples'),
  coverage: z.enum(['complete', 'partial']), knownLogicalCount: decimal,
  spaces: z.array(z.object({
    spaceId: z.string(), bounds, topologyVersion: decimal, logicalCount: decimal, scheduledMovers: decimal.optional(), plannedMovers: decimal.optional(), committedMovers: decimal.optional(),
    pendingCommands: decimal.optional(), positionedTimers: decimal.optional(), openObservers: decimal.optional(), revision: decimal.optional(), sampledAt: time,
    persistentTimers: z.object({
      total: decimal, cells: z.array(z.object({ cellId: z.string().min(1).max(128), count: decimal })).min(1).max(64),
    }).optional(),
    sourceConnection: z.string().min(1).max(48).optional(), sourceInstance: z.string().min(1).max(128).optional(),
    cellPopulations: z.array(z.object({ cellId: z.string().min(1).max(128), workerId: z.string().min(1).max(256).optional(),
      spatialCount: decimal, authorityCount: decimal, pendingTimers: decimal.optional() })).min(1).max(64).optional(),
    workerPopulations: z.array(z.object({ workerId: z.string().min(1).max(256),
      spatialCount: decimal, authorityCount: decimal })).min(1).max(64).optional(),
  })).max(64),
  missingSpaces: z.array(z.string()).max(64),
}).superRefine((sample, context) => {
  const ids = [...sample.spaces.map((space) => space.spaceId), ...sample.missingSpaces]
  if (!ids.length || ids.length > 64 || new Set(ids).size !== ids.length ||
      (sample.coverage === 'complete') !== (sample.missingSpaces.length === 0) ||
      sample.spaces.reduce((sum, space) => sum + BigInt(space.logicalCount), 0n) !== BigInt(sample.knownLogicalCount)) {
    context.addIssue({ code: 'custom', message: 'Incompatible World population overview.' })
  }
  for (const space of sample.spaces) {
    if ([space.scheduledMovers, space.plannedMovers, space.committedMovers].some((value) =>
      value !== undefined && BigInt(value) > BigInt(space.logicalCount)) ||
      space.committedMovers !== undefined && (!space.revision || space.revision === '0')) {
      context.addIssue({ code: 'custom', message: 'Incompatible mover population sample.' })
    }
    const cells = space.cellPopulations
    if (cells && (new Set(cells.map((cell) => cell.cellId)).size !== cells.length ||
        cells.reduce((count, cell) => count + BigInt(cell.spatialCount), 0n) !== BigInt(space.logicalCount) ||
        cells.reduce((count, cell) => count + BigInt(cell.authorityCount), 0n) !== BigInt(space.logicalCount))) {
      context.addIssue({ code: 'custom', message: 'Incompatible Cell population sample.' })
    }
    if (space.positionedTimers !== undefined && (!cells || space.pendingCommands === undefined ||
        BigInt(space.positionedTimers) > BigInt(space.pendingCommands) ||
        cells.some((cell) => cell.pendingTimers === undefined) ||
        cells.reduce((count, cell) => count + BigInt(cell.pendingTimers ?? '0'), 0n) !== BigInt(space.positionedTimers)) ||
        space.positionedTimers === undefined && cells?.some((cell) => cell.pendingTimers !== undefined)) {
      context.addIssue({ code: 'custom', message: 'Incompatible positioned timer sample.' })
    }
    const persistent = space.persistentTimers
    if (persistent && (space.positionedTimers !== undefined || !cells || persistent.cells.length !== cells.length ||
        persistent.cells.some((cell, index) => cell.cellId !== cells[index].cellId) ||
        persistent.cells.reduce((count, cell) => count + BigInt(cell.count), 0n) !== BigInt(persistent.total))) {
      context.addIssue({ code: 'custom', message: 'Incompatible persistent timer sample.' })
    }
    const workers = space.workerPopulations
    if (workers && (new Set(workers.map((worker) => worker.workerId)).size !== workers.length ||
        workers.reduce((count, worker) => count + BigInt(worker.spatialCount), 0n) !== BigInt(space.logicalCount) ||
        workers.reduce((count, worker) => count + BigInt(worker.authorityCount), 0n) !== BigInt(space.logicalCount))) {
      context.addIssue({ code: 'custom', message: 'Incompatible Worker population sample.' })
    }
  }
})
export type WorldOverviewReport = z.infer<typeof worldOverviewSchema>

export const spatialTileSchema = z.object({
  instanceId: z.string(), worldId: z.string(), spaceId: z.string(), level: z.number().int().min(0).max(10),
  worldBounds: bounds, topologyVersion: decimal, revision: decimal, logicalCount: decimal, sampledAt: time,
  entityKind: z.string().min(1).max(64).optional(),
  population: z.enum(["scheduled-movers", "scheduled-position-movers", "committed-movers", "committed-position-movers"]).optional(),
  kindCounts: z.object({
    kinds: z.array(z.object({ kind: z.string().min(1).max(64), count: decimal })).min(1).max(16),
    other: decimal,
  }).optional(),
  authorityNode: z.string().min(1).max(256).optional(),
  authorityCounts: z.array(z.object({ nodeId: z.string().min(1).max(256), count: decimal })).max(512).optional(),
  authorityCountsScope: z.literal("tile-window").optional(),
  regionalPersistentTimers: decimal.optional(),
  spatialWorkerCounts: z.object({
    workers: z.array(z.object({ nodeId: z.string().min(1).max(256), count: decimal })).max(512),
  }).optional(),
  coverage: z.enum(['complete', 'partial', 'worker']),
  consistency: z.enum(['atomic-space', 'fixed-owner-publications', 'worker-publication', 'committed-authority']),
  storageClusterId: decimal.optional(),
  projectedCount: decimal.optional(),
  sources: z.array(z.object({ workerId: z.string(), instanceId: z.string(), revision: decimal, publication: decimal, sampledAt: time })).max(512).optional(),
  missingWorkers: z.array(z.string()).max(512).optional(),
  tiles: z.array(z.object({ x: z.number().int().nonnegative(), y: z.number().int().nonnegative(), bounds,
    logicalCount: decimal, projectedCount: decimal.optional() })).max(256),
})
export type SpatialTilePage = z.infer<typeof spatialTileSchema>
export const spatialTileFrameSchema = z.object({
  type: z.enum(['snapshot', 'delta']), streamId: z.string().min(1).max(128),
  sequence: decimal, base: decimal.optional(), page: spatialTileSchema,
})
export type SpatialTileFrame = z.infer<typeof spatialTileFrameSchema>
export const debugObserverConfigurationSchema = z.object({
  shape: z.enum(['circle', 'rectangle']), radius: z.number().default(0),
  width: z.number().default(0), height: z.number().default(0), hysteresis: z.number().nonnegative(),
  offset: vec, maxEntities: z.number().int().min(1).max(512), enabled: z.boolean(),
  updateIntervalMs: z.union([z.literal(0), z.number().int().min(250).max(5000)]).optional(),
})
export type DebugObserverConfiguration = z.infer<typeof debugObserverConfigurationSchema>
const debugObserverSchema = z.object({
  id: decimal, revision: decimal, target: decimal.optional(), anchorPosition: vec, center: vec,
  defaults: debugObserverConfigurationSchema, effective: debugObserverConfigurationSchema, overridden: z.boolean(),
  membership: z.array(decimal).max(512), sampledAt: time, leaseExpiresAt: time.optional(),
  sampling: z.object({
    status: z.enum(['scheduled', 'succeeded', 'timed_out', 'unavailable']), lastAttemptAt: time.optional(),
  }).optional(),
  diagnostics: z.object({
    samplingDurationNs: decimal, membershipReconciliationNs: decimal.optional(), memberSource: z.enum(['logical-entity-index', 'mesh-public-runtime-query']),
    membershipWindow: z.object({ from: time, to: time, entered: z.number().int().min(0).max(512), left: z.number().int().min(0).max(512) }).optional(),
  }).optional(),
})
export type DebugObserver = z.infer<typeof debugObserverSchema>
const debugObserverScope = z.object({ instanceId: z.string(), worldId: z.string(), spaceId: z.string() })
const playerAOISettingsSchema = z.object({
  radius: z.number().positive(), hysteresis: z.number().nonnegative(), maxEntities: z.number().int().nonnegative(),
})
const playerAOISchema = z.object({
  entityId: decimal, revision: decimal, visibilityPolicy: z.string().min(1), samplingMode: z.string().min(1).max(64).optional(),
  defaults: playerAOISettingsSchema, effective: playerAOISettingsSchema, override: playerAOISettingsSchema.partial(),
  limits: z.object({ maxOuterRadius: z.number().positive(), maxEntities: z.number().int().positive() }).optional(),
})
const playerObservationGeometry = z.object({
  center: vec, radius: z.number().positive(), exitRadius: z.number().positive(),
}).refine(({ radius, exitRadius }) => exitRadius >= radius)
export type PlayerObservationGeometry = z.infer<typeof playerObservationGeometry>
const playerObserverMembershipSchema = z.object({
  projectionId: z.string().min(1).max(128), sequence: decimal, configurationRevision: decimal, sampledAt: time,
  captureDurationNs: decimal, payloadBytes: decimal.optional(), geometry: playerObservationGeometry.optional(), transitionFrom: time.optional(),
  workerRead: z.object({ workerId: z.string().min(1).max(256).optional(), boundaryContributions: z.number().int().nonnegative(), boundaryCandidates: z.number().int().nonnegative(),
    candidatePayloadBytes: z.number().int().positive(), replicaResponseBytes: decimal.optional(), boundaryMembers: z.array(decimal).max(128).optional() }).optional(),
  exclusions: z.object({
    outsideEffectiveRegion: z.number().int().min(0).max(0xffff_ffff),
    visibilityPolicy: z.number().int().min(0).max(0xffff_ffff),
    entityLimit: z.number().int().min(0).max(0xffff_ffff),
  }).optional(),
  visible: z.array(decimal).max(1024),
  entered: z.number().int().min(0).max(1024), left: z.number().int().min(0).max(1024), reset: z.boolean(),
})
export type PlayerObserverMembership = z.infer<typeof playerObserverMembershipSchema>
export const playerObserverSchema = debugObserverScope.extend({
  configuration: playerAOISchema, membership: playerObserverMembershipSchema.optional(),
})
export type PlayerAOISettings = z.infer<typeof playerAOISettingsSchema>
export type PlayerAOIConfiguration = z.infer<typeof playerAOISchema>
const debugObserverComparisonSchema = z.object({
  consistency: z.literal('retained-observer-samples'),
  oldestSampleAt: time, newestSampleAt: time, sharedMembers: z.array(decimal).max(512),
  rows: z.array(z.object({ observer: debugObserverSchema, difference: z.array(decimal).max(512) })).min(2).max(4),
})
export type DebugObserverComparison = z.infer<typeof debugObserverComparisonSchema>
const observerDensity = (limit: bigint) => z.object({
  topologyVersion: decimal, sampledAt: time, oldestSampleAt: time.optional(), newestSampleAt: time.optional(),
  total: decimal, unassigned: decimal, region: z.object({ bounds, outside: decimal }).optional(), cells: z.array(z.object({ cellId: z.string().min(1).max(128), count: decimal })).min(1).max(64),
}).superRefine((sample, context) => {
  const total = BigInt(sample.total)
  if (total + BigInt(sample.region?.outside ?? "0") > limit || new Set(sample.cells.map((cell) => cell.cellId)).size !== sample.cells.length ||
      BigInt(sample.unassigned) + sample.cells.reduce((sum, cell) => sum + BigInt(cell.count), 0n) !== total ||
      total > 0n && (!sample.oldestSampleAt || !sample.newestSampleAt ||
        Date.parse(sample.oldestSampleAt) > Date.parse(sample.newestSampleAt) ||
        Date.parse(sample.newestSampleAt) > Date.parse(sample.sampledAt))) {
    context.addIssue({ code: 'custom', message: 'Incompatible retained Observer density sample.' })
  }
})
export const debugObserverDensitySchema = debugObserverScope.extend({ density: observerDensity(32n) })
export type DebugObserverDensity = z.infer<typeof debugObserverDensitySchema>

export function observerDensityBounds(region?: Bounds) {
  return region ? [region.Min.X, region.Min.Y, region.Max.X, region.Max.Y].join(',') : undefined
}

export const playerObserverDensitySchema = debugObserverScope.extend({
  openSessions: decimal, unobservedSessions: decimal, centers: observerDensity(128n),
}).refine((report) => BigInt(report.centers.total) + BigInt(report.centers.region?.outside ?? "0") + BigInt(report.unobservedSessions) === BigInt(report.openSessions))
export type PlayerObserverDensity = z.infer<typeof playerObserverDensitySchema>

export const debugObserverResultSchema = debugObserverScope.extend({
  ids: z.array(decimal).max(32).nullable(), target: decimal.optional(), observer: debugObserverSchema.optional(),
  comparison: debugObserverComparisonSchema.optional(),
})
export const debugObserverReceiptSchema = debugObserverScope.extend({
  id: decimal, action: z.enum(['create', 'configure', 'reset', 'resync', 'remove']),
  observer: debugObserverSchema.optional(), entered: z.array(decimal).max(512), left: z.array(decimal).max(512),
})


const connectedSchema = z.object({
  apiVersion: z.literal('v1'), instanceId: z.string(), worldId: z.string(), mode: z.string(), profile: z.string(),
  engineVersion: z.string().optional(), profileVersion: z.string().min(1).max(64).optional(), workerId: z.string().optional(), spaces: z.array(spaceSchema).nonempty(), queries: z.array(z.string()),
  eventTypes: z.array(z.string()), eventSources: z.array(z.string()).max(12).optional(), control: z.array(z.string()), diagnostics: z.array(z.string()),
  permissions: z.array(z.string()), limits: z.array(z.string()), studioMode: z.string(),
  worldSpaceSources: z.array(z.object({ connection: z.string().min(1).max(48), space: z.string().min(1).max(128) })).min(2).max(8).optional(),
  scenario: scenarioSchema.optional(), connectionId: z.string().optional(), experiments: z.array(z.string()).max(12).optional(),
  wideMotionDelta: z.boolean().optional(), liveSession: z.string().optional(), meshLoad: z.boolean().optional(), liveWorld: z.boolean().optional(),
})
export const connectionSchema = z.union([
  connectedSchema,
  z.object({ studioMode: z.string(), apiVersion: z.undefined().optional(), meshLoad: z.boolean().optional(), liveWorld: z.boolean().optional(), experiments: z.array(z.string()).max(12).optional() }),
])
export type Connection = z.infer<typeof connectionSchema>
export type Connected = z.infer<typeof connectedSchema>

export const connectionsSchema = z.array(z.object({ id: z.string(), label: z.string() })).max(12)
export type ManagementConnections = z.infer<typeof connectionsSchema>

const entity = z.object({
  id: decimal, kind: z.string(), position: vec, velocity: vec.optional(), version: decimal.optional(), viewVersion: decimal,
  spatialCell: z.string(), authorityCell: z.string(), authorityWorker: z.string().optional(), epoch: decimal,
})
export type Entity = z.infer<typeof entity>

export const detailSchema = entity.extend({
  components: z.record(z.string(), z.string()).optional(), componentsOmitted: z.boolean(),
  ghosts: z.array(z.object({ replicaCell: z.string(), sourceCell: z.string(), epoch: decimal, viewVersion: decimal })),
  ghostsOmitted: z.boolean(), ghostsUnavailable: z.boolean().optional(),
  timers: z.array(z.object({ id: z.string(), at: time.optional(), simTimeNs: decimal.optional(), group: z.string().optional() })).optional(),
  timersOmitted: z.boolean().optional(), timerScope: z.string().optional(),
  migration: z.object({ id: z.string(), stage: z.string(), source: z.string(), target: z.string(),
    sourceCell: z.string(), targetCell: z.string(), sourceEpoch: decimal, targetEpoch: decimal }).optional(),
})
export type Detail = z.infer<typeof detailSchema>

const boundaryGhostSource = z.object({ workerId: z.string(), cellId: z.string().optional(), sampledAt: time.optional(),
  status: z.enum(['complete', 'partial', 'unavailable', 'unsupported']) })
export const boundaryGhostsSchema = z.object({
  instanceId: z.string(), worldId: z.string(), spaceId: z.string(), entityId: decimal,
  sources: z.array(boundaryGhostSource).max(8),
  replicas: z.array(z.object({ replicaCell: z.string(), sourceCell: z.string(), epoch: decimal, viewVersion: decimal,
    replicaWorker: z.string(), supplierWorker: z.string() })).max(64),
})
export type BoundaryGhostReport = z.infer<typeof boundaryGhostsSchema>
export const boundaryGhostRegionsSchema = z.object({
  instanceId: z.string(), worldId: z.string(), spaceId: z.string(), sources: z.array(boundaryGhostSource).max(8),
  regions: z.array(z.object({ replicaWorker: z.string(), supplierWorker: z.string(), sourceCell: z.string(),
    bounds, replicaCount: decimal.optional() })).max(64),
})
export type BoundaryGhostRegions = z.infer<typeof boundaryGhostRegionsSchema>

export const standardViewportEntities = 512
export const maxViewportEntities = 1024
export const maxWideViewportEntities = 10_000
export type ViewportMode = 'standard' | 'expanded' | 'wide'

const viewportSnapshot = (maxEntities: number) => z.object({
  instanceId: z.string(), worldId: z.string(), spaceId: z.string(), topologyVersion: decimal,
  tick: decimal.optional(), simTimeNs: decimal.optional(), totalEntities: z.number().int().nonnegative().optional(), countScope: z.string().optional(),
  sampledAt: time, entities: z.array(entity).max(maxEntities), next: decimal.optional(), projectionSequence: decimal.optional(),
})
export const snapshotSchema = viewportSnapshot(maxViewportEntities)
export type Snapshot = z.infer<typeof snapshotSchema>

export const eventEnvelopeSchema = z.object({
  schemaVersion: z.literal('v1'), eventId: z.string(), type: z.string(), worldId: z.string(), spaceId: z.string(),
  eventOrigin: z.string().optional(), eventClass: z.string().optional(), instanceId: z.string().optional(),
})

export const runtimeEventSchema = eventEnvelopeSchema.extend({
  sourceId: z.string(), sequence: decimal, timestamp: time, entityId: decimal.optional(), cellId: z.string().optional(), relatedCells: z.array(z.string()).max(3).optional(),
  workerId: z.string().optional(), epoch: decimal.optional(), payload: z.unknown(),
  traceId: z.string().optional(), correlationId: z.string().optional(),
  sourceGeneration: z.string().optional(),
  stateVersion: decimal.optional(), topologyVersion: decimal.optional(), logicalTick: decimal.optional(),
  simTimeNs: decimal.optional(), commandId: z.string().optional(), migrationId: z.string().optional(), spanId: z.string().optional(),
  timerId: z.string().optional(),
  operation: z.enum(['schedule', 'plan']).optional(), operationId: z.string().optional(),
})
export type RuntimeEvent = z.infer<typeof runtimeEventSchema>

export const eventPageSchema = z.object({
  sourceId: z.string(), events: z.array(runtimeEventSchema.extend({ eventOrigin: z.literal('native.runtime') })).max(128),
  next: z.object({ generation: z.string(), sequence: decimal, dropped: decimal }),
  gap: z.array(z.enum(['generation_changed', 'overwritten', 'capture_incomplete', 'cursor_ahead'])).max(4).optional(), overwritten: decimal, more: z.boolean(), collectedAt: time,
})

export const traceAssociationPageSchema = eventPageSchema.omit({ events: true }).extend({
  worldId: z.string(), spaceId: z.string(), traceIds: z.array(z.string().regex(/^[a-f0-9]{32}$/)).max(128),
})

const traceSpanSchema = z.object({
  spanId: z.string(), parentSpanId: z.string().optional(), name: z.string(), workerId: z.string().optional(), sourceId: z.string().optional(),
  entityId: decimal.optional(),
  kind: z.number().int(), startTimeNs: decimal, endTimeNs: decimal, httpStatus: z.number().int().optional(),
  error: z.boolean().optional(), transportError: z.enum(['timeout', 'canceled', 'transport_error']).optional(),
  links: z.array(z.object({ traceId: z.string().regex(/^[a-f0-9]{32}$/), spanId: z.string().regex(/^[a-f0-9]{16}$/) })).max(8).optional(),
}).refine((span) => !!(span.sourceId || span.workerId) && BigInt(span.endTimeNs) >= BigInt(span.startTimeNs))

export const topologyReportSchema = z.object({
  worldId: z.string(), spaceId: z.string(), topologyVersion: decimal, collectedAt: time,
  assignmentSource: z.enum(['durable', 'configured', 'unavailable', 'conflicting']),
  assignmentSampledAt: time.optional(), partial: z.boolean(),
  cells: z.array(z.object({ id: z.string(), worker: z.string(), bounds })).max(512),
  links: z.array(z.object({ from: z.string(), to: z.string(), kind: z.literal('directory.registration') })).max(2048).optional(),
  observedRpc: z.array(z.object({
    from: z.string(), to: z.string(), sourceInstanceId: z.string(), targetInstanceId: z.string(),
    operation: z.string().min(1).max(64), acknowledgedAt: time,
  })).max(256).optional(),
  nodes: z.array(z.object({
    id: z.string(), role: z.enum(['worker', 'standby', 'gateway', 'coordinator', 'unknown']), ready: z.boolean().optional(),
    routingMode: z.enum(['entity-authority', 'mesh-ingress']).optional(),
    recovery: z.object({ kind: z.enum(['authority-reattached', 'management-reconnected']), at: time }).optional(),
    ingressHealth: z.object({
      configured: z.number().int().positive(), probed: z.number().int().positive(), reachable: z.number().int().nonnegative(), sampledAt: time,
    }).refine((health) => health.reachable <= health.probed && health.probed <= health.configured).optional(),
    connection: z.enum(['connected', 'unavailable', 'unsupported', 'unobserved', 'identity_changed']),
    engineVersion: z.string().optional(), instanceId: z.string().optional(), sampledAt: time.optional(),
    authority: z.object({ entities: decimal, sampledAt: time, topologyVersion: decimal }).optional(),
  })).max(524),
})
export type TopologyReport = z.infer<typeof topologyReportSchema>

export const storageReportSchema = z.object({
  worldId: z.string(), spaceId: z.string(), workerId: z.string(), instanceId: z.string(), sampledAt: time,
  configured: z.number().int().positive(), partial: z.boolean(), divergent: z.boolean(),
  endpoints: z.array(z.object({
    slot: z.number().int().positive(), connection: z.enum(['responding', 'unavailable']),
    clusterId: decimal.optional(), memberId: decimal.optional(), leaderId: decimal.optional(),
    raftTerm: decimal.optional(), version: z.string().optional(), learner: z.boolean().optional(),
    problems: z.number().int().nonnegative().optional(), probeTimeNs: decimal.optional(),
    dbSizeBytes: decimal.optional(), dbInUseBytes: decimal.optional(),
  }).refine((row) => {
    const { dbSizeBytes: size, dbInUseBytes: used } = row
    if (size === undefined && used === undefined) return true
    return row.connection === 'responding' && size !== undefined && used !== undefined && used !== '0'
      && (used.length < size.length || (used.length === size.length && used <= size))
  })).max(8),
  membership: z.object({
    clusterId: decimal, sourceSlot: z.number().int().positive(), sampledAt: time,
    members: z.array(z.object({ id: decimal, started: z.boolean(), learner: z.boolean() })).max(16),
  }).optional(),
})
export type StorageReport = z.infer<typeof storageReportSchema>

const traceAnalysis = z.object({
  method: z.string(), rootSpanId: z.string().optional(), rootDurationNs: decimal, coveredDurationNs: decimal,
  path: z.array(z.string()).max(1536), limitations: z.array(z.string()).max(16),
})

export const traceReportSchema = z.object({
  traceId: z.string(), worldId: z.string(), spaceId: z.string(), spans: z.array(traceSpanSchema).max(1536),
  sources: z.array(z.object({
    workerId: z.string().optional(), sourceId: z.string().optional(), role: z.enum(['worker', 'gateway', 'coordinator', 'runtime']).optional(),
    generation: z.string().optional(), retentionSeconds: z.number().int().optional(),
    oldestRetained: time.optional(), collectedAt: time, overwritten: decimal, dropped: decimal,
    truncated: z.boolean(), expired: z.boolean().optional(), sampling: z.string().optional(), status: z.enum(['collected', 'unavailable', 'unsupported']),
  }).refine((source) => !!(source.sourceId || source.workerId))).max(12),
  analysis: traceAnalysis.optional(),
})
export type TraceReport = z.infer<typeof traceReportSchema>

const entityMotion = z.object({ id: decimal, position: vec, version: decimal.optional(), viewVersion: decimal })
const viewportDelta = (maxEntities: number, compactMotion: boolean) => z.object({
  tick: decimal.optional(), simTimeNs: decimal.optional(), sampledAt: time, totalEntities: z.number().int().nonnegative().optional(),
  upsert: z.array(entity).max(maxEntities), remove: z.array(decimal).max(maxEntities), partial: z.boolean(),
  moves: compactMotion ? z.array(entityMotion).max(maxEntities).optional() : z.never().optional(),
  events: z.array(runtimeEventSchema).max(2048).optional(),
  derivedDropped: z.number().int().nonnegative().max(4 * maxEntities).optional(),
})
const failure = z.object({
  code: z.string(), message: z.string(),
  correlationId: z.string().max(256).optional().catch(undefined), traceId: z.string().max(256).optional().catch(undefined),
})
const viewportFrame = (maxEntities: number, compactMotion = false) => z.discriminatedUnion('type', [
  z.object({ type: z.literal('snapshot'), streamId: z.string(), sequence: decimal, snapshot: viewportSnapshot(maxEntities) }),
  z.object({ type: z.literal('delta'), streamId: z.string(), sequence: decimal, base: decimal, delta: viewportDelta(maxEntities, compactMotion) }),
  z.object({ type: z.literal('error'), streamId: z.string(), sequence: decimal, failure }),
])
export const frameSchema = viewportFrame(maxViewportEntities)
export const wideFrameSchema = viewportFrame(maxWideViewportEntities, true)
export type Frame = z.infer<typeof frameSchema>

const metricSchema = z.object({
  name: z.string(), scope: z.string(), unit: z.string(), type: z.string(), value: z.string(),
  source: z.string(), sampledAt: time, instanceId: z.string().optional(),
  buckets: z.array(z.object({ from: z.string(), to: z.string(), count: decimal })).max(20).optional(),
})
export const metricsSchema = z.array(metricSchema).max(400)
export type Metric = z.infer<typeof metricSchema>
export const diagnosticsReportSchema = z.object({
  metrics: metricsSchema, missingWorkers: z.array(z.string()).max(16), history: z.array(metricSchema).max(1440).optional(),
})

export const playerViewSchema = z.object({
  actor: decimal, radius: z.number(), bounds: bounds.optional(), entered: z.array(decimal), left: z.array(decimal), sequence: decimal, sampledAt: time, visible: z.array(z.object({ id: decimal, kind: z.string(), position: vec, version: decimal })),
  resync: z.boolean().optional(), aoi: playerAOISchema.optional(), geometry: playerObservationGeometry.optional(), captureDurationNs: decimal.optional(),
})
export type PlayerView = z.infer<typeof playerViewSchema>

export const troopSchema = z.object({
  position: vec, storedPosition: vec, status: z.string(), arrivalAt: time,
  waypoints: z.array(z.object({ position: vec, at: time })).nullable(),
})
export type Troop = z.infer<typeof troopSchema>

const receiptOperation = z.enum(['schedule', 'plan'])
const receiptEvent = eventEnvelopeSchema.extend({
  eventId: z.string().regex(/^receipt:[0-9a-f]{64}$/), eventOrigin: z.literal('persistent.business'),
  eventClass: z.literal('business'), instanceId: z.string(), entityId: decimal,
})
export const receiptSchema = z.object({
  id: z.string(), operation: receiptOperation.optional(), found: z.boolean(), outcome: z.string().optional(),
  owner: z.string().optional(), epoch: decimal.optional(), revision: decimal.optional(), version: decimal.optional(),
  viewVersion: decimal.optional(),
  event: z.discriminatedUnion('type', [
    receiptEvent.extend({ type: z.literal('business.command.receipt'), commandId: z.string() }),
    receiptEvent.extend({ type: z.literal('business.operation.receipt'), operation: receiptOperation, operationId: z.string() }),
  ]).optional(),
})
export type Receipt = z.infer<typeof receiptSchema>

export const scenarioEventsSchema = z.object({
  events: z.array(runtimeEventSchema).max(128), dropped: decimal,
})

export const resultSchema = z.object({
  commandId: z.string(), instanceId: z.string(), action: z.string(), accepted: z.boolean(),
  at: time, message: z.string().optional(), inputLease: z.string().optional(),
})
export type CommandResult = z.infer<typeof resultSchema>

export class APIError extends Error {
  constructor(readonly code: string, message: string,
    readonly context: { correlationId?: string; traceId?: string } = {}) {
    super(message)
  }
}

export function isPermissionDenied(error: unknown) {
  return error instanceof APIError && (error.code === 'permission_denied' || error.code === 'unauthenticated')
}

export async function request<T>(path: string, schema: z.ZodType<T>, options?: RequestInit): Promise<T> {
  const response = await fetch('/studio/v1' + path, { ...options, cache: 'no-store' })
  if (!response.ok) {
    const details = failure.safeParse(await response.json().catch(() => undefined))
    const context = {
      correlationId: (details.success ? details.data.correlationId : undefined) ?? response.headers.get('X-Correlation-ID')?.slice(0, 256),
      traceId: (details.success ? details.data.traceId : undefined) ?? response.headers.get('X-Trace-ID')?.slice(0, 256),
    }
    if (details.success) throw new APIError(details.data.code, details.data.message, context)
    const code = response.status === 401 ? 'unauthenticated' :
      response.status === 403 ? 'permission_denied' : response.status === 501 ? 'unsupported' : 'unavailable'
    throw new APIError(code, response.statusText || 'Management request failed.', context)
  }
  const result = schema.safeParse(await response.json().catch(() => undefined))
  if (!result.success) throw new APIError('invalid_response', 'The Studio server returned an incompatible response.')
  return result.data
}

export function scope(connection: Connected, space: Space) {
  const params = new URLSearchParams({ instance: connection.instanceId, world: connection.worldId, space: space.id })
  if (connection.connectionId) params.set('connection', connection.connectionId)
  return params
}

const scenarioAssertion = z.object({ name: z.string(), passed: z.boolean(), details: z.string().optional() })
export const scenarioStatus = z.enum(['passed', 'failed', 'blocked'])

export const scenarioStep = scenarioAssertion.extend({
  id: z.string(), kind: z.enum(['setup', 'command', 'await', 'assertion', 'cleanup']),
  startedAt: time, finishedAt: time, status: scenarioStatus,
})

export const reportSchema = z.object({
  version: z.literal('v1'), scenario: z.string(), instanceId: z.string().optional(), startedAt: time,
  finishedAt: time, passed: z.boolean(), status: scenarioStatus.optional(),
  assertions: z.array(scenarioAssertion),
  steps: z.array(scenarioStep).max(129).optional(),
  evidence: z.object({
    worldId: z.string(), spaceId: z.string(), entityId: decimal.optional(),
    events: z.array(runtimeEventSchema).max(128).optional(), metrics: metricsSchema.optional(),
    traces: z.array(traceReportSchema).max(4).optional(),
    measurements: z.array(z.object({ name: z.string(), value: z.string(), unit: z.string(), source: z.string() })).max(32).optional(),
  }).optional(),
})
export type TestReport = z.infer<typeof reportSchema>

const experimentNode = z.object({
  id: z.string(), ready: z.boolean().optional(), instanceId: z.string().optional(), sampledAt: time.optional(),
})

const processEventSchema = z.object({
  ordinal: z.number().int().positive(), role: z.string(), state: z.enum(['started', 'exited']),
  at: time, exitCode: z.number().int().optional(),
})
const experimentStop = z.enum(['deadline_exceeded', 'cancelled'])
export const experimentProcessSchema = z.object({
  experiment: z.string().optional(),
  state: z.union([scenarioStatus, experimentStop, z.enum(['idle', 'running'])]),
  processes: z.array(processEventSchema).max(32), dropped: z.number().int().nonnegative().optional(),
})
export type ExperimentProcessEvent = z.infer<typeof processEventSchema>

export const sandboxAuditID = z.string().regex(/^[a-f0-9]{32}$/)
export const sandboxAuditSchema = z.object({
  schemaVersion: z.literal('sandbox-audit/v1'),
  runs: z.array(z.object({
    id: sandboxAuditID, experiment: z.string(),
    requestedBy: z.literal('sandbox-loopback'), entryPoint: z.enum(['chaos-lab', 'test-lab', 'load-lab', 'live-world-sandbox']),
    state: z.union([scenarioStatus, experimentStop, z.enum(['running', 'interrupted'])]),
    requestedAt: time, finishedAt: time.optional(), instanceId: z.string().optional(),
    processes: z.array(processEventSchema).max(32).optional(), dropped: z.number().int().nonnegative().optional(),
  })).max(16),
})
export type SandboxAudit = z.infer<typeof sandboxAuditSchema>

const experimentTopology = z.object({
  phase: z.enum(['baseline', 'fault', 'recovery']), sampledAt: time,
  nodes: z.array(z.object({
    id: z.string(), role: z.enum(['worker', 'standby', 'coordinator', 'storage', 'gateway', '']),
    connection: z.enum(['connected', 'responding', 'stopped', 'unknown']),
    ready: z.boolean().optional(), instanceId: z.string().optional(), sampledAt: time.optional(),
  })).max(6),
  configuredLinks: z.array(z.object({
    from: z.string(), to: z.string(), kind: z.enum(['worker.directory', 'worker.persistence', 'worker.managed_relay', 'gateway.ingress']),
  })).max(9),
  assignmentSource: z.enum(['durable', 'unavailable', 'divergent']), topologyVersion: decimal.optional(),
  cells: z.array(z.object({ id: z.string(), worker: z.string(), bounds })).max(2).optional(),
})

export const recoveryReportSchema = reportSchema.extend({
  topology: z.array(experimentTopology).max(3).optional(),
  outageScope: z.enum(['worker-state', 'standby-authority', 'durable-write', 'handoff-commit', 'worker-command-link', 'gateway-session']).optional(),
  recoveryNs: decimal.optional(),
  gatewaySession: z.object({
    beforeSequence: decimal, recoveredSequence: decimal.optional(), reconnectedSequence: decimal.optional(),
    faultHttpStatus: z.number().int().optional(), receiptsRetained: z.number().int().nonnegative().optional(),
    transportReopened: z.boolean().optional(), observerResetSequence: decimal.optional(),
  }).optional(),
  managementRecovery: z.object({
    entityId: decimal, previousInstance: z.string(), currentInstance: z.string().optional(),
    previousGeneration: z.string(), currentGeneration: z.string().optional(),
    watchInterrupted: z.boolean().optional(), snapshotUnavailable: z.boolean().optional(),
    gap: z.array(z.string()).max(4).optional(), snapshotAt: time.optional(),
  }).optional(),
  auditId: sandboxAuditID, auditRecorded: z.boolean(),
  processEvents: z.array(processEventSchema).max(32).optional(),
  processEventsDropped: z.number().int().nonnegative().optional(), stopReason: experimentStop.optional(),
  worker: z.string(), beforeEpoch: decimal.optional(), afterEpoch: decimal.optional(),
  stoppedAt: time.optional(), detectedAt: time.optional(), recoveredAt: time.optional(),
  migrationReadyAt: time.optional(), migrationId: z.string().optional(),
  link: z.object({ delayedCalls: decimal, interruptedCalls: decimal, configuredDelayNs: decimal,
    observedCommandNs: decimal, unavailableHttpStatus: z.number().int() }).optional(),
  failureTrace: traceReportSchema.optional(),
  detectionNs: decimal.optional(), outageNs: decimal.optional(),
  survivingWorker: experimentNode.optional(), recoveredWorker: experimentNode.optional(),
  standbyBeforeFailure: experimentNode.optional(), topologyVersion: decimal.optional(),
  storageBefore: storageReportSchema.optional(), storageDuring: storageReportSchema.optional(),
  storageAfter: storageReportSchema.optional(), observedGaps: z.array(z.string()).max(4).optional(),
})
export type RecoveryReport = z.infer<typeof recoveryReportSchema>
