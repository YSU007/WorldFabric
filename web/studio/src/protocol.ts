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

export const scenarioSchema = z.object({
  definition, instanceId: z.string(), actor: decimal, target: decimal.optional(), commands: z.array(z.string()),
})
export type Scenario = z.infer<typeof scenarioSchema>

export const spaceSchema = z.object({
  id: z.string(), bounds, topologyVersion: decimal, chunkSize: z.number().positive(), cadence: z.string(),
  cells: z.array(z.object({ id: z.string(), bounds, worker: z.string().optional() })),
  layers: z.array(z.string()),
})
export type Space = z.infer<typeof spaceSchema>

const connectedSchema = z.object({
  apiVersion: z.literal('v1'), instanceId: z.string(), worldId: z.string(), mode: z.string(), profile: z.string(),
  engineVersion: z.string().optional(), workerId: z.string().optional(), spaces: z.array(spaceSchema).nonempty(), queries: z.array(z.string()),
  eventTypes: z.array(z.string()), control: z.array(z.string()), diagnostics: z.array(z.string()),
  permissions: z.array(z.string()), limits: z.array(z.string()), studioMode: z.string(),
  scenario: scenarioSchema.optional(),
})
export const connectionSchema = z.union([
  connectedSchema,
  z.object({ studioMode: z.string(), apiVersion: z.undefined().optional() }),
])
export type Connection = z.infer<typeof connectionSchema>
export type Connected = z.infer<typeof connectedSchema>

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

export const snapshotSchema = z.object({
  instanceId: z.string(), worldId: z.string(), spaceId: z.string(), topologyVersion: decimal,
  tick: decimal.optional(), simTimeNs: decimal.optional(), totalEntities: z.number().int().nonnegative().optional(), countScope: z.string().optional(),
  sampledAt: time, entities: z.array(entity).max(512), next: decimal.optional(),
})
export type Snapshot = z.infer<typeof snapshotSchema>

export const runtimeEventSchema = z.object({
  schemaVersion: z.literal('v1'), eventId: z.string(), type: z.string(), worldId: z.string(), spaceId: z.string(),
  sourceId: z.string(), sequence: decimal, timestamp: time, entityId: decimal.optional(), cellId: z.string().optional(),
  workerId: z.string().optional(), epoch: decimal.optional(), payload: z.unknown(),
  traceId: z.string().optional(), correlationId: z.string().optional(),
})
export type RuntimeEvent = z.infer<typeof runtimeEventSchema>

const delta = z.object({
  tick: decimal.optional(), simTimeNs: decimal.optional(), sampledAt: time, totalEntities: z.number().int().nonnegative().optional(),
  upsert: z.array(entity).max(512), remove: z.array(decimal).max(512), partial: z.boolean(),
  events: z.array(runtimeEventSchema).max(2048).optional(),
})
const failure = z.object({ code: z.string(), message: z.string() })
export const frameSchema = z.discriminatedUnion('type', [
  z.object({ type: z.literal('snapshot'), streamId: z.string(), sequence: decimal, snapshot: snapshotSchema }),
  z.object({ type: z.literal('delta'), streamId: z.string(), sequence: decimal, base: decimal, delta }),
  z.object({ type: z.literal('error'), streamId: z.string(), sequence: decimal, failure }),
])
export type Frame = z.infer<typeof frameSchema>

export const metricsSchema = z.array(z.object({
  name: z.string(), scope: z.string(), unit: z.string(), type: z.string(), value: z.string(),
  source: z.string(), sampledAt: time,
}))
export type Metric = z.infer<typeof metricsSchema>[number]

export const playerViewSchema = z.object({
  actor: decimal, radius: z.number(), entered: z.array(decimal), left: z.array(decimal), sequence: decimal, sampledAt: time, visible: z.array(z.object({ id: decimal, kind: z.string(), position: vec, version: decimal })),
})
export type PlayerView = z.infer<typeof playerViewSchema>

export const troopSchema = z.object({
  position: vec, storedPosition: vec, status: z.string(), arrivalAt: time,
  waypoints: z.array(z.object({ position: vec, at: time })).nullable(),
})
export type Troop = z.infer<typeof troopSchema>

export const receiptSchema = z.object({
  id: z.string(), found: z.boolean(), outcome: z.string().optional(), owner: z.string().optional(), epoch: decimal.optional(),
  revision: decimal.optional(), version: decimal.optional(), viewVersion: decimal.optional(),
})
export type Receipt = z.infer<typeof receiptSchema>

export const scenarioEventsSchema = z.object({
  events: z.array(runtimeEventSchema).max(128), dropped: decimal,
})

export const resultSchema = z.object({
  commandId: z.string(), instanceId: z.string(), action: z.string(), accepted: z.boolean(),
  at: time, message: z.string().optional(),
})
export type CommandResult = z.infer<typeof resultSchema>

export class APIError extends Error {
  constructor(readonly code: string, message: string) {
    super(message)
  }
}

export async function request<T>(path: string, schema: z.ZodType<T>, options?: RequestInit): Promise<T> {
  const response = await fetch('/studio/v1' + path, { ...options, cache: 'no-store' })
  if (!response.ok) {
    const details = failure.safeParse(await response.json().catch(() => undefined))
    if (details.success) throw new APIError(details.data.code, details.data.message)
    throw new APIError(response.status === 403 ? 'permission_denied' : 'unavailable', response.statusText)
  }
  const result = schema.safeParse(await response.json().catch(() => undefined))
  if (!result.success) throw new APIError('invalid_response', 'The Studio server returned an incompatible response.')
  return result.data
}

export function scope(connection: Connected, space: Space) {
  return new URLSearchParams({ instance: connection.instanceId, world: connection.worldId, space: space.id })
}

export const reportSchema = z.object({
  version: z.literal('v1'), scenario: z.string(), instanceId: z.string().optional(), startedAt: time,
  finishedAt: time, passed: z.boolean(),
  assertions: z.array(z.object({ name: z.string(), passed: z.boolean(), details: z.string().optional() })),
})
export type TestReport = z.infer<typeof reportSchema>
