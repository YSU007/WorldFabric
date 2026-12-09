import { z } from 'zod'
import { playerViewSchema, frameSchema, runtimeEventSchema, snapshotSchema, spaceSchema, spatialTileFrameSchema, vec } from './protocol'
import type { Frame, RuntimeEvent, Snapshot, SpatialTilePage } from './protocol'
import { applyTileFrame, sameBounds } from './spatialTileStream'
import { recordingTelemetrySchema } from './recordingTelemetry'

export const byteLimit = 4 * 1024 * 1024
export const frameLimit = 240
export const telemetryLimit = 480
export const containerLimit = 2 * byteLimit + 2048
const utf8 = new TextEncoder()

const dateTime = z.string().refine((value) => Number.isFinite(Date.parse(value)))
const rawFrame = frameSchema.refine((frame) => frame.type !== 'error')
export type ObservationFrame = Exclude<Frame, { type: 'error' }>

const recordedTile = z.object({
  type: z.literal('spatial-tiles'), tileFrame: spatialTileFrameSchema,
  window: z.object({
    level: z.number().int().min(0).max(10),
    x: z.number().int().min(0).max(1023), y: z.number().int().min(0).max(1023),
    width: z.number().int().min(1).max(256), height: z.number().int().min(1).max(256),
    kind: z.string().min(1).max(64).optional(),
    population: z.enum(["scheduled-movers", "scheduled-position-movers", "committed-movers", "committed-position-movers"]).optional(),
    authority: z.string().min(1).max(256).optional(),
  }).refine(({ level, x, y, width, height }) => width * height <= 256 && x + width <= 2 ** level && y + height <= 2 ** level),
})
const cameraPoint = vec.strict()
export const recordedCamera = z.strictObject({ Min: cameraPoint, Max: cameraPoint }).refine(({ Min, Max }) => {
  const width = Max.X - Min.X, height = Max.Y - Min.Y
  return width > 0 && height > 0 && [width, height, 1024 / width, 1024 / height].every(Number.isFinite)
})

const observerIdentifier = z.string().refine((value) => /^[1-9][0-9]{0,19}$/.test(value) && BigInt(value) <= (1n << 64n) - 1n)
const observerSample = z.object({
  kind: z.enum(['player', 'debug']), id: observerIdentifier,
  revision: observerIdentifier, sampledAt: dateTime, center: vec,
  enabled: z.boolean(), hysteresis: z.number().nonnegative(),
  source: z.object({ id: z.string().min(1).max(128), instanceId: z.string().min(1).max(128) }).optional(),
  members: z.array(observerIdentifier).max(1024).nullish().transform((ids) => ids ?? undefined),
})
export const recordedObserver = z.discriminatedUnion('shape', [
  observerSample.extend({ shape: z.literal('circle'), radius: z.number().positive() }),
  observerSample.extend({ shape: z.literal('rectangle'), width: z.number().positive(), height: z.number().positive() }),
]).refine((sample) => {
  const x = sample.shape === 'circle' ? sample.radius : sample.width / 2
  const y = sample.shape === 'circle' ? sample.radius : sample.height / 2
  const margin = sample.hysteresis
  const { X, Y } = sample.center
  if (sample.members && (sample.kind === 'debug' && sample.members.length > 512 ||
      !sample.enabled && sample.members.length > 0 ||
      sample.members.some((id, index, ids) => index > 0 && BigInt(id) <= BigInt(ids[index - 1])))) return false
  return (sample.kind === 'debug' || sample.shape === 'circle') &&
    [X + x + margin, X - x - margin, Y + y + margin, Y - y - margin].every(Number.isFinite)
})
export type RecordedObserver = z.infer<typeof recordedObserver>

const recordedPlayerView = playerViewSchema.extend({
  actor: observerIdentifier,
  radius: z.number().positive().max(256),
  sequence: observerIdentifier,
  entered: z.array(observerIdentifier).max(256),
  left: z.array(observerIdentifier).max(256),
  visible: z.array(z.object({ id: observerIdentifier, version: observerIdentifier, kind: z.string().max(64), position: vec })).max(256),
}).refine(({ visible, entered, left, geometry }) => (!geometry || geometry.exitRadius <= 320) && new Set(visible.map(({ id }) => id)).size === visible.length &&
  new Set(entered).size === entered.length && new Set(left).size === left.length)
const recordedPlayer = z.object({
  type: z.literal('player-observation'), sample: recordedPlayerView, gap: z.boolean(),
})

const recordedEntry = z.object({
  elapsedMs: z.number().int().nonnegative().max(86_400_000),
  partial: z.boolean().optional(),
  receivedAt: dateTime,
  frame: z.union([rawFrame, recordedTile, recordedPlayer]),
  camera: recordedCamera.optional(),
  observer: recordedObserver.optional(),
  events: z.array(runtimeEventSchema).max(256).optional(),
})
const recording = z.object({
  version: z.enum(['v2', 'v3', 'v4']),
  type: z.literal('observation-recording'),
  instanceId: z.string(), worldId: z.string(), space: spaceSchema, startedAt: dateTime,
  runtimeVersion: z.string().optional(), connectionId: z.string().optional(), profile: z.string().optional(), profileVersion: z.string().min(1).max(64).optional(), apiVersion: z.literal('v1').optional(),
  legacy: z.literal(true).optional(),
  liveSessionId: z.string().regex(/^[a-f0-9]{32}$/).optional(),
  liveWorldConfig: z.object({
    mapId: z.string().min(1).max(64), mapName: z.string().min(1).max(128), scenario: z.string().min(1).max(64),
    seed: z.number().int(), workers: z.union([z.literal(2), z.literal(4), z.literal(8)]),
    serverPlayers: z.number().int().min(1).max(10_000), gatewayPlayers: z.number().int().min(0).max(16),
  }).optional(),
  entries: z.array(recordedEntry).min(1).max(frameLimit),
  telemetry: z.array(recordingTelemetrySchema).max(telemetryLimit).optional(),
})
const legacyRecording = z.object({
  version: z.literal('v1'), type: z.literal('observation-recording'), space: spaceSchema,
  frames: z.array(z.object({ snapshot: snapshotSchema, events: z.array(runtimeEventSchema).max(256) })).min(1).max(120),
})
const packageSchema = z.object({
  type: z.literal('observation-recording'), version: z.enum(['v2', 'v3', 'v4']), digest: z.string().regex(/^[0-9a-f]{64}$/),
  algorithm: z.literal('SHA-256'), data: z.string(),
})

export type Recording = z.infer<typeof recording>
export type RecordedEntry = z.infer<typeof recordedEntry>
export type Integrity = 'session' | 'verified' | 'legacy'
export type ReplaySample = { snapshot: Snapshot; events: RuntimeEvent[]; partial: boolean }

function decode(text: string): unknown {
  try {
    return JSON.parse(text)
  } catch {
    throw new Error('Invalid recording JSON.')
  }
}

export async function readRecording(text: string): Promise<{ archive: Recording; integrity: Integrity }> {
  if (utf8.encode(text).byteLength > containerLimit) throw new Error('Recording file exceeds the size limit.')
  const value = decode(text)
  const legacy = legacyRecording.safeParse(value)
  if (legacy.success && utf8.encode(text).byteLength <= byteLimit) {
    const first = legacy.data.frames[0].snapshot
    let elapsed = 0
    const archive: Recording = {
      version: 'v2', type: 'observation-recording', worldId: first.worldId, instanceId: first.instanceId,
      space: legacy.data.space, startedAt: first.sampledAt, legacy: true,
      entries: legacy.data.frames.map(({ snapshot, events }, index) => {
        elapsed = Math.max(elapsed, Date.parse(snapshot.sampledAt) - Date.parse(first.sampledAt))
        return {
          elapsedMs: elapsed, receivedAt: snapshot.sampledAt, events,
          frame: { type: 'snapshot', streamId: 'legacy-recording', sequence: String(index + 1), snapshot },
        }
      }),
    }
    validateRecording(archive)
    return { archive, integrity: 'legacy' }
  }
  const wrapper = packageSchema.safeParse(value)
  if (!wrapper.success) throw new Error('Unsupported observation recording.')
  const encoded = utf8.encode(wrapper.data.data)
  if (encoded.byteLength > byteLimit) throw new Error('Recording payload exceeds 4 MiB.')
  if (await sha256(encoded) !== wrapper.data.digest) throw new Error('Recording failed its SHA-256 integrity check.')
  const archive = recording.safeParse(decode(wrapper.data.data))
  if (!archive.success || archive.data.version !== wrapper.data.version) throw new Error('Unsupported recording contents.')
  validateRecording(archive.data)
  return { archive: archive.data, integrity: archive.data.legacy ? 'legacy' : 'verified' }
}

export async function writeRecording(archive: Recording): Promise<string> {
  validateRecording(archive)
  const data = JSON.stringify(archive)
  const encoded = utf8.encode(data)
  if (encoded.byteLength > byteLimit) throw new Error('Recording payload exceeds 4 MiB.')
  return JSON.stringify({
    type: 'observation-recording', version: archive.version, algorithm: 'SHA-256', digest: await sha256(encoded), data,
  })
}

async function sha256(input: Uint8Array<ArrayBuffer>) {
  const digest = new Uint8Array(await crypto.subtle.digest('SHA-256', input))
  return Array.from(digest, (byte) => byte.toString(16).padStart(2, '0')).join('')
}

function validateRecording(archive: Recording) {
  if (!archive.worldId || !archive.instanceId || !archive.space.id || !Number.isFinite(Date.parse(archive.startedAt)) ||
      archive.space.bounds.Min.X >= archive.space.bounds.Max.X || archive.space.bounds.Min.Y >= archive.space.bounds.Max.Y) {
    throw new Error('Recording metadata has an invalid World, Space or time.')
  }
  if (archive.liveWorldConfig && (archive.version !== 'v4' ||
      archive.liveWorldConfig.serverPlayers + archive.liveWorldConfig.gatewayPlayers > 10_000)) {
    throw new Error('Invalid recorded Live World configuration.')
  }
  if (archive.version === 'v4' && (!archive.liveSessionId?.match(/^[a-f0-9]{32}$/) || archive.legacy || archive.telemetry?.length)) {
    throw new Error('Invalid Live World Player recording scope.')
  }
  let previous: RecordedEntry | undefined
  let tileBaseline: ReturnType<typeof applyTileFrame> | undefined
  let tileWindow: string | undefined
  const streams = new Set<string>()
  let observerScope: string | undefined
  let remoteObserver: { kind: RecordedObserver['kind']; sourceId: string; instanceId: string; observerId: string } | undefined
  for (const entry of archive.entries) {
    const frame = entry.frame
    if (!Number.isFinite(Date.parse(entry.receivedAt)) ||
      !Number.isSafeInteger(entry.elapsedMs) || entry.elapsedMs < 0 || entry.elapsedMs > 86_400_000 ||
      (previous && entry.elapsedMs < previous.elapsedMs)) {
      throw new Error('Invalid observation frame or playback time.')
    }
    if (entry.camera && !recordedCamera.safeParse(entry.camera).success) throw new Error('Invalid recorded camera bounds.')
    if (entry.observer) {
      if (!recordedObserver.safeParse(entry.observer).success) throw new Error('Invalid recorded Observer sample.')
      const { kind, id, source: runtime } = entry.observer
      const allowedSources = kind === 'player' ? archive.space.playerObserverSources : archive.space.debugObserverSources
      if (runtime && !allowedSources?.some((source) => source.id === runtime.id && source.instanceId === runtime.instanceId)) {
        throw new Error('Recording contains an Observer source outside its Space.')
      }
      if (runtime) remoteObserver = { kind, sourceId: runtime.id, instanceId: runtime.instanceId, observerId: id }
      const source = JSON.stringify([kind, id, runtime?.id, runtime?.instanceId])
      if (observerScope && source !== observerScope) throw new Error('Recording changes its Observer scope.')
      observerScope = source
    }
    const prior = previous?.frame
    if (frame.type === 'player-observation') {
      if (archive.version !== 'v4' || entry.observer || entry.events?.length || !recordedPlayer.safeParse(frame).success ||
          (prior?.type === 'player-observation' && (frame.sample.actor !== prior.sample.actor ||
            BigInt(frame.sample.sequence) <= BigInt(prior.sample.sequence) ||
            !frame.gap && BigInt(frame.sample.sequence) !== BigInt(prior.sample.sequence) + 1n))) {
        throw new Error('Invalid recorded Live World Player observation or sequence.')
      }
      previous = entry
      continue
    }
    if (archive.version === 'v4') throw new Error('Player recordings contain only actual Player AOI samples.')
    if (frame.type === 'spatial-tiles') {
      const { tileFrame, window } = frame
      const page = tileFrame.page
      if (archive.version !== 'v3' || page.instanceId !== archive.instanceId || page.worldId !== archive.worldId ||
        page.spaceId !== archive.space.id || page.topologyVersion !== archive.space.topologyVersion || !sameBounds(page.worldBounds, archive.space.bounds) ||
        !recordedTile.safeParse(frame).success || BigInt(page.revision) < 1n) {
        throw new Error('Recording contains an invalid aggregate scope or window.')
      }
      const continuing = prior?.type === 'spatial-tiles' && prior.tileFrame.streamId === tileFrame.streamId
      const windowKey = JSON.stringify(window)
      if (continuing ? tileWindow !== windowKey : streams.has(tileFrame.streamId)) {
        throw new Error('Recording changes an aggregate window or reuses a closed stream.')
      }
      tileBaseline = applyTileFrame(window, continuing ? tileBaseline : undefined, tileFrame, true)
      validateRecordedTilePage(tileBaseline.page, window.width === 2 ** window.level && window.height === 2 ** window.level)
      tileWindow = windowKey
      streams.add(tileFrame.streamId)
      previous = entry
      continue
    }
    const priorFrame = prior?.type === 'snapshot' || prior?.type === 'delta' ? prior : undefined
    if (!frame.streamId) throw new Error('Invalid observation stream.')
    if (frame.type === 'snapshot') {
      const snapshot = frame.snapshot
      if (snapshot.worldId !== archive.worldId || snapshot.instanceId !== archive.instanceId ||
        snapshot.spaceId !== archive.space.id || snapshot.topologyVersion !== archive.space.topologyVersion ||
        new Set(snapshot.entities.map((entity) => entity.id)).size !== snapshot.entities.length) {
        throw new Error('Recording snapshot has an invalid scope or duplicate entities.')
      }
      if (priorFrame?.streamId !== frame.streamId && streams.has(frame.streamId)) {
        throw new Error('Recording reuses a closed viewport stream.')
      }
      streams.add(frame.streamId)
    } else {
      if (!priorFrame || priorFrame.streamId !== frame.streamId || frame.base !== priorFrame.sequence ||
        BigInt(frame.sequence) !== BigInt(frame.base) + 1n) {
        throw new Error('Recording contains a missing or disconnected delta.')
      }
      const ids = new Set([...frame.delta.upsert.map((entity) => entity.id), ...frame.delta.remove])
      if (ids.size !== frame.delta.upsert.length + frame.delta.remove.length) {
        throw new Error('Recording delta has conflicting entity updates.')
      }
    }
    if (priorFrame?.streamId === frame.streamId && BigInt(frame.sequence) !== BigInt(priorFrame.sequence) + 1n) {
      throw new Error('Recording contains a discontinuous sequence.')
    }
    if (!priorFrame && frame.type !== 'snapshot') throw new Error('Recording requires an initial snapshot.')
    previous = entry
  }
  if (!previous) throw new Error('Recording requires an initial snapshot.')
  let last = 0
  for (const point of archive.telemetry ?? []) {
    if (point.elapsedMs < last) throw new Error('Recording telemetry has an invalid playback time.')
    last = point.elapsedMs
    if (point.kind === 'events' && point.page.events.some((event) => event.worldId !== archive.worldId ||
      event.spaceId !== archive.space.id || event.sourceId !== point.page.sourceId ||
      event.sourceGeneration !== point.page.next.generation)) {
      throw new Error('Recording telemetry contains events outside its source scope.')
    }
    if (remoteObserver && point.kind === 'events') {
      const source = remoteObserver
      const [scope, idKey, label] = source.kind === 'debug'
        ? ['debug', 'observerId', 'Debug'] : ['player_projection', 'observerEntity', 'Player']
      for (const event of point.page.events) {
        const payload = event.payload && typeof event.payload === 'object' ? event.payload as Record<string, unknown> : undefined
        if (payload?.scope !== scope || (source.kind === 'debug' && event.sourceId !== source.sourceId)) continue
        if (event.sourceId !== source.sourceId || event.instanceId !== source.instanceId || payload[idKey] !== source.observerId) {
          throw new Error('Recording mixes ' + label + ' Observer source instances or IDs.')
        }
      }
    }
  }
}

function validateRecordedTilePage(page: SpatialTilePage, coversSpace: boolean) {
  const { worldBounds: world, consistency, coverage } = page
  const publication = consistency === 'worker-publication'
  const sources = page.sources ?? []
  const missing = page.missingWorkers ?? []
  const committed = consistency === 'committed-authority'
  const total = BigInt((publication ? page.projectedCount : page.logicalCount) ?? '0')
  const scoped = consistency === 'atomic-space' ? coverage === 'complete' && sources.length === 0 && missing.length === 0 :
    committed ? coverage === 'complete' && sources.length === 1 && missing.length === 0 &&
      sources[0].revision === page.revision && sources[0].publication === '0' :
    publication ? coverage === 'worker' && sources.length === 1 && missing.length === 0 :
    sources.length > 0 && (coverage === 'partial' && missing.length > 0 || coverage === 'complete' && missing.length === 0)
  const workers = [...sources.map((source) => source.workerId), ...missing]
  if (!scoped || committed !== (BigInt(page.storageClusterId ?? '0') > 0n) ||
    workers.some((worker) => !worker) || workers.length > 512 || new Set(workers).size !== workers.length ||
    sources.some((source) => !source.instanceId || source.revision === '0') ||
    (publication ? page.logicalCount !== '0' : BigInt(page.projectedCount ?? '0') !== 0n)) {
    throw new Error('Invalid recorded aggregate coverage.')
  }
  let count = 0n
  for (const tile of page.tiles) {
    const { Min: min, Max: max } = tile.bounds
    if (!(world.Min.X <= min.X && min.X < max.X && max.X <= world.Max.X &&
        world.Min.Y <= min.Y && min.Y < max.Y && max.Y <= world.Max.Y) ||
        (publication ? tile.logicalCount !== '0' : BigInt(tile.projectedCount ?? '0') !== 0n)) {
      throw new Error('Invalid recorded aggregate tile.')
    }
    count += BigInt((publication ? tile.projectedCount : tile.logicalCount) ?? '0')
  }
  if (total > 18446744073709551615n || count > total || coversSpace && count !== total) {
    throw new Error('Recorded aggregate tile count disagrees with coverage.')
  }
}

export function sampleAt(archive: Recording, index: number): ReplaySample | undefined {
  const target = archive.entries[index]
  if (!target || target.frame.type !== 'snapshot' && target.frame.type !== 'delta') return undefined
  let first = index
  for (; first >= 0 && archive.entries[first].frame.type !== 'snapshot'; first--) {}
  const checkpoint = archive.entries[first]?.frame
  if (checkpoint?.type !== 'snapshot') return undefined
  let snapshot = checkpoint.snapshot
  let partial = archive.entries[first].partial ?? Boolean(snapshot.next)
  const entities = new Map(snapshot.entities.map((entity) => [entity.id, entity]))
  for (let i = first + 1; i <= index; i++) {
    const frame = archive.entries[i].frame
    if (frame.type !== 'delta') continue
    const delta = frame.delta
    for (const id of delta.remove) entities.delete(id)
    for (const entity of delta.upsert) entities.set(entity.id, entity)
    partial = delta.partial
    snapshot = {
      ...snapshot, sampledAt: delta.sampledAt, tick: delta.tick, simTimeNs: delta.simTimeNs,
      totalEntities: delta.totalEntities, next: undefined,
    }
  }
  return {
    snapshot: { ...snapshot, entities: [...entities.values()] }, partial,
    events: target.events ?? (target.frame.type === 'delta' ? target.frame.delta.events ?? [] : []),
  }
}

export function tileSampleAt(archive: Recording, index: number): SpatialTilePage | undefined {
  const target = archive.entries[index]?.frame
  if (target?.type !== 'spatial-tiles') return
  let first = index
  while (first > 0) {
    const prior = archive.entries[first - 1].frame
    if (prior.type !== 'spatial-tiles' || prior.tileFrame.streamId !== target.tileFrame.streamId) break
    first--
  }
  let baseline: ReturnType<typeof applyTileFrame> | undefined
  for (let i = first; i <= index; i++) {
    const frame = archive.entries[i].frame
    if (frame.type === 'spatial-tiles') baseline = applyTileFrame(frame.window, baseline, frame.tileFrame, true)
  }
  return baseline?.page
}

type IndexedEvents = { index: number; event: RuntimeEvent; baseline?: boolean }

export function listRecordedEvents(archive: Recording): IndexedEvents[] {
  const rows: IndexedEvents[] = archive.entries.flatMap((entry, index) => {
    const events = entry.events ?? (entry.frame.type === 'delta' ? entry.frame.delta.events ?? [] : [])
    return events.map((event) => ({ index, event }))
  })
  for (const point of archive.telemetry ?? []) {
    if (point.kind !== 'events') continue
    const next = archive.entries.findIndex((entry) => entry.elapsedMs >= point.elapsedMs)
    const index = next < 0 ? archive.entries.length - 1 : next
    for (const event of point.page.events) rows.push({ index, event, baseline: point.baseline })
  }
  return rows.sort((a, b) => a.index - b.index)
}

export function telemetryAt(archive: Recording, index: number) {
  const cutoff = index < archive.entries.length - 1 ? archive.entries[index].elapsedMs : Infinity
  return (archive.telemetry ?? []).filter((point) => point.elapsedMs <= cutoff)
}
