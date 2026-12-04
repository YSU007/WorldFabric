import { z } from 'zod'
import { frameSchema, runtimeEventSchema, snapshotSchema, spaceSchema } from './protocol'
import type { Frame, RuntimeEvent, Snapshot } from './protocol'
import { recordingTelemetrySchema } from './recordingTelemetry'

export const byteLimit = 4 * 1024 * 1024
export const frameLimit = 240
export const telemetryLimit = 480
export const containerLimit = 2 * byteLimit + 2048
const utf8 = new TextEncoder()

const dateTime = z.string().refine((value) => Number.isFinite(Date.parse(value)))
const rawFrame = frameSchema.refine((frame) => frame.type !== 'error')
export type ObservationFrame = Exclude<Frame, { type: 'error' }>

const recordedEntry = z.object({
  elapsedMs: z.number().int().nonnegative().max(86_400_000),
  partial: z.boolean().optional(),
  receivedAt: dateTime,
  frame: rawFrame,
  events: z.array(runtimeEventSchema).max(256).optional(),
})
const recording = z.object({
  version: z.literal('v2'),
  type: z.literal('observation-recording'),
  instanceId: z.string(), worldId: z.string(), space: spaceSchema, startedAt: dateTime,
  runtimeVersion: z.string().optional(), connectionId: z.string().optional(), profile: z.string().optional(), profileVersion: z.string().min(1).max(64).optional(), apiVersion: z.literal('v1').optional(),
  legacy: z.literal(true).optional(),
  entries: z.array(recordedEntry).min(1).max(frameLimit),
  telemetry: z.array(recordingTelemetrySchema).max(telemetryLimit).optional(),
})
const legacyRecording = z.object({
  version: z.literal('v1'), type: z.literal('observation-recording'), space: spaceSchema,
  frames: z.array(z.object({ snapshot: snapshotSchema, events: z.array(runtimeEventSchema).max(256) })).min(1).max(120),
})
const packageSchema = z.object({
  type: z.literal('observation-recording'), version: z.literal('v2'), digest: z.string().regex(/^[0-9a-f]{64}$/),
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
  if (!archive.success) throw new Error('Unsupported recording contents.')
  validateRecording(archive.data)
  return { archive: archive.data, integrity: archive.data.legacy ? 'legacy' : 'verified' }
}

export async function writeRecording(archive: Recording): Promise<string> {
  validateRecording(archive)
  const data = JSON.stringify(archive)
  const encoded = utf8.encode(data)
  if (encoded.byteLength > byteLimit) throw new Error('Recording payload exceeds 4 MiB.')
  return JSON.stringify({
    type: 'observation-recording', version: 'v2', algorithm: 'SHA-256', digest: await sha256(encoded), data,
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
  let previous: RecordedEntry | undefined
  const streams = new Set<string>()
  for (const entry of archive.entries) {
    const frame = entry.frame
    if (!frame.streamId || !Number.isFinite(Date.parse(entry.receivedAt)) ||
      !Number.isSafeInteger(entry.elapsedMs) || entry.elapsedMs < 0 || entry.elapsedMs > 86_400_000 ||
      (previous && entry.elapsedMs < previous.elapsedMs)) {
      throw new Error('Invalid observation frame or playback time.')
    }
    const priorFrame = previous?.frame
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
  }
}

export function sampleAt(archive: Recording, index: number): ReplaySample | undefined {
  const target = archive.entries[index]
  if (!target) return undefined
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
