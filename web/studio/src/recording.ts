import { create } from 'zustand'
import type { Connected, Space } from './protocol'
import { maxViewportEntities, scope } from './protocol'
import { byteLimit, containerLimit, frameLimit, readRecording, telemetryLimit, writeRecording } from './recordingArchive'
import type { Integrity, ObservationFrame, RecordedEntry, Recording } from './recordingArchive'
import { useWorld } from './store'
import { collectRecordingTelemetry } from './recordingTelemetry'
import type { RecordingTelemetry } from './recordingTelemetry'

type RecordingState = { archive: Recording | null; running: boolean; reason: string; integrity: Integrity; displayScope?: string }
export const useRecording = create<RecordingState>(() => ({
  archive: null, running: false, reason: '', integrity: 'session',
}))

type ActiveRecording = {
  archive: Recording
  started: number
  bytes: number
  unsubscribe?: () => void
  stopTelemetry?: () => void
}
let active: ActiveRecording | undefined
const utf8 = new TextEncoder()

export function finishRecording(reason = '') {
  active?.unsubscribe?.()
  active?.stopTelemetry?.()
  active = undefined
  useRecording.setState({ running: false, reason })
}

export function replayScope(connection: Connected, space: Space) {
  return connection.studioMode === 'production' ? scope(connection, space).toString() : undefined
}

export function clearRecordingOutside(displayScope: string | undefined) {
  const current = useRecording.getState()
  if (!current.displayScope || current.displayScope === displayScope) return
  finishRecording()
  useRecording.setState({ archive: null, integrity: 'session', displayScope: undefined })
}

export function startRecording(connection: Connected, space: Space) {
  finishRecording()
  const archive: Recording = {
    version: 'v2', type: 'observation-recording', instanceId: connection.instanceId, worldId: connection.worldId,
    space, connectionId: connection.connectionId, startedAt: new Date().toISOString(), runtimeVersion: connection.engineVersion,
    profile: connection.profile, profileVersion: connection.profileVersion, apiVersion: connection.apiVersion, entries: [], telemetry: [],
  }
  active = { archive, bytes: utf8.encode(JSON.stringify(archive)).byteLength, started: performance.now() }
  useRecording.setState({ archive, running: true, reason: '', integrity: 'session', displayScope: replayScope(connection, space) })
  active.unsubscribe = useWorld.subscribe((state) => {
    if (state.instanceId !== archive.instanceId || state.spaceId && state.spaceId !== space.id) {
      finishRecording('Recording ended when the World or Space changed.')
    }
  })

  const state = useWorld.getState()
  if (state.status === 'live' && state.instanceId === archive.instanceId && state.spaceId === space.id &&
      state.topologyVersion === space.topologyVersion && state.streamId && state.sampledAt && state.entities.size <= maxViewportEntities) {
    append({
      elapsedMs: 0, receivedAt: new Date().toISOString(), partial: state.partial,
      frame: {
        type: 'snapshot', streamId: state.streamId, sequence: state.sequence,
        snapshot: {
          worldId: archive.worldId, spaceId: space.id, instanceId: archive.instanceId, topologyVersion: state.topologyVersion,
          sampledAt: state.sampledAt, tick: state.tick || undefined, simTimeNs: state.simTimeNs || undefined,
          totalEntities: state.total ?? undefined, countScope: state.countScope || undefined, entities: [...state.entities.values()],
        },
      },
    })
  }
  const selected = active
  if (selected) {
    selected.stopTelemetry = collectRecordingTelemetry(connection, space, selected.started, (point) => {
      if (active === selected) appendTelemetry(point)
    })
  }
}

export function recordObservation(frame: ObservationFrame, instanceId: string, worldId: string, spaceId: string, connectionId?: string) {
  if (!active) return
  const { archive, started } = active
  if (archive.connectionId !== connectionId) {
    finishRecording('Recording ended when the connection changed.')
    return
  }
  if (archive.instanceId !== instanceId || archive.worldId !== worldId || archive.space.id !== spaceId) return
  const prior = archive.entries.at(-1)?.frame
  if (prior?.streamId === frame.streamId && BigInt(frame.sequence) <= BigInt(prior.sequence)) return
  if (frame.type === 'snapshot' && frame.snapshot.topologyVersion !== archive.space.topologyVersion) {
    finishRecording('Recording ended when the topology changed.')
    return
  }
  if (frame.type === 'delta' && (!prior || prior.streamId !== frame.streamId || frame.base !== prior.sequence)) {
    if (prior) finishRecording('Recording ended at a missing viewport frame.')
    return
  }
  append({
    elapsedMs: Math.round(performance.now() - started), receivedAt: new Date().toISOString(), frame,
  })
}

function appendTelemetry(point: RecordingTelemetry) {
  if (!active) return
  const current = active.archive.telemetry ?? []
  const bytes = utf8.encode(JSON.stringify(point)).byteLength + (current.length ? 1 : 0)
  if (current.length === telemetryLimit || active.bytes + bytes > byteLimit || point.elapsedMs > 86_400_000) {
    finishRecording('Recording reached its storage limit.')
    return
  }
  active.bytes += bytes
  active.archive = { ...active.archive, telemetry: [...current, point] }
  useRecording.setState({ archive: active.archive })
}

function append(entry: RecordedEntry) {
  if (!active) return
  const { archive } = active
  const bytes = utf8.encode(JSON.stringify(entry)).byteLength + (archive.entries.length ? 1 : 0)
  if (archive.entries.length === frameLimit || active.bytes + bytes > byteLimit || entry.elapsedMs > 86_400_000) {
    finishRecording('Recording reached its storage limit.')
    return
  }
  active.bytes += bytes
  active.archive = { ...archive, entries: [...archive.entries, entry] }
  useRecording.setState({ archive: active.archive })
}

export async function importRecording(file: File, displayScope: string | undefined, signal: AbortSignal) {
  if (file.size > containerLimit) throw new Error('Recording file exceeds the size limit.')
  const recording = await readRecording(await file.text())
  if (!signal.aborted) showRecording(recording, displayScope)
}

export function showRecording({ archive, integrity }: { archive: Recording; integrity: Integrity }, displayScope?: string) {
  finishRecording()
  useRecording.setState({ archive, integrity, displayScope })
}

export async function exportRecording(archive: Recording) {
  const data = await writeRecording(archive)
  const link = document.createElement('a')
  link.href = URL.createObjectURL(new Blob([data], { type: 'application/json' }))
  link.download = 'worldfabric-observation.json'
  link.click()
  setTimeout(() => URL.revokeObjectURL(link.href), 1000)
}
