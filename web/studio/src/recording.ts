import type { LiveWorldSession } from './LiveWorldLauncher'
import { create } from 'zustand'
import type { Connected, Space, SpatialTileFrame, SpatialTilePage } from './protocol'
import { maxViewportEntities, scope } from './protocol'
import { byteLimit, containerLimit, frameLimit, readRecording, recordedCamera, recordedObserver, telemetryLimit, writeRecording } from './recordingArchive'
import type { Integrity, ObservationFrame, RecordedEntry, Recording } from './recordingArchive'
import { useWorld } from './store'
import { sameBounds, type TileWindow } from './spatialTileStream'
import { collectRecordingTelemetry } from './recordingTelemetry'
import type { RecordingTelemetry } from './recordingTelemetry'
import type { ObserverHistory } from './nativeObservation'

type RecordingState = { archive: Recording | null; running: boolean; reason: string; integrity: Integrity; displayScope?: string }
export const useRecording = create<RecordingState>(() => ({
  archive: null, running: false, reason: '', integrity: 'session',
}))

type ActiveRecording = {
  archive: Recording
  started: number
  bytes: number
  includeCamera: boolean
  playerOnly?: boolean
  observer?: ObserverHistory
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

export function startRecording(connection: Connected, space: Space, aggregate = false, observer?: ObserverHistory, includeCamera = false) {
  finishRecording()
  const archive: Recording = {
    version: 'v2', type: 'observation-recording', instanceId: connection.instanceId, worldId: connection.worldId,
    space, connectionId: connection.connectionId, startedAt: new Date().toISOString(), runtimeVersion: connection.engineVersion,
    profile: connection.profile, profileVersion: connection.profileVersion, apiVersion: connection.apiVersion, entries: [], telemetry: [],
  }
  active = { archive, includeCamera, observer, bytes: utf8.encode(JSON.stringify(archive)).byteLength, started: performance.now() }
  useRecording.setState({ archive, running: true, reason: '', integrity: 'session', displayScope: replayScope(connection, space) })
  active.unsubscribe = useWorld.subscribe((state) => {
    if (state.instanceId !== archive.instanceId || state.spaceId && state.spaceId !== space.id) {
      finishRecording('Recording ended when the World or Space changed.')
    }
  })

  const state = useWorld.getState()
  if (!aggregate && state.status === 'live' && state.instanceId === archive.instanceId && state.spaceId === space.id &&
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
    }, observer)
  }
}

export function startLivePlayerRecording(connection: Connected, space: Space, session: LiveWorldSession) {
  const current = useWorld.getState()
  if (connection.liveSession !== session.id || !current.playerOnly || !current.playerView || current.instanceId !== connection.instanceId) return
  finishRecording()
  const id = current.playerView.actor
  const archive: Recording = {
    version: 'v4', type: 'observation-recording', liveSessionId: session.id, instanceId: connection.instanceId, worldId: connection.worldId,
    liveWorldConfig: { mapId: session.config.map.id, mapName: session.config.map.name, scenario: session.config.scenario,
      seed: session.config.seed, workers: session.config.workers,
      serverPlayers: session.config.players, gatewayPlayers: session.config.gatewayPlayers },
    space, connectionId: connection.connectionId, startedAt: new Date().toISOString(), runtimeVersion: connection.engineVersion,
    profile: connection.profile, profileVersion: connection.profileVersion, apiVersion: connection.apiVersion, entries: [],
  }
  const recording = { archive, playerOnly: true, includeCamera: true, bytes: utf8.encode(JSON.stringify(archive)).byteLength, started: performance.now() }
  active = recording
  useRecording.setState({ archive, running: true, reason: '', integrity: 'session', displayScope: replayScope(connection, space) })
  let sequence = 0n
  let disconnected = false
  function capture(state: ReturnType<typeof useWorld.getState>) {
    if (active !== recording) return
    if (state.instanceId !== archive.instanceId || state.selected !== id || !state.playerOnly ||
        state.spaceId && state.spaceId !== archive.space.id) {
      finishRecording('Player recording ended when its observation scope changed.')
      return
    }
    const sample = state.playerView
    if (!sample) {
      disconnected = true
      return
    }
    const next = BigInt(sample.sequence)
    if (sample.actor !== id || next <= sequence) return
    append({
      elapsedMs: Math.round(performance.now() - recording.started), receivedAt: new Date().toISOString(),
      frame: { type: 'player-observation', sample, gap: disconnected || sequence !== 0n && next !== sequence + 1n },
    })
    sequence = next
    disconnected = false
  }
  active.unsubscribe = useWorld.subscribe(capture)
  capture(current)
}

export function recordObservation(frame: ObservationFrame, instanceId: string, worldId: string, spaceId: string, connectionId?: string) {
  if (!active || active.playerOnly) return
  const { archive, started } = active
  if (archive.connectionId !== connectionId) {
    finishRecording('Recording ended when the connection changed.')
    return
  }
  if (archive.instanceId !== instanceId || archive.worldId !== worldId || archive.space.id !== spaceId) return
  const last = archive.entries.at(-1)?.frame
  const prior = last?.type === 'snapshot' || last?.type === 'delta' ? last : undefined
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

export function recordSpatialTiles(window: TileWindow, page: SpatialTilePage, frame: SpatialTileFrame | undefined, connectionId?: string) {
  if (!active || active.playerOnly) return
  const { archive, started } = active
  if (archive.connectionId !== connectionId) {
    finishRecording('Recording ended when the connection changed.')
    return
  }
  if (archive.instanceId !== page.instanceId || archive.worldId !== page.worldId || archive.space.id !== page.spaceId) return
  if (archive.space.topologyVersion !== page.topologyVersion || !sameBounds(archive.space.bounds, page.worldBounds)) {
    finishRecording('Recording ended when the topology changed.')
    return
  }
  const previous = archive.entries.at(-1)?.frame
  const continuous = frame && previous?.type === 'spatial-tiles' && previous.tileFrame.streamId === frame.streamId
  const tileFrame = continuous && frame ? frame : {
    type: 'snapshot' as const, page, streamId: frame?.streamId ?? crypto.randomUUID(), sequence: frame?.sequence ?? '1',
  }
  append({
    elapsedMs: Math.round(performance.now() - started), receivedAt: new Date().toISOString(),
    frame: { type: 'spatial-tiles', window, tileFrame },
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
  if (active.includeCamera) {
    const { instanceId, viewCamera } = useWorld.getState()
    if (instanceId === archive.instanceId && viewCamera?.spaceId === archive.space.id &&
        viewCamera.topologyVersion === archive.space.topologyVersion) {
      const camera = recordedCamera.safeParse(viewCamera.bounds)
      if (camera.success) entry = { ...entry, camera: camera.data }
    }
  }
  if (active.observer) {
    const state = useWorld.getState()
    if (state.instanceId === archive.instanceId && state.spaceId === archive.space.id &&
        state.topologyVersion === archive.space.topologyVersion) {
      const value = observerAt(state, active.observer)
      if (value) {
        const observer = recordedObserver.safeParse(value)
        if (observer.success) entry = { ...entry, observer: observer.data }
      }
    }
  }
  const bytes = utf8.encode(JSON.stringify(entry)).byteLength + (archive.entries.length ? 1 : 0)
  if (archive.entries.length === frameLimit || active.bytes + bytes > byteLimit || entry.elapsedMs > 86_400_000) {
    finishRecording('Recording reached its storage limit.')
    return
  }
  active.bytes += bytes
  active.archive = { ...archive, version: entry.frame.type === 'spatial-tiles' ? 'v3' : archive.version, entries: [...archive.entries, entry] }
  useRecording.setState({ archive: active.archive })
}

function observerAt(state: ReturnType<typeof useWorld.getState>, { kind, id, source }: ObserverHistory) {
  const origin = source ? { id: source.id, instanceId: source.instanceId } : undefined
  if (kind === 'debug') {
    const debug = state.debugObserver
    if (debug?.id !== id || state.debugObserverSource?.id !== source?.id ||
        state.debugObserverSource?.instanceId !== source?.instanceId) return
    return { ...debug.effective, kind, id, center: debug.center, revision: debug.revision,
      sampledAt: debug.sampledAt, members: debug.membership, source: origin }
  }
  if (source) {
    const player = state.selectedPlayerObservation
    if (player?.entity !== id || player.source?.id !== source.id ||
        player.source.instanceId !== source.instanceId || !player.sample.geometry) return
    return { ...player.effective, shape: 'circle', enabled: true, kind, id, center: player.sample.geometry.center,
      revision: player.sample.configurationRevision, sampledAt: player.sample.sampledAt, members: player.sample.visible, source: origin }
  }
  const player = state.playerView
  if (player?.actor !== id || !player.aoi || !player.geometry) return
  return { ...player.aoi.effective, shape: 'circle', enabled: true, kind, id, center: player.geometry.center,
    revision: player.aoi.revision, sampledAt: player.sampledAt, members: player.visible.length <= 1024 ? player.visible.map(({ id }) => id) : undefined }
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
