import type { WorkerTickSeries } from './workerTickLag'
import type { ObserverComparison } from './observerComparison'
import { create } from 'zustand'
import type { ChunkPopulationPage, BoundaryGhostRegions, DebugObserverDensity, PlayerObserverDensity, Bounds, DebugObserver, DebugObserverConfiguration, ObserverSource, Detail, Entity, Frame, PlayerAOISettings, PlayerObserverMembership, PlayerView, RuntimeEvent, SpatialTilePage, Troop, Vec, ViewportMode } from './protocol'

export type Status = 'connecting' | 'live' | 'reconnecting' | 'disconnected' | 'unsupported' | 'permission denied' | 'error'
export type ReceivedEvent = RuntimeEvent & { receivedAt: string }

export type Layer = 'entities' | 'cells' | 'chunks' | 'workers' | 'authority' | 'aoi' | 'ghosts' | 'routes' | 'timers' | 'density' | 'labels' | 'tileBoundaries'

export type PlayerAOIDraft = {
  key: string
  entity: string
  expectedRevision: string
  defaults: PlayerAOISettings
  maxOuterRadius: number
  values: Record<keyof PlayerAOISettings, string>
  step: number
  pending: boolean
}

export function playerAOIBoundary(draft: PlayerAOIDraft) {
  const radius = draft.values.radius === '' ? draft.defaults.radius : Number(draft.values.radius)
  const hysteresis = draft.values.hysteresis === '' ? draft.defaults.hysteresis : Number(draft.values.hysteresis)
  const limit = draft.maxOuterRadius - hysteresis
  return { radius, hysteresis, limit, valid: Number.isFinite(radius) && Number.isFinite(hysteresis) &&
    radius > 0 && hysteresis >= 0 && radius <= limit }
}

type State = {
  entities: ReadonlyMap<string, Entity>
  events: ReceivedEvent[]
  eventDrops: string
  viewportEventDrops: number
  status: Status
  error: string
  streamId: string
  sequence: string
  instanceId: string
  spaceId: string
  topologyVersion: string
  tick: string
  simTimeNs: string
  total: number | null
  countScope: string
  partial: boolean
  sampledAt: string
  viewport: Bounds | null
  mapPaused: boolean
  livePlayerTrail: boolean
  viewCamera: { spaceId: string; topologyVersion: string; bounds: Bounds } | null
  viewportScreen: { width: number; height: number } | null
  tileRenderLimited: boolean
  viewportBudgetRejection: { bounds: Bounds; space: string; worker: string; mode: ViewportMode } | null
  cameraNavigation: { previous: boolean; next: boolean } | null
  spatialOverview: boolean
  spatialStatus: Status | 'stale' | null
  spatialTiles: SpatialTilePage | null
  chunkDensity: ChunkPopulationPage | null
  ghostRegions: BoundaryGhostRegions | null
  debugObserverDensity: { viewInstanceId: string; report: DebugObserverDensity } | null
  playerObserverDensity: { viewInstanceId: string; report: PlayerObserverDensity } | null
  workerTickLag: WorkerTickSeries | null
  timerHotspots: { instanceId: string; spaceId: string; topologyVersion: string; cells: { id: string; count: string }[] } | null
  spatialDetailBounds: Bounds | null
  observationLODTransitions: number
  debugObserver: DebugObserver | null
  debugObserverSource: ObserverSource | null
  observerComparison: ObserverComparison | null
  observerDraft: DebugObserverConfiguration | null
  observerWritePending: boolean
  playerAOIDraft: PlayerAOIDraft | null
  selectedPlayerObservation: { entity: string; sample: PlayerObserverMembership; effective: PlayerAOISettings; source?: ObserverSource } | null
  selected: string | null
  selection: string[]
  detail: Detail | null
  detailLive: boolean
  locate: Vec | null
  tool: 'pan' | 'select'
  follow: boolean
  layers: Record<Layer, boolean>
  playerView: PlayerView | null
  playerOnly: boolean
  playerControl: boolean
  troop: Troop | null
}

export const useWorld = create<State>(() => ({
  entities: new Map(), events: [], eventDrops: '0', viewportEventDrops: 0, status: 'connecting', error: '', streamId: '', sequence: '0',
  instanceId: '', spaceId: '', topologyVersion: '', tick: '0', simTimeNs: '', total: null, countScope: '', partial: false, sampledAt: '', viewport: null, viewCamera: null, mapPaused: false, viewportScreen: null, tileRenderLimited: false, viewportBudgetRejection: null, cameraNavigation: null, spatialOverview: false, spatialStatus: null, spatialTiles: null, chunkDensity: null, ghostRegions: null, debugObserverDensity: null, playerObserverDensity: null, timerHotspots: null, workerTickLag: null, spatialDetailBounds: null, observationLODTransitions: 0, debugObserver: null, debugObserverSource: null, observerComparison: null, observerDraft: null, observerWritePending: false, playerAOIDraft: null,
  selectedPlayerObservation: null, selected: null, selection: [], detail: null, detailLive: false, locate: null, tool: 'pan', follow: false,
  layers: { entities: true, cells: true, chunks: true, workers: false, authority: true, aoi: true, ghosts: true, routes: true, timers: true, density: false, labels: false, tileBoundaries: false },
  livePlayerTrail: false, playerView: null, playerOnly: false, playerControl: false, troop: null,
}))

export type LiveWorldNavigation = Pick<State, 'viewCamera' | 'selected' | 'selection' | 'playerOnly' | 'follow'>

export function resetWorld(instanceId: string, navigation?: LiveWorldNavigation) {
  useWorld.setState({
    entities: new Map(), events: [], eventDrops: '0', viewportEventDrops: 0, instanceId, spaceId: '', streamId: '', sequence: '0', topologyVersion: '',
    status: 'connecting', error: '', tick: '0', simTimeNs: '', total: null, countScope: '', partial: false, sampledAt: '',
    viewport: null, viewCamera: null, mapPaused: false, viewportScreen: null, tileRenderLimited: false, viewportBudgetRejection: null, cameraNavigation: null, spatialOverview: false, spatialStatus: null, spatialTiles: null, chunkDensity: null, ghostRegions: null, debugObserverDensity: null, playerObserverDensity: null, timerHotspots: null, workerTickLag: null, spatialDetailBounds: null, observationLODTransitions: 0, debugObserver: null, debugObserverSource: null, observerComparison: null, observerDraft: null, observerWritePending: false, playerAOIDraft: null, selectedPlayerObservation: null, selected: null, selection: [], detail: null, detailLive: false, locate: null, follow: false, playerView: null, playerOnly: false, playerControl: false, troop: null,
    ...navigation,
  })
}

export function selectEntity(id: string | null, selection = id ? [id] : []) {
  if (useWorld.getState().selected === id) {
    useWorld.setState({ selection })
  } else {
    useWorld.setState({ selected: id, selection, detail: null, detailLive: false, selectedPlayerObservation: null })
  }
}

export function mergeEvents(previous: ReceivedEvent[], incoming: RuntimeEvent[], instanceId: string) {
  const known = new Set(previous.map((e) => e.eventId))
  const events = incoming.filter((e) => {
    if (e.sourceId !== instanceId || known.has(e.eventId)) return false
    known.add(e.eventId)
    return true
  })
  if (!events.length) return previous
  const receivedAt = new Date().toISOString()
  return [...previous, ...events.map((event) => ({ ...event, receivedAt }))]
    .sort((a, b) => Date.parse(a.timestamp) - Date.parse(b.timestamp)).slice(-256)
}

export function applyFrame(frame: Exclude<Frame, { type: 'error' }>): boolean {
  const state = useWorld.getState()
  if (state.streamId === frame.streamId && BigInt(frame.sequence) <= BigInt(state.sequence)) return true

  if (frame.type === 'snapshot') {
    const x = frame.snapshot
    if (x.instanceId !== state.instanceId) return false
    useWorld.setState({
      entities: new Map(x.entities.map((e) => [e.id, e])), streamId: frame.streamId, sequence: frame.sequence,
      spaceId: x.spaceId, topologyVersion: x.topologyVersion, tick: x.tick ?? '', simTimeNs: x.simTimeNs ?? '', total: x.totalEntities ?? null, countScope: x.countScope ?? '', partial: Boolean(x.next),
      sampledAt: x.sampledAt, status: 'live', error: '', viewportEventDrops: state.streamId === frame.streamId ? state.viewportEventDrops : 0,
    })
    return true
  }
  if (state.streamId !== frame.streamId || state.sequence !== frame.base ||
      BigInt(frame.sequence) !== BigInt(frame.base) + 1n) return false

  const d = frame.delta
  let entities = state.entities
  if (d.upsert.length || d.remove.length || d.moves?.length) {
    const next = new Map(entities)
    for (const id of d.remove) next.delete(id)
    for (const update of d.upsert) next.set(update.id, update)
    if (d.moves?.length) {
      const changed = new Set(d.remove)
      for (const update of d.upsert) changed.add(update.id)
      for (const move of d.moves) {
        const previous = next.get(move.id)
        if (!previous || changed.has(move.id)) return false
        changed.add(move.id)
        next.set(move.id, { ...previous, position: move.position, version: move.version, viewVersion: move.viewVersion })
      }
    }
    entities = next
  }
  useWorld.setState({
    entities, events: mergeEvents(state.events, d.events ?? [], state.instanceId),
    sequence: frame.sequence, tick: d.tick ?? '', simTimeNs: d.simTimeNs ?? '', total: d.totalEntities ?? null, partial: d.partial,
    sampledAt: d.sampledAt, status: 'live', error: '', viewportEventDrops: state.viewportEventDrops + (d.derivedDropped ?? 0),
  })
  return true
}
