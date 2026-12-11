import { useI18n } from './i18n'
import { validAuthorityCounts } from './spatialTileStream'
import { useChunkDensity } from './chunkDensity'
import { usePlayerObserverDensity } from './playerObserverDensity'
import { supportsWorkerLag, useWorkerTickLag } from './workerTickLag'
import { WorldPopulation, type useWorldPopulation } from './WorldPopulation'
import type { SpatialPresentation } from './spatialObservation'
import { useEffect, useLayoutEffect, useRef, useState, type RefObject } from 'react'
import { boundaryGhostRegionsSchema, debugObserverDensitySchema, isPermissionDenied, observerDensityBounds, request, scope, spatialTileSchema, standardViewportEntities, maxViewportEntities, maxWideViewportEntities, type Connected, type Space, type SpatialTilePage, type Vec, type ViewportMode } from './protocol'
import { selectEntity, useWorld } from './store'
import type { Layer } from './store'
import { layerNames, type ActionID } from './actions'
import { actionHint, actionShortcutLabel, invokeAction, isStudioModalOpen, unavailableAction, useActionGroup, useKeymap } from './interaction'
import { StudioDialog } from './StudioCommands'
import { cameraBookmarkScope } from './cameraBookmarks'
import { CameraBookmarks, FitArea, WorldOverview } from './CameraTools'
import type { MapCamera } from './renderer'
import { insideBounds } from './camera'
import { coordinates } from './Inspector'
import { nodeConnectionLabel, readinessLabel, useTopologyReport } from './topologyReport'

const coordinateFormat = new Intl.NumberFormat('en-US', { maximumFractionDigits: 6, useGrouping: false })
const formatCoordinate = ({ X, Y }: Vec) => coordinateFormat.format(X) + ', ' + coordinateFormat.format(Y)

export function supportedLayers(connection: Connected, space: Space, supportsAutoLOD: boolean) {
  const layers = new Set(space.layers)
  if (layers.has('entities')) layers.add('labels')
  if (supportsAutoLOD) layers.add('tileBoundaries')
  if (layers.has('entities') && layers.has('chunks')) layers.add('density')
  if (connection.scenario?.commands.includes('move') || space.playerObserverSources?.length ||
      Boolean(space.playerObservers) && connection.queries.includes('player-observer-membership') ||
      (space.debugObservers || space.debugObserverSources?.length) && connection.queries.includes('debug-observers')) layers.add('aoi')
  if (space.playerObserverSources?.length) layers.add('ghosts')
  if (connection.scenario?.commands.includes('march')) layers.add('routes')
  return layers
}

const layerGroups = {
  structure: ['cells', 'chunks', 'tileBoundaries'],
  population: ['entities', 'labels', 'routes'],
  runtime: ['workers', 'authority', 'ghosts'],
  observation: ['aoi'],
  diagnostics: ['density', 'timers'],
} as const satisfies Record<string, readonly Layer[]>

export function LayerPanel({ layers }: { layers: Set<string> }) {
  const { t } = useI18n()
  const selected = useWorld((s) => s.layers)
  const keymap = useKeymap()
  useActionGroup({
    focused: (element) => Boolean(element?.matches('canvas[data-studio-map]')) && !useWorld.getState().observerDraft && !useWorld.getState().playerAOIDraft,
    handlers: Object.fromEntries(Object.keys(layerNames).map((name) => {
      const layer = name as Layer
      return [`layer.${layer}.toggle`, {
        unavailable: () => layers.has(layer) ? undefined : t('availability.connection'),
        run: () => useWorld.setState(({ layers: current }) => ({ layers: { ...current, [layer]: !current[layer] } })),
      }]
    })),
  })
  return <section className="sidebar-section layer-panel">
    <h2>{t('nav.layers')}</h2>
    {Object.entries(layerGroups).map(([group, items]) => {
      if (!items.some((layer) => layers.has(layer))) return null
      return <fieldset key={group}>
        <legend>{t(`layers.${group as keyof typeof layerGroups}`)}</legend>
        {items.map((layer) => {
          const enabled = layers.has(layer)
          return <label className="layer" key={layer} title={enabled ? actionHint(`layer.${layer}.toggle`, keymap) : t('layers.unsupported')}>
            <input type="checkbox" disabled={!enabled} checked={enabled && selected[layer]}
              onChange={() => invokeAction(`layer.${layer}.toggle`)} />
            {t(`layers.${layer}`)}
          </label>
        })}
      </fieldset>
    })}
  </section>
}

function tileStatus(page: SpatialTilePage, { t, number }: ReturnType<typeof useI18n>) {
  const detail = t('aggregate.detail', { level: page.level, count: number(page.tiles.length) })
  if (page.coverage === 'worker') return t('aggregate.worker', {
    worker: page.sources?.[0]?.workerId ?? '—', detail, count: number(BigInt(page.projectedCount ?? '0')),
  })
  const count = number(BigInt(page.logicalCount))
  const single = page.logicalCount === '1'
  const unit = t(page.population ? single ? 'aggregate.mover' : 'aggregate.movers'
    : single ? 'aggregate.entity' : 'aggregate.entities', { count })
  if (page.consistency === 'committed-authority') {
    const provider = page.sources?.[0]?.workerId
    const scope = page.population === 'committed-position-movers' ? t('aggregate.committedPlanned') :
      page.population ? t('aggregate.committedMovers') : page.entityKind ? t('aggregate.committedKind', { kind: page.entityKind }) :
      page.authorityNode ? t('aggregate.committedAuthority', { worker: page.authorityNode }) : t('aggregate.committedSpace')
    return t('aggregate.committed', { scope, detail, unit, revision: page.revision }) +
      (provider ? ' · ' + t('aggregate.provider', { worker: provider }) : '')
  }
  if (page.population) return t(page.population === 'scheduled-position-movers' ? 'aggregate.planned' : 'aggregate.scheduled') + ' · ' + detail + ' · ' + unit
  if (page.entityKind) return t('aggregate.kind', { kind: page.entityKind }) + ' · ' + detail + ' · ' + unit
  return page.coverage === 'partial'
    ? t('aggregate.partialSample', { workers: page.missingWorkers?.join(', ') ?? '', detail, count, unit: t(single ? 'aggregate.unitEntity' : 'aggregate.unitEntities') })
    : t('aggregate.spaceSample', { detail, count }) + (page.consistency === 'fixed-owner-publications'
      ? ' · ' + t('aggregate.sampledWorkers', { count: page.sources?.length ?? 0 }) : '')
}

function laterSampleTime(a: string, b: string) {
  const milliseconds = Date.parse(a) - Date.parse(b)
  if (milliseconds) return milliseconds > 0 ? a : b
  // Date.parse drops precision below one millisecond from the Runtime RFC3339 timestamp.
  const fraction = (timestamp: string) => (timestamp.match(/\.(\d+)/)?.[1] ?? '').padEnd(9, '0')
  return fraction(a) > fraction(b) ? a : b
}

function AggregateSample({ page, stale, history }: { page: SpatialTilePage; stale: boolean; history?: SpatialPresentation['historicalTiles'] }) {
  const { t, number, locale } = useI18n()
  const [open, setOpen] = useState(false)
  const publication = page.consistency === 'worker-publication'
  const latestSourceTime = page.consistency === 'fixed-owner-publications'
    ? page.sources?.reduce((latest, source) => laterSampleTime(source.sampledAt, latest), page.sampledAt)
    : undefined
  const preciseTime = (timestamp: string) => <time dateTime={timestamp} title={timestamp}>
    {new Date(timestamp).toLocaleTimeString(locale, { hour: '2-digit', minute: '2-digit', second: '2-digit', fractionalSecondDigits: 3 })}
  </time>
  const formatCount = (count: bigint) => t(page.population ? count === 1n ? 'aggregate.mover' : 'aggregate.movers'
    : publication ? count === 1n ? 'aggregate.publishedEntity' : 'aggregate.publishedEntities'
    : count === 1n ? 'aggregate.logicalEntity' : 'aggregate.logicalEntities', { count: number(count) })
  const totalLabel = t(page.coverage === 'partial' ? 'aggregate.knownTotal' : publication ? 'aggregate.workerTotal' :
    page.entityKind || page.authorityNode || page.population ? 'aggregate.filteredTotal' : 'aggregate.spaceTotal')
  const consistency = {
    'atomic-space': t('aggregate.atomic'),
    'committed-authority': t('aggregate.authorityRevision'),
    'fixed-owner-publications': t('aggregate.independent'),
    'worker-publication': t('aggregate.published'),
  }[page.consistency]
  const coverage = {
    complete: t('aggregate.completeSources'),
    partial: t('aggregate.missing', { workers: page.missingWorkers?.join(', ') ?? '' }),
    worker: t('aggregate.workerOnly'),
  }[page.coverage]
  return <details className="map-aggregate-counts" onToggle={(event) => setOpen(event.currentTarget.open)}>
    <summary>{t('aggregate.aggregate')}</summary>
    {open && <dl aria-label={t('aggregate.detailTitle')}>
      <div><dt>{t('aggregate.coverage')}</dt><dd>{coverage}</dd></div>
      <div><dt>{t('aggregate.consistency')}</dt><dd>{consistency}</dd></div>
      <div><dt>{t('aggregate.freshness')}</dt><dd>{stale ? t('aggregate.staleSample') : t('aggregate.currentSample')}</dd></div>
      {history && <div><dt>{t('aggregate.retainedTiles')}</dt><dd data-testid="historical-tile-cache">
        {t('aggregate.retainedBytes', { windows: number(history.windows), bytes: number(history.encodedBytes) })}
      </dd></div>}
      {latestSourceTime ? <div><dt>{t('aggregate.workerWindow')}</dt><dd data-testid="worker-tile-sample-window">
        {preciseTime(page.sampledAt)} – {preciseTime(latestSourceTime)}
      </dd></div> : <div><dt>{t('aggregate.sampledAt')}</dt><dd>{preciseTime(page.sampledAt)}</dd></div>}
      <div><dt>{totalLabel}</dt><dd>{formatCount(BigInt(publication ? page.projectedCount ?? '0' : page.logicalCount))}</dd></div>
      <div><dt>{t('aggregate.returnedTiles')}</dt><dd>{formatCount(page.tiles.reduce((sum, tile) =>
        sum + BigInt(publication ? tile.projectedCount ?? '0' : tile.logicalCount), 0n))}</dd></div>
    </dl>}
  </details>
}

function WorldClusterHealth({ connection, space }: { connection: Connected; space: Space }) {
  const { t, locale } = useI18n()
  const [open, setOpen] = useState(false)
  const { report, error } = useTopologyReport(scope(connection, space).toString(), open)
  return <details className="map-aggregate-counts" onToggle={(event) => setOpen(event.currentTarget.open)}>
    <summary>{t('aggregate.clusterHealth')}</summary>
    {open && !report && !error && <p>{t('aggregate.readingHealth')}</p>}
    {open && error && <p className="warning">{error}{report && ' ' + t('aggregate.staleHealth')}</p>}
    {open && report && <>
      <p>{report.partial ? t('aggregate.partialHealth') : t('aggregate.health')} · <time dateTime={report.collectedAt}>
        {new Date(report.collectedAt).toLocaleTimeString(locale)}</time></p>
      <dl aria-label={t('aggregate.runtimeHealth')}>
        {report.nodes.map((node) => <div key={node.id}>
          <dt>{node.id}</dt>
          <dd>{node.connection === 'connected' ? readinessLabel(node.ready) : nodeConnectionLabel[node.connection]}</dd>
        </div>)}
      </dl>
    </>}
  </details>
}

function SpatialDistribution({ connection, space, page, onKind, group }: {
  connection: Connected; space: Space; page: SpatialTilePage; onKind?: (kind: string) => void
  group: "kind" | "region-authority" | "region-timers"
}) {
  const { t, number, locale } = useI18n()
  const [open, setOpen] = useState(false)
  const [result, setResult] = useState<{ query: string; sample?: SpatialTilePage; error?: string }>()
  const first = page.tiles[0], last = page.tiles.at(-1)!
  const params = scope(connection, space)
  params.set('group', group)
  if (page.consistency === 'committed-authority') params.set('view', 'committed')
  params.set('level', String(page.level))
  params.set('x', String(first.x))
  params.set('y', String(first.y))
  params.set('width', String(last.x - first.x + 1))
  params.set('height', String(last.y - first.y + 1))
  const query = params.toString()
  const snapshotKey = query + "&topologyVersion=" + page.topologyVersion
  const current = result?.query === snapshotKey ? result : undefined
  const groups = current?.sample?.kindCounts
  const authorities = current?.sample?.authorityCounts
  const spatialWorkers = current?.sample?.spatialWorkerCounts?.workers
  const timerCount = current?.sample?.regionalPersistentTimers
  const title = group === 'kind' ? t('aggregate.typeDistribution') :
    group === 'region-authority' ? t('aggregate.tileAuthority') : t('aggregate.tileTimers')
  useEffect(() => {
    if (!open) return
    const abort = new AbortController()
    const debounce = window.setTimeout(async () => {
      try {
        const signal = AbortSignal.any([abort.signal, AbortSignal.timeout(3000)])
        const sample = await request(`/spatial/tiles?${query}`, spatialTileSchema, { signal })
        if (abort.signal.aborted) return
        const hasGroup = group === 'kind' ? sample.kindCounts !== undefined :
          group === 'region-authority' ? sample.authorityCountsScope === 'tile-window' && validAuthorityCounts(sample) :
          sample.regionalPersistentTimers !== undefined
        if (sample.instanceId !== connection.instanceId || sample.worldId !== connection.worldId || sample.spaceId !== space.id ||
            sample.level !== page.level || sample.topologyVersion !== page.topologyVersion ||
            sample.tiles.length !== page.tiles.length || sample.tiles[0]?.x !== first.x || sample.tiles[0]?.y !== first.y ||
            sample.tiles.at(-1)?.x !== last.x || sample.tiles.at(-1)?.y !== last.y ||
            sample.coverage !== 'complete' || sample.consistency !== page.consistency || !hasGroup) {
          throw new Error('Counts did not match the current Runtime tile window.')
        }
        setResult({ query: snapshotKey, sample })
      } catch (failure) {
        if (!abort.signal.aborted) setResult({ query: snapshotKey, error: failure instanceof Error ? failure.message : 'Distribution unavailable.' })
      }
    }, 150)
    return () => { window.clearTimeout(debounce); abort.abort() }
  }, [open, query, snapshotKey, connection.instanceId, connection.worldId, space.id, page.level, page.topologyVersion, page.tiles.length, page.consistency, group,
    first.x, first.y, last.x, last.y])
  return <details className="map-aggregate-counts" onToggle={(event) => {
    setOpen(event.currentTarget.open)
    if (!event.currentTarget.open) setResult(undefined)
  }}>
    <summary>{title}</summary>
    {open && !current && <p>{t('aggregate.readingWindow')}</p>}
    {open && current?.error && <p className="warning">{current.error}</p>}
    {open && current?.sample && <p>{t('aggregate.revision', { revision: current.sample.revision })} · <time dateTime={current.sample.sampledAt}>
      {new Date(current.sample.sampledAt).toLocaleTimeString(locale)}</time>
      {BigInt(current.sample.revision) < BigInt(page.revision) && ' · ' + t('aggregate.earlier')}</p>}
    {open && groups && (
      <dl aria-label={t('aggregate.typeCounts')}>
        {groups.kinds.map(({ kind, count }) => <div key={kind}>
          <dt>{onKind ? <button type="button" onClick={() => onKind(kind)} title={t('aggregate.densityKind', { kind })}>{kind}</button> : kind}</dt>
          <dd>{number(BigInt(count))}</dd>
        </div>)}
        <div><dt>{t('aggregate.otherTypes')}</dt><dd>{number(BigInt(groups.other))}</dd></div>
      </dl>
    )}
    {open && timerCount !== undefined && <p data-testid="regional-persistent-timers">
      {t('aggregate.windowTimers', { count: number(BigInt(timerCount)) })}</p>}
    {open && authorities && (authorities.length === 0 ? <p>{t('aggregate.noTileEntities')}</p> :
      <dl aria-label={t('aggregate.tileAuthorityCounts')}>
        {authorities.map(({ nodeId, count }) => <div key={nodeId}><dt>{nodeId}</dt><dd>{number(BigInt(count))}</dd></div>)}
      </dl>)}
    {open && spatialWorkers && spatialWorkers.length > 0 && <>
      <p>{t('aggregate.assignedWorkers')}</p>
      <dl aria-label={t('aggregate.tileWorkerCounts')}>
        {spatialWorkers.map(({ nodeId, count }) => <div key={nodeId}><dt>{nodeId}</dt><dd>{number(BigInt(count))}</dd></div>)}
      </dl>
    </>}
  </details>
}

export function Explorer({ visible, worldPopulation, requestWorldPopulation, recordMapDraw, statusCursor, connection, space, onSpace, kind, tileKinds, indexedKind, onKind, cell, onCell, viewportMode, onViewportMode, canExpand, canUseWide, supportsAutoLOD, autoLOD, onAutoLOD, spatial, localDetail, movers, canFilterMovers, authority, onAuthority, requestedRegion }: {
  visible: boolean; connection: Connected; space: Space; onSpace: (id: string, source?: string) => void; kind: string; tileKinds?: string[]; indexedKind: boolean; onKind: (value: string) => void
  cell: string; onCell: (value: string) => void
  viewportMode: ViewportMode; onViewportMode: (mode: ViewportMode) => void; canExpand: boolean; canUseWide: boolean
  supportsAutoLOD: boolean; autoLOD: boolean; onAutoLOD: (value: boolean) => void
  spatial: SpatialPresentation
  worldPopulation: ReturnType<typeof useWorldPopulation>
  requestWorldPopulation: (requested: boolean) => void
  recordMapDraw: () => void
  statusCursor: RefObject<HTMLSpanElement | null>
  localDetail: boolean
  movers: boolean; canFilterMovers: boolean
  authority: string; onAuthority?: (value: string) => void
  requestedRegion?: { bounds: Space['bounds'] }
}) {
  const i18n = useI18n()
  const { t, locale, number } = i18n
  const host = useRef<HTMLDivElement>(null)
  const readout = useRef<HTMLDivElement>(null)
  const drawListener = useRef(recordMapDraw)
  useLayoutEffect(() => { drawListener.current = recordMapDraw }, [recordMapDraw])
  const [renderError, setRenderError] = useState('')
  const [renderPending, setRenderPending] = useState(false)
  const tool = useWorld((s) => s.tool)
  const playerOnly = useWorld((s) => s.playerOnly)
  const mapPaused = useWorld((s) => s.mapPaused)
  const densityLayer = useWorld((state) => state.layers.density)
  const density = useChunkDensity(connection, space, densityLayer && !playerOnly && !spatial.aggregate &&
    !kind && !cell && !connection.workerId && Boolean(space.chunkPopulation) && connection.queries.includes('chunk-population'))
  useEffect(() => {
    if (!density.sample) return
    useWorld.setState({ chunkDensity: density.sample })
    return () => {
      if (useWorld.getState().chunkDensity === density.sample) useWorld.setState({ chunkDensity: null })
    }
  }, [density.sample])
  const [populationOpen, setPopulationOpen] = useState(false)
  const [showTimerHotspots, setTimerHotspots] = useState(false)
  const [showWorkerLag, setShowWorkerLag] = useState(false)
  const canReadWorkerLag = !playerOnly && supportsWorkerLag(connection, space)
  const workerLag = useWorkerTickLag(connection, space, showWorkerLag && canReadWorkerLag)
  const canReadPopulation = !playerOnly && connection.queries.includes('world-overview')
  const canReadTimerHotspots = canReadPopulation && connection.queries.includes('positioned-timer-population') && space.cells.length <= 64
  const wantsWorldPopulation = canReadPopulation && (populationOpen || showTimerHotspots && canReadTimerHotspots)
  useEffect(() => {
    requestWorldPopulation(wantsWorldPopulation)
  }, [requestWorldPopulation, wantsWorldPopulation])
  const timerSample = worldPopulation.overview?.spaces.find((sample) => sample.spaceId === space.id)
  const freshTimers = showTimerHotspots && canReadTimerHotspots && !worldPopulation.failure &&
    timerSample?.topologyVersion === space.topologyVersion ? timerSample : undefined
  const timerCount = freshTimers?.persistentTimers?.total ?? freshTimers?.positionedTimers
  useEffect(() => {
    if (!freshTimers || timerCount === undefined) return
    const reported = freshTimers.persistentTimers?.cells ?? freshTimers.cellPopulations?.map((cell) =>
      ({ cellId: cell.cellId, count: cell.pendingTimers }))
    const hotspots = { instanceId: connection.instanceId, spaceId: space.id, topologyVersion: freshTimers.topologyVersion,
      cells: reported?.flatMap((cell) => cell.count && cell.count !== '0' ? [{ id: cell.cellId, count: cell.count }] : []) ?? [] }
    useWorld.setState({ timerHotspots: hotspots })
    return () => {
      if (useWorld.getState().timerHotspots === hotspots) useWorld.setState({ timerHotspots: null })
    }
  }, [freshTimers, timerCount, connection.instanceId, space.id])
  const [showObserverDensity, setShowObserverDensity] = useState(false)
  const [showPlayerDensity, setShowPlayerDensity] = useState(false)
  const [playerDensitySourceID, setPlayerDensitySourceID] = useState('')
  const playerDensitySources = (space.playerObserverSources ?? []).filter((source) => source.density)
  const playerDensitySource = playerDensitySources.find((source) => source.id === playerDensitySourceID) ?? playerDensitySources[0]
  const canReadPlayerDensity = !playerOnly && (space.playerObservers === true || Boolean(playerDensitySource)) &&
    connection.queries.includes('player-observer-density') && space.cells.length > 0 && space.cells.length <= 64
  const [observerDensityFailure, setObserverDensityFailure] = useState('')
  const [densitySourceID, setDensitySourceID] = useState('')
  const densitySources = (space.debugObserverSources ?? []).filter((source) => source.density)
  const densitySource = densitySources.find((source) => source.id === densitySourceID) ?? densitySources[0]
  const densityInstance = densitySource?.instanceId ?? connection.instanceId
  const observerDensity = useWorld((state) => state.debugObserverDensity?.report)
  const canReadObserverDensity = !playerOnly && (space.debugObservers || Boolean(densitySource)) &&
    space.cells.length > 0 && space.cells.length <= 64 && connection.queries.includes('debug-observer-density')
  const [limitDensityToViewport, setLimitDensityToViewport] = useState(false)
  const densityCamera = useWorld((state) => limitDensityToViewport ? state.viewCamera : null)
  const hasRegionDensity = connection.queries.includes('observer-density-region')
  const playerRegionSupported = hasRegionDensity && canReadPlayerDensity && (!playerDensitySource || playerDensitySource.densityRegion === true)
  const debugRegionSupported = hasRegionDensity && canReadObserverDensity && (!densitySource || densitySource.densityRegion === true)
  const canReadDensityRegion = Boolean(playerRegionSupported || debugRegionSupported)
  const region = limitDensityToViewport && densityCamera?.spaceId === space.id && densityCamera.topologyVersion === space.topologyVersion
    ? observerDensityBounds(densityCamera.bounds) : undefined
  const playerDensityRegion = playerRegionSupported ? region : undefined
  const playerDensity = usePlayerObserverDensity(connection, space, showPlayerDensity && canReadPlayerDensity &&
    (!limitDensityToViewport || !playerRegionSupported || Boolean(playerDensityRegion)), playerDensitySource, playerDensityRegion)
  const debugDensityRegion = debugRegionSupported ? region : undefined
  const observerDensityScope = scope(connection, space)
  observerDensityScope.set('density', 'true')
  if (debugDensityRegion) observerDensityScope.set('bounds', debugDensityRegion)
  if (densitySource) {
    observerDensityScope.set('source', densitySource.id)
    observerDensityScope.set('sourceInstance', densitySource.instanceId)
  }
  const densityRequest = observerDensityScope.toString()
  useLayoutEffect(() => {
    if (!showObserverDensity || !canReadObserverDensity || limitDensityToViewport && debugRegionSupported && !debugDensityRegion) return
    const lifetime = new AbortController()
    let scheduled: ReturnType<typeof setTimeout>
    async function readDensity() {
      try {
        const signal = AbortSignal.any([lifetime.signal, AbortSignal.timeout(2300)])
        const sample = await request('/observers/debug?' + densityRequest, debugObserverDensitySchema, { signal })
        if (lifetime.signal.aborted) return
        if (sample.instanceId !== densityInstance || sample.worldId !== connection.worldId ||
            sample.spaceId !== space.id || sample.density.topologyVersion !== space.topologyVersion ||
            observerDensityBounds(sample.density.region?.bounds) !== debugDensityRegion) {
          throw new Error('Debug Observer sample belongs to a different Runtime or topology.')
        }
        useWorld.setState({ debugObserverDensity: { viewInstanceId: connection.instanceId, report: sample } })
        setObserverDensityFailure('')
      } catch (error) {
        if (lifetime.signal.aborted) return
        useWorld.setState({ debugObserverDensity: null })
        setObserverDensityFailure(error instanceof Error ? error.message : 'Debug Observer density unavailable.')
        if (isPermissionDenied(error)) return
      }
      scheduled = setTimeout(readDensity, 2000)
    }
    setObserverDensityFailure('')
    void readDensity()
    return () => {
      lifetime.abort()
      clearTimeout(scheduled)
      useWorld.setState({ debugObserverDensity: null })
    }
  }, [showObserverDensity, canReadObserverDensity, densityRequest, densityInstance, connection.instanceId, connection.worldId,
    space.id, space.topologyVersion, limitDensityToViewport, debugRegionSupported, debugDensityRegion])
  const [showGhostDensity, setGhostDensity] = useState(false)
  const [ghostRegionError, setGhostRegionError] = useState('')
  const ghostRegions = useWorld((s) => s.ghostRegions)
  const canReadGhostDensity = !playerOnly && connection.queries.includes('boundary-ghost-regions')
  const ghostScope = scope(connection, space).toString()
  useLayoutEffect(() => {
    if (!showGhostDensity || !canReadGhostDensity) return
    const lifetime = new AbortController()
    let next: ReturnType<typeof setTimeout>
    const refresh = async () => {
      try {
        const signal = AbortSignal.any([lifetime.signal, AbortSignal.timeout(2500)])
        const sample = await request('/spatial/boundary-ghosts?' + ghostScope, boundaryGhostRegionsSchema, { signal })
        if (lifetime.signal.aborted) return
        if (sample.instanceId !== connection.instanceId || sample.worldId !== connection.worldId || sample.spaceId !== space.id) {
          throw new Error('Boundary Ghost sample scope changed.')
        }
        setGhostRegionError('')
        useWorld.setState({ ghostRegions: sample })
      } catch (err) {
        if (!lifetime.signal.aborted) {
          setGhostRegionError(err instanceof Error ? err.message : 'Boundary Ghost regions unavailable.')
          useWorld.setState({ ghostRegions: null })
          if (isPermissionDenied(err)) return
        }
      }
      if (!lifetime.signal.aborted) next = setTimeout(refresh, 1000)
    }
    setGhostRegionError('')
    void refresh()
    return () => {
      lifetime.abort()
      clearTimeout(next)
      useWorld.setState({ ghostRegions: null })
    }
  }, [showGhostDensity, canReadGhostDensity, ghostScope, connection.instanceId, connection.worldId, space.id, space.topologyVersion])
  const showAOI = useWorld((s) => s.layers.aoi)
  const showBoundaryGhosts = useWorld((s) => !s.playerOnly && s.layers.ghosts && Boolean(
    s.selectedPlayerObservation?.sample.workerRead?.boundaryMembers?.length ||
    s.layers.aoi && !s.observerDraft && !s.playerAOIDraft && s.observerComparison?.rows.some(({ observer }) =>
      observer.type === 'player' && observer.sample.membership.workerRead?.boundaryMembers?.length)))
  const playerExclusions = useWorld((s) => s.playerOnly ? undefined : s.selectedPlayerObservation?.sample.exclusions)
  const hasPlayerGeometry = useWorld((s) => Boolean(s.playerView?.geometry || !s.playerOnly &&
    (s.selectedPlayerObservation?.sample.geometry || s.observerComparison?.rows.some(({ observer }) =>
      observer.type === 'player' && observer.sample.membership.geometry))))
  const follow = useWorld((s) => s.follow)
  const selected = useWorld((s) => s.selected)
  const selectionCount = useWorld((s) => s.selection.length)
  const detail = useWorld((s) => s.detail)
  const status = useWorld((s) => s.status)
  const error = useWorld((s) => s.error)
  const count = useWorld((s) => s.entities.size)
  const partial = useWorld((s) => s.partial)
  const playerTrail = useWorld((state) => state.livePlayerTrail)
  const selectedInViewport = useWorld((s) => s.selected ? s.entities.has(s.selected) : false)
  useActionGroup({ handlers: {
    'layer.livePlayerTrail.toggle': {
      run: () => useWorld.setState((state) => ({ livePlayerTrail: !state.livePlayerTrail })),
      unavailable: () => connection.liveSession && !playerOnly && detail?.kind === 'player' ?
        undefined : t('availability.trailPlayer'),
    },
    'observation.pauseMap': {
      run: () => useWorld.setState((state) => ({ mapPaused: !state.mapPaused })),
      unavailable: () => connection.liveSession ? undefined : t('availability.activeWorld'),
    },
    'observation.global': {
      run: () => useWorld.setState({ playerOnly: false, playerView: null, mapPaused: false }),
      unavailable: () => connection.liveSession && playerOnly ? undefined : t('availability.inactiveAOI'),
    },
    'observation.playerAOI': {
      run: () => useWorld.setState({ playerOnly: true, playerView: null, playerControl: false, mapPaused: false }),
      unavailable: () => connection.liveSession && !playerOnly && !playerControl && detail?.kind === 'player' ? undefined : t('availability.selectPlayer'),
    },
  } })
  const actualPlayerCenter = useWorld((state) => state.playerView?.actor === state.selected ? state.playerView?.geometry?.center : undefined)
  const canFocus = Boolean(selected && (playerOnly ? connection.liveSession && actualPlayerCenter : detail || selectedInViewport))
  const editingAOI = useWorld((s) => Boolean(s.observerDraft || s.playerAOIDraft))
  const keymap = useKeymap()
  const playerControl = useWorld((s) => s.playerControl)
  const history = useWorld((s) => s.cameraNavigation)
  const [camera, setCamera] = useState<MapCamera>()
  useEffect(() => {
    if (visible) camera?.redraw()
  }, [visible, camera])
  useEffect(() => { camera?.updateAccessibleLabel() }, [camera, locale])
  const [mapMenu, setMapMenu] = useState<{ x: number; y: number; coordinate: Vec; entity: string | null }>()
  const menuRef = useRef<HTMLDivElement>(null)
  const [cameraDialog, setCameraDialog] = useState<'coordinate' | 'bookmarks' | 'area'>()
  const canNavigate = Boolean(camera && !playerOnly && !playerControl && !editingAOI)
  const shownRegion = useRef<typeof requestedRegion>(undefined)
  useEffect(() => {
    if (!visible || !canNavigate || !requestedRegion || shownRegion.current === requestedRegion) return
    if (camera?.fit(requestedRegion.bounds)) shownRegion.current = requestedRegion
  }, [camera, canNavigate, requestedRegion, visible])
  const canvas = () => host.current?.querySelector<HTMLCanvasElement>('canvas[data-studio-map]')
  function openMapMenu(point?: { clientX: number; clientY: number }) {
    const map = canvas()
    if (!canNavigate || !camera || !map || isStudioModalOpen(map.ownerDocument)) return
    const rect = map.getBoundingClientRect()
    const position = point ?? { clientX: rect.left + rect.width / 2, clientY: rect.top + rect.height / 2 }
    const target = camera.targetAt(position)
    setMapMenu({
      ...target,
      x: Math.max(4, Math.min(rect.width - 232, position.clientX - rect.left)),
      y: Math.max(4, Math.min(rect.height - 224, position.clientY - rect.top)),
    })
  }
  function showAuthority(node: string) {
    onAuthority?.(node)
    requestAnimationFrame(() => canvas()?.focus())
  }

  function closeMapMenu(restoreFocus: boolean) {
    setMapMenu(undefined)
    if (restoreFocus) canvas()?.focus()
  }
  function chooseMapAction(action: ActionID) {
    if (!canNavigate || !mapMenu) return
    if (action === 'camera.focus.selection' && mapMenu.entity) selectEntity(mapMenu.entity)
    invokeAction(action)
    closeMapMenu(true)
  }
  function mapAction(id: ActionID, label: string, disabled = false) {
    const binding = actionShortcutLabel(id, keymap)
    return <button role="menuitem" disabled={disabled} title={actionHint(id, keymap)}
      onClick={() => chooseMapAction(id)}>
      <span>{label}</span>{binding && <kbd aria-hidden="true">{binding}</kbd>}
    </button>
  }
  useEffect(() => {
    if (mapMenu) menuRef.current?.querySelector<HTMLButtonElement>('button:not(:disabled)')?.focus()
  }, [mapMenu])
  useEffect(() => {
    if (!canNavigate) setMapMenu(undefined)
  }, [canNavigate])
  const closeCameraDialog = () => {
    setCameraDialog(undefined)
    requestAnimationFrame(() => canvas()?.focus())
  }
  const navigationUnavailable = () => canNavigate ? undefined : !camera ? t('availability.renderer') : t('availability.exitMode')
  useActionGroup({
    focus: () => canvas()?.focus(),
    focused: (element) => element === canvas() && !useWorld.getState().observerDraft && !useWorld.getState().playerAOIDraft,
    handlers: {
      'camera.menu.open': { unavailable: navigationUnavailable, run: ({ pointer }) => openMapMenu(pointer) },
      'camera.menu.center': {
        unavailable: () => canNavigate && mapMenu && insideBounds(mapMenu.coordinate, space.bounds) ? undefined : t('availability.insideSpace'),
        run: () => { if (mapMenu) camera?.center(mapMenu.coordinate) },
      },
      'layer.playerObserverDensity.toggle': { run: () => setShowPlayerDensity((enabled) => !enabled),
        unavailable: () => canReadPlayerDensity ? undefined : t('availability.playerDensity') },
      'layer.observerDensity.viewport.toggle': { run: () => setLimitDensityToViewport((limited) => !limited),
        unavailable: () => canReadDensityRegion ? undefined : t('availability.densityFilter') },
      'layer.observerDensity.toggle': { run: () => setShowObserverDensity((enabled) => !enabled),
        unavailable: () => canReadObserverDensity ? undefined : t('availability.debugDensity') },
      'layer.workerTickLag.toggle': { run: () => setShowWorkerLag((enabled) => !enabled),
        unavailable: () => canReadWorkerLag ? undefined : t('availability.workerTick') },
      'layer.timerHotspots.toggle': { run: () => setTimerHotspots((enabled) => !enabled),
        unavailable: () => canReadTimerHotspots ? undefined : t('availability.timerHotspots') },
      'layer.ghostDensity.toggle': { run: () => setGhostDensity((enabled) => !enabled),
        unavailable: () => canReadGhostDensity ? undefined : t('availability.ghostRegions') },
      'camera.goto.coordinate': {
        unavailable: navigationUnavailable,
        run: () => setCameraDialog('coordinate'),
      },
      'camera.bookmarks.open': { unavailable: navigationUnavailable, run: () => setCameraDialog('bookmarks') },
      'camera.fit.area': { unavailable: navigationUnavailable, run: () => setCameraDialog('area') },
    },
  })
  const actor = connection.scenario?.actor
  const liveWorld = Boolean(connection.liveSession)
  useEffect(() => {
    const target = host.current
    if (!target) return
    const abort = new AbortController()
    let renderer: MapCamera | undefined
    setCamera(undefined)
    setMapMenu(undefined)
    setCameraDialog(undefined)
    setRenderError('')
    setRenderPending(false)
    const deadline = setTimeout(() => setRenderPending(true), 1500)
    const fields = readout.current?.querySelectorAll('span[data-coordinate-value]')
    const footer = statusCursor.current
    const footerValue = footer?.querySelector('b')
    import('./renderer').then(({ startRenderer }) => startRenderer(target, space, actor, abort.signal, (view, cursor) => {
      if (abort.signal.aborted) return
      const values = [
        formatCoordinate(view.center),
        cursor ? formatCoordinate(cursor) : '—',
        view.zoom.toPrecision(3) + '×',
      ]
      fields?.forEach((field, index) => {
        if (field.textContent !== values[index]) field.textContent = values[index]
      })
      if (footer && footerValue) {
        const label = cursor ? coordinates(cursor) : ''
        if (footerValue.textContent !== label) footerValue.textContent = label
        footer.hidden = !cursor
      }
    }, () => drawListener.current(), liveWorld))
      .then((next) => {
        if (abort.signal.aborted) {
          next?.dispose()
        } else {
          renderer = next
          setCamera(next)
          setRenderPending(false)
        }
      })
      .catch((err: unknown) => {
        if (abort.signal.aborted) return
        setRenderPending(false)
        setRenderError(err instanceof Error ? err.message : 'GPU renderer unavailable.')
      })
      .finally(() => clearTimeout(deadline))
    return () => {
      clearTimeout(deadline)
      abort.abort()
      renderer?.dispose()
      if (footer) footer.hidden = true
    }
  }, [space, actor, statusCursor, liveWorld])
  const aggregateDetails = <>
  {spatial.page && <AggregateSample page={spatial.page} stale={Boolean(spatial.stale)} history={spatial.historicalTiles} />}
  {spatial.page && spatial.page.tiles.length > 0 && !spatial.stale && !spatial.page.entityKind && !spatial.page.population && !spatial.page.authorityNode && (
    spatial.page.consistency === 'atomic-space' && space.spatialTileKinds?.length && connection.queries.includes('spatial-tile-kind-counts') ||
    spatial.page.consistency === 'committed-authority' && space.committedSpatialTileKinds?.length && connection.queries.includes('committed-spatial-tile-kind-counts')
  ) ? <SpatialDistribution group="kind" connection={connection} space={space} page={spatial.page}
    onKind={tileKinds ? onKind : undefined} /> : null}
  {spatial.page && spatial.page.tiles.length > 0 && !spatial.stale && spatial.page.consistency === 'committed-authority' &&
    !spatial.page.entityKind && !spatial.page.authorityNode && !spatial.page.population && connection.queries.includes('spatial-region-authority-counts') &&
    <SpatialDistribution group="region-authority" connection={connection} space={space} page={spatial.page} />}
  {spatial.page && spatial.page.tiles.length > 0 && !spatial.stale && spatial.page.consistency === 'committed-authority' &&
    !spatial.page.entityKind && !spatial.page.authorityNode && !spatial.page.population && connection.queries.includes('spatial-region-timer-counts') &&
    <SpatialDistribution group="region-timers" connection={connection} space={space} page={spatial.page} />}
  {spatial.page?.authorityCounts !== undefined && <details className="map-aggregate-counts">
    <summary>{t('aggregate.authorityDistribution')}</summary>
    {spatial.page.authorityCounts.length === 0 ? <p>{t('aggregate.noCommitted')}</p> :
      <dl aria-label={t('aggregate.authorityCounts')}>
        {spatial.page.authorityCounts.map(({ nodeId, count }) => <div key={nodeId}>
          <dt>{onAuthority && !spatial.stale
            ? <button type="button" onClick={() => showAuthority(nodeId)} title={t('aggregate.densityAuthority', { node: nodeId })}>{nodeId}</button>
            : nodeId}</dt><dd>{number(BigInt(count))}</dd>
        </div>)}
      </dl>}
  </details>}
  {!playerOnly && connection.queries.includes('cluster-topology') &&
    <WorldClusterHealth key={scope(connection, space).toString()} connection={connection} space={space} />}
  </>

  return <section className="explorer" aria-label={t('nav.explorer')}>
    <div className="viewport-title"><div><span className="section-icon">◎</span> {t('nav.explorer')}</div>
      <span>{space.id} <span className="slash">/</span> <span title={t('map.cadence')}>{t('map.tick', { value: space.cadence })}</span></span></div>
    <div className="tools">
      <div className="segment">
        <button aria-pressed={tool === 'pan'} onClick={() => invokeAction('tool.pan')} title={actionHint('tool.pan', keymap)}>↔ {t('map.pan')}</button>
        <button aria-pressed={tool === 'select'} onClick={() => invokeAction('tool.select')} title={actionHint('tool.select', keymap)}>□ {t('map.select')}</button>
        <button aria-label={t('map.fit')} onClick={() => invokeAction('camera.fit.world')} title={actionHint('camera.fit.world', keymap)}>⌗ {t('map.fitShort')}</button>
      </div>
      <button className="tool-button" disabled={!canFocus} aria-pressed={follow}
        onClick={() => invokeAction('camera.follow.entity')} title={actionHint('camera.follow.entity', keymap)}>{t('observation.follow')}</button>
      <button className="tool-button" disabled={!canFocus}
        onClick={() => invokeAction('camera.focus.selection')} title={actionHint('camera.focus.selection', keymap)}>{t('inspector.locate')}</button>
      {!playerOnly && <div className="segment" aria-label={t('map.camera')}>
        <button disabled={!canNavigate || !history?.previous} aria-label={t('map.previous')} title={actionHint('camera.view.previous', keymap)}
          onClick={() => invokeAction('camera.view.previous')}>←</button>
        <button disabled={!canNavigate || !history?.next} aria-label={t('map.next')} title={actionHint('camera.view.next', keymap)}
          onClick={() => invokeAction('camera.view.next')}>→</button>
        <button disabled={!canNavigate} title={actionHint('camera.goto.coordinate', keymap)}
          onClick={() => invokeAction('camera.goto.coordinate')}>{t('map.goto')}</button>
        <button disabled={!canNavigate} title={actionHint('camera.fit.area', keymap)}
          onClick={() => invokeAction('camera.fit.area')}>{t('map.area')}</button>
        <button type="button" aria-haspopup="menu" aria-expanded={Boolean(mapMenu)} disabled={!canNavigate}
          title={actionHint('camera.menu.open', keymap)} onClick={() => invokeAction('camera.menu.open')}>{t('map.actions')}</button>
        <button disabled={!canNavigate} title={actionHint('camera.bookmarks.open', keymap)}
          onClick={() => invokeAction('camera.bookmarks.open')}>{t('map.bookmarks')}</button>
        <button disabled={!canNavigate || !canFocus} title={actionHint('camera.fit.selection', keymap)}
          onClick={() => invokeAction('camera.fit.selection')}>{t('map.fitSelection')}</button>
      </div>}
      {connection.liveSession && <div className="segment perspective">
        <button aria-pressed={!playerOnly} title={t('observation.globalViewHelp')} onClick={() => invokeAction('observation.global')}>{t('observation.globalView')}</button>
        <button aria-pressed={playerOnly} title={t('observation.playerAOIHelp')} disabled={!playerOnly && (detail?.kind !== 'player' || playerControl)}
          onClick={() => invokeAction('observation.playerAOI')}>{t('observation.playerAOI')}</button>
        {!playerOnly && detail?.kind === 'player' && <button aria-pressed={playerTrail}
          onClick={() => invokeAction('layer.livePlayerTrail.toggle')} title={actionHint('layer.livePlayerTrail.toggle', keymap)}>
          {t('map.playerTrail')}
        </button>}
        <button aria-pressed={mapPaused} onClick={() => invokeAction('observation.pauseMap')} title={actionHint('observation.pauseMap', keymap)}>
          {t(mapPaused ? 'observation.resumeMap' : 'observation.pauseMap')}
        </button>
      </div>}
      {(connection.scenario?.playerPerspective || connection.scenario?.commands.includes('move')) && <div className="segment perspective">
        <button aria-pressed={!playerOnly} onClick={() => useWorld.setState({ playerOnly: false })}>{t('map.admin')}</button>
        <button aria-pressed={playerOnly} onClick={() => {
          selectEntity(null)
          if (!playerOnly && connection.scenario?.playerPerspective === 'slg-fog') {
            useWorld.setState({ playerView: null })
          }
          useWorld.setState({ playerOnly: true, follow: false })
        }}>{connection.scenario?.playerPerspective === 'slg-fog' ? t('map.playerFog') : t('observation.playerAOI')}</button>
      </div>}
      {!playerOnly && supportsAutoLOD && <button className="tool-button" aria-pressed={autoLOD}
        onClick={() => onAutoLOD(!autoLOD)}>{t('map.autoLod')}</button>}
      {canReadGhostDensity && <button className="tool-button" aria-pressed={showGhostDensity}
        title={actionHint('layer.ghostDensity.toggle', keymap)}
        onClick={() => invokeAction('layer.ghostDensity.toggle')}>{t('map.ghostDensity')}</button>}
      {canFilterMovers && <button className="tool-button" aria-pressed={movers}
        title={actionHint('layer.spatial.movers.toggle', keymap)}
        onClick={() => invokeAction('layer.spatial.movers.toggle')}>{t('map.moverDensity')}</button>}
      {supportsAutoLOD && autoLOD && !playerOnly && !authority && !movers &&
        <button className="tool-button" disabled={!spatial.aggregate} aria-pressed={spatial.aggregate && localDetail}
          title={spatial.aggregate ? actionHint('layer.spatial.detail.toggle', keymap) : t('map.localDetailHint')}
          onClick={() => invokeAction('layer.spatial.detail.toggle')}>{t('map.localDetail')}</button>}
      {authority && <button className="tool-button" onClick={() => showAuthority('')}>{t('map.clearAuthority')}</button>}
      {!playerOnly && kind && indexedKind && <button className="tool-button" onClick={() => {
        onKind('')
        canvas()?.focus()
      }}>{t('map.clearKind')}</button>}
      {canReadPlayerDensity && <button className="tool-button" aria-pressed={showPlayerDensity}
        title={actionHint('layer.playerObserverDensity.toggle', keymap)}
        onClick={() => invokeAction('layer.playerObserverDensity.toggle')}>{t('map.playerDensity')}</button>}
      {canReadObserverDensity && <button className="tool-button" aria-pressed={showObserverDensity}
        title={actionHint('layer.observerDensity.toggle', keymap)}
        onClick={() => invokeAction('layer.observerDensity.toggle')}>{t('map.debugDensity')}</button>}
      {canReadDensityRegion && (showPlayerDensity || showObserverDensity) && <button className="tool-button" aria-pressed={limitDensityToViewport}
        title={actionHint('layer.observerDensity.viewport.toggle', keymap)}
        onClick={() => invokeAction('layer.observerDensity.viewport.toggle')}>{t('map.limitDensity')}</button>}
      {canReadWorkerLag && <button className="tool-button" aria-pressed={showWorkerLag}
        title={actionHint('layer.workerTickLag.toggle', keymap)}
        onClick={() => invokeAction('layer.workerTickLag.toggle')}>{t('map.workerLag')}</button>}
      {canReadTimerHotspots && <button className="tool-button" aria-pressed={showTimerHotspots}
        title={actionHint('layer.timerHotspots.toggle', keymap)}
        onClick={() => invokeAction('layer.timerHotspots.toggle')}>{t('map.timerHotspots')}</button>}
      {canReadPopulation && (space.cells.length > 1 || connection.spaces.length > 1 || connection.worldSpaceSources || connection.mode !== 'in-process') &&
          <WorldPopulation open={populationOpen} onOpen={setPopulationOpen} {...worldPopulation} space={space} onSpace={onSpace}
            authorized={connection.studioMode === 'production'} />}
      {!playerOnly && <div className="viewport-filters">
        <input aria-label={t('map.kindFilter')} placeholder={t('map.entityType')} value={kind} onChange={(e) => onKind(e.currentTarget.value)}
          list={tileKinds?.length ? 'spatial-tile-kinds' : undefined}
          title={supportsAutoLOD && autoLOD && kind && !indexedKind ? t('map.kindDetail') : undefined} />
        {!!tileKinds?.length && <datalist id="spatial-tile-kinds">
          {tileKinds.map((name) => <option key={name} value={name} />)}
        </datalist>}
        <select aria-label={t('map.cellFilter')} value={cell} onChange={(e) => onCell(e.currentTarget.value)}>
          <option value="">{t('map.allCells')}</option>
          {space.cells.map((tile) => <option key={tile.id} value={tile.id}>{tile.id}</option>)}
        </select>
        {(canExpand || canUseWide) && <select aria-label={t('map.entityLimit')} value={viewportMode}
          onChange={(event) => onViewportMode(event.currentTarget.value as ViewportMode)}>
          <option value="standard">{t('map.entitiesCount', { count: number(standardViewportEntities) })}</option>
          {canExpand && <option value="expanded">{t('map.entitiesCount', { count: number(maxViewportEntities) })}</option>}
          {canUseWide && <option value="wide">{t('map.entitiesCount', { count: number(maxWideViewportEntities) })}</option>}
        </select>}
      </div>}
    </div>
    <div className="map">
      <div ref={host} className="canvas-host" />
      {mapMenu && <div ref={menuRef} className="map-menu" role="menu" aria-label={t('aggregate.mapActions')}
        style={{ left: mapMenu.x, top: mapMenu.y }}
        onBlur={(event) => { if (!event.currentTarget.contains(event.relatedTarget)) closeMapMenu(false) }}
        onKeyDown={(event) => {
          if (event.key === 'Escape') {
            event.preventDefault()
            event.stopPropagation()
            closeMapMenu(true)
          } else if (event.key === 'ArrowUp' || event.key === 'ArrowDown') {
            event.preventDefault()
            const items = [...event.currentTarget.querySelectorAll<HTMLButtonElement>('button:not(:disabled)')]
            const index = items.indexOf(event.target as HTMLButtonElement)
            items[(index + (event.key === 'ArrowDown' ? 1 : items.length - 1)) % items.length]?.focus()
          }
        }}>
        {mapMenu.entity && mapAction('camera.focus.selection', t('aggregate.focusEntity', { id: mapMenu.entity }))}
        {mapAction('camera.menu.center', t('aggregate.centerHere'), !insideBounds(mapMenu.coordinate, space.bounds))}
        {mapAction('camera.fit.world', t('aggregate.fitWorld'))}
        {mapAction('camera.zoom.in', t('aggregate.zoomIn'))}
        {mapAction('camera.zoom.out', t('aggregate.zoomOut'))}
        {mapAction('selection.select.visible', t('aggregate.selectLoaded'), Boolean(unavailableAction('selection.select.visible')))}
        {mapAction('selection.clear', t('aggregate.clear'), !selected)}
      </div>}
      {spatial.aggregate ? <div className={liveWorld ? "map-note live-world-map-note" : "map-note"} role="status">
        {spatial.stale && spatial.page
          ? `${t('shell.stale')} · ${spatial.transition === 'details' ? t('aggregate.loadingDetail') :
            spatial.error ?? t('aggregate.loadingNewWindow')} · ${tileStatus(spatial.page, i18n)}`
          : spatial.error ?? (spatial.page ? tileStatus(spatial.page, i18n) : t('aggregate.loadingAggregates'))}
        {spatial.page && !spatial.stale && (spatial.budgetRejected ? ' · ' + t('aggregate.detailBudget') :
          spatial.densityLimited ? ' · ' + t('aggregate.detailDensity') : '')}
        {spatial.page && spatial.renderLimited && ' · ' + t('aggregate.renderBudget')}
        {spatial.page && spatial.networkLimited && ' · ' + t('aggregate.networkBudget')}
        {spatial.page && (spatial.stale || spatial.page.coverage === 'partial') && <div className="muted">
          {spatial.stale && t('aggregate.priorTile')}
          {spatial.stale && spatial.page.coverage === 'partial' && ' · '}
          {spatial.page.coverage === 'partial' && t('aggregate.unavailableWorker')}
        </div>}
        {liveWorld ? <details className="live-world-aggregate-details">
          <summary>{t('aggregate.observationDetails')}</summary>
          {aggregateDetails}
        </details> : aggregateDetails}
        {spatial.localDetail && <div>{({
          loading: t('aggregate.localLoading'),
          live: partial ? t('aggregate.localPartial') : t('aggregate.localLive'),
          limited: t('aggregate.localLimited'),
          'permission denied': t('aggregate.localDenied'),
          disconnected: t('aggregate.localDisconnected'),
        })[spatial.localDetail]}</div>}
      </div> : density.active ? <div className="map-density-note chunk-density-note" role="status">
        {density.sample ? <>{density.sample.storageRevision ? t('aggregate.chunkCommit') : t('aggregate.chunkRuntime')} · {t('aggregate.chunkCount', { count: number(density.sample.chunks.length) })} ·{' '}
          <time dateTime={density.sample.sampledAt}>{new Date(density.sample.sampledAt).toLocaleTimeString(locale)}</time></> :
          density.failure ? t('aggregate.viewportDensity') + ' · ' + density.failure : t('aggregate.chunkLoading')}
      </div> : <div className="map-density-note">{t('aggregate.viewportZoom')}</div>}
      <div className="map-density-panels">
      {canReadPlayerDensity && showPlayerDensity && <aside className="ghost-density player-observer-density" aria-label={t('aggregate.playerDensity')}>
        {playerDensitySources.length > 1 ? <label>{t('aggregate.playerDensitySource')}
          <select value={playerDensitySource?.id} onChange={(event) => setPlayerDensitySourceID(event.target.value)}>
            {playerDensitySources.map((source) => <option key={source.id} value={source.id}>{source.id}</option>)}
          </select>
        </label> : playerDensitySource && <p>{t('aggregate.sampleSource', { name: playerDensitySource.id })}</p>}
        {playerDensity.error ? <p role="alert">{playerDensity.error}</p> :
          playerDensity.sample ? <>
            <p role="status">{t('aggregate.playerCentersCount', { count: playerDensity.sample.centers.total, open: playerDensity.sample.openSessions })}</p>
            {playerDensity.sample.centers.region && <p>{t('aggregate.outsideViewport', { count: playerDensity.sample.centers.region.outside })}</p>}
            {limitDensityToViewport && !playerRegionSupported && <p>{t('aggregate.fullSpace')}</p>}
            {playerDensity.sample.unobservedSessions !== '0' && <p>{t('aggregate.noCenter', { count: playerDensity.sample.unobservedSessions })}</p>}
            {playerDensity.sample.centers.unassigned !== '0' && <p>{t('aggregate.outsideSpace', { count: playerDensity.sample.centers.unassigned })}</p>}
            <dl aria-label={t('aggregate.playerCentersByCell')}>
              {playerDensity.sample.centers.cells.filter(({ count }) => count !== '0')
                .map(({ cellId, count }) => <div key={cellId}><dt>{cellId}</dt><dd>{count}</dd></div>)}
            </dl>
            {playerDensity.sample.centers.oldestSampleAt && <p>{t('aggregate.oldestCenter')}{' '}
              <time dateTime={playerDensity.sample.centers.oldestSampleAt}>
                {new Date(playerDensity.sample.centers.oldestSampleAt).toLocaleTimeString(locale)}</time></p>}
          </> : <p role="status">{t('aggregate.readingPlayerCenters')}</p>}
      </aside>}
      {canReadObserverDensity && showObserverDensity && <aside className="ghost-density observer-density" aria-label={t('aggregate.debugDensity')}>
        {densitySources.length > 1 ? <label>{t('aggregate.debugDensitySource')}
          <select value={densitySource?.id} onChange={(event) => setDensitySourceID(event.target.value)}>
            {densitySources.map((source) => <option key={source.id} value={source.id}>{source.id}</option>)}
          </select>
        </label> : densitySource && <p>{t('aggregate.sampleSource', { name: densitySource.id })}</p>}
        {observerDensityFailure ? <p role="alert">{observerDensityFailure}</p> :
          observerDensity ? <><p role="status">{t('aggregate.enabledDebugObservers', { count: observerDensity.density.total })}
            {observerDensity.density.unassigned !== '0' && ' · ' + t('aggregate.outsideSpace', { count: observerDensity.density.unassigned })}</p>
            {observerDensity.density.region && <p>{t('aggregate.outsideViewport', { count: observerDensity.density.region.outside })}</p>}
            {limitDensityToViewport && !debugRegionSupported && <p>{t('aggregate.fullSpace')}</p>}
            {observerDensity.density.oldestSampleAt && <p>{t('aggregate.oldestCenter')} <time dateTime={observerDensity.density.oldestSampleAt}>
              {new Date(observerDensity.density.oldestSampleAt).toLocaleTimeString(locale)}</time></p>}</> :
          <p role="status">{t('aggregate.readingDebugCenters')}</p>}
      </aside>}
      {canReadWorkerLag && showWorkerLag && <aside className="ghost-density worker-tick-lag" aria-label={t('aggregate.workerLag')}>
        <p>{t('aggregate.lagOwnership')}</p>
        {workerLag.error ? <p role="alert">{workerLag.error}</p> :
          workerLag.series ? <ul>{workerLag.series.workers.map(({ id, sample }) =>
            <li key={id} data-worker={id}>{id} · {sample ?
              <><span data-tick-lag-seconds={sample.seconds}>{(sample.seconds * 1000).toFixed(3)} ms</span>
                {' · '}<time dateTime={sample.sampledAt}>{new Date(sample.sampledAt).toLocaleTimeString(locale)}</time></> :
              t('aggregate.noSample')}</li>)}</ul> :
          <p role="status">{t('aggregate.readingLag')}</p>}
      </aside>}
      {canReadTimerHotspots && showTimerHotspots && <aside className="ghost-density timer-hotspots" aria-label={t('aggregate.timers')}>
        {worldPopulation.failure ? <p role="alert">{worldPopulation.failure}</p> :
          !worldPopulation.overview ? <p role="status">{t('aggregate.readingTimers')}</p> :
          timerCount === undefined ? <p role="status">{t('aggregate.noTimers')}</p> :
          <p role="status">{t(freshTimers?.persistentTimers ? 'aggregate.committedTimers' : 'aggregate.positionedTimers', { count: number(BigInt(timerCount)) })}</p>}
      </aside>}
      {canReadGhostDensity && showGhostDensity && <aside className="ghost-density" aria-label={t('aggregate.boundaryGhostDensity')}>
        {ghostRegionError ? <p role="alert">{ghostRegionError}</p> : ghostRegions ? <>
          <div>{t('aggregate.ghostStrips')}</div>
          <ul>{ghostRegions.regions.map((region) => <li key={region.replicaWorker + '/' + region.sourceCell}>
            {region.replicaWorker} ← {region.supplierWorker} / {region.sourceCell} · {region.replicaCount === undefined
              ? t('common.unavailable') : t(region.replicaCount === '1' ? 'aggregate.replica' : 'aggregate.replicas', { count: number(BigInt(region.replicaCount)) })}
          </li>)}</ul>
          {ghostRegions.sources.some((source) => source.status !== 'complete') && <div>{t('aggregate.partialSource')}</div>}
        </> : <div>{t('aggregate.readingStrips')}</div>}
      </aside>}
      </div>
      {renderPending && <div className="map-note" role="status">{t('map.loading')}</div>}
      {renderError && <div className="map-note warning" role="alert">{renderError}</div>}
      {error && !renderError && !spatial.aggregate && <div className="map-note warning" role="status">{error}</div>}
      {status === 'live' && count === 0 && !playerOnly && !spatial.aggregate && <div className="map-note">{t('map.emptyViewport')}</div>}
      {partial && !playerOnly && !spatial.aggregate && <div className="map-note warning">{t('map.partialViewport')}</div>}
      {!playerOnly && <WorldOverview space={space} enabled={canNavigate}
        center={(point) => { if (camera?.center(point)) canvas()?.focus() }}
        openCoordinates={() => invokeAction('camera.goto.coordinate')} />}
      {playerOnly && connection.scenario?.playerPerspective === 'slg-fog' &&
        <p className="map-note">{t('map.outsideObservation')}</p>}
      {(showBoundaryGhosts || showAOI && (playerExclusions || hasPlayerGeometry || playerOnly && connection.scenario?.playerPerspective !== 'slg-fog')) &&
        <p className="map-note">
          {showAOI && hasPlayerGeometry && t('map.sampledAnchor')}
          {showAOI && hasPlayerGeometry && (playerOnly || showBoundaryGhosts) && <br />}
          {showAOI && playerOnly && t('map.aoiChanges')}
          {showBoundaryGhosts && t('map.boundaryGhost')}
          {showAOI && playerExclusions && <>
            {(hasPlayerGeometry || showBoundaryGhosts) && <br />}
            <span data-testid="map-player-observer-exclusions">
              {t('map.excluded', { region: playerExclusions.outsideEffectiveRegion, policy: playerExclusions.visibilityPolicy, limit: playerExclusions.entityLimit })}
            </span>
          </>}
        </p>}
      {selectionCount > 1 && <span className="selection-count">{t('map.selection', { count: number(selectionCount) })}</span>}
    </div>
    <div ref={readout} hidden={playerOnly || !camera} className="map-coordinates" role="group" aria-label={t('map.coordinateLabel')}>
      <div>{t('map.cameraReadout')} <span data-coordinate-value data-testid="map-camera-center">—</span></div>
      <div>{t('map.cursor')} <span data-coordinate-value data-testid="map-cursor-coordinate">—</span></div>
      <div>{t('map.zoom')} <span data-coordinate-value data-testid="map-camera-zoom">—</span></div>
    </div>
    {camera && cameraDialog === 'bookmarks' &&
      <CameraBookmarks scope={cameraBookmarkScope(connection, space.id)} bounds={space.bounds} camera={camera} close={closeCameraDialog} />}
    {camera && cameraDialog === 'area' && <FitArea key={scope(connection, space).toString() + space.topologyVersion}
      connection={connection} space={space} activeCell={cell} camera={camera} close={closeCameraDialog} />}
    {camera && cameraDialog === 'coordinate' && <StudioDialog title={t('map.coordinateDialog')} close={closeCameraDialog}>
      <form className="coordinate-form" onSubmit={(event) => {
        event.preventDefault()
        const data = new FormData(event.currentTarget)
        const X = Number(data.get('X')), Y = Number(data.get('Y'))
        if (camera.center({ X, Y })) closeCameraDialog()
      }}>
        <label>{t('map.xCoordinate')}<input data-dialog-focus name="X" type="number" step="any" min={space.bounds.Min.X} max={space.bounds.Max.X} required /></label>
        <label>{t('map.yCoordinate')}<input name="Y" type="number" step="any" min={space.bounds.Min.Y} max={space.bounds.Max.Y} required /></label>
        <button type="submit">{t('map.center')}</button>
      </form>
    </StudioDialog>}
  </section>
}

export function EntityList({ playerOnly, wide }: { playerOnly: boolean; wide: boolean }) {
  const { t, number } = useI18n()
  const [page, setPage] = useState(0)
  const entities = useWorld((s) => s.entities)
  const player = useWorld((s) => s.playerView)
  const selected = useWorld((s) => s.selected)
  if (playerOnly) return <section className="sidebar-section">
    <h2>{t('map.playerVisibility')}</h2>
    {player?.visible.map((e) => <div className="scene-row" key={e.id}><i />{e.kind}<small>#{e.id}</small></div>)}
    {player?.visible.length === 0 && <p className="muted">{t('map.noVisible')}</p>}
  </section>
  const pageSize = 128
  const lastPage = Math.max(0, Math.ceil(entities.size / pageSize) - 1)
  const visiblePage = Math.min(page, lastPage)
  const items = Array.from(entities.values())
  const rows = wide ? items.slice(visiblePage * pageSize, (visiblePage + 1) * pageSize) : items
  return <section className="sidebar-section scene-list">
    <h2>{t('map.entities')} <span>{number(entities.size)}</span></h2>
    {wide && lastPage > 0 && <div className="play-controls" aria-label={t('map.entityPages')}>
      <button disabled={!visiblePage} onClick={() => setPage(visiblePage - 1)}>{t('map.previousPage')}</button>
      <span>{visiblePage + 1} / {lastPage + 1}</span>
      <button disabled={visiblePage === lastPage} onClick={() => setPage(visiblePage + 1)}>{t('map.nextPage')}</button>
    </div>}
    {rows.map((e) => <button className="scene-row" key={e.id} aria-pressed={e.id === selected}
      onClick={() => selectEntity(e.id)}><i data-kind={e.kind} />{e.kind}<small>#{e.id}</small></button>)}
  </section>
}
