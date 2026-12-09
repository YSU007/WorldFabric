import { useWorldPopulation } from './WorldPopulation'
import { recordReactCommit } from './renderMetrics'
import { localDetailWindow, preferInitialTiles, useSpatialObservation, useSpatialPresentation, viewportPopulationBound, type SpatialPresentation } from './spatialObservation'
import { actionHint, attachStudioInput, invokeAction, useActionGroup, useKeymap } from './interaction'
import { StudioCommands, StudioDialog } from './StudioCommands'
import { LiveWorldLauncher, useLiveWorld, useLiveWorldControls, type LiveWorldSession } from './LiveWorldLauncher'
import { LiveWorldSummary } from './LiveWorldSummary'
import { LivePlayerAOI, useLivePlayerAOI } from './LivePlayerAOI'
import { lazy, Profiler, Suspense, useEffect, useMemo, useRef, useState, type CSSProperties, type RefObject } from 'react'
import { createRoot } from 'react-dom/client'
import { useConnection, useViewportStream, type ConnectionIssue } from './connection'
import { EntityList, Explorer, LayerPanel, supportedLayers } from './Explorer'
import { Inspector } from './Inspector'
import { Playground, useScenarioObservation } from './Playground'
import { tileMoverLabels, APIError, connectionsSchema, standardViewportEntities, isPermissionDenied, request, scope } from './protocol'
import type { Connected, ManagementConnections, Space, ViewportMode } from './protocol'
import { resetWorld, selectEntity, useWorld } from './store'
import { Replay } from './Replay'
import { clearRecordingOutside } from './recording'
import { TestLab } from './TestLab'
import { Timeline, type EventFocus, type EventGenerations } from './Timeline'
import { TraceExplorer, type TraceSearch } from './TraceExplorer'
import { ClusterExplorer } from './ClusterExplorer'
import { ChaosLab, LiveWorldRecovery } from './ChaosLab'
import { LiveWorldLoad, LoadLab } from './LoadLab'
import { MeshLoadLab } from './MeshLoadLab'
import { Administration } from './Administration'
import './styles.css'

const Diagnostics = lazy(() => import('./Diagnostics'))
type Panel = 'events' | 'playground' | 'diagnostics' | 'topology' | 'tests' | 'replay' | 'trace' |
  'chaos' | 'worker-recovery' | 'load' | 'large-world' | 'administration'

function Studio() {
  useEffect(() => {
    const abort = new AbortController()
    attachStudioInput(document, abort.signal)
    return () => abort.abort()
  }, [])
  const [target, setTarget] = useState('')
  const eventGenerations = useRef<EventGenerations>(undefined)
  const { connection, issue, refresh } = useConnection(target)
  const [liveControls, setLiveControls] = useState(false)
  const live = useLiveWorld(connection?.liveWorld === true)
  const liveSession = live.directory?.session
  const liveCommands = useLiveWorldControls(Boolean(connection?.liveWorld), liveSession, refresh)
  const [selectedSpace, setSpace] = useState('')
  const [panel, setPanel] = useState<Panel>('events')
  const [sources, setSources] = useState<ManagementConnections>([])
  const [sourcesError, setSourcesError] = useState('')
  const [sourcesLoading, setSourcesLoading] = useState(true)
  const [directoryAttempt, setDirectoryAttempt] = useState(0)
  const production = connection?.studioMode === 'production' || sources.length > 0
  const active = connection?.apiVersion && (!target || connection.connectionId === target) ? connection : undefined
  const space = active?.spaces.find((s) => s.id === selectedSpace) ?? active?.spaces[0]
  const key = active && space ? scope(active, space).toString() : ''
  const scopeDenied = issue?.status === 'permission denied' || issue?.status === 'unsupported'
  const logicalLive = active?.liveSession && space ? JSON.stringify([active.liveSession, active.worldId, space.id]) : ''
  const earlierLive = useRef('')
  useEffect(() => {
    const state = useWorld.getState()
    const keepNavigation = !scopeDenied && Boolean(logicalLive) && earlierLive.current === logicalLive
    resetWorld(active?.instanceId ?? '', keepNavigation ? {
      selected: state.selected, selection: state.selection, follow: state.follow, playerOnly: state.playerOnly, viewCamera: state.viewCamera,
    } : undefined)
    earlierLive.current = scopeDenied ? '' : logicalLive
    if (scopeDenied) eventGenerations.current = undefined
  }, [key, active?.instanceId, scopeDenied, logicalLive])
  useEffect(() => {
    if (production) clearRecordingOutside(key || undefined)
  }, [key, production])
  useEffect(() => {
    const abort = new AbortController()
    void request('/connections', connectionsSchema, { signal: abort.signal }).then(
      (rows) => { if (!abort.signal.aborted) setSources(rows) },
      (failure: unknown) => {
        if (abort.signal.aborted) return
        if (isPermissionDenied(failure) || failure instanceof APIError && failure.code === 'unsupported') setSources([])
        setSourcesError(failure instanceof Error ? failure.message : 'Connection list unavailable.')
      },
    ).finally(() => { if (!abort.signal.aborted) setSourcesLoading(false) })
    return () => abort.abort()
  }, [directoryAttempt])
  function retryDirectory() {
    setSourcesError('')
    setSourcesLoading(true)
    setDirectoryAttempt((attempt) => attempt + 1)
  }
  function selectConnection(id: string, space = '') {
    eventGenerations.current = undefined
    resetWorld('')
    setSpace(space)
    setPanel('events')
    setTarget(id)
  }
  function selectWorldSpace(id: string, source?: string) {
    if (source && source !== active?.connectionId) selectConnection(source, id)
    else setSpace(id)
  }
  useActionGroup({ handlers: {
    'session.live-world.open': {
      run: () => setLiveControls(true),
      unavailable: () => !production && connection?.studioMode === 'sandbox'
        ? undefined : 'Requires an isolated local Sandbox.',
    },
  } })
  const keymap = useKeymap()
  const launcher = <LiveWorldLauncher directory={live.directory} error={liveCommands.error || live.error} controlBusy={liveCommands.busy}
    onStart={(session) => {
      if (live.directory) live.setDirectory({ ...live.directory, session })
      setLiveControls(false)
      setPanel('events')
    }}
    onConnectionChange={refresh} />
  const unavailableTitle = issue?.status === 'permission denied' ? 'Permission denied' :
    issue?.status === 'unsupported' ? 'Unsupported management connection' :
      !connection && !issue ? 'Connecting to management' : 'No active world'
  return <main className="studio">
    <TopBar active={active} space={space} mode={production ? 'production' : connection?.studioMode} issue={issue}
      sources={sources} sourcesError={sourcesError} sourcesLoading={production && sourcesLoading}
      retryDirectory={retryDirectory} target={target || active?.connectionId || sources[0]?.id || ''}
      selectConnection={selectConnection} selectSpace={setSpace}
      liveWorld={connection?.liveWorld} liveState={liveSession?.state} openLiveTitle={actionHint('session.live-world.open', keymap)} />
    {!liveControls && active && liveCommands.error && <p className="warning" role="alert">{liveCommands.error}</p>}
    {liveControls && !production && connection?.studioMode === 'sandbox' && (!connection.liveWorld || active) &&
      <StudioDialog title="Live World Sandbox" close={() => setLiveControls(false)}>
        {connection.liveWorld ? launcher : <p>Managed Runtime binaries are unavailable. Install etcd on PATH and launch Studio with <code>make studio</code>.</p>}
      </StudioDialog>}
    {active && space ? <Workspace key={logicalLive || key} connection={active} space={space} onSpace={selectWorldSpace} panel={panel} setPanel={setPanel} refresh={refresh} eventGenerations={eventGenerations}
      liveSession={liveSession && active.liveSession === liveSession.id ? liveSession : undefined} /> :
      <div className={connection?.liveWorld ? 'disconnected live-world-entry' : 'disconnected'}>
        {connection?.liveWorld ? launcher : <section><div className="connection-icon">◎</div><h1>{unavailableTitle}</h1>
          {issue && <p className="warning" role="alert">{issue.message}</p>}
          {!production && connection?.studioMode !== 'sandbox' && <p>Start a compatible Runtime and configure the Studio Server with its management endpoint.</p>}
          <button onClick={refresh}>Refresh connection</button>
        </section>}
        {connection?.studioMode === 'sandbox' && <Playground mode="sandbox" onChange={refresh} />}
        {!!connection?.experiments?.length && <ChaosLab experiments={connection.experiments} />}
        {connection?.meshLoad && <MeshLoadLab />}
      </div>}
  </main>
}

function TopBar({ active, space, mode, issue, sources, sourcesError, sourcesLoading, retryDirectory, target, selectConnection, selectSpace, liveWorld, liveState, openLiveTitle }: {
  active?: Connected; space?: Space; mode?: string; issue?: ConnectionIssue; sources: ManagementConnections; sourcesError: string;
  sourcesLoading: boolean; retryDirectory: () => void; target: string; selectConnection: (id: string) => void; selectSpace: (id: string) => void
  liveWorld?: boolean; liveState?: string; openLiveTitle: string
}) {
  const status = useWorld((s) => s.spatialStatus ?? s.status)
  const playerAOI = useWorld((s) => s.playerOnly ? s.playerView ? 'live' : 'waiting' : '')
  const partial = useWorld((s) => s.spatialStatus === 'live' && s.spatialTiles?.coverage === 'partial' &&
    s.spatialTiles.instanceId === active?.instanceId && s.spatialTiles.spaceId === space?.id)
  const label = issue?.status === 'permission denied' ? 'Permission denied' :
    issue?.status === 'unsupported' ? 'Unsupported connection' : issue?.status === 'error' ? 'Connection error' :
    issue ? 'Disconnected' : !active ? 'Waiting for world' : active.liveSession && playerAOI ?
      playerAOI === 'live' ? 'Player AOI live' : 'Waiting for Player AOI' : partial ? 'Partial coverage' : status === 'live' ? 'Live connection' :
    status === 'stale' ? 'Stale aggregates' : status === 'error' ? 'Stream error' : status.charAt(0).toUpperCase() + status.slice(1)
  return <header className="topbar">
    <div className="brand"><div className="brand-mark" aria-hidden="true"><i /><i /><i /><i /></div>
      <h1>WorldFabric <span>Studio</span></h1></div>
    <div className="context">
      {!!sources.length && <select aria-label="Management connection" value={target}
        onChange={(event) => selectConnection(event.currentTarget.value)}>
        {sources.map((source) => <option key={source.id} value={source.id}>{source.label}</option>)}
      </select>}
      {sourcesLoading && <span role="status">Loading management connections</span>}
      {sourcesError && <>
        <span className="warning" role="alert">{sourcesError}</span>
        <button onClick={retryDirectory}>Retry management connections</button>
      </>}
      <span className="context-label">WORLD</span><b>{active?.worldId ?? '—'}</b>
      <span className="context-label">SPACE</span>
      {active ? <select aria-label="Active space" value={space?.id} onChange={(e) => selectSpace(e.currentTarget.value)}>
        {active.spaces.map((candidate) => <option key={candidate.id}>{candidate.id}</option>)}
      </select> : <b>—</b>}
      <span className="mode">{mode ?? 'Development'}</span>
    </div>
    {mode === 'sandbox' && (!liveWorld || active) && <button type="button" title={openLiveTitle} onClick={() => invokeAction('session.live-world.open')}>
      {liveWorld ? (liveState === 'running' ? 'Live World · Running' : 'Live World') : 'Live World setup'}
    </button>}
    <StudioCommands />
    <div className="connection-status" role="status"><i className={partial ? 'dot partial' : (status === 'live' || active?.liveSession && playerAOI === 'live') && !issue ? 'dot live' : 'dot'} />{label}</div>
  </header>
}

function ResizePanel({ name, controlled, orientation, value, min, max, step, onChange, pixelsPerUnit = 1 }: {
  name: string; controlled: string; orientation: 'horizontal' | 'vertical'
  value: number; min: number; max: number; step: number; onChange: (value: number) => void
  pixelsPerUnit?: number | (() => number)
}) {
  const drag = useRef<{ position: number; value: number; scale: number }>(undefined)
  const horizontal = orientation === 'horizontal'
  function setSize(size: number) {
    onChange(Math.max(min, Math.min(max, Math.round(size))))
  }
  return <div className={`resize-handle resize-${orientation}`} role="separator"
    aria-label={name} aria-orientation={orientation} aria-controls={controlled}
    aria-valuemin={min} aria-valuemax={max} aria-valuenow={value} tabIndex={0}
    onKeyDown={(event) => {
      switch (event.key) {
        case horizontal ? 'ArrowUp' : 'ArrowLeft': setSize(value + step); break
        case horizontal ? 'ArrowDown' : 'ArrowRight': setSize(value - step); break
        case 'Home': setSize(min); break
        case 'End': setSize(max); break
        default: return
      }
      event.preventDefault()
    }}
    onPointerDown={(event) => {
      if (event.button !== 0 || !event.isPrimary) return
      const scale = typeof pixelsPerUnit === 'function' ? pixelsPerUnit() : pixelsPerUnit
      if (scale <= 0) return
      drag.current = { position: horizontal ? event.clientY : event.clientX, value, scale }
      event.currentTarget.setPointerCapture(event.pointerId)
    }}
    onPointerMove={(event) => {
      if (!drag.current || !event.currentTarget.hasPointerCapture(event.pointerId)) return
      const position = horizontal ? event.clientY : event.clientX
      setSize(drag.current.value + (drag.current.position - position) / drag.current.scale)
    }}
    onLostPointerCapture={() => { drag.current = undefined }} />
}

function Workspace({ connection, space, onSpace, panel, setPanel, refresh, eventGenerations, liveSession }: {
  connection: Connected; space: Space; onSpace: (id: string, source?: string) => void; panel: Panel; setPanel: (value: Panel) => void; refresh: () => void
  eventGenerations: RefObject<EventGenerations | undefined>; liveSession?: LiveWorldSession
}) {
  const [kind, setKind] = useState('')
  const [cell, setCell] = useState('')
  const [worker, setWorker] = useState('')
  const [requestedAuthority, setAuthority] = useState('')
  const [requestedMovers, setMovers] = useState(false)
  const [viewportMode, setViewportMode] = useState<ViewportMode>('standard')
  const [lodPreference, setAutoLOD] = useState<boolean>()
  const autoLOD = lodPreference ?? (Boolean(connection.liveSession) || preferInitialTiles(space))
  const [showLocalDetail, setLocalDetail] = useState(false)
  const workspace = useRef<HTMLDivElement>(null)
  const statusCursor = useRef<HTMLSpanElement>(null)
  const [inspectorWidth, setInspectorWidth] = useState(300)
  const [dockShare, setDockShare] = useState(25)
  const [trace, setTrace] = useState<TraceSearch>({ by: 'trace', id: '' })
  const [eventFocus, setEventFocus] = useState<EventFocus>({ value: '', field: '' })
  const [profilerWorker, setProfilerWorker] = useState('')
  const [topologyNode, setTopologyNode] = useState('')
  const canInspectTopology = connection.studioMode !== 'production' || connection.queries.includes('cluster-topology')
  const canTrace = connection.queries.includes('trace-query')
  const canReadTopology = connection.queries.includes('cluster-topology')
  const hasEntities = space.layers.includes('entities')
  const canExpandViewport = hasEntities && connection.queries.includes('expanded-viewport')
  const canUseWideViewport = hasEntities && connection.queries.includes('wide-viewport')
  const availableViewportMode = (viewportMode === 'wide' && canUseWideViewport) ||
    (viewportMode === 'expanded' && canExpandViewport) ? viewportMode : 'standard'
  function inspectTrace(by: TraceSearch['by'], id: string, observer?: TraceSearch['observer']) {
    setTrace({ by, id, observer })
    setPanel('trace')
  }
  function showEvents(value = '', field: EventFocus['field'] = '', source?: EventFocus['source']) {
    setEventFocus({ value, field, source })
    setPanel('events')
  }
  function showNode(id: string) {
    setTopologyNode(id)
    setPanel('topology')
  }
  const playerOnly = useWorld((s) => s.playerOnly)
  const liveAOIObservation = useLivePlayerAOI(connection, space)
  const selectedPlayer = useWorld((state) => state.detail?.kind === 'player' ? state.selected : null)
  const selectedPanel = playerOnly && panel !== 'playground' ? 'playground' : panel
  const [worldPopulationRequested, requestWorldPopulation] = useState(false)
  const worldPopulation = useWorldPopulation(connection, space, (worldPopulationRequested || Boolean(connection.liveSession)) && !playerOnly)
  const worldSpaces = connection.worldSpaceSources?.length ?? connection.spaces.length
  const observationMeter = useMemo(() => {
    let bytes = 0
    let draws = 0
    return {
      add: (receivedBytes: number) => { bytes += receivedBytes },
      draw: () => { draws++ },
      read: () => ({ bytes, draws }),
    }
  }, [connection.connectionId, connection.instanceId, connection.worldId, space.id, playerOnly])
  const committedTiles = !worker && connection.queries.includes('committed-spatial-tiles')
  const tileWorker = committedTiles ? undefined : worker || connection.workerId
  const supportsAutoLOD = !!space.spatialTileDepth && (committedTiles || (tileWorker
    ? connection.queries.includes('worker-spatial-tiles')
    : connection.queries.includes('spatial-tiles')))
  const layers = supportedLayers(connection, space, supportsAutoLOD)
  const tileKinds = committedTiles
    ? connection.queries.includes('committed-spatial-tile-kinds') ? space.committedSpatialTileKinds : undefined
    : !tileWorker && connection.queries.includes('spatial-tile-kinds') ? space.spatialTileKinds : undefined
  const indexedKind = Boolean(kind && tileKinds?.includes(kind))
  const canFilterAuthority = supportsAutoLOD && committedTiles && !playerOnly && !kind && !cell &&
    connection.queries.includes('committed-authority-spatial-tiles')
  const authority = canFilterAuthority && autoLOD ? requestedAuthority : ''
  useEffect(() => {
    if (!canFilterAuthority || !autoLOD) setAuthority('')
  }, [canFilterAuthority, autoLOD])
  const moverPopulation = committedTiles
    ? connection.queries.includes('committed-spatial-tile-plan-movers') ? 'committed-position-movers'
      : connection.queries.includes('committed-spatial-tile-movers') ? 'committed-movers' : undefined
    : space.spatialTileMovers && connection.queries.includes('spatial-tile-movers') ? 'scheduled-movers'
      : space.spatialTilePlanMovers && connection.queries.includes('spatial-tile-plan-movers') ? 'scheduled-position-movers' : undefined
  const canFilterMovers = supportsAutoLOD && autoLOD && Boolean(moverPopulation) && !playerOnly && !kind && !cell && !authority
  const movers = Boolean(canFilterMovers && requestedMovers)
  useEffect(() => {
    if (!canFilterMovers) setMovers(false)
  }, [canFilterMovers])
  const observation = useSpatialObservation(connection, space, supportsAutoLOD && autoLOD && !playerOnly && (!kind || indexedKind) && !cell,
    availableViewportMode, observationMeter.add, tileWorker, committedTiles, kind, authority, movers ? moverPopulation : undefined)
  const mixed = !authority && !movers && showLocalDetail && observation.aggregate
  const localBounds = useMemo(() => localDetailWindow(observation.viewport ?? space.bounds, space.bounds, space.chunkSize),
    [observation.viewport, space.bounds, space.chunkSize])
  const population = mixed && localBounds && observation.page ? viewportPopulationBound(observation.page, localBounds) : undefined
  const admitted = population !== undefined && population <= BigInt(standardViewportEntities)
  const { ready: detailReady, ...viewportStream } = useViewportStream(connection, space, kind, cell, worker,
    !playerOnly && (!observation.aggregate || admitted), availableViewportMode, admitted ? localBounds : undefined, observationMeter.add)
  const detailStatus = useWorld((state) => state.status)
  const localState: SpatialPresentation['localDetail'] = !mixed ? undefined : !observation.page ? 'loading' :
    !admitted ? 'limited' : detailStatus === 'permission denied' ? 'permission denied' :
    detailReady && detailStatus === 'live' ? 'live' : detailStatus === 'reconnecting' || detailStatus === 'error' ? 'disconnected' : 'loading'
  const spatial = useSpatialPresentation(observation, detailReady, detailReady && detailStatus === 'live', localBounds, localState)
  const pauseScenarioObservation = useScenarioObservation(connection.scenario)
  const keymap = useKeymap()
  const restricted = 'Leave Player view first.'
  const sandboxOnly = 'Requires a Sandbox connection.'
  useActionGroup({ handlers: {
    'layer.spatial.movers.toggle': { run: () => setMovers((active) => !active),
      unavailable: () => canFilterMovers ? undefined : 'Requires a Runtime mover index and an unfiltered Auto LOD view.' },
    'layer.spatial.detail.toggle': { run: () => setLocalDetail((enabled) => !enabled),
      unavailable: () => playerOnly ? restricted : authority || movers ? 'Clear the specialized aggregate view to open details.' :
        !observation.aggregate ? 'Requires an active aggregate view.' : undefined },
    'workspace.events.open': { run: () => showEvents(), unavailable: () => playerOnly ? restricted : undefined },
    'workspace.trace.open': { run: () => setPanel('trace'), unavailable: () => playerOnly ? restricted : !canTrace ? 'Runtime trace retention is unavailable.' : undefined },
    'workspace.playground.open': { run: () => setPanel('playground'), unavailable: () => connection.studioMode !== 'sandbox' ? sandboxOnly : undefined },
    'workspace.diagnostics.open': { run: () => { setProfilerWorker(''); setPanel('diagnostics') },
      unavailable: () => playerOnly ? restricted : !connection.diagnostics.length ? 'Runtime diagnostics are unavailable.' : undefined },
    'workspace.topology.open': { run: () => showNode(''), unavailable: () => playerOnly ? restricted : !canInspectTopology ? 'Topology access is unavailable.' : undefined },
    'workspace.tests.open': { run: () => setPanel('tests'), unavailable: () => playerOnly ? restricted : connection.studioMode !== 'sandbox' ? sandboxOnly : undefined },
    'workspace.load.open': { run: () => { if (selectedPanel !== 'large-world') setPanel('load') },
      unavailable: () => playerOnly ? restricted : connection.studioMode !== 'sandbox' ? sandboxOnly : undefined },
    'workspace.chaos.open': { run: () => { if (selectedPanel !== 'worker-recovery') setPanel('chaos') },
      unavailable: () => playerOnly ? restricted : !connection.liveSession && !connection.experiments?.length ? 'No authorized experiments.' : undefined },
    'workspace.replay.open': { run: () => setPanel('replay'), unavailable: () => playerOnly ? restricted : undefined },
    'workspace.administration.open': { run: () => setPanel('administration'),
      unavailable: () => playerOnly ? restricted : connection.studioMode !== 'production' ? 'Requires a Production connection.' : undefined },
  } })
  return <>
    <div className="workspace" ref={workspace} style={{
      '--inspector-width': `${inspectorWidth}px`, '--dock-share': dockShare / 100,
    } as CSSProperties}>
      <aside className="sidebar" aria-label="Workspace navigation">
        <div className="sidebar-section"><h2>WORKSPACE</h2>
          <button className="nav-item active" disabled={playerOnly} onClick={() => invokeAction('workspace.events.open')} title={actionHint('workspace.events.open', keymap)}><span>◎</span> World Explorer</button>
          <button className="nav-item" disabled={connection.studioMode !== 'sandbox' || Boolean(connection.liveSession)} aria-pressed={panel === 'playground'}
            onClick={() => invokeAction('workspace.playground.open')} title={actionHint('workspace.playground.open', keymap)}><span>◇</span> Playground</button>
          <button className="nav-item" disabled={playerOnly || !connection.diagnostics.length}
            aria-pressed={panel === 'diagnostics'} onClick={() => invokeAction('workspace.diagnostics.open')} title={actionHint('workspace.diagnostics.open', keymap)}><span>≋</span> Profiler</button>
          <button className="nav-item" disabled={playerOnly || !canInspectTopology} aria-pressed={panel === 'topology'}
            onClick={() => invokeAction('workspace.topology.open')} title={actionHint('workspace.topology.open', keymap)}><span>⧉</span> Cluster Explorer</button>
          {connection.studioMode === 'production' && <button className="nav-item" aria-pressed={panel === 'administration'}
            onClick={() => invokeAction('workspace.administration.open')} title={actionHint('workspace.administration.open', keymap)}><span>⊞</span> World Administration</button>}
        </div>
        {!playerOnly && connection.liveSession && <LiveWorldSummary connection={connection} space={space} session={liveSession}
          overview={worldPopulation.overview} stale={Boolean(worldPopulation.failure)} />}
        {!playerOnly && <LayerPanel layers={layers} />}
        {!spatial.aggregate && <EntityList playerOnly={playerOnly} wide={availableViewportMode === 'wide'} />}
      </aside>
      <Explorer statusCursor={statusCursor} recordMapDraw={observationMeter.draw} worldPopulation={worldPopulation} requestWorldPopulation={requestWorldPopulation} connection={connection} space={space} onSpace={onSpace} kind={kind} tileKinds={tileKinds} indexedKind={indexedKind} cell={cell} onKind={setKind} onCell={setCell}
        viewportMode={availableViewportMode} onViewportMode={setViewportMode} canExpand={canExpandViewport} canUseWide={canUseWideViewport}
        supportsAutoLOD={supportsAutoLOD} autoLOD={autoLOD} onAutoLOD={setAutoLOD} spatial={spatial} localDetail={showLocalDetail}
        canFilterMovers={Boolean(canFilterMovers)} movers={movers} authority={authority} onAuthority={canFilterAuthority ? setAuthority : undefined} />
      <div className="inspector-wrap">
        <ResizePanel name="Resize inspector" controlled="workspace-inspector" orientation="vertical"
          value={inspectorWidth} min={220} max={500} step={20} onChange={setInspectorWidth} />
        <div id="workspace-inspector" className="inspector-content">
          <Inspector connection={connection} space={space} allowObserverEditing={selectedPanel !== 'replay'} onEvents={(id) => showEvents(id, 'entityId')} onObserverEvents={(id, source) => showEvents(id, 'observerId', source)}
            onPlayerObserverEvents={(id, source) => showEvents(id, 'playerObserver', source)}
            onTraces={canTrace ? (id) => inspectTrace('entity', id) : undefined} />
        </div>
      </div>
      <section className="dock">
        <ResizePanel name="Resize observation panels" controlled="workspace-dock" orientation="horizontal"
          value={dockShare} min={0} max={100} step={5} onChange={setDockShare}
          pixelsPerUnit={() => {
            const grid = workspace.current
            if (!grid) return 0
            const style = getComputedStyle(grid)
            const reserved = parseFloat(style.getPropertyValue('--map-min')) + parseFloat(style.getPropertyValue('--dock-min'))
            return (grid.clientHeight - reserved) / 100
          }} />
        <div className="dock-tabs" aria-label="Observation panels">
          <button aria-pressed={selectedPanel === 'events'} disabled={playerOnly} onClick={() => invokeAction('workspace.events.open')} title={actionHint('workspace.events.open', keymap)}>Event Timeline</button>
          <button aria-pressed={selectedPanel === 'trace'} disabled={playerOnly || !canTrace}
            title={canTrace ? actionHint('workspace.trace.open', keymap) : 'Connected Runtime has no trace retention'}
            onClick={() => invokeAction('workspace.trace.open')}>Trace Explorer</button>
          {playerOnly && connection.liveSession ? <button aria-pressed="true" disabled>AOI Diagnostics</button> :
            <button aria-pressed={selectedPanel === 'playground'} disabled={connection.studioMode !== 'sandbox'}
              onClick={() => invokeAction('workspace.playground.open')} title={actionHint('workspace.playground.open', keymap)}>Playground</button>}
          <button aria-pressed={selectedPanel === 'diagnostics'} disabled={playerOnly || !connection.diagnostics.length}
            onClick={() => invokeAction('workspace.diagnostics.open')} title={actionHint('workspace.diagnostics.open', keymap)}>Diagnostics</button>
          <button aria-pressed={selectedPanel === 'topology'} disabled={playerOnly || !canInspectTopology} onClick={() => invokeAction('workspace.topology.open')} title={actionHint('workspace.topology.open', keymap)}>Topology</button>
          {connection.studioMode === 'sandbox' && <>
            <button aria-pressed={selectedPanel === 'tests'} disabled={playerOnly} onClick={() => invokeAction('workspace.tests.open')} title={actionHint('workspace.tests.open', keymap)}>Test Lab</button>
            <button aria-pressed={selectedPanel === 'load' || selectedPanel === 'large-world'} disabled={playerOnly} onClick={() => invokeAction('workspace.load.open')} title={actionHint('workspace.load.open', keymap)}>Load Lab</button>
          </>}
          {(connection.liveSession || !!connection.experiments?.length) && <button aria-pressed={selectedPanel === 'chaos' || selectedPanel === 'worker-recovery'} disabled={playerOnly}
            onClick={() => invokeAction('workspace.chaos.open')} title={actionHint('workspace.chaos.open', keymap)}>Chaos Lab</button>}
          <button aria-pressed={selectedPanel === 'replay'} disabled={playerOnly} onClick={() => invokeAction('workspace.replay.open')} title={actionHint('workspace.replay.open', keymap)}>Replay</button>
          <span>{connection.mode} <span className="slash">·</span> {connection.profile}</span>
        </div>
        <div className="dock-body" id="workspace-dock">
          {selectedPanel === 'administration' && <Administration connection={connection} space={space}
            onNodes={canInspectTopology ? () => { setTopologyNode(''); setPanel('topology') } : undefined}
            onEvents={showEvents} onReplay={() => setPanel('replay')} />}
          {selectedPanel === 'events' && <Timeline key={eventFocus.field === 'observerId' || eventFocus.field === 'playerObserver'
            ? JSON.stringify(eventFocus) : 'all'}
            connection={connection} space={space} focus={eventFocus} onClearObserver={() => showEvents()} generations={eventGenerations} {...viewportStream}
            onTrace={canTrace ? (id) => inspectTrace('trace', id,
              (eventFocus.field === 'observerId' || eventFocus.field === 'playerObserver') && eventFocus.source
                ? { id: eventFocus.value, field: eventFocus.field, source: eventFocus.source } : undefined) : undefined}
            onNode={canReadTopology ? showNode : undefined} />}
          {selectedPanel === 'trace' && <TraceExplorer key={JSON.stringify(trace)} connection={connection} space={space} initial={trace}
            onEvents={(id) => trace.observer ? showEvents(trace.observer.id, trace.observer.field, trace.observer.source) : showEvents(id, 'traceId')} onEntity={selectEntity} onNode={canReadTopology ? showNode : undefined} />}
          {selectedPanel === 'playground' && playerOnly && connection.liveSession && <LivePlayerAOI observation={liveAOIObservation} connection={connection} space={space} session={liveSession} />}
          {selectedPanel === 'playground' && !connection.liveSession && <Playground mode={connection.studioMode} scenario={connection.scenario} onChange={refresh} onScenarioTransition={pauseScenarioObservation}
            onVerify={playerOnly ? undefined : () => setPanel('tests')}
            onWorkerRecovery={!playerOnly && connection.experiments?.includes('worker-crash-recovery') ?
              () => setPanel('worker-recovery') : undefined}
            onLargeWorld={!playerOnly && connection.studioMode === 'sandbox' ? () => setPanel('large-world') : undefined} />}
          {selectedPanel === 'replay' && <Replay connection={connection} space={space} canRecord={spatial.aggregate ? !!spatial.page && !spatial.stale : availableViewportMode !== 'wide'} aggregate={spatial.aggregate} />}
          {selectedPanel === 'tests' && <TestLab current={connection.scenario?.definition.id} liveSession={connection.liveSession}
            selectedPlayer={selectedPlayer} onReplay={() => setPanel('replay')} />}
          {(selectedPanel === 'load' || selectedPanel === 'large-world') && connection.studioMode === 'sandbox' && <>
            {selectedPanel === 'load' && connection.liveSession && liveSession ?
              <LiveWorldLoad key={connection.instanceId} connection={connection} space={space} session={liveSession} /> :
              <><LoadLab key={selectedPanel} largeWorld={selectedPanel === 'large-world'} />
                {connection.meshLoad && <MeshLoadLab />}
              </>}
          </>}
          {selectedPanel === 'chaos' && liveSession?.state === 'running' && connection.liveSession &&
            <LiveWorldRecovery key={liveSession.id} sessionID={liveSession.id}
              workers={[...new Set(space.cells.flatMap((cell) => cell.worker ? [cell.worker] : []))]} />}
          {(selectedPanel === 'chaos' || selectedPanel === 'worker-recovery') && !!connection.experiments?.length &&
            <ChaosLab key={selectedPanel} experiments={connection.experiments}
              initialExperiment={selectedPanel === 'worker-recovery' ? 'worker-crash-recovery' : undefined} />}
          {selectedPanel === 'diagnostics' && <Suspense fallback={<p className="module-empty">Loading diagnostics…</p>}>
            <Diagnostics key={JSON.stringify([connection.connectionId, connection.instanceId, space.id, profilerWorker])}
              connection={connection} space={space} worker={profilerWorker}
              onCell={(id) => { setCell(id); setWorker(''); setPanel('events') }}
              onNode={canReadTopology ? showNode : undefined}
              onVerify={connection.studioMode === 'sandbox' && connection.scenario ? () => setPanel('tests') : undefined}
              onTrace={canTrace ? (id) => inspectTrace('trace', id) : undefined} />
          </Suspense>}
          {selectedPanel === 'topology' && <ClusterExplorer connection={connection} space={space}
            cell={cell} worker={worker} focusedNode={topologyNode}
            onCell={(id) => { setCell(cell === id ? '' : id); setWorker('') }}
            onWorker={(id) => { setWorker(worker === id ? '' : id); setCell('') }}
            onEvents={(id) => showEvents(id, 'sourceId')}
            onProfiler={(id) => { setProfilerWorker(id); setPanel('diagnostics') }} />}
        </div>
      </section>
    </div>
    <StatusBar cursor={statusCursor} worldPopulation={worldPopulation} worldSpaces={worldSpaces} authorizedWorld={connection.studioMode === 'production'} observationMeter={observationMeter} replay={selectedPanel === 'replay'} spatial={spatial} workerCount={new Set(space.cells.flatMap((row) => row.worker ? [row.worker] : [])).size} />
  </>
}

function StatusBar({ workerCount, replay, spatial, observationMeter, worldPopulation, worldSpaces, authorizedWorld, cursor }: {
  workerCount: number; replay: boolean; spatial: SpatialPresentation; observationMeter: { read: () => { bytes: number; draws: number } }
  worldPopulation: ReturnType<typeof useWorldPopulation>; worldSpaces: number; authorizedWorld: boolean
  cursor: RefObject<HTMLSpanElement | null>
}) {
  const count = useWorld((s) => s.entities.size)
  const tick = useWorld((s) => s.tick)
  const total = useWorld((s) => s.total)
  const countScope = useWorld((s) => s.countScope)
  const sampledAt = useWorld((s) => s.sampledAt)
  const status = useWorld((s) => s.status)
  const player = useWorld((s) => s.playerView)
  const playerOnly = useWorld((s) => s.playerOnly)
  const aoi = useWorld((s) => s.observerDraft !== null || s.playerAOIDraft !== null)
  const playerControl = useWorld((s) => s.playerControl)
  const tool = useWorld((s) => s.tool)
  const { aggregate: overview, page: tiles, error, stale } = spatial
  const partial = tiles?.coverage === 'partial'
  const mapPaused = useWorld((s) => s.mapPaused)
  const viewStatus = mapPaused ? 'Map display paused' : playerOnly ? 'Player view' : overview
    ? stale ? 'Stale aggregate data' : error ? 'Aggregates unavailable' : partial ? 'Partial coverage' : tiles ? tiles.consistency === 'committed-authority' ? 'Committed sample' : 'Aggregate sample' : 'Awaiting aggregates'
    : status === 'live' ? 'Synchronized' : sampledAt ? 'Stale data' : status
  const visibleSampledAt = overview ? tiles?.sampledAt : sampledAt
  const population = worldPopulation.overview
  const completeSpace = worldSpaces === 1 && (overview
    ? tiles?.coverage === 'complete' && !stale && !tiles.entityKind && !tiles.authorityNode && !tiles.population &&
      (tiles.consistency === 'atomic-space' || tiles.consistency === 'committed-authority')
    : status === 'live' && countScope === 'space')
  const worldCount = population?.spaces.length ? population.knownLogicalCount :
    completeSpace ? overview ? tiles?.logicalCount : total ?? undefined : undefined
  const countLabel = population?.spaces.length && worldPopulation.failure
    ? authorizedWorld ? 'Last authorized World sample' : 'Last World sample'
    : population?.coverage === 'partial' ? authorizedWorld ? 'Known authorized World total' : 'Known World total'
    : authorizedWorld ? 'Authorized World total' : 'World total'
  return <footer className="statusbar" role="group" aria-label="World observation status">
    <span data-testid="interaction-mode">{playerControl ? 'Player Control' : aoi ? 'AOI Edit' : playerOnly ? 'Player observation' : replay ? 'Replay workspace' : tool === 'select' ? 'Select' : 'Explore'}</span>
    <span><i className={partial ? 'dot partial' : (overview ? Boolean(tiles) && !stale : status === 'live') ? 'dot live' : 'dot'} /> {viewStatus}</span>
    {playerOnly ? <span>Visible <b>{player?.visible.length ?? '—'}</b></span> : overview ? tiles && <>
      <span>LOD <b>{tiles.level}</b> · Tiles <b>{tiles.tiles.length}</b></span>
      <span>{tiles.authorityNode ? 'Authority ' + tiles.authorityNode : tiles.population ? tileMoverLabels[tiles.population] : tiles.entityKind ? tiles.entityKind + ' observed' : tiles.coverage === 'worker' ? 'Published' : tiles.consistency === 'committed-authority' ? 'Committed' : 'Observed'} <b>{BigInt(tiles.projectedCount ?? tiles.logicalCount).toLocaleString()}</b></span>
    </> : <>
      <span>Loaded <b>{count}</b></span>{total !== null && <span>{countScope === "worker-projection" ? "Worker published" : "Space total"} <b>{total}</b></span>}
      <span>Workers <b>{workerCount || 'local'}</b></span>{tick && <span>Tick <b>{sampledAt ? tick : '—'}</b></span>}
    </>}
    {!playerOnly && worldCount !== undefined && <span data-testid="status-world-population">{countLabel} <b>{BigInt(worldCount).toLocaleString()}</b></span>}
    {!playerOnly && <ObservationRates read={observationMeter.read} />}
    <span className="coords" ref={cursor} data-testid="status-map-cursor" hidden>XY <b /></span>
    {!playerOnly && visibleSampledAt && <time>{new Date(visibleSampledAt).toLocaleTimeString()}</time>}
  </footer>
}

function ObservationRates({ read }: { read: () => { bytes: number; draws: number } }) {
  const [sample, setSample] = useState<{ source: typeof read; bytes?: number; draws?: number }>()
  useEffect(() => {
    let previous = { bytes: 0, draws: 0 }
    let started = performance.now()
    const interval = setInterval(() => {
      const total = read()
      const sampled = performance.now()
      if ((total.bytes > 0 || total.draws > 0) && sampled > started) {
        const rate = 1000 / (sampled - started)
        setSample({ source: read,
          bytes: total.bytes > 0 ? Math.round((total.bytes - previous.bytes) * rate) : undefined,
          draws: total.draws > 0 ? Math.round((total.draws - previous.draws) * rate) : undefined,
        })
      }
      previous = total
      started = sampled
    }, 2000)
    return () => clearInterval(interval)
  }, [read])
  const current = sample?.source === read ? sample : undefined
  return <>
    <span data-testid="observation-payload-rate" title="Received tile and detailed observation payload, after browser decoding. Excludes transport overhead.">
      Observation <b>{current?.bytes === undefined ? '—' : current.bytes.toLocaleString() + ' B/s'}</b>
    </span>
    <span data-testid="map-draw-rate" title="Successful Pixi map draws from animation callbacks. Demand driven.">
      Map draws <b>{current?.draws === undefined ? '—' : current.draws.toLocaleString() + '/s'}</b>
    </span>
  </>
}

const studio = <Studio />
createRoot(document.getElementById('root')!).render(import.meta.env.MODE === 'studio-profile'
  ? <Profiler id="Studio" onRender={recordReactCommit}>{studio}</Profiler>
  : studio)
