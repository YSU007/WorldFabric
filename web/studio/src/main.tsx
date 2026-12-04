import { lazy, Suspense, useEffect, useRef, useState, type CSSProperties, type RefObject } from 'react'
import { createRoot } from 'react-dom/client'
import { useConnection, useViewportStream, type ConnectionIssue } from './connection'
import { EntityList, Explorer, LayerPanel, supportedLayers } from './Explorer'
import { coordinates, Inspector } from './Inspector'
import { Playground, useScenarioObservation } from './Playground'
import { APIError, connectionsSchema, isPermissionDenied, request, scope } from './protocol'
import type { Connected, ManagementConnections, Space, ViewportMode } from './protocol'
import { resetWorld, selectEntity, useWorld } from './store'
import { Replay } from './Replay'
import { clearRecordingOutside } from './recording'
import { TestLab } from './TestLab'
import { Timeline, type EventFocus, type EventGenerations } from './Timeline'
import { TraceExplorer, type TraceSearch } from './TraceExplorer'
import { ClusterExplorer } from './ClusterExplorer'
import { ChaosLab } from './ChaosLab'
import { LoadLab } from './LoadLab'
import { MeshLoadLab } from './MeshLoadLab'
import { Administration } from './Administration'
import './styles.css'

const Diagnostics = lazy(() => import('./Diagnostics'))
type Panel = 'events' | 'playground' | 'diagnostics' | 'topology' | 'tests' | 'replay' | 'trace' |
  'chaos' | 'worker-recovery' | 'load' | 'large-world' | 'administration'

function Studio() {
  const [target, setTarget] = useState('')
  const eventGenerations = useRef<EventGenerations>(undefined)
  const { connection, issue, refresh } = useConnection(target)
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
  useEffect(() => {
    resetWorld(active?.instanceId ?? '')
    if (scopeDenied) eventGenerations.current = undefined
  }, [key, active?.instanceId, scopeDenied])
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
  function selectConnection(id: string) {
    eventGenerations.current = undefined
    resetWorld('')
    setSpace('')
    setPanel('events')
    setTarget(id)
  }
  const unavailableTitle = issue?.status === 'permission denied' ? 'Permission denied' :
    issue?.status === 'unsupported' ? 'Unsupported management connection' :
      !connection && !issue ? 'Connecting to management' : 'No active world'
  return <main className="studio">
    <TopBar active={active} space={space} mode={production ? 'production' : connection?.studioMode} issue={issue}
      sources={sources} sourcesError={sourcesError} sourcesLoading={production && sourcesLoading}
      retryDirectory={retryDirectory} target={target || active?.connectionId || sources[0]?.id || ''}
      selectConnection={selectConnection} selectSpace={setSpace} />
    {active && space ? <Workspace key={key} connection={active} space={space} panel={panel} setPanel={setPanel} refresh={refresh} eventGenerations={eventGenerations} /> :
      <div className="disconnected">
        <section><div className="connection-icon">◎</div><h1>{unavailableTitle}</h1>
          {issue && <p className="warning" role="alert">{issue.message}</p>}
          {!production && connection?.studioMode !== 'sandbox' && <p>Start a compatible Runtime and configure the Studio Server with its management endpoint.</p>}
          <button onClick={refresh}>Refresh connection</button>
        </section>
        {connection?.studioMode === 'sandbox' && <Playground mode="sandbox" onChange={refresh} />}
        {!!connection?.experiments?.length && <ChaosLab experiments={connection.experiments} />}
        {connection?.meshLoad && <MeshLoadLab />}
      </div>}
  </main>
}

function TopBar({ active, space, mode, issue, sources, sourcesError, sourcesLoading, retryDirectory, target, selectConnection, selectSpace }: {
  active?: Connected; space?: Space; mode?: string; issue?: ConnectionIssue; sources: ManagementConnections; sourcesError: string;
  sourcesLoading: boolean; retryDirectory: () => void; target: string; selectConnection: (id: string) => void; selectSpace: (id: string) => void
}) {
  const status = useWorld((s) => s.status)
  const label = issue?.status === 'permission denied' ? 'Permission denied' :
    issue?.status === 'unsupported' ? 'Unsupported connection' : issue?.status === 'error' ? 'Connection error' :
    issue ? 'Disconnected' : !active ? 'Waiting for world' : status === 'live' ? 'Live connection' :
    status === 'error' ? 'Stream error' : status.charAt(0).toUpperCase() + status.slice(1)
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
    <div className="connection-status" role="status"><i className={status === 'live' && !issue ? 'dot live' : 'dot'} />{label}</div>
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

function Workspace({ connection, space, panel, setPanel, refresh, eventGenerations }: {
  connection: Connected; space: Space; panel: Panel; setPanel: (value: Panel) => void; refresh: () => void
  eventGenerations: RefObject<EventGenerations | undefined>
}) {
  const [kind, setKind] = useState('')
  const [cell, setCell] = useState('')
  const [worker, setWorker] = useState('')
  const [viewportMode, setViewportMode] = useState<ViewportMode>('standard')
  const workspace = useRef<HTMLDivElement>(null)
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
  function inspectTrace(by: TraceSearch['by'], id: string) {
    setTrace({ by, id })
    setPanel('trace')
  }
  function showEvents(value = '', field: EventFocus['field'] = '') {
    setEventFocus({ value, field })
    setPanel('events')
  }
  function showNode(id: string) {
    setTopologyNode(id)
    setPanel('topology')
  }
  const playerOnly = useWorld((s) => s.playerOnly)
  const layers = supportedLayers(connection, space)
  const selectedPanel = playerOnly && panel !== 'playground' ? 'playground' : panel
  const viewportStream = useViewportStream(connection, space, kind, cell, worker, !playerOnly, availableViewportMode)
  useScenarioObservation(connection.scenario)
  return <>
    <div className="workspace" ref={workspace} style={{
      '--inspector-width': `${inspectorWidth}px`, '--dock-share': dockShare / 100,
    } as CSSProperties}>
      <aside className="sidebar" aria-label="Workspace navigation">
        <div className="sidebar-section"><h2>WORKSPACE</h2>
          <button className="nav-item active" onClick={() => setPanel('events')}><span>◎</span> World Explorer</button>
          <button className="nav-item" disabled={connection.studioMode !== 'sandbox'} aria-pressed={panel === 'playground'}
            onClick={() => setPanel('playground')}><span>◇</span> Playground</button>
          <button className="nav-item" disabled={playerOnly || !connection.diagnostics.length}
            aria-pressed={panel === 'diagnostics'} onClick={() => { setProfilerWorker(''); setPanel('diagnostics') }}><span>≋</span> Profiler</button>
          <button className="nav-item" disabled={playerOnly || !canInspectTopology} aria-pressed={panel === 'topology'}
            onClick={() => { setTopologyNode(''); setPanel('topology') }}><span>⧉</span> Cluster Explorer</button>
          {connection.studioMode === 'production' && <button className="nav-item" aria-pressed={panel === 'administration'}
            onClick={() => setPanel('administration')}><span>⊞</span> World Administration</button>}
        </div>
        {!playerOnly && <LayerPanel layers={layers} />}
        <EntityList playerOnly={playerOnly} wide={availableViewportMode === 'wide'} />
      </aside>
      <Explorer connection={connection} space={space} kind={kind} cell={cell} onKind={setKind} onCell={setCell}
        viewportMode={availableViewportMode} onViewportMode={setViewportMode} canExpand={canExpandViewport} canUseWide={canUseWideViewport} />
      <div className="inspector-wrap">
        <ResizePanel name="Resize inspector" controlled="workspace-inspector" orientation="vertical"
          value={inspectorWidth} min={220} max={500} step={20} onChange={setInspectorWidth} />
        <div id="workspace-inspector" className="inspector-content">
          <Inspector connection={connection} space={space} onEvents={(id) => showEvents(id, 'entityId')}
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
          <button aria-pressed={selectedPanel === 'events'} disabled={playerOnly} onClick={() => showEvents()}>Event Timeline</button>
          <button aria-pressed={selectedPanel === 'trace'} disabled={playerOnly || !canTrace}
            title={canTrace ? undefined : 'Connected Runtime has no trace retention'}
            onClick={() => setPanel('trace')}>Trace Explorer</button>
          <button aria-pressed={selectedPanel === 'playground'} disabled={connection.studioMode !== 'sandbox'}
            onClick={() => setPanel('playground')}>Playground</button>
          <button aria-pressed={selectedPanel === 'diagnostics'} disabled={playerOnly || !connection.diagnostics.length}
            onClick={() => { setProfilerWorker(''); setPanel('diagnostics') }}>Diagnostics</button>
          <button aria-pressed={selectedPanel === 'topology'} disabled={playerOnly || !canInspectTopology} onClick={() => { setTopologyNode(''); setPanel('topology') }}>Topology</button>
          {connection.studioMode === 'sandbox' && <>
            <button aria-pressed={selectedPanel === 'tests'} disabled={playerOnly} onClick={() => setPanel('tests')}>Test Lab</button>
            <button aria-pressed={selectedPanel === 'load' || selectedPanel === 'large-world'} disabled={playerOnly} onClick={() => { if (selectedPanel !== 'large-world') setPanel('load') }}>Load Lab</button>
          </>}
          {!!connection.experiments?.length && <button aria-pressed={selectedPanel === 'chaos' || selectedPanel === 'worker-recovery'} disabled={playerOnly}
            onClick={() => { if (selectedPanel !== 'worker-recovery') setPanel('chaos') }}>Chaos Lab</button>}
          <button aria-pressed={selectedPanel === 'replay'} disabled={playerOnly} onClick={() => setPanel('replay')}>Replay</button>
          <span>{connection.mode} <span className="slash">·</span> {connection.profile}</span>
        </div>
        <div className="dock-body" id="workspace-dock">
          {selectedPanel === 'administration' && <Administration connection={connection} space={space}
            onNodes={canInspectTopology ? () => { setTopologyNode(''); setPanel('topology') } : undefined}
            onEvents={showEvents} onReplay={() => setPanel('replay')} />}
          {selectedPanel === 'events' && <Timeline connection={connection} space={space} focus={eventFocus} generations={eventGenerations} {...viewportStream}
            onTrace={canTrace ? (id) => inspectTrace('trace', id) : undefined}
            onNode={canReadTopology ? showNode : undefined} />}
          {selectedPanel === 'trace' && <TraceExplorer key={trace.by + '/' + trace.id} connection={connection} space={space} initial={trace}
            onEvents={(id) => showEvents(id, 'traceId')} onEntity={selectEntity} onNode={canReadTopology ? showNode : undefined} />}
          {selectedPanel === 'playground' && <Playground mode={connection.studioMode} scenario={connection.scenario} onChange={refresh}
            onVerify={playerOnly ? undefined : () => setPanel('tests')}
            onWorkerRecovery={!playerOnly && connection.experiments?.includes('worker-crash-recovery') ?
              () => setPanel('worker-recovery') : undefined}
            onLargeWorld={!playerOnly && connection.studioMode === 'sandbox' ? () => setPanel('large-world') : undefined} />}
          {selectedPanel === 'replay' && <Replay connection={connection} space={space} canRecord={availableViewportMode !== 'wide'} />}
          {selectedPanel === 'tests' && <TestLab current={connection.scenario?.definition.id}
            onReplay={() => setPanel('replay')} />}
          {(selectedPanel === 'load' || selectedPanel === 'large-world') && connection.studioMode === 'sandbox' && <>
            <LoadLab key={selectedPanel} largeWorld={selectedPanel === 'large-world'} />
            {connection.meshLoad && <MeshLoadLab />}
          </>}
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
    <StatusBar workerCount={new Set(space.cells.flatMap((row) => row.worker ? [row.worker] : [])).size} />
  </>
}

function StatusBar({ workerCount }: { workerCount: number }) {
  const count = useWorld((s) => s.entities.size)
  const tick = useWorld((s) => s.tick)
  const total = useWorld((s) => s.total)
  const countScope = useWorld((s) => s.countScope)
  const sampledAt = useWorld((s) => s.sampledAt)
  const cursor = useWorld((s) => s.cursor)
  const status = useWorld((s) => s.status)
  const player = useWorld((s) => s.playerView)
  const playerOnly = useWorld((s) => s.playerOnly)
  return <footer className="statusbar">
    <span><i className={status === 'live' ? 'dot live' : 'dot'} /> {playerOnly ? 'Player view' : status === 'live' ? 'Synchronized' : sampledAt ? 'Stale data' : status}</span>
    {playerOnly ? <span>Visible <b>{player?.visible.length ?? '—'}</b></span> : <>
      <span>Loaded <b>{count}</b></span>{total !== null && <span>{countScope === "worker-projection" ? "Worker published" : "Space total"} <b>{total}</b></span>}
      <span>Workers <b>{workerCount || 'local'}</b></span>{tick && <span>Tick <b>{sampledAt ? tick : '—'}</b></span>}
    </>}
    {cursor && <span className="coords">XY <b>{coordinates(cursor)}</b></span>}
    {!playerOnly && sampledAt && <time>{new Date(sampledAt).toLocaleTimeString()}</time>}
  </footer>
}

createRoot(document.getElementById('root')!).render(<Studio />)
