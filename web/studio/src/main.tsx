import { lazy, Suspense, useEffect, useState } from 'react'
import { createRoot } from 'react-dom/client'
import { useConnection, useViewportStream } from './connection'
import { EntityList, Explorer, LayerPanel, supportedLayers } from './Explorer'
import { coordinates, Inspector } from './Inspector'
import { Playground, useScenarioObservation } from './Playground'
import type { Connected, Space } from './protocol'
import { resetWorld, useWorld } from './store'
import { Replay } from './Replay'
import { TestLab } from './TestLab'
import { Timeline } from './Timeline'
import './styles.css'

const Diagnostics = lazy(() => import('./Diagnostics'))
type Panel = 'events' | 'playground' | 'diagnostics' | 'topology' | 'tests' | 'replay'

function Studio() {
  const { connection, error, refresh } = useConnection()
  const [selectedSpace, setSpace] = useState('')
  const [panel, setPanel] = useState<Panel>('events')
  const active = connection?.apiVersion ? connection : undefined
  const space = active?.spaces.find((s) => s.id === selectedSpace) ?? active?.spaces[0]
  const key = (active && space) ? active.instanceId + '/' + space.id : ''
  useEffect(() => { resetWorld(active?.instanceId ?? '') }, [key, active?.instanceId])
  return <main className="studio">
    <TopBar active={active} space={space} mode={connection?.studioMode} error={error} selectSpace={setSpace} />
    {active && space ? <Workspace key={key} connection={active} space={space} panel={panel} setPanel={setPanel} refresh={refresh} /> :
      <div className="disconnected">
        <section><div className="connection-icon">◎</div><h1>{!connection && !error ? 'Connecting to management' : 'No active world'}</h1>
          {error && <p className="warning" role="alert">{error}</p>}
          {connection?.studioMode !== 'sandbox' && <p>Start a compatible Runtime and configure the Studio Server with its management endpoint.</p>}
          <button onClick={refresh}>Refresh connection</button>
        </section>
        {connection?.studioMode === 'sandbox' && <Playground mode="sandbox" onChange={refresh} />}
      </div>}
  </main>
}

function TopBar({ active, space, mode, error, selectSpace }: {
  active?: Connected; space?: Space; mode?: string; error: string; selectSpace: (id: string) => void
}) {
  const status = useWorld((s) => s.status)
  const label = error ? 'Disconnected' : !active ? 'Waiting for world' : status === 'live' ? 'Live connection' :
    status === 'error' ? 'Stream error' : status.charAt(0).toUpperCase() + status.slice(1)
  return <header className="topbar">
    <div className="brand"><div className="brand-mark" aria-hidden="true"><i /><i /><i /><i /></div>
      <h1>WorldFabric <span>Studio</span></h1></div>
    <div className="context">
      <span className="context-label">WORLD</span><b>{active?.worldId ?? '—'}</b>
      <span className="context-label">SPACE</span>
      {active ? <select aria-label="Active space" value={space?.id} onChange={(e) => selectSpace(e.currentTarget.value)}>
        {active.spaces.map((candidate) => <option key={candidate.id}>{candidate.id}</option>)}
      </select> : <b>—</b>}
      <span className="mode">{mode ?? 'Development'}</span>
    </div>
    <div className="connection-status" role="status"><i className={status === 'live' && !error ? 'dot live' : 'dot'} />{label}</div>
  </header>
}

function Workspace({ connection, space, panel, setPanel, refresh }: {
  connection: Connected; space: Space; panel: Panel; setPanel: (value: Panel) => void; refresh: () => void
}) {
  const [kind, setKind] = useState('')
  const [cell, setCell] = useState('')
  const [worker, setWorker] = useState('')
  const [inspectorWidth, setInspectorWidth] = useState(300)
  const playerOnly = useWorld((s) => s.playerOnly)
  const layers = supportedLayers(connection, space)
  const workers = [...new Set(space.cells.flatMap((c) => c.worker ? [c.worker] : []))]
  const selectedPanel = playerOnly && panel !== 'playground' ? 'playground' : panel
  useViewportStream(connection, space, kind, cell, worker, !playerOnly)
  useScenarioObservation(connection.scenario)
  return <>
    <div className="workspace" style={{ gridTemplateColumns: `202px minmax(0, 1fr) ${inspectorWidth}px` }}>
      <aside className="sidebar" aria-label="Workspace navigation">
        <div className="sidebar-section"><h2>WORKSPACE</h2>
          <button className="nav-item active" onClick={() => setPanel('events')}><span>◎</span> World Explorer</button>
          <button className="nav-item" disabled={connection.studioMode !== 'sandbox'} aria-pressed={panel === 'playground'}
            onClick={() => setPanel('playground')}><span>◇</span> Playground</button>
          <button className="nav-item" disabled={playerOnly || !connection.diagnostics.length}
            aria-pressed={panel === 'diagnostics'} onClick={() => setPanel('diagnostics')}><span>≋</span> Profiler</button>
          <button className="nav-item" disabled={playerOnly} aria-pressed={panel === 'topology'}
            onClick={() => setPanel('topology')}><span>⧉</span> Topology</button>
        </div>
        {!playerOnly && <LayerPanel layers={layers} />}
        <EntityList playerOnly={playerOnly} />
      </aside>
      <Explorer connection={connection} space={space} kind={kind} cell={cell} onKind={setKind} onCell={setCell} />
      <div className="inspector-wrap">
        <div className="resize-handle" role="separator" aria-label="Resize inspector" aria-orientation="vertical" tabIndex={0}
          onKeyDown={(e) => {
            if (e.key === 'ArrowLeft') setInspectorWidth((w) => Math.min(w + 20, 500))
            if (e.key === 'ArrowRight') setInspectorWidth((w) => Math.max(w - 20, 220))
          }} onPointerDown={(e) => {
            e.currentTarget.setPointerCapture(e.pointerId)
          }} onPointerMove={(e) => {
            if (e.currentTarget.hasPointerCapture(e.pointerId)) {
              setInspectorWidth(Math.max(220, Math.min(500, window.innerWidth - e.clientX)))
            }
          }} />
        <Inspector connection={connection} space={space} />
      </div>
      <section className="dock">
        <div className="dock-tabs" aria-label="Observation panels">
          <button aria-pressed={selectedPanel === 'events'} disabled={playerOnly} onClick={() => setPanel('events')}>Event Timeline</button>
          <button aria-pressed={selectedPanel === 'playground'} disabled={connection.studioMode !== 'sandbox'}
            onClick={() => setPanel('playground')}>Playground</button>
          <button aria-pressed={selectedPanel === 'diagnostics'} disabled={playerOnly || !connection.diagnostics.length}
            onClick={() => setPanel('diagnostics')}>Diagnostics</button>
          <button aria-pressed={selectedPanel === 'topology'} disabled={playerOnly} onClick={() => setPanel('topology')}>Topology</button>
          {connection.studioMode === 'sandbox' && <button aria-pressed={selectedPanel === 'tests'} disabled={playerOnly}
            onClick={() => setPanel('tests')}>Test Lab</button>}
          <button aria-pressed={selectedPanel === 'replay'} disabled={playerOnly} onClick={() => setPanel('replay')}>Replay</button>
          <span>{connection.mode} <span className="slash">·</span> {connection.profile}</span>
        </div>
        <div className="dock-body">
          {selectedPanel === 'events' && <Timeline />}
          {selectedPanel === 'playground' && <Playground mode={connection.studioMode} scenario={connection.scenario} onChange={refresh} />}
          {selectedPanel === 'replay' && <Replay connection={connection} space={space} />}
          {selectedPanel === 'tests' && <TestLab current={connection.scenario?.definition.id} />}
          {selectedPanel === 'diagnostics' && <Suspense fallback={<p className="module-empty">Loading diagnostics…</p>}>
            <Diagnostics connection={connection} space={space} />
          </Suspense>}
          {selectedPanel === 'topology' && <div className="topology">
            <div className="topology-cells">
              {space.cells.map((tile) => <button key={tile.id} aria-pressed={cell === tile.id}
                onClick={() => { setCell(cell === tile.id ? '' : tile.id); setWorker('') }}>
                <strong>{tile.id}</strong><small>{tile.worker ?? 'Local Cell'}</small></button>)}
            </div>
            {workers.length > 0 && <div className="topology-cells"><span>Workers</span>
              {workers.map((id) => <button key={id} aria-pressed={id === worker}
                disabled={!!connection.workerId && id !== connection.workerId}
                onClick={() => { setWorker(id === worker ? '' : id); setCell('') }}>{id}</button>)}</div>}
            <p>Topology revision {space.topologyVersion} · API {connection.apiVersion}</p>
            {connection.limits.map((limit) => <p key={limit}>{limit}</p>)}
          </div>}
        </div>
      </section>
    </div>
    <StatusBar workerCount={workers.length} />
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
