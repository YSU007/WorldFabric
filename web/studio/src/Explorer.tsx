import { useEffect, useRef, useState } from 'react'
import type { Bounds, Connected, Space } from './protocol'
import { selectEntity, useWorld } from './store'
import type { Layer } from './store'

const layerNames: Record<Layer, string> = {
  cells: 'Cell boundaries', chunks: 'Chunk grid', entities: 'Entities', workers: 'Worker regions',
  authority: 'Authority rings', aoi: 'Player AOI', ghosts: 'Ghost replicas', routes: 'March route', timers: 'Timers', density: 'Chunk density',
}

export function supportedLayers(connection: Connected, space: Space) {
  const layers = new Set(space.layers)
  if (layers.has('entities') && layers.has('chunks')) layers.add('density')
  if (connection.scenario?.commands.includes('move')) layers.add('aoi')
  if (connection.scenario?.commands.includes('march')) layers.add('routes')
  return layers
}

export function LayerPanel({ layers }: { layers: Set<string> }) {
  const selected = useWorld((s) => s.layers)
  return <section className="sidebar-section">
    <h2>LAYERS</h2>
    {Object.entries(layerNames).map(([name, label]) => {
      const layer = name as Layer
      const enabled = layers.has(layer)
      return <label className="layer" key={layer} title={enabled ? undefined : 'Unsupported by this connection'}>
        <input type="checkbox" disabled={!enabled} checked={enabled && selected[layer]}
          onChange={(e) => useWorld.setState({ layers: { ...selected, [layer]: e.currentTarget.checked } })} />
        {label}
      </label>
    })}
  </section>
}

function Overview({ space }: { space: Space }) {
  const viewport = useWorld((s) => s.viewport)
  const ref = useRef<HTMLCanvasElement>(null)
  useEffect(() => {
    const canvas = ref.current
    const c = canvas?.getContext('2d')
    if (!canvas || !c) return
    const b = space.bounds
    const width = b.Max.X - b.Min.X, height = b.Max.Y - b.Min.Y
    const scale = Math.min((canvas.width - 12) / width, (canvas.height - 12) / height)
    const x = (canvas.width - width * scale) / 2
    const y = (canvas.height - height * scale) / 2
    const rect = (r: Bounds): [number, number, number, number] => [
      x + (r.Min.X - b.Min.X) * scale, y + (b.Max.Y - r.Max.Y) * scale,
      (r.Max.X - r.Min.X) * scale, (r.Max.Y - r.Min.Y) * scale,
    ]
    c.clearRect(0, 0, canvas.width, canvas.height)
    c.strokeStyle = '#446271'
    c.fillStyle = '#172b36'
    for (const tile of space.cells) { c.fillRect(...rect(tile.bounds)); c.strokeRect(...rect(tile.bounds)) }
    if (viewport) {
      c.strokeStyle = '#68d6c5'
      c.strokeRect(...rect(viewport))
    }
  }, [space, viewport])
  return <canvas className="overview" aria-label="World overview" ref={ref} width={158} height={92} />
}

export function Explorer({ connection, space, kind, onKind, cell, onCell }: {
  connection: Connected; space: Space; kind: string; onKind: (value: string) => void
  cell: string; onCell: (value: string) => void
}) {
  const host = useRef<HTMLDivElement>(null)
  const [renderError, setRenderError] = useState('')
  const tool = useWorld((s) => s.tool)
  const playerOnly = useWorld((s) => s.playerOnly)
  const follow = useWorld((s) => s.follow)
  const selected = useWorld((s) => s.selected)
  const selectionCount = useWorld((s) => s.selection.length)
  const detail = useWorld((s) => s.detail)
  const status = useWorld((s) => s.status)
  const error = useWorld((s) => s.error)
  const count = useWorld((s) => s.entities.size)
  const partial = useWorld((s) => s.partial)
  const actor = connection.scenario?.actor
  useEffect(() => {
    const target = host.current
    if (!target) return
    const abort = new AbortController()
    let dispose: (() => void) | undefined
    import('./renderer').then(({ startRenderer }) => startRenderer(target, space, actor, abort.signal))
      .then((next) => { if (abort.signal.aborted) next(); else dispose = next })
      .catch((err: unknown) => {
        if (!abort.signal.aborted) setRenderError(err instanceof Error ? err.message : 'GPU renderer unavailable.')
      })
    return () => { abort.abort(); dispose?.() }
  }, [space, actor])
  return <section className="explorer" aria-label="World Explorer">
    <div className="viewport-title"><div><span className="section-icon">◎</span> World Explorer</div>
      <span>{space.id} <span className="slash">/</span> {space.cadence}</span></div>
    <div className="tools">
      <div className="segment">
        <button aria-pressed={tool === 'pan'} onClick={() => useWorld.setState({ tool: 'pan' })} title="Pan (H)">↔ Pan</button>
        <button aria-pressed={tool === 'select'} onClick={() => useWorld.setState({ tool: 'select' })} title="Box select (V)">□ Select</button>
        <button onClick={() => host.current?.dispatchEvent(new Event('fit-world'))} title="Fit world (F)">⌗ Fit</button>
      </div>
      <button className="tool-button" disabled={!selected || playerOnly} aria-pressed={follow}
        onClick={() => useWorld.setState({ follow: !follow })}>Follow</button>
      <button className="tool-button" disabled={!detail || playerOnly} onClick={() => {
        if (detail) useWorld.setState({ locate: { ...detail.position } })
      }}>Locate</button>
      {connection.scenario?.commands.includes('move') && <div className="segment perspective">
        <button aria-pressed={!playerOnly} onClick={() => useWorld.setState({ playerOnly: false })}>Admin</button>
        <button aria-pressed={playerOnly} onClick={() => {
          selectEntity(null)
          useWorld.setState({ playerOnly: true, follow: false })
        }}>Player AOI</button>
      </div>}
      {!playerOnly && <div className="viewport-filters">
        <input aria-label="Entity type filter" placeholder="Entity type" value={kind} onChange={(e) => onKind(e.currentTarget.value)} />
        <select aria-label="Cell filter" value={cell} onChange={(e) => onCell(e.currentTarget.value)}>
          <option value="">All Cells</option>
          {space.cells.map((tile) => <option key={tile.id} value={tile.id}>{tile.id}</option>)}
        </select>
      </div>}
    </div>
    <div className="map">
      <div ref={host} className="canvas-host" />
      {renderError && <div className="map-note warning" role="alert">{renderError}</div>}
      {error && !renderError && <div className="map-note warning" role="status">{error}</div>}
      {status === 'live' && count === 0 && !playerOnly && <div className="map-note">No entities in this viewport.</div>}
      {partial && !playerOnly && <div className="map-note warning">Partial viewport. Zoom in or filter to inspect more entities.</div>}
      {!playerOnly && <div className="minimap"><div>OVERVIEW</div><Overview space={space} /></div>}
      {selectionCount > 1 && <span className="selection-count">{selectionCount} selected</span>}
    </div>
  </section>
}

export function EntityList({ playerOnly }: { playerOnly: boolean }) {
  const entities = useWorld((s) => s.entities)
  const player = useWorld((s) => s.playerView)
  const selected = useWorld((s) => s.selected)
  if (playerOnly) return <section className="sidebar-section">
    <h2>PLAYER VISIBILITY</h2>
    {player?.visible.map((e) => <div className="scene-row" key={e.id}><i />{e.kind}<small>#{e.id}</small></div>)}
    {player?.visible.length === 0 && <p className="muted">No visible entities.</p>}
  </section>
  return <section className="sidebar-section scene-list">
    <h2>VIEWPORT ENTITIES <span>{entities.size}</span></h2>
    {Array.from(entities.values()).map((e) => <button className="scene-row" key={e.id} aria-pressed={e.id === selected}
      onClick={() => selectEntity(e.id)}><i data-kind={e.kind} />{e.kind}<small>#{e.id}</small></button>)}
  </section>
}
