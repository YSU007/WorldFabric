import { useEffect, useMemo, useRef, useState } from 'react'
import { detailSchema, request, scope, type Connected, type Entity, type Space } from './protocol'
import { selectEntity, useWorld } from './store'

const pageSize = 32

function internalEdgeDistance(player: Entity, cell: Space['cells'][number], world: Space['bounds']) {
  const { X, Y } = player.position
  const { Min, Max } = cell.bounds
  if (X < Min.X || X > Max.X || Y < Min.Y || Y > Max.Y) return Infinity
  return Math.min(
    Min.X > world.Min.X ? X - Min.X : Infinity,
    Max.X < world.Max.X ? Max.X - X : Infinity,
    Min.Y > world.Min.Y ? Y - Min.Y : Infinity,
    Max.Y < world.Max.Y ? Max.Y - Y : Infinity,
  )
}

type Motion = 'moving' | 'still' | 'unknown'

export function LiveViewportPlayers({ connection, space }: { connection: Connected; space: Space }) {
  const entities = useWorld((state) => state.entities)
  const overview = useWorld((state) => state.spatialOverview && !state.spatialDetailBounds)
  const live = useWorld((state) => state.status === 'live')
  const [cell, setCell] = useState('')
  const [worker, setWorker] = useState('')
  const [motion, setMotion] = useState('')
  const [page, setPage] = useState(0)
  const [sample, setSample] = useState<{ sampledAt: number; states: Map<string, Motion> }>()
  const [sampling, setSampling] = useState(false)
  const pending = useRef<AbortController>(undefined)
  useEffect(() => () => pending.current?.abort(), [])
  const cells = useMemo(() => new Map(space.cells.map((entry) => [entry.id, entry])), [space.cells])
  const workers = useMemo(() => Array.from(new Set(space.cells.flatMap((entry) => entry.worker ? [entry.worker] : []))), [space.cells])
  const players = useMemo(() => overview ? [] : Array.from(entities.values()).filter((entity) =>
    entity.kind === 'player' && (!cell || entity.spatialCell === cell) && (!worker || entity.authorityWorker === worker),
  ), [entities, overview, cell, worker])
  if (overview) return <p>Zoom into a Cell to browse its detailed Players.</p>
  const last = Math.max(0, Math.ceil(players.length / pageSize) - 1)
  const current = Math.min(page, last)
  const visible = players.slice(current * pageSize, (current + 1) * pageSize)
    .filter(({ id }) => !motion || sample?.states.get(id) === motion)
  let nearest: Entity | undefined
  let distance = Infinity
  for (const player of visible) {
    const region = cells.get(player.spatialCell)
    const candidate = region ? internalEdgeDistance(player, region, space.bounds) : Infinity
    if (candidate < distance) {
      nearest = player
      distance = candidate
    }
  }
  function showPage(nextPage: number) {
    pending.current?.abort()
    pending.current = undefined
    setSampling(false)
    setSample(undefined)
    setMotion('')
    setPage(nextPage)
  }
  async function sampleMotion() {
    if (pending.current || !live) return
    const controller = new AbortController()
    pending.current = controller
    const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(6000)])
    const states = new Map<string, Motion>()
    const query = scope(connection, space).toString()
    const candidates = players.slice(current * pageSize, (current + 1) * pageSize)
    setSampling(true)
    for (let start = 0; start < candidates.length && !signal.aborted; start += 4) {
      await Promise.all(candidates.slice(start, start + 4).map(async ({ id }) => {
        try {
          const detail = await request('/entity/' + id + '?' + query, detailSchema, { signal })
          const velocity = detail.id === id && detail.kind === 'player' ? detail.velocity : undefined
          states.set(id, velocity ? (velocity.X || velocity.Y ? 'moving' : 'still') : 'unknown')
        } catch {
          states.set(id, 'unknown')
        }
      }))
    }
    if (pending.current !== controller || controller.signal.aborted) return
    pending.current = undefined
    setSampling(false)
    setSample({ sampledAt: Date.now(), states })
  }
  return <div className="live-world-player-list">
    <label>Spatial Cell <select aria-label="Spatial Cell" value={cell} onChange={(event) => { setCell(event.currentTarget.value); showPage(0) }}>
      <option value="">All Cells</option>
      {space.cells.map(({ id }) => <option key={id}>{id}</option>)}
    </select></label>
    <label>Authority Worker <select aria-label="Authority Worker" value={worker} onChange={(event) => { setWorker(event.currentTarget.value); showPage(0) }}>
      <option value="">All Workers</option>
      {workers.map((node) => <option key={node}>{node}</option>)}
    </select></label>
    <button type="button" disabled={sampling || !live || !players.length} onClick={() => void sampleMotion()}>
      {sampling ? 'Sampling movement…' : 'Sample movement for this page'}
    </button>
    {sample && <>
      <label>Reported movement <select aria-label="Reported movement" value={motion} onChange={(event) => setMotion(event.currentTarget.value)}>
        <option value="">All states</option>
        <option value="moving">Moving</option><option value="still">Stationary</option><option value="unknown">Unavailable</option>
      </select></label>
      <p>Authoritative movement sampled at {new Date(sample.sampledAt).toLocaleTimeString()}</p>
    </>}
    <p>{motion ? visible.length + ' matching sampled Players' : players.length + ' matching loaded Players'}{live ? '' : ' · Last available viewport sample'}</p>
    <button type="button" disabled={!nearest} onClick={() => nearest && selectEntity(nearest.id)}>Select nearest to a Cell boundary</button>
    {last > 0 && <div className="play-controls">
      <button type="button" disabled={current === 0} onClick={() => showPage(current - 1)}>Previous Players</button>
      <span>{current + 1} / {last + 1}</span>
      <button type="button" disabled={current === last} onClick={() => showPage(current + 1)}>Next Players</button>
    </div>}
    {visible.map(({ id, spatialCell, authorityWorker }) =>
      <button type="button" className="scene-row" key={id} onClick={() => selectEntity(id)}>
        Player #{id}<small>{spatialCell} · {authorityWorker ?? 'Worker unavailable'}</small>
      </button>)}
  </div>
}
