import { useI18n } from './i18n'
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
  const { t, number, locale } = useI18n()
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
  if (overview) return <p>{t('viewportPlayers.zoom')}</p>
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
    <label>{t('viewportPlayers.cell')} <select aria-label={t('viewportPlayers.cell')} value={cell} onChange={(event) => { setCell(event.currentTarget.value); showPage(0) }}>
      <option value="">{t('viewportPlayers.allCells')}</option>
      {space.cells.map(({ id }) => <option key={id}>{id}</option>)}
    </select></label>
    <label>{t('viewportPlayers.worker')} <select aria-label={t('viewportPlayers.worker')} value={worker} onChange={(event) => { setWorker(event.currentTarget.value); showPage(0) }}>
      <option value="">{t('viewportPlayers.allWorkers')}</option>
      {workers.map((node) => <option key={node}>{node}</option>)}
    </select></label>
    <button type="button" disabled={sampling || !live || !players.length} onClick={() => void sampleMotion()}>
      {t(sampling ? 'viewportPlayers.sampling' : 'viewportPlayers.sample')}
    </button>
    {sample && <>
      <label>{t('viewportPlayers.motion')} <select aria-label={t('viewportPlayers.motion')} value={motion} onChange={(event) => setMotion(event.currentTarget.value)}>
        <option value="">{t('viewportPlayers.allStates')}</option>
        <option value="moving">{t('viewportPlayers.moving')}</option><option value="still">{t('viewportPlayers.stationary')}</option><option value="unknown">{t('common.unavailable')}</option>
      </select></label>
      <p>{t('viewportPlayers.observedAt', { time: new Date(sample.sampledAt).toLocaleTimeString(locale) })}</p>
    </>}
    <p>{t(motion ? 'viewportPlayers.matchingSampled' : 'viewportPlayers.matchingLoaded', { count: number(motion ? visible.length : players.length) })}{live ? '' : ' · ' + t('viewportPlayers.last')}</p>
    <button type="button" disabled={!nearest} onClick={() => nearest && selectEntity(nearest.id)}>{t('viewportPlayers.nearest')}</button>
    {last > 0 && <div className="play-controls">
      <button type="button" disabled={current === 0} onClick={() => showPage(current - 1)}>{t('viewportPlayers.previous')}</button>
      <span>{current + 1} / {last + 1}</span>
      <button type="button" disabled={current === last} onClick={() => showPage(current + 1)}>{t('viewportPlayers.next')}</button>
    </div>}
    {visible.map(({ id, spatialCell, authorityWorker }) =>
      <button type="button" className="scene-row" key={id} onClick={() => selectEntity(id)}>
        {t('viewportPlayers.player', { id })}<small>{spatialCell} · {authorityWorker ?? t('viewportPlayers.noWorker')}</small>
      </button>)}
  </div>
}
