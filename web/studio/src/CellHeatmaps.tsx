import { useI18n } from './i18n'
import { useMemo, useState } from 'react'
import { useShallow } from 'zustand/react/shallow'
import type { Bounds, Space } from './protocol'
import { useWorld } from './store'

type Heatmap = 'spatial' | 'authority'
type CellCounts = { spatial: number; authority: number; workers: Set<string> }

export function CellHeatmaps({ instance, space, onCell }: {
  instance: string; space: Space; onCell: (id: string) => void
}) {
  const { t } = useI18n()
  const [open, setOpen] = useState(false)
  if (!space.cells.length || !space.layers.includes('entities')) return null
  return <details className="cell-heatmaps" onToggle={(event) => setOpen(event.currentTarget.open)}>
    <summary>{t('cellMap.title')}</summary>
    {open && <CellSamples instance={instance} space={space} onCell={onCell} />}
  </details>
}

function CellSamples({ instance, space, onCell }: {
  instance: string; space: Space; onCell: (id: string) => void
}) {
  const { t, number } = useI18n()
  const sample = useWorld(useShallow((state) => ({
    instance: state.instanceId, space: state.spaceId, topology: state.topologyVersion,
    at: state.sampledAt, entities: state.entities, status: state.status, partial: state.partial,
  })))
  const distribution = useMemo(() => {
    const counts = new Map<string, CellCounts>(space.cells.map((cell) => [cell.id, { spatial: 0, authority: 0, workers: new Set() }]))
    let unresolvedSpatial = 0
    let unresolvedAuthority = 0
    for (const entity of sample.entities.values()) {
      const spatial = counts.get(entity.spatialCell)
      if (spatial) spatial.spatial++
      else unresolvedSpatial++
      const authority = counts.get(entity.authorityCell)
      if (authority) {
        authority.authority++
        if (entity.authorityWorker) authority.workers.add(entity.authorityWorker)
      } else {
        unresolvedAuthority++
      }
    }
    return { counts, unresolvedSpatial, unresolvedAuthority }
  }, [space.cells, sample.entities])

  if (sample.instance !== instance || sample.space !== space.id || !sample.at) {
    return <p className="module-empty">{t('cellMap.noSample')}</p>
  }
  if (sample.topology !== space.topologyVersion) {
    return <p className="module-empty">{t('cellMap.noTopology')}</p>
  }
  if (sample.status !== 'live') {
    return <p className="warning module-empty">{t('cellMap.disconnected')}</p>
  }
  if (Date.now() - Date.parse(sample.at) > 15_000) {
    return <p className="warning module-empty">{t('cellMap.stale')}</p>
  }
  return <>
    <p className="cell-sample-scope">
      {t('cellMap.viewport', { count: number(sample.entities.size) })} · <time dateTime={sample.at}>{sample.at}</time>
      {sample.partial && <span className="warning"> · {t('cellMap.truncated')}</span>}
    </p>
    <div className="cell-heatmap-grid">
      <CellMap mode="spatial" space={space} counts={distribution.counts} unresolved={distribution.unresolvedSpatial} onCell={onCell} />
      <CellMap mode="authority" space={space} counts={distribution.counts} unresolved={distribution.unresolvedAuthority} onCell={onCell} />
    </div>
  </>
}

const hues: Record<Heatmap, number> = { spatial: 164, authority: 36 }

function CellMap({ mode, space, counts, unresolved, onCell }: {
  mode: Heatmap; space: Space; counts: Map<string, CellCounts>; unresolved: number; onCell: (id: string) => void
}) {
  const { t, number } = useI18n()
  const width = space.bounds.Max.X - space.bounds.Min.X
  const height = space.bounds.Max.Y - space.bounds.Min.Y
  const maximum = Array.from(counts.values()).reduce((highest, cell) => Math.max(highest, cell[mode]), 1)
  if (width <= 0 || height <= 0) return null
  return <figure aria-label={t(mode === 'spatial' ? 'cellMap.spatial' : 'cellMap.authority')}>
    <figcaption>{t(mode === 'spatial' ? 'cellMap.spatial' : 'cellMap.authority')}{unresolved > 0 && <small className="warning"> · {t('cellMap.unmapped', { count: number(unresolved) })}</small>}</figcaption>
    <div className="cell-heatmap">
      {space.cells.map((cell) => {
        const entry = counts.get(cell.id)
        const count = entry?.[mode] ?? 0
        const workers = mode === 'authority' ? [...(entry?.workers ?? [])].sort().join(', ') : ''
        return <button key={cell.id} type="button" onClick={() => onCell(cell.id)}
          aria-label={t('cellMap.sampledEntities', { cell: cell.id, count: number(count) })}
          title={workers ? t('cellMap.worker', { workers }) : undefined}
          style={{
            ...cellPosition(space.bounds, cell.bounds, width, height),
            backgroundColor: 'hsl(' + hues[mode] + ' 60% ' + (count === 0 ? 10 : 16 + 32 * Math.sqrt(count / maximum)) + '%)',
          }}>
          <span>{cell.id}</span><b>{number(count)}</b>
        </button>
      })}
    </div>
  </figure>
}

function cellPosition(world: Bounds, cell: Bounds, width: number, height: number) {
  return {
    left: (cell.Min.X - world.Min.X) / width * 100 + '%',
    top: (world.Max.Y - cell.Max.Y) / height * 100 + '%',
    width: (cell.Max.X - cell.Min.X) / width * 100 + '%',
    height: (cell.Max.Y - cell.Min.Y) / height * 100 + '%',
  }
}
