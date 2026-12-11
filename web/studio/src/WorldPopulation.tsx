import { useI18n } from './i18n'
import { useEffect, useState } from 'react'
import { isPermissionDenied, request, scope, worldOverviewSchema, type Connected, type Space, type WorldOverviewReport } from './protocol'

export function useWorldPopulation(connection: Connected, space: Space, enabled: boolean) {
  const [result, setResult] = useState<{ key: string; overview?: WorldOverviewReport; failure?: string }>()
  const query = scope(connection, space)
  query.delete('space')
  const target = query.toString()
  const roster = JSON.stringify(connection.worldSpaceSources ??
    connection.spaces.map((space) => ({ space: space.id, connection: undefined })))
  const sampleKey = JSON.stringify([target, roster, connection.connectionId])
  const { overview, failure } = result?.key === sampleKey ? result : {}
  useEffect(() => {
    if (!enabled) {
      setResult(undefined)
      return
    }
    const lifetime = new AbortController()
    let next: ReturnType<typeof setTimeout>
    const expectedSources: { space: string; connection?: string }[] = JSON.parse(roster)
    const expectedSpaces = expectedSources.map((source) => source.space).sort()
    const expected = new URLSearchParams(target)
    async function refresh() {
      try {
        const signal = AbortSignal.any([lifetime.signal, AbortSignal.timeout(2500)])
        const sample = await request('/worlds/overview?' + target, worldOverviewSchema, { signal })
        if (lifetime.signal.aborted) return
        const returned = [...sample.spaces.map((space) => space.spaceId), ...sample.missingSpaces].sort()
        if (sample.instanceId !== expected.get('instance') || sample.worldId !== expected.get('world') ||
            returned.length !== expectedSpaces.length || returned.some((id, index) => id !== expectedSpaces[index]) ||
            sample.spaces.some((row) => expectedSources.find((source) => source.space === row.spaceId)?.connection !== row.sourceConnection ||
              row.sourceConnection !== undefined && row.sourceConnection === connection.connectionId && row.sourceInstance !== expected.get('instance'))) {
          setResult({ key: sampleKey, failure: 'World population source or Space roster changed.' })
          next = setTimeout(refresh, 2000)
          return
        }
        setResult({ key: sampleKey, overview: sample })
      } catch (error) {
        if (lifetime.signal.aborted) return
        const failure = error instanceof Error ? error.message : 'World population unavailable.'
        if (isPermissionDenied(error)) {
          setResult({ key: sampleKey, failure })
          return
        }
        setResult((previous) => ({ key: sampleKey, overview: previous?.key === sampleKey ? previous.overview : undefined, failure }))
      }
      next = setTimeout(refresh, 2000)
    }
    void refresh()
    return () => { lifetime.abort(); clearTimeout(next) }
  }, [enabled, target, roster, connection.connectionId, sampleKey])

  return { overview, failure }
}

export function WorldPopulation({ open, onOpen, overview, failure, space, onSpace, authorized }: {
  open: boolean; onOpen: (open: boolean) => void; overview?: WorldOverviewReport; failure?: string;
  space: Space; onSpace: (id: string, source?: string) => void; authorized: boolean
}) {
  const { t, locale, number } = useI18n()
  const activeSample = overview?.spaces.find((sample) => sample.spaceId === space.id)
  const activeCells = activeSample?.cellPopulations
  const activeWorkers = activeSample?.workerPopulations
  const persistentTimers = activeSample?.persistentTimers
  const recordedTimers = persistentTimers !== undefined || activeSample?.positionedTimers !== undefined
  return <details className="world-population" onToggle={(event) => onOpen(event.currentTarget.open)}
    onKeyDown={(event) => {
      if (event.key !== 'Escape' || !event.currentTarget.open) return
      event.preventDefault()
      event.stopPropagation()
      event.currentTarget.open = false
      event.currentTarget.querySelector('summary')?.focus()
    }}>
    <summary className="tool-button">{t('population.title')}</summary>
    {open && <div className="world-population-menu map-aggregate-counts">
    {open && !overview && !failure && <p role="status">{t('population.loading')}</p>}
    {open && failure && <p role="alert" className="warning">{failure}{overview && ' ' + t('population.stale')}</p>}
    {open && overview && <>
      {overview.spaces.length > 0 ? <>
        <p>{t(overview.coverage === 'partial' ? authorized ? 'population.knownAuthorized' : 'population.known' : authorized ? 'population.authorized' : 'population.total')} <b data-testid="world-population">{number(BigInt(overview.knownLogicalCount))}</b></p>
        <p>{t(overview.spaces.length === 1 ? 'population.space' : 'population.independent')}</p>
      </> : <p role="status">{t('population.unavailable')}</p>}
      {overview.missingSpaces.length > 0 && <p role="status">{t('population.missing', { spaces: overview.missingSpaces.join(', ') })}</p>}
      <dl aria-label={t('population.spaces')}>{overview.spaces.map((sample) => <div key={sample.spaceId}>
        <dt>{sample.spaceId === space.id ? sample.spaceId : <button type="button" onClick={() => onSpace(sample.spaceId, sample.sourceConnection)}>{sample.spaceId}</button>}</dt>
        <dd>{number(BigInt(sample.logicalCount))} · <time dateTime={sample.sampledAt}>{new Date(sample.sampledAt).toLocaleTimeString(locale)}</time>
          {sample.scheduledMovers !== undefined && <div>{t('population.scheduled', { count: number(BigInt(sample.scheduledMovers)) })}</div>}
          {sample.plannedMovers !== undefined && <div>{t(sample.revision ? 'population.plannedCommitted' : 'population.planned', { count: number(BigInt(sample.plannedMovers)) })}</div>}
          {sample.committedMovers !== undefined && <div>{t('population.committed', { count: number(BigInt(sample.committedMovers)) })}</div>}
        </dd>
      </div>)}</dl>
      {activeWorkers && <table aria-label={t('population.workers')}>
        <thead><tr><th scope="col">{t('inspector.worker')}</th><th scope="col">{t('population.spatial')}</th><th scope="col">{t('population.authority')}</th></tr></thead>
        <tbody>{activeWorkers.map((worker) => <tr key={worker.workerId}>
          <th scope="row">{worker.workerId}</th><td>{number(BigInt(worker.spatialCount))}</td><td>{number(BigInt(worker.authorityCount))}</td>
        </tr>)}</tbody>
      </table>}
      {activeCells && <table aria-label={t('population.cells')}>
        <thead><tr><th scope="col">{t('timeline.cell')}</th><th scope="col">{t('population.spatial')}</th><th scope="col">{t('population.authority')}</th>
          {recordedTimers && <th scope="col" title={t('population.timersHint')}>{t('population.timers')}</th>}</tr></thead>
        <tbody>{activeCells.map((cell, index) => <tr key={cell.cellId}>
          <th scope="row">{cell.cellId}</th><td>{number(BigInt(cell.spatialCount))}</td><td>{number(BigInt(cell.authorityCount))}</td>
          {recordedTimers && <td>{number(BigInt(persistentTimers?.cells[index].count ?? cell.pendingTimers ?? '0'))}</td>}
        </tr>)}</tbody>
      </table>}
    </>}
    </div>}
  </details>
}
