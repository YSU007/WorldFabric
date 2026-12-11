import { elapsedTime, useI18n } from './i18n'
import { liveMapLabel, liveScenarioLabel } from './LiveWorldLauncher'
import { useEffect, useState } from 'react'
import { metricsSchema, request, scope, spatialTileSchema, type Connected, type Metric, type Space, type SpatialTilePage, type WorldOverviewReport } from './protocol'
import type { LiveWorldSession } from './LiveWorldLauncher'

export function LiveWorldSummary({ connection, space, session, overview, stale }: {
  connection: Connected
  space: Space
  session?: LiveWorldSession
  overview?: WorldOverviewReport
  stale: boolean
}) {
  const { t, locale, number } = useI18n()
  const [result, setResult] = useState<{ scope: string; page?: SpatialTilePage; failed?: boolean }>()
  const [diagnostics, setDiagnostics] = useState<{ scope: string; metrics: Metric[] }>()
  const query = scope(connection, space)
  const diagnosticScope = query.toString()
  query.set('view', 'committed')
  query.set('kind', 'player')
  query.set('level', '0')
  query.set('x', '0')
  query.set('y', '0')
  query.set('width', '1')
  query.set('height', '1')
  const target = query.toString()
  const id = connection.instanceId
  useEffect(() => {
    const life = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    async function read() {
      try {
        const page = await request('/spatial/tiles?' + target, spatialTileSchema,
          { signal: AbortSignal.any([life.signal, AbortSignal.timeout(2500)]) })
        if (life.signal.aborted) return
        if (page.instanceId !== id || page.entityKind !== 'player' || page.level !== 0 || page.coverage !== 'complete') {
          setResult({ scope: target, failed: true })
        } else {
          setResult({ scope: target, page })
        }
      } catch {
        if (life.signal.aborted) return
        setResult((prior) => ({ scope: target, failed: true, page: prior?.scope === target ? prior.page : undefined }))
      }
      timer = setTimeout(read, 2500)
    }
    void read()
    return () => { life.abort(); clearTimeout(timer) }
  }, [target, id])

  useEffect(() => {
    const life = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    async function read() {
      try {
        const metrics = await request('/diagnostics?' + diagnosticScope, metricsSchema,
          { signal: AbortSignal.any([life.signal, AbortSignal.timeout(2500)]) })
        if (!life.signal.aborted) setDiagnostics({ scope: diagnosticScope, metrics })
      } catch {
        if (!life.signal.aborted) setDiagnostics(undefined)
      }
      if (!life.signal.aborted) timer = setTimeout(read, 10_000)
    }
    void read()
    return () => { life.abort(); clearTimeout(timer) }
  }, [diagnosticScope])

  const current = result?.scope === target ? result : undefined
  const page = current?.page
  const movers = overview?.spaces.find((row) => row.spaceId === space.id)?.committedMovers
  const ticks = diagnostics?.scope === diagnosticScope ?
    diagnostics.metrics.filter(({ name }) => name === 'tick.attempts') : []
  return <section className="sidebar-section live-world-summary" aria-label={t('observation.sessionStatus')}>
    <h2>{session?.config.name ?? t('map.liveWorld')}</h2>
    <dl>
      <dt>{t('observation.state')}</dt><dd>{session ? t(`world.state.${session.state}`) : t('common.unavailable')}</dd>
      <dt>{t('observation.actualPlayers')}</dt><dd data-testid="live-player-count">{page ? number(BigInt(page.logicalCount)) : t('common.unavailable')}</dd>
      <dt>{t('observation.committedMovers')}</dt><dd>{movers === undefined ? t('common.unavailable') : stale ? t('observation.stale', { value: number(BigInt(movers)) }) : number(BigInt(movers))}</dd>
      <dt>{t('observation.workersReady')}</dt><dd>{session ? session.workersReady + ' / ' + session.config.workers : t('common.unavailable')}</dd>
      <dt>{t('observation.cells')}</dt><dd>{space.cells.length}</dd>
      <dt>{t('observation.openObservers')}</dt><dd>{session?.observersOpen ?? t('common.unavailable')}</dd>
      <dt>{t('observation.recentObservers')}</dt><dd title={t('observation.fiveSeconds')}>{session?.observersFresh ?? t('common.unavailable')}</dd>
      <dt>{t('observation.gatewaySessions')}</dt><dd>{session?.gatewaySessions ?? t('common.unavailable')}</dd>
      <dt>{t('observation.coverage')}</dt><dd>{overview ? stale ? t('observation.stale', { value: t(`observation.${overview.coverage}`) }) : t(`observation.${overview.coverage}`) : t('common.unavailable')}</dd>
    </dl>
    <details>
      <summary>{t('observation.runtimeDetails')}</summary>
      <dl>
        <dt>{t('observation.runtime')}</dt><dd>{connection.mode}</dd>
        {session && <>
          <dt>{t('launch.map')}</dt><dd>{liveMapLabel(t, session.config.map)}</dd>
          <dt>{t('launch.scenario')}</dt><dd>{liveScenarioLabel(t, { id: session.config.scenario, label: session.config.scenario })}</dd>
          <dt>{t('observation.uptime')}</dt><dd>{session.startedAt ?
            elapsedTime(locale, Date.now() - Date.parse(session.startedAt)) : t('common.unavailable')}</dd>
          <dt>{t('observation.health')}</dt><dd>{session.health ?? t('common.unavailable')}</dd>
        </>}
        <dt>{t('observation.ticks')}</dt><dd>{ticks.length ? ticks.map(({ scope, value }) =>
          <div key={scope}>{scope} · {BigInt(value).toLocaleString()}</div>) : t('common.unavailable')}</dd>
        <dt>{t('observation.playerSample')}</dt><dd>{page ? <time dateTime={page.sampledAt}>{new Date(page.sampledAt).toLocaleTimeString(locale)}</time> : t('common.unavailable')}</dd>
      </dl>
    </details>
    {current?.failed && <p className="warning" role="status">{page ? t('observation.playerCountStale') : t('observation.playerCountUnavailable')}</p>}
  </section>
}
