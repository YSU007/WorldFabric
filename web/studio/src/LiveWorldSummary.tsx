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
  return <section className="sidebar-section live-world-summary" aria-label="Live session status">
    <h2>{session?.config.name ?? 'LIVE WORLD'}</h2>
    <dl>
      <dt>State</dt><dd>{session?.state ?? 'Unavailable'}</dd>
      <dt>Actual Players</dt><dd data-testid="live-player-count">{page ? BigInt(page.logicalCount).toLocaleString() : 'Unavailable'}</dd>
      <dt>Committed movers</dt><dd>{movers === undefined ? 'Unavailable' : BigInt(movers).toLocaleString()}{stale && movers !== undefined ? ' (stale)' : ''}</dd>
      <dt>Workers ready</dt><dd>{session ? session.workersReady + ' / ' + session.config.workers : 'Unavailable'}</dd>
      <dt>Cells</dt><dd>{space.cells.length}</dd>
      <dt>Open Observers</dt><dd>{session?.observersOpen ?? 'Unavailable'}</dd>
      <dt>Recent Observers</dt><dd title="Actual samples in the last five seconds">{session?.observersFresh ?? 'Unavailable'}</dd>
      <dt>Gateway sessions</dt><dd>{session?.gatewaySessions ?? 'Unavailable'}</dd>
      <dt>Coverage</dt><dd>{overview ? overview.coverage + (stale ? ' (stale)' : '') : 'Unavailable'}</dd>
    </dl>
    <details>
      <summary>Runtime details</summary>
      <dl>
        <dt>Runtime</dt><dd>{connection.mode}</dd>
        {session && <>
          <dt>Map</dt><dd>{session.config.map.name}</dd>
          <dt>Scenario</dt><dd>{session.config.scenario.replaceAll('-', ' ')}</dd>
          <dt>Uptime</dt><dd>{session.startedAt ?
            Math.max(0, Math.floor((Date.now() - Date.parse(session.startedAt)) / 1000)).toLocaleString() + ' s' : 'Unavailable'}</dd>
          <dt>Health</dt><dd>{session.health ?? 'Unavailable'}</dd>
        </>}
        <dt>Worker tick attempts</dt><dd>{ticks.length ? ticks.map(({ scope, value }) =>
          <div key={scope}>{scope} · {BigInt(value).toLocaleString()}</div>) : 'Unavailable'}</dd>
        <dt>Player count sample</dt><dd>{page ? <time dateTime={page.sampledAt}>{new Date(page.sampledAt).toLocaleTimeString()}</time> : 'Unavailable'}</dd>
      </dl>
    </details>
    {current?.failed && <p className="warning" role="status">{page ? 'Player count stale.' : 'Complete Player count unavailable.'}</p>}
  </section>
}
