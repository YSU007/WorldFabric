import { useEffect, useState } from 'react'
import { eventPageSchema, isPermissionDenied, request, scope, traceAssociationPageSchema, traceReportSchema } from './protocol'
import type { Connected, ObserverSource, RuntimeEvent, Space, TraceReport } from './protocol'
import { failureReason } from './nativeObservation'

const validID = /^[0-9a-f]{32}$/

type SearchBy = 'trace' | 'command' | 'migration' | 'entity' | 'correlation'
export type TraceSearch = {
  by: SearchBy
  id: string
  observer?: { id: string; field: 'observerId' | 'playerObserver'; source: ObserverSource }
}

function validSearch(by: SearchBy, input: string) {
  if (by === 'trace') return validID.test(input)
  if (by === 'entity') return /^[1-9][0-9]{0,19}$/.test(input) && BigInt(input) <= 0xffff_ffff_ffff_ffffn
  return input.length > 0 && new TextEncoder().encode(input).length <= 256
}

export function TraceExplorer({ connection, space, initial, onEvents, onEntity, onNode }: {
  connection: Connected; space: Space; initial: TraceSearch; onEvents: (id: string) => void; onEntity: (id: string) => void; onNode?: (id: string) => void
}) {
  const [input, setInput] = useState(initial.id)
  const [searchBy, setSearchBy] = useState<SearchBy>(initial.by)
  const [query, setQuery] = useState({ ...initial, request: 0 })
  const [report, setReport] = useState<TraceReport>()
  const [matches, setMatches] = useState<{ ids: string[]; partial: boolean }>()
  const [linkedEntities, setLinkedEntities] = useState<string[]>([])
  const [failures, setFailures] = useState<{ event: RuntimeEvent; reason: string }[]>([])
  const [error, setError] = useState('')
  const [deniedSources, setDeniedSources] = useState<string[]>([])
  const [unavailableSources, setUnavailableSources] = useState<string[]>([])
  const [loading, setLoading] = useState(false)
  const params = scope(connection, space).toString()
  const eventSources = JSON.stringify(connection.eventSources ?? [])
  const supported = connection.queries.includes('trace-query')

  useEffect(() => {
    if (!supported || !validSearch(query.by, query.id)) return
    const abort = new AbortController()
    const expected = new URLSearchParams(params)
    setReport(undefined)
    setError('')
    setMatches(undefined)
    setLinkedEntities([])
    setFailures([])
    setDeniedSources([])
    setUnavailableSources([])
    setLoading(true)
    async function load() {
      let trace: TraceReport | undefined
      if (query.by === 'trace') {
        const traceParams = new URLSearchParams(params)
        if (query.observer) {
          traceParams.set('source', query.observer.source.id)
          traceParams.set('sourceInstance', query.observer.source.instanceId)
        }
        const data = await request('/traces/' + query.id + '?' + traceParams, traceReportSchema, { signal: abort.signal })
        if (data.traceId !== query.id || data.worldId !== expected.get('world') || data.spaceId !== expected.get('space')) {
          throw new Error('Trace source returned a different scope.')
        }
        if (abort.signal.aborted) return
        trace = data
        setReport(data)
      }
      const sources: string[] = query.observer ? [query.observer.source.id] : JSON.parse(eventSources)
      const pages = await Promise.allSettled(sources.map(async (worker) => {
        const filter = new URLSearchParams(params)
        filter.set('worker', worker)
        filter.set(query.by, query.id)
        if (query.by === 'trace') {
          if (query.observer) {
            filter.set('source', query.observer.source.id)
            filter.set('sourceInstance', query.observer.source.instanceId)
            filter.set(query.observer.field === 'playerObserver' ? 'playerObserver' : 'debugObserver', query.observer.id)
          }
          const page = await request('/events?' + filter, eventPageSchema, { signal: abort.signal })
          const generation = !query.observer && trace?.sources.find((source) => (source.sourceId ?? source.workerId) === worker)?.generation
          if (page.sourceId !== worker || (generation && page.next.generation !== generation) || page.events.some((event) =>
            event.sourceId !== worker || event.sourceGeneration !== page.next.generation || event.worldId !== expected.get('world') ||
            event.spaceId !== expected.get('space') || event.traceId !== query.id ||
            (query.observer && event.instanceId !== query.observer.source.instanceId),
          )) throw new Error('Event source returned a different scope.')
          return { ...page, traceIds: [] as string[] }
        }

        const page = await request('/traces/associations?' + filter, traceAssociationPageSchema, { signal: abort.signal })
        if (page.sourceId !== worker || page.worldId !== expected.get('world') || page.spaceId !== expected.get('space')) {
          throw new Error('Trace association source returned a different scope.')
        }
        return { ...page, events: [] as RuntimeEvent[] }
      }))
      if (abort.signal.aborted) return
      const ids = new Set<string>()
      const entities = new Set<string>()
      const reasons: { event: RuntimeEvent; reason: string }[] = []
      const denied: string[] = []
      const unavailable: string[] = []
      let partial = false
      let collected = false
      for (const [index, result] of pages.entries()) {
        if (result.status === 'rejected') {
          if (isPermissionDenied(result.reason)) denied.push(sources[index])
          else unavailable.push(sources[index])
          partial = true
          continue
        }
        collected = true
        const page = result.value
        partial ||= page.more || !!page.gap?.length || page.overwritten !== '0' || page.next.dropped !== '0'
        for (const id of page.traceIds) ids.add(id)
        for (const event of page.events) {
          if (event.entityId && validSearch('entity', event.entityId)) entities.add(event.entityId)
          if (reasons.length < 32) {
            const reason = failureReason(event)
            if (reason) reasons.push({ event, reason })
          }
        }
      }
      setDeniedSources(denied)
      setUnavailableSources(unavailable)
      if (query.by === 'trace') {
        setLinkedEntities([...entities].slice(0, 32))
        setFailures(reasons)
      } else if (collected) {
        setMatches({ ids: [...ids], partial })
      }
    }
    load().catch((err: Error) => {
      if (!abort.signal.aborted) setError(err.message)
    }).finally(() => {
      if (!abort.signal.aborted) setLoading(false)
    })
    return () => abort.abort()
  }, [eventSources, params, query, supported])

  const normalized = searchBy === 'trace' ? input.trim().toLowerCase() : input.trim()
  function search(by: SearchBy, id: string) {
    setQuery((previous) => ({ by, id, request: previous.request + 1 }))
  }

  return <section className="trace-explorer" aria-label="Trace Explorer">
    {supported ? <>
      <form className="metric-options" onSubmit={(event) => {
        event.preventDefault()
        if (validSearch(searchBy, normalized)) search(searchBy, normalized)
      }}>
        <select aria-label="Search traces by" value={searchBy} onChange={(event) => setSearchBy(event.currentTarget.value as SearchBy)}>
          <option value="trace">Trace ID</option>
          <option value="command">Command ID</option>
          <option value="migration">Migration ID</option>
          <option value="correlation">Correlation ID</option>
          <option value="entity">Entity ID</option>
        </select>
        <input aria-label="Trace search value" spellCheck={false} value={input} maxLength={256}
          onChange={(event) => setInput(event.currentTarget.value)} />
        <button disabled={!validSearch(searchBy, normalized) || loading}>Find trace</button>
      </form>
      {loading && <p className="module-empty" role="status">Loading trace data.</p>}
      {error && <p className="warning module-empty" role="alert">{error}</p>}
      {deniedSources.length > 0 && <p className="warning module-empty" role="alert">Related event access denied: {deniedSources.join(', ')}</p>}
      {unavailableSources.length > 0 && <p className="warning module-empty" role="status">Related event sources unavailable: {unavailableSources.join(', ')}</p>}
      {!connection.eventSources?.length && <p className="module-empty">This Runtime advertises no sources for related Trace searches.</p>}
      {matches && <section className="trace-matches" aria-label="Matching trace IDs">
        {matches.partial && <p className="warning">Event history is partial. Associated traces may be missing.</p>}
        {!matches.ids.length && <p>No linked trace IDs in the retained native events.</p>}
        {matches.ids.map((id) => <button key={id} onClick={() => search('trace', id)}>{id}</button>)}
      </section>}
      {report && <>
        <div className="trace-matches">
          <button onClick={() => onEvents(report.traceId)}>Find related events</button>
          {linkedEntities.map((id) => <button key={id} onClick={() => onEntity(id)}>Inspect entity #{id}</button>)}
        </div>
        {!!failures.length && <ul aria-label="Runtime failure evidence">
          {failures.map(({ event, reason }) => {
            const span = report.spans.find((span) => span.spanId === event.spanId &&
              (span.sourceId ?? span.workerId) === event.sourceId)
            return <li key={event.sourceId + '/' + event.eventId}>
              {event.sourceId} · {event.type} · <code>{reason}</code>
              {span?.httpStatus && ' · HTTP ' + span.httpStatus}
            </li>
          })}
        </ul>}
        <TraceWaterfall report={report} onEntity={onEntity} onNode={onNode} onTrace={(id) => {
          setInput(id)
          setSearchBy('trace')
          search('trace', id)
        }} />
      </>}
    </> : <p className="module-empty">Connected Runtime has no trace retention.</p>}
  </section>
}

const analysisWarnings: Record<string, string> = {
  'missing-parent': 'Some parent spans are missing from the capture.',
  'source-unavailable': 'One or more sources could not contribute spans.',
  'capture-limited': 'Retention, truncation or capture loss may hide spans.',
  'retention-expired': 'A source confirmed that spans for this trace aged out.',
  'multiple-fragments': 'The capture contains disconnected fragments.',
  'outside-parent': 'A child timestamp falls outside its parent interval.',
  'clock-skew-possible': 'Cross-node timestamps suggest possible clock skew or asynchronous work.',
  'overlapping-children': 'Overlapping child intervals limit the wall-time estimate.',
  'invalid-span': 'The capture contains an invalid span.',
  'invalid-causality': 'The capture contains a cyclic parent relationship.',
}

const transportErrors = {
  timeout: 'Transport timeout',
  canceled: 'Transport canceled',
  transport_error: 'Transport error',
}

function durationMs(nanoseconds: string | bigint) {
  return (Number(nanoseconds) / 1e6).toFixed(2) + ' ms'
}

export function TraceWaterfall({ report, onTrace, onEntity, onNode }: {
  report: TraceReport; onTrace?: (id: string) => void; onEntity?: (id: string) => void; onNode?: (id: string) => void
}) {
  const spans = [...report.spans].sort((a, b) => {
    const x = BigInt(a.startTimeNs), y = BigInt(b.startTimeNs)
    return x < y ? -1 : x > y ? 1 : a.spanId.localeCompare(b.spanId)
  })
  const indexed = new Map(spans.map((span) => [span.spanId, span]))
  const observedNodes = new Set(report.sources.filter((source) => source.status === 'collected')
    .map((source) => source.sourceId ?? source.workerId))
  const analysis = report.analysis?.method === 'non-overlapping-parent-chain-v1' ? report.analysis : undefined
  const path = new Set(analysis?.path)
  const children = new Map<string, typeof spans>()
  for (const span of spans) {
    if (!span.parentSpanId) continue
    const rows = children.get(span.parentSpanId) ?? []
    rows.push(span)
    children.set(span.parentSpanId, rows)
  }
  function revealSpan(id: string) {
    const row = document.getElementById('trace-span-' + id)
    if (!(row instanceof HTMLDetailsElement)) return
    row.open = true
    row.scrollIntoView({ block: 'nearest' })
    row.querySelector('summary')?.focus()
  }
  const start = spans.length ? BigInt(spans[0].startTimeNs) : 0n
  const end = spans.reduce((value, span) => BigInt(span.endTimeNs) > value ? BigInt(span.endTimeNs) : value, start)
  const duration = Math.max(1, Number(end - start))
  const incomplete = spans.some((span) => span.parentSpanId && !indexed.has(span.parentSpanId))
  const skew = spans.some((span) => {
    const parent = span.parentSpanId && indexed.get(span.parentSpanId)
    return parent && (parent.sourceId ?? parent.workerId) !== (span.sourceId ?? span.workerId) && BigInt(span.startTimeNs) < BigInt(parent.startTimeNs)
  })
  return <>
    <div className="trace-sources">
      {report.sources.map((source) => <span key={source.sourceId ?? source.workerId} title={source.oldestRetained && 'Oldest retained span ' + source.oldestRetained}>
        {source.sourceId ?? source.workerId} · {source.status}
        {source.truncated && ' · truncated'}
        {source.expired && ' · retention expired'}
        {source.dropped !== '0' && ' · capture gaps'}
        {source.retentionSeconds && ' · ' + source.retentionSeconds + ' s retention'}
        {source.sampling === 'parent-based-all-local-roots' && ' · parent-based sampling'}
      </span>)}
    </div>
    {!spans.length && <p className="module-empty">{report.sources.some((source) => source.expired) ?
      'Known spans expired from retention.' : 'No retained spans for this trace.'}</p>}
    {!analysis && incomplete && <p className="warning module-empty">Some parent spans are missing from this capture.</p>}
    {!analysis && skew && <p className="warning module-empty">Cross-node timestamps suggest possible clock skew.</p>}
    {analysis?.rootSpanId && <section className="trace-critical-path" aria-label="Observed critical path">
      <strong>Observed critical path</strong>
      <span>{durationMs(analysis.coveredDurationNs)} covered / {durationMs(analysis.rootDurationNs)} root</span>
      <button onClick={() => revealSpan(analysis.rootSpanId!)}>Show path root</button>
      {analysis.limitations.map((warning) => analysisWarnings[warning] &&
        <span key={warning} className="warning">{analysisWarnings[warning]}</span>)}
    </section>}
    <div className="trace-spans">
      {spans.map((span) => {
        const node = span.sourceId ?? span.workerId
        const failure = span.transportError ? transportErrors[span.transportError] : span.error ? 'Failed span' : undefined
        const durationLabel = span.name.startsWith('storage.etcd.') ? 'Storage request duration'
          : span.kind === 3 ? 'RPC client duration' : 'Span duration'
        const elapsed = BigInt(span.endTimeNs) - BigInt(span.startTimeNs)
        const left = Number(BigInt(span.startTimeNs) - start) / duration * 100
        const width = Number(elapsed) / duration * 100
        const parent = span.parentSpanId ? indexed.get(span.parentSpanId) : undefined
        const links = span.links?.filter((link) => link.traceId === report.traceId ? indexed.has(link.spanId) : !!onTrace)
        return <details key={node + '/' + span.spanId} id={'trace-span-' + span.spanId}
          className={path.has(span.spanId) ? 'trace-span trace-on-path' : 'trace-span'}>
          <summary>
            <span title={span.name}>{span.name}
              {(span.httpStatus ?? 0) >= 400 && <span className="warning"> · HTTP {span.httpStatus}</span>}
            </span>
            <span>{node}</span>
            <div className="trace-track"><i className={span.error ? 'trace-failed' : ''} role={span.error ? 'img' : undefined}
              aria-label={failure} title={failure} style={{ left: left + '%', width: width + '%' }} /></div>
            <span title={durationLabel}>{durationMs(elapsed)}</span>
          </summary>
          {(parent || children.has(span.spanId)) && <div className="trace-matches">
            {parent && <button onClick={() => revealSpan(parent.spanId)}>Parent: {parent.name} · {parent.sourceId ?? parent.workerId}</button>}
            {children.get(span.spanId)?.map((child) => <button key={child.spanId}
              onClick={() => revealSpan(child.spanId)}>Child: {child.name} · {child.sourceId ?? child.workerId}</button>)}
          </div>}
          {!!links?.length && <div className="trace-matches" aria-label="Span links">
            {links.map((link) => <button key={link.traceId + '/' + link.spanId}
              onClick={() => link.traceId === report.traceId ? revealSpan(link.spanId) : onTrace?.(link.traceId)}>
              Open linked trace <code>{link.traceId.slice(0, 10)}</code>
            </button>)}
          </div>}
          {node && onNode && observedNodes.has(node) &&
            <button onClick={() => onNode(node)}>Inspect node {node}</button>}
          {span.entityId && onEntity && <button onClick={() => onEntity(span.entityId!)}>
            Inspect span entity #{span.entityId}
          </button>}
          <pre>{JSON.stringify(span, null, 2)}</pre>
        </details>
      })}
    </div>
  </>
}
