import { useEffect, useState, type RefObject } from 'react'
import { eventSeverity, failureReason, handoffStage, readNativePage } from './nativeObservation'
import type { Cursor } from './nativeObservation'
import { isPermissionDenied } from './protocol'
import type { Connected, RuntimeEvent, Space } from './protocol'
import { selectEntity, useWorld } from './store'

type TimelineEvent = RuntimeEvent & { collectedAt?: string; receivedAt?: string }
export type EventGenerations = { scope: string; instanceId: string; sources: Map<string, string> }

const scopes = {
  entityId: 'Entity', sourceId: 'Source', workerId: 'Worker', cellId: 'Cell', worldId: 'World', commandId: 'Command',
  migrationId: 'Migration', traceId: 'Trace', correlationId: 'Correlation', timerId: 'Timer', operationId: 'Operation', replicaRef: 'Replica hold',
} as const
type Scope = keyof typeof scopes
export type EventFocus = { value: string; field: Scope | '' }
const identifierFields = Object.keys(scopes) as Scope[]

function payloadString(event: TimelineEvent, field: string) {
  const payload = event.payload
  if (!payload || typeof payload !== 'object') return undefined
  const value = (payload as Record<string, unknown>)[field]
  return typeof value === 'string' ? value : undefined
}

function eventIdentifier(event: TimelineEvent, field: Scope) {
  if (field === 'replicaRef') return payloadString(event, field)
  if (field === 'timerId') return event.timerId ?? payloadString(event, field)
  return event[field]
}

const origins = { 'native.runtime': 'Runtime', 'sample.derived': 'Sample-derived' } as const
const eventClasses = { lifecycle: 'Lifecycle', diagnostic: 'Diagnostic', observation: 'Observation' } as const

function useNativeEvents(connection: Connected, space: Space, generations: RefObject<EventGenerations | undefined>) {
  const [events, setEvents] = useState<TimelineEvent[]>([])
  const [status, setStatus] = useState({ gaps: [] as string[], unavailable: [] as string[], denied: [] as string[], loading: true })
  const { instanceId, worldId, connectionId } = connection
  const spaceId = space.id
  const sourceKey = JSON.stringify(connection.eventSources ?? [])
  const supported = !!connection.eventSources?.length
  // Attached connections are fixed. Scope the last source generations to their registration, World and Space.
  const generationScope = supported && connection.studioMode !== 'sandbox' ? JSON.stringify([connectionId, worldId, spaceId]) : ''

  useEffect(() => {
    if (!supported) return
    const sources: string[] = JSON.parse(sourceKey)
    const abort = new AbortController()
    const cursors = new Map<string, Cursor>()
    const last = generations.current
    const previous = generationScope && last?.scope === generationScope ? last : undefined
    const current = { scope: generationScope, instanceId, sources: new Map<string, string>() }
    if (generationScope) {
      if (previous) {
        for (const worker of sources) {
          const generation = previous.sources.get(worker)
          if (!generation) continue
          current.sources.set(worker, generation)
          if (previous.instanceId !== instanceId) {
            // Fetch the retained page again. The source will mark any generation change.
            cursors.set(worker, { generation, sequence: '0', dropped: '0' })
          }
        }
      }
      generations.current = current
    }
    const gaps = new Set<string>()
    let timer: ReturnType<typeof setTimeout>
    async function poll() {
      const pages = await Promise.allSettled(sources.map(async (worker) => {
        return readNativePage({ instanceId, worldId, spaceId, connectionId }, worker, cursors.get(worker), abort.signal)
      }))
      if (abort.signal.aborted) return
      const receivedAt = new Date().toISOString()
      const rows: TimelineEvent[] = []
      const unavailable: string[] = []
      const denied: string[] = []
      let more = false
      pages.forEach((result, index) => {
        const worker = sources[index]
        if (result.status === 'rejected') {
          if (isPermissionDenied(result.reason)) {
            denied.push(worker)
            cursors.delete(worker)
            current.sources.delete(worker)
            for (const gap of gaps) {
              if (gap.startsWith(worker + ' · ')) gaps.delete(gap)
            }
          } else {
            unavailable.push(worker)
          }
          return
        }
        const page = result.value
        cursors.set(worker, page.next)
        if (generationScope) current.sources.set(worker, page.next.generation)
        for (const gap of page.gap ?? []) gaps.add(worker + ' · ' + gap.replaceAll('_', ' '))
        rows.push(...page.events.map((event) => ({ ...event, collectedAt: page.collectedAt, receivedAt })))
        more ||= page.more
      })
      if (rows.length || denied.length) setEvents((previous) => {
        const retained = previous.filter((event) => !denied.includes(event.sourceId))
        const merged = new Map(retained.map((event) => [event.eventId, event]))
        for (const row of rows) merged.set(row.eventId, row)
        return Array.from(merged.values()).slice(-512)
      })
      setStatus({ gaps: [...gaps], unavailable, denied, loading: false })
      timer = setTimeout(poll, more ? 150 : 1000)
    }
    void poll()
    return () => {
      abort.abort()
      clearTimeout(timer)
    }
  }, [instanceId, worldId, spaceId, sourceKey, supported, connectionId, generationScope, generations])

  return { events, ...status, supported }
}

export function Timeline({ connection, space, focus, onTrace, onNode, resyncViewport, resyncStatus, generations }: {
  connection: Connected; space: Space; focus: EventFocus; onTrace?: (id: string) => void; onNode?: (id: string) => void
  generations: RefObject<EventGenerations | undefined>
  resyncViewport?: () => void; resyncStatus?: 'pending' | 'complete' | 'failed'
}) {
  const received = useWorld((s) => s.events)
  const drops = useWorld((s) => s.eventDrops)
  const viewportDrops = useWorld((s) => s.viewportEventDrops)
  const selected = useWorld((s) => s.selected)
  const native = useNativeEvents(connection, space, generations)
  const [paused, pause] = useState<TimelineEvent[]>()
  const hasNativeLocalTimers = native.supported && connection.mode === 'in-process' && connection.eventTypes.includes('timer.fired')
  const sampled = hasNativeLocalTimers ? received.filter((event) => !event.type.startsWith('timer.')) : received
  const combined: TimelineEvent[] = [...sampled, ...native.events].sort((a, b) => Date.parse(a.timestamp) - Date.parse(b.timestamp))
  const [type, setType] = useState('')
  const [filter, setFilter] = useState(focus.value)
  const [field, setField] = useState<Scope | ''>(focus.field)
  const [origin, setOrigin] = useState('')
  const [eventClass, setEventClass] = useState('')
  const [severity, setSeverity] = useState('')
  const [entityOnly, setEntityOnly] = useState(false)
  const [minutes, setMinutes] = useState('0')
  useEffect(() => {
    setFilter(focus.value)
    setField(focus.field)
    setType('')
    setOrigin('')
    setEventClass('')
    setSeverity('')
    setEntityOnly(false)
    setMinutes('0')
    pause(undefined)
  }, [focus])
  useEffect(() => {
    if (!native.denied.length) return
    pause((snapshot) => {
      const allowed = snapshot?.filter((event) => event.eventOrigin !== 'native.runtime' ||
        !native.denied.includes(event.sourceId))
      return allowed?.length === snapshot?.length ? snapshot : allowed
    })
  }, [native.denied])
  const retained = paused ?? combined
  const events = native.denied.length ? retained.filter((event) => event.eventOrigin !== 'native.runtime' ||
    !native.denied.includes(event.sourceId)) : retained
  const boundary = minutes === '0' ? 0 : Date.now() - Number(minutes) * 60_000
  const query = filter.trim()
  const availableNodes = new Set([...(connection.eventSources ?? []), ...space.cells.flatMap((cell) => cell.worker ? [cell.worker] : [])])
  const matchesCell = (event: TimelineEvent, cell: string) => event.cellId === cell || event.relatedCells?.includes(cell)
  const shown = events.filter((event) =>
    (!type || event.type === type) && (!entityOnly || event.entityId === selected) && Date.parse(event.timestamp) >= boundary &&
    (!origin || origin === event.eventOrigin) && (!eventClass || eventClass === event.eventClass) && (!severity || severity === eventSeverity(event)) &&
    (!query || (field ? (field === 'cellId' ? matchesCell(event, query) : eventIdentifier(event, field) === query) :
      [...identifierFields.map((key) => eventIdentifier(event, key)), ...(event.relatedCells ?? [])].some((key) => key?.includes(query)))),
  )
  function exportEvents() {
    const file = new Blob([JSON.stringify(shown, null, 2)], { type: 'application/json' })
    const url = URL.createObjectURL(file)
    const link = document.createElement('a')
    link.href = url
    link.download = 'worldfabric-events.json'
    link.click()
    setTimeout(() => URL.revokeObjectURL(url), 1000)
  }
  const eventsLoading = native.supported && native.loading
  const eventCoverageAvailable = !native.denied.length && !native.unavailable.length

  return <section className="timeline" aria-label="Event Timeline">
    <div className="timeline-filters">
      <select aria-label="Event type" value={type} onChange={(e) => setType(e.currentTarget.value)}>
        <option value="">All events</option>
        {[...new Set([...connection.eventTypes, ...events.map((event) => event.type)])].map((kind) => <option key={kind}>{kind}</option>)}
      </select>
      <select aria-label="Event scope field" value={field} onChange={(event) => setField(event.currentTarget.value as Scope | '')}>
        <option value="">Any identifier</option>
        {Object.entries(scopes).map(([key, label]) => <option key={key} value={key}>{label}</option>)}
      </select>
      <input aria-label="Event scope filter" placeholder="Find identifier" value={filter} onChange={(e) => setFilter(e.currentTarget.value)} />
      <select aria-label="Event origin" value={origin} onChange={(event) => setOrigin(event.currentTarget.value)}>
        <option value="">All origins</option>
        {Object.entries(origins).map(([key, label]) => <option key={key} value={key}>{label}</option>)}
      </select>
      <select aria-label="Event class" value={eventClass} onChange={(event) => setEventClass(event.currentTarget.value)}>
        <option value="">All classes</option>
        {Object.entries(eventClasses).map(([key, label]) => <option key={key} value={key}>{label}</option>)}
      </select>
      <select aria-label="Event severity" value={severity} onChange={(event) => setSeverity(event.currentTarget.value)}>
        <option value="">All severities</option>
        {['Info', 'Warning', 'Error'].map((level) => <option key={level}>{level}</option>)}
      </select>
      <select aria-label="Time range" value={minutes} onChange={(e) => setMinutes(e.currentTarget.value)}>
        <option value="0">All retained</option><option value="1">Last minute</option><option value="5">Last 5 minutes</option>
      </select>
      <label><input type="checkbox" checked={entityOnly} disabled={!selected}
        onChange={(e) => setEntityOnly(e.currentTarget.checked)} /> Selected entity</label>
      <button onClick={() => pause(paused ? undefined : combined)}>{paused ? 'Resume feed' : 'Pause feed'}</button>
      <button disabled={!shown.length} onClick={exportEvents}>Export events</button>
    </div>
    {eventsLoading && <p className="module-empty" role="status">Connecting to Runtime event sources.</p>}
    {!native.supported && <p className="module-empty">Native Runtime events are unavailable for this connection.</p>}
    {native.denied.length > 0 && <p className="warning module-empty" role="alert">Event access denied: {native.denied.join(', ')}</p>}
    {native.unavailable.length > 0 && <p className="warning module-empty">Event source unavailable: {native.unavailable.join(', ')}</p>}
    {native.gaps.length > 0 && <div className="event-recovery module-empty">
      <span className="warning">Event history gap: {native.gaps.join(', ')}</span>
      {resyncViewport && <button onClick={resyncViewport} disabled={resyncStatus === 'pending'}>Resync viewport</button>}
      {resyncStatus && <span role="status">{
        resyncStatus === 'pending' ? 'Waiting for viewport snapshot' :
          resyncStatus === 'complete' ? 'Viewport resynchronized from a fresh snapshot' : 'Viewport resync failed'
      }</span>}
    </div>}
    {viewportDrops > 0 && <p className="warning module-empty">{viewportDrops} sample-derived viewport events omitted.</p>}
    {!hasNativeLocalTimers && drops !== "0" && <p className="warning module-empty">Some timer events were dropped before collection.</p>}
    {!eventsLoading && eventCoverageAvailable && !shown.length &&
      <p className="module-empty">No matching events in this subscription.</p>}
    <div className="event-list">
      {shown.slice().reverse().map((event) => {
        const level = eventSeverity(event)
        const reason = failureReason(event)
        const operationScope = typeof event.payload === 'object' && event.payload && 'operationScope' in event.payload
          && typeof event.payload.operationScope === 'string' ? event.payload.operationScope : undefined
        const authorityOnly = typeof event.payload === 'object' && event.payload && 'authorityOnly' in event.payload
          && event.payload.authorityOnly === true
        const commandId = event.commandId
        const timerId = eventIdentifier(event, 'timerId')
        const replicaRef = eventIdentifier(event, 'replicaRef')
        const supplier = event.type.startsWith('ghost.') ? payloadString(event, 'supplierWorker') : undefined
        const node = availableNodes.has(event.sourceId) ? event.sourceId : event.workerId
        return <details className="event" key={event.eventId}>
          <summary><time dateTime={event.timestamp}>{new Date(event.timestamp).toLocaleTimeString()}</time>
            <span className={event.type.includes('authority') ? 'event-authority' : ''}>{event.type}{handoffStage(event) && ' · ' + handoffStage(event)}</span>
            <span>{origins[event.eventOrigin as keyof typeof origins] ?? 'Unspecified'}</span>
            <span>{event.workerId ?? event.cellId ?? event.sourceId}</span>
            <span className={level === 'Info' ? '' : 'warning'}>{level}</span>
            {event.entityId && <span>#{event.entityId}</span>}</summary>
          <dl className="event-details">
            {event.eventClass && <><dt>Class</dt><dd>{eventClasses[event.eventClass as keyof typeof eventClasses] ?? event.eventClass}</dd></>}
            {operationScope && <><dt>Operation scope</dt><dd>{operationScope}</dd></>}
            {event.operationId && <><dt>Operation ID</dt><dd>{event.operationId}</dd></>}
            {authorityOnly && <><dt>Handoff type</dt><dd>Authority-only offload</dd></>}
            {reason && <><dt>Failure reason</dt><dd>{reason}</dd></>}
            {timerId && <><dt>Timer</dt><dd>{timerId}</dd></>}
            {supplier && <><dt>Replica supplier</dt><dd>{supplier}</dd></>}
            {replicaRef && <><dt>Replica hold</dt><dd>{replicaRef}</dd></>}
            <dt>Occurred</dt><dd><time dateTime={event.timestamp}>{event.timestamp}</time></dd>
            {event.collectedAt && <><dt>Collected</dt><dd><time dateTime={event.collectedAt}>{event.collectedAt}</time></dd></>}
            {event.receivedAt && <><dt>Received</dt><dd><time dateTime={event.receivedAt}>{event.receivedAt}</time></dd></>}
          </dl>
          {replicaRef && <button onClick={() => {
            setType('')
            setField('replicaRef')
            setFilter(replicaRef)
          }}>Related replica events</button>}
          {commandId && <button onClick={() => {
            setType('')
            setField('commandId')
            setFilter(commandId)
          }}>Related command events</button>}
          {event.entityId && <button onClick={() => selectEntity(event.entityId!)}>Inspect entity</button>}
          {node && onNode && <button onClick={() => onNode(node)}>Inspect node</button>}
          {event.traceId && onTrace && <button onClick={() => onTrace(event.traceId!)}>Inspect trace</button>}
          <pre>{JSON.stringify(event, null, 2)}</pre>
        </details>
      })}
    </div>
  </section>
}
