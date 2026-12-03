import { useState } from 'react'
import type { RuntimeEvent } from './protocol'
import { selectEntity, useWorld } from './store'

export function Timeline() {
  const received = useWorld((s) => s.events)
  const drops = useWorld((s) => s.eventDrops)
  const selected = useWorld((s) => s.selected)
  const [paused, pause] = useState<RuntimeEvent[]>()
  const [type, setType] = useState('')
  const [filter, setFilter] = useState('')
  const [entityOnly, setEntityOnly] = useState(false)
  const [minutes, setMinutes] = useState('0')
  const events = paused ?? received
  const boundary = minutes === '0' ? 0 : Date.now() - Number(minutes) * 60_000
  const shown = events.filter((e) =>
    (!type || e.type === type) && (!entityOnly || e.entityId === selected) && Date.parse(e.timestamp) >= boundary &&
    (!filter || [e.entityId, e.workerId, e.cellId, e.worldId, e.traceId, e.correlationId].some((key) => key?.includes(filter))),
  )
  return <div className="timeline">
    <div className="timeline-filters">
      <select aria-label="Event type" value={type} onChange={(e) => setType(e.currentTarget.value)}>
        <option value="">All events</option>
        {[...new Set(events.map((e) => e.type))].map((kind) => <option key={kind}>{kind}</option>)}
      </select>
      <input aria-label="Event scope filter" placeholder="Entity, Cell, Worker or trace" value={filter} onChange={(e) => setFilter(e.currentTarget.value)} />
      <select aria-label="Time range" value={minutes} onChange={(e) => setMinutes(e.currentTarget.value)}>
        <option value="0">All retained</option><option value="1">Last minute</option><option value="5">Last 5 minutes</option>
      </select>
      <label><input type="checkbox" checked={entityOnly} disabled={!selected}
        onChange={(e) => setEntityOnly(e.currentTarget.checked)} /> Selected entity</label>
      <button onClick={() => pause(paused ? undefined : [...received])}>{paused ? 'Resume feed' : 'Pause feed'}</button>
    </div>
    {drops !== "0" && <p className="warning module-empty">Some timer events were dropped before collection.</p>}
    {!shown.length && <p className="module-empty">No matching events in this subscription.</p>}
    <div className="event-list">
      {shown.slice().reverse().map((event) => <details className="event" key={event.eventId}>
        <summary><time>{new Date(event.timestamp).toLocaleTimeString()}</time>
          <span className={event.type.includes('authority') ? 'event-authority' : ''}>{event.type}</span>
          <span>{event.cellId}</span>{event.entityId && <span>#{event.entityId}</span>}</summary>
        {event.entityId && <button onClick={() => selectEntity(event.entityId!)}>Inspect entity</button>}
        <pre>{JSON.stringify(event, null, 2)}</pre>
      </details>)}
    </div>
  </div>
}
