import { useEffect, useState } from 'react'
import { readNativePage, type Cursor, type NativeScope } from './nativeObservation'
import type { RuntimeEvent } from './protocol'

const maxBufferedEvents = 128
const maxVisibleEvents = 12

export function MetricEventWindow({ scope, source, generation, start, end, onTrace }: {
  scope: NativeScope
  source: string
  generation: string
  start?: number
  end?: number
  onTrace?: (id: string) => void
}) {
  const [events, setEvents] = useState<RuntimeEvent[]>([])
  const [status, setStatus] = useState('')
  const [gap, setGap] = useState(false)
  const { instanceId, worldId, spaceId, connectionId } = scope
  useEffect(() => {
    const abort = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    let cursor: Cursor | undefined
    async function poll() {
      let nextPoll = 1_000
      try {
        const page = await readNativePage({ instanceId, worldId, spaceId, connectionId }, source, cursor, abort.signal, 64)
        if (abort.signal.aborted) return
        if (page.next.generation !== generation) {
          setEvents([])
          setStatus('Waiting for metric samples from this event source generation.')
        } else {
          const reset = page.gap?.some((reason) => reason === 'cursor_ahead' || reason === 'generation_changed')
          setEvents((previous) => [...(reset ? [] : previous), ...page.events].slice(-maxBufferedEvents))
          cursor = page.next
          if (page.gap?.length) setGap(true)
          setStatus('')
          if (page.more) nextPoll = 250
        }
      } catch {
        if (abort.signal.aborted) return
        setStatus('Runtime events are unavailable.')
      }
      timer = setTimeout(poll, nextPoll)
    }
    void poll()
    return () => { abort.abort(); clearTimeout(timer) }
  }, [instanceId, worldId, spaceId, connectionId, source, generation])

  const matches = start === undefined || end === undefined ? [] : events.filter((event) => {
    const at = Date.parse(event.timestamp)
    return at >= start && at <= end
  })
  return <section aria-label="Events in the metric window">
    {status && <p className="module-empty" role="status">{status}</p>}
    {gap && <p className="warning module-empty">Event history has a gap.</p>}
    {start === undefined && <p className="module-empty">Waiting for consecutive metric samples.</p>}
    {start !== undefined && !matches.length && !status && <p className="module-empty">No retained events between the metric samples.</p>}
    {!!matches.length && <table aria-label="Runtime events in sampled interval">
      <caption>{source} · {new Date(start!).toLocaleTimeString()}–{new Date(end!).toLocaleTimeString()}</caption>
      <thead><tr><th>Occurred</th><th>Runtime event</th><th>Entity</th><th>Trace</th></tr></thead>
      <tbody>{matches.slice(-maxVisibleEvents).reverse().map((event) => <tr key={event.eventId}>
        <td><time dateTime={event.timestamp}>{new Date(event.timestamp).toLocaleTimeString()}</time></td>
        <td>{event.type}</td><td>{event.entityId ? '#' + event.entityId : '—'}</td>
        <td>{event.traceId && onTrace
          ? <button onClick={() => onTrace(event.traceId!)}>Inspect trace</button> : '—'}</td>
      </tr>)}</tbody>
    </table>}
  </section>
}
