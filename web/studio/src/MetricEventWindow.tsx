import { useI18n, type MessageKey } from './i18n'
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
  const { t, locale } = useI18n()
  const [events, setEvents] = useState<RuntimeEvent[]>([])
  const [status, setStatus] = useState<MessageKey>()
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
          setStatus('metricWindow.waitingGeneration')
        } else {
          const reset = page.gap?.some((reason) => reason === 'cursor_ahead' || reason === 'generation_changed')
          setEvents((previous) => [...(reset ? [] : previous), ...page.events].slice(-maxBufferedEvents))
          cursor = page.next
          if (page.gap?.length) setGap(true)
          setStatus(undefined)
          if (page.more) nextPoll = 250
        }
      } catch {
        if (abort.signal.aborted) return
        setStatus('metricWindow.unavailable')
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
  return <section aria-label={t('metricWindow.title')}>
    {status && <p className="module-empty" role="status">{t(status)}</p>}
    {gap && <p className="warning module-empty">{t('metricWindow.gap')}</p>}
    {start === undefined && <p className="module-empty">{t('metricWindow.waitSamples')}</p>}
    {start !== undefined && !matches.length && !status && <p className="module-empty">{t('metricWindow.noEvents')}</p>}
    {!!matches.length && <table aria-label={t('metricWindow.sampled')}>
      <caption>{source} · {new Date(start!).toLocaleTimeString(locale)}–{new Date(end!).toLocaleTimeString(locale)}</caption>
      <thead><tr><th>{t('metricWindow.occurred')}</th><th>{t('metricWindow.event')}</th><th>{t('timeline.entity')}</th><th>{t('timeline.trace')}</th></tr></thead>
      <tbody>{matches.slice(-maxVisibleEvents).reverse().map((event) => <tr key={event.eventId}>
        <td><time dateTime={event.timestamp}>{new Date(event.timestamp).toLocaleTimeString(locale)}</time></td>
        <td>{event.type}</td><td>{event.entityId ? '#' + event.entityId : '—'}</td>
        <td>{event.traceId && onTrace
          ? <button onClick={() => onTrace(event.traceId!)}>{t('metricWindow.inspect')}</button> : '—'}</td>
      </tr>)}</tbody>
    </table>}
  </section>
}
