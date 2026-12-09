import { z } from 'zod'
import { eventPageSchema, metricsSchema, request } from './protocol'
import type { Connected, Space } from './protocol'
import { matchesObserverEvent, readNativePage } from './nativeObservation'
import type { Cursor, NativeScope, ObserverHistory } from './nativeObservation'

const body = z.object({
  elapsedMs: z.number().int().nonnegative().max(86_400_000),
  receivedAt: z.string().refine((value) => Number.isFinite(Date.parse(value))),
})
export const recordingTelemetrySchema = z.discriminatedUnion('kind', [
  body.extend({ kind: z.literal('events'), baseline: z.boolean(), page: eventPageSchema }),
  body.extend({ kind: z.literal('metrics'), metrics: metricsSchema }),
  body.extend({ kind: z.literal('unavailable'), channel: z.enum(['events', 'metrics']), source: z.string().optional() }),
])
export type RecordingTelemetry = z.infer<typeof recordingTelemetrySchema>

export function collectRecordingTelemetry(connection: Connected, space: Space, started: number,
  store: (point: RecordingTelemetry) => void, observer?: ObserverHistory) {
  const scope: NativeScope = { instanceId: connection.instanceId, worldId: connection.worldId, spaceId: space.id, connectionId: connection.connectionId }
  const generalSources = (connection.eventSources ?? []).flatMap((worker) => [
    { worker, key: worker, observer: undefined },
    ...(observer && !observer.source ? [{ worker, key: worker + ' · ' + observer.kind + ' observer #' + observer.id, observer }] : []),
  ])
  const eventSources = observer?.source ? [...generalSources,
    { worker: observer.source.id, key: observer.source.id + ' · ' + observer.kind + ' Observer #' + observer.id, observer }] : generalSources
  const enabledMetrics = connection.diagnostics.length > 0
  const abort = new AbortController()
  const available = new Map<string, boolean>()
  const cursors = new Map<string, Cursor>()
  let timer: ReturnType<typeof setTimeout>
  let lastMetrics = -Infinity
  let metricsAvailable = true
  const stamp = () => ({
    elapsedMs: Math.round(performance.now() - started), receivedAt: new Date().toISOString(),
  })

  async function poll() {
    const readMetrics = enabledMetrics && performance.now() - lastMetrics >= 1000
    if (readMetrics) lastMetrics = performance.now()
    const [pages, metrics] = await Promise.all([
      Promise.allSettled(eventSources.map(async ({ worker, key, observer: scoped }) => {
        const cursor = cursors.get(key)
        const page = await readNativePage({ ...scope, observerSource: scoped?.source }, worker, cursor, abort.signal, 64, scoped)
        const events = page.events.filter((event) => {
          if (!observer || scoped) return true
          if (!observer.source) return !matchesObserverEvent(event, scope.instanceId, observer)
          if (observer.kind !== 'player') return true
          return !event.payload || typeof event.payload !== 'object' ||
            !('scope' in event.payload) || event.payload.scope !== 'player_projection'
        })
        return { page: { ...page, events }, baseline: !cursor }
      })),
      readMetrics ? sampleMetrics() : undefined,
    ])
    if (abort.signal.aborted) return
    let pending = false
    for (const [index, result] of pages.entries()) {
      const source = eventSources[index].key
      if (result.status === 'rejected') {
        if (available.get(source) !== false) store({ kind: 'unavailable', channel: 'events', source, ...stamp() })
        available.set(source, false)
        continue
      }
      const { page, baseline } = result.value
      const recovering = available.get(source) === false
      available.set(source, true)
      cursors.set(source, page.next)
      pending ||= page.more
      if (baseline || recovering || page.events.length || page.gap?.length) {
        store({ kind: 'events', baseline, page, ...stamp() })
      }
    }
    if (metrics) {
      if (metrics.length) store({ kind: 'metrics', metrics, ...stamp() })
      metricsAvailable = true
    } else if (readMetrics && metricsAvailable) {
      store({ kind: 'unavailable', channel: 'metrics', ...stamp() })
      metricsAvailable = false
    }
    if (!abort.signal.aborted) timer = setTimeout(poll, pending ? 200 : 1000)
  }

  async function sampleMetrics() {
    const query = new URLSearchParams({ instance: scope.instanceId, world: scope.worldId, space: scope.spaceId })
    if (scope.connectionId) query.set('connection', scope.connectionId)
    try {
      return await request('/diagnostics?' + query, metricsSchema, { signal: abort.signal })
    } catch {
      return undefined
    }
  }

  if (eventSources.length || enabledMetrics) void poll()
  return () => { abort.abort(); clearTimeout(timer) }
}
