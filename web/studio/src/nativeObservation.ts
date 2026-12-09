import { eventPageSchema, request } from './protocol'
import type { z } from 'zod'
import type { ObserverSource, RuntimeEvent } from './protocol'

export type NativeScope = { instanceId: string; worldId: string; spaceId: string; connectionId?: string; scopedSourceIdentity?: boolean; observerSource?: ObserverSource }
export type Cursor = z.infer<typeof eventPageSchema>['next']
export type NativePage = z.infer<typeof eventPageSchema>
export type ObserverHistory = { kind: 'debug' | 'player'; id: string; source?: ObserverSource }

export function matchesObserverEvent(event: RuntimeEvent, instanceId: string, observer: ObserverHistory) {
  const key = observer.kind === 'debug' ? 'observerId' : 'observerEntity'
  const scope = observer.kind === 'debug' ? 'debug' : 'player_projection'
  const payload = event.payload && typeof event.payload === 'object' ? event.payload as Record<string, unknown> : undefined
  return event.instanceId === instanceId && payload?.scope === scope && payload[key] === observer.id
}

export async function readNativePage(scope: NativeScope, worker: string, cursor: Cursor | undefined, signal: AbortSignal, limit = 128, observer?: ObserverHistory) {
  const query = new URLSearchParams({ instance: scope.instanceId, world: scope.worldId, space: scope.spaceId, worker, limit: String(limit) })
  if (observer) query.set(observer.kind === 'debug' ? 'debugObserver' : 'playerObserver', observer.id)
  if (scope.observerSource) {
    query.set('source', scope.observerSource.id)
    query.set('sourceInstance', scope.observerSource.instanceId)
  }
  if (scope.connectionId) query.set('connection', scope.connectionId)
  if (cursor) {
    query.set('generation', cursor.generation)
    query.set('after', cursor.sequence)
    query.set('dropped', cursor.dropped)
  }
  const page = await request('/events?' + query, eventPageSchema, { signal })
  if (page.sourceId !== worker) throw new Error('Unexpected event source')
  let previous = 0n
  if (cursor) {
    const generationChanged = cursor.generation !== page.next.generation
    if (generationChanged !== !!page.gap?.includes('generation_changed')) throw new Error('Unannounced event source generation change')
    if (!generationChanged && !page.gap?.includes('cursor_ahead')) {
      previous = BigInt(cursor.sequence)
      if (BigInt(page.next.sequence) < previous || BigInt(page.next.dropped) < BigInt(cursor.dropped)) {
        throw new Error('Event cursor regressed')
      }
    }
  }
  for (const event of page.events) {
    const sequence = BigInt(event.sequence)
    if (event.worldId !== scope.worldId || event.spaceId !== scope.spaceId ||
      event.sourceId !== worker || event.sourceGeneration !== page.next.generation ||
      sequence <= previous || sequence > BigInt(page.next.sequence)) throw new Error('Invalid native event page')
    if (observer && !matchesObserverEvent(event, scope.observerSource?.instanceId ?? scope.instanceId, observer) &&
      !(scope.scopedSourceIdentity && matchesObserverEvent(event, page.next.generation, observer))) {
      throw new Error('Unexpected scoped Observer event')
    }
    previous = sequence
  }
  return page
}

export function eventSeverity(event: RuntimeEvent) {
  if (event.type === 'timer.failed' || event.type === 'worker.membership.lost') return 'Error'
  if (event.type === 'observer.configuration.rejected' || event.type === 'authority.handoff.ready.failed' || event.type === 'authority.activation.notice.failed' || event.type === 'authority.rejected' || event.type === 'command.rejected' || handoffStage(event) === 'ABORTED') return 'Warning'
  return 'Info'
}

export function failureReason(event: RuntimeEvent) {
  if (eventSeverity(event) === 'Info' || typeof event.payload !== 'object' || !event.payload) return undefined
  for (const field of ['reason', 'outcome'] as const) {
    const value = (event.payload as Record<string, unknown>)[field]
    if (typeof value === 'string' && value) return value
  }
  return undefined
}
export function handoffStage(event: RuntimeEvent): string {
  if (event.type !== 'authority.handoff.stage' || typeof event.payload !== 'object' || !event.payload) return ''
  return 'stage' in event.payload && typeof event.payload.stage === 'string' ? event.payload.stage : ''
}
