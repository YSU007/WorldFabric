import type { z } from 'zod'
import type { DebugObserver, playerObserverSchema } from './protocol'

export type PlayerObserverSample = z.infer<typeof playerObserverSchema>
type RetainedPlayerObserverSample = PlayerObserverSample & { membership: NonNullable<PlayerObserverSample['membership']> }

export type ComparedObserver = { type: 'debug'; sample: DebugObserver } |
  { type: 'player'; sample: RetainedPlayerObserverSample; source: string; key: string }

export type ObserverComparison = {
  oldestSampleAt: string
  newestSampleAt: string
  sharedMembers: string[]
  rows: { observer: ComparedObserver; difference: string[] }[]
}

export function compareObserverSamples(observers: readonly ComparedObserver[]): ObserverComparison {
  const members = observers.map(({ type, sample }) => new Set(type === 'debug' ? sample.membership : sample.membership.visible))
  const common = [...members[0]].filter((id) => members.every((entry) => entry.has(id)))
  const shared = new Set(common)
  // ISO timestamps may use different fractional precision. Use epoch order
  // and retain the original timestamp for display.
  const timestamps = observers.map(({ type, sample }) => type === 'debug' ? sample.sampledAt : sample.membership.sampledAt)
    .sort((a, b) => Date.parse(a) - Date.parse(b))
  return {
    oldestSampleAt: timestamps[0],
    newestSampleAt: timestamps[timestamps.length - 1],
    sharedMembers: common,
    rows: observers.map((observer, index) => ({ observer, difference: [...members[index]].filter((id) => !shared.has(id)) })),
  }
}

export const observerComparisonColors = [0x76bdf6, 0xe6b760, 0xec9cce, 0x6fd7a5]

export function observerComparisonLabel(index: number) {
  return String.fromCharCode(65 + index)
}
