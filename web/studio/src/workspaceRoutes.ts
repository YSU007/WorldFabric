import type { EventFocus } from './Timeline'
import type { TraceSearch } from './TraceExplorer'

import { useSyncExternalStore } from 'react'

export type Panel = 'events' | 'playground' | 'diagnostics' | 'topology' | 'tests' | 'replay' | 'trace' |
  'chaos' | 'worker-recovery' | 'load' | 'large-world' | 'administration'

export const domains = {
  home: { label: 'nav.home', icon: '⌂', first: 'home' },
  world: { label: 'nav.world', icon: '◎', first: 'world' },
  infrastructure: { label: 'nav.infrastructure', icon: '⧉', first: 'infrastructure' },
  diagnostics: { label: 'nav.diagnostics', icon: '≋', first: 'diagnostics/events' },
  experiments: { label: 'nav.experiments', icon: '◇', first: 'experiments' },
  recordings: { label: 'nav.recordings', icon: '▷', first: 'recordings' },
  administration: { label: 'nav.administration', icon: '⊞', first: 'administration' },
  settings: { label: 'nav.settings', icon: '⚙', first: 'settings' },
} as const
export type Domain = keyof typeof domains

export const pages = {
  home: { domain: 'home', label: 'nav.home' },
  world: { domain: 'world', label: 'nav.explorer' },
  'world/launch': { domain: 'world', label: 'nav.launch' },
  infrastructure: { domain: 'infrastructure', label: 'nav.topology', panel: 'topology' },
  'diagnostics/events': { domain: 'diagnostics', label: 'nav.events', panel: 'events' },
  'diagnostics/trace': { domain: 'diagnostics', label: 'nav.trace', panel: 'trace' },
  'diagnostics/metrics': { domain: 'diagnostics', label: 'nav.metrics', panel: 'diagnostics' },
  experiments: { domain: 'experiments', label: 'nav.playground', panel: 'playground' },
  'experiments/tests': { domain: 'experiments', label: 'nav.tests', panel: 'tests' },
  'experiments/load': { domain: 'experiments', label: 'nav.load', panel: 'load' },
  'experiments/large-world': { domain: 'experiments', label: 'nav.largeWorld', panel: 'large-world' },
  'experiments/chaos': { domain: 'experiments', label: 'nav.chaos', panel: 'chaos' },
  'experiments/recovery': { domain: 'experiments', label: 'nav.recovery', panel: 'worker-recovery' },
  recordings: { domain: 'recordings', label: 'nav.replay', panel: 'replay' },
  administration: { domain: 'administration', label: 'nav.connections' },
  'administration/operations': { domain: 'administration', label: 'nav.operations', panel: 'administration' },
  settings: { domain: 'settings', label: 'nav.settings' },
} as const

export type Page = keyof typeof pages
type PageInfo = { domain: Domain; label: typeof pages[Page]['label']; panel?: Panel }
export const pageInfo: Record<Page, PageInfo> = pages
export const panelPage: Record<Panel, Page> = {
  events: 'diagnostics/events', trace: 'diagnostics/trace', diagnostics: 'diagnostics/metrics',
  topology: 'infrastructure', playground: 'experiments', tests: 'experiments/tests',
  load: 'experiments/load', 'large-world': 'experiments/large-world',
  chaos: 'experiments/chaos', 'worker-recovery': 'experiments/recovery',
  replay: 'recordings', administration: 'administration/operations',
}

export type RouteScope = { connectionId?: string; worldId?: string; spaceId?: string; sessionId?: string }
export type WorkspaceTimeRange = { from: number; to: number }
export type WorkspaceSelection = {
  event?: Pick<EventFocus, 'value' | 'field'>
  trace?: Pick<TraceSearch, 'by' | 'id'>
  worker?: string
  time?: WorkspaceTimeRange
  entity?: string
}
export type WorkspaceRoute = { page: Page; scope: RouteScope; selection: WorkspaceSelection; scenario?: string }

const eventFields = ['entityId', 'sourceId', 'workerId', 'cellId', 'commandId', 'migrationId', 'traceId', 'correlationId', 'operationId'] as const
const traceSearches = ['trace', 'entity', 'command', 'migration', 'correlation'] as const
const validTimestamp = (value: number) => Number.isSafeInteger(value) && value > 0 && value < 8.64e15
const validEntity = (id: string) => /^[1-9][0-9]{0,19}$/.test(id) && BigInt(id) <= 0xffff_ffff_ffff_ffffn

export function aroundSpan(startNs: string, endNs: string): WorkspaceTimeRange | undefined {
  const from = Number(BigInt(startNs) / 1_000_000n) - 15_000
  const to = Number(BigInt(endNs) / 1_000_000n) + 15_000
  if (validTimestamp(from) && validTimestamp(to) && from < to) return { from, to }
}

const aliases: Readonly<Record<string, Page | undefined>> = {
  'world-explorer': 'world', diagnostics: 'diagnostics/events', profiler: 'diagnostics/metrics',
  topology: 'infrastructure', playground: 'experiments', trace: 'diagnostics/trace',
  tests: 'experiments/tests', load: 'experiments/load', chaos: 'experiments/chaos', replay: 'recordings',
}

export function parseWorkspaceRoute(hash: string): WorkspaceRoute {
  const [path, search] = hash.replace(/^#\/?/, '').split('?', 2)
  const query = new URLSearchParams(search)
  function id(name: string) {
    const value = query.get(name)
    return value && value.length <= 128 && !/[\u0000-\u001f\u007f]/.test(value) ? value : undefined
  }
  const page = Object.hasOwn(pages, path) ? path as Page : Object.hasOwn(aliases, path) ? aliases[path] ?? 'home' : 'home'
  const selection: WorkspaceSelection = {}
  if (page === 'world') {
    const entity = id('entity')
    if (entity && validEntity(entity)) selection.entity = entity
  }
  if (page === 'diagnostics/events') {
    const field = eventFields.find((field) => field === query.get('field'))
    const value = id('event')
    if (field && value) selection.event = { field, value }
  }
  if (page === 'diagnostics/trace') {
    const by = traceSearches.find((by) => by === query.get('by'))
    const value = id('trace')
    if (by && value) selection.trace = { by, id: value }
  }
  if (page === 'infrastructure' || page === 'diagnostics/metrics') selection.worker = id('worker')
  if (page === 'diagnostics/metrics') {
    const from = Number(query.get('from'))
    const to = Number(query.get('to'))
    if (validTimestamp(from) && validTimestamp(to) && from < to) selection.time = { from, to }
  }
  return {
    page, scenario: page === 'world/launch' ? id('scenario') : undefined, selection,
    scope: { connectionId: id('connection'), worldId: id('world'), spaceId: id('space'), sessionId: id('session') },
  }
}

export function workspaceHref(page: Page, scope: RouteScope = {}, selection: WorkspaceSelection = {}) {
  const query = new URLSearchParams()
  if (scope.connectionId) query.set('connection', scope.connectionId)
  if (scope.worldId) query.set('world', scope.worldId)
  if (scope.spaceId) query.set('space', scope.spaceId)
  if (scope.sessionId) query.set('session', scope.sessionId)
  if (page === 'world' && selection.entity && validEntity(selection.entity)) query.set('entity', selection.entity)
  if (selection.event && eventFields.some((field) => field === selection.event?.field)) {
    query.set('field', selection.event.field)
    query.set('event', selection.event.value)
  }
  if (selection.trace) {
    query.set('by', selection.trace.by)
    query.set('trace', selection.trace.id)
  }
  if (selection.worker) query.set('worker', selection.worker)
  if (selection.time) {
    query.set('from', String(selection.time.from))
    query.set('to', String(selection.time.to))
  }
  return '#/' + page + (query.size ? '?' + query.toString() : '')
}

const browserHash = () => window.location.hash
const emptyHash = () => ''
function subscribeRoute(listener: () => void) {
  window.addEventListener('hashchange', listener)
  window.addEventListener('popstate', listener)
  return () => {
    window.removeEventListener('hashchange', listener)
    window.removeEventListener('popstate', listener)
  }
}

export function useWorkspaceRoute() {
  return parseWorkspaceRoute(useSyncExternalStore(subscribeRoute, browserHash, emptyHash))
}

export function navigateWorkspace(page: Page, scope?: RouteScope, replace = false, selection?: WorkspaceSelection) {
  const href = workspaceHref(page, scope, selection)
  if (href === window.location.hash) return
  if (replace) {
    window.history.replaceState(null, '', href)
    window.dispatchEvent(new PopStateEvent('popstate'))
  } else {
    window.location.hash = href
  }
}
