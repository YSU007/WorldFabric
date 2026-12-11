import { expect, it } from 'vitest'
import type { Connected, Space } from './protocol'
import { validateWorkspaceScope, worldViewScope } from './workspaceContext'
import { aroundSpan, pageInfo, panelPage, parseWorkspaceRoute, workspaceHref } from './workspaceRoutes'

it('routes Home, the seven business workspaces, Settings and legacy tool names', () => {
  expect(parseWorkspaceRoute('').page).toBe('home')
  expect(parseWorkspaceRoute('#/unknown').page).toBe('home')
  expect(parseWorkspaceRoute('#/profiler').page).toBe('diagnostics/metrics')
  expect(parseWorkspaceRoute('#/replay').page).toBe('recordings')
  expect(parseWorkspaceRoute('#/playground').page).toBe('experiments')
  expect(Object.values(panelPage).every((page) => pageInfo[page].panel)).toBe(true)
  expect(new Set(Object.values(pageInfo).map(({ domain }) => domain)).size).toBe(8)
})

it('round-trips authorized scope coordinates and scoped tool links without navigating to a URL host', () => {
  const scope = { connectionId: 'diagnostics / external', worldId: 'world?one', spaceId: 'overworld', sessionId: 's1' }
  const selection = { event: { field: 'migrationId' as const, value: 'migration:17?' } }
  expect(parseWorkspaceRoute(workspaceHref('diagnostics/events', scope, selection))).toMatchObject({
    page: 'diagnostics/events', scope, selection,
  })
  expect(parseWorkspaceRoute('#//external/scope?connection=%00').scope.connectionId).toBeUndefined()
  expect(parseWorkspaceRoute('#/world?trace=x&worker=y&from=1&to=2').selection).toEqual({})
  expect(parseWorkspaceRoute(workspaceHref('world', scope, { entity: '7' })).selection).toEqual({ entity: '7' })
  expect(parseWorkspaceRoute('#/world?entity=18446744073709551616').selection).toEqual({})
  expect(parseWorkspaceRoute('#/diagnostics/events?field=observerId&event=x').selection).toEqual({})
  expect(parseWorkspaceRoute('#/diagnostics/metrics?worker=n1&from=2&to=1').selection).toEqual({ worker: 'n1' })
  expect(aroundSpan('1700000000000000000', '1700000000010000000')).toEqual({ from: 1699999985000, to: 1700000015010 })
})

it('rejects a context outside the confirmed Management world, session or space', () => {
  const space = { id: 'overworld' } as Space
  const connection = { connectionId: 'local', worldId: 'w1', instanceId: 'i1', liveSession: 's1', spaces: [space] } as Connected
  expect(validateWorkspaceScope(connection, { connectionId: 'local', sessionId: 's1', spaceId: space.id })).toBe(space)
  expect(validateWorkspaceScope(connection, { connectionId: 'remote' })).toBeUndefined()
  expect(validateWorkspaceScope(connection, { worldId: 'w2' })).toBeUndefined()
  expect(validateWorkspaceScope(connection, { spaceId: 'unavailable' })).toBeUndefined()
  expect(validateWorkspaceScope(connection, { sessionId: 's2' })).toBeUndefined()
  expect(worldViewScope(connection, space)).toBe(worldViewScope({ ...connection, instanceId: 'i2' }, space))
  expect(worldViewScope(connection, space)).not.toBe(worldViewScope({ ...connection, liveSession: 's2' }, space))
})
