import { afterEach, expect, it, vi } from 'vitest'
import type { Connected, Space } from './protocol'
import { useWorld } from './store'
import { forgetWorldView, recalledWorldView, rememberWorldView, restoreWorldSelection, worldViewScope } from './workspaceContext'

const firstSpace = { id: 'overworld' } as Space
const otherSpace = { id: 'dungeon' } as Space
const connection = { connectionId: 'local', instanceId: 'instance-1', worldId: 'world', liveSession: 'session-1' } as Connected
const player = {
  id: '7', kind: 'player', position: { X: 10, Y: 5 }, viewVersion: '3', spatialCell: 'east',
  authorityCell: 'east', epoch: '1', componentsOmitted: false, ghosts: [], ghostsOmitted: false,
}
const state = useWorld.getState()

function retainView() {
  const records = new Map<string, string>()
  vi.stubGlobal('sessionStorage', {
    getItem: (key: string) => records.get(key) ?? null,
    setItem: (key: string, value: string) => records.set(key, value),
    removeItem: (key: string) => records.delete(key),
  })
  useWorld.setState({ selected: '7', follow: true, playerOnly: true })
  const identity = worldViewScope(connection, firstSpace)
  rememberWorldView(identity)
  return { identity, saved: recalledWorldView(identity)! }
}

afterEach(() => {
  vi.unstubAllGlobals()
  useWorld.setState(state, true)
})

it('keeps retained selections isolated by world, space and live session', () => {
  const { identity, saved } = retainView()
  expect(saved).toMatchObject({ selected: '7', follow: true, playerOnly: true })
  expect(recalledWorldView(worldViewScope(connection, otherSpace))).toBeUndefined()
  expect(recalledWorldView(worldViewScope({ ...connection, worldId: 'different-world' }, firstSpace))).toBeUndefined()
  expect(recalledWorldView(worldViewScope({ ...connection, liveSession: 'session-2' }, firstSpace))).toBeUndefined()
  forgetWorldView(identity)
  expect(recalledWorldView(identity)).toBeUndefined()
})

it('rejects a delayed selection from another Space of the same Runtime', async () => {
  const { saved } = retainView()
  const fetchEntity = vi.fn().mockImplementation(() => Promise.resolve(Response.json(player)))
  vi.stubGlobal('fetch', fetchEntity)
  useWorld.setState({ instanceId: connection.instanceId, spaceId: otherSpace.id, selected: null, follow: false, playerOnly: false })
  await restoreWorldSelection(connection, firstSpace, saved, new AbortController().signal)
  expect(useWorld.getState()).toMatchObject({ selected: null, follow: false, playerOnly: false })
  expect(fetchEntity.mock.calls[0]?.[0]).toContain('space=overworld')
  useWorld.setState({ spaceId: firstSpace.id })
  await restoreWorldSelection(connection, firstSpace, saved, new AbortController().signal)
  expect(useWorld.getState()).toMatchObject({ selected: '7', follow: true, playerOnly: true })
})

it('forgets a retained selection when the Runtime denies access', async () => {
  const { identity, saved } = retainView()
  vi.stubGlobal('fetch', vi.fn().mockResolvedValue(Response.json({
    code: 'permission_denied', message: 'No entity rights',
  }, { status: 403 })))
  useWorld.setState({ instanceId: connection.instanceId, spaceId: firstSpace.id, selected: null })
  await restoreWorldSelection(connection, firstSpace, saved, new AbortController().signal)
  expect(recalledWorldView(identity)).toBeUndefined()
})
