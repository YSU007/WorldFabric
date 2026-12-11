import { z } from 'zod'
import { APIError, detailSchema, request, scope, type Connected, type Space } from './protocol'
import { useWorld } from './store'
import type { RouteScope } from './workspaceRoutes'

const viewKey = 'worldfabric.studio.world-view.v2'
const viewCapacity = 8
const coordinate = z.object({ X: z.number(), Y: z.number() })
const bounds = z.object({ Min: coordinate, Max: coordinate })
  .refine(({ Min, Max }) => Min.X < Max.X && Min.Y < Max.Y)
const viewSchema = z.object({
  scope: z.string().max(1024),
  selected: z.string().regex(/^[1-9][0-9]{0,19}$/).nullable(),
  follow: z.boolean(),
  playerOnly: z.boolean(),
  viewCamera: z.object({ spaceId: z.string(), topologyVersion: z.string(), bounds }).nullable(),
})
const viewHistory = z.array(viewSchema).max(viewCapacity)

function readViews() {
  const raw = sessionStorage.getItem(viewKey)
  if (!raw || raw.length > 8192) return []
  const parsed = viewHistory.safeParse(JSON.parse(raw))
  return parsed.success ? parsed.data : []
}

export function validateWorkspaceScope(connection: Connected, requested: RouteScope) {
  if (requested.connectionId && requested.connectionId !== connection.connectionId) return undefined
  if (requested.worldId && requested.worldId !== connection.worldId) return undefined
  if (requested.sessionId && requested.sessionId !== connection.liveSession) return undefined
  return requested.spaceId ? connection.spaces.find(({ id }) => id === requested.spaceId) : connection.spaces[0]
}

export function worldViewScope(connection: Connected, space: Space) {
  return JSON.stringify([connection.connectionId ?? '', connection.liveSession ?? connection.instanceId, connection.worldId, space.id])
}

export function rememberWorldView(identity: string) {
  const { selected, viewCamera, follow, playerOnly } = useWorld.getState()
  if (!viewCamera && !selected) return
  try {
    const otherViews = readViews().filter((view) => view.scope !== identity)
    const next = [{ scope: identity, selected, playerOnly, follow, viewCamera }, ...otherViews]
    sessionStorage.setItem(viewKey, JSON.stringify(next.slice(0, viewCapacity)))
  } catch { /* Context is still available in memory when storage is disabled. */ }
}

export function forgetWorldView(identity?: string) {
  try {
    if (!identity) sessionStorage.removeItem(viewKey)
    else sessionStorage.setItem(viewKey, JSON.stringify(readViews().filter((view) => view.scope !== identity)))
  } catch { /* Storage may be disabled. */ }
}

export function recalledWorldView(identity: string) {
  try {
    return readViews().find((view) => view.scope === identity)
  } catch {
    return undefined
  }
}

export async function restoreWorldSelection(connection: Connected, space: Space, saved: NonNullable<ReturnType<typeof recalledWorldView>>, signal: AbortSignal) {
  if (!saved.selected || BigInt(saved.selected) > 0xffff_ffff_ffff_ffffn) return
  const entityId = saved.selected
  try {
    const detail = await request('/entity/' + entityId + '?' + scope(connection, space), detailSchema, {
      signal: AbortSignal.any([signal, AbortSignal.timeout(3000)]),
    })
    const current = useWorld.getState()
    if (signal.aborted || current.selected !== null || current.instanceId !== connection.instanceId ||
      (current.spaceId && current.spaceId !== space.id) || detail.id !== entityId) return
    useWorld.setState({
      selected: entityId, selection: [entityId], detail, detailLive: true, follow: saved.follow,
      playerOnly: saved.playerOnly && Boolean(connection.liveSession) && detail.kind === 'player',
    })
  } catch (error) {
    if (!signal.aborted && error instanceof APIError && ['not_found', 'permission_denied', 'unauthenticated', 'unsupported'].includes(error.code)) {
      forgetWorldView(worldViewScope(connection, space))
    }
  }
}
