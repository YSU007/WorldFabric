import { z } from 'zod'
import type { CameraView } from './camera'
import { vec, type Connected } from './protocol'

const storageKey = 'worldfabric.studio.cameraBookmarks'
const payloadLimit = 128 * 1024
const bookmarkLimit = 96
const scopeLimit = 16
const bookmarkSchema = z.object({
  id: z.uuid(),
  scope: z.string().min(1).max(1536),
  name: z.string().trim().min(1).max(64),
  view: z.object({ center: vec, zoom: z.number().positive() }),
})
const bookmarksSchema = z.object({ version: z.literal(1), bookmarks: z.array(bookmarkSchema).max(bookmarkLimit) })
export type CameraBookmark = z.infer<typeof bookmarkSchema>

export function cameraBookmarkScope(connection: Pick<Connected, 'connectionId' | 'instanceId' | 'worldId'>, space: string): string {
  return JSON.stringify([connection.connectionId ?? '', connection.instanceId, connection.worldId, space])
}

function allBookmarks(storage: Storage): CameraBookmark[] {
  const raw = storage.getItem(storageKey)
  if (!raw) return []
  if (raw.length > payloadLimit) throw new Error('Saved camera bookmarks exceed the storage limit.')
  return bookmarksSchema.parse(JSON.parse(raw)).bookmarks
}

export function readCameraBookmarks(storage: Storage, scope: string): CameraBookmark[] {
  return allBookmarks(storage).filter((row) => row.scope === scope)
}

function writeBookmarks(storage: Storage, bookmarks: CameraBookmark[]) {
  const raw = JSON.stringify({ version: 1, bookmarks })
  if (raw.length > payloadLimit) throw new Error('Camera bookmarks exceed the storage limit.')
  storage.setItem(storageKey, raw)
}

export function saveCameraBookmark(storage: Storage, scope: string, name: string, view: CameraView): CameraBookmark[] {
  const next = bookmarkSchema.parse({ id: crypto.randomUUID(), scope, name, view })
  const all = allBookmarks(storage)
  const local = all.filter((row) => row.scope === scope)
  if (local.length >= scopeLimit) throw new Error('Remove a camera bookmark to make room.')
  if (local.some((row) => row.name.toLowerCase() === next.name.toLowerCase())) throw new Error('A view with this name already exists.')
  // Closed Runtime instances cannot use the current Space's removal controls.
  if (all.length >= bookmarkLimit) all.splice(all.findIndex((row) => row.scope !== scope), 1)
  writeBookmarks(storage, [...all, next])
  return [...local, next]
}

export function removeCameraBookmark(storage: Storage, scope: string, id: string): CameraBookmark[] {
  const remaining = allBookmarks(storage).filter((row) => row.scope !== scope || row.id !== id)
  writeBookmarks(storage, remaining)
  return remaining.filter((row) => row.scope === scope)
}
