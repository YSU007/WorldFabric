import { describe, expect, it } from 'vitest'
import { cameraBookmarkScope, readCameraBookmarks, removeCameraBookmark, saveCameraBookmark } from './cameraBookmarks'

class MemoryStorage implements Storage {
  private entries = new Map<string, string>()
  get length() { return this.entries.size }
  clear() { this.entries.clear() }
  getItem(key: string) { return this.entries.get(key) ?? null }
  key(index: number) { return [...this.entries.keys()][index] ?? null }
  removeItem(key: string) { this.entries.delete(key) }
  setItem(key: string, value: string) { this.entries.set(key, value) }
}

describe('camera bookmarks', () => {
  const view = { center: { X: 1e12 + .125, Y: -2e12 + .25 }, zoom: 13 }
  const source = { connectionId: 'local', instanceId: 'runtime1', worldId: 'demo' }
  const first = cameraBookmarkScope(source, 'overworld')
  const otherInstance = cameraBookmarkScope({ ...source, instanceId: 'runtime2' }, 'overworld')
  const otherSpace = cameraBookmarkScope(source, 'underground')
  const otherWorld = cameraBookmarkScope({ ...source, worldId: 'other' }, 'overworld')
  const otherConnection = cameraBookmarkScope({ ...source, connectionId: 'remote' }, 'overworld')

  it('preserves the exact view and separates all scope components', () => {
    const storage = new MemoryStorage()
    const [row] = saveCameraBookmark(storage, first, 'West ridge', view)
    expect(readCameraBookmarks(storage, first)).toEqual([row])
    expect(row.view).toEqual(view)
    for (const scope of [otherConnection, otherInstance, otherWorld, otherSpace]) {
      expect(readCameraBookmarks(storage, scope)).toEqual([])
      expect(removeCameraBookmark(storage, scope, row.id)).toEqual([])
    }
    expect(readCameraBookmarks(storage, first)).toEqual([row])
    expect(removeCameraBookmark(storage, first, row.id)).toEqual([])
    expect(readCameraBookmarks(storage, first)).toEqual([])
  })

  it('rejects duplicates, invalid numbers, unsupported schema versions, and excess views', () => {
    const storage = new MemoryStorage()
    saveCameraBookmark(storage, first, 'First', view)
    expect(() => saveCameraBookmark(storage, first, ' first ', view)).toThrow('already exists')
    expect(() => saveCameraBookmark(storage, first, 'Invalid', { ...view, zoom: Infinity })).toThrow()
    for (let i = 1; i < 16; i++) saveCameraBookmark(storage, first, `View ${i}`, view)
    expect(() => saveCameraBookmark(storage, first, 'Overflow', view)).toThrow('make room')
    expect(readCameraBookmarks(storage, first)).toHaveLength(16)
    storage.setItem(storage.key(0)!, JSON.stringify({ version: 2, bookmarks: [] }))
    expect(() => readCameraBookmarks(storage, first)).toThrow()
  })
  it('keeps space for a new Runtime once old scopes fill the browser budget', () => {
    const storage = new MemoryStorage()
    for (let i = 1; i <= 96; i++) saveCameraBookmark(storage, 'scope-' + i, 'View', view)
    const saved = saveCameraBookmark(storage, first, 'Current view', view)
    expect(readCameraBookmarks(storage, first)).toEqual(saved)
    expect(readCameraBookmarks(storage, 'scope-1')).toEqual([])
    expect(readCameraBookmarks(storage, 'scope-2')).toHaveLength(1)
  })

})
