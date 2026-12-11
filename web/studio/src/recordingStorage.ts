import { readRecording, writeRecording, type Recording } from './recordingArchive'

const databaseName = 'worldfabric-observations'
const maxEntries = 4
const maxBytes = 16 * 1024 * 1024
const retentionMs = 7 * 24 * 60 * 60 * 1000

export type SavedRecording = {
  id: string
  worldId: string
  spaceId: string
  startedAt: string
  expiresAt: number
  bytes: number
}

function value<T>(request: IDBRequest<T>) {
  return new Promise<T>((resolve, reject) => {
    request.onsuccess = () => resolve(request.result)
    request.onerror = () => reject(request.error)
  })
}

async function withStorage<T>(
  action: (index: IDBObjectStore, data: IDBObjectStore, retained: SavedRecording[], now: number) => T | Promise<T>,
) {
  const opening = indexedDB.open(databaseName, 1)
  opening.onupgradeneeded = () => {
    opening.result.createObjectStore('index', { keyPath: 'id' })
    opening.result.createObjectStore('data')
  }
  const db = await value(opening)
  try {
    const tx = db.transaction(['index', 'data'], 'readwrite')
    const finished = new Promise<void>((resolve, reject) => {
      tx.oncomplete = () => resolve()
      tx.onabort = () => reject(tx.error ?? new Error('Local recording storage was interrupted.'))
    })
    // Observe a transaction abort even when a request in the same transaction also fails.
    void finished.catch(() => undefined)
    const index = tx.objectStore('index')
    const data = tx.objectStore('data')
    try {
      const records: SavedRecording[] = await value(index.getAll(null, maxEntries + 1))
      const now = Date.now()
      const retained = records.filter((record) => {
        if (record.expiresAt > now) return true
        index.delete(record.id)
        data.delete(record.id)
        return false
      }).sort((a, b) => b.expiresAt - a.expiresAt)
      const result = await action(index, data, retained, now)
      await finished
      return result
    } catch (error) {
      if (tx.error === null) {
        try { tx.abort() } catch { /* A failed request may already have closed it. */ }
      }
      throw error
    }
  } finally {
    db.close()
  }
}

export function listSavedRecordings() {
  return withStorage((_index, _data, retained) => retained)
}

export async function saveRecording(archive: Recording) {
  const packaged = await writeRecording(archive)
  const bytes = new TextEncoder().encode(packaged).byteLength
  if (bytes > maxBytes) throw new Error('This recording is larger than the browser storage budget.')
  return withStorage((index, data, retained, now) => {
    const record = {
      id: crypto.randomUUID(), worldId: archive.worldId, spaceId: archive.space.id,
      startedAt: archive.startedAt, expiresAt: now + retentionMs, bytes,
    }
    let total = retained.reduce((sum, item) => sum + item.bytes, bytes)
    while (retained.length >= maxEntries || total > maxBytes) {
      const oldest = retained.pop()!
      total -= oldest.bytes
      index.delete(oldest.id)
      data.delete(oldest.id)
    }
    index.add(record)
    data.add(packaged, record.id)
    return [record, ...retained]
  })
}

export async function openSavedRecording(id: string) {
  const packaged = await withStorage((_index, data, retained) => {
    if (!retained.some((record) => record.id === id)) return undefined
    return value(data.get(id))
  })
  if (typeof packaged !== 'string') throw new Error('This recording has expired or is unavailable.')
  return readRecording(packaged)
}

export function removeSavedRecording(id: string) {
  return withStorage((index, data, retained) => {
    index.delete(id)
    data.delete(id)
    return retained.filter((item) => item.id !== id)
  })
}
