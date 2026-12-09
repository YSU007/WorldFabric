import { operationObserver } from './renderMetrics'
import { maxObservationPayloadBytes } from './observationPayload'
import { spatialTileFrameSchema, spatialTileSchema, type Bounds, type SpatialTileFrame, type SpatialTilePage } from './protocol'

export type TileWindow = { level: number; x: number; y: number; width: number; height: number; kind?: string; authority?: string; population?: SpatialTilePage['population'] }
type TileBaseline = { frame: SpatialTileFrame; page: SpatialTilePage }

export function tilePageBounds(page: SpatialTilePage): Bounds | undefined {
  const first = page.tiles[0]?.bounds
  const last = page.tiles.at(-1)?.bounds
  if (first && last) return { Min: first.Min, Max: last.Max }
}

export function sameBounds(a: Bounds, b: Bounds) {
  return a.Min.X === b.Min.X && a.Min.Y === b.Min.Y && a.Max.X === b.Max.X && a.Max.Y === b.Max.Y
}

export function validAuthorityCounts(page: SpatialTilePage) {
  if (page.authorityCounts === undefined) return page.authorityCountsScope === undefined && page.spatialWorkerCounts === undefined
  if (page.consistency !== 'committed-authority' || page.authorityNode) return false
  const population = page.authorityCountsScope === 'tile-window'
    ? page.tiles.reduce((count, tile) => count + BigInt(tile.logicalCount), 0n)
    : BigInt(page.logicalCount)
  return validNodeDistribution(page.authorityCounts, population) && (!page.spatialWorkerCounts ||
    page.authorityCountsScope === 'tile-window' && validNodeDistribution(page.spatialWorkerCounts.workers, population))
}

function validNodeDistribution(groups: NonNullable<SpatialTilePage['authorityCounts']>, population: bigint) {
  const seen = new Set<string>()
  let sum = 0n
  for (const group of groups) {
    const count = BigInt(group.count)
    if (count === 0n || seen.has(group.nodeId)) return false
    seen.add(group.nodeId)
    sum += count
  }
  return sum === population
}

export function applyTileFrame(window: TileWindow, previous: TileBaseline | undefined, frame: SpatialTileFrame, recordedCheckpoint = false): TileBaseline {
  const next = frame.page
  if (next.regionalPersistentTimers !== undefined || next.authorityCountsScope || !validAuthorityCounts(next)) throw new Error('Aggregate authority counts do not match the sample.')
  const prior = previous?.page
  const sequence = BigInt(frame.sequence)
  if ((!previous && recordedCheckpoint ? sequence < 1n : sequence !== BigInt(previous?.frame.sequence ?? '0') + 1n) ||
    previous && (frame.streamId !== previous.frame.streamId || next.instanceId !== prior?.instanceId)) {
    throw new Error('Aggregate stream sequence changed.')
  }
  let tiles: SpatialTilePage['tiles']
  if (frame.type === 'snapshot') {
    if (frame.base) throw new Error('Invalid aggregate snapshot.')
    tiles = next.tiles
  } else {
    const sourceChanged = next.consistency === 'committed-authority' &&
      (next.sources?.[0]?.workerId !== prior?.sources?.[0]?.workerId || next.sources?.[0]?.instanceId !== prior?.sources?.[0]?.instanceId)
    if (!previous || !prior || sourceChanged || frame.base !== previous.frame.sequence || next.worldId !== prior.worldId ||
      next.spaceId !== prior.spaceId || next.topologyVersion !== prior.topologyVersion ||
      next.consistency !== prior.consistency || next.authorityNode !== prior.authorityNode || next.population !== prior.population ||
      (next.authorityCounts === undefined) !== (prior.authorityCounts === undefined) || next.storageClusterId !== prior.storageClusterId || !sameBounds(next.worldBounds, prior.worldBounds)) {
      throw new Error('Aggregate stream baseline changed.')
    }
    tiles = next.tiles.length ? prior.tiles.slice() : prior.tiles
    let last = -1
    for (const tile of next.tiles) {
      const x = tile.x - window.x, y = tile.y - window.y
      const index = y * window.width + x
      if (x < 0 || y < 0 || x >= window.width || y >= window.height || index <= last ||
        !tiles[index] || !sameBounds(tile.bounds, tiles[index].bounds)) {
        throw new Error('Invalid aggregate tile change.')
      }
      tiles[index] = tile
      last = index
    }
  }
  validateTileWindow(window, next, tiles)
  return { frame, page: { ...next, tiles } }
}

function validateTileWindow(window: TileWindow, next: SpatialTilePage, tiles = next.tiles) {
  if (next.authorityNode !== window.authority || (window.authority && next.consistency !== 'committed-authority') ||
    next.population !== window.population || (window.population &&
      next.consistency !== (window.population.startsWith('committed-') ? 'committed-authority' : 'atomic-space')) ||
    next.entityKind !== window.kind || (window.kind && next.consistency !== 'atomic-space' && next.consistency !== 'committed-authority') ||
    next.level !== window.level || tiles.length !== window.width * window.height ||
    tiles.some((tile, index) => tile.x !== window.x + index % window.width || tile.y !== window.y + Math.floor(index / window.width))) {
    throw new Error('Aggregate tile window changed.')
  }
}

export async function readTilePage(response: Response, window: TileWindow, recordPayload?: (bytes: number) => void): Promise<SpatialTilePage> {
  if (!response.body) throw new Error('The server did not return an aggregate page.')
  const reader = response.body.getReader()
  const decoder = new TextDecoder('utf-8', { fatal: true })
  let bytes = 0
  let payload = ''
  try {
    for (;;) {
      const { value, done } = await reader.read()
      if (done) break
      bytes += value.byteLength
      if (bytes > maxObservationPayloadBytes) throw new Error('Aggregate page exceeds the size limit.')
      payload += decoder.decode(value, { stream: true })
    }
    const sample = operationObserver()
    const start = sample ? performance.now() : undefined
    const page = spatialTileSchema.parse(JSON.parse(payload + decoder.decode()))
    validateTileWindow(window, page)
    if (sample && start !== undefined) sample('tileUpdate', performance.now() - start)
    recordPayload?.(bytes)
    return page
  } finally {
    await reader.cancel().catch(() => undefined)
    reader.releaseLock()
  }
}

export async function watchTiles(response: Response, window: TileWindow, accept: (page: SpatialTilePage, frame: SpatialTileFrame) => void, recordPayload?: (bytes: number) => void) {
  if (!response.body || response.headers.get('Content-Type') !== 'application/x-ndjson') {
    throw new Error('The server did not return an aggregate stream.')
  }
  const reader = response.body.getReader()
  const decoder = new TextDecoder('utf-8', { fatal: true })
  let pending = ''
  let bytes = 0
  let baseline: TileBaseline | undefined
  try {
    for (;;) {
      const { value, done } = await reader.read()
      if (done) throw new Error('Aggregate stream disconnected.')
      let start = 0
      while (start < value.byteLength) {
        const newline = value.indexOf(10, start)
        const end = newline === -1 ? value.byteLength : newline
        bytes += end - start
        if (bytes > maxObservationPayloadBytes) throw new Error('Aggregate frame exceeds the size limit.')
        pending += decoder.decode(value.subarray(start, end), { stream: newline === -1 })
        if (newline === -1) break
        const sample = operationObserver()
        const started = sample ? performance.now() : undefined
        const frame = spatialTileFrameSchema.parse(JSON.parse(pending))
        baseline = applyTileFrame(window, baseline, frame)
        if (sample && started !== undefined && (frame.type === 'snapshot' || frame.page.tiles.length)) {
          sample('tileUpdate', performance.now() - started)
        }
        recordPayload?.(bytes + 1)
        accept(baseline.page, frame)
        start = newline + 1
        pending = ''
        bytes = 0
      }
    }
  } finally {
    await reader.cancel().catch(() => undefined)
    reader.releaseLock()
  }
}
