import { describe, expect, it } from 'vitest'
import { cachedViewportPopulationBound, localDetailWindow, preferInitialTiles, preferOverview, retainPrefetchedWindow, retainTileSamples, tileScreenBudget, tileWindow, viewportPopulationBound } from './spatialObservation'
import { applyTileFrame, readTilePage, watchTiles } from './spatialTileStream'
import type { SpatialTileFrame, SpatialTilePage } from './protocol'

const world = { Min: { X: 1e12, Y: -2e12 }, Max: { X: 1e12 + 1e6, Y: -2e12 + 250_000 } }

describe('hierarchical observation', () => {
  it('starts large Spaces in aggregate mode only when the Runtime supports tiles', () => {
    expect(preferInitialTiles({ bounds: world, chunkSize: 64, spatialTileDepth: 8 })).toBe(true)
    expect(preferInitialTiles({ bounds: world, chunkSize: 64 })).toBe(false)
    const compact = { Min: { X: -64, Y: -40 }, Max: { X: 64, Y: 40 } }
    expect(preferInitialTiles({ bounds: compact, chunkSize: 8, spatialTileDepth: 4 })).toBe(false)
  })

  it('covers the full large Space at the deepest level within the tile budget', () => {
    expect(tileWindow(world, world, 8)).toEqual({ level: 4, x: 0, y: 0, width: 16, height: 16 })
  })

  it('reduces real query tiles to match the available CSS pixels', () => {
    expect(tileScreenBudget({ width: 938, height: 440 })).toBe(256)
    const limit = tileScreenBudget({ width: 310, height: 320 })
    expect(limit).toBe(156)
    expect(tileWindow(world, world, 8, limit)).toEqual({ level: 3, x: 0, y: 0, width: 8, height: 8 })
    expect(tileScreenBudget({ width: 1, height: 1 })).toBe(1)
  })

  it('uses a finer bounded tile window for a small region and ignores coordinates outside the Space', () => {
    const view = { Min: world.Min, Max: { X: world.Min.X + 10_000, Y: world.Min.Y + 5_000 } }
    expect(tileWindow(view, world, 8)).toEqual({ level: 8, x: 0, y: 0, width: 4, height: 7 })
    expect(tileWindow({ Min: { X: 0, Y: 0 }, Max: { X: 1, Y: 1 } }, world, 8)).toBeUndefined()
  })

  it('keeps a camera-local detailed region within the Space and its chunk budget', () => {
    expect(localDetailWindow(world, world, 64)).toEqual({
      Min: { X: 1e12 + 499_744, Y: -2e12 + 124_744 },
      Max: { X: 1e12 + 500_256, Y: -2e12 + 125_256 },
    })
    const small = { Min: { X: -64, Y: -40 }, Max: { X: 64, Y: 40 } }
    expect(localDetailWindow(small, small, 8)).toEqual({ Min: { X: -16, Y: -10 }, Max: { X: 16, Y: 10 } })
    expect(localDetailWindow(small, world, 64)).toBeUndefined()
  })

  it('retains observation mode between the two transition thresholds', () => {
    const view = { Min: world.Min, Max: { X: world.Min.X + 500_000, Y: world.Min.Y + 125_000 } }
    expect(preferOverview(view, world, true)).toBe(true)
    expect(preferOverview(view, world, false)).toBe(false)
  })
})

const shape = { Min: { X: -1, Y: -1 }, Max: { X: 1, Y: 1 } }
const page: SpatialTilePage = {
  instanceId: 'local', worldId: 'world', spaceId: 'space', level: 0, worldBounds: shape,
  topologyVersion: '1', revision: '2', logicalCount: '1', sampledAt: '2026-01-01T00:00:00Z',
  coverage: 'complete', consistency: 'atomic-space',
  tiles: [{ x: 0, y: 0, bounds: shape, logicalCount: '1' }],
}
describe('historical aggregate cache', () => {
  it('budgets complete previous windows by UTF-8 bytes, and keeps the newest fitting entries', () => {
    const historical = { ...page, worldId: '北部🌐' }
    const bytes = new TextEncoder().encode(JSON.stringify(historical)).byteLength
    const sample = (url: string, receivedAt: number, scope = 'first') =>
      ({ subscription: { url }, scope, page: historical, receivedAt })
    const next = sample('current', 6_000)
    const recent = sample('recent', 5_000)
    const older = sample('older', 3_000)
    const wrongScope = sample('private', 5_000, 'another')
    const expired = sample('expired', 1_000)
    expect(retainTileSamples([wrongScope, recent, older, expired], next, bytes)).toEqual(
      [next, { ...recent, historicalBytes: bytes }])
    expect(retainTileSamples([recent], next, bytes - 1)).toEqual([next])
    const options = [recent, older, sample('third', 2_000), sample('fourth', 1_001), expired, next]
    const windows = retainTileSamples(options, next, bytes * 8)
    expect(windows.map((entry) => entry.subscription.url)).toEqual(['current', 'recent', 'older', 'third'])
    const refreshed = sample('current', next.receivedAt + 1)
    expect(retainTileSamples(windows, refreshed, bytes * 8)[1]).toBe(windows[1])
  })
})

describe('prefetched observation windows', () => {
  it('retains a real covering window during small pans and requests the next one before coverage is exhausted', () => {
    const area = { Min: { X: 0, Y: 0 }, Max: { X: 128, Y: 128 } }
    const samples: SpatialTilePage = { ...page, worldBounds: area, level: 4, tiles: [] }
    for (let y = 2; y < 10; y++) {
      for (let x = 3; x < 11; x++) {
        samples.tiles.push({ x, y, logicalCount: '0',
          bounds: { Min: { X: x * 8, Y: y * 8 }, Max: { X: (x + 1) * 8, Y: (y + 1) * 8 } } })
      }
    }
    const desired = { level: 4, x: 4, y: 2, width: 8, height: 8 }
    const inside = { Min: { X: 35, Y: 26 }, Max: { X: 84, Y: 68 } }
    expect(retainPrefetchedWindow(desired, samples, inside, 256)).toEqual({ ...desired, x: 3 })
    const edge = { ...inside, Max: { ...inside.Max, X: 87 } }
    expect(retainPrefetchedWindow(desired, samples, edge, 256)).toEqual(desired)
    expect(retainPrefetchedWindow(desired, samples, inside, 32)).toEqual(desired)
    expect(retainPrefetchedWindow({ ...desired, level: 5 }, samples, inside, 256)).toEqual({ ...desired, level: 5 })
  })
})

describe('viewport budget from Runtime tiles', () => {
  it('uses the newest retained sample that can bound the current camera', () => {
    const view = { Min: { X: -.5, Y: -.5 }, Max: { X: .5, Y: .5 } }
    const right = { ...shape, Min: { X: 0, Y: -1 } }
    const newerNarrow = { ...page, level: 1, tiles: [{ ...page.tiles[0], bounds: right }] }
    const partial = { ...page, coverage: 'partial' as const }
    const latestComplete = { ...page, tiles: [{ ...page.tiles[0], logicalCount: '0' }] }
    expect(cachedViewportPopulationBound([newerNarrow, partial, page], view)).toBe(1n)
    expect(cachedViewportPopulationBound([newerNarrow, partial], view)).toBeUndefined()
    expect(cachedViewportPopulationBound([latestComplete, page], view)).toBe(0n)
  })

  it('uses exact tile counts as an upper bound for a smaller view and ignores partial sources', () => {
    const view = { Min: { X: -.5, Y: -.5 }, Max: { X: .5, Y: .5 } }
    expect(viewportPopulationBound(page, view)).toBe(1n)
    expect(viewportPopulationBound({ ...page, coverage: 'partial' }, view)).toBeUndefined()
    expect(viewportPopulationBound({ ...page, coverage: 'worker' }, view)).toBeUndefined()
    const half = { ...shape, Max: { X: 0, Y: 1 } }
    const oneTile = { ...page, level: 1, tiles: [{ ...page.tiles[0], bounds: half }] }
    expect(viewportPopulationBound(oneTile, view)).toBeUndefined()
    expect(viewportPopulationBound(oneTile, { ...view, Max: { X: 0, Y: .5 } })).toBeUndefined()
    const right = { ...shape, Min: { X: 0, Y: -1 } }
    const huge = { ...oneTile, tiles: [
      { ...oneTile.tiles[0], logicalCount: '9007199254740993' },
      { x: 1, y: 0, bounds: right, logicalCount: '10' },
    ] }
    expect(viewportPopulationBound(huge, view)).toBe(9007199254741003n)
  })
})

const window = { level: 0, x: 0, y: 0, width: 1, height: 1 }
const first: SpatialTileFrame = { type: 'snapshot', streamId: 'observed-generation', sequence: '1', page }
const change: SpatialTileFrame = { type: 'delta', streamId: first.streamId, sequence: '2', base: '1',
  page: { ...page, revision: '3', logicalCount: '0', tiles: [{ ...page.tiles[0], logicalCount: '0' }] },
}

describe('spatial tile stream', () => {
  it('replaces changed tile counts and reuses the tile list for an empty delta', () => {
    const baseline = applyTileFrame(window, undefined, first)
    const updated = applyTileFrame(window, baseline, change)
    expect(updated.page.tiles[0].logicalCount).toBe('0')
    expect(baseline.page.tiles[0].logicalCount).toBe('1')
    const idle: SpatialTileFrame = { ...change, sequence: '3', base: '2', page: { ...change.page, tiles: [] } }
    expect(applyTileFrame(window, updated, idle).page.tiles).toBe(updated.page.tiles)
  })

  it('rejects gaps, duplicates, other generations and misplaced tiles before applying changes', () => {
    const baseline = applyTileFrame(window, undefined, first)
    expect(() => applyTileFrame(window, baseline, { ...change, sequence: '3' })).toThrow('sequence')
    expect(() => applyTileFrame(window, baseline, { ...change, streamId: 'prior-generation' })).toThrow('sequence')
    expect(() => applyTileFrame(window, baseline, { ...change, base: '0' })).toThrow('baseline')
    expect(() => applyTileFrame(window, baseline, { ...change, page: { ...change.page, tiles: [...change.page.tiles, ...change.page.tiles] } })).toThrow('tile change')
    expect(() => applyTileFrame(window, baseline, { ...change, page: { ...change.page, tiles: [{ ...change.page.tiles[0], x: 1 }] } })).toThrow('tile change')
    const updated = applyTileFrame(window, baseline, change)
    expect(() => applyTileFrame(window, updated, change)).toThrow('sequence')
    expect(applyTileFrame(window, undefined, { ...first, streamId: 'new-generation' }).page.tiles[0].logicalCount).toBe('1')
  })
})

describe('aggregate response byte budget', () => {
  const maxBytes = 2 * 1024 * 1024
  const encoder = new TextEncoder()

  function body(chunks: Uint8Array[], kind: string) {
    return new Response(new ReadableStream<Uint8Array>({
      start(controller) {
        for (const chunk of chunks) controller.enqueue(chunk)
        controller.close()
      },
    }), { headers: { 'Content-Type': kind } })
  }

  it('decodes a real UTF-8 boundary and preserves successive frame sequences', async () => {
    const frames = [first, change].map((frame) => JSON.stringify({ ...frame, streamId: '世界' }) + '\n')
    const data = encoder.encode(frames.join(''))
    const split = data.indexOf(0xe4) + 1
    expect(split).toBeGreaterThan(0)
    const seen: string[] = []
    const received: number[] = []
    await expect(watchTiles(body([data.slice(0, split), data.slice(split)], 'application/x-ndjson'), window,
      (sample, frame) => seen.push(frame.streamId + '/' + sample.logicalCount),
      (bytes) => received.push(bytes))).rejects.toThrow('disconnected')
    expect(seen).toEqual(['世界/1', '世界/0'])
    expect(received).toEqual(frames.map((frame) => encoder.encode(frame).length))
  })

  it('rejects an oversized UTF-8 NDJSON frame before decoding it', async () => {
    const record = JSON.stringify({ ...first, commentary: '中'.repeat(700_000) })
    const data = encoder.encode(record + '\n')
    expect(record.length).toBeLessThan(maxBytes)
    expect(data.length).toBeGreaterThan(maxBytes)
    await expect(watchTiles(body([data.slice(0, 900_000), data.slice(900_000)], 'application/x-ndjson'), window,
      () => { throw new Error('Oversized data reached the renderer.') })).rejects.toThrow('frame exceeds the size limit')
  })

  it('accepts finite pages at the byte limit and rejects excess or mismatched windows', async () => {
    const raw = JSON.stringify(page)
    const exact = encoder.encode(raw.padEnd(maxBytes))
    await expect(readTilePage(body([exact], 'application/json'), window)).resolves.toEqual(page)
    await expect(readTilePage(body([exact, encoder.encode(' ')], 'application/json'), window)).rejects.toThrow('page exceeds')
    await expect(readTilePage(body([encoder.encode(raw)], 'application/json'), { ...window, width: 2 })).rejects.toThrow('window changed')
  })
})
