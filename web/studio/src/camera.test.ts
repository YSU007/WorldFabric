import { describe, expect, it } from 'vitest'
import { CameraHistory, cameraScaleLimits, chunkBounds, fitCamera, screenToWorld, worldToScreen, zoomCamera } from './camera'

const bounds = { Min: { X: 1e12, Y: -2e12 }, Max: { X: 1e12 + 1e6, Y: -2e12 + 250_000 } }
const screen = { width: 1200, height: 780 }

describe('World Explorer camera precision', () => {
  it('fits the entire large, non-square world at signed coordinate offsets', () => {
    const camera = fitCamera(bounds, screen)
    const min = worldToScreen(bounds.Min, camera, screen)
    const max = worldToScreen(bounds.Max, camera, screen)
    expect(min.x).toBeGreaterThan(0)
    expect(max.x).toBeLessThan(screen.width)
    expect(min.y).toBeLessThan(screen.height)
    expect(max.y).toBeGreaterThan(0)
    expect(screenToWorld(min, camera, screen)).toEqual(bounds.Min)
    expect(screenToWorld(max, camera, screen)).toEqual(bounds.Max)
  })

  it('zooms from full world to nearby entities while retaining the cursor anchor', () => {
    const fitted = fitCamera(bounds, screen)
    const limits = cameraScaleLimits(bounds, fitted.scale)
    const cursor = { x: 813, y: 432 }
    const anchor = screenToWorld(cursor, fitted, screen)
    const zoomed = zoomCamera(fitted, cursor, screen, Infinity, limits)
    expect(zoomed.scale).toBe(64)
    const projected = worldToScreen(anchor, zoomed, screen)
    expect(Math.abs(projected.x - cursor.x)).toBeLessThan(.05)
    expect(Math.abs(projected.y - cursor.y)).toBeLessThan(.05)
    const entity = { X: anchor.X + .5, Y: anchor.Y + .25 }
    const nearby = worldToScreen(entity, zoomed, screen)
    expect(nearby.x - projected.x).toBeCloseTo(32)
    expect(nearby.y - projected.y).toBeCloseTo(-16)
    expect(screenToWorld(nearby, zoomed, screen)).toEqual(entity)
    expect(zoomCamera(zoomed, cursor, screen, NaN, limits)).toEqual(zoomed)
  })
})

describe('camera destinations and view history', () => {
  it('clips grid chunks at Space edges and supports signed chunk indices', () => {
    const area = { Min: { X: -15, Y: -2 }, Max: { X: 16, Y: 36 } }
    expect(chunkBounds(-2, 0, 8, area)).toEqual({ Min: { X: -15, Y: 0 }, Max: { X: -8, Y: 8 } })
    expect(chunkBounds(2, 0, 8, area)).toBeUndefined()
    expect(chunkBounds(1.2, 0, 8, area)).toBeUndefined()
    expect(chunkBounds(Infinity, 0, 8, area)).toBeUndefined()
    const x = 1e12 / 8
    const y = -2e12 / 8
    expect(chunkBounds(x, y, 8, bounds)).toEqual({ Min: bounds.Min, Max: { X: 1e12 + 8, Y: -2e12 + 8 } })
  })

  it('deduplicates a settled view, supports previous and next, and drops the old forward branch', () => {
    const view = (X: number, zoom = 1) => ({ center: { X, Y: 0 }, zoom })
    const range = new CameraHistory(view(0))
    range.record(view(0))
    expect(range.hasPrevious).toBe(false)
    range.record(view(100, 2))
    range.record(view(-8, 10))
    expect(range.step(-1)).toEqual(view(100, 2))
    expect(range.step(1)).toEqual(view(-8, 10))
    range.step(-1)
    range.record(view(3, 3))
    expect(range.step(1)).toBeUndefined()
    expect(range.step(-1)).toEqual(view(100, 2))
    expect(range.step(-1)).toEqual(view(0))
    expect(range.step(-1)).toBeUndefined()
  })

  it('retains a bounded number of entries', () => {
    const range = new CameraHistory({ center: { X: 0, Y: 0 }, zoom: 1 })
    for (let X = 1; X < 100; X++) range.record({ center: { X, Y: 0 }, zoom: 1 })
    let walked = 0
    while (range.step(-1)) walked++
    expect(walked).toBe(63)
  })
})
