import type { Bounds, Vec } from './protocol'

export type Camera = { center: Vec; scale: number }
export type Point = { x: number; y: number }
type Screen = { width: number; height: number }

export function worldToScreen(point: Vec, camera: Camera, screen: Screen): Point {
  return {
    x: (point.X - camera.center.X) * camera.scale + screen.width / 2,
    y: (camera.center.Y - point.Y) * camera.scale + screen.height / 2,
  }
}

export function screenToWorld(point: Point, camera: Camera, screen: Screen): Vec {
  return {
    X: camera.center.X + (point.x - screen.width / 2) / camera.scale,
    Y: camera.center.Y - (point.y - screen.height / 2) / camera.scale,
  }
}

export function fitCamera(bounds: Bounds, screen: Screen): Camera {
  const width = bounds.Max.X - bounds.Min.X
  const height = bounds.Max.Y - bounds.Min.Y
  return {
    center: { X: bounds.Min.X + width / 2, Y: bounds.Min.Y + height / 2 },
    scale: Math.min(screen.width / width, screen.height / height) * .83,
  }
}

export function cameraScaleLimits(bounds: Bounds, fitScale: number): [number, number] {
  const largest = Math.max(Math.abs(bounds.Min.X), Math.abs(bounds.Min.Y), Math.abs(bounds.Max.X), Math.abs(bounds.Max.Y))
  const precision = 8 * largest * Number.EPSILON
  const preferred = Math.max(64, fitScale * 150)
  return [.35 * fitScale, Math.max(fitScale, Math.min(preferred, 1 / precision))]
}

export function zoomCamera(camera: Camera, point: Point, screen: Screen, scale: number, limits: [number, number]): Camera {
  if (Number.isNaN(scale) || !Number.isFinite(point.x) || !Number.isFinite(point.y)) return camera
  const nextScale = Math.max(limits[0], Math.min(limits[1], scale))
  const anchor = screenToWorld(point, camera, screen)
  const after = screenToWorld(point, { center: camera.center, scale: nextScale }, screen)
  return { scale: nextScale, center: { X: camera.center.X + (anchor.X - after.X), Y: camera.center.Y + (anchor.Y - after.Y) } }
}

// A saved view keeps the same zoom relative to a fit of the Space on any screen.
export type CameraView = { center: Vec; zoom: number }

export function insideBounds(position: Vec, bounds: Bounds): boolean {
  return Number.isFinite(position.X) && Number.isFinite(position.Y) &&
    position.X >= bounds.Min.X && position.X <= bounds.Max.X &&
    position.Y >= bounds.Min.Y && position.Y <= bounds.Max.Y
}

export function intersectBounds(bounds: Bounds, space: Bounds): Bounds | undefined {
  if (![bounds.Min.X, bounds.Min.Y, bounds.Max.X, bounds.Max.Y].every(Number.isFinite)) return
  const Min = { X: Math.max(bounds.Min.X, space.Min.X), Y: Math.max(bounds.Min.Y, space.Min.Y) }
  const Max = { X: Math.min(bounds.Max.X, space.Max.X), Y: Math.min(bounds.Max.Y, space.Max.Y) }
  return Min.X < Max.X && Min.Y < Max.Y ? { Min, Max } : undefined
}

export function chunkBounds(x: number, y: number, size: number, space: Bounds): Bounds | undefined {
  const indexLimit = 2 ** 52
  if (!Number.isInteger(x) || Math.abs(x) > indexLimit || !Number.isInteger(y) || Math.abs(y) > indexLimit) return
  return intersectBounds({ Min: { X: x * size, Y: y * size }, Max: { X: (x + 1) * size, Y: (y + 1) * size } }, space)
}

const historyLimit = 64

export class CameraHistory {
  private views: CameraView[]
  private index = 0

  constructor(initial: CameraView) {
    this.views = [initial]
  }

  get hasPrevious() { return this.index > 0 }
  get hasNext() { return this.index < this.views.length - 1 }

  record(view: CameraView) {
    const current = this.views[this.index]
    if (view.center.X === current.center.X && view.center.Y === current.center.Y &&
        Math.abs(view.zoom / current.zoom - 1) < 1e-10) return
    this.views.splice(this.index + 1, this.views.length, view)
    if (this.views.length > historyLimit) this.views.shift()
    this.index = this.views.length - 1
  }

  step(direction: -1 | 1): CameraView | undefined {
    const next = this.index + direction
    if (next < 0 || next >= this.views.length) return
    this.index = next
    return this.views[next]
  }
}
