import { Application, Container, Graphics, Sprite, Text, TextStyle, Texture } from 'pixi.js'
import type { Bounds, Entity, Space, Vec } from './protocol'
import { selectEntity, useWorld } from './store'
import { frameObserver } from './renderMetrics'

const minOverviewEntities = 2048
const overviewTilePixels = 12

const palette = [0x63c2b9, 0xe6b760, 0xa398e7, 0x7ba7e8, 0xe48c8c]
// Pixi keys text measurements by style identity. Reuse the palette across map lifecycles.
const cellLabelStyles = new Map(palette.map((color) => [color, new TextStyle({
  fontFamily: 'monospace', fontSize: 10, letterSpacing: 2, fill: color,
})]))
export function cellColor(id: string): number {
  let hash = 0
  for (const rune of id) hash = (hash * 31 + rune.charCodeAt(0)) >>> 0
  return palette[hash % palette.length]
}

type Marker = Pick<Entity, 'id' | 'position' | 'kind'> & Partial<Pick<Entity, 'authorityCell' | 'authorityWorker'>>
type Point = { x: number; y: number }
type Camera = { center: Vec; scale: number }

function overlaps(a: Bounds, b: Bounds) {
  return a.Min.X <= b.Max.X && b.Min.X <= a.Max.X && a.Min.Y <= b.Max.Y && b.Min.Y <= a.Max.Y
}

function kindColor(kind: string) {
  switch (kind) {
    case 'player': return 0x61dfcb
    case 'npc': return 0xe5b46e
    case 'troop': return 0xb6a1f4
    case 'city': return 0x81b7f0
    default: return 0xb5c4d4
  }
}

export async function startRenderer(host: HTMLDivElement, space: Space, actor?: string, signal?: AbortSignal) {
  const app = new Application()
  await app.init({
    background: '#101b24', antialias: true, preference: 'webgl', autoStart: false,
    width: Math.max(1, host.clientWidth), height: Math.max(1, host.clientHeight),
    resolution: Math.min(devicePixelRatio, 2), autoDensity: true,
  })
  if (signal?.aborted) {
    app.destroy({ removeView: true }, { children: true })
    return () => {}
  }

  host.append(app.canvas)
  app.canvas.setAttribute('aria-label', 'Live world map')
  app.canvas.tabIndex = 0
  const geometry = new Graphics()
  const annotations = new Graphics()
  const dots = new Container()
  const authorityRings = new Container()
  const ringArtwork = new Graphics().circle(8, 8, 7).stroke({ color: 0xffffff, width: 1.5 })
  const ringTexture = app.renderer.generateTexture({ target: ringArtwork, resolution: 2, antialias: true })
  ringArtwork.destroy({ context: true })
  const chrome = new Graphics()
  const cellLabels = space.cells.map((cell) => new Text({
    text: '', style: cellLabelStyles.get(cellColor(cell.worker || cell.id)),
  }))
  app.stage.addChild(geometry, annotations, dots, ...cellLabels, authorityRings, chrome)
  const pool: Sprite[] = []
  const ringPool: Sprite[] = []
  const labels = new Map(space.cells.map((cell, i) => [cell.id, cellLabels[i]]))
  const bounds = space.bounds
  const camera: Camera = { center: { X: 0, Y: 0 }, scale: 1 }
  let fitScale = 1
  let frame = 0
  let viewportTimer: ReturnType<typeof setTimeout>
  let drag: { start: Point; last: Point; moved: boolean; box: boolean } | null = null
  let painted: Marker[] = []
  let rendered: Marker[] = []
  let overview = false
  let disposed = false

  function screen(v: Vec): Point {
    return { x: (v.X - camera.center.X) * camera.scale + app.screen.width / 2,
      y: (camera.center.Y - v.Y) * camera.scale + app.screen.height / 2 }
  }

  function world(p: Point): Vec {
    return { X: camera.center.X + (p.x - app.screen.width / 2) / camera.scale,
      Y: camera.center.Y - (p.y - app.screen.height / 2) / camera.scale }
  }

  function viewBounds(): Bounds {
    return { Min: world({ x: 0, y: app.screen.height }), Max: world({ x: app.screen.width, y: 0 }) }
  }

  function publishViewport() {
    clearTimeout(viewportTimer)
    viewportTimer = setTimeout(() => {
      const view = viewBounds()
      const margin = 4 / camera.scale
      useWorld.setState({ viewport: {
        Min: { X: view.Min.X - margin, Y: view.Min.Y - margin },
        Max: { X: view.Max.X + margin, Y: view.Max.Y + margin },
      } })
    }, 110)
    invalidate()
  }

  function invalidate() {
    if (!frame && !disposed) {
      frame = requestAnimationFrame(() => {
        frame = 0
        const sample = frameObserver()
        if (sample) {
          const started = performance.now()
          const drawnEntities = paint()
          sample(performance.now() - started, drawnEntities)
        } else {
          paint()
        }
      })
    }
  }

  function zoomAt(point: Point, scale: number) {
    const anchor = world(point)
    camera.scale = Math.max(fitScale * .35, Math.min(fitScale * 150, scale))
    const end = world(point)
    camera.center = { X: camera.center.X + anchor.X - end.X, Y: camera.center.Y + anchor.Y - end.Y }
    publishViewport()
  }

  function fit() {
    const width = bounds.Max.X - bounds.Min.X
    const height = bounds.Max.Y - bounds.Min.Y
    fitScale = Math.min(app.screen.width / width, app.screen.height / height) * 0.83
    camera.scale = fitScale
    camera.center = { X: bounds.Min.X + width / 2, Y: bounds.Min.Y + height / 2 }
    publishViewport()
  }

  function rectangle(g: Graphics, rect: Bounds) {
    const p = screen({ X: rect.Min.X, Y: rect.Max.Y })
    const end = screen({ X: rect.Max.X, Y: rect.Min.Y })
    return g.rect(p.x, p.y, end.x - p.x, end.y - p.y)
  }

  function paint() {
    const state = useWorld.getState()
    const view = viewBounds()
    const layers = state.layers
    const supports = (layer: string) => space.layers.includes(layer)
    const current = state.playerOnly ? (state.playerView?.visible ?? []) : state.entities.values()
    painted = []
    for (const entity of current) {
      const p = entity.position
      if (p.X >= view.Min.X && p.X <= view.Max.X && p.Y >= view.Min.Y && p.Y <= view.Max.Y) painted.push(entity)
    }
    const densityAvailable = !state.playerOnly && supports('chunks')
    overview = densityAvailable && layers.entities && painted.length >= minOverviewEntities && camera.scale < fitScale * .75
    const mode = overview ? 'overview' : 'detail'
    if (app.canvas.dataset.renderMode !== mode) {
      app.canvas.dataset.renderMode = mode
      if (overview) app.canvas.setAttribute('aria-description', 'Density overview of the observed viewport. Click to zoom in.')
      else app.canvas.removeAttribute('aria-description')
    }
    rendered = overview ? painted.filter((entity) => entity.id === actor || entity.id === state.selected) : painted
    geometry.clear()
    annotations.clear()
    chrome.clear()

    if (!state.playerOnly) {
      rectangle(geometry, bounds).fill({ color: 0x15242d }).stroke({ color: 0x394e60, width: 1 })
      if (layers.cells || layers.workers) {
        for (const tile of space.cells) {
          if (!overlaps(tile.bounds, view)) continue
          const color = cellColor(tile.worker || tile.id)
          rectangle(geometry, tile.bounds).fill({ color, alpha: layers.workers && tile.worker ? 0.13 : 0.055 })
            .stroke({ color, alpha: 0.48, width: 1 })
        }
      }
      if (layers.chunks && supports('chunks')) paintChunks(view)
      for (const cell of space.cells) {
        const label = labels.get(cell.id)!
        label.visible = (layers.cells || layers.workers) && overlaps(cell.bounds, view)
        if (label.visible) {
          const p = screen({ X: cell.bounds.Min.X, Y: cell.bounds.Max.Y })
          label.position.set(Math.max(p.x + 12, 12), Math.max(p.y + 14, 14))
          label.text = (layers.workers && cell.worker ? cell.worker : cell.id).toUpperCase()
        }
      }
    } else {
      for (const label of cellLabels) label.visible = false
    }

    if (overview || layers.density && densityAvailable) {
      const chunk = space.chunkSize
      // Keep the overview tiles large enough to distinguish. The counts
      // always come from the actual entities inside this painted viewport.
      const group = overview ? Math.max(1, 2 ** Math.ceil(Math.log2(overviewTilePixels / (chunk * camera.scale)))) : 1
      const size = chunk * group
      const bins = new Map<string, { count: number; x: number; y: number }>()
      let peak = 0
      for (const entity of painted) {
        const x = Math.floor(entity.position.X / size)
        const y = Math.floor(entity.position.Y / size)
        const key = `${x},${y}`
        const prior = bins.get(key)
        if (prior) {
          prior.count++
          peak = Math.max(peak, prior.count)
        } else {
          bins.set(key, { count: 1, x, y })
          peak = Math.max(peak, 1)
        }
      }
      const maxIntensity = Math.log2(1 + peak)
      for (const { count, x, y } of bins.values()) {
        const alpha = overview ? .15 + .49 * Math.log2(1 + count) / maxIntensity : Math.min(.64, .15 + Math.log2(count) * .09)
        rectangle(geometry, { Min: { X: x * size, Y: y * size }, Max: { X: (x + 1) * size, Y: (y + 1) * size } })
          .fill({ color: 0x68d7bb, alpha })
      }
    }

    const observer = state.playerView?.visible.find((p) => p.id === actor)
    if (state.playerOnly && state.playerView?.bounds) {
      rectangle(geometry, state.playerView.bounds).fill({ color: 0x18302e })
        .stroke({ color: 0x68d6c5, width: 1 })
    } else if (layers.aoi && observer && state.playerView) {
      const p = screen(observer.position)
      annotations.circle(p.x, p.y, state.playerView.radius * camera.scale)
        .fill({ color: 0x6adacd, alpha: 0.04 }).stroke({ color: 0x68d6c5, alpha: 0.7, width: 1 })
    }

    if (!state.playerOnly && layers.routes && state.troop?.waypoints?.length) {
      const first = screen(state.troop.waypoints[0].position)
      annotations.moveTo(first.x, first.y)
      for (const point of state.troop.waypoints.slice(1)) {
        const p = screen(point.position)
        annotations.lineTo(p.x, p.y)
      }
      annotations.stroke({ color: 0xaaa0f4, width: 2, alpha: 0.75 })
      for (const point of state.troop.waypoints) {
        const p = screen(point.position)
        annotations.circle(p.x, p.y, 3).fill(0xaaa0f4)
      }
      const projection = screen(state.troop.position)
      annotations.circle(projection.x, projection.y, 8).stroke({ color: 0xb6a1f4, width: 1.5 })
    }

    const selected = new Set(state.selection)
    const count = layers.entities ? rendered.length : 0
    authorityRings.visible = layers.authority && !state.playerOnly
    for (let i = 0; i < count; i++) {
      const e = rendered[i]
      if (!pool[i]) {
        const sprite = new Sprite(Texture.WHITE)
        sprite.anchor.set(0.5)
        dots.addChild(sprite)
        pool.push(sprite)
      }
      const sprite = pool[i], p = screen(e.position)
      const isSelected = selected.has(e.id) && !state.playerOnly
      const owner = e.authorityWorker || e.authorityCell
      sprite.visible = true
      sprite.position.set(p.x, p.y)
      sprite.rotation = e.kind === 'player' ? Math.PI / 4 : 0
      sprite.tint = kindColor(e.kind)
      sprite.width = sprite.height = e.id === actor ? 9 : camera.scale < fitScale * 0.8 ? 4 : 6
      if (authorityRings.visible && owner && !ringPool[i]) {
        const ring = new Sprite(ringTexture)
        ring.anchor.set(0.5)
        ring.alpha = 0.8
        authorityRings.addChild(ring)
        ringPool[i] = ring
      }
      const ring = ringPool[i]
      if (ring && authorityRings.visible) {
        ring.visible = Boolean(owner)
        if (owner) {
          ring.position.set(p.x, p.y)
          ring.tint = cellColor(owner)
        }
      }
      if (isSelected) chrome.circle(p.x, p.y, 12).stroke({ color: 0xe3f6fa, width: 1.5 })
    }
    for (let i = count; i < pool.length; i++) pool[i].visible = false
    for (let i = count; i < ringPool.length; i++) {
      if (ringPool[i]) ringPool[i].visible = false
    }

    if (layers.ghosts && !state.playerOnly && state.detail?.ghosts.length) {
      const p = screen(state.detail.position)
      for (const [i, replica] of state.detail.ghosts.entries()) {
        chrome.circle(p.x, p.y, 16 + i * 3).stroke({ color: cellColor(replica.replicaCell), alpha: 0.75, width: 1 })
      }
    }
    if (layers.timers && !state.playerOnly && state.detail?.timers?.length) {
      const p = screen(state.detail.position)
      chrome.circle(p.x + 15, p.y - 12, 5).fill(0x182630).stroke({ color: 0xf2bd72, width: 1.5 })
      chrome.moveTo(p.x + 15, p.y - 15).lineTo(p.x + 15, p.y - 12).lineTo(p.x + 17, p.y - 11)
        .stroke({ color: 0xf2bd72, width: 1 })
    }
    if (drag?.moved && drag.box) {
      const { start, last } = drag
      chrome.rect(Math.min(start.x, last.x), Math.min(start.y, last.y), Math.abs(start.x - last.x), Math.abs(start.y - last.y))
        .fill({ color: 0x60dfcf, alpha: 0.1 }).stroke({ color: 0x60dfcf, width: 1 })
    }
    app.render()
    return count
  }

  function paintChunks(view: Bounds) {
    const size = space.chunkSize
    const left = Math.max(bounds.Min.X, view.Min.X)
    const right = Math.min(bounds.Max.X, view.Max.X)
    const bottom = Math.max(bounds.Min.Y, view.Min.Y)
    const top = Math.min(bounds.Max.Y, view.Max.Y)
    if (left >= right || bottom >= top || size * camera.scale < 6) return
    const minX = Math.ceil(left / size), maxX = Math.floor(right / size)
    const minY = Math.ceil(bottom / size), maxY = Math.floor(top / size)
    if (maxX - minX > 256 || maxY - minY > 256) return
    for (let i = minX; i <= maxX; i++) {
      const a = screen({ X: i * size, Y: top }), b = screen({ X: i * size, Y: bottom })
      geometry.moveTo(a.x, a.y).lineTo(b.x, b.y)
    }
    for (let i = minY; i <= maxY; i++) {
      const a = screen({ X: left, Y: i * size }), b = screen({ X: right, Y: i * size })
      geometry.moveTo(a.x, a.y).lineTo(b.x, b.y)
    }
    geometry.stroke({ color: 0x435d70, alpha: 0.45, width: 1 })
  }

  const point = (e: MouseEvent) => {
    const rect = app.canvas.getBoundingClientRect()
    return { x: e.clientX - rect.left, y: e.clientY - rect.top }
  }
  const input = new AbortController()
  const opts = { signal: input.signal }
  app.canvas.addEventListener('pointerdown', (e) => {
    if (e.button !== 0) return
    app.canvas.focus()
    app.canvas.setPointerCapture(e.pointerId)
    const start = point(e)
    drag = { start, last: start, moved: false, box: e.shiftKey || useWorld.getState().tool === 'select' }
  }, opts)
  app.canvas.addEventListener('pointermove', (e) => {
    const pos = point(e)
    if (drag) {
      const dx = pos.x - drag.last.x, dy = pos.y - drag.last.y
      drag.moved ||= Math.hypot(pos.x - drag.start.x, pos.y - drag.start.y) > 5
      if (drag.moved && !drag.box) {
        camera.center = { X: camera.center.X - dx / camera.scale, Y: camera.center.Y + dy / camera.scale }
        useWorld.setState({ follow: false })
        publishViewport()
      }
      drag.last = pos
      invalidate()
    }
    useWorld.setState({ cursor: world(pos) })
  }, opts)
  app.canvas.addEventListener('pointerup', (e) => {
    const p = point(e)
    if (!drag) return
    const state = useWorld.getState()
    if (!state.playerOnly && state.layers.entities) {
      if (drag.moved && drag.box) {
        const { start } = drag
        const selected = painted.filter((marker) => {
          const { x, y } = screen(marker.position)
          return x >= Math.min(p.x, start.x) && x <= Math.max(p.x, start.x) &&
            y >= Math.min(p.y, start.y) && y <= Math.max(p.y, start.y)
        }).map((marker) => marker.id)
        selectEntity(selected[0] ?? null, selected)
      } else if (!drag.moved) {
        let distance = 14
        let selected: string | null = null
        for (const marker of rendered) {
          const q = screen(marker.position)
          const next = Math.hypot(p.x - q.x, p.y - q.y)
          if (next < distance) { distance = next; selected = marker.id }
        }
        if (overview && selected === null) zoomAt(p, fitScale)
        else selectEntity(selected)
      }
    }
    drag = null
    invalidate()
  }, opts)
  app.canvas.addEventListener('pointercancel', () => { drag = null; invalidate() }, opts)
  app.canvas.addEventListener('wheel', (e) => {
    e.preventDefault()
    zoomAt(point(e), camera.scale * Math.exp(-e.deltaY * .0013))
  }, { ...opts, passive: false })
  app.canvas.addEventListener('keydown', (e) => {
    if (e.key.toLowerCase() === 'f') fit()
    if (e.key === 'Escape') selectEntity(null)
    if (e.key.toLowerCase() === 'v') useWorld.setState({ tool: 'select' })
    if (e.key.toLowerCase() === 'h') useWorld.setState({ tool: 'pan' })
  }, opts)

  const unsubscribe = useWorld.subscribe((state, previous) => {
    const follow = state.follow && state.selected && (state.entities.get(state.selected) ?? state.detail)?.position
    const point = state.locate !== previous.locate && state.locate ? state.locate : follow
    if (point && (camera.center.X !== point.X || camera.center.Y !== point.Y)) {
      camera.center = point
      const current = state.viewport
      const threshold = app.screen.width / camera.scale * .12
      if (!follow || !current || Math.abs((current.Min.X + current.Max.X) / 2 - point.X) > threshold ||
        Math.abs((current.Min.Y + current.Max.Y) / 2 - point.Y) > threshold) {
        publishViewport()
      } else {
        invalidate()
      }
    } else if (state.entities !== previous.entities || state.layers !== previous.layers || state.selection !== previous.selection ||
      state.detail !== previous.detail || state.playerView !== previous.playerView || state.troop !== previous.troop ||
      state.playerOnly !== previous.playerOnly) {
      invalidate()
    }
  })
  const fitHandler = () => fit()
  host.addEventListener('fit-world', fitHandler)
  const resize = new ResizeObserver(() => {
    app.renderer.resize(Math.max(1, host.clientWidth), Math.max(1, host.clientHeight))
    publishViewport()
  })
  resize.observe(host)
  fit()
  return () => {
    disposed = true
    input.abort()
    unsubscribe()
    resize.disconnect()
    host.removeEventListener('fit-world', fitHandler)
    clearTimeout(viewportTimer)
    cancelAnimationFrame(frame)
    authorityRings.destroy({ children: true })
    ringTexture.destroy(true)
    app.destroy({ removeView: true }, { children: true })
  }
}
