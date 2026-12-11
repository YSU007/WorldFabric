import { getLocale, translate } from './i18n'
import { Application, Container, Graphics, Sprite, Text, TextStyle, Texture } from 'pixi.js'
import type { Bounds, DebugObserver, DebugObserverConfiguration, Entity, PlayerObservationGeometry, PlayerView, Space, Vec } from './protocol'
import { playerAOIBoundary, selectEntity, useWorld, type PlayerAOIDraft } from './store'
import { frameObserver, mapGPUSubmission, operationObserver, registerMapGPUContext, reducedTileWindowBudget, TileRenderPressure, type BrowserOperation } from './renderMetrics'
import { cellColor, spatialPalette } from './spatialColor'
import { tilePageBounds } from './spatialTileStream'
import { getNavigationPreferences, wheelMotion } from './navigationPreferences'
import { observerComparisonColors, observerComparisonLabel } from './observerComparison'
import { attachMapPointers, invokeAction, registerWorldActions, type WorldAction } from './interaction'
import {
  CameraHistory, cameraScaleLimits, fitCamera, insideBounds, intersectBounds, screenToWorld, worldToScreen, zoomCamera,
  type Camera, type CameraView, type Point,
} from './camera'

const minOverviewEntities = 2048
const overviewTilePixels = 12
const playerChangeLifetimeMs = 2200
const maxPlayerChanges = 256
const maxPlayerTrailSamples = 64
const maxEntityLabels = 32

// Pixi keys text measurements by style identity. Reuse the palette across map lifecycles.
const cellLabelStyles = new Map(spatialPalette.map((color) => [color, new TextStyle({
  fontFamily: 'monospace', fontSize: 10, letterSpacing: 2, fill: color,
})]))
const entityLabelStyle = new TextStyle({
  fontFamily: 'monospace', fontSize: 11, fill: 0xe3f6fa, stroke: { color: 0x101b24, width: 3 },
})
const observerLabelStyles = observerComparisonColors.map((color) => new TextStyle({
  fontFamily: 'monospace', fontSize: 12, fontWeight: 'bold', fill: color, stroke: { color: 0x101b24, width: 3 },
}))

type Marker = Pick<Entity, 'id' | 'position' | 'kind'> & Partial<Pick<Entity, 'authorityCell' | 'authorityWorker'>>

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

export type MapCamera = {
  capture: () => CameraView
  targetAt: (event: Pick<MouseEvent, 'clientX' | 'clientY'>) => { coordinate: Vec; entity: string | null }
  center: (coordinate: Vec) => boolean
  fit: (region: Bounds) => boolean
  restore: (view: CameraView) => boolean
  updateAccessibleLabel: () => void
  redraw: () => void
  dispose: () => void
}

type CameraReadout = (view: CameraView, cursor?: Vec) => void

export async function startRenderer(host: HTMLDivElement, space: Space, actor: string | undefined,
  signal: AbortSignal, onReadout: CameraReadout, onDraw: () => void, liveWorld = false): Promise<MapCamera | undefined> {
  const app = new Application()
  await app.init({
    background: '#101b24', antialias: true, preference: 'webgl', autoStart: false,
    width: Math.max(1, host.clientWidth), height: Math.max(1, host.clientHeight),
    resolution: Math.min(devicePixelRatio, 2), autoDensity: true,
  })
  if (signal.aborted) {
    app.destroy({ removeView: true }, { children: true })
    return
  }

  host.append(app.canvas)
  function updateAccessibleLabel() {
    const locale = getLocale()
    const mode = app.canvas.dataset.renderMode
    app.canvas.setAttribute('aria-label', translate(locale, 'map.accessibleName'))
    if (mode === 'mixed') app.canvas.setAttribute('aria-description', translate(locale, 'map.canvasMixed'))
    else if (mode === 'aggregate') app.canvas.setAttribute('aria-description', translate(locale, 'map.canvasAggregate'))
    else if (mode === 'overview') app.canvas.setAttribute('aria-description', translate(locale, 'map.canvasOverview'))
    else app.canvas.removeAttribute('aria-description')
  }
  updateAccessibleLabel()
  app.canvas.tabIndex = 0
  const geometry = new Graphics()
  const annotations = new Graphics()
  const dots = new Container()
  const authorityRings = new Container()
  const entityLabels = new Container()
  const entityLabelPool: Text[] = []
  const ringArtwork = new Graphics().circle(8, 8, 7).stroke({ color: 0xffffff, width: 1.5 })
  const ringTexture = app.renderer.generateTexture({ target: ringArtwork, resolution: 2, antialias: true })
  ringArtwork.destroy({ context: true })
  const activeRenderer = app.renderer
  const gpuContext = 'gl' in activeRenderer && activeRenderer.context.webGLVersion === 2
    ? activeRenderer.gl : null
  const unregisterGPUContext = registerMapGPUContext(gpuContext)
  const chrome = new Graphics()
  const cellLabels = space.cells.map((cell) => new Text({
    text: '', style: cellLabelStyles.get(cellColor(cell.worker || cell.id)),
  }))
  const observerLabels = observerLabelStyles.map((style, index) => new Text({
    text: observerComparisonLabel(index), style,
  }))
  app.stage.addChild(geometry, annotations, dots, ...cellLabels, authorityRings, chrome, entityLabels, ...observerLabels)
  const pool: Sprite[] = []
  const ringPool: Sprite[] = []
  const labels = new Map(space.cells.map((cell, i) => [cell.id, cellLabels[i]]))
  const bounds = space.bounds
  let camera: Camera = fitCamera(bounds, app.screen)
  let fitScale = camera.scale
  let zoomLimits = cameraScaleLimits(bounds, fitScale)
  const storedView = useWorld.getState().viewCamera
  if (storedView?.spaceId === space.id && storedView.topologyVersion === space.topologyVersion) {
    const { Min, Max } = storedView.bounds
    const scale = Math.min(app.screen.width / (Max.X - Min.X), app.screen.height / (Max.Y - Min.Y))
    camera = {
      center: { X: Min.X + (Max.X - Min.X) / 2, Y: Min.Y + (Max.Y - Min.Y) / 2 },
      scale: Math.max(zoomLimits[0], Math.min(zoomLimits[1], scale)),
    }
  }
  const capture = (): CameraView => ({ center: { ...camera.center }, zoom: camera.scale / fitScale })
  const history = new CameraHistory(capture())
  let pendingHistory: ReturnType<typeof setTimeout> | undefined
  let lastMotion = 0
  let frame = 0
  let readoutFrame = 0
  let cursorPoint: Point | undefined
  const reduceMotion = app.canvas.ownerDocument.defaultView?.matchMedia('(prefers-reduced-motion: reduce)')
  let animatedZoom: { point: Point; start: number; from: number; target: number } | undefined
  let viewportTimer: ReturnType<typeof setTimeout> | undefined
  let panHeld = false
  let drag: { pointer: number; start: Point; last: Point; moved: boolean; box: boolean;
    temporaryPan: boolean; extend: boolean; toggle: boolean } | null = null
  let gizmo: { pointer: number; handle: 'offset' | 'radius' | 'width' | 'height'; start: Point; scale: number; config: DebugObserverConfiguration } | null = null
  let playerGizmo: { pointer: number; draft: PlayerAOIDraft; startX: number; scale: number; radius: number } | null = null
  let painted: Marker[] = []
  let rendered: Marker[] = []
  let tilePressure: TileRenderPressure | undefined
  let overview = false
  let disposed = false
  let interactionSamples: Map<BrowserOperation, number> | undefined
  let measureInteractions: ReturnType<typeof operationObserver>
  const playerChanges = new Map<string, { position: Vec; entered: boolean; until: number }>()
  let playerChangeTimer: ReturnType<typeof setTimeout> | undefined
  const playerTrail: { position: Vec; worker?: string; epoch: string; disconnected: boolean }[] = []
  let playerTrailGap = false

  function trackPlayer(state: ReturnType<typeof useWorld.getState>, previous: ReturnType<typeof useWorld.getState>) {
    if (state.selected !== previous.selected || !state.livePlayerTrail) {
      playerTrail.length = 0
      playerTrailGap = false
    }
    if (!state.livePlayerTrail || state.playerOnly || !state.detailLive) {
      if (playerTrail.length) playerTrailGap = true
      return
    }
    const detail = state.detail
    if (detail?.kind !== 'player' || detail.id !== state.selected ||
        (detail === previous.detail && previous.livePlayerTrail && previous.detailLive)) return
    const last = playerTrail.at(-1)
    if (last && last.position.X === detail.position.X && last.position.Y === detail.position.Y &&
        last.epoch === detail.epoch && last.worker === detail.authorityWorker && !playerTrailGap) return
    playerTrail.push({ position: detail.position, worker: detail.authorityWorker, epoch: detail.epoch, disconnected: playerTrailGap })
    playerTrailGap = false
    if (playerTrail.length > maxPlayerTrailSamples) playerTrail.shift()
  }

  function paintPlayerTrail() {
    let path = false
    for (const sample of playerTrail) {
      const point = screen(sample.position)
      if (!path || sample.disconnected) annotations.moveTo(point.x, point.y)
      else annotations.lineTo(point.x, point.y)
      path = true
    }
    if (path) annotations.stroke({ color: 0x61dfcb, alpha: .7, width: 1.5 })
    for (let i = 1; i < playerTrail.length; i++) {
      const prior = playerTrail[i - 1], sample = playerTrail[i]
      if (sample.worker === prior.worker && sample.epoch === prior.epoch) continue
      const point = screen(sample.position)
      annotations.rect(point.x - 3, point.y - 3, 6, 6).stroke({ color: 0xffcf80, width: 1.5 })
    }
  }


  function screen(v: Vec): Point {
    return worldToScreen(v, camera, app.screen)
  }

  function world(p: Point): Vec {
    return screenToWorld(p, camera, app.screen)
  }

  function viewBounds(): Bounds {
    return { Min: world({ x: 0, y: app.screen.height }), Max: world({ x: app.screen.width, y: 0 }) }
  }

  function publishViewport(debounce = true) {
    invalidate()
    if (viewportTimer !== undefined) {
      if (!debounce) return
      clearTimeout(viewportTimer)
    }
    viewportTimer = setTimeout(() => {
      viewportTimer = undefined
      const view = viewBounds()
      const margin = 4 / camera.scale
      useWorld.setState({
        viewport: {
          Min: { X: view.Min.X - margin, Y: view.Min.Y - margin },
          Max: { X: view.Max.X + margin, Y: view.Max.Y + margin },
        },
        viewportScreen: { width: app.screen.width, height: app.screen.height },
        viewCamera: { spaceId: space.id, topologyVersion: space.topologyVersion, bounds: view },
      })
    }, debounce ? 110 : 330)
  }

  function markInteraction(operation: BrowserOperation, sourceTime: number) {
    const current = operationObserver()
    if (!current) return
    if (current !== measureInteractions) {
      measureInteractions = current
      interactionSamples = new Map()
    }
    if (!interactionSamples?.has(operation)) interactionSamples?.set(operation, sourceTime)
  }

  function scheduleReadout() {
    if (readoutFrame || disposed) return
    readoutFrame = requestAnimationFrame(() => {
      readoutFrame = 0
      const cursor = cursorPoint && world(cursorPoint)
      onReadout(capture(), cursor && insideBounds(cursor, bounds) ? cursor : undefined)
    })
  }

  function clearCursor() {
    if (!cursorPoint) return
    cursorPoint = undefined
    scheduleReadout()
  }

  function invalidate() {
    if (!frame && !disposed && (!liveWorld || !useWorld.getState().mapPaused)) {
      frame = requestAnimationFrame((timestamp) => {
        frame = 0
        if (liveWorld && useWorld.getState().mapPaused) return
        if (animatedZoom) {
          const { point, start, from, target } = animatedZoom
          const progress = reduceMotion?.matches ? 1 : Math.max(0, Math.min(1, (timestamp - start) / 150))
          if (progress === 1) animatedZoom = undefined
          zoomAt(point, progress === 1 ? target : from + (target - from) * (1 - (1 - progress) ** 3))
          if (animatedZoom) invalidate()
        }
        const sample = frameObserver()
        const { spatialStatus, spatialTiles, spatialDetailBounds } = useWorld.getState()
        const measureTiles = spatialStatus === 'live' && !spatialDetailBounds &&
          (tilePressure?.limited || (spatialTiles?.tiles.length ?? 0) > reducedTileWindowBudget)
        if (sample || measureTiles) {
          const started = performance.now()
          const drawnEntities = paint()
          const submittedAt = performance.now()
          const duration = submittedAt - started
          if (measureTiles) {
            tilePressure ??= new TileRenderPressure()
            if (tilePressure.observe(duration, submittedAt)) useWorld.setState({ tileRenderLimited: tilePressure.limited })
          }
          sample?.(duration, drawnEntities)
          if (sample && measureInteractions === operationObserver()) {
            for (const [operation, sourceTime] of interactionSamples ?? []) measureInteractions?.(operation, submittedAt - sourceTime)
          }
        } else {
          paint()
        }
        interactionSamples?.clear()
        scheduleReadout()
      })
    }
  }

  function historyStatus() {
    const previous = history.hasPrevious, next = history.hasNext
    const current = useWorld.getState().cameraNavigation
    if (current?.previous !== previous || current.next !== next) useWorld.setState({ cameraNavigation: { previous, next } })
  }

  function commitMotion() {
    if (pendingHistory === undefined) return
    clearTimeout(pendingHistory)
    pendingHistory = undefined
    history.record(capture())
  }

  function trackMotion() {
    lastMotion = performance.now()
    if (pendingHistory !== undefined) return
    const settle = () => {
      const remaining = 220 - (performance.now() - lastMotion)
      if (remaining > 1) {
        pendingHistory = setTimeout(settle, remaining)
        return
      }
      commitMotion()
      historyStatus()
    }
    pendingHistory = setTimeout(settle, 220)
  }

  function stopFollow() {
    if (useWorld.getState().follow) useWorld.setState({ follow: false })
  }

  function moveTo(restore: CameraView, keepFollow = false) {
    animatedZoom = undefined
    const scale = restore.zoom * fitScale
    camera = { center: { ...restore.center }, scale: Math.max(zoomLimits[0], Math.min(zoomLimits[1], scale)) }
    if (!keepFollow) stopFollow()
    publishViewport()
  }

  function navigate(view: CameraView, keepFollow = false) {
    commitMotion()
    moveTo(view, keepFollow)
    history.record(capture())
    historyStatus()
  }

  function fitRegion(region: Bounds, keepFollow = false) {
    const clipped = intersectBounds(region, bounds)
    if (!clipped) return false
    const fitted = fitCamera(clipped, app.screen)
    navigate({ center: fitted.center, zoom: fitted.scale / fitScale }, keepFollow)
    return true
  }

  function panPointer(dx: number, dy: number) {
    animatedZoom = undefined
    const settings = getNavigationPreferences()
    const movement = settings.panSensitivity * (settings.invertPan ? -1 : 1) / camera.scale
    camera.center = { X: camera.center.X - dx * movement, Y: camera.center.Y + dy * movement }
    stopFollow()
    trackMotion()
    publishViewport()
  }

  function zoomAt(point: Point, scale: number) {
    const next = zoomCamera(camera, point, app.screen, scale, zoomLimits)
    if (next.scale === camera.scale) return
    const following = liveWorld && useWorld.getState().follow
    const center = following ? selectedPosition() : undefined
    camera = center ? { ...next, center } : next
    if (!following) stopFollow()
    trackMotion()
    publishViewport()
  }

  function scaleFromInput(point: Point, factor: number, sourceTime?: number) {
    const target = Math.max(zoomLimits[0], Math.min(zoomLimits[1], (animatedZoom?.target ?? camera.scale) * factor))
    if (target !== camera.scale && sourceTime !== undefined) markInteraction('pointerSubmission', sourceTime)
    if (getNavigationPreferences().smoothZoom && !reduceMotion?.matches && target !== camera.scale) {
      animatedZoom = { point, start: performance.now(), from: camera.scale, target }
      invalidate()
    } else {
      animatedZoom = undefined
      zoomAt(point, target)
    }
  }

  function rectangle(g: Graphics, rect: Bounds) {
    const p = screen({ X: rect.Min.X, Y: rect.Max.Y })
    const end = screen({ X: rect.Max.X, Y: rect.Min.Y })
    return g.rect(p.x, p.y, end.x - p.x, end.y - p.y)
  }

  function paintCoverage(region: Bounds, missing: boolean) {
    const a = screen({ X: region.Min.X, Y: region.Max.Y })
    const b = screen({ X: region.Max.X, Y: region.Min.Y })
    const color = missing ? 0xe1a25c : 0x8fb1c1
    geometry.rect(a.x, a.y, b.x - a.x, b.y - a.y)
      .fill({ color, alpha: missing ? .15 : .06 }).stroke({ color, alpha: .75, width: 1 })
    if (b.x - a.x < 6 || b.y - a.y < 6) return
    geometry.moveTo(a.x, b.y).lineTo(b.x, a.y)
    if (missing) geometry.moveTo(a.x, a.y).lineTo(b.x, b.y)
    geometry.stroke({ color, alpha: .58, width: 1 })
  }

  function debugCenter(observer: DebugObserver, config: DebugObserverConfiguration): Vec {
    return {
      X: observer.center.X + (config.offset.X - observer.effective.offset.X),
      Y: observer.center.Y + (config.offset.Y - observer.effective.offset.Y),
    }
  }

  function debugHandles(observer: DebugObserver, config: DebugObserverConfiguration) {
    const center = debugCenter(observer, config)
    const handle = (id: 'offset' | 'radius' | 'width' | 'height', X: number, Y: number) => ({
      id, point: screen({ X: center.X + X, Y: center.Y + Y }),
    })
    return config.shape === 'circle'
      ? [handle('offset', 0, 0), handle('radius', config.radius, 0)]
      : [handle('offset', 0, 0), handle('width', config.width / 2, 0), handle('height', 0, config.height / 2)]
  }

  function paintDebugShape(observer: DebugObserver, config: DebugObserverConfiguration, preview: boolean,
    color = preview ? 0xe6b760 : 0x72d7fa) {
    if (!config.enabled) return
    const center = debugCenter(observer, config)
    if (![center.X, center.Y, config.radius, config.width, config.height, config.hysteresis].every(Number.isFinite)) return
    const boundary = (margin: number) => {
      if (config.shape === 'circle') {
        const p = screen(center)
        return annotations.circle(p.x, p.y, (config.radius + margin) * camera.scale)
      }
      const halfWidth = config.width / 2 + margin, halfHeight = config.height / 2 + margin
      return rectangle(annotations, { Min: { X: center.X - halfWidth, Y: center.Y - halfHeight },
        Max: { X: center.X + halfWidth, Y: center.Y + halfHeight } })
    }
    boundary(0).fill({ color, alpha: .04 }).stroke({ color, width: preview ? 2 : 1 })
    if (config.hysteresis) boundary(config.hysteresis).stroke({ color, alpha: .5, width: 1 })
    const p = screen(center)
    annotations.circle(p.x, p.y, 3).fill(color)
    if (preview) {
      const handles = debugHandles(observer, config)
      for (const { point } of handles) {
        chrome.rect(point.x - 4, point.y - 4, 8, 8).fill(color).stroke({ color: 0x15242d, width: 1 })
      }
      app.canvas.dataset.debugAoiHandles = JSON.stringify(handles)
    }
  }

  function paintPlayerBoundary(sample: PlayerObservationGeometry, color = 0x68d6c5) {
    const p = screen(sample.center)
    const inner = sample.radius * camera.scale
    const outer = sample.exitRadius * camera.scale
    if (![p.x, p.y, inner, outer].every(Number.isFinite)) return
    annotations.circle(p.x, p.y, inner).fill({ color, alpha: .04 }).stroke({ color, width: 1.5 })
    if (outer > inner) {
      for (let segment = 0; segment < 32; segment++) {
        const start = segment * Math.PI / 16
        annotations.moveTo(p.x + outer * Math.cos(start), p.y + outer * Math.sin(start))
          .arc(p.x, p.y, outer, start, start + Math.PI / 28)
      }
      annotations.stroke({ color, alpha: .8, width: 1 })
    }
    chrome.moveTo(p.x, p.y - 4).lineTo(p.x + 4, p.y).lineTo(p.x, p.y + 4).lineTo(p.x - 4, p.y)
      .closePath().fill(color)
  }

  function playerPreview(state: ReturnType<typeof useWorld.getState>) {
    const draft = state.playerAOIDraft
    if (!draft || state.playerControl) return
    const boundary = playerAOIBoundary(draft)
    if (!boundary.valid) return
    const anchor = state.playerOnly
      ? state.playerView?.visible.find((entity) => entity.id === draft.entity)?.position
      : (state.entities.get(draft.entity) ?? (state.detail?.id === draft.entity ? state.detail : undefined))?.position
    if (!anchor) return
    const center = screen(anchor)
    const radius = boundary.radius * camera.scale
    if (![center.x, center.y, radius].every(Number.isFinite)) return
    return { draft, boundary, center, handle: { x: center.x + radius, y: center.y } }
  }

  function expirePlayerChanges() {
    const now = performance.now()
    let next = Infinity
    for (const [id, change] of playerChanges) {
      if (change.until <= now) playerChanges.delete(id)
      else next = Math.min(next, change.until)
    }
    clearTimeout(playerChangeTimer)
    playerChangeTimer = Number.isFinite(next) ? setTimeout(expirePlayerChanges, Math.max(1, next - now)) : undefined
    invalidate()
  }

  function observePlayerChanges(current: PlayerView | null, previous: PlayerView | null) {
    if (!current?.aoi || !previous?.aoi || current.resync || previous.actor !== current.actor ||
        BigInt(current.sequence) !== BigInt(previous.sequence) + 1n) {
      playerChanges.clear()
      expirePlayerChanges()
      return
    }
    if (!current.entered.length && !current.left.length) return
    const until = performance.now() + playerChangeLifetimeMs
    function add(samples: PlayerView['visible'], ids: string[], entered: boolean) {
      const byID = new Map(samples.map((member) => [member.id, member.position]))
      for (const id of ids) {
        const position = byID.get(id)
        if (!position) continue
        playerChanges.delete(id)
        playerChanges.set(id, { position, entered, until })
        if (playerChanges.size > maxPlayerChanges) playerChanges.delete(playerChanges.keys().next().value!)
      }
    }
    add(current.visible, current.entered, true)
    add(previous.visible, current.left, false)
    expirePlayerChanges()
  }

  function paintPlayerChanges(view: Bounds, enabled: boolean) {
    let entered = 0, left = 0
    if (enabled) {
      for (const change of playerChanges.values()) {
        if (!insideBounds(change.position, view)) continue
        const { x, y } = screen(change.position)
        if (change.entered) {
          chrome.circle(x, y, 10).stroke({ color: 0x9ce6bb, width: 2 })
          entered++
        } else {
          chrome.moveTo(x - 5, y - 5).lineTo(x + 5, y + 5)
            .moveTo(x + 5, y - 5).lineTo(x - 5, y + 5).stroke({ color: 0xf3b87a, width: 2 })
          left++
        }
      }
    }
    if (entered || left) app.canvas.dataset.playerAoiChanges = JSON.stringify({ entered, left })
    else delete app.canvas.dataset.playerAoiChanges
  }

  function paint() {
    const state = useWorld.getState()
    const view = viewBounds()
    const layers = state.layers
    const supports = (layer: string) => space.layers.includes(layer)
    const aggregate = state.spatialOverview && !state.playerOnly
    const page = state.spatialStatus === 'live' ? state.spatialTiles : null
    const inspected = state.detailLive && state.detail?.id === state.selected ? state.detail : null
    const marker = aggregate && page && inspected &&
      (!page.entityKind || page.entityKind === inspected.kind) &&
      (!page.authorityNode || page.authorityNode === inspected.authorityWorker) &&
      (page.coverage !== 'worker' || page.sources?.[0]?.workerId === inspected.authorityWorker) ? inspected : null
    const localBounds = aggregate && state.spatialDetailBounds
    const localEntities = localBounds ? Array.from(state.entities.values()).filter((entity) => insideBounds(entity.position, localBounds)) : []
    const localCount = layers.entities ? localEntities.filter((entity) => insideBounds(entity.position, view)).length : 0
    if (marker && !localEntities.some((entity) => entity.id === marker.id)) localEntities.push(marker)
    const current = aggregate ? localEntities : state.playerOnly ? (state.playerView?.visible ?? []) : state.entities.values()
    painted = []
    for (const entity of current) {
      const p = entity.position
      if (p.X >= view.Min.X && p.X <= view.Max.X && p.Y >= view.Min.Y && p.Y <= view.Max.Y) painted.push(entity)
    }
    const densityAvailable = !state.playerOnly && supports('chunks')
    overview = densityAvailable && layers.entities && painted.length >= minOverviewEntities && camera.scale < fitScale * .75
    const mode = aggregate ? localBounds ? 'mixed' : 'aggregate' : overview ? 'overview' : 'detail'
    if (app.canvas.dataset.renderMode !== mode) {
      app.canvas.dataset.renderMode = mode
      updateAccessibleLabel()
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

    delete app.canvas.dataset.tileCoverage
    delete app.canvas.dataset.staleTileCoverage
    delete app.canvas.dataset.missingTileRegions
    delete app.canvas.dataset.tileBoundaries
    delete app.canvas.dataset.runtimeChunkDensity
    if (aggregate && state.spatialTiles) {
      const sample = state.spatialTiles
      const tiles = sample.tiles
      const node = sample.authorityNode
      const tileColor = node ? cellColor(node) : 0x68d7bb
      const maxCount = Math.max(1, ...tiles.map((tile) => Number(tile.projectedCount ?? tile.logicalCount)))
      const paintTile = (minX: number, minY: number, maxX: number, maxY: number, alpha: number) => {
        if (minX < maxX && minY < maxY) {
          rectangle(geometry, { Min: { X: minX, Y: minY }, Max: { X: maxX, Y: maxY } }).fill({ color: tileColor, alpha })
        }
      }
      for (const tile of tiles) {
        const count = Number(tile.projectedCount ?? tile.logicalCount)
        if (!overlaps(tile.bounds, view) || count === 0) continue
        const alpha = .15 + .49 * Math.log2(1 + count) / Math.log2(1 + maxCount)
        const { Min, Max } = tile.bounds
        if (localBounds && overlaps(tile.bounds, localBounds)) {
          const left = Math.max(Min.X, localBounds.Min.X), right = Math.min(Max.X, localBounds.Max.X)
          paintTile(Min.X, Min.Y, left, Max.Y, alpha)
          paintTile(right, Min.Y, Max.X, Max.Y, alpha)
          paintTile(left, Min.Y, right, Math.max(Min.Y, localBounds.Min.Y), alpha)
          paintTile(left, Math.min(Max.Y, localBounds.Max.Y), right, Max.Y, alpha)
        } else paintTile(Min.X, Min.Y, Max.X, Max.Y, alpha)
      }
      if (layers.tileBoundaries) {
        let outlines = 0
        for (const tile of tiles) {
          if (!overlaps(tile.bounds, view)) continue
          rectangle(geometry, tile.bounds).stroke({ color: 0x9cc3cf, width: 1, alpha: .48 })
          outlines++
        }
        app.canvas.dataset.tileBoundaries = String(outlines)
      }
      if (localBounds) rectangle(annotations, localBounds).stroke({ color: 0xe2f3fa, width: 1.5, alpha: .8 })
      const sampled = tilePageBounds(sample)
      const visibleSample = sampled && intersectBounds(sampled, view)
      if (visibleSample) {
        app.canvas.dataset.tileCoverage = sample.coverage
        if (state.spatialStatus === 'stale') {
          paintCoverage(visibleSample, false)
          app.canvas.dataset.staleTileCoverage = 'true'
        } else if (sample.coverage !== 'partial') {
          rectangle(geometry, sampled).stroke({ color: 0x789baa, alpha: .67, width: 1 })
        }
        if (sample.coverage === 'partial') {
          const missing = new Set(sample.missingWorkers)
          const missingRegions: string[] = []
          for (const cell of space.cells) {
            if (!cell.worker || !missing.has(cell.worker)) continue
            const missingRegion = intersectBounds(cell.bounds, visibleSample)
            if (!missingRegion) continue
            paintCoverage(missingRegion, true)
            missingRegions.push(cell.id)
          }
          if (missingRegions.length) app.canvas.dataset.missingTileRegions = missingRegions.join(',')
        }
      }
    } else if (layers.density && densityAvailable && !aggregate && state.chunkDensity?.spaceId === space.id &&
        state.chunkDensity.instanceId === state.instanceId && state.chunkDensity.topologyVersion === space.topologyVersion) {
      const chunks = state.chunkDensity.chunks
      const peak = Math.max(1, ...chunks.map(({ logicalCount }) => Number(logicalCount)))
      for (const chunk of chunks) {
        if (chunk.logicalCount === '0' || !overlaps(chunk.bounds, view)) continue
        const alpha = .15 + .49 * Math.log2(1 + Number(chunk.logicalCount)) / Math.log2(1 + peak)
        rectangle(geometry, chunk.bounds).fill({ color: 0x68d7bb, alpha })
      }
      app.canvas.dataset.runtimeChunkDensity = String(chunks.length)
    } else if (overview || layers.density && densityAvailable) {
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

    if (liveWorld && state.livePlayerTrail && !state.playerOnly) {
      paintPlayerTrail()
      app.canvas.dataset.livePlayerTrailSamples = String(playerTrail.length)
    } else {
      delete app.canvas.dataset.livePlayerTrailSamples
    }

    const comparison = !state.playerOnly && layers.aoi && !state.observerDraft && !state.playerAOIDraft ? state.observerComparison : null
    const selectedSample = !state.playerOnly && state.selectedPlayerObservation?.entity === state.selected
      ? state.selectedPlayerObservation : undefined
    const actorSample = state.playerView?.geometry
    const effectiveSample = selectedSample?.sample.geometry ?? actorSample
    const effectiveEntity = selectedSample?.entity ?? state.playerView?.actor
    const fog = state.playerOnly ? state.playerView : null
    if (fog?.bounds) {
      geometry.rect(0, 0, app.screen.width, app.screen.height).fill(0x0b141c)
      const visibleRegion = intersectBounds(fog.bounds, view)
      if (visibleRegion) {
        rectangle(geometry, visibleRegion).fill({ color: 0x18302e })
          .stroke({ color: 0x68d6c5, width: 1 })
      }
      app.canvas.dataset.playerFogCoverage = JSON.stringify({ sequence: fog.sequence, bounds: fog.bounds })
    } else {
      delete app.canvas.dataset.playerFogCoverage
    }
    if (layers.aoi && effectiveSample && !comparison?.rows.some(({ observer }) => observer.type === 'player' &&
        observer.sample.configuration.entityId === effectiveEntity && observer.sample.membership.geometry)) {
      paintPlayerBoundary(effectiveSample)
      app.canvas.dataset.playerObservationGeometry = JSON.stringify(effectiveSample)
    } else {
      delete app.canvas.dataset.playerObservationGeometry
    }

    const preview = playerPreview(state)
    if (preview) {
      const { center, boundary, handle } = preview
      const radius = boundary.radius * camera.scale
      const width = boundary.hysteresis > 0 ? 1.5 : 2
      const color = 0xe6b760
      for (let segment = 0; segment < 24; segment++) {
        const start = segment * Math.PI / 12
        const finish = start + Math.PI / 16
        annotations.moveTo(center.x + radius * Math.cos(start), center.y + radius * Math.sin(start))
          .arc(center.x, center.y, radius, start, finish)
      }
      annotations.stroke({ color, width })
      if (boundary.hysteresis > 0) {
        annotations.circle(center.x, center.y, (boundary.radius + boundary.hysteresis) * camera.scale)
          .stroke({ color, alpha: .55, width: 1 })
      }
      annotations.circle(center.x, center.y, 3).fill(color)
      chrome.rect(handle.x - 5, handle.y - 5, 10, 10).fill(color).stroke({ color: 0x101b24, width: 1 })
      app.canvas.dataset.playerAoiHandle = JSON.stringify({ ...handle, radius: boundary.radius })
    } else {
      delete app.canvas.dataset.playerAoiHandle
    }

    const debugObserver = state.playerOnly ? null : state.debugObserver
    for (const label of observerLabels) label.visible = false
    let drawnObservers = 0
    comparison?.rows.forEach(({ observer }, index) => {
      let center: Vec
      if (observer.type === 'debug') {
        const config = observer.sample.effective
        if (!config.enabled) return
        center = observer.sample.center
        paintDebugShape(observer.sample, config, false, observerComparisonColors[index])
      } else {
        const sample = observer.sample.membership.geometry
        if (!sample) return
        center = sample.center
        paintPlayerBoundary(sample, observerComparisonColors[index])
      }
      const labelPosition = screen(center)
      if (!Number.isFinite(labelPosition.x) || !Number.isFinite(labelPosition.y)) return
      const label = observerLabels[index]
      label.position.set(labelPosition.x + 6, labelPosition.y + 13 * index - 5)
      label.visible = true
      drawnObservers++
    })
    if (drawnObservers > 0) app.canvas.dataset.comparedObservers = String(drawnObservers)
    else delete app.canvas.dataset.comparedObservers
    delete app.canvas.dataset.debugAoiHandles
    if (debugObserver) {
      if ((layers.aoi || state.observerDraft) && !comparison?.rows.some(({ observer }) => observer.type === 'debug' && observer.sample.id === debugObserver.id)) {
        paintDebugShape(debugObserver, debugObserver.effective, false)
      }
      if (state.observerDraft) paintDebugShape(debugObserver, state.observerDraft, true)
    }
    const ghostRegions = state.playerOnly || !state.ghostRegions ||
      state.ghostRegions.instanceId !== state.instanceId || state.ghostRegions.spaceId !== space.id
      ? undefined : state.ghostRegions.regions
    if (ghostRegions?.length) {
      const density = (region: (typeof ghostRegions)[number]) => {
        const { Min, Max } = region.bounds
        const value = Number(region.replicaCount ?? '0') / (Max.X - Min.X) / (Max.Y - Min.Y)
        return Number.isFinite(value) ? value : 0
      }
      const peak = Math.max(...ghostRegions.map(density))
      let painted = 0
      for (const region of ghostRegions) {
        const visible = intersectBounds(region.bounds, view)
        if (!visible) continue
        if (region.replicaCount === undefined) paintCoverage(visible, true)
        else {
          const alpha = peak > 0 ? .4 * Math.sqrt(density(region) / peak) : 0
          rectangle(annotations, visible).fill({ color: 0xe6b760, alpha })
            .stroke({ color: 0xe6b760, width: 1.25, alpha: .85 })
        }
        painted++
      }
      app.canvas.dataset.ghostDensityRegions = String(painted)
    } else delete app.canvas.dataset.ghostDensityRegions

    function paintObserverDensity(viewInstanceId: string, spaceId: string, density: { topologyVersion: string; region?: { bounds: Bounds }; cells: { cellId: string; count: string }[] },
        color: number, attribute: 'debugObserverDensityCells' | 'playerObserverDensityCells') {
      if (state.playerOnly || viewInstanceId !== state.instanceId || spaceId !== space.id ||
          density.topologyVersion !== space.topologyVersion) return
      const area = density.region ? intersectBounds(density.region.bounds, view) : view
      if (!area) return
      const painted: string[] = []
      for (const region of density.cells) {
        if (region.count === '0') continue
        const cell = space.cells.find((cell) => cell.id === region.cellId)
        const visible = cell && intersectBounds(cell.bounds, area)
        if (!visible) continue
        const alpha = Math.min(.48, .14 + .05 * Number(region.count))
        rectangle(annotations, visible).fill({ color, alpha }).stroke({ color, width: 1.25, alpha: .85 })
        painted.push(region.cellId)
      }
      if (painted.length) app.canvas.dataset[attribute] = painted.join(',')
    }
    delete app.canvas.dataset.debugObserverDensityCells
    delete app.canvas.dataset.playerObserverDensityCells
    if (state.debugObserverDensity) {
      const { viewInstanceId, report } = state.debugObserverDensity
      paintObserverDensity(viewInstanceId, report.spaceId, report.density, 0x68d6a3, 'debugObserverDensityCells')
    }
    if (state.playerObserverDensity) {
      const { viewInstanceId, report } = state.playerObserverDensity
      paintObserverDensity(viewInstanceId, report.spaceId, report.centers, 0x6eafe9, 'playerObserverDensityCells')
    }

    const timerHotspots = state.timerHotspots
    if (timerHotspots && !state.playerOnly && timerHotspots.instanceId === state.instanceId &&
        timerHotspots.spaceId === space.id && timerHotspots.topologyVersion === space.topologyVersion) {
      const peak = Math.max(1, ...timerHotspots.cells.map((cell) => Number(cell.count)))
      const painted: string[] = []
      for (const hotspot of timerHotspots.cells) {
        const cell = space.cells.find((cell) => cell.id === hotspot.id)
        const visible = cell && intersectBounds(cell.bounds, view)
        if (!visible) continue
        const alpha = .35 * Math.sqrt(Number(hotspot.count) / peak)
        rectangle(annotations, visible).fill({ color: 0xc291fa, alpha })
          .stroke({ color: 0xc291fa, width: 1.25, alpha: .85 })
        painted.push(hotspot.id)
      }
      if (painted.length) app.canvas.dataset.timerHotspotCells = painted.join(',')
      else delete app.canvas.dataset.timerHotspotCells
    } else delete app.canvas.dataset.timerHotspotCells

    const workerLag = state.workerTickLag
    delete app.canvas.dataset.workerTickLagCells
    delete app.canvas.dataset.missingWorkerLagCells
    if (workerLag && !state.playerOnly && workerLag.instanceId === state.instanceId && workerLag.spaceId === space.id &&
        workerLag.topologyVersion === space.topologyVersion) {
      const byWorker = new Map(workerLag.workers.map(({ id, sample }) => [id, sample]))
      const maxLag = Math.max(0, ...workerLag.workers.map(({ sample }) => sample?.seconds ?? 0))
      const available: string[] = [], unavailable: string[] = []
      for (const cell of space.cells) {
        if (!cell.worker || !byWorker.has(cell.worker)) continue
        const region = intersectBounds(view, cell.bounds)
        if (!region) continue
        const sample = byWorker.get(cell.worker)
        if (!sample) {
          paintCoverage(region, true)
          unavailable.push(cell.id)
          continue
        }
        const intensity = maxLag > 0 ? Math.sqrt(sample.seconds / maxLag) : 0
        rectangle(annotations, region).fill({ color: 0xf29779, alpha: .08 + .31 * intensity })
          .stroke({ color: 0xf29779, width: 1.25, alpha: .82 })
        available.push(cell.id)
      }
      if (available.length) app.canvas.dataset.workerTickLagCells = available.join(',')
      if (unavailable.length) app.canvas.dataset.missingWorkerLagCells = unavailable.join(',')
    }

    const debugMembers = debugObserver && layers.aoi ? new Set(debugObserver.membership) : null
    let selectedGhosts: Set<string> | undefined
    if (!state.playerOnly && layers.ghosts) {
      const members = selectedSample?.sample.workerRead?.boundaryMembers
      if (members?.length) selectedGhosts = new Set(members)
      for (const { observer } of comparison?.rows ?? []) {
        if (observer.type !== 'player') continue
        const compared = observer.sample.membership.workerRead?.boundaryMembers
        if (!compared?.length) continue
        selectedGhosts ??= new Set()
        for (const id of compared) selectedGhosts.add(id)
      }
    }
    let shownGhosts = 0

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
    if (localBounds) app.canvas.dataset.localDetailEntities = String(localCount)
    else delete app.canvas.dataset.localDetailEntities
    if (marker && count) app.canvas.dataset.inspectedEntity = marker.id
    else delete app.canvas.dataset.inspectedEntity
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
      if (debugMembers?.has(e.id)) chrome.circle(p.x, p.y, 9).stroke({ color: 0x72d7fa, width: 1 })
      if (selectedGhosts?.has(e.id)) {
        chrome.rect(p.x - 7, p.y - 7, 14, 14).stroke({ color: 0xe6b760, width: 1.5 })
        shownGhosts++
      }
      if (isSelected) chrome.circle(p.x, p.y, 12).stroke({ color: 0xe3f6fa, width: 1.5 })
    }
    for (let i = count; i < pool.length; i++) pool[i].visible = false
    for (let i = count; i < ringPool.length; i++) {
      if (ringPool[i]) ringPool[i].visible = false
    }

    paintEntityLabels(!state.playerOnly && layers.labels && count > 0, state.selected)

    if (shownGhosts) app.canvas.dataset.boundaryGhostMembers = String(shownGhosts)
    else delete app.canvas.dataset.boundaryGhostMembers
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
    paintPlayerChanges(view, layers.aoi && state.playerOnly)
    if (drag?.moved && drag.box) {
      const { start, last } = drag
      chrome.rect(Math.min(start.x, last.x), Math.min(start.y, last.y), Math.abs(start.x - last.x), Math.abs(start.y - last.y))
        .fill({ color: 0x60dfcf, alpha: 0.1 }).stroke({ color: 0x60dfcf, width: 1 })
    }
    const gpuTimer = mapGPUSubmission(gpuContext)
    gpuTimer?.begin()
    try {
      app.render()
      onDraw()
    } finally {
      gpuTimer?.end()
    }
    return count
  }

  function paintEntityLabels(enabled: boolean, focused: string | null) {
    let used = 0
    const draw = (entity: Marker) => {
      const i = used++
      let label = entityLabelPool[i]
      if (!label) {
        label = new Text({ text: '', style: entityLabelStyle })
        label.anchor.set(0, .5)
        entityLabels.addChild(label)
        entityLabelPool.push(label)
      }
      const point = screen(entity.position)
      label.text = '#' + entity.id
      label.position.set(point.x + 13, point.y)
      label.visible = true
    }
    if (enabled) {
      const primary = focused && rendered.find((entity) => entity.id === focused)
      if (primary) draw(primary)
      // Large viewport detail stays readable and never creates a label per entity.
      if (rendered.length <= maxEntityLabels) {
        for (const entity of rendered) {
          if (entity.id !== focused) draw(entity)
        }
      }
    }
    for (let i = used; i < entityLabelPool.length; i++) entityLabelPool[i].visible = false
    if (used > 0) app.canvas.dataset.entityLabels = String(used)
    else delete app.canvas.dataset.entityLabels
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

  const point = (e: Pick<MouseEvent, 'clientX' | 'clientY'>) => {
    const rect = app.canvas.getBoundingClientRect()
    return { x: e.clientX - rect.left, y: e.clientY - rect.top }
  }
  function hitEntity(p: Point): string | null {
    if (!useWorld.getState().layers.entities) return null
    let distance = 14
    let selected: string | null = null
    for (const marker of rendered) {
      const at = screen(marker.position)
      const next = Math.hypot(p.x - at.x, p.y - at.y)
      if (next < distance) { distance = next; selected = marker.id }
    }
    return selected
  }
  const input = new AbortController()
  function pointerDown(e: PointerEvent) {
    const state = useWorld.getState()
    if ((e.button !== 0 && e.button !== 1) || drag || gizmo || playerGizmo) return
    if (e.button === 1) e.preventDefault()
    const start = point(e)
    const capturePointer = () => {
      app.canvas.focus({ preventScroll: true })
      app.canvas.setPointerCapture(e.pointerId)
    }
    const preview = playerPreview(state)
    if (e.button === 0 && preview && !preview.draft.pending &&
        Math.hypot(start.x - preview.handle.x, start.y - preview.handle.y) < 10) {
      capturePointer()
      playerGizmo = { pointer: e.pointerId, draft: preview.draft, startX: start.x, scale: camera.scale, radius: preview.boundary.radius }
      return
    }
    if (state.playerAOIDraft) return
    if (e.button === 0 && !state.playerOnly && !state.observerWritePending && state.debugObserver && state.observerDraft?.enabled) {
      const closest = debugHandles(state.debugObserver, state.observerDraft)
        .map((handle) => ({ ...handle, distance: Math.hypot(start.x - handle.point.x, start.y - handle.point.y) }))
        .sort((a, b) => a.distance - b.distance)[0]
      if (closest.distance < 10) {
        capturePointer()
        gizmo = { pointer: e.pointerId, handle: closest.id, start, scale: camera.scale, config: state.observerDraft }
        return
      }
    }
    if (state.observerDraft) return
    capturePointer()
    const temporaryPan = e.button === 1 || panHeld
    drag = { pointer: e.pointerId, start, last: start, moved: false, temporaryPan,
      box: !temporaryPan && (e.shiftKey || state.tool === 'select'), extend: e.shiftKey,
      toggle: e.ctrlKey || e.metaKey }
  }
  function pointerMove(e: PointerEvent) {
    const pos = point(e)
    cursorPoint = pos.x >= 0 && pos.x <= app.screen.width && pos.y >= 0 && pos.y <= app.screen.height ? pos : undefined
    scheduleReadout()
    if (playerGizmo?.pointer === e.pointerId) {
      const draft = useWorld.getState().playerAOIDraft
      if (draft?.key !== playerGizmo.draft.key || draft.pending) {
        playerGizmo = null
        return
      }
      const { limit } = playerAOIBoundary(draft)
      if (limit > 0) {
        const measured = playerGizmo.radius + (pos.x - playerGizmo.startX) / playerGizmo.scale
        const radius = Math.min(limit, Math.max(Number.EPSILON, Number(measured.toPrecision(12))))
        if (e.isTrusted && String(radius) !== draft.values.radius) markInteraction('gizmoSubmission', e.timeStamp)
        useWorld.setState({ playerAOIDraft: { ...draft, values: { ...draft.values, radius: String(radius) } } })
      }
      return
    }
    if (gizmo?.pointer === e.pointerId) {
      const state = useWorld.getState()
      const draft = state.observerDraft
      if (!draft || state.observerWritePending) { gizmo = null; return }
      const { start, scale, config, handle } = gizmo
      const dx = (pos.x - start.x) / scale, dy = (start.y - pos.y) / scale
      if (e.isTrusted && (dx || dy)) markInteraction('gizmoSubmission', e.timeStamp)
      if (handle === 'offset') {
        useWorld.setState({ observerDraft: { ...draft, offset: {
          X: Number((config.offset.X + dx).toFixed(2)), Y: Number((config.offset.Y + dy).toFixed(2)),
        } } })
      } else {
        const size = config[handle] + (handle === 'height' ? dy * 2 : handle === 'width' ? dx * 2 : dx)
        useWorld.setState({ observerDraft: { ...draft, [handle]: Math.max(.01, Number(size.toFixed(2))) } })
      }
      return
    }
    if (drag?.pointer === e.pointerId) {
      const dx = pos.x - drag.last.x, dy = pos.y - drag.last.y
      drag.moved ||= Math.hypot(pos.x - drag.start.x, pos.y - drag.start.y) > 5
      if (drag.moved && (dx || dy)) {
        if (e.isTrusted) markInteraction('pointerSubmission', e.timeStamp)
        if (!drag.box) panPointer(dx, dy)
      }
      drag.last = pos
      invalidate()
    }
  }
  function updateSelection(ids: string[], extend: boolean, toggle: boolean) {
    if (!extend && !toggle) return selectEntity(ids[0] ?? null, ids)
    const { selection, selected } = useWorld.getState()
    const next = new Set(selection)
    for (const id of ids) {
      if (toggle && next.has(id)) next.delete(id)
      else next.add(id)
    }
    const remaining = [...next]
    selectEntity(selected && next.has(selected) ? selected : remaining[0] ?? null, remaining)
  }

  function pointerUp(e: PointerEvent) {
    if (playerGizmo?.pointer === e.pointerId) { playerGizmo = null; return }
    if (gizmo?.pointer === e.pointerId) { gizmo = null; return }
    const p = point(e)
    if (drag?.pointer !== e.pointerId) return
    const state = useWorld.getState()
    if (!drag.temporaryPan && !state.playerOnly && state.layers.entities) {
      const { extend, toggle } = drag
      if (drag.moved && drag.box) {
        const { start } = drag
        const selected = painted.filter((marker) => {
          const { x, y } = screen(marker.position)
          return x >= Math.min(p.x, start.x) && x <= Math.max(p.x, start.x) &&
            y >= Math.min(p.y, start.y) && y <= Math.max(p.y, start.y)
        }).map((marker) => marker.id)
        updateSelection(selected, extend, toggle)
      } else if (!drag.moved) {
        const selected = hitEntity(p)
        if (state.spatialOverview && selected === null) zoomAt(p, camera.scale * 2.5)
        else if (overview && selected === null) zoomAt(p, fitScale)
        else updateSelection(selected ? [selected] : [], extend, toggle)
      }
    }
    drag = null
    invalidate()
  }
  function doubleClick(event: MouseEvent) {
    if (!canNavigate()) return
    const target = hitEntity(point(event))
    if (!target) return
    selectEntity(target)
    invokeAction('camera.focus.selection')
  }
  function cancelPlayerGizmo() {
    if (!playerGizmo) return
    const draft = useWorld.getState().playerAOIDraft
    if (draft?.key === playerGizmo.draft.key && !draft.pending) {
      useWorld.setState({ playerAOIDraft: { ...draft, values: { ...draft.values, radius: playerGizmo.draft.values.radius } } })
    }
    playerGizmo = null
  }
  function cancelPointer(pointer?: number) {
    if (playerGizmo && (pointer === undefined || playerGizmo.pointer === pointer)) cancelPlayerGizmo()
    if (gizmo && (pointer === undefined || gizmo.pointer === pointer)) {
      const { config } = gizmo
      gizmo = null
      const state = useWorld.getState()
      if (state.observerDraft && !state.observerWritePending) useWorld.setState({ observerDraft: config })
    }
    if (drag && (pointer === undefined || drag.pointer === pointer)) {
      drag = null
      invalidate()
    }
  }
  function wheel(e: WheelEvent) {
    e.preventDefault()
    const state = useWorld.getState()
    if (drag || playerGizmo || gizmo || state.playerAOIDraft || state.observerDraft) return
    const settings = getNavigationPreferences()
    const motion = wheelMotion(e, app.screen, settings.wheel)
    if (motion?.kind === 'pan') {
      if (e.isTrusted && (motion.x || motion.y)) markInteraction('pointerSubmission', e.timeStamp)
      panPointer(motion.x, motion.y)
    } else if (motion?.kind === 'zoom') {
      const exponent = Math.max(-50, Math.min(50, -motion.delta * .0013 * settings.zoomSensitivity))
      scaleFromInput(point(e), Math.exp(exponent), e.isTrusted ? e.timeStamp : undefined)
    }
  }
  attachMapPointers(app.canvas, {
    down: pointerDown, move: pointerMove, up: pointerUp, cancel: cancelPointer, leave: clearCursor, doubleClick, wheel,
    deactivate: () => { animatedZoom = undefined; clearCursor(); cancelPointer() },
  }, input.signal)
  const selectedPosition = (state = useWorld.getState()) => {
    if (!state.selected) return
    if (state.playerOnly) {
      return state.playerView?.actor === state.selected ? state.playerView.geometry?.center : undefined
    }
    if (state.detailLive && state.detail?.id === state.selected) return state.detail.position
    return state.entities.get(state.selected)?.position
  }
  const canNavigate = () => {
    const state = useWorld.getState()
    return !state.playerOnly && !state.playerControl && !state.observerDraft && !state.playerAOIDraft
  }
  const selectedArea = () => {
    const state = useWorld.getState()
    let x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity
    for (const id of state.selection) {
      const position = (state.entities.get(id) ?? (state.detail?.id === id ? state.detail : undefined))?.position
      if (!position || !insideBounds(position, bounds)) continue
      x0 = Math.min(x0, position.X)
      y0 = Math.min(y0, position.Y)
      x1 = Math.max(x1, position.X)
      y1 = Math.max(y1, position.Y)
    }
    const pad = space.chunkSize / 8
    return Number.isFinite(x0) ? { Min: { X: x0 - pad, Y: y0 - pad }, Max: { X: x1 + pad, Y: y1 + pad } } : undefined
  }
  function selectableMarkers(state: ReturnType<typeof useWorld.getState>) {
    const detail = state.spatialDetailBounds
    if (!state.layers.entities || state.playerOnly || state.spatialOverview && !detail) return []
    return detail ? painted.filter((marker) => state.entities.has(marker.id) && insideBounds(marker.position, detail)) : painted
  }
  const commands = {
    keysActive: () => !useWorld.getState().observerDraft && !useWorld.getState().playerAOIDraft,
    enabled: (id: WorldAction) => {
      if (id === 'camera.focus.selection' || id === 'camera.follow.entity') return Boolean(selectedPosition())
      if (id === 'camera.pan.temporary') return canNavigate()
      if (id === 'camera.fit.selection') return canNavigate() && Boolean(selectedArea())
      if (id === 'camera.view.previous') return canNavigate() && (history.hasPrevious || pendingHistory !== undefined)
      if (id === 'camera.view.next') return canNavigate() && history.hasNext && pendingHistory === undefined
      if (id === 'selection.select.visible') {
        return selectableMarkers(useWorld.getState()).length > 0
      }
      return true
    },
    invoke: (id: WorldAction) => {
      const state = useWorld.getState()
      switch (id) {
        case 'camera.fit.world':
          fitRegion(bounds)
          break
        case 'camera.fit.selection': {
          const region = selectedArea()
          if (region) fitRegion(region)
          break
        }
        case 'camera.view.previous':
        case 'camera.view.next': {
          commitMotion()
          const next = history.step(id === 'camera.view.previous' ? -1 : 1)
          if (next) moveTo(next)
          historyStatus()
          break
        }
        case 'camera.focus.selection': {
          const position = selectedPosition()
          if (position) navigate({ ...capture(), center: position })
          break
        }
        case 'camera.follow.entity':
          commitMotion()
          historyStatus()
          useWorld.setState({ follow: !state.follow })
          break
        case 'camera.zoom.in':
        case 'camera.zoom.out': {
          const factor = (id === 'camera.zoom.in' ? 1.25 : .8) ** getNavigationPreferences().zoomSensitivity
          scaleFromInput({ x: app.screen.width / 2, y: app.screen.height / 2 }, factor)
          break
        }
        case 'selection.clear':
          if (drag) {
            drag = null
            invalidate()
          } else selectEntity(null)
          break
        case 'selection.select.visible': {
          const ids = selectableMarkers(state).slice(0, 512).map((entry) => entry.id)
          selectEntity(ids[0] ?? null, ids)
          break
        }
        case 'tool.select':
        case 'tool.pan':
          useWorld.setState({ tool: id === 'tool.select' ? 'select' : 'pan' })
          break
      }
    },
    holdPan: (active: boolean) => { panHeld = active },
    pan: (x: number, y: number, sourceTime?: number) => {
      if (sourceTime !== undefined) markInteraction('keyboardPanSubmission', sourceTime)
      animatedZoom = undefined
      const movement = getNavigationPreferences().cameraSpeed / camera.scale
      camera.center = { X: camera.center.X + x * movement, Y: camera.center.Y + y * movement }
      stopFollow()
      trackMotion()
      publishViewport(false)
    },
  }
  registerWorldActions(app.canvas, commands, input.signal)

  let framedActor: string | undefined
  const unsubscribe = useWorld.subscribe((state, previous) => {
    if (liveWorld) trackPlayer(state, previous)
    if (state.playerOnly !== previous.playerOnly || state.instanceId !== previous.instanceId) {
      playerChanges.clear()
      expirePlayerChanges()
    } else if (state.playerOnly && state.playerView !== previous.playerView) {
      observePlayerChanges(state.playerView, previous.playerView)
    }
    if (!state.observerDraft) gizmo = null
    if (!state.playerAOIDraft) playerGizmo = null
    if (state.playerControl || state.observerDraft || state.playerAOIDraft) animatedZoom = undefined
    if (state.locate !== previous.locate && state.locate && insideBounds(state.locate, bounds)) {
      navigate({ ...capture(), center: state.locate })
      return
    }
    if (!state.playerOnly) framedActor = undefined
    const frame = state.playerOnly ? state.playerView : null
    if (liveWorld && frame?.geometry && frame.actor !== framedActor) {
      framedActor = frame.actor
      const { center, exitRadius } = frame.geometry
      if (exitRadius * camera.scale < 65) {
        const margin = exitRadius * 1.4
        if (fitRegion({ Min: { X: center.X - margin, Y: center.Y - margin }, Max: { X: center.X + margin, Y: center.Y + margin } }, true)) return
      }
    }
    const point = state.follow && selectedPosition(state)
    if (point && (camera.center.X !== point.X || camera.center.Y !== point.Y)) {
      camera.center = point
      const current = state.viewport
      const threshold = app.screen.width / camera.scale * .12
      if (!current || Math.abs((current.Min.X + current.Max.X) / 2 - point.X) > threshold ||
        Math.abs((current.Min.Y + current.Max.Y) / 2 - point.Y) > threshold) {
        publishViewport()
      } else {
        invalidate()
      }
    } else if (state.mapPaused !== previous.mapPaused || state.livePlayerTrail !== previous.livePlayerTrail || state.entities !== previous.entities || state.layers !== previous.layers || state.selection !== previous.selection ||
      state.detail !== previous.detail || state.detailLive !== previous.detailLive || state.playerView !== previous.playerView || state.troop !== previous.troop ||
      state.playerOnly !== previous.playerOnly || state.spatialOverview !== previous.spatialOverview ||
      state.spatialTiles !== previous.spatialTiles || state.spatialStatus !== previous.spatialStatus ||
      state.spatialDetailBounds !== previous.spatialDetailBounds || state.ghostRegions !== previous.ghostRegions ||
      state.timerHotspots !== previous.timerHotspots || state.workerTickLag !== previous.workerTickLag || state.debugObserverDensity !== previous.debugObserverDensity || state.playerObserverDensity !== previous.playerObserverDensity ||
      state.debugObserver !== previous.debugObserver || state.observerComparison !== previous.observerComparison || state.observerDraft !== previous.observerDraft ||
      state.playerAOIDraft !== previous.playerAOIDraft || state.selectedPlayerObservation !== previous.selectedPlayerObservation) {
      invalidate()
    }
  })
  const resize = new ResizeObserver(() => {
    const view = capture()
    app.renderer.resize(Math.max(1, host.clientWidth), Math.max(1, host.clientHeight))
    fitScale = fitCamera(bounds, app.screen).scale
    zoomLimits = cameraScaleLimits(bounds, fitScale)
    camera.scale = Math.max(zoomLimits[0], Math.min(zoomLimits[1], view.zoom * fitScale))
    publishViewport()
  })
  resize.observe(host)
  historyStatus()
  publishViewport()
  const dispose = () => {
    disposed = true
    input.abort()
    unsubscribe()
    resize.disconnect()
    clearTimeout(viewportTimer)
    clearTimeout(pendingHistory)
    clearTimeout(playerChangeTimer)
    playerChanges.clear()
    if (tilePressure?.limited) useWorld.setState({ tileRenderLimited: false })
    cancelAnimationFrame(frame)
    cancelAnimationFrame(readoutFrame)
    authorityRings.destroy({ children: true })
    ringTexture.destroy(true)
    unregisterGPUContext()
    app.destroy({ removeView: true }, { children: true })
  }
  return {
    capture,
    targetAt(event) {
      const position = point(event)
      return { coordinate: world(position), entity: hitEntity(position) }
    },
    center(coordinate) {
      if (!canNavigate() || !insideBounds(coordinate, bounds)) return false
      navigate({ ...capture(), center: coordinate })
      return true
    },
    fit(region) {
      return canNavigate() && fitRegion(region)
    },
    restore(view) {
      if (!canNavigate() || !insideBounds(view.center, bounds) || !(view.zoom > 0) || !Number.isFinite(view.zoom)) return false
      navigate(view)
      return true
    },
    updateAccessibleLabel,
    redraw: invalidate,
    dispose,
  }
}
