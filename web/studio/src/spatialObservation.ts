import { useEffect, useLayoutEffect, useMemo, useRef, useState, useSyncExternalStore } from 'react'
import { standardViewportEntities, maxViewportEntities, maxWideViewportEntities,
  type Bounds, type Connected, type Space, type SpatialTileFrame, type SpatialTilePage, type ViewportMode, scope } from './protocol'
import { useWorld, type Status } from './store'
import { recordSpatialTiles } from './recording'
import { reducedTileWindowBudget } from './renderMetrics'
import { aggregateBudgetBytes, subscribeNavigationPreferences } from './navigationPreferences'
import { maxObservationPayloadBytes, observationPayloadBytes } from './observationPayload'

import { sameBounds, tilePageBounds, validAuthorityCounts, watchTiles, readTilePage, type TileWindow } from './spatialTileStream'

const maxTilesPerWindow = 256
const minTileEdgePixels = 24
const startupChunkBudget = 4096

export function preferInitialTiles(space: Pick<Space, 'bounds' | 'chunkSize' | 'spatialTileDepth'>) {
  if (!space.spatialTileDepth) return false
  const { bounds, chunkSize } = space
  const columns = Math.ceil((bounds.Max.X - bounds.Min.X) / chunkSize)
  const rows = Math.ceil((bounds.Max.Y - bounds.Min.Y) / chunkSize)
  return columns * rows > startupChunkBudget
}

export function tileScreenBudget(screen: { width: number; height: number } | null, renderLimited = false) {
  const capacity = renderLimited ? reducedTileWindowBudget : maxTilesPerWindow
  if (!screen) return capacity
  return Math.max(1, Math.min(capacity,
    Math.floor(screen.width / minTileEdgePixels) * Math.floor(screen.height / minTileEdgePixels)))
}

export function lowerTileNetworkBudget(tiles: number, payloadBytes: number, budgetBytes: number) {
  if (tiles <= 1 || payloadBytes <= budgetBytes) return undefined
  return Math.max(1, Math.min(tiles - 1, Math.floor(tiles * budgetBytes / payloadBytes)))
}

export function tileWindow(view: Bounds, world: Bounds, depth: number, limit = maxTilesPerWindow): TileWindow | undefined {
  const left = Math.max(view.Min.X, world.Min.X), right = Math.min(view.Max.X, world.Max.X)
  const bottom = Math.max(view.Min.Y, world.Min.Y), top = Math.min(view.Max.Y, world.Max.Y)
  if (!(right > left && top > bottom)) return
  const width = world.Max.X - world.Min.X, height = world.Max.Y - world.Min.Y
  for (let level = depth; level >= 0; level--) {
    const side = 2 ** level
    // One tile of overscan covers rounding at boundaries and small pans.
    const x = Math.max(0, Math.floor((left - world.Min.X) / width * side) - 1)
    const y = Math.max(0, Math.floor((bottom - world.Min.Y) / height * side) - 1)
    const endX = Math.min(side, Math.ceil((right - world.Min.X) / width * side) + 1)
    const endY = Math.min(side, Math.ceil((top - world.Min.Y) / height * side) + 1)
    if ((endX - x) * (endY - y) <= limit) return { level, x, y, width: endX - x, height: endY - y }
  }
}

// Keep a live, prefetched page while it covers the camera plus a quarter
// tile. Approaching that reserve starts the next bounded overscan request.
export function retainPrefetchedWindow(desired: TileWindow, page: SpatialTilePage, view: Bounds, limit: number): TileWindow {
  const first = page.tiles[0], last = page.tiles.at(-1)
  if (!first || !last || page.level !== desired.level || page.tiles.length > limit ||
      page.tiles.length > desired.width * desired.height) return desired

  const world = page.worldBounds
  const marginX = (world.Max.X - world.Min.X) / (4 * 2 ** page.level)
  const marginY = (world.Max.Y - world.Min.Y) / (4 * 2 ** page.level)
  if (first.bounds.Min.X > Math.max(world.Min.X, view.Min.X - marginX) ||
      first.bounds.Min.Y > Math.max(world.Min.Y, view.Min.Y - marginY) ||
      last.bounds.Max.X < Math.min(world.Max.X, view.Max.X + marginX) ||
      last.bounds.Max.Y < Math.min(world.Max.Y, view.Max.Y + marginY)) return desired
  return { level: desired.level, x: first.x, y: first.y, width: last.x - first.x + 1, height: last.y - first.y + 1 }
}

export function preferOverview(view: Bounds, world: Bounds, wasOverview: boolean): boolean {
  const span = Math.max((view.Max.X - view.Min.X) / (world.Max.X - world.Min.X),
    (view.Max.Y - view.Min.Y) / (world.Max.Y - world.Min.Y))
  return span >= (wasOverview ? .45 : .62)
}

export function localDetailWindow(view: Bounds, world: Bounds, chunkSize: number): Bounds | undefined {
  const x0 = Math.max(view.Min.X, world.Min.X), x1 = Math.min(view.Max.X, world.Max.X)
  const y0 = Math.max(view.Min.Y, world.Min.Y), y1 = Math.min(view.Max.Y, world.Max.Y)
  if (!(x1 > x0 && y1 > y0)) return
  const x = x0 + (x1 - x0) / 2, y = y0 + (y1 - y0) / 2
  const halfWidth = Math.min((x1 - x0) / 8, 4 * chunkSize)
  const halfHeight = Math.min((y1 - y0) / 8, 4 * chunkSize)
  return { Min: { X: x - halfWidth, Y: y - halfHeight }, Max: { X: x + halfWidth, Y: y + halfHeight } }
}

export type SpatialPresentation = {
  aggregate: boolean
  page?: SpatialTilePage
  error?: string
  transition?: 'tiles' | 'details'
  stale?: boolean
  densityLimited?: boolean
  budgetRejected?: boolean
  renderLimited?: boolean
  networkLimited?: boolean
  historicalTiles?: { windows: number; encodedBytes: number }
  localDetail?: 'loading' | 'live' | 'limited' | 'permission denied' | 'disconnected'
}

const tileRetentionMs = 5000
const maxCachedTileWindows = 4

type TileSample = {
  subscription: { url: string }
  scope: string
  page: SpatialTilePage
  receivedAt: number
  historicalBytes?: number
}

export function retainTileSamples(current: readonly TileSample[], next: TileSample, maxHistoricalBytes = maxObservationPayloadBytes) {
  const retained = [next]
  let remaining = maxHistoricalBytes
  for (const sample of current) {
    if (sample.scope !== next.scope || sample.subscription.url === next.subscription.url ||
        next.receivedAt - sample.receivedAt >= tileRetentionMs) continue
    // Measure a reconstructed page only when it becomes a previous window.
    // An NDJSON delta's length does not account for the retained tile array.
    const bytes = sample.historicalBytes ?? observationPayloadBytes(JSON.stringify(sample.page), remaining)
    if (bytes === undefined || bytes > remaining) continue
    retained.push(sample.historicalBytes === undefined ? { ...sample, historicalBytes: bytes } : sample)
    remaining -= bytes
    if (!remaining || retained.length === maxCachedTileWindows) break
  }
  return retained
}

function tilePageOverlaps(page: SpatialTilePage, view: Bounds) {
  const sampled = tilePageBounds(page)
  return sampled && sampled.Min.X < view.Max.X && sampled.Min.Y < view.Max.Y &&
    sampled.Max.X > view.Min.X && sampled.Max.Y > view.Min.Y
}

export function viewportPopulationBound(page: SpatialTilePage, view: Bounds): bigint | undefined {
  if (page.coverage !== 'complete') return
  const minX = Math.max(view.Min.X, page.worldBounds.Min.X)
  const minY = Math.max(view.Min.Y, page.worldBounds.Min.Y)
  const maxX = Math.min(view.Max.X, page.worldBounds.Max.X)
  const maxY = Math.min(view.Max.Y, page.worldBounds.Max.Y)
  if (maxX <= minX || maxY <= minY) return
  const sampled = tilePageBounds(page)
  // A detailed query includes its last coordinate. Only rely on a page that
  // includes the tile owning that endpoint, or reaches the edge of the Space.
  if (!sampled || sampled.Min.X > minX || sampled.Min.Y > minY ||
    (sampled.Max.X <= maxX && sampled.Max.X < page.worldBounds.Max.X) ||
    (sampled.Max.Y <= maxY && sampled.Max.Y < page.worldBounds.Max.Y)) return
  let total = 0n
  for (const tile of page.tiles) {
    if (tile.bounds.Min.X <= maxX && tile.bounds.Max.X >= minX &&
      tile.bounds.Min.Y <= maxY && tile.bounds.Max.Y >= minY) total += BigInt(tile.logicalCount)
  }
  return total
}

export function cachedViewportPopulationBound(samples: readonly SpatialTilePage[], view: Bounds): bigint | undefined {
  for (const sample of samples) {
    const count = viewportPopulationBound(sample, view)
    if (count !== undefined) return count
  }
}

export function useSpatialPresentation(
  observation: ReturnType<typeof useSpatialObservation>,
  detailReady: boolean,
  detailLive: boolean,
  localDetailBounds?: Bounds,
  localDetail?: SpatialPresentation['localDetail'],
): SpatialPresentation {
  const { aggregate: wantsTiles, page, retainedPage, error } = observation
  const waitingForDetails = !wantsTiles && !detailReady && Boolean(retainedPage)
  const aggregate = wantsTiles || waitingForDetails
  const visiblePage = aggregate ? page ?? retainedPage : undefined
  const stale = Boolean(visiblePage && !page)
  const status: Status | 'stale' | null = !aggregate ? null : page ? 'live' :
    error === 'Permission denied' ? 'permission denied' : stale ? 'stale' : error ? 'error' : 'connecting'
  const pendingLocalDetail = localDetail === 'loading' || localDetail === 'disconnected'
  const acceptedLOD = status === 'live' && page && !pendingLocalDetail ? `${localDetail === 'live' ? 'mixed' : 'tiles'}:${page.level}` :
    !aggregate && detailLive ? 'detail' : undefined
  const lastAcceptedLOD = useRef<string>(undefined)
  useLayoutEffect(() => {
    const changed = acceptedLOD !== undefined && lastAcceptedLOD.current !== undefined && lastAcceptedLOD.current !== acceptedLOD
    if (acceptedLOD !== undefined) lastAcceptedLOD.current = acceptedLOD
    useWorld.setState((state) => ({ spatialOverview: aggregate, spatialStatus: status, spatialTiles: visiblePage ?? null,
      spatialDetailBounds: localDetail === 'live' ? localDetailBounds ?? null : null,
      observationLODTransitions: state.observationLODTransitions + Number(changed) }))
  }, [acceptedLOD, aggregate, status, visiblePage, localDetail, localDetailBounds])
  return {
    aggregate,
    localDetail,
    page: visiblePage,
    error,
    stale,
    densityLimited: observation.densityLimited,
    budgetRejected: observation.budgetRejected,
    renderLimited: observation.renderLimited,
    networkLimited: observation.networkLimited,
    historicalTiles: observation.historicalTiles,
    transition: waitingForDetails ? 'details' : wantsTiles && !page ? 'tiles' : undefined,
  }
}

export function useSpatialObservation(connection: Connected, space: Space, enabled: boolean, detailMode: ViewportMode, recordPayload: (bytes: number) => void, worker?: string, committed = false, kind = '', authority = '', populationFilter?: SpatialTilePage['population']) {
  const viewport = useWorld((state) => state.instanceId === connection.instanceId ? state.viewport : null)
  const renderLimited = useWorld((state) => state.instanceId === connection.instanceId && state.tileRenderLimited)
  const screenTileLimit = useWorld((state) => tileScreenBudget(state.instanceId === connection.instanceId ? state.viewportScreen : null, renderLimited))
  const rejectedViewport = useWorld((state) => state.viewportBudgetRejection)
  const [preferAggregate, setPreferAggregate] = useState(true)
  useEffect(() => {
    setPreferAggregate((prior) => !viewport || preferOverview(viewport, space.bounds, prior))
  }, [viewport, space.bounds])
  const supportsStream = connection.queries.includes('spatial-tile-stream')
  const groupAuthority = committed && !worker && !kind && !authority && !populationFilter && connection.queries.includes('spatial-authority-counts')
  const tileScope = JSON.stringify([scope(connection, space).toString(), space.topologyVersion, space.bounds,
    supportsStream, worker, committed, kind, authority, populationFilter, groupAuthority, enabled])
  const byteBudget = useSyncExternalStore(subscribeNavigationPreferences, aggregateBudgetBytes, aggregateBudgetBytes)
  const networkScope = JSON.stringify([tileScope, byteBudget])
  const [networkBudget, setNetworkBudget] = useState<{ scope: string; tiles: number }>()
  const tileLimit = Math.min(screenTileLimit, networkBudget?.scope === networkScope ? networkBudget.tiles : screenTileLimit)
  const networkLimited = tileLimit < screenTileLimit
  const [samples, setSamples] = useState<TileSample[]>([])
  const observed = enabled ? samples.filter((sample) => sample.scope === tileScope) : []
  const recent = observed.filter((sample) => performance.now() - sample.receivedAt < tileRetentionMs)
  const [densityHold, setDensityHold] = useState(false)
  const budget = detailMode === 'wide' ? maxWideViewportEntities :
    detailMode === 'expanded' ? maxViewportEntities : standardViewportEntities
  const population = viewport && !preferAggregate
    ? cachedViewportPopulationBound(recent.map((sample) => sample.page), viewport) : undefined
  const densityLimited = population !== undefined && population > BigInt(Math.floor(budget * (densityHold ? .8 : 1)))
  useEffect(() => setDensityHold(densityLimited), [densityLimited])
  const budgetRejected = Boolean(rejectedViewport && rejectedViewport.space === space.id &&
    rejectedViewport.worker === (worker ?? connection.workerId ?? '') && rejectedViewport.mode === detailMode &&
    sameBounds(rejectedViewport.bounds, viewport ?? space.bounds))
  const aggregate = enabled && (Boolean(authority || populationFilter) || preferAggregate || densityLimited || budgetRejected)
  const view = viewport ?? space.bounds
  const desired = aggregate ? tileWindow(view, space.bounds, space.spatialTileDepth ?? 0, tileLimit) : undefined
  const latest = recent[0]?.page
  const requested = desired && latest ? retainPrefetchedWindow(desired, latest, view, tileLimit) : desired
  const params = requested ? scope(connection, space) : undefined
  if (params && requested) {
    for (const [name, value] of Object.entries(requested)) params.set(name, String(value))
    if (worker) params.set('worker', worker)
    if (committed) params.set('view', 'committed')
    if (kind) params.set('kind', kind)
    if (authority) params.set('authority', authority)
    if (populationFilter) params.set('population', populationFilter)
    if (groupAuthority) params.set('group', 'authority')
  }
  const url = params ? '/studio/v1/spatial/tiles' + (supportsStream ? '/watch?' : '?') + params : ''
  const subscription = useMemo(() => ({
    url, supportsStream, instance: connection.instanceId, world: connection.worldId, space: space.id,
    topology: space.topologyVersion, bounds: space.bounds, worker, committed, kind, authority, populationFilter, groupAuthority,
  }), [url, supportsStream, connection.instanceId, connection.worldId, space.id, space.topologyVersion, space.bounds, worker, committed, kind, authority, populationFilter, groupAuthority])
  const [failure, setFailure] = useState<{ subscription: object; message: string; denied?: boolean }>()
  const currentFailure = aggregate && failure?.subscription === subscription ? failure : undefined
  const liveSample = aggregate && !currentFailure ? observed.find((sample) => sample.subscription === subscription) : undefined
  const page = liveSample?.page
  let retained: TileSample | undefined
  if (!page && !currentFailure?.denied) {
    retained = recent.find((sample) => sample.subscription.url === url) ??
      recent.find((sample) => tilePageOverlaps(sample.page, view))
  }

  useEffect(() => {
    setSamples((current) => current.some((sample) => sample.scope !== tileScope) ? [] : current)
  }, [tileScope])
  useEffect(() => {
    const expiresAt = Math.min(...samples.map((sample) => sample === liveSample ? Infinity : sample.receivedAt + tileRetentionMs))
    if (!Number.isFinite(expiresAt)) return
    const expiry = setTimeout(() => {
      const cutoff = performance.now() - tileRetentionMs
      setSamples((current) => current.filter((sample) => sample === liveSample || sample.receivedAt > cutoff))
    }, Math.max(0, expiresAt - performance.now()))
    return () => clearTimeout(expiry)
  }, [liveSample, samples])

  useEffect(() => {
    const { url, supportsStream, instance, world, space, topology, bounds, worker, committed, kind, authority, populationFilter, groupAuthority } = subscription
    if (!url) return
    const window = new URLSearchParams(url.slice(url.indexOf('?') + 1))
    const [level, x, y, width, height] = ['level', 'x', 'y', 'width', 'height'].map((field) => Number(window.get(field)))
    const tileWindow = { level, x, y, width, height, kind: kind || undefined, authority: authority || undefined, population: populationFilter }
    const lifetime = new AbortController()
    let retry: ReturnType<typeof setTimeout>
    let delay = 350
    const read = async () => {
      const attempt = new AbortController()
      const signal = AbortSignal.any([lifetime.signal, attempt.signal])
      let timeout: ReturnType<typeof setTimeout> | undefined
      let payloadBytes = 0
      const refreshDeadline = () => {
        clearTimeout(timeout)
        timeout = setTimeout(() => attempt.abort(), 5000)
      }
      const accept = (sample: SpatialTilePage, frame?: SpatialTileFrame) => {
        if ((sample.authorityCounts !== undefined) !== groupAuthority || !validAuthorityCounts(sample) ||
          (sample.authorityNode ?? '') !== authority || sample.population !== populationFilter ||
          (populationFilter && sample.consistency !== (committed ? 'committed-authority' : 'atomic-space')) || sample.instanceId !== instance || sample.worldId !== world || (sample.entityKind ?? '') !== kind ||
          sample.spaceId !== space || sample.topologyVersion !== topology || !sameBounds(sample.worldBounds, bounds) ||
          (committed && (sample.consistency !== 'committed-authority' || !sample.storageClusterId)) ||
          (worker ? sample.coverage !== 'worker' || sample.sources?.[0]?.workerId !== worker : sample.coverage === 'worker')) {
          throw new Error('Aggregate source changed. Reconnecting.')
        }
        if (signal.aborted) return
        if (!frame || frame.type === 'snapshot') {
          const limit = lowerTileNetworkBudget(sample.tiles.length, payloadBytes, byteBudget)
          if (limit !== undefined) {
            setNetworkBudget((current) => current?.scope === networkScope && current.tiles <= limit
              ? current : { scope: networkScope, tiles: limit })
          }
        }
        refreshDeadline()
        delay = 350
        setFailure(undefined)
        const receivedAt = performance.now()
        setSamples((current) => retainTileSamples(current, { subscription, scope: tileScope, page: sample, receivedAt }))
        recordSpatialTiles(tileWindow, sample, frame, connection.connectionId)
      }
      refreshDeadline()
      try {
        const response = await fetch(url, { signal, cache: 'no-store' })
        if (response.status === 401 || response.status === 403) {
          if (!signal.aborted) {
            setSamples([])
            setFailure({ subscription, message: 'Permission denied', denied: true })
          }
          return
        }
        if (!response.ok) throw new Error('Aggregate observation unavailable.')
        const track = (bytes: number) => {
          if (signal.aborted) return
          payloadBytes = bytes
          recordPayload(bytes)
        }
        if (supportsStream) await watchTiles(response, tileWindow, accept, track)
        else accept(await readTilePage(response, tileWindow, track))
        if (!signal.aborted) retry = setTimeout(read, 1000)
      } catch (e) {
        if (!lifetime.signal.aborted) {
          const error = attempt.signal.aborted ? 'Aggregate observation timed out.' :
            e instanceof Error ? e.message : 'Aggregate observation unavailable.'
          setFailure({ subscription, message: error })
          retry = setTimeout(read, delay)
          delay = Math.min(4000, delay * 2)
        }
      } finally {
        clearTimeout(timeout)
      }
    }
    const start = setTimeout(read, 75)
    return () => { lifetime.abort(); clearTimeout(start); clearTimeout(retry) }
  }, [subscription, tileScope, connection.connectionId, recordPayload, byteBudget, networkScope])
  const historicalTiles = enabled ? recent.reduce((usage, sample) => {
    if (sample.historicalBytes !== undefined) {
      usage.windows++
      usage.encodedBytes += sample.historicalBytes
    }
    return usage
  }, { windows: 0, encodedBytes: 0 }) : undefined
  const error = aggregate && !url ? 'Viewport is outside the Space' : currentFailure?.message
  return { aggregate, page, viewport, retainedPage: retained?.page, error, densityLimited, budgetRejected, renderLimited, networkLimited, historicalTiles }
}
