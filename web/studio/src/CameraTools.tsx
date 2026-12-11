import { useI18n, type MessageKey } from './i18n'
import { StudioError } from './i18n/StudioError'
import { useEffect, useRef, useState, type FormEvent } from 'react'
import { chunkBounds, fitCamera, insideBounds, intersectBounds, screenToWorld, worldToScreen } from './camera'
import { readCameraBookmarks, removeCameraBookmark, saveCameraBookmark, type CameraBookmark } from './cameraBookmarks'
import { chunkPopulationSchema, request, scope, type Bounds, type ChunkPopulation, type Connected, type Space, type Vec } from './protocol'
import type { MapCamera } from './renderer'
import { useWorld } from './store'
import { StudioDialog } from './StudioCommands'

const overviewSize = { width: 158, height: 92 }

export function WorldOverview({ space, enabled, center, openCoordinates }: {
  space: Space; enabled: boolean; center: (point: Vec) => void; openCoordinates: () => void
}) {
  const { t } = useI18n()
  const viewport = useWorld((state) => state.viewport)
  const ref = useRef<HTMLCanvasElement>(null)
  const camera = fitCamera(space.bounds, overviewSize)
  const rect = (bounds: Bounds): [number, number, number, number] => {
    const left = worldToScreen({ X: bounds.Min.X, Y: bounds.Max.Y }, camera, overviewSize)
    const right = worldToScreen({ X: bounds.Max.X, Y: bounds.Min.Y }, camera, overviewSize)
    return [left.x, left.y, right.x - left.x, right.y - left.y]
  }
  useEffect(() => {
    const c = ref.current?.getContext('2d')
    if (!c) return
    c.clearRect(0, 0, overviewSize.width, overviewSize.height)
    c.fillStyle = '#172b36'
    c.fillRect(...rect(space.bounds))
    c.strokeStyle = '#446271'
    for (const cell of space.cells) c.strokeRect(...rect(cell.bounds))
    const clipped = viewport && intersectBounds(viewport, space.bounds)
    if (clipped) {
      c.strokeStyle = '#68d6c5'
      c.strokeRect(...rect(clipped))
    }
  }, [space, viewport])

  return <button className="minimap" type="button" aria-label={t('cameraTools.overview')} disabled={!enabled}
    title={t('cameraTools.overviewHint')}
    onClick={(event) => {
      if (event.detail === 0) {
        openCoordinates()
        return
      }
      const box = ref.current?.getBoundingClientRect()
      if (!box?.width || !box.height) return
      const point = screenToWorld({
        x: (event.clientX - box.left) * overviewSize.width / box.width,
        y: (event.clientY - box.top) * overviewSize.height / box.height,
      }, camera, overviewSize)
      if (insideBounds(point, space.bounds)) center(point)
    }}>
    <canvas className="overview" ref={ref} width={overviewSize.width} height={overviewSize.height} aria-hidden="true" />
  </button>
}

export function FitArea({ connection, space, activeCell, camera, close }: {
  connection: Connected; space: Space; activeCell: string; camera: MapCamera; close: () => void
}) {
  const { t, locale, number } = useI18n()
  const [area, setArea] = useState<'cell' | 'chunk' | 'region'>('cell')
  const [error, setError] = useState<MessageKey>()
  const bounds = space.bounds
  const canReadPopulation = space.chunkPopulation && connection.queries.includes('chunk-population')
  const chunkRead = useRef<AbortController>(undefined)
  const [population, setPopulation] = useState<{ loading: boolean; sample?: ChunkPopulation; error?: unknown; message?: MessageKey }>()
  useEffect(() => () => chunkRead.current?.abort(), [])

  function clearChunkPopulation() {
    chunkRead.current?.abort()
    chunkRead.current = undefined
    setPopulation(undefined)
  }

  async function inspectChunk(form: HTMLFormElement | null) {
    if (!form || !canReadPopulation || chunkRead.current) return
    const values = new FormData(form)
    const xText = values.get('x'), yText = values.get('y')
    const x = Number(xText), y = Number(yText)
    if (!xText || !yText || !chunkBounds(x, y, space.chunkSize, bounds)) {
      setPopulation({ loading: false, message: 'cameraTools.chooseChunk' })
      return
    }
    const controller = new AbortController()
    chunkRead.current = controller
    setPopulation({ loading: true })
    try {
      const sample = await request('/spatial/chunks/' + x + '/' + y + '?' + scope(connection, space), chunkPopulationSchema, {
        signal: AbortSignal.any([controller.signal, AbortSignal.timeout(2500)]),
      })
      if (controller.signal.aborted) return
      if (sample.instanceId !== connection.instanceId || sample.worldId !== connection.worldId || sample.spaceId !== space.id ||
          sample.x !== String(x) || sample.y !== String(y) || sample.topologyVersion !== space.topologyVersion) {
        setPopulation({ loading: false, message: 'cameraTools.sourceChanged' })
      } else {
        setPopulation({ loading: false, sample })
      }
    } catch (error) {
      if (!controller.signal.aborted) {
        setPopulation({ loading: false, error })
      }
    } finally {
      if (chunkRead.current === controller) chunkRead.current = undefined
    }
  }

  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const values = new FormData(event.currentTarget)
    const number = (name: string) => Number(values.get(name))
    let target: Bounds | undefined
    if (area === 'cell') {
      target = space.cells.find((cell) => cell.id === values.get('cell'))?.bounds
    } else if (area === 'chunk') {
      target = chunkBounds(number('x'), number('y'), space.chunkSize, bounds)
    } else {
      target = { Min: { X: number('minX'), Y: number('minY') }, Max: { X: number('maxX'), Y: number('maxY') } }
    }
    if (!target || !camera.fit(target)) {
      setError('cameraTools.invalidArea')
      return
    }
    close()
  }

  return <StudioDialog title={t('cameraTools.fitArea')} close={close}>
    <form className="coordinate-form" onSubmit={submit}>
      <label>{t('cameraTools.areaType')}<select aria-label={t('cameraTools.areaType')} data-dialog-focus value={area} onChange={(event) => {
        setArea(event.currentTarget.value as typeof area)
        setError(undefined)
        clearChunkPopulation()
      }}>
        <option value="cell">{t('timeline.cell')}</option><option value="chunk">{t('cameraTools.chunk')}</option><option value="region">{t('cameraTools.region')}</option>
      </select></label>
      {area === 'cell' && <label>{t('timeline.cell')}<select name="cell" aria-label={t('timeline.cell')} defaultValue={activeCell || space.cells[0]?.id}>
        {space.cells.map((cell) => <option key={cell.id} value={cell.id}>{cell.id}</option>)}
      </select></label>}
      {area === 'chunk' && <>
        <div className="coordinate-fields" onChange={clearChunkPopulation}>
          <label>{t('cameraTools.chunkX')}<input name="x" type="number" step="1" required /></label>
          <label>{t('cameraTools.chunkY')}<input name="y" type="number" step="1" required /></label>
        </div>
        {canReadPopulation && <button type="button" disabled={population?.loading}
          onClick={(event) => void inspectChunk(event.currentTarget.form)}>{t('cameraTools.readPopulation')}</button>}
        {!canReadPopulation && <p>{t('cameraTools.noPopulation')}</p>}
        {population?.loading && <p role="status">{t('cameraTools.readingPopulation')}</p>}
        {population?.message && <p role="alert" className="warning">{t(population.message)}</p>}
        {Boolean(population?.error) && <StudioError reason={population?.error} />}
        {population?.sample && <p role="status">
          {t(population.sample.storageRevision ? 'cameraTools.committedEntities' : 'cameraTools.logicalEntities')}: {number(BigInt(population.sample.logicalCount))} ·{' '}
          <time dateTime={population.sample.sampledAt}>{new Date(population.sample.sampledAt).toLocaleTimeString(locale)}</time>
        </p>}
      </>}
      {area === 'region' && <div className="coordinate-fields">
        <label>{t('cameraTools.minX')}<input name="minX" type="number" step="any" min={bounds.Min.X} max={bounds.Max.X} defaultValue={bounds.Min.X} required /></label>
        <label>{t('cameraTools.minY')}<input name="minY" type="number" step="any" min={bounds.Min.Y} max={bounds.Max.Y} defaultValue={bounds.Min.Y} required /></label>
        <label>{t('cameraTools.maxX')}<input name="maxX" type="number" step="any" min={bounds.Min.X} max={bounds.Max.X} defaultValue={bounds.Max.X} required /></label>
        <label>{t('cameraTools.maxY')}<input name="maxY" type="number" step="any" min={bounds.Min.Y} max={bounds.Max.Y} defaultValue={bounds.Max.Y} required /></label>
      </div>}
      {error && <p role="alert" className="warning">{t(error)}</p>}
      <button type="submit">{t('cameraTools.fit')}</button>
    </form>
  </StudioDialog>
}

export function CameraBookmarks({ scope, bounds, camera, close }: {
  scope: string; bounds: Bounds; camera: MapCamera; close: () => void
}) {
  const { t } = useI18n()
  const [bookmarks, setBookmarks] = useState<CameraBookmark[]>([])
  const [error, setError] = useState<MessageKey>()
  const [name, setName] = useState('')
  useEffect(() => {
    try {
      setBookmarks(readCameraBookmarks(window.localStorage, scope))
      setError(undefined)
    } catch {
      setError('cameraTools.bookmarkUnavailable')
    }
  }, [scope])

  function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const view = camera.capture()
    if (!insideBounds(view.center, bounds)) {
      setError('cameraTools.outsideBeforeSave')
      return
    }
    try {
      setBookmarks(saveCameraBookmark(window.localStorage, scope, name, view))
      setName('')
      setError(undefined)
    } catch {
      setError('cameraTools.saveFailed')
    }
  }

  function remove(id: string) {
    try {
      setBookmarks(removeCameraBookmark(window.localStorage, scope, id))
      setError(undefined)
    } catch {
      setError('cameraTools.removeFailed')
    }
  }

  return <StudioDialog title={t('cameraTools.bookmarks')} close={close}>
    <form className="coordinate-form" onSubmit={save}>
      <label>{t('cameraTools.bookmarkName')}<input data-dialog-focus value={name} onChange={(event) => setName(event.currentTarget.value)}
        required maxLength={64} /></label>
      <button disabled={!name.trim()} type="submit">{t('cameraTools.save')}</button>
    </form>
    {error && <p role="alert" className="warning">{t(error)}</p>}
    {bookmarks.length === 0 ? <p className="muted">{t('cameraTools.noViews')}</p> : <ul className="camera-bookmarks">
      {bookmarks.map((row) => <li key={row.id}>
        <span>{row.name}</span>
        <button type="button" aria-label={t('cameraTools.openView', { name: row.name })} onClick={() => {
          if (camera.restore(row.view)) close()
          else setError('cameraTools.outsideView')
        }}>{t('cameraTools.open')}</button>
        <button type="button" aria-label={t('cameraTools.removeView', { name: row.name })} onClick={() => remove(row.id)}>{t('cameraTools.remove')}</button>
      </li>)}
    </ul>}
  </StudioDialog>
}
