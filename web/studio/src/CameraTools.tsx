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

  return <button className="minimap" type="button" aria-label="World overview" disabled={!enabled}
    title="Click to center the world map. Enter opens coordinate navigation."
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
  const [area, setArea] = useState<'cell' | 'chunk' | 'region'>('cell')
  const [error, setError] = useState('')
  const bounds = space.bounds
  const canReadPopulation = space.chunkPopulation && connection.queries.includes('chunk-population')
  const chunkRead = useRef<AbortController>(undefined)
  const [population, setPopulation] = useState<{ loading: boolean; sample?: ChunkPopulation; error?: string }>()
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
      setPopulation({ loading: false, error: 'Choose a Chunk inside this Space.' })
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
        setPopulation({ loading: false, error: 'The Runtime Chunk source changed.' })
      } else {
        setPopulation({ loading: false, sample })
      }
    } catch (error) {
      if (!controller.signal.aborted) {
        setPopulation({ loading: false, error: error instanceof Error ? error.message : 'Chunk population unavailable.' })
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
      setError('Choose an area with a positive width and height inside this Space.')
      return
    }
    close()
  }

  return <StudioDialog title="Zoom to area" close={close}>
    <form className="coordinate-form" onSubmit={submit}>
      <label>Area type<select aria-label="Area type" data-dialog-focus value={area} onChange={(event) => {
        setArea(event.currentTarget.value as typeof area)
        setError('')
        clearChunkPopulation()
      }}>
        <option value="cell">Cell</option><option value="chunk">Chunk</option><option value="region">Region</option>
      </select></label>
      {area === 'cell' && <label>Cell<select name="cell" aria-label="Cell" defaultValue={activeCell || space.cells[0]?.id}>
        {space.cells.map((cell) => <option key={cell.id} value={cell.id}>{cell.id}</option>)}
      </select></label>}
      {area === 'chunk' && <>
        <div className="coordinate-fields" onChange={clearChunkPopulation}>
          <label>Chunk X<input name="x" type="number" step="1" required /></label>
          <label>Chunk Y<input name="y" type="number" step="1" required /></label>
        </div>
        {canReadPopulation && <button type="button" disabled={population?.loading}
          onClick={(event) => void inspectChunk(event.currentTarget.form)}>Read Chunk population</button>}
        {!canReadPopulation && <p>Chunk population is unavailable for this connection.</p>}
        {population?.loading && <p role="status">Reading Chunk population…</p>}
        {population?.error && <p role="alert" className="warning">{population.error}</p>}
        {population?.sample && <p role="status">
          {population.sample.storageRevision ? 'Committed logical entities' : 'Logical entities'}: {BigInt(population.sample.logicalCount).toLocaleString()} ·{' '}
          <time dateTime={population.sample.sampledAt}>{new Date(population.sample.sampledAt).toLocaleTimeString()}</time>
        </p>}
      </>}
      {area === 'region' && <div className="coordinate-fields">
        <label>Minimum X<input name="minX" type="number" step="any" min={bounds.Min.X} max={bounds.Max.X} defaultValue={bounds.Min.X} required /></label>
        <label>Minimum Y<input name="minY" type="number" step="any" min={bounds.Min.Y} max={bounds.Max.Y} defaultValue={bounds.Min.Y} required /></label>
        <label>Maximum X<input name="maxX" type="number" step="any" min={bounds.Min.X} max={bounds.Max.X} defaultValue={bounds.Max.X} required /></label>
        <label>Maximum Y<input name="maxY" type="number" step="any" min={bounds.Min.Y} max={bounds.Max.Y} defaultValue={bounds.Max.Y} required /></label>
      </div>}
      {error && <p role="alert" className="warning">{error}</p>}
      <button type="submit">Fit area</button>
    </form>
  </StudioDialog>
}

export function CameraBookmarks({ scope, bounds, camera, close }: {
  scope: string; bounds: Bounds; camera: MapCamera; close: () => void
}) {
  const [bookmarks, setBookmarks] = useState<CameraBookmark[]>([])
  const [error, setError] = useState('')
  const [name, setName] = useState('')
  useEffect(() => {
    try {
      setBookmarks(readCameraBookmarks(window.localStorage, scope))
      setError('')
    } catch {
      setError('Browser camera bookmarks are unavailable.')
    }
  }, [scope])

  function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const view = camera.capture()
    if (!insideBounds(view.center, bounds)) {
      setError('Center the view inside the Space before saving.')
      return
    }
    try {
      setBookmarks(saveCameraBookmark(window.localStorage, scope, name, view))
      setName('')
      setError('')
    } catch (failure) {
      setError(failure instanceof Error ? failure.message : 'Could not save the camera bookmark.')
    }
  }

  function remove(id: string) {
    try {
      setBookmarks(removeCameraBookmark(window.localStorage, scope, id))
      setError('')
    } catch {
      setError('Could not remove the camera bookmark.')
    }
  }

  return <StudioDialog title="Camera bookmarks" close={close}>
    <form className="coordinate-form" onSubmit={save}>
      <label>Bookmark name<input data-dialog-focus value={name} onChange={(event) => setName(event.currentTarget.value)}
        required maxLength={64} /></label>
      <button disabled={!name.trim()} type="submit">Save current view</button>
    </form>
    {error && <p role="alert" className="warning">{error}</p>}
    {bookmarks.length === 0 ? <p className="muted">No saved views for this Space.</p> : <ul className="camera-bookmarks">
      {bookmarks.map((row) => <li key={row.id}>
        <span>{row.name}</span>
        <button type="button" aria-label={`Open view ${row.name}`} onClick={() => {
          if (camera.restore(row.view)) close()
          else setError('This view is outside the current Space.')
        }}>Open</button>
        <button type="button" aria-label={`Remove view ${row.name}`} onClick={() => remove(row.id)}>Remove</button>
      </li>)}
    </ul>}
  </StudioDialog>
}
