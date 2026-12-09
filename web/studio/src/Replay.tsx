import { useEffect, useMemo, useRef, useState } from 'react'
import { SimulationReplay } from './SimulationReplay'
import { actionHint, invokeAction, useActionGroup, useKeymap } from './interaction'
import { exportRecording, finishRecording, importRecording, replayScope, showRecording, startRecording, useRecording } from './recording'
import { SavedRecordings } from './SavedRecordings'
import { ObserverConfigurationChange } from './Timeline'
import { useWorld } from './store'
import { listRecordedEvents, sampleAt, telemetryAt, tileSampleAt, type RecordedObserver } from './recordingArchive'
import { tileMoverLabels, scope } from './protocol'
import type { Bounds, Connected, PlayerView, Snapshot, Space, SpatialTilePage } from './protocol'
import { intersectBounds, worldToScreen } from './camera'
import { tilePageBounds } from './spatialTileStream'
import { cellColor } from './spatialColor'

function RecordedMap({ snapshot, player, tiles, space, selected, camera, observer }: {
  snapshot?: Snapshot; player?: PlayerView; tiles?: SpatialTilePage; space: Space; selected: string; camera?: Bounds; observer?: RecordedObserver
}) {
  const ref = useRef<HTMLCanvasElement>(null)
  useEffect(() => {
    const canvas = ref.current
    const ctx = canvas?.getContext('2d')
    if (!canvas || !ctx) return
    const geometry = player?.geometry
    const mapRadius = geometry ? geometry.exitRadius * 1.3 : 0
    const bounds = camera ?? (geometry && mapRadius > 0 ? {
      Min: { X: geometry.center.X - mapRadius, Y: geometry.center.Y - mapRadius },
      Max: { X: geometry.center.X + mapRadius, Y: geometry.center.Y + mapRadius },
    } : space.bounds)
    const dx = bounds.Max.X - bounds.Min.X, dy = bounds.Max.Y - bounds.Min.Y
    const scale = Math.min((canvas.width - 16) / dx, (canvas.height - 16) / dy)
    const center = { X: bounds.Min.X + dx / 2, Y: bounds.Min.Y + dy / 2 }
    const toScreen = (X: number, Y: number) => worldToScreen({ X, Y }, { center, scale }, canvas)
    const rectFor = (area: Bounds) => {
      const corner = toScreen(area.Min.X, area.Max.Y)
      return [corner.x, corner.y, (area.Max.X - area.Min.X) * scale, (area.Max.Y - area.Min.Y) * scale] as const
    }
    ctx.clearRect(0, 0, canvas.width, canvas.height)
    delete canvas.dataset.missingTileRegions
    delete canvas.dataset.recordedMemberMarkers
    ctx.fillStyle = '#15242d'
    ctx.strokeStyle = '#446271'
    for (const cell of space.cells) {
      const rect = rectFor(cell.bounds)
      ctx.fillRect(...rect)
      ctx.strokeRect(...rect)
    }
    if (tiles) {
      const maximum = Math.max(1, ...tiles.tiles.map((tile) => Number(tile.projectedCount ?? tile.logicalCount)))
      for (const tile of tiles.tiles) {
        const count = Number(tile.projectedCount ?? tile.logicalCount)
        ctx.strokeStyle = '#446271'
        const rect = rectFor(tile.bounds)
        ctx.strokeRect(...rect)
        if (!count) continue
        ctx.globalAlpha = .15 + .49 * Math.log2(1 + count) / Math.log2(1 + maximum)
        ctx.fillStyle = tiles.authorityNode ? '#' + cellColor(tiles.authorityNode).toString(16).padStart(6, '0') : '#68d7bb'
        ctx.fillRect(...rect)
        ctx.globalAlpha = 1
      }
    }
    if (tiles?.coverage === 'partial') {
      const sampledRegion = tilePageBounds(tiles)
      const sampledView = sampledRegion && intersectBounds(sampledRegion, bounds)
      if (sampledView) {
        const missing = new Set(tiles.missingWorkers)
        const highlighted: string[] = []
        for (const cell of space.cells) {
          if (!cell.worker || !missing.has(cell.worker)) continue
          const region = intersectBounds(cell.bounds, sampledView)
          if (!region) continue
          const [x, y, w, h] = rectFor(region)
          ctx.fillStyle = '#e1a25c'
          ctx.globalAlpha = .22
          ctx.fillRect(x, y, w, h)
          ctx.globalAlpha = 1
          ctx.strokeStyle = '#e1a25c'
          ctx.beginPath()
          ctx.moveTo(x, y)
          ctx.lineTo(x + w, y + h)
          ctx.moveTo(x + w, y)
          ctx.lineTo(x, y + h)
          ctx.stroke()
          highlighted.push(cell.id)
        }
        if (highlighted.length) canvas.dataset.missingTileRegions = highlighted.join(',')
      }
    }
    if (observer?.enabled) {
      const { x, y } = toScreen(observer.center.X, observer.center.Y)
      for (const margin of observer.hysteresis ? [0, observer.hysteresis] : [0]) {
        const width = ((observer.shape === 'circle' ? observer.radius : observer.width / 2) + margin) * scale
        const height = ((observer.shape === 'circle' ? observer.radius : observer.height / 2) + margin) * scale
        if (![x, y, width, height, 2 * width, 2 * height].every(Number.isFinite)) continue
        ctx.beginPath()
        ctx.setLineDash(margin ? [3, 2] : [])
        ctx.strokeStyle = '#72d7fa'
        if (observer.shape === 'circle') ctx.arc(x, y, width, 0, 2 * Math.PI)
        else ctx.rect(x - width, y - height, 2 * width, 2 * height)
        ctx.stroke()
      }
      ctx.setLineDash([])
    }
    if (geometry) {
      const center = toScreen(geometry.center.X, geometry.center.Y)
      for (const radius of [geometry.radius, ...(geometry.exitRadius > geometry.radius ? [geometry.exitRadius] : [])]) {
        ctx.beginPath()
        ctx.setLineDash(radius === geometry.radius ? [] : [3, 2])
        ctx.strokeStyle = '#72d7fa'
        ctx.arc(center.x, center.y, radius * scale, 0, Math.PI * 2)
        ctx.stroke()
      }
      ctx.setLineDash([])
    }
    const members = observer?.members && new Set(observer.members)
    let drawnMembers = 0
    for (const entity of player?.visible ?? snapshot?.entities ?? []) {
      ctx.fillStyle = entity.id === selected ? '#ffdb81' : '#72decb'
      const size = entity.id === selected ? 8 : 4
      const point = toScreen(entity.position.X, entity.position.Y)
      ctx.fillRect(point.x - size / 2, point.y - size / 2, size, size)
      if (members?.has(entity.id) && point.x >= 0 && point.x < canvas.width && point.y >= 0 && point.y < canvas.height) {
        ctx.beginPath()
        ctx.strokeStyle = '#72d7fa'
        ctx.arc(point.x, point.y, 6, 0, Math.PI * 2)
        ctx.stroke()
        drawnMembers++
      }
    }
    if (members) canvas.dataset.recordedMemberMarkers = String(drawnMembers)
  }, [snapshot, player, tiles, space, selected, camera, observer])
  return <canvas ref={ref} aria-label={player ? "Recorded actual Player AOI map" : tiles ? "Recorded aggregate map" : "Recorded viewport map"} width={286} height={160} />
}

export function Replay({ connection, space, canRecord, aggregate }: { connection: Connected; space: Space; canRecord: boolean; aggregate: boolean }) {
  const [simulation, setSimulation] = useState(false)
  const enabled = connection.studioMode === 'sandbox'
  return <>
    {enabled && <div className="play-controls" aria-label="Replay mode">
      <button aria-pressed={!simulation} onClick={() => setSimulation(false)}>Observation playback</button>
      <button aria-pressed={simulation} onClick={() => setSimulation(true)}>Simulation re-execution</button>
    </div>}
    {simulation && enabled ? <SimulationReplay /> : <ObservationReplay connection={connection} space={space} canRecord={canRecord} aggregate={aggregate} />}
  </>
}

function ObservationReplay({ connection, space, canRecord, aggregate }: { connection: Connected; space: Space; canRecord: boolean; aggregate: boolean }) {
  const state = useRecording()
  const displayScope = replayScope(connection, space)
  const visible = displayScope === state.displayScope
  const archive = visible ? state.archive : null
  const running = visible && state.running
  const reason = visible ? state.reason : ''
  const importRequest = useRef<AbortController | undefined>(undefined)
  useEffect(() => () => importRequest.current?.abort(), [displayScope])
  const replayArea = useRef<HTMLElement>(null)
  const replaySlider = useRef<HTMLInputElement>(null)
  const keymap = useKeymap()
  const selectedEntity = useWorld((world) => world.selected)
  const debugObserver = useWorld((world) => world.debugObserver)
  const debugSource = useWorld((world) => world.debugObserverSource)
  const [includedObserverScope, setIncludedObserverScope] = useState('')
  const [includedCameraScope, setIncludedCameraScope] = useState('')
  const cameraScope = scope(connection, space).toString()
  const includeCamera = includedCameraScope === cameraScope
  const observedPlayer = connection.queries.includes('player-observer-events') && selectedEntity &&
    selectedEntity === connection.scenario?.actor ? selectedEntity : undefined
  const observedDebug = connection.queries.includes('debug-observer-events') && (!debugSource || debugSource.history) && debugObserver?.id
  const selectedPlayer = useWorld((world) => world.selectedPlayerObservation)
  const recordedSource = selectedPlayer?.entity === selectedEntity ? selectedPlayer?.source : undefined
  const remotePlayer = recordedSource?.history && selectedPlayer && space.playerObserverSources?.some(
    (source) => source.id === recordedSource.id && source.instanceId === recordedSource.instanceId)
  const observed = observedPlayer ? { kind: 'player' as const, id: observedPlayer } :
    remotePlayer ? { kind: 'player' as const, id: selectedPlayer.entity, source: recordedSource } :
    observedDebug ? { kind: 'debug' as const, id: observedDebug, source: debugSource ?? undefined } : undefined
  const observerScope = observed ? JSON.stringify([connection.instanceId, connection.connectionId, space.id, observed.kind, observed.id, observed.source?.instanceId]) : ''
  const [index, setIndex] = useState(0)
  const [playing, play] = useState(false)
  const [speed, setSpeed] = useState(1)
  const [selected, select] = useState('')
  const [filter, setFilter] = useState('')
  const [error, setError] = useState('')
  const [importing, setImporting] = useState(false)
  const last = (archive?.entries.length ?? 0) - 1
  const bounded = Math.min(index, Math.max(0, last))
  const frame = useMemo(() => archive && !running ? sampleAt(archive, bounded) : undefined, [archive, bounded, running])
  const entry = !running ? archive?.entries[bounded] : undefined
  const camera = entry?.camera
  const observer = entry?.observer
  const player = entry?.frame.type === 'player-observation' ? entry.frame : undefined
  const tiles = useMemo(() => archive && !running ? tileSampleAt(archive, bounded) : undefined, [archive, bounded, running])
  const actor = frame?.snapshot.entities.find((entity) => entity.id === selected)
  const events = useMemo(() => archive && !running ? listRecordedEvents(archive) : [], [archive, running])
  const telemetry = useMemo(() => archive && !running ? telemetryAt(archive, bounded) : [], [archive, bounded, running])
  const observerEventCount = useMemo(() => running && archive ? (archive.telemetry ?? []).reduce((total, point) =>
    total + (point.kind === 'events' ? point.page.events.filter((event) => event.payload &&
      typeof event.payload === 'object' && 'scope' in event.payload &&
      (event.payload.scope === 'player_projection' || event.payload.scope === 'debug')).length : 0), 0) : 0, [archive, running])
  const metrics = telemetry.findLast((point) => point.kind === 'metrics')
  const gaps = new Set(telemetry.flatMap((point) => {
    if (point.kind === 'unavailable') return [`${point.source ?? point.channel} unavailable`]
    if (point.kind === 'events') return (point.page.gap ?? []).map((gap) => `${point.page.sourceId} · ${gap}`)
    return []
  }))
  const needle = filter.trim().toLowerCase()
  const matches = needle ? events.filter(({ event }) =>
    [event.type, event.entityId, event.commandId, event.traceId, event.eventId]
      .some((value) => value?.toLowerCase().includes(needle))).slice(0, 100) : []
  useEffect(() => {
    if (!playing || !archive || bounded >= last) return
    const expected = archive.entries[bounded + 1].elapsedMs - archive.entries[bounded].elapsedMs
    const timer = setTimeout(() => setIndex(bounded + 1), Math.max(16, expected / speed))
    return () => clearTimeout(timer)
  }, [playing, bounded, last, archive, speed])
  function seek(to: number) {
    play(false)
    setIndex(to)
  }
  const playbackUnavailable = () => !archive || last < 0 || running ? 'Open a completed observation recording.' : undefined
  useActionGroup({
    focused: (element) => element === replayArea.current || element === replaySlider.current,
    focus: () => replayArea.current?.focus(),
    handlers: {
      'replay.toggle': { unavailable: playbackUnavailable, run: () => {
        if (bounded >= last) setIndex(0)
        play(!playing || bounded >= last)
      } },
      'replay.seek.previous': { unavailable: playbackUnavailable, run: ({ shiftKey }) => seek(Math.max(0, bounded - (shiftKey ? 10 : 1))) },
      'replay.seek.next': { unavailable: playbackUnavailable, run: ({ shiftKey }) => seek(Math.min(last, bounded + (shiftKey ? 10 : 1))) },
    },
  })
  return <section ref={replayArea} tabIndex={0} className="replay" aria-label="Observation Replay">
    <div className="play-controls">
      {running ? <button onClick={() => { finishRecording(); seek(0) }}>Stop recording</button> :
        <button className="primary" disabled={!canRecord || importing} onClick={() => {
          seek(0)
          select('')
          setFilter('')
          setError('')
          startRecording(connection, space, aggregate, observerScope === includedObserverScope ? observed : undefined, includeCamera)
        }}>{aggregate ? 'Record aggregates' : 'Record viewport'}</button>}
      {!running && <label className="replay-observer-scope">
        <input type="checkbox" checked={includeCamera} onChange={(event) => setIncludedCameraScope(event.currentTarget.checked ? cameraScope : '')} />
        Include map camera
      </label>}
      {observed && !running && <label className="replay-observer-scope">
        <input type="checkbox" checked={observerScope === includedObserverScope} onChange={(event) => setIncludedObserverScope(event.currentTarget.checked ? observerScope : '')} />
        Include {observed.kind === 'player' ? 'Player' : 'Debug'} Observer #{observed.id} events
      </label>}
      {!canRecord && <span>{aggregate ? 'Waiting for current aggregate coverage.' : 'Recording is available for viewports up to 1,024 entities.'}</span>}
      {archive && last >= 0 && <>
        <button disabled={running} onClick={() => invokeAction('replay.toggle')}
          title={actionHint('replay.toggle', keymap)}>{playing && bounded < last ? 'Pause replay' : 'Play recording'}</button>
        <label>Playback speed <select value={speed} disabled={running} onChange={(event) => setSpeed(Number(event.currentTarget.value))}>
          {[0.25, 0.5, 1, 2, 4].map((rate) => <option key={rate} value={rate}>{rate}×</option>)}
        </select></label>
        <input ref={replaySlider} type="range" aria-label="Replay position" disabled={running}
          title={[actionHint('replay.seek.previous', keymap), actionHint('replay.seek.next', keymap)].join(' · ')}
          min="0" max={last} value={bounded} onChange={(event) => seek(Number(event.currentTarget.value))} />
        <button disabled={running} onClick={() => void exportRecording(archive).catch((err: Error) => setError(err.message))}>Export recording</button>
        <span>{archive.entries.length} recorded frames</span>
        {running && observerEventCount > 0 && <span>{observerEventCount} recorded Observer events</span>}
      </>}
      <label className="import-recording">Import JSON<input type="file" accept="application/json,.json" disabled={running}
        onChange={(event) => {
          const file = event.currentTarget.files?.[0]
          event.currentTarget.value = ''
          if (!file) return
          seek(0)
          select('')
          setFilter('')
          setError('')
          importRequest.current?.abort()
          const controller = new AbortController()
          importRequest.current = controller
          setImporting(true)
          void importRecording(file, displayScope, controller.signal).catch((err: Error) => {
            if (!controller.signal.aborted) setError(err.message)
          }).finally(() => {
            if (importRequest.current !== controller) return
            importRequest.current = undefined
            if (!controller.signal.aborted) setImporting(false)
          })
        }} /></label>
    </div>
    {connection.studioMode !== 'production' && <SavedRecordings archive={archive && last >= 0 ? archive : undefined}
      disabled={running || importing} onOpen={(next) => {
        if (importRequest.current || useRecording.getState().running) throw new Error('Finish the current recording operation before opening a saved recording.')
        seek(0)
        select('')
        setFilter('')
        setError('')
        showRecording(next)
      }} />}
    {importing && <p className="module-empty" role="status">Checking recording integrity…</p>}
    {error && <p className="module-empty warning" role="alert">{error}</p>}
    {reason && <p className="module-empty">{reason}</p>}
    {(frame || tiles || player) && archive && <div className="replay-frame">
      <RecordedMap snapshot={frame?.snapshot} player={player?.sample} tiles={tiles} space={archive.space} selected={selected} camera={camera} observer={observer} />
      <div>
        <b>{player ? 'Recorded actual Player AOI' : tiles ? 'Recorded aggregate sample' : 'Recorded sample'}</b>
        {player && <>
          <p>Player #{player.sample.actor} · {player.sample.visible.length} actual members · Sample {player.sample.sequence}</p>
          <p>Enter {player.sample.entered.length} · Leave {player.sample.left.length}{player.gap && ' · Sample gap'}</p>
          {player.sample.aoi && <p>Configuration revision {player.sample.aoi.revision} · Entry radius {player.sample.radius}</p>}
        </>}
        {camera && <p data-testid="recorded-camera-bounds">Recorded camera ·
          {' ['}{camera.Min.X.toPrecision(8)}, {camera.Min.Y.toPrecision(8)}] → [{camera.Max.X.toPrecision(8)}, {camera.Max.Y.toPrecision(8)}]
        </p>}
        {observer && <p data-testid="recorded-observer-area">
          Recorded {observer.kind === 'debug' ? 'Debug' : 'Player'} AOI #{observer.id} · Revision {observer.revision} ·
          {observer.source && ' ' + observer.source.id + ' ·'}
          {' '}{observer.shape === 'circle' ? 'Circle · radius ' + observer.radius : 'Rectangle · ' + observer.width + ' × ' + observer.height}
          {' · '}{observer.enabled ? 'Exit margin ' + observer.hysteresis : 'Disabled'}
        </p>}
        {observer?.members && <details>
          <summary data-testid="recorded-observer-members">Recorded members {observer.members.length}</summary>
          <p>{observer.members.length ? observer.members.map((id) => '#' + id).join(', ') : 'No members'}</p>
        </details>}
        <p>{archive.worldId} · {archive.space.id} · {new Date((player?.sample ?? tiles ?? frame?.snapshot)?.sampledAt ?? archive.startedAt).toLocaleTimeString()}</p>
        {tiles ? <p data-testid="recorded-tile-coverage">LOD {tiles.level} · {tiles.tiles.length} tiles · {tiles.coverage} coverage · {tiles.consistency}
          {' · '}{tiles.consistency === 'worker-publication' ? 'Worker projection: ' + (tiles.projectedCount ?? '0') + ' projected entities' :
            (tiles.authorityNode ? 'Authority ' + tiles.authorityNode + ' total: ' : tiles.population ? tileMoverLabels[tiles.population] + ': ' : tiles.entityKind ? tiles.entityKind + ' total: ' : tiles.coverage === 'complete' ? 'Space total: ' : 'Known total: ') +
            tiles.logicalCount + ' logical entities'}
          {!!tiles.missingWorkers?.length && ' · Missing Workers: ' + tiles.missingWorkers.join(', ')}</p> :
          frame && <p>{frame.snapshot.entities.length} loaded entities{frame.partial && ' · Partial viewport'}</p>}
        <p>{archive.runtimeVersion && 'Runtime ' + archive.runtimeVersion + ' · '}{archive.profile && <>{archive.profile}{archive.profileVersion && ' ' + archive.profileVersion} · </>}
          {state.integrity === 'legacy' ? 'Legacy recording' : state.integrity === 'verified' ? 'Integrity verified' : 'Local capture'}</p>
        {frame && <label>Recorded entity <select value={actor?.id ?? ''} onChange={(event) => select(event.currentTarget.value)}>
          <option value="">Select entity</option>
          {frame.snapshot.entities.map((entity) => <option key={entity.id} value={entity.id}>#{entity.id} {entity.kind}</option>)}
        </select></label>}
        {actor && <p>Authority {actor.authorityWorker ?? actor.authorityCell} · Epoch {actor.epoch}</p>}
        {gaps.size > 0 && <p className="warning">Recorded coverage gaps · {[...gaps].join(', ')}</p>}
        {events.filter((row) => row.index === bounded).slice(-32).map(({ event, baseline }) => <details key={event.eventId}>
          <summary>{event.type} {event.entityId && '#' + event.entityId} · {event.eventOrigin ?? 'Recorded event'}{baseline && ' · Initial window'}</summary>
          {event.type === 'observer.configuration.changed' && <ObserverConfigurationChange event={event}
            defaults={event.payload && typeof event.payload === 'object' && 'scope' in event.payload &&
              event.payload.scope === 'player_projection' ? 'Profile defaults' : 'Creation defaults'} />}
          {event.traceId && <p>Trace reference {event.traceId}{event.spanId && ' · Span ' + event.spanId}</p>}
          <pre>{JSON.stringify(event.payload, null, 2)}</pre>
        </details>)}
        {metrics?.kind === 'metrics' && <details>
          <summary>Recorded metrics</summary>
          <table aria-label="Recorded metric samples">
            <thead><tr><th>Metric</th><th>Source</th><th>Value</th><th>Sample time</th></tr></thead>
            <tbody>{metrics.metrics.map((metric) => <tr key={metric.scope + ':' + metric.name}>
              <th>{metric.name}</th><td>{metric.scope} · {metric.source}</td><td>{metric.value} {metric.unit}</td><td>{metric.sampledAt}</td>
            </tr>)}</tbody>
          </table>
        </details>}
        <label>Find recorded events <input type="search" value={filter} onChange={(event) => setFilter(event.currentTarget.value)} /></label>
        {filter.trim() && (matches.length ? <ul aria-label="Recorded event matches">{matches.map(({ event, index }) => <li key={index + ':' + event.eventId}>
          <button onClick={() => { seek(index); select(event.entityId ?? '') }}>{event.type} {event.entityId && '#' + event.entityId}</button>
        </li>)}</ul> : <p>No matching recorded events.</p>)}
      </div>
    </div>}
    {!frame && !tiles && !running && !importing && !error && <p className="module-empty">Capture a live viewport or open an observation recording.</p>}
  </section>
}
