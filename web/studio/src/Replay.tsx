import { JSONFileInput } from './JSONFileInput'
import { moverMessages } from './i18n/recordingDetails'
import { useI18n, type MessageKey } from './i18n'
import { useEffect, useMemo, useRef, useState } from 'react'
import { SimulationReplay } from './SimulationReplay'
import { actionHint, invokeAction, useActionGroup, useKeymap } from './interaction'
import { exportRecording, finishRecording, importRecording, replayScope, showRecording, startRecording, useRecording } from './recording'
import { SavedRecordings } from './SavedRecordings'
import { ObserverConfigurationChange } from './Timeline'
import { useWorld } from './store'
import { listRecordedEvents, sampleAt, telemetryAt, tileSampleAt, type RecordedObserver } from './recordingArchive'
import { scope } from './protocol'
import type { Bounds, Connected, PlayerView, Snapshot, Space, SpatialTilePage } from './protocol'
import { intersectBounds, worldToScreen } from './camera'
import { tilePageBounds } from './spatialTileStream'
import { cellColor } from './spatialColor'

const coverageMessages = {
  complete: 'recordingDetails.completeCoverage', partial: 'recordingDetails.partialCoverage', worker: 'recordingDetails.workerCoverage',
} as const satisfies Record<SpatialTilePage['coverage'], MessageKey>

function archiveTileCount(tiles: SpatialTilePage, { t, number }: ReturnType<typeof useI18n>) {
  const count = number(BigInt(tiles.logicalCount))
  if (tiles.consistency === 'worker-publication') return t('recordingDetails.workerProjection', { count: number(BigInt(tiles.projectedCount ?? '0')) })
  if (tiles.authorityNode) return t('recordingDetails.authorityTotal', { worker: tiles.authorityNode, count })
  if (tiles.population) return t('recordingDetails.populationTotal', { population: t(moverMessages[tiles.population]), count })
  if (tiles.entityKind) return t('recordingDetails.kindTotal', { kind: tiles.entityKind, count })
  return t(tiles.coverage === 'complete' ? 'recordingDetails.spaceTotal' : 'recordingDetails.knownTotal', { count })
}

function RecordedMap({ snapshot, player, tiles, space, selected, camera, observer }: {
  snapshot?: Snapshot; player?: PlayerView; tiles?: SpatialTilePage; space: Space; selected: string; camera?: Bounds; observer?: RecordedObserver
}) {
  const { t } = useI18n()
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
  return <canvas ref={ref} aria-label={player ? t('recordings.playerMap') : tiles ? t('recordings.aggregateMap') : t('recordings.viewportMap')} width={286} height={160} />
}

type ReplayProps = {
  visible?: boolean
  library?: boolean
} & ({ connection: Connected; space: Space; canRecord: boolean; aggregate: boolean } |
  { connection?: undefined; space?: undefined; canRecord?: false; aggregate?: false })

export function Replay(props: ReplayProps) {
  const { t } = useI18n()
  const [simulation, setSimulation] = useState(false)
  const sandbox = !props.connection || props.connection.studioMode === 'sandbox'
  const reserved = Boolean(props.connection?.liveSession)
  const inspectSimulation = simulation && sandbox && !reserved
  return <>
    {sandbox && <div className="play-controls" aria-label={t('recordings.mode')}>
      <button aria-pressed={!inspectSimulation} onClick={() => setSimulation(false)}>{t('recordings.observation')}</button>
      <button aria-pressed={inspectSimulation} disabled={reserved} onClick={() => setSimulation(true)}>{t('recordings.simulation')}</button>
    </div>}
    {sandbox && reserved && <p className="status">{t('recordings.simulationReserved')}</p>}
    {inspectSimulation ? <SimulationReplay /> : <ObservationReplay {...props} />}
  </>
}

function ObservationReplay({ connection, space, canRecord, aggregate, visible: workspaceVisible = true, library = false }: ReplayProps) {
  const formatter = useI18n()
  const { t, locale, number } = formatter
  const state = useRecording()
  const displayScope = connection && space ? replayScope(connection, space) : undefined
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
  const cameraScope = connection && space ? scope(connection, space).toString() : undefined
  const includeCamera = includedCameraScope === cameraScope
  const observedPlayer = connection?.queries.includes('player-observer-events') && selectedEntity &&
    selectedEntity === connection.scenario?.actor ? selectedEntity : undefined
  const observedDebug = connection?.queries.includes('debug-observer-events') && (!debugSource || debugSource.history) && debugObserver?.id
  const selectedPlayer = useWorld((world) => world.selectedPlayerObservation)
  const recordedSource = selectedPlayer?.entity === selectedEntity ? selectedPlayer?.source : undefined
  const remotePlayer = recordedSource?.history && selectedPlayer && space?.playerObserverSources?.some(
    (source) => source.id === recordedSource.id && source.instanceId === recordedSource.instanceId)
  const observed = observedPlayer ? { kind: 'player' as const, id: observedPlayer } :
    remotePlayer ? { kind: 'player' as const, id: selectedPlayer.entity, source: recordedSource } :
    observedDebug ? { kind: 'debug' as const, id: observedDebug, source: debugSource ?? undefined } : undefined
  const observerScope = observed && connection && space ? JSON.stringify([connection.instanceId, connection.connectionId, space.id, observed.kind, observed.id, observed.source?.instanceId]) : ''
  const [index, setIndex] = useState(0)
  const [playing, play] = useState(false)
  const [speed, setSpeed] = useState(1)
  const [selected, select] = useState('')
  const [filter, setFilter] = useState('')
  const [selectedEvent, selectEvent] = useState('')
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
  const availableEntities = player?.sample.visible ?? frame?.snapshot.entities ?? []
  const selectedSample = availableEntities.find((entity) => entity.id === selected)
  const events = useMemo(() => archive && !running ? listRecordedEvents(archive) : [], [archive, running])
  const telemetry = useMemo(() => archive && !running ? telemetryAt(archive, bounded) : [], [archive, bounded, running])
  const observerEventCount = useMemo(() => running && archive ? (archive.telemetry ?? []).reduce((total, point) =>
    total + (point.kind === 'events' ? point.page.events.filter((event) => event.payload &&
      typeof event.payload === 'object' && 'scope' in event.payload &&
      (event.payload.scope === 'player_projection' || event.payload.scope === 'debug')).length : 0), 0) : 0, [archive, running])
  const metrics = telemetry.findLast((point) => point.kind === 'metrics')
  const gaps = new Set(telemetry.flatMap((point) => {
    if (point.kind === 'unavailable') return [t('recordings.sourceUnavailable', { source: point.source ?? point.channel })]
    if (point.kind === 'events') return (point.page.gap ?? []).map((gap) => `${point.page.sourceId} · ${gap}`)
    return []
  }))
  const needle = filter.trim().toLowerCase()
  const matches = needle ? events.filter(({ event }) =>
    [event.type, event.entityId, event.commandId, event.traceId, event.eventId]
      .some((value) => value?.toLowerCase().includes(needle))).slice(0, 100) : []
  const frameEvents = events.filter((row) => row.index === bounded)
  const pinnedEvent = frameEvents.find(({ event }) => event.eventId === selectedEvent)
  const recentEvents = frameEvents.filter(({ event }) => event.eventId !== selectedEvent).slice(-32)
  if (pinnedEvent) recentEvents.unshift(pinnedEvent)
  useEffect(() => {
    if (!workspaceVisible || !playing || !archive || bounded >= last) return
    const expected = archive.entries[bounded + 1].elapsedMs - archive.entries[bounded].elapsedMs
    const timer = setTimeout(() => setIndex(bounded + 1), Math.max(16, expected / speed))
    return () => clearTimeout(timer)
  }, [workspaceVisible, playing, bounded, last, archive, speed])
  function seek(to: number, eventId = '') {
    play(false)
    setIndex(to)
    selectEvent(eventId)
  }
  const playbackUnavailable = () => !workspaceVisible || !archive || last < 0 || running ? t('recordings.playbackUnavailable') : undefined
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
  return <section ref={replayArea} tabIndex={0} className="replay" aria-label={t('recordings.observationRegion')}>
    <div className="play-controls">
      {connection && space && (running ? <button onClick={() => { finishRecording(); seek(0) }}>{t('recordings.stopRecording')}</button> :
        <button className="primary" disabled={!canRecord || importing} onClick={() => {
          seek(0)
          select('')
          setFilter('')
          setError('')
          startRecording(connection, space, aggregate, observerScope === includedObserverScope ? observed : undefined, includeCamera)
        }}>{aggregate ? t('recordings.captureAggregates') : t('recordings.captureViewport')}</button>)}
      {cameraScope && !running && <label className="replay-observer-scope">
        <input type="checkbox" checked={includeCamera} onChange={(event) => setIncludedCameraScope(event.currentTarget.checked ? cameraScope : '')} />
        {t('recordings.includeCamera')}
      </label>}
      {observed && !running && <label className="replay-observer-scope">
        <input type="checkbox" checked={observerScope === includedObserverScope} onChange={(event) => setIncludedObserverScope(event.currentTarget.checked ? observerScope : '')} />
        {t('recordings.includeObserver', { kind: t(observed.kind === 'player' ? 'timeline.player' : 'timeline.debug'), id: observed.id })}
      </label>}
      {connection && !canRecord && <span>{aggregate ? t('recordings.waiting') : t('recordings.limit')}</span>}
      {archive && last >= 0 && <>
        <button disabled={running} onClick={() => invokeAction('replay.toggle')}
          title={actionHint('replay.toggle', keymap)}>{playing && bounded < last ? t('recordings.pause') : t('recordings.play')}</button>
        <label>{t('recordings.speed')} <select value={speed} disabled={running} onChange={(event) => setSpeed(Number(event.currentTarget.value))}>
          {[0.25, 0.5, 1, 2, 4].map((rate) => <option key={rate} value={rate}>{rate}×</option>)}
        </select></label>
        <input ref={replaySlider} type="range" aria-label={t('recordings.position')} disabled={running}
          title={[actionHint('replay.seek.previous', keymap), actionHint('replay.seek.next', keymap)].join(' · ')}
          min="0" max={last} value={bounded} onChange={(event) => seek(Number(event.currentTarget.value))} />
        <button disabled={running} onClick={() => void exportRecording(archive).catch((err: Error) => setError(err.message))}>{t('recordings.export')}</button>
        <span>{t('recordings.frames', { count: number(archive.entries.length) })}</span>
        {running && observerEventCount > 0 && <span>{t('recordings.events', { count: number(observerEventCount) })}</span>}
      </>}
      <JSONFileInput label={t('recordings.import')} disabled={running} onFile={(file) => {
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
      }} />
    </div>
    {connection?.studioMode !== 'production' && <SavedRecordings archive={archive && last >= 0 ? archive : undefined}
      visible={workspaceVisible} defaultOpen={library} disabled={running || importing} onOpen={(next) => {
        if (importRequest.current || useRecording.getState().running) throw new Error('Finish the current recording operation before opening a saved recording.')
        seek(0)
        select('')
        setFilter('')
        setError('')
        showRecording(next, displayScope)
      }} />}
    {importing && <p className="module-empty" role="status">{t('recordings.integrityChecking')}</p>}
    {error && <p className="module-empty warning" role="alert">{error}</p>}
    {reason && <p className="module-empty">{reason}</p>}
    {(frame || tiles || player) && archive && <div className="replay-frame">
      <RecordedMap snapshot={frame?.snapshot} player={player?.sample} tiles={tiles} space={archive.space} selected={selected} camera={camera} observer={observer} />
      <div>
        <b>{player ? t('recordings.actualPlayer') : tiles ? t('recordings.aggregate') : t('recordings.sample')}</b>
        {player && <>
          <p>{t('recordings.actor', { id: player.sample.actor, members: number(player.sample.visible.length), sequence: player.sample.sequence })}</p>
          <p>{t('recordings.playerUpdates', { entered: number(player.sample.entered.length), left: number(player.sample.left.length) })}{player.gap && ' · ' + t('recordings.gap')}</p>
          {player.sample.aoi && <p>{t('recordings.radius', { revision: player.sample.aoi.revision, radius: number(player.sample.radius) })}</p>}
        </>}
        {camera && <p data-testid="recorded-camera-bounds">{t('recordings.camera')} ·
          {' ['}{camera.Min.X.toPrecision(8)}, {camera.Min.Y.toPrecision(8)}] → [{camera.Max.X.toPrecision(8)}, {camera.Max.Y.toPrecision(8)}]
        </p>}
        {observer && <p data-testid="recorded-observer-area">
          {t('recordingDetails.recordedObserver', { kind: t(observer.kind === 'debug' ? 'recordingDetails.debugKind' : 'recordingDetails.playerKind'), id: observer.id, revision: observer.revision })}
          {' · '}{observer.source && observer.source.id + ' · '}
          {observer.shape === 'circle' ? t('recordingDetails.circleArea', { radius: number(observer.radius ?? 0) })
            : t('recordingDetails.rectangleArea', { width: number(observer.width ?? 0), height: number(observer.height ?? 0) })}
          {' · '}{observer.enabled ? t('recordingDetails.exitMargin', { margin: number(observer.hysteresis) }) : t('recordingDetails.disabledArea')}
        </p>}
        {observer?.members && <details>
          <summary data-testid="recorded-observer-members">{t('recordings.members', { count: number(observer.members.length) })}</summary>
          <p>{observer.members.length ? observer.members.map((id) => '#' + id).join(', ') : t('recordings.noMembers')}</p>
        </details>}
        <p>{archive.worldId} · {archive.space.id} · {new Date((player?.sample ?? tiles ?? frame?.snapshot)?.sampledAt ?? archive.startedAt).toLocaleTimeString(locale)}</p>
        {tiles ? <p data-testid="recorded-tile-coverage">
          {t('recordingDetails.tileCoverage', { level: tiles.level, count: number(tiles.tiles.length),
            coverage: t(coverageMessages[tiles.coverage]), consistency: tiles.consistency })}
          {' · '}{archiveTileCount(tiles, formatter)}
          {!!tiles.missingWorkers?.length && ' · ' + t('recordingDetails.missingWorkers', { workers: tiles.missingWorkers.join(', ') })}</p> :
          frame && <p>{t('recordingDetails.loadedEntities', { count: number(frame.snapshot.entities.length) })}
            {frame.partial && ' · ' + t('recordingDetails.partialViewport')}</p>}
        <p>{archive.runtimeVersion && t('recordingDetails.runtimeVersion', { version: archive.runtimeVersion }) + ' · '}{archive.profile && <>{archive.profile}{archive.profileVersion && ' ' + archive.profileVersion} · </>}
          {state.integrity === 'legacy' ? t('recordings.integrityLegacy') : state.integrity === 'verified' ? t('recordings.integrityVerified') : t('recordings.localCapture')}</p>
        {(frame || player) && <label>{t('recordings.recordedEntity')} <select value={selectedSample?.id ?? ''} onChange={(event) => select(event.currentTarget.value)}>
          <option value="">{t('recordings.selectEntity')}</option>
          {availableEntities.map((entity) => <option key={entity.id} value={entity.id}>#{entity.id} {entity.kind}</option>)}
        </select></label>}
        {selectedSample && <p>{t('recordings.entityPosition', { x: selectedSample.position.X, y: selectedSample.position.Y })}</p>}
        {actor && <p>{t('recordings.entityAuthority', { node: actor.authorityWorker ?? actor.authorityCell, epoch: actor.epoch })}</p>}
        {gaps.size > 0 && <p className="warning">{t('recordings.coverageGap', { sources: [...gaps].join(', ') })}</p>}
        {recentEvents.map(({ event, baseline }) => <details key={event.eventId}
          open={event.eventId === selectedEvent ? true : undefined}
          data-testid={event.eventId === selectedEvent ? 'selected-recorded-event' : undefined}>
          <summary>{event.type} {event.entityId && '#' + event.entityId} · {event.eventOrigin ?? t('recordings.recordedEvent')}{baseline && ' · ' + t('recordings.initialWindow')}</summary>
          {event.type === 'observer.configuration.changed' && <ObserverConfigurationChange event={event}
            defaults={event.payload && typeof event.payload === 'object' && 'scope' in event.payload &&
              event.payload.scope === 'player_projection' ? t('timeline.profileDefaults') : t('timeline.creationDefaults')} />}
          {event.traceId && <p>{t('recordings.traceRef', { id: event.traceId })}{event.spanId && ' · ' + t('recordings.spanRef', { id: event.spanId })}</p>}
          <pre>{JSON.stringify(event.payload, null, 2)}</pre>
        </details>)}
        {metrics?.kind === 'metrics' && <details>
          <summary>{t('recordings.metrics')}</summary>
          <table aria-label={t('recordings.metricSamples')}>
            <thead><tr><th>{t('profiler.metric')}</th><th>{t('profiler.source')}</th><th>{t('profiler.value')}</th><th>{t('observation.sampleTime')}</th></tr></thead>
            <tbody>{metrics.metrics.map((metric) => <tr key={metric.scope + ':' + metric.name}>
              <th>{metric.name}</th><td>{metric.scope} · {metric.source}</td><td>{metric.value} {metric.unit}</td><td>{metric.sampledAt}</td>
            </tr>)}</tbody>
          </table>
        </details>}
        <label>{t('recordings.findEvents')} <input type="search" value={filter} onChange={(event) => setFilter(event.currentTarget.value)} /></label>
        {filter.trim() && (matches.length ? <ul aria-label={t('recordings.matches')}>{matches.map(({ event, index }) => <li key={index + ':' + event.eventId}>
          <button onClick={() => { seek(index, event.eventId); select(event.entityId ?? '') }}>{event.type} {event.entityId && '#' + event.entityId}</button>
        </li>)}</ul> : <p>{t('recordings.noEvents')}</p>)}
      </div>
    </div>}
    {!frame && !tiles && !player && !running && !importing && !error && <p className="module-empty">{t(connection ? 'recordings.empty' : 'recordings.emptyOffline')}</p>}
  </section>
}
