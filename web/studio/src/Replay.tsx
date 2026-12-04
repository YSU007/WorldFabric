import { useEffect, useMemo, useRef, useState } from 'react'
import { SimulationReplay } from './SimulationReplay'
import { exportRecording, finishRecording, importRecording, replayScope, showRecording, startRecording, useRecording } from './recording'
import { SavedRecordings } from './SavedRecordings'
import { listRecordedEvents, sampleAt, telemetryAt } from './recordingArchive'
import type { Connected, Snapshot, Space } from './protocol'

function RecordedMap({ snapshot, space, selected }: { snapshot: Snapshot; space: Space; selected: string }) {
  const ref = useRef<HTMLCanvasElement>(null)
  useEffect(() => {
    const canvas = ref.current
    const ctx = canvas?.getContext('2d')
    if (!canvas || !ctx) return
    const bounds = space.bounds
    const dx = bounds.Max.X - bounds.Min.X, dy = bounds.Max.Y - bounds.Min.Y
    const scale = Math.min((canvas.width - 16) / dx, (canvas.height - 16) / dy)
    const ox = (canvas.width - dx * scale) / 2, oy = (canvas.height - dy * scale) / 2
    const x = (value: number) => ox + (value - bounds.Min.X) * scale
    const y = (value: number) => oy + (bounds.Max.Y - value) * scale
    ctx.clearRect(0, 0, canvas.width, canvas.height)
    ctx.fillStyle = '#15242d'
    ctx.strokeStyle = '#446271'
    for (const cell of space.cells) {
      const b = cell.bounds
      const rect = [x(b.Min.X), y(b.Max.Y), (b.Max.X - b.Min.X) * scale, (b.Max.Y - b.Min.Y) * scale] as const
      ctx.fillRect(...rect)
      ctx.strokeRect(...rect)
    }
    for (const entity of snapshot.entities) {
      ctx.fillStyle = entity.id === selected ? '#ffdb81' : '#72decb'
      const size = entity.id === selected ? 8 : 4
      ctx.fillRect(x(entity.position.X) - size / 2, y(entity.position.Y) - size / 2, size, size)
    }
  }, [snapshot, space, selected])
  return <canvas ref={ref} aria-label="Recorded viewport map" width={286} height={160} />
}

export function Replay({ connection, space, canRecord }: { connection: Connected; space: Space; canRecord: boolean }) {
  const [simulation, setSimulation] = useState(false)
  const enabled = connection.studioMode === 'sandbox'
  return <>
    {enabled && <div className="play-controls" aria-label="Replay mode">
      <button aria-pressed={!simulation} onClick={() => setSimulation(false)}>Observation playback</button>
      <button aria-pressed={simulation} onClick={() => setSimulation(true)}>Simulation re-execution</button>
    </div>}
    {simulation && enabled ? <SimulationReplay /> : <ObservationReplay connection={connection} space={space} canRecord={canRecord} />}
  </>
}

function ObservationReplay({ connection, space, canRecord }: { connection: Connected; space: Space; canRecord: boolean }) {
  const state = useRecording()
  const displayScope = replayScope(connection, space)
  const visible = displayScope === state.displayScope
  const archive = visible ? state.archive : null
  const running = visible && state.running
  const reason = visible ? state.reason : ''
  const importRequest = useRef<AbortController | undefined>(undefined)
  useEffect(() => () => importRequest.current?.abort(), [displayScope])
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
  const actor = frame?.snapshot.entities.find((entity) => entity.id === selected)
  const events = useMemo(() => archive && !running ? listRecordedEvents(archive) : [], [archive, running])
  const telemetry = useMemo(() => archive && !running ? telemetryAt(archive, bounded) : [], [archive, bounded, running])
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
  return <section className="replay" aria-label="Observation Replay">
    <div className="play-controls">
      {running ? <button onClick={() => { finishRecording(); seek(0) }}>Stop recording</button> :
        <button className="primary" disabled={!canRecord || importing} onClick={() => {
          seek(0)
          select('')
          setFilter('')
          setError('')
          startRecording(connection, space)
        }}>Record viewport</button>}
      {!canRecord && <span>Recording is available for viewports up to 1,024 entities.</span>}
      {archive && last >= 0 && <>
        <button disabled={running} onClick={() => {
          if (bounded >= last) setIndex(0)
          play(!playing || bounded >= last)
        }}>{playing && bounded < last ? 'Pause replay' : 'Play recording'}</button>
        <label>Playback speed <select value={speed} disabled={running} onChange={(event) => setSpeed(Number(event.currentTarget.value))}>
          {[0.25, 0.5, 1, 2, 4].map((rate) => <option key={rate} value={rate}>{rate}×</option>)}
        </select></label>
        <input type="range" aria-label="Replay position" disabled={running}
          min="0" max={last} value={bounded} onChange={(event) => seek(Number(event.currentTarget.value))} />
        <button disabled={running} onClick={() => void exportRecording(archive).catch((err: Error) => setError(err.message))}>Export recording</button>
        <span>{archive.entries.length} recorded frames</span>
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
    {frame && archive && <div className="replay-frame">
      <RecordedMap snapshot={frame.snapshot} space={archive.space} selected={selected} />
      <div>
        <b>Recorded sample</b>
        <p>{frame.snapshot.worldId} · {frame.snapshot.spaceId} · {new Date(frame.snapshot.sampledAt).toLocaleTimeString()}</p>
        <p>{frame.snapshot.entities.length} loaded entities{frame.partial && ' · Partial viewport'}</p>
        <p>{archive.runtimeVersion && 'Runtime ' + archive.runtimeVersion + ' · '}{archive.profile && <>{archive.profile}{archive.profileVersion && ' ' + archive.profileVersion} · </>}
          {state.integrity === 'legacy' ? 'Legacy recording' : state.integrity === 'verified' ? 'Integrity verified' : 'Local capture'}</p>
        <label>Recorded entity <select value={actor?.id ?? ''} onChange={(event) => select(event.currentTarget.value)}>
          <option value="">Select entity</option>
          {frame.snapshot.entities.map((entity) => <option key={entity.id} value={entity.id}>#{entity.id} {entity.kind}</option>)}
        </select></label>
        {actor && <p>Authority {actor.authorityWorker ?? actor.authorityCell} · Epoch {actor.epoch}</p>}
        {gaps.size > 0 && <p className="warning">Recorded coverage gaps · {[...gaps].join(', ')}</p>}
        {events.filter((row) => row.index === bounded).slice(-32).map(({ event, baseline }) => <details key={event.eventId}>
          <summary>{event.type} {event.entityId && '#' + event.entityId} · {event.eventOrigin ?? 'Recorded event'}{baseline && ' · Initial window'}</summary>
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
    {!frame && !running && !importing && !error && <p className="module-empty">Capture a live viewport or open an observation recording.</p>}
  </section>
}
