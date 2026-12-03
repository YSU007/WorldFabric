import { useEffect, useRef, useState } from 'react'
import { exportRecording, finishRecording, importRecording, startRecording, useRecording } from './recording'
import type { Connected, Snapshot, Space } from './protocol'

function RecordedMap({ snapshot, space }: { snapshot: Snapshot; space: Space }) {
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
    ctx.fillStyle = '#72decb'
    for (const e of snapshot.entities) ctx.fillRect(x(e.position.X) - 2, y(e.position.Y) - 2, 4, 4)
  }, [snapshot, space])
  return <canvas ref={ref} aria-label="Recorded viewport map" width={286} height={160} />
}

export function Replay({ connection, space }: { connection: Connected; space: Space }) {
  const { archive, running, reason } = useRecording()
  const [index, setIndex] = useState(0)
  const [playing, play] = useState(false)
  const [error, setError] = useState('')
  const frame = archive?.frames[Math.min(index, Math.max(0, archive.frames.length - 1))]
  useEffect(() => {
    if (!playing || !archive || index >= archive.frames.length - 1) return
    const current = Date.parse(archive.frames[index].snapshot.sampledAt)
    const next = Date.parse(archive.frames[index + 1].snapshot.sampledAt)
    const timer = setTimeout(() => setIndex((i) => i + 1), Math.max(30, Math.min(next - current, 4000)))
    return () => clearTimeout(timer)
  }, [playing, index, archive])
  return <section className="replay" aria-label="Observation Replay">
    <div className="play-controls">
      {running ? <button onClick={() => { finishRecording(); setIndex(0) }}>Stop recording</button> :
        <button className="primary" onClick={() => {
          play(false)
          setIndex(0)
          startRecording(connection.instanceId, connection.worldId, space)
        }}>Record viewport</button>}
      {archive && archive.frames.length > 0 && <>
        <button disabled={running} onClick={() => {
          if (index >= archive.frames.length - 1) setIndex(0)
          play(!playing || index >= archive.frames.length - 1)
        }}>{playing && index < archive.frames.length - 1 ? 'Pause replay' : 'Play recording'}</button>
        <input type="range" aria-label="Replay position" disabled={running}
          min="0" max={archive.frames.length - 1} value={Math.min(index, archive.frames.length - 1)}
          onChange={(e) => { play(false); setIndex(Number(e.currentTarget.value)) }} />
        <button disabled={running} onClick={() => exportRecording(archive)}>Export recording</button>
        <span>{archive.frames.length} recorded frames</span>
      </>}
      <label className="import-recording">Import JSON<input type="file" accept="application/json,.json" disabled={running}
        onChange={(e) => {
          const file = e.currentTarget.files?.[0]
          e.currentTarget.value = ''
          if (!file) return
          play(false)
          setIndex(0)
          setError('')
          void importRecording(file).catch((err: Error) => setError(err.message))
        }} /></label>
    </div>
    {error && <p className="module-empty warning" role="alert">{error}</p>}
    {reason && <p className="module-empty">{reason}</p>}
    {frame && archive && !running && <div className="replay-frame">
      <RecordedMap snapshot={frame.snapshot} space={archive.space} />
      <div>
        <b>Recorded sample</b>
        <p>{frame.snapshot.worldId} · {frame.snapshot.spaceId} · {new Date(frame.snapshot.sampledAt).toLocaleTimeString()}</p>
        <p>{frame.snapshot.entities.length} loaded entities</p>
        {frame.events.map((e) => <details key={e.eventId}>
          <summary>{e.type} {e.entityId && '#' + e.entityId}</summary>
          <pre>{JSON.stringify(e.payload, null, 2)}</pre>
        </details>)}
      </div>
    </div>}
    {!frame && !error && <p className="module-empty">Capture a live viewport or open an observation recording.</p>}
  </section>
}
