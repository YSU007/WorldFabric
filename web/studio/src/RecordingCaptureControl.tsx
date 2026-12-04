import { useEffect, useRef, useState, type FormEvent } from 'react'
import { z } from 'zod'
import { request, scope, vec, type Connected, type Space } from './protocol'
import { replayScope, showRecording } from './recording'
import { readRecording } from './recordingArchive'

export const recordingTargetSchema = z.object({
  workerId: z.string().min(1).max(64), bounds: z.object({ Min: vec, Max: vec }),
  frames: z.number().int().min(2).max(6), intervalMillis: z.number().int().min(250).max(400),
})
const receiptSchema = recordingTargetSchema.extend({
  instanceId: z.string(), worldId: z.string(), spaceId: z.string(), requestId: z.string(), archive: z.unknown(),
})
const intervalMillis = 250

export function RecordingCaptureControl({ connection, space, worker, onReplay }: {
  connection: Connected; space: Space; worker: string; onReplay: () => void
}) {
  const [viewport, setViewport] = useState('')
  const [frames, setFrames] = useState(4)
  const [confirmation, setConfirmation] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const active = useRef<AbortController | undefined>(undefined)
  useEffect(() => () => active.current?.abort(), [])

  const fields = viewport.split(',').map((field) => field.trim())
  const [minX, minY, maxX, maxY] = fields.map(Number)
  const inBounds = fields.length === 4 && fields.every(Boolean) && fields.map(Number).every(Number.isFinite) &&
    minX < maxX && minY < maxY && minX >= space.bounds.Min.X && minY >= space.bounds.Min.Y &&
    maxX <= space.bounds.Max.X && maxY <= space.bounds.Max.Y
  const expected = worker + '/' + fields.join(',') + '/' + frames
  const confirmed = inBounds && Number.isInteger(frames) && frames >= 2 && frames <= 6 && confirmation === expected

  async function capture(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (!confirmed || active.current) return
    const controller = new AbortController()
    active.current = controller
    setBusy(true)
    setError('')
    const target = { workerId: worker, bounds: { Min: { X: minX, Y: minY }, Max: { X: maxX, Y: maxY } }, frames, intervalMillis }
    const requestId = crypto.randomUUID()
    try {
      const result = await request('/admin/recording-capture?' + scope(connection, space), receiptSchema, {
        method: 'POST', signal: controller.signal, headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ ...target, requestId, confirm: target }),
      })
      const inspected = await readRecording(JSON.stringify(result.archive))
      const archive = inspected.archive
      if (controller.signal.aborted) return
      if (inspected.integrity !== 'verified' || result.requestId !== requestId || result.workerId !== worker ||
          result.instanceId !== connection.instanceId || result.worldId !== connection.worldId || result.spaceId !== space.id ||
          archive.instanceId !== result.instanceId || archive.worldId !== result.worldId || archive.space.id !== result.spaceId ||
          archive.entries.length !== frames) {
        throw new Error('Recording does not match the confirmed target.')
      }
      showRecording(inspected, replayScope(connection, space))
      onReplay()
    } catch (failure) {
      if (!controller.signal.aborted) setError(failure instanceof Error ? failure.message : 'Observation recording unavailable.')
    } finally {
      if (active.current === controller) {
        active.current = undefined
        if (!controller.signal.aborted) setBusy(false)
      }
    }
  }

  return <section aria-label="Worker observation recording">
    <h4>Worker observation recording</h4>
    <p>Capture the published viewport on <strong>{worker}</strong>. Samples are 250 ms apart. The archive opens in Replay.</p>
    <form className="admin-confirmation" onSubmit={capture}>
      <label>Viewport bounds
        <input value={viewport} placeholder="minX,minY,maxX,maxY" onChange={(event) => setViewport(event.currentTarget.value)} disabled={busy} />
      </label>
      <label>Frames<input type="number" min={2} max={6} required value={Number.isFinite(frames) ? frames : ''}
        onChange={(event) => setFrames(event.currentTarget.valueAsNumber)} disabled={busy} /></label>
      {inBounds && <label>Type {expected} to confirm
        <input value={confirmation} onChange={(event) => setConfirmation(event.currentTarget.value)} autoComplete="off" disabled={busy} />
      </label>}
      <button type="submit" disabled={!confirmed || busy}>Capture observation</button>
      {busy && <button type="button" onClick={() => { active.current?.abort(); active.current = undefined; setBusy(false) }}>
        Cancel capture
      </button>}
    </form>
    {busy && <p role="status">Recording the Worker viewport…</p>}
    {error && <p className="warning" role="alert">{error}</p>}
  </section>
}
