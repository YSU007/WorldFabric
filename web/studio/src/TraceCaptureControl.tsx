import { useEffect, useRef, useState, type FormEvent } from 'react'
import { z } from 'zod'
import { request, scope, type Connected, type Space } from './protocol'

export const traceCaptureTargetSchema = z.object({
  workerId: z.string().min(1).max(64), durationSeconds: z.number().int().min(5).max(60),
})
const receiptSchema = traceCaptureTargetSchema.extend({
  instanceId: z.string(), worldId: z.string(), spaceId: z.string(), requestId: z.string(),
  outcome: z.literal('started'), startedAt: z.iso.datetime(), endsAt: z.iso.datetime(),
})
type Receipt = z.infer<typeof receiptSchema>

export function TraceCaptureControl({ connection, space, worker, onComplete }: {
  connection: Connected; space: Space; worker: string; onComplete: () => void
}) {
  const [duration, setDuration] = useState(15)
  const [confirmation, setConfirmation] = useState('')
  const [error, setError] = useState('')
  const [receipt, setReceipt] = useState<Receipt>()
  const [busy, setBusy] = useState(false)
  const [open, setOpen] = useState(false)
  const active = useRef<AbortController | undefined>(undefined)
  const retry = useRef<{ id: string; confirmation: string } | undefined>(undefined)
  useEffect(() => () => active.current?.abort(), [])
  useEffect(() => {
    if (!receipt) return
    const timer = setTimeout(() => setOpen(false), Math.max(0, Date.parse(receipt.endsAt) - Date.now()))
    return () => clearTimeout(timer)
  }, [receipt])
  const expected = worker + '/' + duration
  const confirmed = confirmation === expected && Number.isInteger(duration) && duration >= 5 && duration <= 60

  async function start(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (!confirmed || active.current || open) return
    const controller = new AbortController()
    active.current = controller
    if (!retry.current || retry.current.confirmation !== confirmation) {
      retry.current = { id: crypto.randomUUID(), confirmation }
    }
    setBusy(true)
    setError('')
    const target = { workerId: worker, durationSeconds: duration }
    try {
      const result = await request('/admin/trace-capture?' + scope(connection, space), receiptSchema, {
        method: 'POST', signal: controller.signal, headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ ...target, requestId: retry.current.id, confirm: target }),
      })
      if (controller.signal.aborted) return
      setReceipt(result)
      setOpen(Date.parse(result.endsAt) > Date.now())
      setConfirmation('')
      retry.current = undefined
    } catch (failure) {
      if (!controller.signal.aborted) setError(failure instanceof Error ? failure.message : 'Trace capture result unavailable.')
    } finally {
      if (!controller.signal.aborted) {
        active.current = undefined
        setBusy(false)
        onComplete()
      }
    }
  }

  return <section aria-label="Worker trace capture">
    <h4>Worker trace capture</h4>
    <p>Collect local traces on <strong>{worker}</strong> for a fixed interval. Captured traces expire according to the Worker’s retention policy.</p>
    <form className="admin-confirmation" onSubmit={start}>
      <label>Duration (seconds)<input type="number" min={5} max={60} required value={Number.isFinite(duration) ? duration : ''}
        disabled={busy || open} onChange={(event) => setDuration(event.currentTarget.valueAsNumber)} /></label>
      <label>Type {expected} to confirm
        <input value={confirmation} disabled={busy || open} onChange={(event) => setConfirmation(event.currentTarget.value)} autoComplete="off" />
      </label>
      <button type="submit" disabled={busy || open || !confirmed}>Start trace capture</button>
    </form>
    {error && <p className="warning" role="alert">{error}</p>}
    {receipt && <p role="status">{open ? 'Trace capture active until ' : 'Trace capture ended at '}
      <time dateTime={receipt.endsAt}>{new Date(receipt.endsAt).toLocaleTimeString()}</time>
    </p>}
  </section>
}
