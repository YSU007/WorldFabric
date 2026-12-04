import { useEffect, useRef, useState, type FormEvent } from 'react'
import { z } from 'zod'
import { nodeAdmissionTargetSchema } from './NodeAdmission'
import { APIError, request } from './protocol'

const receiptSchema = z.object({
  instanceId: z.string(), worldId: z.string(), spaceId: z.string(), requestId: z.string(), outcome: z.literal('retired'),
  workerId: nodeAdmissionTargetSchema.shape.workerId, cellId: z.string().min(1).max(256), zone: z.string().max(256).optional(),
})

export function NodeRetirement({ query, onComplete }: { query: string; onComplete: () => void }) {
  const [worker, setWorker] = useState('')
  const [review, setReview] = useState<{ workerId: string; requestId: string }>()
  const [confirmation, setConfirmation] = useState('')
  const [result, setResult] = useState<z.infer<typeof receiptSchema>>()
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const active = useRef<AbortController | undefined>(undefined)
  useEffect(() => () => active.current?.abort(), [])

  function reviewWorker(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (!nodeAdmissionTargetSchema.shape.workerId.safeParse(worker).success) {
      setError('Enter a valid Worker identity.')
      return
    }
    setReview({ workerId: worker, requestId: crypto.randomUUID() })
    setConfirmation('')
    setResult(undefined)
    setError('')
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (!review || confirmation !== review.workerId || active.current) return
    const controller = new AbortController()
    active.current = controller
    setBusy(true)
    setError('')
    try {
      const receipt = await request('/admin/node-retirement?' + query, receiptSchema, {
        method: 'POST', signal: controller.signal, headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ ...review, confirmWorkerId: confirmation }),
      })
      if (controller.signal.aborted) return
      const scope = new URLSearchParams(query)
      if (receipt.worldId !== scope.get('world') || receipt.spaceId !== scope.get('space') ||
          receipt.instanceId !== scope.get('instance') || receipt.requestId !== review.requestId ||
          receipt.workerId !== review.workerId) {
        throw new Error('The Runtime receipt did not match the reviewed Worker retirement.')
      }
      setResult(receipt)
      setReview(undefined)
      setWorker('')
      onComplete()
    } catch (error) {
      if (!controller.signal.aborted) {
        setError(error instanceof APIError && error.code === 'conflict' ?
          'Retirement conflicts with the current topology or membership. Check the Worker before retrying.' :
          error instanceof Error ? error.message : 'Worker retirement outcome is unavailable.')
      }
    } finally {
      if (!controller.signal.aborted) {
        active.current = undefined
        setBusy(false)
      }
    }
  }

  return <section aria-label="Retire Worker">
    <h4>Retire Worker</h4>
    <p>Retirement permanently fences the Worker identity. The Runtime requires the Worker to be detached and have no active Cell assignment.</p>
    {!review ? <form className="admin-confirmation" onSubmit={reviewWorker}>
      <label>Worker ID to retire<input value={worker} maxLength={64} required
        onChange={(event) => setWorker(event.currentTarget.value)} /></label>
      <button type="submit">Review retirement</button>
    </form> : <form className="admin-confirmation" onSubmit={(event) => void submit(event)}>
      <label>Type {review.workerId} to confirm permanent retirement
        <input aria-label="Confirm Worker retirement" value={confirmation} maxLength={64} disabled={busy} autoComplete="off"
          onChange={(event) => setConfirmation(event.currentTarget.value)} /></label>
      <button type="submit" disabled={confirmation !== review.workerId || busy}>Confirm retirement</button>
      <button type="button" disabled={busy} onClick={() => { setReview(undefined); setError('') }}>Edit retirement</button>
    </form>}
    {result && <output role="status">Retired {result.workerId} from Cell {result.cellId}.</output>}
    {error && <p className="warning" role="alert">{error}</p>}
  </section>
}
