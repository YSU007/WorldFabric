import { useEffect, useRef, useState, type FormEvent } from 'react'
import { z } from 'zod'
import { request, topologyReportSchema, type Bounds, type TopologyReport } from './protocol'

export const drainTargetSchema = z.object({
  expectedVersion: z.string().regex(/^[1-9][0-9]{0,19}$/),
  sourceWorker: z.string(), sourceCell: z.string(), targetWorker: z.string(), targetCell: z.string(),
})
const drainReceiptSchema = drainTargetSchema.extend({
  instanceId: z.string(), worldId: z.string(), spaceId: z.string(),
  requestId: z.string(), changeId: z.string(), outcome: z.literal('drained'), topologyVersion: z.string(),
})
type DrainIntent = z.infer<typeof drainTargetSchema> & { requestId: string }
type DrainReceipt = z.infer<typeof drainReceiptSchema>

function sharesCompleteEdge(source: Bounds, target: Bounds) {
  return (source.Min.Y === target.Min.Y && source.Max.Y === target.Max.Y &&
      (source.Max.X === target.Min.X || target.Max.X === source.Min.X)) ||
    (source.Min.X === target.Min.X && source.Max.X === target.Max.X &&
      (source.Max.Y === target.Min.Y || target.Max.Y === source.Min.Y))
}

export function NodeDrain({ query, onComplete, onEvents }: {
  query: string
  onComplete: () => void
  onEvents?: (changeId: string) => void
}) {
  const [topology, setTopology] = useState<TopologyReport>()
  const [error, setError] = useState('')
  const [source, setSource] = useState('')
  const [target, setTarget] = useState('')
  const [intent, setIntent] = useState<DrainIntent>()
  const [confirmation, setConfirmation] = useState('')
  const [receipt, setReceipt] = useState<DrainReceipt>()
  const [refresh, reload] = useState(0)
  const [busy, setBusy] = useState(false)
  const active = useRef<AbortController>(undefined)
  useEffect(() => () => active.current?.abort(), [])

  useEffect(() => {
    const controller = new AbortController()
    request('/topology?' + query, topologyReportSchema, { signal: controller.signal }).then((result) => {
      if (controller.signal.aborted) return
      if (result.assignmentSource === 'durable') {
        setTopology(result)
      } else {
        setTopology(undefined)
        setError('Current durable topology is unavailable.')
      }
    }).catch((err: unknown) => {
      if (!controller.signal.aborted) {
        setTopology(undefined)
        setError(err instanceof Error ? err.message : 'Current durable topology is unavailable.')
      }
    })
    return () => controller.abort()
  }, [query, refresh])

  const from = topology?.cells.find((cell) => cell.id === source)
  const destinations = from ? topology?.cells.filter((cell) => cell.worker !== from.worker && sharesCompleteEdge(from.bounds, cell.bounds)) ?? [] : []
  const to = destinations.find((cell) => cell.id === target)
  const confirmText = intent ? `${intent.expectedVersion}/${intent.sourceWorker}/${intent.sourceCell}/${intent.targetWorker}/${intent.targetCell}` : ''

  function review() {
    if (!topology || !from || !to || intent) return
    setError('')
    setReceipt(undefined)
    setConfirmation('')
    setIntent({
      requestId: crypto.randomUUID(), expectedVersion: topology.topologyVersion,
      sourceWorker: from.worker, sourceCell: from.id, targetWorker: to.worker, targetCell: to.id,
    })
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (!intent || confirmation !== confirmText || active.current) return
    const controller = new AbortController()
    active.current = controller
    setBusy(true)
    setError('')
    const { requestId, ...confirmed } = intent
    try {
      const result = await request('/admin/node-drain?' + query, drainReceiptSchema, {
        method: 'POST', signal: controller.signal, headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ ...confirmed, requestId, confirm: confirmed }),
      })
      if (controller.signal.aborted) return
      setReceipt(result)
      setIntent(undefined)
      setConfirmation('')
      setSource('')
      setTarget('')
      reload((revision) => revision + 1)
      onComplete()
    } catch (err) {
      if (!controller.signal.aborted) setError(err instanceof Error ? err.message : 'The Runtime has not confirmed the drain.')
    } finally {
      if (!controller.signal.aborted) {
        active.current = undefined
        setBusy(false)
      }
    }
  }

  return <section aria-label="Worker maintenance">
    <h4>Worker drain</h4>
    {!topology && !error && <p role="status">Reading durable topology…</p>}
    {topology && topology.cells.length < 2 && <p>No adjacent Cell can take over this Worker.</p>}
    {topology && topology.cells.length >= 2 && <div className="admin-confirmation">
      <label>Source Cell
        <select value={source} disabled={busy || !!intent} onChange={(event) => {
          setSource(event.currentTarget.value)
          setTarget('')
        }}>
          <option value="">Select source</option>
          {topology.cells.map((cell) => <option key={cell.id} value={cell.id}>{cell.id} · {cell.worker}</option>)}
        </select>
      </label>
      <label>Destination Cell
        <select value={target} disabled={!from || busy || !!intent} onChange={(event) => setTarget(event.currentTarget.value)}>
          <option value="">Select neighboring Cell</option>
          {destinations.map((cell) => <option key={cell.id} value={cell.id}>{cell.id} · {cell.worker}</option>)}
        </select>
      </label>
      <button type="button" disabled={!to || !!intent || busy} onClick={review}>Review drain</button>
    </div>}
    {intent && <form className="admin-confirmation" onSubmit={submit}>
      <p>Retire {intent.sourceCell} on {intent.sourceWorker} into {intent.targetCell} on {intent.targetWorker}. The affected Cells can be temporarily unavailable during the merge. The source process stays running.</p>
      <label>Type {confirmText} to confirm
        <input aria-label="Drain confirmation" value={confirmation} autoComplete="off"
          disabled={busy} onChange={(event) => setConfirmation(event.currentTarget.value)} />
      </label>
      <button type="submit" disabled={confirmation !== confirmText || busy}>Confirm drain</button>
      <button type="button" disabled={busy} onClick={() => { setIntent(undefined); setError(''); reload((version) => version + 1) }}>Close confirmation</button>
    </form>}
    {error && <p role="alert" className="warning">{error}</p>}
    {receipt && <>
      <p role="status">Drained {receipt.sourceWorker}/{receipt.sourceCell} into {receipt.targetWorker}/{receipt.targetCell} at topology version {receipt.topologyVersion}.</p>
      {onEvents && <button type="button" onClick={() => onEvents(receipt.changeId)}>View drain event</button>}
    </>}
  </section>
}
