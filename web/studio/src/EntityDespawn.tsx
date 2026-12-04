import { useEffect, useRef, useState, type FormEvent } from 'react'
import { z } from 'zod'
import { detailSchema, request, type Detail } from './protocol'

const positiveID = z.string().regex(/^[1-9][0-9]{0,19}$/)
  .refine((value) => value.length < 20 || value <= '18446744073709551615')
export const despawnTargetSchema = z.object({
  entityId: positiveID, workerId: z.string(), cellId: z.string(), expectedEpoch: positiveID, expectedVersion: positiveID,
})
const receiptSchema = despawnTargetSchema.extend({
  instanceId: z.string(), worldId: z.string(), spaceId: z.string(), requestId: z.string(),
  outcome: z.literal('despawned'), revision: positiveID,
})
type DespawnIntent = z.infer<typeof despawnTargetSchema> & { requestId: string }

export function EntityDespawn({ query, connectedWorker, onComplete }: {
  query: string; connectedWorker?: string; onComplete: () => void
}) {
  const [id, setID] = useState('')
  const [entity, setEntity] = useState<Detail>()
  const [intent, setIntent] = useState<DespawnIntent>()
  const [confirmation, setConfirmation] = useState('')
  const [receipt, setReceipt] = useState<z.infer<typeof receiptSchema>>()
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const active = useRef<AbortController>(undefined)
  useEffect(() => () => active.current?.abort(), [])

  const target = entity?.authorityWorker && entity.version && entity.authorityWorker === connectedWorker ? {
    entityId: entity.id, workerId: entity.authorityWorker, cellId: entity.authorityCell,
    expectedEpoch: entity.epoch, expectedVersion: entity.version,
  } : undefined
  const exact = intent ? `${intent.entityId}/${intent.workerId}/${intent.cellId}/${intent.expectedEpoch}/${intent.expectedVersion}` : ''

  async function find(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (active.current || intent || !positiveID.safeParse(id).success) return
    const controller = new AbortController()
    active.current = controller
    setBusy(true)
    setError('')
    setReceipt(undefined)
    setEntity(undefined)
    try {
      const result = await request('/entity/' + id + '?' + query, detailSchema, { signal: controller.signal })
      if (!controller.signal.aborted) setEntity(result)
    } catch (cause) {
      if (!controller.signal.aborted) setError(cause instanceof Error ? cause.message : 'Entity inspection failed.')
    } finally {
      if (!controller.signal.aborted) {
        active.current = undefined
        setBusy(false)
      }
    }
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (active.current || !intent || confirmation !== exact) return
    const controller = new AbortController()
    active.current = controller
    setBusy(true)
    setError('')
    try {
      const { requestId, ...confirmed } = intent
      const result = await request('/admin/entity-despawn?' + query, receiptSchema, {
        method: 'POST', signal: controller.signal, headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ ...confirmed, requestId, confirm: confirmed }),
      })
      if (controller.signal.aborted) return
      setReceipt(result)
      setEntity(undefined)
      setIntent(undefined)
      setConfirmation('')
    } catch (cause) {
      if (!controller.signal.aborted) setError(cause instanceof Error ? cause.message : 'The Runtime did not confirm removal.')
    } finally {
      if (!controller.signal.aborted) {
        active.current = undefined
        setBusy(false)
        onComplete()
      }
    }
  }

  return <section aria-label="Entity removal">
    <h4>Remove entity</h4>
    <form className="admin-confirmation" onSubmit={find}>
      <label>Entity ID
        <input value={id} autoComplete="off" inputMode="numeric" maxLength={20} disabled={busy || !!intent}
          onChange={(event) => { setID(event.currentTarget.value); setEntity(undefined) }} />
      </label>
      <button type="submit" disabled={busy || !!intent || !positiveID.safeParse(id).success}>Inspect removal target</button>
    </form>
    {entity && <dl className="admin-scope">
      <div><dt>Authority Worker</dt><dd>{entity.authorityWorker ?? 'Unavailable'}</dd></div>
      <div><dt>Authority Cell</dt><dd>{entity.authorityCell}</dd></div>
      <div><dt>Epoch</dt><dd>{entity.epoch}</dd></div>
      <div><dt>State version</dt><dd>{entity.version ?? 'Unavailable'}</dd></div>
    </dl>}
    {entity && !target && <p>Connect to the entity’s current authority Worker and read its current state version.</p>}
    {target && !intent && <button type="button" disabled={busy} onClick={() => {
      setIntent({ ...target, requestId: crypto.randomUUID() }); setConfirmation(''); setError('')
    }}>Prepare entity removal</button>}
    {intent && <form className="admin-confirmation" onSubmit={submit}>
      <p>The Runtime removes this entity and cancels its pending timers. Removal is permanent.</p>
      <label>Type {exact} to confirm
        <input value={confirmation} autoComplete="off" disabled={busy} onChange={(event) => setConfirmation(event.currentTarget.value)} />
      </label>
      <button type="submit" disabled={busy || confirmation !== exact}>Confirm entity removal</button>
      <button type="button" disabled={busy} onClick={() => { setIntent(undefined); setError('') }}>Close confirmation</button>
    </form>}
    {busy && <p role="status">{intent ? 'Waiting for the durable result…' : 'Reading the removal target…'}</p>}
    {error && <p className="warning" role="alert">{error}{intent && ' Retry uses the same request ID.'}</p>}
    {receipt && <p role="status">Entity #{receipt.entityId} removed at revision {receipt.revision}. Request {receipt.requestId}.</p>}
  </section>
}
