import { StudioError } from './i18n/StudioError'
import { useI18n } from './i18n'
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
  const { t } = useI18n()
  const [id, setID] = useState('')
  const [entity, setEntity] = useState<Detail>()
  const [intent, setIntent] = useState<DespawnIntent>()
  const [confirmation, setConfirmation] = useState('')
  const [receipt, setReceipt] = useState<z.infer<typeof receiptSchema>>()
  const [error, setError] = useState<unknown>()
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
    setError(undefined)
    setReceipt(undefined)
    setEntity(undefined)
    try {
      const result = await request('/entity/' + id + '?' + query, detailSchema, { signal: controller.signal })
      if (!controller.signal.aborted) setEntity(result)
    } catch (cause) {
      if (!controller.signal.aborted) setError(cause)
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
    setError(undefined)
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
      if (!controller.signal.aborted) setError(cause)
    } finally {
      if (!controller.signal.aborted) {
        active.current = undefined
        setBusy(false)
        onComplete()
      }
    }
  }

  return <section aria-label={t('despawn.title')}>
    <h4>{t('despawn.heading')}</h4>
    <form className="admin-confirmation" onSubmit={find}>
      <label>{t('inspector.id')}
        <input value={id} autoComplete="off" inputMode="numeric" maxLength={20} disabled={busy || !!intent}
          onChange={(event) => { setID(event.currentTarget.value); setEntity(undefined) }} />
      </label>
      <button type="submit" disabled={busy || !!intent || !positiveID.safeParse(id).success}>{t('despawn.inspect')}</button>
    </form>
    {entity && <dl className="admin-scope">
      <div><dt>{t('despawn.authorityWorker')}</dt><dd>{entity.authorityWorker ?? t('common.unavailable')}</dd></div>
      <div><dt>{t('offload.authorityCell')}</dt><dd>{entity.authorityCell}</dd></div>
      <div><dt>{t('offload.epoch')}</dt><dd>{entity.epoch}</dd></div>
      <div><dt>{t('despawn.stateVersion')}</dt><dd>{entity.version ?? t('common.unavailable')}</dd></div>
    </dl>}
    {entity && !target && <p>{t('despawn.connectTarget')}</p>}
    {target && !intent && <button type="button" disabled={busy} onClick={() => {
      setIntent({ ...target, requestId: crypto.randomUUID() }); setConfirmation(''); setError(undefined)
    }}>{t('despawn.review')}</button>}
    {intent && <form className="admin-confirmation" onSubmit={submit}>
      <p>{t('despawn.impact')}</p>
      <label>{t('admin.confirmInput', { id: exact })}
        <input value={confirmation} autoComplete="off" disabled={busy} onChange={(event) => setConfirmation(event.currentTarget.value)} />
      </label>
      <button type="submit" disabled={busy || confirmation !== exact}>{t('despawn.confirm')}</button>
      <button type="button" disabled={busy} onClick={() => { setIntent(undefined); setError(undefined) }}>{t('admin.closeConfirm')}</button>
    </form>}
    {busy && <p role="status">{t(intent ? 'offload.waiting' : 'despawn.reading')}</p>}
    {Boolean(error) && <StudioError reason={error} notice={intent ? 'despawn.retry' : undefined} />}
    {receipt && <p role="status">{t('despawn.result', { id: receipt.entityId, revision: receipt.revision, request: receipt.requestId })}</p>}
  </section>
}
