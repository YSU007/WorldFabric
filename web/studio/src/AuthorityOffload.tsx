import { StudioError } from './i18n/StudioError'
import { useI18n } from './i18n'
import { useEffect, useRef, useState, type FormEvent } from 'react'
import { z } from 'zod'
import { detailSchema, request, type Detail, type Space } from './protocol'

const positiveDecimal = z.string().regex(/^[1-9][0-9]{0,19}$/).refine((value) => value.length < 20 || value <= '18446744073709551615')
export const offloadTargetSchema = z.object({
  entityId: positiveDecimal,
  sourceEpoch: positiveDecimal,
  targetWorker: z.string(),
  targetCell: z.string(),
})
type OffloadTarget = z.infer<typeof offloadTargetSchema>
type OffloadIntent = OffloadTarget & { migrationId: string }
const receiptSchema = offloadTargetSchema.extend({
  instanceId: z.string(), worldId: z.string(), spaceId: z.string(), migrationId: z.string(),
  runtimeMigrationId: z.string(), outcome: z.enum(['committed', 'aborted']), targetEpoch: positiveDecimal.optional(),
  revision: positiveDecimal,
})
type OffloadReceipt = z.infer<typeof receiptSchema>

export function AuthorityOffload({ query, space, onComplete, onEvents }: {
  query: string
  space: Space
  onComplete: () => void
  onEvents?: (id: string) => void
}) {
  const { t } = useI18n()
  const [entityId, setEntityId] = useState('')
  const [entity, setEntity] = useState<Detail>()
  const [destination, setDestination] = useState('')
  const [intent, setIntent] = useState<OffloadIntent>()
  const [confirmation, setConfirmation] = useState('')
  const [receipt, setReceipt] = useState<OffloadReceipt>()
  const [error, setError] = useState<unknown>()
  const [busy, setBusy] = useState(false)
  const active = useRef<AbortController>(undefined)
  useEffect(() => () => active.current?.abort(), [])

  const destinations = space.cells.filter((cell) => cell.worker && cell.worker !== entity?.authorityWorker)
  const candidate = destinations.find((cell) => cell.id === destination)
  const confirmationText = intent ? `${intent.entityId} ${intent.sourceEpoch} ${intent.targetWorker}/${intent.targetCell}` : ''

  async function find(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (active.current || !positiveDecimal.safeParse(entityId).success) return
    const controller = new AbortController()
    active.current = controller
    setBusy(true)
    setEntity(undefined)
    setDestination('')
    setReceipt(undefined)
    setError(undefined)
    try {
      const next = await request('/entity/' + entityId + '?' + query, detailSchema, { signal: controller.signal })
      if (!controller.signal.aborted) setEntity(next)
    } catch (cause) {
      if (!controller.signal.aborted) setError(cause)
    } finally {
      if (!controller.signal.aborted) {
        active.current = undefined
        setBusy(false)
      }
    }
  }

  function prepare() {
    if (!entity?.authorityWorker || !candidate?.worker || active.current) return
    setIntent({
      migrationId: crypto.randomUUID(), entityId: entity.id, sourceEpoch: entity.epoch,
      targetCell: candidate.id, targetWorker: candidate.worker,
    })
    setConfirmation('')
    setReceipt(undefined)
    setError(undefined)
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (!intent || confirmation !== confirmationText || active.current) return
    const controller = new AbortController()
    active.current = controller
    setBusy(true)
    setError(undefined)
    const { migrationId, ...target } = intent
    try {
      const result = await request('/admin/authority-offload?' + query, receiptSchema, {
        method: 'POST', signal: controller.signal, headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ ...target, migrationId, confirm: target }),
      })
      if (controller.signal.aborted) return
      setReceipt(result)
      setEntity(undefined)
      setDestination('')
      setIntent(undefined)
      setConfirmation('')
    } catch (cause) {
      if (!controller.signal.aborted) {
        setError(cause)
      }
    } finally {
      if (!controller.signal.aborted) {
        active.current = undefined
        setBusy(false)
        onComplete()
      }
    }
  }

  return <section aria-label={t('offload.title')}>
    <h4>{t('offload.title')}</h4>
    <form className="admin-confirmation" onSubmit={find}>
      <label>{t('inspector.id')}
        <input value={entityId} inputMode="numeric" autoComplete="off" maxLength={20}
          disabled={busy || !!intent} onChange={(event) => {
            setEntityId(event.currentTarget.value)
            setEntity(undefined)
            setDestination('')
          }} />
      </label>
      <button type="submit" disabled={busy || !!intent || !positiveDecimal.safeParse(entityId).success}>{t('offload.inspect')}</button>
    </form>
    {entity && <dl className="admin-scope">
      <div><dt>{t('offload.currentWorker')}</dt><dd>{entity.authorityWorker ?? t('common.unavailable')}</dd></div>
      <div><dt>{t('offload.authorityCell')}</dt><dd>{entity.authorityCell}</dd></div>
      <div><dt>{t('offload.spatialCell')}</dt><dd>{entity.spatialCell}</dd></div>
      <div><dt>{t('offload.epoch')}</dt><dd>{entity.epoch}</dd></div>
    </dl>}
    {entity?.authorityWorker && !intent && (destinations.length ? <div className="admin-confirmation">
      <label>{t('offload.destination')}
        <select value={destination} disabled={busy} onChange={(event) => setDestination(event.currentTarget.value)}>
          <option value="">{t('offload.selectAssignment')}</option>
          {destinations.map((cell) => <option key={cell.id} value={cell.id}>{cell.id} · {cell.worker}</option>)}
        </select>
      </label>
      <button type="button" disabled={!candidate || busy} onClick={prepare}>{t('offload.prepare')}</button>
    </div> : <p>{t('offload.noAlternative')}</p>)}
    {intent && <form className="admin-confirmation" onSubmit={submit}>
      <p>{t('offload.impact')}</p>
      <label>{t('admin.confirmInput', { id: confirmationText })}
        <input value={confirmation} autoComplete="off" disabled={busy} onChange={(event) => setConfirmation(event.currentTarget.value)} />
      </label>
      <button type="submit" disabled={busy || confirmation !== confirmationText}>{t('offload.confirm')}</button>
      <button type="button" disabled={busy} onClick={() => { setIntent(undefined); setError(undefined) }}>{t('admin.closeConfirm')}</button>
    </form>}
    {busy && <p role="status">{t(intent ? 'offload.waiting' : 'offload.reading')}</p>}
    {Boolean(error) && <StudioError reason={error} notice={intent ? 'offload.retry' : undefined} />}
    {receipt && <div>
      <p role="status">{receipt.outcome === 'committed'
        ? t('offload.moved', { entity: receipt.entityId, worker: receipt.targetWorker, epoch: receipt.targetEpoch ?? '—', revision: receipt.revision })
        : t('offload.aborted', { entity: receipt.entityId, revision: receipt.revision })}</p>
      {onEvents && <button onClick={() => onEvents(receipt.runtimeMigrationId)}>{t('offload.events')}</button>}
    </div>}
  </section>
}
