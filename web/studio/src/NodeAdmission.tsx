import { StudioError } from './i18n/StudioError'
import { useI18n } from './i18n'
import { useEffect, useRef, useState, type FormEvent } from 'react'
import { z } from 'zod'
import { request } from './protocol'

const identity = z.string().min(1).max(64).refine((value) =>
  value.trim() === value && !/\p{Cc}/u.test(value) && new TextEncoder().encode(value).length <= 64)
export const nodeAdmissionTargetSchema = z.object({ workerId: identity, cellId: identity, zone: identity.optional() })
const receiptSchema = nodeAdmissionTargetSchema.extend({
  instanceId: z.string(), worldId: z.string(), spaceId: z.string(), requestId: z.string(), outcome: z.literal('admitted'),
})

type Target = z.infer<typeof nodeAdmissionTargetSchema>

export function NodeAdmission({ query, onComplete }: { query: string; onComplete: () => void }) {
  const { t } = useI18n()
  const [worker, setWorker] = useState('')
  const [cell, setCell] = useState('')
  const [zone, setZone] = useState('')
  const [review, setReview] = useState<{ target: Target; requestId: string }>()
  const [confirmation, setConfirmation] = useState('')
  const [result, setResult] = useState<z.infer<typeof receiptSchema>>()
  const [error, setError] = useState<unknown>()
  const [invalid, setInvalid] = useState(false)
  const [busy, setBusy] = useState(false)
  const active = useRef<AbortController>(undefined)
  useEffect(() => () => active.current?.abort(), [])

  function reviewTarget(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const target = nodeAdmissionTargetSchema.safeParse({ workerId: worker, cellId: cell, zone: zone || undefined })
    if (!target.success) {
      setInvalid(true)
      return
    }
    setInvalid(false)
    setReview({ target: target.data, requestId: crypto.randomUUID() })
    setConfirmation('')
    setResult(undefined)
    setError(undefined)
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (!review || confirmation !== review.target.workerId || active.current) return
    const controller = new AbortController()
    active.current = controller
    setBusy(true)
    setError(undefined)
    try {
      const { target, requestId } = review
      const receipt = await request('/admin/node-admission?' + query, receiptSchema, {
        method: 'POST', signal: controller.signal, headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ ...target, requestId, confirm: target }),
      })
      if (controller.signal.aborted) return
      const scope = new URLSearchParams(query)
      if (receipt.worldId !== scope.get('world') || receipt.spaceId !== scope.get('space') ||
          receipt.instanceId !== scope.get('instance') || receipt.requestId !== requestId ||
          receipt.workerId !== target.workerId || receipt.cellId !== target.cellId || receipt.zone !== target.zone) {
        throw new Error('The Runtime receipt did not match the reviewed Worker admission.')
      }
      setResult(receipt)
      setReview(undefined)
      setWorker('')
      setCell('')
      setZone('')
      onComplete()
    } catch (error) {
      if (!controller.signal.aborted) setError(error)
    } finally {
      if (!controller.signal.aborted) {
        active.current = undefined
        setBusy(false)
      }
    }
  }

  return <section aria-label={t('admission.title')}>
    <h4>{t('admission.title')}</h4>
    <p>{t('admission.description')}</p>
    {!review ? <form className="admin-confirmation" onSubmit={reviewTarget}>
      <label>{t('admission.worker')}<input value={worker} maxLength={64} required
        onChange={(event) => setWorker(event.currentTarget.value)} /></label>
      <label>{t('admission.cell')}<input value={cell} maxLength={64} required
        onChange={(event) => setCell(event.currentTarget.value)} /></label>
      <label>{t('admission.zone')}<input value={zone} maxLength={64}
        onChange={(event) => setZone(event.currentTarget.value)} /></label>
      <button type="submit">{t('admission.review')}</button>
    </form> : <form className="admin-confirmation" onSubmit={(event) => void submit(event)}>
      <p>{review.target.workerId} / {review.target.cellId}{review.target.zone && ' / ' + review.target.zone}</p>
      <label>{t('admin.confirmInput', { id: review.target.workerId })}
        <input aria-label={t('admission.confirmationLabel')} value={confirmation} maxLength={64} disabled={busy} autoComplete="off"
          onChange={(event) => setConfirmation(event.currentTarget.value)} /></label>
      <button type="submit" disabled={confirmation !== review.target.workerId || busy}>{t('admission.confirm')}</button>
      <button type="button" disabled={busy} onClick={() => { setReview(undefined); setError(undefined) }}>{t('admission.edit')}</button>
    </form>}
    {result && <output role="status">{t('admission.reserved', { worker: result.workerId, cell: result.cellId })}</output>}
    {invalid && <p className="warning" role="alert">{t('admission.invalid')}</p>}
    {Boolean(error) && <StudioError reason={error} />}
  </section>
}
