import { StudioError } from './i18n/StudioError'
import { useI18n } from './i18n'
import { useEffect, useRef, useState, type FormEvent } from 'react'
import { z } from 'zod'
import { nodeAdmissionTargetSchema } from './NodeAdmission'
import { APIError, request } from './protocol'

const receiptSchema = z.object({
  instanceId: z.string(), worldId: z.string(), spaceId: z.string(), requestId: z.string(), outcome: z.literal('retired'),
  workerId: nodeAdmissionTargetSchema.shape.workerId, cellId: z.string().min(1).max(256), zone: z.string().max(256).optional(),
})

export function NodeRetirement({ query, onComplete }: { query: string; onComplete: () => void }) {
  const { t } = useI18n()
  const [worker, setWorker] = useState('')
  const [review, setReview] = useState<{ workerId: string; requestId: string }>()
  const [confirmation, setConfirmation] = useState('')
  const [result, setResult] = useState<z.infer<typeof receiptSchema>>()
  const [error, setError] = useState<unknown>()
  const [invalid, setInvalid] = useState(false)
  const [busy, setBusy] = useState(false)
  const active = useRef<AbortController | undefined>(undefined)
  useEffect(() => () => active.current?.abort(), [])

  function reviewWorker(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (!nodeAdmissionTargetSchema.shape.workerId.safeParse(worker).success) {
      setInvalid(true)
      return
    }
    setInvalid(false)
    setReview({ workerId: worker, requestId: crypto.randomUUID() })
    setConfirmation('')
    setResult(undefined)
    setError(undefined)
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (!review || confirmation !== review.workerId || active.current) return
    const controller = new AbortController()
    active.current = controller
    setBusy(true)
    setError(undefined)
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
        setError(error)
      }
    } finally {
      if (!controller.signal.aborted) {
        active.current = undefined
        setBusy(false)
      }
    }
  }

  return <section aria-label={t('retirement.title')}>
    <h4>{t('retirement.title')}</h4>
    <p>{t('retirement.description')}</p>
    {!review ? <form className="admin-confirmation" onSubmit={reviewWorker}>
      <label>{t('retirement.worker')}<input value={worker} maxLength={64} required
        onChange={(event) => setWorker(event.currentTarget.value)} /></label>
      <button type="submit">{t('retirement.review')}</button>
    </form> : <form className="admin-confirmation" onSubmit={(event) => void submit(event)}>
      <label>{t('retirement.phrase', { id: review.workerId })}
        <input aria-label={t('retirement.confirmationLabel')} value={confirmation} maxLength={64} disabled={busy} autoComplete="off"
          onChange={(event) => setConfirmation(event.currentTarget.value)} /></label>
      <button type="submit" disabled={confirmation !== review.workerId || busy}>{t('retirement.confirm')}</button>
      <button type="button" disabled={busy} onClick={() => { setReview(undefined); setError(undefined) }}>{t('retirement.edit')}</button>
    </form>}
    {result && <output role="status">{t('retirement.result', { worker: result.workerId, cell: result.cellId })}</output>}
    {invalid && <p className="warning" role="alert">{t('retirement.invalid')}</p>}
    {Boolean(error) && <StudioError reason={error} notice={error instanceof APIError && error.code === 'conflict' ? 'retirement.conflict' : undefined} />}
  </section>
}
