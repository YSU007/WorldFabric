import { StudioError } from './i18n/StudioError'
import { useI18n } from './i18n'
import { useEffect, useState, type FormEvent } from 'react'
import { z } from 'zod'
import { request } from './protocol'

export const retargetTargetSchema = z.object({
  changeId: z.string().min(1).max(256),
  failedWorker: z.string().min(1).max(256),
  replacementWorker: z.string().min(1).max(256),
})

const receiptSchema = retargetTargetSchema.extend({
  instanceId: z.string(), worldId: z.string(), spaceId: z.string(), outcome: z.literal('retargeted'),
})

export function TopologyRetarget({ query, changeId, onSubmitted }: {
  query: string; changeId: string; onSubmitted: (changeId: string) => void
}) {
  const { t } = useI18n()
  const [failedWorker, setFailed] = useState('')
  const [replacementWorker, setReplacement] = useState('')
  const [confirmation, setConfirmation] = useState('')
  const [error, setError] = useState<unknown>()
  const [submitting, setSubmitting] = useState<AbortController>()
  useEffect(() => () => submitting?.abort(), [submitting])
  const target = { changeId, failedWorker: failedWorker.trim(), replacementWorker: replacementWorker.trim() }
  const ready = retargetTargetSchema.safeParse(target).success && target.failedWorker !== target.replacementWorker
  const phrase = JSON.stringify([target.changeId, target.failedWorker, target.replacementWorker])

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (!ready || confirmation !== phrase || submitting) return
    const abort = new AbortController()
    setSubmitting(abort)
    setError(undefined)
    try {
      const receipt = await request('/admin/topology-retarget?' + query, receiptSchema, {
        method: 'POST', signal: abort.signal, headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ ...target, confirm: target }),
      })
      if (!abort.signal.aborted) {
        setConfirmation('')
        onSubmitted(receipt.changeId)
      }
    } catch (error) {
      if (!abort.signal.aborted) setError(error)
    } finally {
      if (!abort.signal.aborted) setSubmitting(undefined)
    }
  }

  return <section aria-label={t('retarget.title')}>
    <h4>{t('retarget.title')}</h4>
    <p>{t('retarget.description')}</p>
    <form onSubmit={(event) => void submit(event)}>
      <label>{t('retarget.failed')}<input value={failedWorker} maxLength={256} required onChange={(event) => setFailed(event.currentTarget.value)} /></label>
      <label>{t('retarget.replacement')}<input value={replacementWorker} maxLength={256} required onChange={(event) => setReplacement(event.currentTarget.value)} /></label>
      {ready && <label>{t('admin.confirmInput', { id: phrase })}
        <input aria-label={t('retarget.confirmationLabel')} value={confirmation} maxLength={1600}
          onChange={(event) => setConfirmation(event.currentTarget.value)} />
      </label>}
      <button disabled={!ready || confirmation !== phrase || !!submitting}>{t('retarget.confirm')}</button>
    </form>
    {Boolean(error) && <StudioError reason={error} />}
  </section>
}
