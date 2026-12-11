import { StudioError } from './i18n/StudioError'
import { useI18n } from './i18n'
import { useEffect, useMemo, useState, type FormEvent } from 'react'
import { z } from 'zod'
import { APIError, request } from './protocol'

const coordinate = z.strictObject({ X: z.number(), Y: z.number() })
const bounds = z.strictObject({ Min: coordinate, Max: coordinate }).refine(
  (value) => value.Min.X < value.Max.X && value.Min.Y < value.Max.Y)
const version = z.string().regex(/^[1-9][0-9]{0,19}$/).refine((value) =>
  /^[1-9][0-9]{0,19}$/.test(value) && BigInt(value) < 18446744073709551615n)
const name = z.string().min(1).max(128).refine((value) => value.trim() === value && !/\p{Cc}/u.test(value))
const planSchema = z.strictObject({
  changeId: name, expectedVersion: version,
  assignments: z.array(z.strictObject({ worker: name, cell: name, zone: name.optional(), bounds })).min(1).max(16),
}).refine((plan) => new Set(plan.assignments.map((item) => item.worker)).size === plan.assignments.length &&
  new Set(plan.assignments.map((item) => item.cell)).size === plan.assignments.length)

const receiptSchema = z.object({
  instanceId: z.string(), worldId: z.string(), spaceId: z.string(), changeId: name,
  expectedVersion: z.string(), topologyVersion: z.string(), outcome: z.literal('published'),
})

export const topologyApplyAuditSchema = z.object({
  expectedVersion: z.string(), planSha256: z.string().regex(/^[a-f0-9]{64}$/),
  assignmentCount: z.number().int().min(1).max(16),
})

function readPlan(text: string) {
  try {
    return planSchema.safeParse(JSON.parse(text)).data
  } catch {
    return undefined
  }
}

export function TopologyApply({ query, currentVersion, onPublished }: {
  query: string; currentVersion: string; onPublished: () => void
}) {
  const { t } = useI18n()
  const [source, setSource] = useState('')
  const [confirmation, setConfirmation] = useState('')
  const [error, setError] = useState<unknown>()
  const [unconfirmed, setUnconfirmed] = useState(false)
  const [published, setPublished] = useState<z.infer<typeof receiptSchema>>()
  const [submitting, setSubmitting] = useState<AbortController>()
  useEffect(() => () => submitting?.abort(), [submitting])
  const plan = useMemo(() => readPlan(source), [source])

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (!plan || confirmation !== plan.changeId || submitting) return
    const abort = new AbortController()
    setSubmitting(abort)
    setError(undefined)
    setUnconfirmed(false)
    setPublished(undefined)
    try {
      const receipt = await request('/admin/topology-apply?' + query, receiptSchema, {
        method: 'POST', signal: abort.signal, headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ plan, confirm: plan }),
      })
      const target = new URLSearchParams(query)
      if (receipt.instanceId !== target.get('instance') || receipt.worldId !== target.get('world') ||
          receipt.spaceId !== target.get('space') || receipt.changeId !== plan.changeId ||
          receipt.expectedVersion !== plan.expectedVersion || receipt.topologyVersion !== String(BigInt(plan.expectedVersion) + 1n)) {
        throw new APIError('invalid_response', 'The publication receipt did not match the reviewed plan.')
      }
      if (!abort.signal.aborted) {
        setConfirmation('')
        setPublished(receipt)
        onPublished()
      }
    } catch (error) {
      if (abort.signal.aborted) return
      const uncertain = !(error instanceof APIError) ||
        ['unavailable', 'timeout', 'internal', 'invalid_response'].includes(error.code)
      setUnconfirmed(uncertain)
      setError(error)
    } finally {
      if (!abort.signal.aborted) setSubmitting(undefined)
    }
  }

  return <section aria-label={t('topologyApply.title')}>
    <h4>{t('topologyApply.title')}</h4>
    <p>{t('topologyApply.description')}</p>
    <p>{t('topologyApply.current', { version: currentVersion })}</p>
    <form onSubmit={(event) => void submit(event)}>
      <label>{t('topologyApply.plan')}<textarea value={source} maxLength={16_384} rows={7} required disabled={!!submitting}
        onChange={(event) => {
          setSource(event.currentTarget.value)
          setConfirmation('')
          setPublished(undefined)
          setUnconfirmed(false)
          setError(undefined)
        }} /></label>
      {source && !plan && <p role="status">{t('topologyApply.validation')}</p>}
      {plan && <>
        <p>{t('topologyApply.expected', { version: plan.expectedVersion })}</p>
        <table aria-label={t('topologyApply.assignments')}>
          <thead><tr><th>{t('timeline.cell')}</th><th>{t('timeline.worker')}</th><th>{t('topologyApply.bounds')}</th><th>{t('topologyApply.zone')}</th></tr></thead>
          <tbody>{plan.assignments.map(({ cell, worker, bounds, zone }) => <tr key={cell}>
            <td>{cell}</td><td>{worker}</td><td>{bounds.Min.X}, {bounds.Min.Y} → {bounds.Max.X}, {bounds.Max.Y}</td><td>{zone ?? '—'}</td>
          </tr>)}</tbody>
        </table>
        <label>{t('admin.confirmInput', { id: plan.changeId })}
          <input aria-label={t('topologyApply.confirmLabel')} value={confirmation} maxLength={128} disabled={!!submitting}
            onChange={(event) => setConfirmation(event.currentTarget.value)} />
        </label>
      </>}
      <button disabled={!plan || confirmation !== plan.changeId || !!submitting}>
        {t(unconfirmed ? 'topologyApply.unconfirmed' : 'topologyApply.title')}
      </button>
    </form>
    {published && <output role="status">{t('topologyApply.published', { change: published.changeId, version: published.topologyVersion })}</output>}
    {Boolean(error) && <StudioError reason={error} notice={unconfirmed ? 'topologyApply.outcomeUnconfirmed' : undefined} />}
  </section>
}
