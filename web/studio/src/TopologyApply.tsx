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
  const [source, setSource] = useState('')
  const [confirmation, setConfirmation] = useState('')
  const [error, setError] = useState('')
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
    setError('')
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
      setError(uncertain
        ? 'Publication outcome is unconfirmed. Check the result using the same reviewed plan and change ID.'
        : error.message)
    } finally {
      if (!abort.signal.aborted) setSubmitting(undefined)
    }
  }

  return <section aria-label="Publish topology">
    <h4>Publish topology</h4>
    <p>Publish a reviewed Cell layout. The Runtime may move authority and advance Epochs during this change.</p>
    <p>Current topology version {currentVersion}</p>
    <form onSubmit={(event) => void submit(event)}>
      <label>Topology plan JSON<textarea value={source} maxLength={16_384} rows={7} required disabled={!!submitting}
        onChange={(event) => {
          setSource(event.currentTarget.value)
          setConfirmation('')
          setPublished(undefined)
          setUnconfirmed(false)
          setError('')
        }} /></label>
      {source && !plan && <p role="status">Enter a valid plan with a change ID, expected version and Cell assignments.</p>}
      {plan && <>
        <p>Expected version {plan.expectedVersion}</p>
        <table aria-label="Proposed assignments">
          <thead><tr><th>Cell</th><th>Worker</th><th>Bounds</th><th>Zone</th></tr></thead>
          <tbody>{plan.assignments.map(({ cell, worker, bounds, zone }) => <tr key={cell}>
            <td>{cell}</td><td>{worker}</td><td>{bounds.Min.X}, {bounds.Min.Y} → {bounds.Max.X}, {bounds.Max.Y}</td><td>{zone ?? '—'}</td>
          </tr>)}</tbody>
        </table>
        <label>Type <code>{plan.changeId}</code> to confirm
          <input aria-label="Confirm topology publication" value={confirmation} maxLength={128} disabled={!!submitting}
            onChange={(event) => setConfirmation(event.currentTarget.value)} />
        </label>
      </>}
      <button disabled={!plan || confirmation !== plan.changeId || !!submitting}>
        {unconfirmed ? 'Check publication result' : 'Publish topology'}
      </button>
    </form>
    {published && <output role="status">Published {published.changeId} at version {published.topologyVersion}.</output>}
    {error && <p role="alert">{error}</p>}
  </section>
}
