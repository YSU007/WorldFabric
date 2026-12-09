import { useEffect, useRef, useState } from 'react'
import { z } from 'zod'
import { request } from './protocol'

const event = z.object({ type: z.string(), cell: z.string().optional(), timerId: z.string().optional(), timeNs: z.string() }).passthrough()
const checkpoint = z.object({
  digest: z.string().regex(/^[0-9a-f]{64}$/),
  events: z.array(event).max(128),
}).passthrough()
const archiveSchema = z.object({
  type: z.literal('deterministic-simulation'), version: z.literal('v1'), runtime: z.literal('fixed-tick-local'),
  profile: z.string(), profileVersion: z.string(), plan: z.object({ scenarioId: z.string(), seed: z.string() }).passthrough(),
  initialCheckpoint: checkpoint, steps: z.array(checkpoint).max(256),
}).passthrough()
const resultSchema = z.object({
  matched: z.boolean(), executedSteps: z.number().int().nonnegative(), finalDigest: z.string(),
  divergence: z.object({
    step: z.number().int().nonnegative(), reason: z.enum(['state_digest', 'runtime_events']),
    expected: checkpoint, actual: checkpoint,
  }).optional(),
})
const executionSchema = z.object({
  mode: z.literal('input-reexecution'), runtime: z.literal('fixed-tick-local'),
  executedSteps: z.number().int().positive(), finalDigest: z.string(),
})
type Archive = z.infer<typeof archiveSchema>
type Result = z.infer<typeof resultSchema>
type Execution = z.infer<typeof executionSchema>

export function SimulationReplay() {
  const [seed, setSeed] = useState('1')
  const [archive, setArchive] = useState<Archive>()
  const [result, setResult] = useState<Result | Execution>()
  const [pending, setPending] = useState(false)
  const [error, setError] = useState('')
  const active = useRef<AbortController | null>(null)

  useEffect(() => () => {
    active.current?.abort()
    active.current = null
  }, [])

  async function run(action: 'record' | 'verify' | 'execute') {
    if (action !== 'record' && !archive) return
    const controller = new AbortController()
    active.current = controller
    setPending(true)
    setError('')
    setResult(undefined)
    try {
      const init = {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, signal: controller.signal,
        body: JSON.stringify(action === 'record' ? { seed } : action === 'execute' ? archive?.plan : archive),
      }
      if (action === 'record') {
        const next = await request('/replay/simulation/record', archiveSchema, init)
        if (active.current === controller) setArchive(next)
      } else {
        const next = action === 'verify'
          ? await request('/replay/simulation/verify', resultSchema, init)
          : await request('/replay/simulation/execute', executionSchema, init)
        if (active.current === controller) setResult(next)
      }
    } catch (err) {
      if (active.current === controller) setError(err instanceof Error ? err.message : 'Simulation replay did not run.')
    } finally {
      if (active.current === controller) {
        active.current = null
        setPending(false)
      }
    }
  }

  async function importArchive(file: File) {
    setError('')
    setResult(undefined)
    if (file.size > 1_048_576) {
      setError('Simulation input log exceeds 1 MiB.')
      return
    }
    setPending(true)
    try {
      setArchive(archiveSchema.parse(JSON.parse(await file.text())))
    } catch {
      setError('Unsupported simulation input log.')
    } finally {
      setPending(false)
    }
  }

  function download() {
    if (!archive) return
    const link = document.createElement('a')
    link.href = URL.createObjectURL(new Blob([JSON.stringify(archive)], { type: 'application/json' }))
    link.download = 'worldfabric-simulation-inputs.json'
    link.click()
    setTimeout(() => URL.revokeObjectURL(link.href), 1000)
  }

  return <section className="replay" aria-label="Deterministic Simulation Replay">
    <div className="play-controls">
      <label>Seed <input value={seed} onChange={(event) => setSeed(event.currentTarget.value)} disabled={pending} /></label>
      <button disabled={pending || !/^-?\d{1,19}$/.test(seed)} onClick={() => void run('record')}>Record fixed-Tick scenario</button>
      <button className="primary" disabled={pending || !archive} onClick={() => void run('verify')}>Verify determinism</button>
      <button disabled={pending || !archive} onClick={() => void run('execute')}>Re-execute inputs</button>
      {archive && <button disabled={pending} onClick={download}>Export simulation log</button>}
      <label className="import-recording">Import simulation log <input type="file" accept=".json,application/json" disabled={pending}
        onChange={(event) => {
          const file = event.currentTarget.files?.[0]
          event.currentTarget.value = ''
          if (file) void importArchive(file)
        }} /></label>
    </div>
    <p>Fixed-Tick local Runtime with cross-Cell movement and equal-deadline timers.</p>
    {pending && <p role="status">Executing isolated Runtime</p>}
    {error && <p role="alert" className="warning">{error}</p>}
    {archive && <>
      <p>Scenario {archive.plan.scenarioId} · Seed {archive.plan.seed} · {archive.steps.length} input checkpoints</p>
      <details><summary>Recorded Runtime events</summary>
        <ul>{archive.steps.flatMap((checkpoint, index) => checkpoint.events.map((event, eventIndex) =>
          <li key={index + ':' + eventIndex}>Input {index + 1} · {event.type} · {event.timeNs} ns
            {event.cell && ' · ' + event.cell}{event.timerId && ' · Timer ' + event.timerId}</li>))}</ul>
      </details>
    </>}
    {result && 'mode' in result && <>
      <p role="status">Input re-execution · {result.executedSteps} inputs executed</p>
      <p>Actual state digest <code>{result.finalDigest}</code></p>
    </>}
    {result && 'matched' in result && <>
      <p role="status" className={result.matched ? 'ok' : 'warning'}>{result.matched ? 'Simulation matched' : 'Simulation diverged'}
        {' · '}{result.executedSteps} inputs executed</p>
      <p>Actual state digest <code>{result.finalDigest}</code></p>
      {result.divergence && <p>First difference at {result.divergence.step === 0 ? 'initial state' : 'input ' + result.divergence.step}
        {' · '}{result.divergence.reason === 'state_digest' ? 'state digest' : 'Runtime events'}</p>}
    </>}
  </section>
}
