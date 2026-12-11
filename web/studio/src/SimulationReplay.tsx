import { JSONFileInput } from './JSONFileInput'
import { StudioError } from './i18n/StudioError'
import { useI18n, type MessageKey } from './i18n'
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
  const { t, number } = useI18n()
  const [seed, setSeed] = useState('1')
  const [archive, setArchive] = useState<Archive>()
  const [result, setResult] = useState<Result | Execution>()
  const [pending, setPending] = useState(false)
  const [error, setError] = useState<unknown>()
  const [fileIssue, setFileIssue] = useState<MessageKey>()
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
    setError(undefined)
    setFileIssue(undefined)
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
      if (active.current === controller) setError(err)
    } finally {
      if (active.current === controller) {
        active.current = null
        setPending(false)
      }
    }
  }

  async function importArchive(file: File) {
    setError(undefined)
    setFileIssue(undefined)
    setResult(undefined)
    if (file.size > 1_048_576) {
      setFileIssue('recordingDetails.inputSize')
      return
    }
    setPending(true)
    try {
      setArchive(archiveSchema.parse(JSON.parse(await file.text())))
    } catch {
      setFileIssue('recordingDetails.inputInvalid')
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

  return <section className="replay" aria-label={t('recordings.simulationRegion')}>
    <div className="play-controls">
      <label>{t('launch.seed')} <input value={seed} onChange={(event) => setSeed(event.currentTarget.value)} disabled={pending} /></label>
      <button disabled={pending || !/^-?\d{1,19}$/.test(seed)} onClick={() => void run('record')}>{t('recordings.recordFixedTick')}</button>
      <button className="primary" disabled={pending || !archive} onClick={() => void run('verify')}>{t('recordings.verify')}</button>
      <button disabled={pending || !archive} onClick={() => void run('execute')}>{t('recordings.execute')}</button>
      {archive && <button disabled={pending} onClick={download}>{t('recordings.exportSimulation')}</button>}
      <JSONFileInput label={t('recordings.importSimulation')} disabled={pending} onFile={importArchive} />
    </div>
    <p>{t('recordings.fixedTickMode')}</p>
    {pending && <p role="status">{t('recordings.executing')}</p>}
    {Boolean(error) && <StudioError reason={error} />}
    {fileIssue && <p role="alert" className="warning">{t(fileIssue)}</p>}
    {archive && <>
      <p>{t('recordingDetails.simulationArchive', { scenario: archive.plan.scenarioId, seed: archive.plan.seed, count: number(archive.steps.length) })}</p>
      <details><summary>{t('recordings.runtimeEvents')}</summary>
        <ul>{archive.steps.flatMap((checkpoint, index) => checkpoint.events.map((event, eventIndex) =>
          <li key={index + ':' + eventIndex}>{t('recordingDetails.simulationInput', { sequence: number(index + 1), kind: event.type, time: event.timeNs })}
            {event.cell && ' · ' + event.cell}{event.timerId && ' · ' + t('timeline.timer') + ' ' + event.timerId}</li>))}</ul>
      </details>
    </>}
    {result && 'mode' in result && <>
      <p role="status">{t('recordingDetails.reexecutedCount', { count: number(result.executedSteps) })}</p>
      <p>{t('recordings.stateDigest')} <code>{result.finalDigest}</code></p>
    </>}
    {result && 'matched' in result && <>
      <p role="status" className={result.matched ? 'ok' : 'warning'}>{result.matched ? t('recordings.simulationMatched') : t('recordings.simulationDiverged')}
        {' · '}{t('recordingDetails.executedCount', { count: number(result.executedSteps) })}</p>
      <p>{t('recordings.stateDigest')} <code>{result.finalDigest}</code></p>
      {result.divergence && <p>{t('recordingDetails.firstDifference', {
        input: result.divergence.step === 0 ? t('recordingDetails.initialState') : t('recordingDetails.inputSequence', { sequence: number(result.divergence.step) }),
        reason: t(result.divergence.reason === 'state_digest' ? 'recordingDetails.digestDifference' : 'recordingDetails.eventDifference'),
      })}</p>}
    </>}
  </section>
}
