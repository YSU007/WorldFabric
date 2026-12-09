import { useEffect, useRef, useState } from 'react'
import { diagnosticsReportSchema, request, scope, type Connected, type Space } from './protocol'
import type { LiveWorldSession } from './LiveWorldLauncher'
import { z } from 'zod'
import { benchmarkIdentity, benchmarkRun, ms, saveBenchmark, stateLabel, useBenchmarkRun } from './benchmark-run'

const configSchema = z.object({
  entities: z.number().int(), visible: z.number().int(), movers: z.number().int(), consumers: z.number().int(),
  durationMs: z.number().int(), intervalMs: z.number().int(), seed: z.number().int(),
  layout: z.literal('clustered').optional(),
  observers: z.number().int().min(0).max(32).optional(), aoiRadius: z.number().int().min(8).max(64).optional(),
})
type LoadConfig = z.infer<typeof configSchema>

const latency = z.object({
  samples: z.number().int().nonnegative(), p50Ns: z.number().positive(),
  p95Ns: z.number().positive(), p99Ns: z.number().positive(),
})
const mode = z.enum(['runtime-only', 'management-idle', 'management-live', 'studio-idle', 'studio-stream'])
const measure = z.object({
  mode,
  setupNs: z.number().nonnegative(), elapsedNs: z.number().positive(),
  engineTicks: z.number().int().positive(), tickLatency: latency, managementLatency: latency.optional(),
  observedEntities: z.number().int().optional(), viewSamples: z.number().int(),
  pageRequests: z.number().int(), jsonBodyBytes: z.number().int().optional(),
  heapBeforeBytes: z.number().int(), heapAfterBytes: z.number().int(),
  streamPayloadBytes: z.number().int().optional(), streamPayloadBytesPerSecond: z.number().int().optional(),
  streamSnapshots: z.number().int().optional(), streamDeltas: z.number().int().optional(), streamSampleLag: latency.optional(),
  runtimeObservers: z.object({
    observers: z.number().int().positive(), radius: z.number().int().positive(), pulls: z.number().int().positive(),
    enters: z.number().int().nonnegative(), updates: z.number().int().nonnegative(), leaves: z.number().int().nonnegative(),
  }).optional(),
})
const resultSchema = z.object({
  run: benchmarkIdentity.optional(),
  report: z.object({
    version: z.literal('v1'), runtime: z.literal('in-process'), goos: z.string(), goarch: z.string(), goVersion: z.string(),
    config: configSchema, startedAt: z.string(), phases: z.array(measure).max(5), limitations: z.array(z.string()).optional(),
  }),
  csv: z.string(),
  error: z.string().optional(),
})

const runSummary = benchmarkRun.extend({ config: configSchema })
const statusSchema = z.object({
  active: runSummary.extend({ progress: z.object({
    mode: mode.optional(), stage: z.enum(['preparing', 'measuring', 'verifying']),
    engineTicks: z.number().int().nonnegative(), viewSamples: z.number().int().nonnegative(),
  }) }).optional(),
  history: z.array(runSummary).max(12),
})
const stageLabel = { preparing: 'Preparing', measuring: 'Measuring', verifying: 'Verifying' }

const initial: LoadConfig = { entities: 1000, visible: 100, movers: 100, consumers: 1, observers: 0, aoiRadius: 24, durationMs: 2000, intervalMs: 250, seed: 1 }
const modeLabel = {
  'runtime-only': 'Runtime only', 'management-idle': 'Management idle', 'management-live': 'Active viewport',
  'studio-idle': 'Studio connected', 'studio-stream': 'Studio WebSocket',
}

export function LoadLab({ largeWorld = false }: { largeWorld?: boolean }) {
  const [config, setConfig] = useState(() => largeWorld ?
    { ...initial, entities: 100_000, visible: 1000, movers: 1000, observers: 8 } : initial)
  const { result, status, running, pending, message, error, statusError, run, openHistory, cancel } =
    useBenchmarkRun<LoadConfig, z.infer<typeof statusSchema>, z.infer<typeof resultSchema>>('/load', statusSchema, resultSchema)

  function update(field: keyof Omit<LoadConfig, 'layout'>, value: number) {
    setConfig((current) => {
      const next = { ...current, [field]: value }
      if (field === 'entities') {
        next.visible = Math.min(next.visible, value)
        next.movers = Math.min(next.movers, value)
      }
      if (next.entities !== 100000 || next.visible !== 10000) next.layout = undefined
      return next
    })
  }

  return <section className="test-lab" aria-label="Load Lab">
    <form className="play-controls" onSubmit={(event) => { event.preventDefault(); void run(config) }}>
      <label>World entities <select value={config.entities} disabled={running} onChange={(event) => update('entities', Number(event.currentTarget.value))}>
        {[1000, 10000, 100000].map((count) => <option key={count}>{count}</option>)}
      </select></label>
      <label>Viewport entities <select value={config.visible} disabled={running} onChange={(event) => update('visible', Number(event.currentTarget.value))}>
        {[100, 1000, 10000].filter((count) => count <= config.entities).map((count) => <option key={count}>{count}</option>)}
      </select></label>
      {config.entities === 100000 && config.visible === 10000 && <label>Entity layout
        <select value={config.layout ?? 'striped'} disabled={running} onChange={(event) => {
          const layout = event.currentTarget.value === 'clustered' ? 'clustered' : undefined
          setConfig((current) => ({ ...current, layout }))
        }}>
          <option value="striped">Striped</option>
          <option value="clustered">Clustered wide viewport</option>
        </select>
      </label>}
      <label>Active movers <input type="number" value={config.movers} min={0} max={Math.min(10000, config.entities)}
        disabled={running} required onChange={(event) => update('movers', event.currentTarget.valueAsNumber)} /></label>
      <label>API consumers <input type="number" value={config.consumers} min={1} max={4}
        disabled={running} required onChange={(event) => update('consumers', event.currentTarget.valueAsNumber)} /></label>
      <label>Runtime AOI observers <input type="number" value={config.observers ?? 0} min={0} max={32}
        disabled={running} required onChange={(event) => update('observers', event.currentTarget.valueAsNumber)} /></label>
      <label>AOI radius <input type="number" value={config.aoiRadius ?? 24} min={8} max={64}
        disabled={running || !config.observers} required onChange={(event) => update('aoiRadius', event.currentTarget.valueAsNumber)} /></label>
      <label>Phase duration (ms) <input type="number" min={1000} max={15000} value={config.durationMs}
        disabled={running} required onChange={(event) => update('durationMs', event.currentTarget.valueAsNumber)} /></label>
      <label>Observation interval (ms) <input type="number" min={100} max={Math.min(1000, Math.floor(config.durationMs / 2))}
        value={config.intervalMs} disabled={running} required onChange={(event) => update('intervalMs', event.currentTarget.valueAsNumber)} /></label>
      <label>Layout seed <input type="number" min={-2147483648} max={2147483647} value={config.seed}
        disabled={running} required onChange={(event) => update('seed', event.currentTarget.valueAsNumber)} /></label>
      <button className="primary" disabled={running}>Run benchmark</button>
      {pending && <button type="button" onClick={cancel}>Cancel benchmark</button>}
    </form>
    {running && <p role="status">Measuring isolated Runtime, Management and Studio phases</p>}
    {!status && !statusError && !running && <p role="status">Loading benchmark status.</p>}
    {status && !running && !status.history.length && !result && !statusError &&
      <p className="module-empty">No benchmark runs yet.</p>}
    {status?.active && <dl className="details" aria-label="Benchmark progress">
      <dt>Phase</dt><dd>{status.active.progress.mode ? modeLabel[status.active.progress.mode] : 'Starting'}</dd>
      <dt>Stage</dt><dd>{stageLabel[status.active.progress.stage]}</dd>
      <dt>Completed ticks</dt><dd data-testid="load-current-ticks">{status.active.progress.engineTicks}</dd>
      <dt>Validated viewport samples</dt><dd data-testid="load-current-samples">{status.active.progress.viewSamples}</dd>
    </dl>}
    {message && <p role="status">{message}</p>}
    {error && <p className="warning" role="alert">{error}</p>}
    {statusError && <p className="warning" role="alert">{statusError}
      {status?.active && ' Showing stale benchmark progress.'}
    </p>}
    {!!status?.history.length && <table aria-label="Benchmark history">
      <thead><tr><th>Started</th><th>World entities</th><th>Viewport entities</th><th>Seed</th><th>Result</th><th>Report</th></tr></thead>
      <tbody>{status.history.map((run) => <tr key={run.id}>
        <td>{new Date(run.startedAt).toLocaleTimeString()}</td><td>{run.config.entities}</td><td>{run.config.visible}</td>
        <td>{run.config.seed}</td><td>{stateLabel[run.state]}</td>
        <td><button type="button" disabled={pending} onClick={() => void openHistory(run.id)}>Open report</button></td>
      </tr>)}</tbody>
    </table>}
    {result && <>
      {result.error ? <p className="warning" role="alert">{result.error}</p> : <p role={running ? undefined : 'status'}>Benchmark complete</p>}
      <div className="play-controls">
        <span>{result.report.goos}/{result.report.goarch} · {result.report.goVersion}</span>
        <span>{result.report.config.layout === 'clustered' ? 'Clustered layout' : 'Striped layout'}</span>
        <button onClick={() => saveBenchmark(JSON.stringify(result.report, null, 2), 'json', 'worldfabric-local-benchmark')}>Export JSON</button>
        <button onClick={() => saveBenchmark(result.csv, 'csv', 'worldfabric-local-benchmark')}>Export CSV</button>
      </div>
      {result.report.limitations?.map((note) => <p key={note} className="warning">{note}</p>)}
      {!!result.report.phases.length && <table aria-label="Runtime and Management comparison">
        <thead><tr><th>Phase</th><th>Ticks</th><th>Tick P95 (ms)</th><th>API P50 / P95 / P99 (ms)</th>
          <th>Viewport entities</th><th>Complete samples</th><th>Management JSON bytes</th><th>WebSocket bytes/s</th>
          <th>WebSocket sample lag P95 (ms)</th>
          {Boolean(result.report.config.observers) && <><th>AOI pulls</th><th>AOI Enter / Update / Leave</th></>}
        </tr></thead>
        <tbody>{result.report.phases.map((phase) => <tr key={phase.mode}>
          <th>{modeLabel[phase.mode]}</th><td>{phase.engineTicks}</td><td>{ms(phase.tickLatency.p95Ns)}</td>
          <td>{phase.managementLatency ? [phase.managementLatency.p50Ns, phase.managementLatency.p95Ns, phase.managementLatency.p99Ns].map(ms).join(' / ') : '—'}</td>
          <td>{phase.observedEntities ?? '—'}</td><td>{phase.viewSamples}</td><td>{phase.jsonBodyBytes ?? '—'}</td>
          <td>{phase.streamPayloadBytesPerSecond ?? '—'}</td><td>{ms(phase.streamSampleLag?.p95Ns)}</td>
          {Boolean(result.report.config.observers) && <><td>{phase.runtimeObservers?.pulls ?? '—'}</td>
            <td>{phase.runtimeObservers ? [phase.runtimeObservers.enters, phase.runtimeObservers.updates, phase.runtimeObservers.leaves].join(' / ') : '—'}</td></>}
        </tr>)}</tbody>
      </table>}
    </>}
  </section>
}

const liveDiagnosticsSample = diagnosticsReportSchema.extend({
  collectedAt: z.iso.datetime(),
  elapsedMs: z.number().nonnegative(),
  queryMs: z.number().nonnegative(),
})
type LiveDiagnosticsSample = z.infer<typeof liveDiagnosticsSample>

export function LiveWorldLoad({ connection, space, session }: {
  connection: Connected; space: Space; session: LiveWorldSession
}) {
  const [samples, setSamples] = useState<LiveDiagnosticsSample[]>([])
  const [failed, setFailed] = useState(0)
  const [running, setRunning] = useState(false)
  const [duration, setDuration] = useState(10)
  const [reason, setReason] = useState('')
  const active = useRef<AbortController | undefined>(undefined)
  const measuredDuration = useRef(10)
  const query = scope(connection, space).toString()
  useEffect(() => () => {
    active.current?.abort()
    active.current = undefined
  }, [query, session.id])

  async function measure() {
    if (active.current || session.state !== 'running') return
    const run = new AbortController()
    active.current = run
    setSamples([])
    setFailed(0)
    setReason('')
    setRunning(true)
    const started = performance.now()
    measuredDuration.current = duration
    const deadline = started + measuredDuration.current * 1000
    try {
      do {
        const requested = performance.now()
        try {
          const report = await request('/diagnostics/report?' + query, diagnosticsReportSchema, {
            signal: AbortSignal.any([run.signal, AbortSignal.timeout(2000)]),
          })
          if (run.signal.aborted) break
          const completed = performance.now()
          setSamples((prior) => [...prior, {
            ...report, collectedAt: new Date().toISOString(), elapsedMs: completed - started, queryMs: completed - requested,
          }])
        } catch {
          if (run.signal.aborted) break
          setFailed((count) => count + 1)
        }
        const delay = Math.min(deadline - performance.now(), 1000)
        if (delay > 0) {
          await new Promise<void>((resolve) => {
            const end = () => {
              clearTimeout(timer)
              run.signal.removeEventListener('abort', end)
              resolve()
            }
            const timer = setTimeout(end, delay)
            run.signal.addEventListener('abort', end, { once: true })
          })
        }
      } while (!run.signal.aborted && performance.now() < deadline)
      if (active.current === run) setReason(run.signal.aborted ? 'Measurement ended early.' : 'Measurement complete.')
    } finally {
      if (active.current === run) {
        active.current = undefined
        setRunning(false)
      }
    }
  }

  function stop() {
    active.current?.abort()
  }

  function save() {
    saveBenchmark(JSON.stringify({
      version: 'v1', type: 'live-world-measurement', liveSessionId: session.id, config: session.config,
      worldId: connection.worldId, spaceId: space.id, instanceId: connection.instanceId,
      requestedDurationSeconds: measuredDuration.current, failedSamples: failed, samples,
    }, null, 2), 'json', 'worldfabric-live-world-measurement')
  }

  return <section className="test-lab" aria-label="Live World measurement">
    <div className="play-controls">
      <label>Measurement duration <select value={duration} disabled={running} onChange={(event) => setDuration(Number(event.currentTarget.value))}>
        {[10, 30, 60].map((seconds) => <option key={seconds} value={seconds}>{seconds}s</option>)}
      </select></label>
      <button type="button" disabled={running || session.state !== 'running'} onClick={() => void measure()}>Measure current Live World</button>
      {running && <button type="button" onClick={stop}>Stop measurement</button>}
      {!!samples.length && !running && <button type="button" onClick={save}>Export Live World measurements</button>}
    </div>
    <p role="status">{running ? 'Sampling Runtime diagnostics.' : reason} {samples.length} samples · {failed} unavailable</p>
    {samples.at(-1)?.missingWorkers.length ? <p className="warning">Missing Worker samples: {samples.at(-1)?.missingWorkers.join(', ')}</p> : null}
  </section>
}
