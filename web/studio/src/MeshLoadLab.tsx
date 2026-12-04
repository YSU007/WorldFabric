import { useState } from 'react'
import { z } from 'zod'
import { benchmarkIdentity, benchmarkRun, ms, saveBenchmark, stateLabel, useBenchmarkRun } from './benchmark-run'

const configSchema = z.object({
  workers: z.number().int(), entities: z.number().int(), movers: z.number().int(), observers: z.number().int(),
  aoiRadius: z.number().int(), cellLayout: z.enum(['striped', 'grid']), distribution: z.enum(['walk', 'hotspot', 'cross-all']),
  durationMs: z.number().int(), inputIntervalMs: z.number().int(), seed: z.number().int(),
})
type Config = z.infer<typeof configSchema>
const stage = z.enum(['provisioning', 'seeding', 'measuring', 'verifying'])
const summary = benchmarkRun.extend({ config: configSchema })
const statusSchema = z.object({
  active: summary.extend({ progress: z.object({
    stage, workersReady: z.number().int(), roundsCompleted: z.number().int(), roundsRequested: z.number().int(),
  }) }).optional(),
  history: z.array(summary).max(12),
})
const timings = z.object({ p50: z.number(), p95: z.number(), p99: z.number() })
const measurement = z.object({ attempts: z.number(), errors: z.number(), latency_ns: timings })
const workloadSchema = z.looseObject({
  rounds_completed: z.number().int(), rounds_requested: z.number().int(), entities_spawned: z.number().int(),
  visible_items: z.number().int(), workload: z.object({ operations: z.record(z.string(), measurement).nullable() }),
  round_schedule: z.object({ overran_slot: z.number(), missed: z.number(), interrupted: z.number() }).optional(),
})
const reportSchema = z.looseObject({
  version: z.literal('v1'), runtimeMode: z.literal('durable-mesh'), config: configSchema,
  worldId: z.string().optional(), spaceId: z.string().optional(), cleanedUp: z.boolean(), passed: z.boolean(),
  topology: z.looseObject({
    assignmentSource: z.literal('durable'),
    nodes: z.array(z.looseObject({ id: z.string(), ready: z.boolean() })).max(8),
    cells: z.array(z.looseObject({ id: z.string(), worker: z.string() })).max(8),
  }).optional(),
  workload: workloadSchema,
})
const resultSchema = z.object({
  run: benchmarkIdentity.optional(),
  report: reportSchema, csv: z.string(), error: z.string().optional(), auditId: z.string(), auditRecorded: z.boolean(),
})

const initial: Config = { workers: 2, entities: 1000, movers: 8, observers: 2, aoiRadius: 24,
  cellLayout: 'striped', distribution: 'walk', durationMs: 4000, inputIntervalMs: 500, seed: 1 }
const stageLabel = { provisioning: 'Starting managed processes', seeding: 'Seeding world', measuring: 'Applying inputs and observing AOI', verifying: 'Verifying rounds and closing processes' }

export function MeshLoadLab() {
  const [config, setConfig] = useState(initial)
  const { result, status, running, pending, message, error, statusError, run, openHistory, cancel } =
    useBenchmarkRun<Config, z.infer<typeof statusSchema>, z.infer<typeof resultSchema>>('/load/mesh', statusSchema, resultSchema)
  const [baseline, setBaseline] = useState<z.infer<typeof reportSchema>>()
  function update<K extends keyof Config>(field: K, value: Config[K]) {
    setConfig((current) => {
      const next = { ...current, [field]: value }
      if (next.workers === 1 && next.distribution === 'cross-all') next.distribution = 'walk'
      return next
    })
  }
  function numeric(field: keyof Pick<Config, 'movers' | 'observers' | 'aoiRadius' | 'durationMs' | 'inputIntervalMs' | 'seed'>, label: string, min: number, max: number) {
    return <label>{label}<input type="number" required min={min} max={max} value={config[field]}
      onChange={(event) => update(field, event.currentTarget.valueAsNumber)} /></label>
  }
  const canRun = config.durationMs % config.inputIntervalMs === 0 && config.durationMs / config.inputIntervalMs >= 2
  const report = result?.report
  const baselineMatches = report !== undefined && baseline !== undefined && (Object.keys(configSchema.shape) as (keyof Config)[])
    .every((field) => baseline.config[field] === report.config[field])
  return <section className="test-lab" aria-label="Managed Mesh Load Lab">
    <h3>Managed Mesh benchmark</h3>
    <form onSubmit={(event) => { event.preventDefault(); if (canRun) void run(config) }}>
      <fieldset className="play-controls mesh-load-controls" disabled={running}>
        <label>Workers<select value={config.workers} onChange={(event) => update('workers', Number(event.currentTarget.value))}>
          {[1, 2, 4, 8].map((value) => <option key={value}>{value}</option>)}
        </select></label>
        <label>World entities<select value={config.entities} onChange={(event) => update('entities', Number(event.currentTarget.value))}>
          {[1000, 10000].map((value) => <option key={value}>{value}</option>)}
        </select></label>
        <label>Cell layout<select value={config.cellLayout} onChange={(event) => update('cellLayout', configSchema.shape.cellLayout.parse(event.currentTarget.value))}>
          <option value="striped">Striped</option><option value="grid">Grid</option>
        </select></label>
        <label>Movement distribution<select value={config.distribution} onChange={(event) => update('distribution', configSchema.shape.distribution.parse(event.currentTarget.value))}>
          <option value="walk">Walk</option><option value="hotspot">Hotspot</option>
          {config.workers > 1 && <option value="cross-all">Cross every Worker</option>}
        </select></label>
        {numeric('movers', 'Active movers', 1, 64)}
        {numeric('observers', 'AOI observers', 1, 32)}
        {numeric('aoiRadius', 'AOI radius', 8, 64)}
        {numeric('durationMs', 'Duration (ms)', 1000, 12000)}
        {numeric('inputIntervalMs', 'Input interval (ms)', 250, 2000)}
        {numeric('seed', 'Seed', -2147483648, 2147483647)}
        <button className="primary" disabled={!canRun}>Run Mesh benchmark</button>
      </fieldset>
      {pending && <button type="button" onClick={cancel}>Cancel Mesh benchmark</button>}
    </form>
    {!canRun && <p>Choose a duration divisible into at least two input intervals.</p>}
    {running && <p role="status">Running in an isolated Mesh</p>}
    {!status && !statusError && !running && <p role="status">Loading Mesh benchmark status.</p>}
    {status && !running && !status.history.length && !result && !statusError &&
      <p className="module-empty">No Mesh benchmark runs yet.</p>}
    {status?.active && <dl className="details" aria-label="Mesh benchmark progress">
      <dt>Stage</dt><dd>{stageLabel[status.active.progress.stage]}</dd>
      <dt>Workers ready</dt><dd>{status.active.progress.workersReady}</dd>
      <dt>Completed rounds</dt><dd>{status.active.progress.roundsCompleted} / {status.active.progress.roundsRequested}</dd>
    </dl>}
    {message && <p role="status">{message}</p>}
    {[error, result?.error].filter(Boolean).map((detail, index) => <p key={index} className="warning" role="alert">{detail}</p>)}
    {statusError && <p className="warning" role="alert">{statusError}
      {status?.active && ' Showing stale benchmark progress.'}
    </p>}
    {!!status?.history.length && <table aria-label="Mesh benchmark history">
      <thead><tr><th>Started</th><th>Workers</th><th>Entities</th><th>Layout</th><th>Interval</th><th>Result</th><th>Report</th></tr></thead>
      <tbody>{status.history.map((item) => <tr key={item.id}>
        <td>{new Date(item.startedAt).toLocaleTimeString()}</td><td>{item.config.workers}</td><td>{item.config.entities}</td>
        <td>{item.config.cellLayout}</td><td>{item.config.inputIntervalMs} ms</td><td>{stateLabel[item.state]}</td>
        <td><button type="button" disabled={pending} onClick={() => void openHistory(item.id)}>Open Mesh report</button></td>
      </tr>)}</tbody>
    </table>}
    {report && <>
      {report.passed && <p role={running ? undefined : 'status'}>Mesh benchmark passed</p>}
      {!result.auditRecorded && <p className="warning" role="alert">Sandbox audit outcome could not be saved.</p>}
      <dl className="details" aria-label="Mesh benchmark result">
        <dt>World</dt><dd>{report.worldId ?? '—'}</dd>
        <dt>Entities spawned</dt><dd>{report.workload.entities_spawned}</dd>
        <dt>Completed rounds</dt><dd>{report.workload.rounds_completed} / {report.workload.rounds_requested}</dd>
        <dt>Observed items across rounds</dt><dd>{report.workload.visible_items}</dd>
        <dt>Round overruns</dt><dd>{report.workload.round_schedule?.overran_slot ?? '—'}</dd>
        <dt>Processes and storage</dt><dd>{report.cleanedUp ? 'Cleaned up' : 'Cleanup unconfirmed'}</dd>
      </dl>
      {report.topology && <table aria-label="Observed Mesh layout">
        <thead><tr><th>Worker</th><th>Cell</th><th>Readiness before workload</th></tr></thead>
        <tbody>{report.topology.cells.map((cell) => <tr key={cell.id}><td>{cell.worker}</td><td>{cell.id}</td>
          <td>{report.topology?.nodes.find((node) => node.id === cell.worker)?.ready ? 'Ready' : 'Unknown'}</td>
        </tr>)}</tbody>
      </table>}
      <div className="play-controls">
        <button onClick={() => saveBenchmark(JSON.stringify(report, null, 2), 'json', 'worldfabric-mesh-benchmark')}>Export Mesh JSON</button>
        <button onClick={() => saveBenchmark(result.csv, 'csv', 'worldfabric-mesh-benchmark')}>Export Mesh CSV</button>
        {report.passed && <button onClick={() => setBaseline(report)}>Use report as baseline</button>}
        {baseline && <button onClick={() => setBaseline(undefined)}>Clear baseline</button>}
      </div>
      {baseline && !baselineMatches && <p>The baseline was measured with a different configuration.</p>}
      {report.workload.workload.operations && <table aria-label="Mesh workload operations">
        <thead><tr><th>Operation</th><th>Attempts</th><th>Errors</th><th>P50 / P95 / P99 (ms)</th>
          {baselineMatches && <th>Baseline P95 (ms)</th>}</tr></thead>
        <tbody>{Object.entries(report.workload.workload.operations).map(([key, op]) => <tr key={key}>
          <td>{key}</td><td>{op.attempts}</td><td>{op.errors}</td><td>{[op.latency_ns.p50, op.latency_ns.p95, op.latency_ns.p99].map(ms).join(' / ')}</td>
          {baselineMatches && <td>{ms(baseline?.workload.workload.operations?.[key]?.latency_ns.p95)}</td>}
        </tr>)}</tbody>
      </table>}
    </>}
  </section>
}
