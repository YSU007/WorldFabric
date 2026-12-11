import { useI18n } from './i18n'
import { StudioError } from './i18n/StudioError'
import { useState } from 'react'
import { z } from 'zod'
import { benchmarkIdentity, benchmarkRun, ms, saveBenchmark, benchmarkStateMessage, useBenchmarkRun } from './benchmark-run'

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
const stageLabel = { provisioning: 'mesh.provisioning', seeding: 'mesh.seeding', measuring: 'mesh.measuring', verifying: 'mesh.verifying' } as const

export function MeshLoadLab() {
  const { t, locale, number } = useI18n()
  const formatMs = (value: number | undefined) => ms(value, locale)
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
  return <section className="test-lab" aria-label={t('mesh.title')}>
    <h3>{t('mesh.benchmark')}</h3>
    <form onSubmit={(event) => { event.preventDefault(); if (canRun) void run(config) }}>
      <fieldset className="play-controls mesh-load-controls" disabled={running}>
        <label>{t('mesh.workers')}<select value={config.workers} onChange={(event) => update('workers', Number(event.currentTarget.value))}>
          {[1, 2, 4, 8].map((value) => <option key={value} value={value}>{number(value)}</option>)}
        </select></label>
        <label>{t('load.worldEntities')}<select value={config.entities} onChange={(event) => update('entities', Number(event.currentTarget.value))}>
          {[1000, 10000].map((value) => <option key={value} value={value}>{number(value)}</option>)}
        </select></label>
        <label>{t('mesh.cellLayout')}<select value={config.cellLayout} onChange={(event) => update('cellLayout', configSchema.shape.cellLayout.parse(event.currentTarget.value))}>
          <option value="striped">{t('load.striped')}</option><option value="grid">{t('mesh.grid')}</option>
        </select></label>
        <label>{t('mesh.movement')}<select value={config.distribution} onChange={(event) => update('distribution', configSchema.shape.distribution.parse(event.currentTarget.value))}>
          <option value="walk">{t('mesh.walk')}</option><option value="hotspot">{t('mesh.hotspot')}</option>
          {config.workers > 1 && <option value="cross-all">{t('mesh.cross')}</option>}
        </select></label>
        {numeric('movers', t('load.movers'), 1, 64)}
        {numeric('observers', t('mesh.observers'), 1, 32)}
        {numeric('aoiRadius', t('load.radius'), 8, 64)}
        {numeric('durationMs', t('mesh.duration'), 1000, 12000)}
        {numeric('inputIntervalMs', t('mesh.interval'), 250, 2000)}
        {numeric('seed', t('load.seed'), -2147483648, 2147483647)}
        <button className="primary" disabled={!canRun}>{t('mesh.run')}</button>
      </fieldset>
      {pending && <button type="button" onClick={cancel}>{t('mesh.cancel')}</button>}
    </form>
    {!canRun && <p>{t('mesh.validate')}</p>}
    {running && <p role="status">{t('mesh.running')}</p>}
    {!status && !statusError && !running && <p role="status">{t('mesh.status')}</p>}
    {status && !running && !status.history.length && !result && !statusError &&
      <p className="module-empty">{t('mesh.empty')}</p>}
    {status?.active && <dl className="details" aria-label={t('mesh.progress')}>
      <dt>{t('load.stage')}</dt><dd>{t(stageLabel[status.active.progress.stage])}</dd>
      <dt>{t('mesh.workersReady')}</dt><dd>{status.active.progress.workersReady}</dd>
      <dt>{t('mesh.rounds')}</dt><dd>{status.active.progress.roundsCompleted} / {status.active.progress.roundsRequested}</dd>
    </dl>}
    {message && <p role="status">{t('load.cancelledRequest')}</p>}
    {[error, result?.error].filter(Boolean).map((detail, index) => <StudioError key={index} reason={detail} />)}
    {statusError && <p className="warning" role="alert">{statusError}
      {status?.active && ' ' + t('load.stale')}
    </p>}
    {!!status?.history.length && <table aria-label={t('mesh.history')}>
      <thead><tr><th>{t('load.started')}</th><th>{t('mesh.workers')}</th><th>{t('mesh.entities')}</th><th>{t('mesh.layout')}</th><th>{t('mesh.intervalLabel')}</th><th>{t('load.result')}</th><th>{t('load.report')}</th></tr></thead>
      <tbody>{status.history.map((item) => <tr key={item.id}>
        <td>{new Date(item.startedAt).toLocaleTimeString(locale)}</td><td>{item.config.workers}</td><td>{item.config.entities}</td>
        <td>{t(item.config.cellLayout === 'striped' ? 'load.striped' : 'mesh.grid')}</td><td>{item.config.inputIntervalMs} ms</td><td>{t(benchmarkStateMessage[item.state])}</td>
        <td><button type="button" disabled={pending} onClick={() => void openHistory(item.id)}>{t('mesh.openReport')}</button></td>
      </tr>)}</tbody>
    </table>}
    {report && <>
      {report.passed && <p role={running ? undefined : 'status'}>{t('mesh.passed')}</p>}
      {!result.auditRecorded && <p className="warning" role="alert">{t('mesh.audit')}</p>}
      <dl className="details" aria-label={t('mesh.result')}>
        <dt>{t('timeline.world')}</dt><dd>{report.worldId ?? '—'}</dd>
        <dt>{t('mesh.spawned')}</dt><dd>{report.workload.entities_spawned}</dd>
        <dt>{t('mesh.rounds')}</dt><dd>{report.workload.rounds_completed} / {report.workload.rounds_requested}</dd>
        <dt>{t('mesh.observed')}</dt><dd>{report.workload.visible_items}</dd>
        <dt>{t('mesh.overruns')}</dt><dd>{report.workload.round_schedule?.overran_slot ?? '—'}</dd>
        <dt>{t('mesh.resources')}</dt><dd>{t(report.cleanedUp ? 'mesh.cleaned' : 'mesh.unconfirmed')}</dd>
      </dl>
      {report.topology && <table aria-label={t('mesh.observedLayout')}>
        <thead><tr><th>{t('timeline.worker')}</th><th>{t('timeline.cell')}</th><th>{t('mesh.readiness')}</th></tr></thead>
        <tbody>{report.topology.cells.map((cell) => <tr key={cell.id}><td>{cell.worker}</td><td>{cell.id}</td>
          <td>{report.topology?.nodes.find((node) => node.id === cell.worker)?.ready ? t('infra.ready') : t('chaos.unknown')}</td>
        </tr>)}</tbody>
      </table>}
      <div className="play-controls">
        <button onClick={() => saveBenchmark(JSON.stringify(report, null, 2), 'json', 'worldfabric-mesh-benchmark')}>{t('mesh.exportJSON')}</button>
        <button onClick={() => saveBenchmark(result.csv, 'csv', 'worldfabric-mesh-benchmark')}>{t('mesh.exportCSV')}</button>
        {report.passed && <button onClick={() => setBaseline(report)}>{t('mesh.useBaseline')}</button>}
        {baseline && <button onClick={() => setBaseline(undefined)}>{t('mesh.clearBaseline')}</button>}
      </div>
      {baseline && !baselineMatches && <p>{t('mesh.differentBaseline')}</p>}
      {report.workload.workload.operations && <table aria-label={t('mesh.operations')}>
        <thead><tr><th>{t('timeline.operation')}</th><th>{t('mesh.attempts')}</th><th>{t('mesh.errors')}</th><th>{t('mesh.percentiles')}</th>
          {baselineMatches && <th>{t('mesh.baselineP95')}</th>}</tr></thead>
        <tbody>{Object.entries(report.workload.workload.operations).map(([key, op]) => <tr key={key}>
          <td>{key}</td><td>{op.attempts}</td><td>{op.errors}</td><td>{[op.latency_ns.p50, op.latency_ns.p95, op.latency_ns.p99].map(formatMs).join(' / ')}</td>
          {baselineMatches && <td>{formatMs(baseline?.workload.workload.operations?.[key]?.latency_ns.p95)}</td>}
        </tr>)}</tbody>
      </table>}
    </>}
  </section>
}
