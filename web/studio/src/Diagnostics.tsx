import { useI18n, type MessageKey } from './i18n'
import { StudioError } from './i18n/StudioError'
import type { WorkspaceTimeRange } from './workspaceRoutes'
import { useEffect, useRef, useState } from 'react'
import { diagnosticsReportSchema, isPermissionDenied, request, scope } from './protocol'
import type { Connected, Metric, Space } from './protocol'
import { useWorld } from './store'
import { BrowserRendering } from './BrowserRendering'
import { hasLiveMap } from './renderMetrics'
import { CellHeatmaps } from './CellHeatmaps'
import { MetricEventWindow } from './MetricEventWindow'

type History = Record<string, [number, number][]>
const keyFor = (m: Metric) => JSON.stringify([m.scope, m.name, m.instanceId])

const pressureMetrics = [
  { name: 'tick.latest.lag', label: 'profiler.tickLag', display: 'ms', scale: 1000 },
  { name: 'worker.pending.timers', label: 'profiler.pendingTimers', display: '', scale: 1 },
  { name: 'rpc.authority.rate', label: 'profiler.authorityRPC', display: 'calls/s', scale: 1 },
  { name: 'replica.egress.rate', label: 'profiler.replicaEgress', display: 'B/s', scale: 1 },
  { name: 'replica.cache.entries', label: 'profiler.cachedReplicas', display: '', scale: 1 },
  { name: 'ghost.boundary.replicas', label: 'profiler.boundaryGhosts', display: '', scale: 1 },
  { name: 'ghost.boundary.payload_rate', label: 'profiler.boundaryPayload', display: 'B/s', scale: 1 },
] as const
type PressureMetric = typeof pressureMetrics[number]['name']

export default function Diagnostics({ connection, space, worker, timeRange, onTrace, onCell, onNode, onVerify }: {
  connection: Connected; space: Space; worker?: string; timeRange?: WorkspaceTimeRange; onTrace?: (id: string) => void; onCell: (id: string) => void;
  onNode?: (id: string) => void; onVerify?: () => void
}) {
  const { t, locale, number } = useI18n()
  const [metrics, setMetrics] = useState<Metric[]>([])
  const [missingWorkers, setMissingWorkers] = useState<string[]>([])
  const [now, setNow] = useState(Date.now)
  const [history, setHistory] = useState<History>({})
  const [error, setError] = useState<unknown>()
  const [chartUnavailable, setChartUnavailable] = useState(false)
  const [historyError, setHistoryError] = useState<MessageKey>()
  const [loading, setLoading] = useState(true)
  const [name, setName] = useState('')
  const [windowSeconds, setWindow] = useState(60)
  const [eventSource, setEventSource] = useState('')
  const [ranking, setRanking] = useState<PressureMetric>('tick.latest.lag')
  const live = useWorld(hasLiveMap)
  const canReadMetrics = useRef(true)
  const chartRef = useRef<HTMLDivElement>(null)
  const chart = useRef<import('echarts/core').EChartsType | null>(null)
  const query = scope(connection, space).toString()
  useEffect(() => {
    const abort = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    async function poll() {
      try {
        const report = await request('/diagnostics/report?' + query, diagnosticsReportSchema, { signal: abort.signal })
        if (abort.signal.aborted) return
        canReadMetrics.current = true
        const scoped = worker ? report.metrics.filter((metric) => metric.scope === worker) : report.metrics
        setMetrics(scoped)
        setMissingWorkers(report.missingWorkers)
        setError(undefined)
        setName((previous) => previous || scoped[0]?.name || '')
        setHistory((previous) => {
          const next: History = {}
          const maxHistoryPoints = Math.min(121, Math.floor(38400 / Math.max(1, scoped.length)))
          for (const m of scoped) {
            const key = keyFor(m)
            const value = Number(m.value)
            if (m.type === 'histogram' || !Number.isFinite(value)) continue
            const at = Date.parse(m.sampledAt)
            const points = previous[key] ?? []
            next[key] = points.at(-1)?.[0] === at ? points : [...points, [at, value] as [number, number]].slice(-maxHistoryPoints)
          }
          return next
        })
      } catch (error) {
        if (!abort.signal.aborted) {
          if (isPermissionDenied(error)) {
            canReadMetrics.current = false
            setMetrics([])
            setMissingWorkers([])
            setHistory({})
          }
          setError(error)
        }
      }
      if (!abort.signal.aborted) {
        setLoading(false)
        setNow(Date.now())
        timer = setTimeout(poll, 1000)
      }
    }
    void poll()
    return () => { abort.abort(); clearTimeout(timer) }
  }, [query, worker])
  const pressure = new Map<string, Map<string, Metric>>()
  for (const metric of metrics) {
    if (metric.name === 'worker.ready' && metric.source === 'meshnode.worker') pressure.set(metric.scope, new Map())
  }
  for (const source of missingWorkers) {
    if (!worker || worker === source) pressure.set(source, new Map())
  }
  for (const metric of metrics) {
    if (pressureMetrics.some((entry) => entry.name === metric.name)) pressure.get(metric.scope)?.set(metric.name, metric)
  }
  const pressureColumns = pressureMetrics.filter((metric) =>
    !metric.name.startsWith('ghost.boundary.') || connection.diagnostics.includes(metric.name) ||
    metrics.some((sample) => sample.name === metric.name))
  const rankValue = (metric?: Metric) => metric && isFresh(metric, now) && Number.isFinite(Number(metric.value))
    ? Number(metric.value) : -Infinity
  const ranked = [...pressure].sort(([workerA, metricsA], [workerB, metricsB]) => {
    const a = rankValue(metricsA.get(ranking))
    const b = rankValue(metricsB.get(ranking))
    return a === b ? workerA.localeCompare(workerB) : b - a
  })
  const unreadyWorkers = metrics.filter((metric) => metric.name === 'worker.ready' &&
    metric.source === 'meshnode.worker' && metric.value === '0' && isFresh(metric, now)).map((metric) => metric.scope)
  const faultedWorkers = [...new Set([...missingWorkers, ...unreadyWorkers])]
  const selected = metrics.filter((m) => m.name === name)
  const available = [...new Set([...connection.diagnostics, ...metrics.map((m) => m.name)])].sort()
  const isHistogram = selected.some((m) => m.type === 'histogram')
  useEffect(() => {
    setHistoryError(undefined)
    if (!name || isHistogram) return
    const abort = new AbortController()
    const filter = new URLSearchParams(query)
    filter.set('historyMetric', name)
    filter.set('historyWindowSeconds', '120')
    request('/diagnostics/report?' + filter.toString(), diagnosticsReportSchema, { signal: abort.signal }).then((report) => {
      if (abort.signal.aborted || !canReadMetrics.current) return
      const retained = new Map<string, Map<number, number>>()
      for (const metric of report.history ?? []) {
        if (worker && metric.scope !== worker) continue
        const at = Date.parse(metric.sampledAt)
        const value = Number(metric.value)
        if (!Number.isFinite(value)) continue
        const key = keyFor(metric)
        let points = retained.get(key)
        if (!points) {
          points = new Map()
          retained.set(key, points)
        }
        points.set(at, value)
      }
      setHistory((previous) => {
        const next = { ...previous }
        for (const [key, points] of retained) {
          for (const [at, value] of previous[key] ?? []) points.set(at, value)
          next[key] = [...points].sort(([atA], [atB]) => atA - atB)
        }
        const entries = Object.entries(next)
        const maxPoints = Math.min(121, Math.floor(38400 / Math.max(1, entries.length)))
        return Object.fromEntries(entries.map(([key, points]) => [key, points.slice(-maxPoints)]))
      })
    }).catch(() => {
      if (!abort.signal.aborted) setHistoryError('profiler.historyUnavailable')
    })
    return () => abort.abort()
  }, [isHistogram, name, query, worker])
  const chartFrom = timeRange?.from ?? now - windowSeconds * 1000
  const chartTo = timeRange?.to ?? now
  const withinChartWindow = ([at]: [number, number]) => at >= chartFrom && at <= chartTo
  const eventMetrics = selected.filter((m) => m.instanceId && m.type !== 'histogram' && connection.eventSources?.includes(m.scope))
  const eventMetric = eventSource ? eventMetrics.find((m) => m.scope === eventSource) : eventMetrics[0]
  const eventSamples = eventMetric ? (history[keyFor(eventMetric)] ?? []).filter(withinChartWindow) : []
  const series = selected.filter((m) => m.type !== 'histogram').map((m) => ({
    type: 'line', name: m.scope, showSymbol: false,
    data: (history[keyFor(m)] ?? []).filter(withinChartWindow),
  }))
  let plottedSampleCount = 0
  let earliestSample = Infinity
  for (const line of series) {
    plottedSampleCount += line.data.length
    if (line.data.length) earliestSample = Math.min(earliestSample, line.data[0][0])
  }
  useEffect(() => {
    const el = chartRef.current
    if (!el) return
    let alive = true
    let resize: ResizeObserver | undefined
    Promise.all([import('echarts/core'), import('echarts/charts'), import('echarts/components'), import('echarts/renderers')])
      .then(([core, { LineChart }, { GridComponent, TooltipComponent }, { CanvasRenderer }]) => {
        if (!alive) return
        core.use([LineChart, GridComponent, TooltipComponent, CanvasRenderer])
        chart.current = core.init(el)
        resize = new ResizeObserver(() => chart.current?.resize())
        resize.observe(el)
      }).catch(() => { if (alive) setChartUnavailable(true) })
    return () => { alive = false; resize?.disconnect(); chart.current?.dispose(); chart.current = null }
  }, [])
  useEffect(() => {
    chart.current?.setOption({
      grid: { top: 14, left: 64, bottom: 30, right: 20 },
      xAxis: { type: 'time', min: chartFrom, max: chartTo, axisLabel: { color: '#9eb3c4', formatter: (value: number) => new Date(value).toLocaleTimeString(locale) } },
      yAxis: { type: 'value', axisLabel: { color: '#9eb3c4', formatter: (value: number) => value.toLocaleString(locale) }, splitLine: { lineStyle: { color: '#263744' } } },
      tooltip: { trigger: 'axis' },
      series,
      animation: false,
    }, { replaceMerge: ['series'] })
  }, [chartFrom, chartTo, series, locale])
  return <div className="diagnostics">
    <BrowserRendering live={live} />
    <CellHeatmaps instance={connection.instanceId} space={space} onCell={onCell} />
    {loading && <p role="status" className="module-empty">{t('profiler.loading')}</p>}
    {Boolean(error) && <StudioError reason={error} />}
    {chartUnavailable && <p className="warning" role="alert">{t('profiler.chartUnavailable')}</p>}
    {missingWorkers.length > 0 && <p className="warning" role="status">{t('profiler.missingWorkers', { workers: missingWorkers.join(', ') })}</p>}
    {unreadyWorkers.length > 0 && <p className="warning" role="status">{t('profiler.unreadyWorkers', { workers: unreadyWorkers.join(', ') })}</p>}
    {onNode && faultedWorkers.length > 0 && <div className="topology-actions">
      {faultedWorkers.map((id) => <button type="button" key={id} onClick={() => onNode(id)}>{t('trace.inspectNode', { node: id })}</button>)}
    </div>}
    {metrics.some((m) => !isFresh(m, now)) && <p className="warning">{t('profiler.staleMetrics')}</p>}
    {!live && metrics.length > 0 && <p className="warning">{t('profiler.offline')}</p>}
    {timeRange && <p className="module-empty" role="status">
      {t('diagnostics.traceRange', {
        start: new Date(timeRange.from).toLocaleString(locale), end: new Date(timeRange.to).toLocaleString(locale),
      })}
      {!plottedSampleCount && !loading && <> {t('diagnostics.noRangeSamples')}</>}
    </p>}
    <div className="metric-options">
      {worker && <strong>{worker}</strong>}
      <select aria-label={t('profiler.metric')} value={name} onChange={(e) => setName(e.currentTarget.value)}>
        <option value="">{t('profiler.choose')}</option>
        {available.map((label) => <option key={label}>{label}</option>)}
      </select>
      <select aria-label={t('profiler.timeWindow')} disabled={isHistogram || Boolean(timeRange)} value={windowSeconds} onChange={(e) => setWindow(Number(e.currentTarget.value))}>
        <option value={30}>{t('profiler.seconds')}</option><option value={60}>{t('profiler.minute')}</option><option value={120}>{t('profiler.minutes')}</option>
      </select>
      {onVerify && <button type="button" onClick={onVerify}>{t('profiler.verify')}</button>}
    </div>
    {ranked.length > 0 && <div className="worker-pressure">
      <div className="metric-options">
        <label>{t('profiler.rank')}
          <select aria-label={t('profiler.rank')} value={ranking} onChange={(event) => {
            const match = pressureColumns.find((metric) => metric.name === event.currentTarget.value)
            if (match) setRanking(match.name)
          }}>
            {pressureColumns.map((metric) => <option key={metric.name} value={metric.name}>{t(metric.label)}</option>)}
          </select>
        </label>
      </div>
      <table aria-label={t('profiler.pressure')}>
        <thead><tr><th scope="col">{t('inspector.worker')}</th>{pressureColumns.map((metric) => <th scope="col" key={metric.name}
          aria-sort={ranking === metric.name ? 'descending' : undefined}>{t(metric.label)}</th>)}</tr></thead>
        <tbody>{ranked.map(([scope, samples]) => <tr key={scope}>
          <th scope="row">{scope}</th>
          {pressureColumns.map((entry) => {
            const metric = samples.get(entry.name)
            if (!metric || !Number.isFinite(Number(metric.value))) return <td key={entry.name}>{t('common.unavailable')}</td>
            if (!isFresh(metric, now)) return <td key={entry.name}>{t('profiler.stale')}</td>
            const value = Number(metric.value) * entry.scale
            return <td key={entry.name}><button title={t('profiler.chart', { metric: t(entry.label), worker: scope })}
              aria-label={t('profiler.chart', { metric: t(entry.label), worker: scope })}
              onClick={() => { setName(entry.name); setEventSource(scope) }}>
              {value.toLocaleString(locale, { maximumFractionDigits: 3 })}{entry.display && ' ' + entry.display}
            </button></td>
          })}
        </tr>)}</tbody>
      </table>
    </div>}
    {!loading && name && !selected.length && <p className="module-empty">{t('profiler.emptyMetric')}</p>}
    {selected.some((metric) => metric.source.startsWith('net.service_listener')) &&
      <p className="module-empty">{t('profiler.runtimeSockets')}</p>}
    {name === 'ghost.boundary.payload_rate' && selected.length > 0 &&
      <p className="module-empty">{t('profiler.replicaBodies')}</p>}
    {historyError && <p role="status" className="module-empty">{t(historyError)}</p>}
    {Number.isFinite(earliestSample) && <p className="module-empty">
      {t('profiler.samplesPlotted', { count: number(plottedSampleCount) })} <time aria-label={t('profiler.oldest')} dateTime={new Date(earliestSample).toISOString()}>{new Date(earliestSample).toLocaleTimeString(locale)}</time>
    </p>}
    <div className="metric-chart" ref={chartRef} hidden={isHistogram || !selected.length} />
    {eventMetrics.length > 0 && <div className="metric-options">
      <label>{t('profiler.eventSource')}<select value={eventSource} onChange={(e) => setEventSource(e.target.value)}>
        <option value="">{t('profiler.firstSource')}</option>
        {eventMetrics.map((m) => <option key={m.scope}>{m.scope}</option>)}
      </select></label>
    </div>}
    {eventMetric?.instanceId && <MetricEventWindow
      key={JSON.stringify([query, eventMetric.scope, eventMetric.instanceId])}
      scope={{ instanceId: connection.instanceId, worldId: connection.worldId, spaceId: space.id, connectionId: connection.connectionId }}
      source={eventMetric.scope} generation={eventMetric.instanceId}
      start={eventSamples.length > 1 ? eventSamples[0][0] : undefined} end={eventSamples.at(-1)?.[0]}
      onTrace={onTrace} />}
    {isHistogram && selected.map((m) => <table key={keyFor(m)} aria-label={t('profiler.histogramLabel', { scope: m.scope })}>
      <caption>{t('profiler.histogram', { scope: m.scope, count: m.value })}</caption>
      <thead><tr><th>{t('profiler.histogramFrom', { unit: m.unit })}</th><th>{t('profiler.histogramTo', { unit: m.unit })}</th><th>{t('profiler.samples')}</th></tr></thead>
      <tbody>{m.buckets?.map((bucket) => <tr key={bucket.from}><td>{bucket.from}</td><td>{bucket.to}</td><td>{bucket.count}</td></tr>)}</tbody>
    </table>)}
    {metrics.length > 0 && <table aria-label={t('profiler.runtimeSamples')}>
      <thead><tr><th>{t('profiler.metric')}</th><th>{t('profiler.scope')}</th><th>{t('profiler.value')}</th><th>{t('profiler.unit')}</th><th>{t('profiler.type')}</th><th>{t('profiler.source')}</th><th>{t('profiler.sampled')}</th></tr></thead>
      <tbody>{metrics.map((m) => <tr key={keyFor(m)}>
        <td>{m.name}</td><td>{m.scope}</td><td>{m.value}</td><td>{m.type === 'histogram' ? t('profiler.samplesUnit') : m.unit}</td>
        <td title={m.type === 'gauge' ? t('profiler.gauge') : t('profiler.cumulative')}>{m.type}</td><td>{m.source}</td>
        <td><time dateTime={m.sampledAt}>{new Date(m.sampledAt).toLocaleTimeString(locale)}</time>{!isFresh(m, now) && ' · ' + t('profiler.stale')}</td>
      </tr>)}</tbody>
    </table>}
  </div>
}

function isFresh(metric: Metric, now: number) {
  const age = now - Date.parse(metric.sampledAt)
  return age >= -2_000 && age <= 5_000
}
