import { useEffect, useRef, useState } from 'react'
import { metricsSchema, request, scope } from './protocol'
import type { Connected, Metric, Space } from './protocol'
import { useWorld } from './store'

type History = Record<string, [number, number][]>
const keyFor = (m: Metric) => JSON.stringify([m.scope, m.name])

export default function Diagnostics({ connection, space }: { connection: Connected; space: Space }) {
  const [metrics, setMetrics] = useState<Metric[]>([])
  const [history, setHistory] = useState<History>({})
  const [error, setError] = useState('')
  const [name, setName] = useState('')
  const [windowSeconds, setWindow] = useState(60)
  const status = useWorld((s) => s.status)
  const chartRef = useRef<HTMLDivElement>(null)
  const chart = useRef<import('echarts/core').EChartsType | null>(null)
  const query = scope(connection, space).toString()
  useEffect(() => {
    const abort = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    async function poll() {
      try {
        const current = await request(`/diagnostics?${query}`, metricsSchema, { signal: abort.signal })
        if (abort.signal.aborted) return
        setMetrics(current)
        setError('')
        setName((previous) => previous || current[0]?.name || '')
        setHistory((previous) => {
          const next = { ...previous }
          for (const m of current) {
            const key = keyFor(m)
            next[key] = [...(next[key] ?? []), [Date.parse(m.sampledAt), Number(m.value)] as [number, number]].slice(-121)
          }
          return next
        })
      } catch (error) {
        if (!abort.signal.aborted) setError(error instanceof Error ? error.message : 'Diagnostics unavailable.')
      }
      if (!abort.signal.aborted) timer = setTimeout(poll, 1000)
    }
    void poll()
    return () => { abort.abort(); clearTimeout(timer) }
  }, [query])
  const series = metrics.filter((m) => m.name === name).map((m) => ({
    type: 'line', name: m.scope, showSymbol: false,
    data: (history[keyFor(m)] ?? []).filter(([at]) => at >= Date.now() - windowSeconds * 1000),
  }))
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
      }).catch(() => { if (alive) setError('Chart renderer unavailable.') })
    return () => { alive = false; resize?.disconnect(); chart.current?.dispose(); chart.current = null }
  }, [])
  useEffect(() => {
    chart.current?.setOption({
      grid: { top: 14, left: 64, bottom: 30, right: 20 },
      xAxis: { type: 'time', axisLabel: { color: '#9eb3c4' } },
      yAxis: { type: 'value', axisLabel: { color: '#9eb3c4' }, splitLine: { lineStyle: { color: '#263744' } } },
      tooltip: { trigger: 'axis' },
      series,
      animation: false,
    })
  }, [series])
  return <div className="diagnostics">
    {error && <p className="warning">{error}</p>}
    {status !== 'live' && metrics.length > 0 && <p className="warning">Samples may be stale.</p>}
    <div className="metric-options">
      <select aria-label="Metric" value={name} onChange={(e) => setName(e.currentTarget.value)}>
        {[...new Set(metrics.map((m) => m.name))].map((label) => <option key={label}>{label}</option>)}
      </select>
      <select aria-label="Time window" value={windowSeconds} onChange={(e) => setWindow(Number(e.currentTarget.value))}>
        <option value={30}>30 seconds</option><option value={60}>1 minute</option><option value={120}>2 minutes</option>
      </select>
    </div>
    <div className="metric-chart" ref={chartRef} />
    <table><thead><tr><th>Metric</th><th>Scope</th><th>Value</th><th>Unit</th><th>Type</th><th>Source</th><th>Sampled</th></tr></thead>
      <tbody>{metrics.map((m) => <tr key={keyFor(m)}><td>{m.name}</td><td>{m.scope}</td><td>{m.value}</td><td>{m.unit}</td>
        <td>{m.type}</td><td>{m.source}</td><td>{new Date(m.sampledAt).toLocaleTimeString()}</td></tr>)}</tbody>
    </table>
  </div>
}
