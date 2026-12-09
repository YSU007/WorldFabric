import { useEffect, useRef, useState } from 'react'
import { measureBrowserRendering, type BrowserRenderReport } from './renderMetrics'
import { useWorld } from './store'

const operationLabels = {
  entityUpdate: 'Entity state update',
  tileUpdate: 'Tile decode and update',
  pointerSubmission: 'Map pointer to render submission',
  keyboardPanSubmission: 'Keyboard pan to render submission',
  gizmoSubmission: 'AOI drag to render submission',
} as const

export function BrowserRendering({ live }: { live: boolean }) {
  const active = useRef<AbortController | undefined>(undefined)
  const [report, setReport] = useState<BrowserRenderReport>()
  const [pending, setPending] = useState(false)
  const [error, setError] = useState('')
  const transitions = useWorld((state) => state.observationLODTransitions)
  useEffect(() => () => active.current?.abort(), [])
  async function measure() {
    const controller = new AbortController()
    active.current = controller
    setPending(true)
    setReport(undefined)
    setError('')
    try {
      const result = await measureBrowserRendering(controller.signal)
      if (!controller.signal.aborted) setReport(result)
    } catch (failure) {
      if (!controller.signal.aborted) setError(failure instanceof Error ? failure.message : 'Browser measurement failed.')
    } finally {
      if (!controller.signal.aborted) setPending(false)
      if (active.current === controller) active.current = undefined
    }
  }
  function download() {
    if (!report) return
    const link = document.createElement('a')
    link.href = URL.createObjectURL(new Blob([JSON.stringify(report, null, 2)], { type: 'application/json' }))
    link.download = 'worldfabric-browser-rendering.json'
    link.click()
    setTimeout(() => URL.revokeObjectURL(link.href), 1000)
  }
  return <details className="browser-rendering">
    <summary>Browser rendering</summary>
    <dl className="admin-scope">
      <div><dt>Live observation LOD transitions</dt><dd data-testid="live-observation-lod-transitions">{transitions}</dd></div>
    </dl>
    <button type="button" onClick={() => void measure()} disabled={pending || !live}>Measure browser rendering</button>
    {pending && <p role="status">Measuring live map rendering</p>}
    {error && <p className="warning" role="alert">{error}</p>}
    {report && <>
      <dl className="admin-scope">
        <div><dt>Browser animation callbacks/s</dt><dd>{report.browserCallbacksPerSecond.toFixed(2)}</dd></div>
        <div><dt>Map render submissions/s</dt><dd>{report.renderSubmissionsPerSecond.toFixed(2)}</dd></div>
        <div><dt>Map paint CPU P95</dt><dd>{report.paintCpuP95Ms.toFixed(3)} ms</dd></div>
        <div><dt>Map WebGL draw elapsed P95</dt><dd>{report.gpuSubmissions
          ? `${report.gpuSubmissions.p95Ms.toFixed(3)} ms · ${report.gpuSubmissions.samples} samples`
          : 'Unavailable'}</dd></div>
        <div><dt>Peak entity markers drawn</dt><dd>{report.maxVisibleEntities}</dd></div>
        <div><dt>LOD transitions in sample</dt><dd>{report.observationLODTransitions}</dd></div>
        <div><dt>Live observation in sample</dt><dd>{(report.liveObservationMs / 1000).toFixed(2)} / {(report.elapsedMs / 1000).toFixed(2)} s</dd></div>
        <div><dt>Main-thread long tasks</dt><dd>{report.mainThreadLongTasks
          ? `${report.mainThreadLongTasks.count} · ${report.mainThreadLongTasks.totalMs.toFixed(1)} ms total`
          : 'Unavailable'}</dd></div>
        <div><dt>JavaScript heap</dt><dd>{report.jsHeapAfterBytes?.toLocaleString() ?? 'Unavailable'}{report.jsHeapAfterBytes ? ' bytes' : ''}</dd></div>
        {report.reactCommits && <div><dt>React commits</dt><dd>{report.reactCommits.renderCpu.samples} commits · render CPU P95 {report.reactCommits.renderCpu.p95Ms.toFixed(3)} ms</dd></div>}
        {Object.entries(operationLabels).map(([id, label]) => {
          const duration = report.operationDurations?.[id as keyof typeof operationLabels]
          return <div key={id}><dt>{label}</dt><dd>{duration
            ? `P95 ${duration.p95Ms.toFixed(3)} ms · ${duration.retainedSamples} samples`
            : 'No samples'}</dd></div>
        })}
      </dl>
      <button type="button" onClick={download}>Export browser metrics</button>
    </>}
  </details>
}
