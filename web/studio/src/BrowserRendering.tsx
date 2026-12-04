import { useEffect, useRef, useState } from 'react'
import { measureBrowserRendering, type BrowserRenderReport } from './renderMetrics'

export function BrowserRendering({ live }: { live: boolean }) {
  const active = useRef<AbortController | undefined>(undefined)
  const [report, setReport] = useState<BrowserRenderReport>()
  const [pending, setPending] = useState(false)
  const [error, setError] = useState('')
  useEffect(() => () => active.current?.abort(), [])
  useEffect(() => {
    if (live || !active.current) return
    active.current.abort()
    active.current = undefined
    setPending(false)
    setError('The live viewport disconnected during measurement.')
  }, [live])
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
    <button type="button" onClick={() => void measure()} disabled={pending || !live}>Measure browser rendering</button>
    {pending && <p role="status">Measuring live map rendering</p>}
    {error && <p className="warning" role="alert">{error}</p>}
    {report && <>
      <dl className="admin-scope">
        <div><dt>Browser animation callbacks/s</dt><dd>{report.browserCallbacksPerSecond.toFixed(2)}</dd></div>
        <div><dt>Map render submissions/s</dt><dd>{report.renderSubmissionsPerSecond.toFixed(2)}</dd></div>
        <div><dt>Map paint CPU P95</dt><dd>{report.paintCpuP95Ms.toFixed(3)} ms</dd></div>
        <div><dt>Peak entity markers drawn</dt><dd>{report.maxVisibleEntities}</dd></div>
        <div><dt>JavaScript heap</dt><dd>{report.jsHeapAfterBytes?.toLocaleString() ?? 'Unavailable'}{report.jsHeapAfterBytes ? ' bytes' : ''}</dd></div>
      </dl>
      <button type="button" onClick={download}>Export browser metrics</button>
    </>}
  </details>
}
