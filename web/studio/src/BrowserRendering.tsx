import { useI18n } from './i18n'
import { useEffect, useRef, useState } from 'react'
import { measureBrowserRendering, type BrowserRenderReport } from './renderMetrics'
import { useWorld } from './store'

const operationLabels = {
  entityUpdate: 'render.entity',
  tileUpdate: 'render.tile',
  pointerSubmission: 'render.pointer',
  keyboardPanSubmission: 'render.keyboard',
  gizmoSubmission: 'render.gizmo',
} as const

export function BrowserRendering({ live }: { live: boolean }) {
  const { t, locale, number } = useI18n()
  const precision = (value: number, digits: number) => value.toLocaleString(locale, {
    minimumFractionDigits: digits, maximumFractionDigits: digits,
  })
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
    <summary>{t('render.title')}</summary>
    <dl className="admin-scope">
      <div><dt>{t('render.transitions')}</dt><dd data-testid="live-observation-lod-transitions">{number(transitions)}</dd></div>
    </dl>
    <button type="button" onClick={() => void measure()} disabled={pending || !live}>{t('render.measure')}</button>
    {pending && <p role="status">{t('render.measuring')}</p>}
    {error && <p className="warning" role="alert">{error}</p>}
    {report && <>
      <dl className="admin-scope">
        <div><dt>{t('render.callbackRate')}</dt><dd>{precision(report.browserCallbacksPerSecond, 2)}</dd></div>
        <div><dt>{t('render.submitRate')}</dt><dd>{precision(report.renderSubmissionsPerSecond, 2)}</dd></div>
        <div><dt>{t('render.cpuP95')}</dt><dd>{precision(report.paintCpuP95Ms, 3)} ms</dd></div>
        <div><dt>{t('render.gpuP95')}</dt><dd>{report.gpuSubmissions
          ? t('render.gpuResult', { duration: precision(report.gpuSubmissions.p95Ms, 3), count: number(report.gpuSubmissions.samples) })
          : t('common.unavailable')}</dd></div>
        <div><dt>{t('render.peak')}</dt><dd>{number(report.maxVisibleEntities)}</dd></div>
        <div><dt>{t('render.lodSample')}</dt><dd>{number(report.observationLODTransitions)}</dd></div>
        <div><dt>{t('render.activeSample')}</dt><dd>{precision(report.liveObservationMs / 1000, 2)} / {precision(report.elapsedMs / 1000, 2)} s</dd></div>
        <div><dt>{t('render.longTasks')}</dt><dd>{report.mainThreadLongTasks
          ? t('render.longResult', { count: number(report.mainThreadLongTasks.count), duration: precision(report.mainThreadLongTasks.totalMs, 1) })
          : t('common.unavailable')}</dd></div>
        <div><dt>{t('render.heap')}</dt><dd>{report.jsHeapAfterBytes === undefined ? t('common.unavailable') : t('render.heapBytes', { bytes: number(report.jsHeapAfterBytes) })}</dd></div>
        {report.reactCommits && <div><dt>{t('render.reactCommits')}</dt><dd>{t('render.reactResult', { count: number(report.reactCommits.renderCpu.samples), duration: precision(report.reactCommits.renderCpu.p95Ms, 3) })}</dd></div>}
        {Object.entries(operationLabels).map(([id, label]) => {
          const duration = report.operationDurations?.[id as keyof typeof operationLabels]
          return <div key={id}><dt>{t(label)}</dt><dd>{duration
            ? t('render.durationResult', { duration: precision(duration.p95Ms, 3), count: number(duration.retainedSamples) })
            : t('render.noSamples')}</dd></div>
        })}
      </dl>
      <button type="button" onClick={download}>{t('render.export')}</button>
    </>}
  </details>
}
