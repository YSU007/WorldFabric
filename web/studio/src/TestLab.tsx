import { scenarioStepText, scenarioText } from './scenarioText'
import { useI18n } from './i18n'
import { StudioError } from './i18n/StudioError'
import { useEffect, useRef, useState } from 'react'
import { request, verificationDefinitionsSchema } from './protocol'
import type { TestReport, VerificationDefinition } from './protocol'
import { historySchema, runTests, suitesSchema, testRun } from './testRuns'
import type { StepUpdate, TestRun } from './testRuns'
import type { z } from 'zod'
import { TraceWaterfall } from './TraceExplorer'

const managedPrefix = 'experiment:'

function title(run: TestRun) {
  return run.scenario?.scenario ?? run.suite?.suite ?? ''
}

function outcome(run: TestRun) {
  return run.scenario ?? run.suite
}

export function TestLab({ current, onReplay, liveSession, selectedPlayer }: {
  current?: string; onReplay?: () => void; liveSession?: string; selectedPlayer?: string | null
}) {
  const { t, locale, number } = useI18n()
  const [catalog, setCatalog] = useState<VerificationDefinition[]>([])
  const [suites, setSuites] = useState<z.infer<typeof suitesSchema>>([])
  const [history, setHistory] = useState<TestRun[]>([])
  const [loadingCatalog, setLoadingCatalog] = useState(true)
  const [catalogError, setCatalogError] = useState<unknown>()
  const [catalogAttempt, retryCatalog] = useState(0)
  const [selection, setSelection] = useState(current ?? '')
  const [confirmed, setConfirmed] = useState(false)
  const managed = selection.startsWith(managedPrefix)
  const definition = catalog.find((item) => item.id === (managed ? selection.slice(managedPrefix.length) : selection))
  const knownSelection = !!definition || suites.some((suite) => selection === ('suite:' + suite.id))
  const confirmation = definition?.tags?.includes('migration')
    ? t('tests.confirmMigration')
    : t('tests.confirmFault')

  const [run, setRun] = useState<TestRun>()
  const [steps, setSteps] = useState<StepUpdate[]>([])
  const [pending, setPending] = useState(false)
  const [cancelled, setCancelled] = useState(false)
  const [error, setError] = useState<unknown>()
  const active = useRef<AbortController | null>(null)

  useEffect(() => {
    const abort = new AbortController()
    const options = { signal: abort.signal }
    Promise.all([
      request('/verify/catalog', verificationDefinitionsSchema, options),
      request('/verify/suites', suitesSchema, options),
      request('/verify/history', historySchema, options),
    ]).then(([definitions, suites, recent]) => {
      if (abort.signal.aborted) return
      setCatalog(definitions)
      setSuites(suites)
      setHistory(recent)
      setSelection((selected) => {
        const choices = [
          ...definitions.map((definition) => (definition.managed ? managedPrefix : '') + definition.id),
          ...suites.map((suite) => 'suite:' + suite.id),
        ]
        return choices.includes(selected) ? selected : choices[0] ?? ''
      })
    }).catch((err: Error) => {
      if (!abort.signal.aborted) setCatalogError(err)
    }).finally(() => {
      if (!abort.signal.aborted) setLoadingCatalog(false)
    })
    return () => {
      abort.abort()
      active.current?.abort()
      active.current = null
    }
  }, [catalogAttempt])

  async function verify() {
    if (liveSession || pending || !knownSelection || (managed && !confirmed)) return
    const controller = new AbortController()
    active.current = controller
    setPending(true)
    setRun(undefined)
    setSteps([])
    setError(undefined)
    setCancelled(false)
    try {
      const input = managed ? { experiment: selection.slice(managedPrefix.length), confirm: true as const }
        : selection.startsWith('suite:') ? { suite: selection.slice(6) } : { scenario: selection }
      setConfirmed(false)
      const result = await runTests(input, controller.signal, (step) => setSteps((current) => [...current, step]))
      if (active.current === controller) {
        setRun(result)
        setHistory((recent) => [result, ...recent.filter((saved) => saved.id !== result.id)].slice(0, 12))
      }
    } catch (err) {
      if (active.current !== controller) return
      if (controller.signal.aborted) setCancelled(true)
      else setError(err)
    } finally {
      if (active.current === controller) {
        active.current = null
        setPending(false)
      }
    }
  }

  async function verifyCurrentWorld() {
    if (!liveSession || pending) return
    const controller = new AbortController()
    active.current = controller
    setPending(true)
    setRun(undefined)
    setSteps([])
    setError(undefined)
    setCancelled(false)
    try {
      const result = await request('/live-world/' + encodeURIComponent(liveSession) + '/verify', testRun, {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, signal: controller.signal,
        body: JSON.stringify({ entity: selectedPlayer || undefined }),
      })
      if (active.current === controller) {
        setRun(result)
        setHistory((recent) => [result, ...recent.filter((saved) => saved.id !== result.id)].slice(0, 12))
      }
    } catch (failure) {
      if (active.current !== controller) return
      if (controller.signal.aborted) setCancelled(true)
      else setError(failure)
    } finally {
      if (active.current === controller) {
        active.current = null
        setPending(false)
      }
    }
  }

  function exportReport(current: TestRun) {
    const link = document.createElement('a')
    const result = outcome(current)
    const report = current.auditId ? { ...result, auditId: current.auditId, auditRecorded: current.auditRecorded } : result
    const file = new Blob([JSON.stringify(report, null, 2)], { type: 'application/json' })
    link.href = URL.createObjectURL(file)
    link.download = `${title(current)}-result.json`
    link.click()
    setTimeout(() => URL.revokeObjectURL(link.href), 1000)
  }

  const result = run ? outcome(run) : undefined
  const latest = steps.at(-1)
  return <section className="test-lab" aria-label={t('nav.tests')}>
    {liveSession && <div className="play-controls">
      <button type="button" disabled={pending} onClick={() => void verifyCurrentWorld()}>{t('tests.verifyLiveWorld')}</button>
      <p>{t('tests.liveReservation')}</p>
    </div>}
    <div className="play-controls">
      {!liveSession && <>
      <select aria-label={t('tests.scenario')} value={selection} disabled={loadingCatalog || !catalog.length && !suites.length} onChange={(event) => {
        setSelection(event.currentTarget.value)
        setConfirmed(false)
      }}>
        <optgroup label={t('tests.scenarios')}>
          {catalog.filter((definition) => !definition.managed).map((definition) =>
            <option key={definition.id} value={definition.id}>{scenarioText(locale, definition.id, 'name', definition.name)}</option>)}
        </optgroup>
        {catalog.some((definition) => definition.managed) && <optgroup label={t('tests.isolated')}>
          {catalog.filter((definition) => definition.managed).map((definition) =>
            <option key={definition.id} value={managedPrefix + definition.id}>{scenarioText(locale, definition.id, 'name', definition.name)}</option>)}
        </optgroup>}
        {suites.length > 0 && <optgroup label={t('tests.suites')}>
          {suites.map((suite) => <option key={suite.id} value={`suite:${suite.id}`}>{suite.name}</option>)}
        </optgroup>}
      </select>
      {managed && <label><input type="checkbox" checked={confirmed}
        onChange={(event) => setConfirmed(event.currentTarget.checked)} /> {confirmation}</label>}
      <button className="primary" disabled={!knownSelection || pending || (managed && !confirmed)} onClick={() => void verify()}>{t('tests.run')}</button>
      </>}
      {pending && <button onClick={() => active.current?.abort()}>{t('tests.cancel')}</button>}
      {run && <>
        <button onClick={() => exportReport(run)}>{t('tests.exportJson')}</button>
        <a href={'/studio/v1/verify/history/' + encodeURIComponent(run.id) + '/junit'} download>{t('tests.exportJunit')}</a>
        {onReplay && current && run.scenario?.scenario === current &&
          <button onClick={onReplay}>{t('tests.liveRecording')}</button>}
      </>}
      {pending && <span role="status">{latest ? `${latest.scenario} · ${scenarioStepText(locale, latest.step)}` : t('tests.starting')}</span>}
      {cancelled && <span role="status">{t('tests.cancelled')}</span>}
      {result && <span role="status" className={result.passed ? 'ok' : 'warning'}>
        {t(`tests.status.${result.status ?? (result.passed ? 'passed' : 'failed')}`)}
        {' · '}{t('tests.seconds', { value: number(Math.max(0, Date.parse(result.finishedAt) - Date.parse(result.startedAt)) / 1000) })}</span>}
    </div>
    {loadingCatalog && <p className="module-empty" role="status">{t('tests.load')}</p>}
    {Boolean(catalogError) && <div className="module-empty">
      <StudioError reason={catalogError} />
      <button onClick={() => { setCatalogError(undefined); setLoadingCatalog(true); retryCatalog((attempt) => attempt + 1) }}>{t('tests.retry')}</button>
    </div>}
    {!loadingCatalog && !catalogError && !catalog.length && !suites.length && <p className="module-empty">{t('tests.empty')}</p>}
    {!liveSession && definition?.description && <p className="module-empty">{scenarioText(locale, definition.id, 'description', definition.description)}
      {!!definition.tags?.length && <small> · {definition.tags.join(' · ')}</small>}</p>}
    {Boolean(error) && <StudioError reason={error} />}
    {run?.auditRecorded === false && <p role="alert" className="warning">{t('tests.auditError')}</p>}
    {run?.scenario && <StepResults report={run.scenario} />}
    {run?.suite && <>
      {run.suite.details && <p className="warning">{run.suite.details}</p>}
      {run.suite.reports.map((report) => <section key={report.instanceId ?? report.scenario} aria-label={report.scenario}>
        <h3>{report.scenario}</h3>
        <StepResults report={report} />
      </section>)}
    </>}
    {history.length > 0 && <details>
      <summary>{t('tests.recent')}</summary>
      <ul>{history.map((saved) => <li key={saved.id}>
        <button disabled={pending} onClick={() => { setRun(saved); setCancelled(false); setError(undefined) }}>{scenarioText(locale, title(saved), 'name', title(saved))}</button>
        {' · '}{new Date(outcome(saved)?.finishedAt ?? '').toLocaleTimeString(locale)}
      </li>)}</ul>
    </details>}
  </section>
}

const stepKindMessages = {
  setup: 'tests.kind.setup',
  command: 'tests.kind.command',
  assertion: 'tests.kind.assertion',
  await: 'tests.kind.await',
  cleanup: 'tests.kind.cleanup',
} as const

export function StepResults({ report }: { report: TestReport }) {
  const { t, number, locale } = useI18n()
  const evidence = report.evidence
  return <><ul>{report.steps ? report.steps.map((step) => <li key={step.id} title={step.name}>
    <span className={step.passed ? 'ok' : 'warning'}>{t(`tests.step.${step.status}`)}</span>
    {' '}{scenarioStepText(locale, step)} · {t(stepKindMessages[step.kind])} · {t('observation.milliseconds', { value: number(Date.parse(step.finishedAt) - Date.parse(step.startedAt)) })}
    {step.details && <small>{step.details}</small>}
  </li>) : report.assertions.map((item) => <li key={item.name}><span className={item.passed ? 'ok' : 'warning'}>
    {t(item.passed ? 'tests.step.passed' : 'tests.step.failed')}</span> {item.name}{item.details && <small>{item.details}</small>}</li>)}</ul>
    {evidence && <details>
      <summary>{t('tests.evidence')}</summary>
      <p>{evidence.worldId} / {evidence.spaceId}{evidence.entityId && ' · ' + t('inspector.entityName', { id: evidence.entityId })}</p>
      {evidence.events && <ul aria-label={t('tests.nativeEvents')}>{evidence.events.map((event) => <li key={event.eventId}>
        <details><summary>{event.type} · {event.sourceId} · {event.timestamp}</summary>
          <pre>{JSON.stringify(event, null, 2)}</pre>
        </details>
      </li>)}</ul>}
      {evidence.traces?.map((trace) => <details key={trace.traceId} aria-label={t('tests.runtimeTrace')} className="trace-explorer">
        <summary>{t('tests.trace')} <code>{trace.traceId}</code></summary>
        <TraceWaterfall report={trace} />
      </details>)}
      {evidence.measurements && <ul aria-label={t('tests.measurements')}>{evidence.measurements.map((measurement) =>
        <li key={measurement.source + '/' + measurement.name}>{measurement.name} · {measurement.value} {measurement.unit} · {measurement.source}</li>
      )}</ul>}
      {evidence.metrics && <ul aria-label={t('tests.runtimeMetrics')}>{evidence.metrics.map((metric) => <li key={metric.name}>
        {metric.name} · {metric.value} {metric.unit} · {metric.source} · {metric.sampledAt}
      </li>)}</ul>}
    </details>}
  </>
}
