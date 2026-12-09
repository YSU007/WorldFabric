import { useEffect, useRef, useState } from 'react'
import { request, verificationDefinitionsSchema } from './protocol'
import type { TestReport, VerificationDefinition } from './protocol'
import { historySchema, runTests, suitesSchema, testRun } from './testRuns'
import type { StepUpdate, TestRun } from './testRuns'
import type { z } from 'zod'
import { TraceWaterfall } from './TraceExplorer'

const managedPrefix = 'experiment:'
const statusLabel = { passed: 'Passed', failed: 'Failed', blocked: 'Blocked' }
const stepStatusLabel = { passed: 'Pass', failed: 'Fail', blocked: 'Blocked' }

function title(run: TestRun) {
  return run.scenario?.scenario ?? run.suite?.suite ?? ''
}

function outcome(run: TestRun) {
  return run.scenario ?? run.suite
}

export function TestLab({ current, onReplay, liveSession, selectedPlayer }: {
  current?: string; onReplay?: () => void; liveSession?: string; selectedPlayer?: string | null
}) {
  const [catalog, setCatalog] = useState<VerificationDefinition[]>([])
  const [suites, setSuites] = useState<z.infer<typeof suitesSchema>>([])
  const [history, setHistory] = useState<TestRun[]>([])
  const [loadingCatalog, setLoadingCatalog] = useState(true)
  const [catalogError, setCatalogError] = useState('')
  const [catalogAttempt, retryCatalog] = useState(0)
  const [selection, setSelection] = useState(current ?? '')
  const [confirmed, setConfirmed] = useState(false)
  const managed = selection.startsWith(managedPrefix)
  const definition = catalog.find((item) => item.id === (managed ? selection.slice(managedPrefix.length) : selection))
  const knownSelection = !!definition || suites.some((suite) => selection === ('suite:' + suite.id))
  const confirmation = definition?.tags?.includes('migration')
    ? 'Confirm migration in a new isolated Runtime'
    : 'Confirm fault experiment in a new isolated Runtime'

  const [run, setRun] = useState<TestRun>()
  const [steps, setSteps] = useState<StepUpdate[]>([])
  const [pending, setPending] = useState(false)
  const [cancelled, setCancelled] = useState(false)
  const [error, setError] = useState('')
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
      if (!abort.signal.aborted) setCatalogError(err.message)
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
    if (!knownSelection || (managed && !confirmed)) return
    const controller = new AbortController()
    active.current = controller
    setPending(true)
    setRun(undefined)
    setSteps([])
    setError('')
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
      else setError(err instanceof Error ? err.message : 'Scenario test failed to start.')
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
    setError('')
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
      else setError(failure instanceof Error ? failure.message : 'Live World verification failed.')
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
  return <section className="test-lab" aria-label="Test Lab">
    {liveSession && <button type="button" disabled={pending} onClick={() => void verifyCurrentWorld()}>Verify current Live World</button>}
    <div className="play-controls">
      <select aria-label="Test scenario" value={selection} disabled={loadingCatalog || !catalog.length && !suites.length} onChange={(event) => {
        setSelection(event.currentTarget.value)
        setConfirmed(false)
      }}>
        <optgroup label="Scenarios">
          {catalog.filter((definition) => !definition.managed).map((definition) =>
            <option key={definition.id} value={definition.id}>{definition.name}</option>)}
        </optgroup>
        {catalog.some((definition) => definition.managed) && <optgroup label="Isolated distributed Runtime">
          {catalog.filter((definition) => definition.managed).map((definition) =>
            <option key={definition.id} value={managedPrefix + definition.id}>{definition.name}</option>)}
        </optgroup>}
        {suites.length > 0 && <optgroup label="Suites">
          {suites.map((suite) => <option key={suite.id} value={`suite:${suite.id}`}>{suite.name}</option>)}
        </optgroup>}
      </select>
      {managed && <label><input type="checkbox" checked={confirmed}
        onChange={(event) => setConfirmed(event.currentTarget.checked)} /> {confirmation}</label>}
      <button className="primary" disabled={!knownSelection || pending || (managed && !confirmed)} onClick={() => void verify()}>Run assertions</button>
      {pending && <button onClick={() => active.current?.abort()}>Cancel test</button>}
      {run && <>
        <button onClick={() => exportReport(run)}>Export JSON</button>
        <a href={'/studio/v1/verify/history/' + encodeURIComponent(run.id) + '/junit'} download>Export JUnit</a>
        {onReplay && current && run.scenario?.scenario === current &&
          <button onClick={onReplay}>Open live viewport recording</button>}
      </>}
      {pending && <span role="status">{latest ? `${latest.scenario} · ${latest.step.name}` : 'Starting isolated test…'}</span>}
      {cancelled && <span role="status">Test cancelled</span>}
      {result && <span role="status" className={result.passed ? 'ok' : 'warning'}>
        {statusLabel[result.status ?? (result.passed ? 'passed' : 'failed')]}
        {' · '}{Math.max(0, Date.parse(result.finishedAt) - Date.parse(result.startedAt)) / 1000}s</span>}
    </div>
    {loadingCatalog && <p className="module-empty" role="status">Loading available tests.</p>}
    {catalogError && <div className="module-empty">
      <p className="warning" role="alert">{catalogError}</p>
      <button onClick={() => { setCatalogError(''); setLoadingCatalog(true); retryCatalog((attempt) => attempt + 1) }}>Retry loading tests</button>
    </div>}
    {!loadingCatalog && !catalogError && !catalog.length && !suites.length && <p className="module-empty">No tests are registered.</p>}
    {definition?.description && <p className="module-empty">{definition.description}
      {!!definition.tags?.length && <small> · {definition.tags.join(' · ')}</small>}</p>}
    {error && <p className="warning module-empty" role="alert">{error}</p>}
    {run?.auditRecorded === false && <p role="alert" className="warning">The experiment outcome could not be written to Sandbox audit.</p>}
    {run?.scenario && <StepResults report={run.scenario} />}
    {run?.suite && <>
      {run.suite.details && <p className="warning">{run.suite.details}</p>}
      {run.suite.reports.map((report) => <section key={report.instanceId ?? report.scenario} aria-label={report.scenario}>
        <h3>{report.scenario}</h3>
        <StepResults report={report} />
      </section>)}
    </>}
    {history.length > 0 && <details>
      <summary>Recent runs</summary>
      <ul>{history.map((saved) => <li key={saved.id}>
        <button disabled={pending} onClick={() => { setRun(saved); setCancelled(false); setError('') }}>{title(saved)}</button>
        {' · '}{new Date(outcome(saved)?.finishedAt ?? '').toLocaleTimeString()}
      </li>)}</ul>
    </details>}
  </section>
}

export function StepResults({ report }: { report: TestReport }) {
  const evidence = report.evidence
  return <><ul>{report.steps ? report.steps.map((step) => <li key={step.id}>
    <span className={step.passed ? 'ok' : 'warning'}>{stepStatusLabel[step.status]}</span>
    {' '}{step.name} · {step.kind} · {Date.parse(step.finishedAt) - Date.parse(step.startedAt)} ms
    {step.details && <small>{step.details}</small>}
  </li>) : report.assertions.map((item) => <li key={item.name}><span className={item.passed ? 'ok' : 'warning'}>
    {item.passed ? 'Pass' : 'Fail'}</span> {item.name}{item.details && <small>{item.details}</small>}</li>)}</ul>
    {evidence && <details>
      <summary>Runtime evidence</summary>
      <p>{evidence.worldId} / {evidence.spaceId}{evidence.entityId && ` · Entity ${evidence.entityId}`}</p>
      {evidence.events && <ul aria-label="Captured native events">{evidence.events.map((event) => <li key={event.eventId}>
        <details><summary>{event.type} · {event.sourceId} · {event.timestamp}</summary>
          <pre>{JSON.stringify(event, null, 2)}</pre>
        </details>
      </li>)}</ul>}
      {evidence.traces?.map((trace) => <details key={trace.traceId} aria-label="Captured Runtime trace" className="trace-explorer">
        <summary>Captured trace <code>{trace.traceId}</code></summary>
        <TraceWaterfall report={trace} />
      </details>)}
      {evidence.measurements && <ul aria-label="Scenario measurements">{evidence.measurements.map((measurement) =>
        <li key={measurement.source + '/' + measurement.name}>{measurement.name} · {measurement.value} {measurement.unit} · {measurement.source}</li>
      )}</ul>}
      {evidence.metrics && <ul aria-label="Captured runtime metrics">{evidence.metrics.map((metric) => <li key={metric.name}>
        {metric.name} · {metric.value} {metric.unit} · {metric.source} · {metric.sampledAt}
      </li>)}</ul>}
    </details>}
  </>
}
