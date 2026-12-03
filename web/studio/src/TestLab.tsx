import { useEffect, useState } from 'react'
import { definitionsSchema, reportSchema, request } from './protocol'
import type { Definition, TestReport } from './protocol'

export function TestLab({ current }: { current?: string }) {
  const [catalog, setCatalog] = useState<Definition[]>([])
  const [scenario, setScenario] = useState(current ?? '')
  const [report, setReport] = useState<TestReport>()
  const [pending, setPending] = useState(false)
  const [error, setError] = useState('')
  useEffect(() => {
    const abort = new AbortController()
    request('/scenarios', definitionsSchema, { signal: abort.signal })
      .then((definitions) => {
        if (abort.signal.aborted) return
        setCatalog(definitions)
        setScenario((selected) => selected || definitions[0]?.id || '')
      })
      .catch((err: Error) => { if (!abort.signal.aborted) setError(err.message) })
    return () => abort.abort()
  }, [])
  async function verify() {
    setPending(true)
    setReport(undefined)
    setError('')
    try {
      setReport(await request('/verify', reportSchema, {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ id: scenario }),
      }))
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Scenario test failed to start.')
    } finally {
      setPending(false)
    }
  }
  function exportReport(current: TestReport) {
    const link = document.createElement('a')
    const file = new Blob([JSON.stringify(current, null, 2)], { type: 'application/json' })
    link.href = URL.createObjectURL(file)
    link.download = `${current.scenario}-result.json`
    link.click()
    setTimeout(() => URL.revokeObjectURL(link.href), 1000)
  }
  return <section className="test-lab" aria-label="Test Lab">
    <div className="play-controls">
      <select aria-label="Test scenario" value={scenario} onChange={(e) => setScenario(e.currentTarget.value)}>
        {catalog.map((definition) => <option key={definition.id} value={definition.id}>{definition.name}</option>)}
      </select>
      <button className="primary" disabled={!scenario || pending} onClick={() => void verify()}>Run assertions</button>
      {report && <button onClick={() => exportReport(report)}>Export JSON</button>}
      {pending && <span role="status">Running in an isolated world…</span>}
      {report && <span role="status" className={report.passed ? 'ok' : 'warning'}>{report.passed ? 'Passed' : 'Failed'}
        {' · '}{Math.max(0, Date.parse(report.finishedAt) - Date.parse(report.startedAt)) / 1000}s</span>}
    </div>
    {error && <p className="warning module-empty" role="alert">{error}</p>}
    <ul>{report?.assertions.map((item) => <li key={item.name}><span className={item.passed ? 'ok' : 'warning'}>
      {item.passed ? 'Pass' : 'Fail'}</span> {item.name}{item.details && <small>{item.details}</small>}</li>)}</ul>
  </section>
}
