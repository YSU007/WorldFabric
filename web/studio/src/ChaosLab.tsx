import { useEffect, useRef, useState } from 'react'
import { z } from 'zod'
import { APIError, experimentProcessSchema, isPermissionDenied, recoveryReportSchema, request, sandboxAuditSchema } from './protocol'
import type { ExperimentProcessEvent, RecoveryReport, SandboxAudit } from './protocol'
import { StepResults } from './TestLab'
import { TraceWaterfall } from './TraceExplorer'

const workerConfirmation = 'Confirm crash of the West Worker created by this experiment'
const experimentsByID: Record<string, { label: string; confirmation: string }> = {
  'worker-crash-recovery': { label: 'Worker crash and restart', confirmation: workerConfirmation },
  'standby-authority-takeover': { label: 'Standby authority takeover', confirmation: workerConfirmation },
  'storage-outage-recovery': { label: 'Storage outage and recovery', confirmation: 'Confirm stop of the etcd member created by this experiment' },
  'gateway-session-after-worker-failure': { label: 'Gateway session after Worker failure', confirmation: workerConfirmation },
  'worker-link-recovery': { label: 'Worker command link delay and recovery', confirmation: 'Confirm delay and interruption of this experiment’s East command link' },
  'migration-source-failure': { label: 'Source failure after destination Ready', confirmation: 'Confirm crash of the West Worker while its migration reply is held' },
}

const sandboxEntryLabel = { 'live-world-sandbox': 'Live World Sandbox', 'chaos-lab': 'Chaos Lab', 'test-lab': 'Test Lab', 'load-lab': 'Load Lab' }

function milliseconds(value: string) {
  return (Number(BigInt(value)) / 1_000_000).toFixed(1) + ' ms'
}

export function ChaosLab({ experiments, initialExperiment }: { experiments: string[]; initialExperiment?: string }) {
  const visible = experiments.filter((id) => experimentsByID[id])
  const [selected, setSelected] = useState(initialExperiment && visible.includes(initialExperiment) ? initialExperiment : visible[0] ?? '')
  const [confirmed, setConfirmed] = useState(false)
  const [pending, setPending] = useState(false)
  const [result, setResult] = useState<RecoveryReport>()
  const [processes, setProcesses] = useState<ExperimentProcessEvent[]>([])
  const [processesDropped, setProcessesDropped] = useState(0)
  const [processIssue, setProcessIssue] = useState('')
  const [message, setMessage] = useState('')
  const [error, setError] = useState('')
  const active = useRef<AbortController | null>(null)

  useEffect(() => () => {
    active.current?.abort()
    active.current = null
  }, [])

  useEffect(() => {
    if (!pending) return
    const abort = new AbortController()
    let retry: ReturnType<typeof setTimeout> | undefined
    async function poll() {
      try {
        const status = await request('/chaos/status', experimentProcessSchema, { signal: abort.signal })
        if (abort.signal.aborted) return
        setProcessIssue('')
        if (status.experiment === selected && status.state === 'running') {
          setProcesses(status.processes)
          setProcessesDropped(status.dropped ?? 0)
        }
      } catch (error) {
        if (abort.signal.aborted) return
        const denied = isPermissionDenied(error)
        const unsupported = error instanceof APIError && error.code === 'unsupported'
        if (denied || unsupported) {
          setProcesses([])
          setProcessesDropped(0)
        }
        setProcessIssue(denied ? 'Permission denied for live process status.' :
          unsupported ? 'Live process status is unsupported.' : 'Live process status unavailable. Retrying.')
      }
      if (!abort.signal.aborted) retry = setTimeout(poll, 250)
    }
    void poll()
    return () => { abort.abort(); clearTimeout(retry) }
  }, [pending, selected])

  async function run() {
    const controller = new AbortController()
    active.current = controller
    setConfirmed(false)
    setPending(true)
    setResult(undefined)
    setProcesses([])
    setProcessesDropped(0)
    setProcessIssue('')
    setMessage('')
    setError('')
    try {
      const report = await request('/chaos/run', recoveryReportSchema, {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, signal: controller.signal,
        body: JSON.stringify({ id: selected, confirm: true }),
      })
      if (active.current === controller) setResult(report)
    } catch (err) {
      if (active.current !== controller) return
      if (controller.signal.aborted) setMessage('Cancellation requested')
      else setError(err instanceof Error ? err.message : 'Experiment could not start.')
    } finally {
      if (active.current === controller) {
        active.current = null
        setPending(false)
      }
    }
  }

  function download(report: RecoveryReport) {
    const exportLink = document.createElement('a')
    exportLink.href = URL.createObjectURL(new Blob([JSON.stringify(report, null, 2)], { type: 'application/json' }))
    exportLink.download = report.scenario + '.json'
    exportLink.click()
    setTimeout(() => URL.revokeObjectURL(exportLink.href), 1000)
  }

  return <section className="test-lab" aria-label="Chaos Lab">
    <div className="play-controls">
      <select aria-label="Fault experiment" value={selected} disabled={pending} onChange={(event) => {
        setSelected(event.currentTarget.value)
        setConfirmed(false)
      }}>
        {visible.map((id) => <option key={id} value={id}>{experimentsByID[id].label}</option>)}
      </select>
      <label><input type="checkbox" checked={confirmed} disabled={pending}
        onChange={(event) => setConfirmed(event.target.checked)} />
        {experimentsByID[selected]?.confirmation}</label>
      <button className="primary" disabled={!selected || !confirmed || pending} onClick={() => void run()}>Run experiment</button>
      {pending && <button onClick={() => active.current?.abort()}>Cancel experiment</button>}
      {result && <button onClick={() => download(result)}>Export JSON</button>}
    </div>
    {pending && <p role="status">Running in an isolated world</p>}
    {pending && processIssue && <p role="alert" className="warning">{processIssue}
      {!!processes.length && ' Previously received process events may be stale.'}
    </p>}
    <ProcessTimeline events={result?.processEvents ?? processes} dropped={result?.processEventsDropped ?? processesDropped}
      visible={pending || !!result} />
    {message && <p role="status">{message}</p>}
    {error && <p role="alert" className="warning">{error}</p>}
    {result && <>
      {!result.auditRecorded && <p role="alert" className="warning">The experiment outcome could not be written to Sandbox audit.</p>}
      <p role="status" className={result.passed ? 'ok' : 'warning'}>
        {result.stopReason === 'deadline_exceeded' ? 'Timed out' : result.stopReason === 'cancelled' ? 'Cancelled'
          : result.status === 'blocked' ? 'Blocked' : result.passed ? 'Passed' : 'Failed'}
      </p>
      <div className="play-controls">
        {result.survivingWorker && <span>Surviving Worker <b>{result.survivingWorker.id}</b> · {result.survivingWorker.ready ? 'Ready' : 'Unavailable'}</span>}
        {result.standbyBeforeFailure && <span>Registered Standby <b>{result.standbyBeforeFailure.id}</b></span>}
        {result.recoveredWorker && <span>Recovered Worker <b>{result.recoveredWorker.id}</b> · {result.recoveredWorker.ready ? 'Ready' : 'Unavailable'}</span>}
        {result.beforeEpoch && result.afterEpoch && <span>Authority Epoch <b>{result.beforeEpoch} → {result.afterEpoch}</b></span>}
        {result.topologyVersion && <span>Canonical topology <b>{result.topologyVersion}</b></span>}
      </div>
      <AvailabilityWindow report={result} />
      <ExperimentTopology samples={result.topology ?? []} />
      {result.migrationId && result.migrationReadyAt && <dl className="admin-scope" aria-label="Migration recovery">
        <div><dt>Migration ID</dt><dd>{result.migrationId}</dd></div>
        <div><dt>Destination Ready</dt><dd><time dateTime={result.migrationReadyAt}>{result.migrationReadyAt}</time></dd></div>
        {result.stoppedAt && <div><dt>Source stopped</dt><dd><time dateTime={result.stoppedAt}>{result.stoppedAt}</time></dd></div>}
        {result.recoveredAt && <div><dt>Commit verified</dt><dd><time dateTime={result.recoveredAt}>{result.recoveredAt}</time></dd></div>}
      </dl>}
      {result.link && <dl className="admin-scope" aria-label="Worker command link">
        <div><dt>Configured delay</dt><dd>{milliseconds(result.link.configuredDelayNs)}</dd></div>
        <div><dt>Observed command duration</dt><dd>{milliseconds(result.link.observedCommandNs)}</dd></div>
        <div><dt>Delayed calls</dt><dd>{result.link.delayedCalls}</dd></div>
        <div><dt>Interrupted calls</dt><dd>{result.link.interruptedCalls}</dd></div>
        <div><dt>Failure response</dt><dd>HTTP {result.link.unavailableHttpStatus}</dd></div>
      </dl>}
      {result.failureTrace && <details className="trace-explorer">
        <summary>Failure trace</summary>
        <TraceWaterfall report={result.failureTrace} />
      </details>}
      {result.gatewaySession && <dl className="admin-scope" aria-label="Gateway session recovery">
        <div><dt>Original position sequence</dt><dd>{result.gatewaySession.beforeSequence}</dd></div>
        {result.gatewaySession.faultHttpStatus && <div><dt>Input during Worker fault</dt><dd>HTTP {result.gatewaySession.faultHttpStatus}</dd></div>}
        {result.gatewaySession.recoveredSequence && <div><dt>Original session resumed</dt><dd>{result.gatewaySession.recoveredSequence}</dd></div>}
        {result.gatewaySession.transportReopened && <div><dt>New client HTTP connection</dt><dd>{result.gatewaySession.reconnectedSequence}</dd></div>}
        {result.gatewaySession.receiptsRetained && <div><dt>Durable input receipts retained</dt><dd>{result.gatewaySession.receiptsRetained}</dd></div>}
        {result.gatewaySession.observerResetSequence && <div><dt>Explicit observer baseline</dt><dd>{result.gatewaySession.observerResetSequence}</dd></div>}
      </dl>}
      {result.managementRecovery && <dl className="admin-scope" aria-label="Management reconnect and resync">
        {result.managementRecovery.watchInterrupted && <div><dt>Original event stream</dt><dd>Interrupted</dd></div>}
        {result.managementRecovery.snapshotUnavailable && <div><dt>Snapshot during fault</dt><dd>Unavailable</dd></div>}
        {result.managementRecovery.currentGeneration && <div><dt>Event stream resumed with new generation</dt>
          <dd>{result.managementRecovery.previousGeneration} → {result.managementRecovery.currentGeneration}</dd></div>}
        {result.managementRecovery.gap?.length ? <div><dt>Resume gap</dt><dd>{result.managementRecovery.gap.join(', ')}</dd></div> : null}
        {result.managementRecovery.snapshotAt && <div><dt>Fresh authoritative snapshot</dt>
          <dd>Entity {result.managementRecovery.entityId} · <time dateTime={result.managementRecovery.snapshotAt}>{result.managementRecovery.snapshotAt}</time></dd></div>}
      </dl>}
      <StorageTimeline report={result} />
      {result.observedGaps?.length ? <p className="warning">Event coverage gap · {result.observedGaps.join(', ')}</p> : null}
      <StepResults report={result} />
    </>}
    <AuditHistory pending={pending} />
  </section>
}

function AuditHistory({ pending }: { pending: boolean }) {
  const [open, setOpen] = useState(false)
  const [audit, setAudit] = useState<SandboxAudit>()
  const [error, setError] = useState('')
  useEffect(() => {
    if (!open) return
    const abort = new AbortController()
    let retry: ReturnType<typeof setTimeout> | undefined
    async function load() {
      try {
        const next = await request('/chaos/audit', sandboxAuditSchema, { signal: abort.signal })
        if (abort.signal.aborted) return
        setAudit(next)
        setError('')
        if (pending) retry = setTimeout(load, 1000)
      } catch (err) {
        if (abort.signal.aborted) return
        if (isPermissionDenied(err) || err instanceof APIError && err.code === 'unsupported') {
          setAudit(undefined)
          setError(err instanceof Error ? err.message : 'Audit history unavailable.')
          return
        }
        setError('Sandbox audit unavailable. Retrying.')
        retry = setTimeout(load, 1000)
      }
    }
    void load()
    return () => { abort.abort(); clearTimeout(retry) }
  }, [open, pending])
  return <details onToggle={(event) => setOpen(event.currentTarget.open)}>
    <summary>Sandbox audit</summary>
    {error && <p role="alert" className="warning">{error}
      {!!audit && ' Previously received audit entries may be stale.'}
    </p>}
    {!error && !audit && open && <p role="status">Loading saved runs</p>}
    {audit?.runs.length === 0 && <p>No recorded experiments</p>}
    {audit && audit.runs.length > 0 && <table aria-label="Sandbox audit history">
      <thead><tr><th>Experiment</th><th>Entry point</th><th>State</th><th>Requested</th><th>Runtime instance</th><th>Audit ID</th></tr></thead>
      <tbody>{audit.runs.map((run) => <tr key={run.id}>
        <th scope="row">{run.experiment === 'managed-mesh-load' ? 'Managed Mesh benchmark' : experimentsByID[run.experiment]?.label ?? run.experiment}</th>
        <td>{sandboxEntryLabel[run.entryPoint]}</td>
        <td>{run.state === 'interrupted' ? 'Interrupted · outcome unknown' : run.state}</td>
        <td><time dateTime={run.requestedAt}>{run.requestedAt}</time></td>
        <td>{run.instanceId ?? '—'}</td><td><code>{run.id}</code></td>
      </tr>)}</tbody>
    </table>}
  </details>
}

function ProcessTimeline({ events, dropped, visible }: { events: ExperimentProcessEvent[]; dropped: number; visible: boolean }) {
  if (!visible || !events.length) return null
  return <div>
    {dropped > 0 && <p className="warning">Earlier process events omitted · {dropped}</p>}
    <table aria-label="Managed experiment processes">
      <thead><tr><th>Process</th><th>Launch</th><th>State</th><th>Exit code</th><th>Observed time</th></tr></thead>
      <tbody>{events.map((event) => <tr key={event.ordinal + '-' + event.state}>
        <th scope="row">{event.role}</th><td>{event.ordinal}</td><td>{event.state === 'started' ? 'Started' : 'Exited'}</td>
        <td>{event.exitCode ?? '—'}</td><td><time dateTime={event.at}>{event.at}</time></td>
      </tr>)}</tbody>
    </table>
  </div>
}

const outageLabels = {
  'worker-state': 'Original Worker and committed state',
  'standby-authority': 'Standby authority and committed state',
  'durable-write': 'Durable write through the Worker',
  'handoff-commit': 'Destination handoff commit',
  'worker-command-link': 'West to East command link',
  'gateway-session': 'Existing Gateway session input and observation',
}

function AvailabilityWindow({ report }: { report: RecoveryReport }) {
  if (!report.outageScope || !report.stoppedAt) return null
  return <dl className="admin-scope" aria-label="Observed fault and recovery window">
    <div><dt>Verified capability</dt><dd>{outageLabels[report.outageScope]}</dd></div>
    <div><dt>Fault applied</dt><dd><time dateTime={report.stoppedAt}>{report.stoppedAt}</time></dd></div>
    {report.detectedAt && <div><dt>First detected</dt><dd><time dateTime={report.detectedAt}>{report.detectedAt}</time></dd></div>}
    {report.recoveredAt && <div><dt>Recovery verified</dt><dd><time dateTime={report.recoveredAt}>{report.recoveredAt}</time></dd></div>}
    {report.detectionNs && <div><dt>Detection delay</dt><dd>{milliseconds(report.detectionNs)}</dd></div>}
    {report.recoveryNs && <div><dt>Detection to verified recovery</dt><dd>{milliseconds(report.recoveryNs)}</dd></div>}
    {report.outageNs && <div><dt>Fault to verified recovery</dt><dd>{milliseconds(report.outageNs)}</dd></div>}
  </dl>
}

const phaseLabels = { baseline: 'Before fault', fault: 'During fault', recovery: 'After recovery' }
const configuredLinkLabels = {
  'worker.directory': 'Directory', 'worker.persistence': 'Persistence', 'worker.managed_relay': 'Managed relay', 'gateway.ingress': 'Gateway ingress',
}
const nodeConnections = { connected: 'Connected', responding: 'Responding', stopped: 'Stopped', unknown: 'Unknown' }

function ExperimentTopology({ samples }: { samples: NonNullable<RecoveryReport['topology']> }) {
  if (!samples.length) return null
  return <details>
    <summary>Experiment topology</summary>
    <table aria-label="Experiment node and cell samples">
      <thead><tr><th>Phase</th><th>Node</th><th>Role</th><th>Connection</th><th>Readiness</th><th>Durable cells</th><th>Instance</th></tr></thead>
      {samples.map((sample) => <tbody key={sample.phase} aria-label={phaseLabels[sample.phase]}>
        {sample.nodes.map((node, index) => <tr key={node.id}>
        {index === 0 && <th scope="rowgroup" rowSpan={sample.nodes.length}>{phaseLabels[sample.phase]}<br />
          <time dateTime={sample.sampledAt}>{sample.sampledAt}</time></th>}
        <th scope="row">{node.id}</th><td>{node.role || 'Unknown'}</td><td>{nodeConnections[node.connection]}</td>
        <td>{node.ready === true ? 'Ready' : node.ready === false ? 'Not ready' : '—'}</td>
        <td>{sample.assignmentSource === 'durable' ? (sample.cells?.filter((cell) => cell.worker === node.id)
          .map((cell) => cell.id).join(', ') || '—') : sample.assignmentSource}</td><td>{node.instanceId ?? '—'}</td>
        </tr>)}
      </tbody>)}
    </table>
    <ul aria-label="Configured experiment connections">{samples.at(-1)?.configuredLinks.map((link) =>
      <li key={link.from + '/' + link.to + '/' + link.kind}>{link.from} → {link.to} · {configuredLinkLabels[link.kind]}</li>)}</ul>
  </details>
}

function StorageTimeline({ report }: { report: RecoveryReport }) {
  const states = [
    { phase: 'Before failure', storage: report.storageBefore },
    { phase: 'During outage', storage: report.storageDuring },
    { phase: 'After recovery', storage: report.storageAfter },
  ].flatMap(({ phase, storage }) => storage ? [{ phase, storage }] : [])
  if (!states.length) return null
  return <table aria-label="Storage experiment samples">
    <thead><tr><th>Phase</th><th>Connection</th><th>Member ID</th><th>Sample time</th></tr></thead>
    <tbody>{states.map(({ phase, storage }) => <tr key={phase}>
      <th>{phase}</th><td>{storage.endpoints[0]?.connection ?? '—'}</td>
      <td>{storage.endpoints[0]?.memberId ?? '—'}</td><td>{storage.sampledAt}</td>
    </tr>)}</tbody>
  </table>
}


export function LiveWorldRecovery({ sessionID, workers }: { sessionID: string; workers: string[] }) {
  const [target, setTarget] = useState(workers[0] ?? '')
  const [busy, setBusy] = useState(false)
  const [result, setResult] = useState('')
  const [failure, setFailure] = useState('')
  async function restart() {
    if (!workers.includes(target) || busy ||
        !window.confirm('Restart Worker ' + target + ' in this isolated Live World?')) return
    setBusy(true)
    setResult('')
    setFailure('')
    try {
      await request('/live-world/' + encodeURIComponent(sessionID) + '/restart-worker', z.undefined(), {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, signal: AbortSignal.timeout(35_000),
        body: JSON.stringify({ worker: target, confirm: target }),
      })
      setResult('Worker ' + target + ' is ready again in this Live World.')
    } catch (error) {
      setFailure(error instanceof Error ? error.message : 'Worker recovery could not be confirmed.')
    } finally {
      setBusy(false)
    }
  }
  return <section className="test-lab" aria-label="Live World recovery">
    <div className="play-controls">
      <label>Live World Worker <select value={target} disabled={busy} onChange={(event) => setTarget(event.currentTarget.value)}>
        {workers.map((id) => <option key={id}>{id}</option>)}
      </select></label>
      <button type="button" disabled={!target || busy} onClick={() => void restart()}>Restart managed Worker</button>
    </div>
    {busy && <p role="status">Waiting for the managed Worker to report ready…</p>}
    {result && <p role="status">{result}</p>}
    {failure && <p role="alert" className="warning">{failure}</p>}
  </section>
}
