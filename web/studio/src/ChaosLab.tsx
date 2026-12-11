import { useI18n, type MessageKey } from './i18n'
import { StudioError } from './i18n/StudioError'
import { useEffect, useRef, useState } from 'react'
import { z } from 'zod'
import { APIError, experimentProcessSchema, isPermissionDenied, recoveryReportSchema, request, sandboxAuditSchema } from './protocol'
import type { ExperimentProcessEvent, RecoveryReport, SandboxAudit } from './protocol'
import { StepResults } from './TestLab'
import { TraceWaterfall } from './TraceExplorer'

const workerConfirmation = 'chaos.confirmWorker'
const experimentsByID: Record<string, { label: MessageKey; confirmation: MessageKey }> = {
  'worker-crash-recovery': { label: 'chaos.workerRecovery', confirmation: workerConfirmation },
  'standby-authority-takeover': { label: 'chaos.standby', confirmation: workerConfirmation },
  'storage-outage-recovery': { label: 'chaos.storage', confirmation: 'chaos.confirmStorage' },
  'gateway-session-after-worker-failure': { label: 'chaos.gatewayWorker', confirmation: workerConfirmation },
  'worker-link-recovery': { label: 'chaos.workerLink', confirmation: 'chaos.confirmLink' },
  'migration-source-failure': { label: 'chaos.migrationFault', confirmation: 'chaos.confirmMigration' },
}

const sandboxEntryLabel = {
  'live-world-sandbox': 'world.launcher', 'chaos-lab': 'nav.chaos', 'test-lab': 'nav.tests', 'load-lab': 'nav.load',
} as const

function milliseconds(value: string, locale: string) {
  return (Number(BigInt(value)) / 1_000_000).toLocaleString(locale, { minimumFractionDigits: 1, maximumFractionDigits: 1 }) + ' ms'
}

export function ChaosLab({ experiments, initialExperiment }: { experiments: string[]; initialExperiment?: string }) {
  const { t, locale } = useI18n()
  const visible = experiments.filter((id) => experimentsByID[id])
  const [selected, setSelected] = useState(initialExperiment && visible.includes(initialExperiment) ? initialExperiment : visible[0] ?? '')
  const [confirmed, setConfirmed] = useState(false)
  const [pending, setPending] = useState(false)
  const [result, setResult] = useState<RecoveryReport>()
  const [processes, setProcesses] = useState<ExperimentProcessEvent[]>([])
  const [processesDropped, setProcessesDropped] = useState(0)
  const [processIssue, setProcessIssue] = useState<MessageKey>()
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
        setProcessIssue(undefined)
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
        setProcessIssue(denied ? 'chaos.statusDenied' :
          unsupported ? 'chaos.statusUnsupported' : 'chaos.statusStale')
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
    setProcessIssue(undefined)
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

  return <section className="test-lab" aria-label={t('nav.chaos')}>
    <div className="play-controls">
      <select aria-label={t('chaos.fault')} value={selected} disabled={pending} onChange={(event) => {
        setSelected(event.currentTarget.value)
        setConfirmed(false)
      }}>
        {visible.map((id) => <option key={id} value={id}>{t(experimentsByID[id].label)}</option>)}
      </select>
      <label><input type="checkbox" checked={confirmed} disabled={pending}
        onChange={(event) => setConfirmed(event.target.checked)} />
        {experimentsByID[selected] && t(experimentsByID[selected].confirmation)}</label>
      <button className="primary" disabled={!selected || !confirmed || pending} onClick={() => void run()}>{t('chaos.run')}</button>
      {pending && <button onClick={() => active.current?.abort()}>{t('chaos.cancel')}</button>}
      {result && <button onClick={() => download(result)}>{t('load.exportJSON')}</button>}
    </div>
    {pending && <p role="status">{t('chaos.isolated')}</p>}
    {pending && processIssue && <p role="alert" className="warning">{t(processIssue)}
      {!!processes.length && ' ' + t('chaos.staleProcess')}
    </p>}
    <ProcessTimeline events={result?.processEvents ?? processes} dropped={result?.processEventsDropped ?? processesDropped}
      visible={pending || !!result} />
    {message && <p role="status">{t('load.cancelledRequest')}</p>}
    {error && <StudioError reason={error} />}
    {result && <>
      {!result.auditRecorded && <p role="alert" className="warning">{t('chaos.auditLost')}</p>}
      <p role="status" className={result.passed ? 'ok' : 'warning'}>
        {t(result.stopReason === 'deadline_exceeded' ? 'load.timedOut' : result.stopReason === 'cancelled' ? 'load.cancelled'
          : result.status === 'blocked' ? 'tests.status.blocked' : result.passed ? 'tests.status.passed' : 'tests.status.failed')}
      </p>
      <div className="play-controls">
        {result.survivingWorker && <span>{t('chaos.survivingWorker')} <b>{result.survivingWorker.id}</b> · {result.survivingWorker.ready ? t('infra.ready') : t('common.unavailable')}</span>}
        {result.standbyBeforeFailure && <span>{t('chaos.registeredStandby')} <b>{result.standbyBeforeFailure.id}</b></span>}
        {result.recoveredWorker && <span>{t('chaos.recoveredWorker')} <b>{result.recoveredWorker.id}</b> · {result.recoveredWorker.ready ? t('infra.ready') : t('common.unavailable')}</span>}
        {result.beforeEpoch && result.afterEpoch && <span>{t('chaos.authorityEpoch')} <b>{result.beforeEpoch} → {result.afterEpoch}</b></span>}
        {result.topologyVersion && <span>{t('chaos.canonicalTopology')} <b>{result.topologyVersion}</b></span>}
      </div>
      <AvailabilityWindow report={result} />
      <ExperimentTopology samples={result.topology ?? []} />
      {result.migrationId && result.migrationReadyAt && <dl className="admin-scope" aria-label={t('chaos.migration')}>
        <div><dt>{t('chaos.migrationId')}</dt><dd>{result.migrationId}</dd></div>
        <div><dt>{t('chaos.destinationReady')}</dt><dd><time dateTime={result.migrationReadyAt}>{result.migrationReadyAt}</time></dd></div>
        {result.stoppedAt && <div><dt>{t('chaos.sourceStopped')}</dt><dd><time dateTime={result.stoppedAt}>{result.stoppedAt}</time></dd></div>}
        {result.recoveredAt && <div><dt>{t('chaos.commitVerified')}</dt><dd><time dateTime={result.recoveredAt}>{result.recoveredAt}</time></dd></div>}
      </dl>}
      {result.link && <dl className="admin-scope" aria-label={t('chaos.link')}>
        <div><dt>{t('chaos.delay')}</dt><dd>{milliseconds(result.link.configuredDelayNs, locale)}</dd></div>
        <div><dt>{t('chaos.duration')}</dt><dd>{milliseconds(result.link.observedCommandNs, locale)}</dd></div>
        <div><dt>{t('chaos.delayed')}</dt><dd>{result.link.delayedCalls}</dd></div>
        <div><dt>{t('chaos.interrupted')}</dt><dd>{result.link.interruptedCalls}</dd></div>
        <div><dt>{t('chaos.failureResponse')}</dt><dd>HTTP {result.link.unavailableHttpStatus}</dd></div>
      </dl>}
      {result.failureTrace && <details className="trace-explorer">
        <summary>{t('chaos.failureTrace')}</summary>
        <TraceWaterfall report={result.failureTrace} />
      </details>}
      {result.gatewaySession && <dl className="admin-scope" aria-label={t('chaos.gateway')}>
        <div><dt>{t('chaos.gatewaySeq')}</dt><dd>{result.gatewaySession.beforeSequence}</dd></div>
        {result.gatewaySession.faultHttpStatus && <div><dt>{t('chaos.gatewayFault')}</dt><dd>HTTP {result.gatewaySession.faultHttpStatus}</dd></div>}
        {result.gatewaySession.recoveredSequence && <div><dt>{t('chaos.sessionResumed')}</dt><dd>{result.gatewaySession.recoveredSequence}</dd></div>}
        {result.gatewaySession.transportReopened && <div><dt>{t('chaos.newConnection')}</dt><dd>{result.gatewaySession.reconnectedSequence}</dd></div>}
        {result.gatewaySession.receiptsRetained && <div><dt>{t('chaos.durableRetained')}</dt><dd>{result.gatewaySession.receiptsRetained}</dd></div>}
        {result.gatewaySession.observerResetSequence && <div><dt>{t('chaos.baseline')}</dt><dd>{result.gatewaySession.observerResetSequence}</dd></div>}
      </dl>}
      {result.managementRecovery && <dl className="admin-scope" aria-label={t('chaos.management')}>
        {result.managementRecovery.watchInterrupted && <div><dt>{t('chaos.originalStream')}</dt><dd>{t('chaos.interruption')}</dd></div>}
        {result.managementRecovery.snapshotUnavailable && <div><dt>{t('chaos.snapshotFault')}</dt><dd>{t('common.unavailable')}</dd></div>}
        {result.managementRecovery.currentGeneration && <div><dt>{t('chaos.streamResumed')}</dt>
          <dd>{result.managementRecovery.previousGeneration} → {result.managementRecovery.currentGeneration}</dd></div>}
        {result.managementRecovery.gap?.length ? <div><dt>{t('chaos.resumeGap')}</dt><dd>{result.managementRecovery.gap.join(', ')}</dd></div> : null}
        {result.managementRecovery.snapshotAt && <div><dt>{t('chaos.snapshot')}</dt>
          <dd>{t('timeline.entity')} {result.managementRecovery.entityId} · <time dateTime={result.managementRecovery.snapshotAt}>{result.managementRecovery.snapshotAt}</time></dd></div>}
      </dl>}
      <StorageTimeline report={result} />
      {result.observedGaps?.length ? <p className="warning">{t('chaos.eventGap', { gaps: result.observedGaps.join(', ') })}</p> : null}
      <StepResults report={result} />
    </>}
    <AuditHistory pending={pending} />
  </section>
}

function AuditHistory({ pending }: { pending: boolean }) {
  const { t } = useI18n()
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
        setError('chaos.auditRetry')
        retry = setTimeout(load, 1000)
      }
    }
    void load()
    return () => { abort.abort(); clearTimeout(retry) }
  }, [open, pending])
  return <details onToggle={(event) => setOpen(event.currentTarget.open)}>
    <summary>{t('chaos.sandboxAudit')}</summary>
    {error && <p role="alert" className="warning">{error === 'chaos.auditRetry' ? t(error) : error}
      {!!audit && ' ' + t('chaos.staleAudit')}
    </p>}
    {!error && !audit && open && <p role="status">{t('chaos.loading')}</p>}
    {audit?.runs.length === 0 && <p>{t('chaos.none')}</p>}
    {audit && audit.runs.length > 0 && <table aria-label={t('chaos.auditHistory')}>
      <thead><tr><th>{t('chaos.experiment')}</th><th>{t('chaos.entry')}</th><th>{t('chaos.state')}</th><th>{t('chaos.requested')}</th><th>{t('chaos.instance')}</th><th>{t('chaos.auditId')}</th></tr></thead>
      <tbody>{audit.runs.map((run) => <tr key={run.id}>
        <th scope="row">{run.experiment === 'managed-mesh-load' ? t('chaos.managedMesh') :
          experimentsByID[run.experiment] ? t(experimentsByID[run.experiment].label) : run.experiment}</th>
        <td>{t(sandboxEntryLabel[run.entryPoint])}</td>
        <td>{run.state === 'interrupted' ? t('chaos.unknownOutcome') : run.state}</td>
        <td><time dateTime={run.requestedAt}>{run.requestedAt}</time></td>
        <td>{run.instanceId ?? '—'}</td><td><code>{run.id}</code></td>
      </tr>)}</tbody>
    </table>}
  </details>
}

function ProcessTimeline({ events, dropped, visible }: { events: ExperimentProcessEvent[]; dropped: number; visible: boolean }) {
  const { t, number } = useI18n()
  if (!visible || !events.length) return null
  return <div>
    {dropped > 0 && <p className="warning">{t('chaos.omitted', { count: number(dropped) })}</p>}
    <table aria-label={t('chaos.managedProcesses')}>
      <thead><tr><th>{t('chaos.process')}</th><th>{t('chaos.launch')}</th><th>{t('chaos.state')}</th><th>{t('chaos.exitCode')}</th><th>{t('chaos.observedTime')}</th></tr></thead>
      <tbody>{events.map((event) => <tr key={event.ordinal + '-' + event.state}>
        <th scope="row">{event.role}</th><td>{event.ordinal}</td><td>{t(event.state === 'started' ? 'chaos.processStarted' : 'chaos.processExited')}</td>
        <td>{event.exitCode ?? '—'}</td><td><time dateTime={event.at}>{event.at}</time></td>
      </tr>)}</tbody>
    </table>
  </div>
}

const outageLabels = {
  'worker-state': 'chaos.conditionOriginal',
  'standby-authority': 'chaos.conditionStandby',
  'durable-write': 'chaos.conditionWrite',
  'handoff-commit': 'chaos.conditionHandoff',
  'worker-command-link': 'chaos.conditionLink',
  'gateway-session': 'chaos.conditionGateway',
} as const

function AvailabilityWindow({ report }: { report: RecoveryReport }) {
  const { t, locale } = useI18n()
  if (!report.outageScope || !report.stoppedAt) return null
  return <dl className="admin-scope" aria-label={t('chaos.recoveryWindow')}>
    <div><dt>{t('chaos.verifiedCapability')}</dt><dd>{t(outageLabels[report.outageScope])}</dd></div>
    <div><dt>{t('chaos.faultApplied')}</dt><dd><time dateTime={report.stoppedAt}>{report.stoppedAt}</time></dd></div>
    {report.detectedAt && <div><dt>{t('chaos.firstDetected')}</dt><dd><time dateTime={report.detectedAt}>{report.detectedAt}</time></dd></div>}
    {report.recoveredAt && <div><dt>{t('chaos.verifiedRecovery')}</dt><dd><time dateTime={report.recoveredAt}>{report.recoveredAt}</time></dd></div>}
    {report.detectionNs && <div><dt>{t('chaos.detectionDelay')}</dt><dd>{milliseconds(report.detectionNs, locale)}</dd></div>}
    {report.recoveryNs && <div><dt>{t('chaos.detectedToVerified')}</dt><dd>{milliseconds(report.recoveryNs, locale)}</dd></div>}
    {report.outageNs && <div><dt>{t('chaos.faultToVerified')}</dt><dd>{milliseconds(report.outageNs, locale)}</dd></div>}
  </dl>
}

const phaseLabels = { baseline: 'chaos.before', fault: 'chaos.during', recovery: 'chaos.after' } as const
const configuredLinkLabels = {
  'worker.directory': 'chaos.directory', 'worker.persistence': 'chaos.persistence', 'worker.managed_relay': 'chaos.managedRelay', 'gateway.ingress': 'chaos.gatewayIngress',
} as const
const nodeConnections = { connected: 'infra.connected', responding: 'storage.responding', stopped: 'chaos.stopped', unknown: 'chaos.unknown' } as const

function ExperimentTopology({ samples }: { samples: NonNullable<RecoveryReport['topology']> }) {
  const { t } = useI18n()
  if (!samples.length) return null
  return <details>
    <summary>{t('chaos.topology')}</summary>
    <table aria-label={t('chaos.nodeSamples')}>
      <thead><tr><th>{t('load.phase')}</th><th>{t('chaos.node')}</th><th>{t('chaos.role')}</th><th>{t('chaos.connection')}</th><th>{t('chaos.readiness')}</th><th>{t('chaos.durableCells')}</th><th>{t('chaos.sampleInstance')}</th></tr></thead>
      {samples.map((sample) => <tbody key={sample.phase} aria-label={t(phaseLabels[sample.phase])}>
        {sample.nodes.map((node, index) => <tr key={node.id}>
        {index === 0 && <th scope="rowgroup" rowSpan={sample.nodes.length}>{t(phaseLabels[sample.phase])}<br />
          <time dateTime={sample.sampledAt}>{sample.sampledAt}</time></th>}
        <th scope="row">{node.id}</th><td>{node.role || t('chaos.unknown')}</td><td>{t(nodeConnections[node.connection])}</td>
        <td>{node.ready === undefined ? '—' : t(node.ready ? 'infra.ready' : 'infra.unready')}</td>
        <td>{sample.assignmentSource === 'durable' ? (sample.cells?.filter((cell) => cell.worker === node.id)
          .map((cell) => cell.id).join(', ') || '—') : sample.assignmentSource}</td><td>{node.instanceId ?? '—'}</td>
        </tr>)}
      </tbody>)}
    </table>
    <ul aria-label={t('chaos.configuredLinks')}>{samples.at(-1)?.configuredLinks.map((link) =>
      <li key={link.from + '/' + link.to + '/' + link.kind}>{link.from} → {link.to} · {t(configuredLinkLabels[link.kind])}</li>)}</ul>
  </details>
}

function StorageTimeline({ report }: { report: RecoveryReport }) {
  const { t } = useI18n()
  const states = [
    { phase: 'chaos.beforeFailure', storage: report.storageBefore },
    { phase: 'chaos.duringOutage', storage: report.storageDuring },
    { phase: 'chaos.after', storage: report.storageAfter },
  ] as const
  const available = states.flatMap(({ phase, storage }) => storage ? [{ phase, storage }] : [])
  if (!available.length) return null
  return <table aria-label={t('chaos.storageSamples')}>
    <thead><tr><th>{t('load.phase')}</th><th>{t('chaos.connection')}</th><th>{t('chaos.memberId')}</th><th>{t('chaos.sampleTime')}</th></tr></thead>
    <tbody>{available.map(({ phase, storage }) => <tr key={phase}>
      <th>{t(phase)}</th><td>{storage.endpoints[0]?.connection ?? '—'}</td>
      <td>{storage.endpoints[0]?.memberId ?? '—'}</td><td>{storage.sampledAt}</td>
    </tr>)}</tbody>
  </table>
}


export function LiveWorldRecovery({ sessionID, workers }: { sessionID: string; workers: string[] }) {
  const { t } = useI18n()
  const [target, setTarget] = useState(workers[0] ?? '')
  const [busy, setBusy] = useState(false)
  const [result, setResult] = useState('')
  const [failure, setFailure] = useState('')
  async function restart() {
    if (!workers.includes(target) || busy || !window.confirm(t('chaos.confirmRestart', { worker: target }))) return
    setBusy(true)
    setResult('')
    setFailure('')
    try {
      await request('/live-world/' + encodeURIComponent(sessionID) + '/restart-worker', z.undefined(), {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, signal: AbortSignal.timeout(35_000),
        body: JSON.stringify({ worker: target, confirm: target }),
      })
      setResult(target)
    } catch (error) {
      setFailure(error instanceof Error ? error.message : 'Worker recovery could not be confirmed.')
    } finally {
      setBusy(false)
    }
  }
  return <section className="test-lab" aria-label={t('chaos.liveRecovery')}>
    <div className="play-controls">
      <label>{t('chaos.liveWorker')} <select value={target} disabled={busy} onChange={(event) => setTarget(event.currentTarget.value)}>
        {workers.map((id) => <option key={id}>{id}</option>)}
      </select></label>
      <button type="button" disabled={!target || busy} onClick={() => void restart()}>{t('chaos.restart')}</button>
    </div>
    {busy && <p role="status">{t('chaos.waiting')}</p>}
    {result && <p role="status">{t('chaos.readyAgain', { worker: result })}</p>}
    {failure && <StudioError reason={failure} />}
  </section>
}
