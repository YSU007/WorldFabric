import { useI18n } from './i18n'
import { useEffect, useState, type FormEvent } from 'react'
import { z } from 'zod'
import { AuthorityOffload, offloadTargetSchema } from './AuthorityOffload'
import { NodeAdmission, nodeAdmissionTargetSchema } from './NodeAdmission'
import { NodeRetirement } from './NodeRetirement'
import { NodeDrain, drainTargetSchema } from './NodeDrain'
import { EntityDespawn, despawnTargetSchema } from './EntityDespawn'
import { TraceCaptureControl, traceCaptureTargetSchema } from './TraceCaptureControl'
import { TopologyRetarget, retargetTargetSchema } from './TopologyRetarget'
import { TopologyApply, topologyApplyAuditSchema } from './TopologyApply'
import { RecordingCaptureControl, recordingTargetSchema } from './RecordingCaptureControl'
import { APIError, eventEnvelopeSchema, request, scope, type Connected, type Space } from './protocol'

const targetSchema = z.object({ instanceId: z.string(), worldId: z.string(), spaceId: z.string() })
const progressSchema = targetSchema.extend({
  changeId: z.string(), expectedVersion: z.string(), phase: z.string(),
  processed: z.string().regex(/^[0-9]{1,20}$/), startedAt: z.iso.datetime(),
})
const auditSchema = z.array(eventEnvelopeSchema.partial().extend({
  ...targetSchema.shape,
  at: z.iso.datetime(), timestamp: z.iso.datetime().optional(),
  principal: z.string(), action: z.string(), changeId: z.string(), status: z.number().int(),
  target: offloadTargetSchema.optional(), admission: nodeAdmissionTargetSchema.optional(), drain: drainTargetSchema.optional(), despawn: despawnTargetSchema.optional(),
  retirementWorker: nodeAdmissionTargetSchema.shape.workerId.optional(),
  traceCapture: traceCaptureTargetSchema.optional(), captureStartedAt: z.iso.datetime().optional(), captureEndsAt: z.iso.datetime().optional(),
  recording: recordingTargetSchema.optional(), retarget: retargetTargetSchema.optional(),
  applyTopology: topologyApplyAuditSchema.optional(),
  debugObserver: z.object({ source: z.string(), sourceInstance: z.string(), action: z.string(),
    observerId: z.string().optional(), appliedObserverId: z.string().optional(), appliedRevision: z.string().optional(),
  }).optional(),
  playerObserver: z.object({
    source: z.string(), action: z.enum(['configure', 'reset']), entityId: z.string(), expectedRevision: z.string(), appliedRevision: z.string().optional(),
  }).optional(),
  outcome: z.enum(['committed', 'aborted', 'admitted', 'retired', 'drained', 'despawned', 'started', 'captured', 'retargeted', 'published']).optional(),
})).max(64)
const receiptSchema = targetSchema.extend({
  action: z.literal('cancel-topology'), changeId: z.string(), outcome: z.literal('canceled'),
})

function auditTarget(entry: z.infer<typeof auditSchema>[number]) {
  if (entry.target) return `#${entry.target.entityId} · ${entry.target.targetWorker}/${entry.target.targetCell}`
  if (entry.applyTopology) return `${entry.changeId} · ${entry.applyTopology.assignmentCount} cells`
  if (entry.retarget) return `${entry.retarget.failedWorker} → ${entry.retarget.replacementWorker}`
  if (entry.admission) return `${entry.admission.workerId}/${entry.admission.cellId}`
  if (entry.retirementWorker) return entry.retirementWorker
  if (entry.drain) return `${entry.drain.sourceWorker} → ${entry.drain.targetWorker}`
  if (entry.despawn) return `#${entry.despawn.entityId} · ${entry.despawn.workerId}/${entry.despawn.cellId}`
  if (entry.traceCapture) return `${entry.traceCapture.workerId} · ${entry.traceCapture.durationSeconds} s`
  if (entry.debugObserver) {
    const debug = entry.debugObserver
    const observer = debug.appliedObserverId ?? debug.observerId
    return [debug.source, observer && '#' + observer, debug.appliedRevision && 'revision ' + debug.appliedRevision].filter(Boolean).join(' · ')
  }
  if (entry.playerObserver) {
    const player = entry.playerObserver
    return [player.source, '#' + player.entityId, 'revision ' + (player.appliedRevision ?? player.expectedRevision)].join(' · ')
  }
  if (entry.recording) return `${entry.recording.workerId} · ${entry.recording.frames} frames`
  return entry.changeId
}

function auditAction(entry: z.infer<typeof auditSchema>[number]) {
  if (entry.playerObserver) return 'Player Observer · ' + entry.playerObserver.action
  if (entry.debugObserver) return 'Debug Observer · ' + entry.debugObserver.action
  return entry.action
}

export function Administration({ connection, space, embedded, onNodes, onEvents, onReplay }: {
  connection: Connected; space: Space; embedded: boolean; onNodes?: () => void; onEvents?: (migrationId: string) => void; onReplay: () => void
}) {
  const { t, locale, number } = useI18n()
  const [progress, setProgress] = useState<z.infer<typeof progressSchema>>()
  const [audit, setAudit] = useState<z.infer<typeof auditSchema>>()
  const [progressRead, setProgressRead] = useState<{ error?: string; empty?: boolean }>()
  const [auditError, setAuditError] = useState('')
  const [operationError, setOperationError] = useState('')
  const [retargeted, setRetargeted] = useState<{ query: string; changeId: string }>()
  const [receipt, setReceipt] = useState<z.infer<typeof receiptSchema>>()
  const [confirmation, setConfirmation] = useState('')
  const [confirming, setConfirming] = useState('')
  const [submitting, setSubmitting] = useState<AbortController>()
  const [refresh, reload] = useState(0)
  const query = scope(connection, space).toString()
  const canReadProgress = connection.queries.includes('topology-progress')
  const canReadAudit = connection.permissions.includes('audit')
  const canCancel = connection.control.includes('cancel-topology')
  const canApplyTopology = connection.control.includes('apply-topology')
  const canRetarget = connection.control.includes('retarget-topology')
  const canOffload = connection.control.includes('offload-authority')
  const canAdmit = connection.control.includes('admit-worker')
  const canRetire = connection.control.includes('retire-worker')
  const canDrain = connection.control.includes('drain-worker')
  const canDespawn = connection.control.includes('despawn-entity')
  const traceWorker = connection.control.includes('start-trace-capture') ? connection.workerId : undefined
  const recordingWorker = connection.control.includes('capture-observation') ? connection.workerId : undefined
  const activeChange = progress?.changeId
  useEffect(() => {
    const controller = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    const { signal } = controller
    async function readProgress() {
      if (!canReadProgress) return
      try {
        const current = await request('/admin/topology?' + query, progressSchema, { signal })
        if (!signal.aborted) {
          setProgress(current)
          setProgressRead(undefined)
        }
      } catch (error) {
        if (signal.aborted) return
        setProgress(undefined)
        setProgressRead(error instanceof APIError && error.code === 'not_found' ?
          { empty: true } : { error: error instanceof Error ? error.message : 'Topology progress unavailable.' })
      }
    }
    async function readAudit() {
      if (!canReadAudit) return
      try {
        const rows = await request('/admin/audit?' + query, auditSchema, { signal })
        if (!signal.aborted) {
          setAudit(rows)
          setAuditError('')
        }
      } catch (error) {
        if (!signal.aborted) {
          setAudit(undefined)
          setAuditError(error instanceof Error ? error.message : 'Operation history unavailable.')
        }
      }
    }
    async function poll() {
      await Promise.all([readProgress(), readAudit()])
      if (!signal.aborted) timer = setTimeout(poll, 2500)
    }
    void poll()
    return () => { controller.abort(); clearTimeout(timer) }
  }, [canReadProgress, canReadAudit, query, refresh])
  useEffect(() => () => submitting?.abort(), [submitting])

  async function cancelTopology(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (!canCancel || !activeChange || confirmation !== activeChange || confirming !== activeChange || submitting) return
    const abort = new AbortController()
    setSubmitting(abort)
    setOperationError('')
    setReceipt(undefined)
    try {
      const result = await request('/admin/control?' + query, receiptSchema, {
        method: 'POST', signal: abort.signal, headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ action: 'cancel-topology', changeId: activeChange, confirmChangeId: confirmation }),
      })
      if (!abort.signal.aborted) {
        setReceipt(result)
        setConfirming('')
        setConfirmation('')
      }
    } catch (error) {
      if (!abort.signal.aborted) setOperationError(error instanceof Error ? error.message : 'Unable to confirm the operation result.')
    } finally {
      if (!abort.signal.aborted) {
        setSubmitting(undefined)
        reload((version) => version + 1)
      }
    }
  }

  return <section className="administration-panel" aria-label={t('nav.operations')}>
    <header className="module-toolbar">
      {embedded && <h3>{t('nav.operations')}</h3>}
      <span>{canOffload ? t('admin.authorityAccess') : canAdmit || canRetire || canDrain ? t('admin.workerAccess') : (canCancel || canApplyTopology || canRetarget) ? t('admin.topologyAccess') : canDespawn ? t('admin.entityRemovalAccess') : traceWorker ? t('admin.traceAccess') : recordingWorker ? t('admin.recordingAccess') : t('admin.readOnly')}</span>
      {onNodes && <button onClick={onNodes}>{t('admin.inspectNodes')}</button>}
    </header>
    <dl className="admin-scope">
      <div><dt>{t('admin.world')}</dt><dd>{connection.worldId}</dd></div>
      <div><dt>{t('admin.space')}</dt><dd>{space.id}</dd></div>
      <div><dt>{t('admin.runtime')}</dt><dd>{connection.instanceId}</dd></div>
    </dl>
    {canApplyTopology && <TopologyApply key={'topology-apply/' + query} query={query} currentVersion={space.topologyVersion}
      onPublished={() => reload((version) => version + 1)} />}
    {canRetarget && retargeted?.query === query && <output role="status">
      {t('admin.retargeted', { change: retargeted.changeId })}
    </output>}
    {canRetarget && activeChange && <TopologyRetarget key={'topology-retarget/' + query + '/' + activeChange} query={query}
      changeId={activeChange} onSubmitted={(changeId) => {
        setRetargeted({ query, changeId })
        reload((version) => version + 1)
      }} />}
    {canReadProgress && <section aria-label={t('admin.activeChange')}>
      <h4>{t('admin.activeChange')}</h4>
      {progress ? <>
        <p><strong>{progress.changeId}</strong> · {progress.phase} · {t('admin.changeProgress', { version: progress.expectedVersion, processed: number(BigInt(progress.processed)) })}</p>
        {canCancel && confirming !== activeChange && <button onClick={() => {
          setConfirming(progress.changeId)
          setConfirmation('')
          setOperationError('')
        }}>{t('admin.cancelTopology')}</button>}
        {canCancel && confirming === activeChange && <form className="admin-confirmation" onSubmit={cancelTopology}>
          <p>{t('admin.cancelDescription')}</p>
          <label>{t('admin.confirmInput', { id: progress.changeId })}
            <input value={confirmation} onChange={(event) => setConfirmation(event.currentTarget.value)} autoComplete="off" />
          </label>
          <button type="submit" disabled={confirmation !== activeChange || !!submitting}>{t('admin.confirmCancel')}</button>
          <button type="button" disabled={!!submitting} onClick={() => setConfirming('')}>{t('admin.closeConfirm')}</button>
        </form>}
      </> : progressRead?.error ? <p className="warning" role="alert">{progressRead.error}</p> :
        <p role="status">{progressRead?.empty ? t('admin.noTopology') : t('admin.readingTopology')}</p>}
    </section>}
    {operationError && <p className="warning" role="alert">{operationError}</p>}
    {receipt && <p role="status">{t('admin.cancelled', { change: receipt.changeId, world: receipt.worldId, space: receipt.spaceId })}</p>}
    {canOffload && <AuthorityOffload key={'authority-offload/' + query} query={query} space={space} onEvents={onEvents}
      onComplete={() => reload((version) => version + 1)} />}
    {canAdmit && <NodeAdmission key={'node-admission/' + query} query={query} onComplete={() => reload((version) => version + 1)} />}
    {canRetire && <NodeRetirement key={'node-retirement/' + query} query={query} onComplete={() => reload((version) => version + 1)} />}
    {canDrain && <NodeDrain key={'node-drain/' + query} query={query} onEvents={onEvents}
      onComplete={() => reload((version) => version + 1)} />}
    {canDespawn && <EntityDespawn key={'entity-despawn/' + query} query={query} connectedWorker={connection.workerId}
      onComplete={() => reload((version) => version + 1)} />}
    {traceWorker && <TraceCaptureControl connection={connection} space={space} worker={traceWorker}
      onComplete={() => reload((version) => version + 1)} />}
    {recordingWorker && <RecordingCaptureControl key={'recording-capture/' + query} connection={connection} space={space} worker={recordingWorker} onReplay={onReplay} />}
    {canReadAudit && <section aria-label={t('admin.audit')}>
      <h4>{t('admin.audit')}</h4>
      {auditError && <p className="warning" role="alert">{auditError}</p>}
      {!audit && !auditError && <p role="status">{t('admin.readingAudit')}</p>}
      {audit && (audit.length ? <table>
        <thead><tr><th>{t('admin.time')}</th><th>{t('admin.principal')}</th><th>{t('admin.operation')}</th><th>{t('admin.target')}</th><th>{t('admin.result')}</th></tr></thead>
        <tbody>{audit.map((entry, index) => {
          const timestamp = entry.timestamp ?? entry.at
          return <tr key={entry.eventId ?? entry.at + '/' + index}>
            <td><time dateTime={timestamp}>{new Date(timestamp).toLocaleTimeString(locale)}</time></td>
            <td>{entry.principal}</td><td>{auditAction(entry)}</td>
            <td>{auditTarget(entry)}</td>
            <td>{entry.outcome ?? (entry.status || t('admin.unconfirmed'))}</td>
          </tr>
        })}</tbody>
      </table> : <p role="status">{t('admin.emptyAudit')}</p>)}
    </section>}
  </section>
}
