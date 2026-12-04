import { useEffect, useState } from 'react'
import { APIError, boundaryGhostsSchema, detailSchema, isPermissionDenied, receiptSchema, request, scope } from './protocol'
import type { BoundaryGhostReport, Connected, Receipt, Space, Vec } from './protocol'
import { selectEntity, useWorld } from './store'

export const coordinates = (p: Vec) => `${p.X.toFixed(2)}, ${p.Y.toFixed(2)}`
function componentText(value: string) {
  try {
    return new TextDecoder('utf-8', { fatal: true }).decode(Uint8Array.from(atob(value), (c) => c.charCodeAt(0)))
  } catch {
    return value
  }
}

function ReceiptLookup({ entityId, query, canSelectOperation }: { entityId: string; query: string; canSelectOperation: boolean }) {
  const [command, setCommand] = useState('')
  const [operation, setOperation] = useState('')
  const [receipt, setReceipt] = useState<Receipt>()
  const [status, setStatus] = useState('')
  async function inspect() {
    setReceipt(undefined)
    setStatus('Loading receipt…')
    try {
      const params = new URLSearchParams(query)
      params.set('command', command)
      if (operation) params.set('operation', operation)
      const result = await request(`/entity/${entityId}/receipt?${params}`, receiptSchema)
      if (result.id !== command || (result.operation ?? '') !== operation) throw new Error('Receipt scope differs from the request.')
      setReceipt(result)
      setStatus('')
    } catch (err) {
      setStatus(err instanceof Error ? err.message : 'Receipt unavailable.')
    }
  }
  return <details><summary>Command receipt</summary>
    <form className="find-entity" onSubmit={(e) => { e.preventDefault(); void inspect() }}>
      {canSelectOperation && <select aria-label="Receipt operation" value={operation} disabled={status === 'Loading receipt…'}
        onChange={(event) => { setOperation(event.currentTarget.value); setReceipt(undefined); setStatus('') }}>
        <option value="">Game command</option>
        <option value="schedule">Timer schedule</option>
        <option value="plan">Simulation plan</option>
      </select>}
      <input aria-label={operation ? 'Operation ID' : 'Command ID'} placeholder={operation ? 'Operation ID' : 'Command ID'}
        value={command} maxLength={96} disabled={status === 'Loading receipt…'} onChange={(e) => setCommand(e.currentTarget.value)} />
      <button disabled={!command || status === 'Loading receipt…'}>Inspect</button>
    </form>
    {status && <p className="muted" role="status">{status}</p>}
    {receipt && (receipt.found ? <dl>
      <dt>Outcome</dt><dd>{receipt.outcome || 'Unavailable'}</dd>
      <dt>Authority Worker</dt><dd>{receipt.owner || 'Unavailable'}</dd>
      <dt>Epoch</dt><dd>{receipt.epoch || 'Unavailable'}</dd>
      <dt>Stored revision</dt><dd>{receipt.revision || 'Unavailable'}</dd>
      {receipt.event && <><dt>Source</dt><dd>Persistent business record</dd>
        <dt>Event ID</dt><dd data-testid="receipt-event-id">{receipt.event.eventId}</dd></>}
    </dl> : <p className="muted">No receipt with this {operation ? 'Operation ID' : 'Command ID'}.</p>)}
  </details>
}

function BoundaryGhostLookup({ entityId, query }: { entityId: string; query: string }) {
  const [attempt, setAttempt] = useState(0)
  const [result, setResult] = useState<BoundaryGhostReport>()
  const [error, setError] = useState('')
  useEffect(() => {
    if (!attempt) return
    const abort = new AbortController()
    void request(`/entity/${entityId}/ghosts?${query}`, boundaryGhostsSchema, { signal: abort.signal }).then((data) => {
      const expected = new URLSearchParams(query)
      if (data.entityId !== entityId || data.instanceId !== expected.get('instance') ||
        data.worldId !== expected.get('world') || data.spaceId !== expected.get('space')) {
        throw new Error('Replica sample scope differs from the selected entity.')
      }
      if (!abort.signal.aborted) setResult(data)
    }).catch((failure: unknown) => {
      if (!abort.signal.aborted) setError(failure instanceof Error ? failure.message : 'Replica inventory unavailable.')
    })
    return () => abort.abort()
  }, [attempt, entityId, query])
  return <section aria-label="Worker boundary Ghosts">
    <button type="button" disabled={attempt > 0 && !result && !error} onClick={() => {
      setResult(undefined); setError(''); setAttempt(attempt + 1)
    }}>{result ? 'Refresh boundary replicas' : 'Inspect boundary replicas'}</button>
    {!!attempt && !result && !error && <p className="muted" role="status">Reading Worker boundary holds…</p>}
    {error && <p className="warning" role="status">{error}</p>}
    {result && <>
      <ul aria-label="Boundary sources" className="muted">
        {result.sources.map((source) => <li key={source.workerId}>
          {source.workerId} · {source.status}
          {source.sampledAt && <> · <time dateTime={source.sampledAt}>{new Date(source.sampledAt).toLocaleTimeString()}</time></>}
        </li>)}
      </ul>
      {result.replicas.length === 0 && <p className="muted">No held replicas returned by the sampled Workers.</p>}
      {result.replicas.map((replica) => <dl key={replica.replicaWorker + '/' + replica.supplierWorker + '/' + replica.sourceCell}>
        <dt>{replica.replicaWorker} / {replica.replicaCell}</dt>
        <dd>Supplier {replica.supplierWorker} / {replica.sourceCell} · epoch {replica.epoch} · view {replica.viewVersion}</dd>
      </dl>)}
    </>}
  </section>
}

export function Inspector({ connection, space, onEvents, onTraces }: {
  connection: Connected; space: Space; onEvents?: (id: string) => void; onTraces?: (id: string) => void
}) {
  const selection = useWorld((s) => s.selected)
  const detail = useWorld((s) => s.detail)
  const playerOnly = useWorld((s) => s.playerOnly)
  const player = useWorld((s) => s.playerView)
  const troop = useWorld((s) => s.troop)
  const [search, setSearch] = useState('')
  const [findError, setFindError] = useState('')
  const [issue, setIssue] = useState<{ entityId: string; message: string; stale: boolean }>()
  const [locating, setLocating] = useState(false)

  const query = scope(connection, space).toString()
  useEffect(() => {
    if (!selection || playerOnly) return
    const entityId = selection
    const abort = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    async function inspect() {
      try {
        const next = await request(`/entity/${entityId}?${query}`, detailSchema, { signal: abort.signal })
        if (abort.signal.aborted) return
        if (next.id !== entityId) throw new APIError('invalid_response', 'Inspection returned a different Entity ID.')
        useWorld.setState({ detail: next })
        setIssue(undefined)
        if (locating) { useWorld.setState({ locate: next.position }); setLocating(false) }
      } catch (error) {
        if (abort.signal.aborted) return
        const invalid = isPermissionDenied(error) ||
          (error instanceof APIError && ['not_found', 'unsupported', 'invalid_response'].includes(error.code))
        if (invalid) useWorld.setState({ detail: null, locate: null, follow: false })
        setIssue({ entityId, message: error instanceof Error ? error.message : 'Entity inspection unavailable.',
          stale: !invalid && useWorld.getState().detail?.id === entityId })
      }
      timer = setTimeout(inspect, 450)
    }
    void inspect()
    return () => { abort.abort(); clearTimeout(timer) }
  }, [selection, query, playerOnly, locating])

  const detailIssue = issue?.entityId === selection ? issue : undefined
  return <aside className="inspector" aria-label="Entity Inspector">
    <div className="panel-title"><span className="section-icon">◫</span> Inspector</div>
    {!playerOnly && <form className="find-entity" onSubmit={(e) => {
      e.preventDefault()
      if (!/^[0-9]{1,20}$/.test(search) || BigInt(search) <= 0n || BigInt(search) > 2n ** 64n - 1n) {
        setFindError('Enter a valid Entity ID.')
        return
      }
      setFindError('')
      setLocating(true)
      selectEntity(BigInt(search).toString())
    }}>
      <input value={search} onChange={(e) => setSearch(e.currentTarget.value)} aria-label="Entity ID" placeholder="Find entity by ID" />
      <button type="submit">Find</button>
    </form>}
    {playerOnly ? <div className="inspector-body"><h2>{player?.bounds ? 'PLAYER FOG VIEW' : 'PLAYER AOI'}</h2>
      {player ? <dl><dt>Observer</dt><dd>#{player.actor}</dd><dt>Visible entities</dt><dd>{player.visible.length}</dd>
        {player.bounds ? <><dt>Camera area</dt><dd>{coordinates(player.bounds.Min)} to {coordinates(player.bounds.Max)}</dd></> :
          <><dt>Entry radius</dt><dd>{player.radius} world units</dd></>}
        <dt>Observation</dt><dd>{player.sequence}</dd>
        <dt>Entered</dt><dd>{player.entered.map((id) => '#' + id).join(', ') || '—'}</dd>
        <dt>Left</dt><dd>{player.left.map((id) => '#' + id).join(', ') || '—'}</dd></dl> : <p className="muted">Waiting for player observation.</p>}
    </div> : <div className="inspector-body">
      {findError && <p className="warning" role="alert">{findError}</p>}
      {detailIssue && <p className="warning" role="alert">{detailIssue.message}
        {detailIssue.stale && <> Showing the last successful inspection.</>}</p>}
      {!detail && !selection && <div className="empty-detail"><span>⊙</span><h3>No entity selected</h3><p>Select a map marker or inspect an Entity ID.</p></div>}
      {!detail && selection && !detailIssue && <p className="muted" role="status">Loading entity #{selection}…</p>}
      {detail && <><div className="entity-heading"><i /><div><b>{detail.kind}</b><small>Entity #{detail.id}</small></div></div>
        {onEvents && <button type="button" onClick={() => onEvents(detail.id)}>Find entity events</button>}
        {onTraces && <button type="button" onClick={() => onTraces(detail.id)}>Find entity traces</button>}
        <details open><summary>Transform</summary><dl>
          <dt>World</dt><dd>{connection.worldId}</dd>
          <dt>Position</dt><dd data-testid="entity-position">{coordinates(detail.position)}</dd>
          <dt>Velocity</dt><dd>{detail.velocity ? coordinates(detail.velocity) : "Unavailable"}</dd>
          <dt>Spatial Cell</dt><dd data-testid="spatial-cell">{detail.spatialCell}</dd>
        </dl></details>
        <details open><summary>Authority</summary><dl>
          <dt>Authority Cell</dt><dd data-testid="authority-cell">{detail.authorityCell}</dd>
          <dt>Worker</dt><dd>{detail.authorityWorker || 'In-process'}</dd>
          <dt>Epoch</dt><dd data-testid="authority-epoch">{detail.epoch}</dd>
          <dt>State version</dt><dd>{detail.version ?? "Unavailable"}</dd><dt>View version</dt><dd>{detail.viewVersion}</dd>
        </dl></details>
        <details open><summary>Ghost replicas <span>{detail.ghosts.length}</span></summary>
          {connection.queries.includes('entity-boundary-ghosts')
            ? <BoundaryGhostLookup key={query + '/' + detail.id} entityId={detail.id} query={query} />
            : detail.ghostsUnavailable ? <p className="muted detail-caption">Per-entity replica inventory is unavailable for this Worker.</p>
            : detail.ghosts.length === 0 && <p className="muted detail-caption">No replicas in the reported scope.</p>}
          {detail.ghosts.map((g) => <dl key={g.replicaCell}><dt>{g.replicaCell}</dt>
            <dd>Source {g.sourceCell} · epoch {g.epoch} · view {g.viewVersion}</dd></dl>)}
          {detail.ghostsOmitted && <p className="warning">Replica list is truncated.</p>}
        </details>
        {detail.migration && <details open><summary>Durable migration</summary><dl>
          <dt>Phase</dt><dd>{detail.migration.stage}</dd>
          <dt>Operation</dt><dd>{detail.migration.id}</dd>
          <dt>Source</dt><dd>{detail.migration.source} · {detail.migration.sourceCell} · {detail.migration.sourceEpoch}</dd>
          <dt>Target</dt><dd>{detail.migration.target} · {detail.migration.targetCell} · {detail.migration.targetEpoch}</dd>
        </dl></details>}
        {detail.timers && <details open><summary>{detail.timerScope === "durable" ? "Pending durable timers" : "Pending plan timers"} <span>{detail.timers.length}</span></summary>
          <dl>{detail.timers.map((timer) => <div className="timer" key={timer.id}>
            <dt>{timer.group ?? timer.id}</dt><dd>{timer.at ? new Date(timer.at).toLocaleTimeString() : timer.simTimeNs + " ns"}</dd></div>)}</dl>
          {detail.timersOmitted && <p className="warning">Timer list is truncated.</p>}
        </details>}
        {troop && connection.scenario?.actor === detail.id && <details open><summary>March</summary><dl>
          <dt>Status</dt><dd>{troop.status}</dd><dt>Projected position</dt><dd>{coordinates(troop.position)}</dd>
          <dt>Stored anchor</dt><dd>{coordinates(troop.storedPosition)}</dd>
          <dt>Arrival time</dt><dd>{troop.arrivalAt.startsWith('0001-') ? '—' : new Date(troop.arrivalAt).toLocaleTimeString()}</dd>
          <dt>Waypoints</dt><dd>{troop.waypoints?.length ?? 0}</dd>
        </dl></details>}
        {connection.queries.includes('command-receipt') && <ReceiptLookup key={JSON.stringify([query, detail.id])} entityId={detail.id} query={query}
          canSelectOperation={connection.queries.includes('operation-receipt')} />}
        <details open><summary>Public components</summary>
          {detail.componentsOmitted ? <p className="warning">Component payload exceeds the inspection limit.</p> :
            Object.entries(detail.components ?? {}).map(([key, value]) =>
              <details className="component" key={key}><summary>{key}</summary><pre>{componentText(value)}</pre></details>)}
          {!detail.components && !detail.componentsOmitted && <p className="muted detail-caption">No public components.</p>}
        </details>
      </>}
    </div>}
  </aside>
}
