import { useEffect, useState } from 'react'
import { detailSchema, receiptSchema, request, scope } from './protocol'
import type { Connected, Receipt, Space, Vec } from './protocol'
import { selectEntity, useWorld } from './store'

export const coordinates = (p: Vec) => `${p.X.toFixed(2)}, ${p.Y.toFixed(2)}`
function componentText(value: string) {
  try {
    return new TextDecoder('utf-8', { fatal: true }).decode(Uint8Array.from(atob(value), (c) => c.charCodeAt(0)))
  } catch {
    return value
  }
}

function ReceiptLookup({ entityId, query }: { entityId: string; query: string }) {
  const [command, setCommand] = useState('')
  const [receipt, setReceipt] = useState<Receipt>()
  const [status, setStatus] = useState('')
  async function inspect() {
    setReceipt(undefined)
    setStatus('Loading receipt…')
    try {
      const params = new URLSearchParams(query)
      params.set('command', command)
      setReceipt(await request(`/entity/${entityId}/receipt?${params}`, receiptSchema))
      setStatus('')
    } catch (err) {
      setStatus(err instanceof Error ? err.message : 'Receipt unavailable.')
    }
  }
  return <details><summary>Command receipt</summary>
    <form className="find-entity" onSubmit={(e) => { e.preventDefault(); void inspect() }}>
      <input aria-label="Command ID" placeholder="Command ID" value={command} maxLength={96}
        onChange={(e) => setCommand(e.currentTarget.value)} />
      <button disabled={!command || status === 'Loading receipt…'}>Inspect</button>
    </form>
    {status && <p className="muted" role="status">{status}</p>}
    {receipt && (receipt.found ? <dl>
      <dt>Outcome</dt><dd>{receipt.outcome || 'Unavailable'}</dd>
      <dt>Authority Worker</dt><dd>{receipt.owner || 'Unavailable'}</dd>
      <dt>Epoch</dt><dd>{receipt.epoch || 'Unavailable'}</dd>
      <dt>Stored revision</dt><dd>{receipt.revision || 'Unavailable'}</dd>
    </dl> : <p className="muted">No receipt with this Command ID.</p>)}
  </details>
}

export function Inspector({ connection, space }: { connection: Connected; space: Space }) {
  const selection = useWorld((s) => s.selected)
  const detail = useWorld((s) => s.detail)
  const playerOnly = useWorld((s) => s.playerOnly)
  const player = useWorld((s) => s.playerView)
  const troop = useWorld((s) => s.troop)
  const [search, setSearch] = useState('')
  const [detailError, setError] = useState('')
  const [locating, setLocating] = useState(false)

  const query = scope(connection, space).toString()
  useEffect(() => {
    if (!selection || playerOnly) return
    const abort = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    async function inspect() {
      try {
        const next = await request(`/entity/${selection}?${query}`, detailSchema, { signal: abort.signal })
        if (abort.signal.aborted) return
        useWorld.setState({ detail: next })
        setError('')
        if (locating) { useWorld.setState({ locate: next.position }); setLocating(false) }
      } catch (error) {
        if (abort.signal.aborted) return
        setError(error instanceof Error ? error.message : 'Entity inspection unavailable.')
      }
      timer = setTimeout(inspect, 450)
    }
    void inspect()
    return () => { abort.abort(); clearTimeout(timer) }
  }, [selection, query, playerOnly, locating])

  return <aside className="inspector" aria-label="Entity Inspector">
    <div className="panel-title"><span className="section-icon">◫</span> Inspector</div>
    {!playerOnly && <form className="find-entity" onSubmit={(e) => {
      e.preventDefault()
      if (!/^[0-9]{1,20}$/.test(search) || BigInt(search) <= 0n || BigInt(search) > 2n ** 64n - 1n) {
        setError('Enter a valid Entity ID.')
        return
      }
      setError('')
      setLocating(true)
      selectEntity(BigInt(search).toString())
    }}>
      <input value={search} onChange={(e) => setSearch(e.currentTarget.value)} aria-label="Entity ID" placeholder="Find entity by ID" />
      <button type="submit">Find</button>
    </form>}
    {playerOnly ? <div className="inspector-body"><h2>PLAYER AOI</h2>
      {player ? <dl><dt>Observer</dt><dd>#{player.actor}</dd><dt>Visible entities</dt><dd>{player.visible.length}</dd>
        <dt>Entry radius</dt><dd>{player.radius} world units</dd>
        <dt>Observation</dt><dd>{player.sequence}</dd>
        <dt>Entered</dt><dd>{player.entered.map((id) => '#' + id).join(', ') || '—'}</dd>
        <dt>Left</dt><dd>{player.left.map((id) => '#' + id).join(', ') || '—'}</dd></dl> : <p className="muted">Waiting for player observation.</p>}
    </div> : <div className="inspector-body">
      {detailError && <p className="warning" role="alert">{detailError}</p>}
      {!detail && !selection && <div className="empty-detail"><span>⊙</span><h3>No entity selected</h3><p>Select a map marker or inspect an Entity ID.</p></div>}
      {!detail && selection && !detailError && <p className="muted">Loading entity #{selection}…</p>}
      {detail && <><div className="entity-heading"><i /><div><b>{detail.kind}</b><small>Entity #{detail.id}</small></div></div>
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
          {detail.ghostsUnavailable ? <p className="muted detail-caption">Per-entity replica inventory is unavailable for this Worker.</p> :
            detail.ghosts.length === 0 && <p className="muted detail-caption">No replicas in the reported scope.</p>}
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
        {connection.queries.includes('command-receipt') && <ReceiptLookup key={detail.id} entityId={detail.id} query={query} />}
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
