import { z } from 'zod'
import { useEffect, useRef, useState } from 'react'
import { APIError, boundaryGhostsSchema, detailSchema, isPermissionDenied, receiptSchema, request, scope } from './protocol'
import type { BoundaryGhostReport, Connected, PlayerObserverSource, Receipt, Space, Vec } from './protocol'
import { selectEntity, useWorld } from './store'
import { DebugObserverPanel } from './DebugObserverPanel'
import { PlayerObserverPanel } from './PlayerObserverPanel'
import { ObserverComparisonPanel } from './ObserverComparisonPanel'
import { usePlayerControl } from './playerControl'
import { LiveViewportPlayers } from './LiveViewportPlayers'
import { actionHint, invokeAction, useActionGroup, useKeymap } from './interaction'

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

function LivePlayerControl({ session, player }: { session: string; player?: string }) {
  const control = usePlayerControl('sandbox', undefined, false, { session, player })
  if (!player) return null
  return <section aria-label="Live World Player Control">
    <button type="button" disabled={!control.active && !control.canEnter}
      onClick={() => invokeAction(control.active ? 'game.control.exit' : 'game.control.enter')}>
      {control.active ? 'Release Player control' : 'Take Player control'}
    </button>
    {control.active && <p role="status">Keyboard input moves this Player until the control lease ends.</p>}
    {control.error && <p role="alert" className="warning">{control.error}</p>}
  </section>
}

export function Inspector({ connection, space, onEvents, onObserverEvents, onPlayerObserverEvents, onTraces, allowObserverEditing }: {
  connection: Connected; space: Space; onEvents?: (id: string) => void; onObserverEvents?: (id: string, source?: PlayerObserverSource) => void; onPlayerObserverEvents?: (id: string, source?: PlayerObserverSource) => void; onTraces?: (id: string) => void; allowObserverEditing: boolean
}) {
  const selection = useWorld((s) => s.selected)
  const detail = useWorld((s) => s.detail)
  const playerOnly = useWorld((s) => s.playerOnly)
  const observerEditing = useWorld((s) => Boolean(s.observerDraft || s.playerAOIDraft || s.observerWritePending))
  const player = useWorld((s) => s.playerView)
  const troop = useWorld((s) => s.troop)
  const [search, setSearch] = useState('')
  const [findError, setFindError] = useState('')
  const [browsePlayers, setBrowsePlayers] = useState(false)
  const [issue, setIssue] = useState<{ entityId: string; message: string; stale: boolean }>()
  const [locating, setLocating] = useState(false)

  const query = scope(connection, space).toString()
  async function findLivePlayer(name?: string) {
    const params = new URLSearchParams(query)
    if (name) params.set('name', name)
    setFindError('')
    try {
      const { id } = await request('/live-world/player?' + params, z.object({ id: z.string() }),
        { signal: AbortSignal.timeout(3000) })
      const state = useWorld.getState()
      if (state.instanceId !== connection.instanceId || state.playerOnly) return
      setLocating(true)
      selectEntity(id)
    } catch (failure) {
      setFindError(failure instanceof Error ? failure.message : 'Player unavailable.')
    }
  }
  useEffect(() => {
    if (!selection || playerOnly) return
    const entityId = selection
    const abort = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    let missingSince: number | undefined
    const active = () => {
      const state = useWorld.getState()
      return !abort.signal.aborted && !state.playerOnly && state.instanceId === connection.instanceId && state.selected === entityId
    }
    async function inspect() {
      const deadline = AbortSignal.timeout(3000)
      const signal = AbortSignal.any([abort.signal, deadline])
      try {
        const next = await request(`/entity/${entityId}?${query}`, detailSchema, { signal })
        if (!active()) return
        if (next.id !== entityId) throw new APIError('invalid_response', 'Inspection returned a different Entity ID.')
        missingSince = undefined
        useWorld.setState({ detail: next, detailLive: true })
        setIssue(undefined)
        if (locating) { useWorld.setState({ locate: next.position }); setLocating(false) }
      } catch (error) {
        if (!active()) return
        const missing = !deadline.aborted && error instanceof APIError && error.code === 'not_found'
        missingSince = missing ? missingSince ?? performance.now() : undefined
        // The previous Management generation can return 404 while an owned
        // Worker restarts. Retain the logical Follow intent through the poll gap.
        const gone = missing && (!connection.liveSession || performance.now() - (missingSince ?? 0) >= 6000)
        const invalid = gone || isPermissionDenied(error) ||
          (!deadline.aborted && error instanceof APIError && ['unsupported', 'invalid_response'].includes(error.code))
        useWorld.setState(invalid ? { detail: null, detailLive: false, locate: null, follow: false } : { detailLive: false })
        const message = deadline.aborted ? 'Entity inspection timed out.' :
          error instanceof Error ? error.message : 'Entity inspection unavailable.'
        setIssue({ entityId, message, stale: !invalid && useWorld.getState().detail?.id === entityId })
      }
      timer = setTimeout(inspect, 450)
    }
    void inspect()
    return () => { abort.abort(); clearTimeout(timer) }
  }, [selection, query, connection.instanceId, connection.liveSession, playerOnly, locating])

  const detailIssue = issue?.entityId === selection ? issue : undefined
  const playerObserverEntity = playerOnly ? player?.actor : detail?.kind === 'player' ? detail.id : undefined
  const [chosenObserverSource, chooseObserverSource] = useState<{ scope: string; id: string }>()
  const localObserver = space.playerObservers && connection.queries.includes('player-observer')
  const observerSources = playerOnly ? [] : space.playerObserverSources ?? []
  const observerScope = JSON.stringify([connection.instanceId, space.id])
  const chosen = chosenObserverSource?.scope === observerScope ? chosenObserverSource.id : undefined
  const observerSource = observerSources.find(({ id }) => id === chosen) ?? (localObserver ? undefined : observerSources[0])
  const [chosenDebugSource, chooseDebugSource] = useState<{ scope: string; id: string }>()
  const localDebug = space.debugObservers && connection.queries.includes('debug-observers')
  const debugSources = playerOnly ? [] : space.debugObserverSources ?? []
  const selectedDebugID = chosenDebugSource?.scope === observerScope ? chosenDebugSource.id : undefined
  const debugSource = debugSources.find(({ id }) => id === selectedDebugID) ?? (localDebug ? undefined : debugSources[0])
  const debugObservers = Boolean(localDebug || debugSource)
  const nativeDebugComparison = debugObservers && connection.queries.includes('debug-observer-comparison')
  const canComparePlayers = (space.playerObservers && connection.queries.includes('player-observer-membership')) ||
    observerSources.length > 0
  const playerObserverPanel = playerObserverEntity && (localObserver || observerSource) && <>
    {observerSources.length + (localObserver ? 1 : 0) > 1 &&
      <label className="player-observer-source">Player Observer source
        <select value={observerSource?.id ?? ''} onChange={(e) => chooseObserverSource({ scope: observerScope, id: e.currentTarget.value })}>
          {localObserver && <option value="">World Runtime</option>}
          {observerSources.map(({ id }) => <option key={id} value={id}>{id}</option>)}
        </select>
      </label>}
    <PlayerObserverPanel key={JSON.stringify([connection.instanceId, space.id, playerObserverEntity, observerSource?.instanceId])}
      connection={connection} space={space} entity={playerObserverEntity} source={observerSource} allowEditing={allowObserverEditing}
      onHistory={!playerOnly && onPlayerObserverEvents && connection.queries.includes('player-observer-events')
        ? () => onPlayerObserverEvents(playerObserverEntity, observerSource) : undefined} />
  </>
  const panel = useRef<HTMLElement>(null)
  const finder = useRef<HTMLInputElement>(null)
  const selectedDetail = useRef<HTMLDivElement>(null)
  const keymap = useKeymap()
  const inspectionUnavailable = () => !detail || playerOnly ? 'Select an inspectable entity first.' : undefined
  useActionGroup({
    focused: (element) => Boolean(element && panel.current?.contains(element)),
    focus: () => finder.current?.focus(),
    handlers: {
      'player.viewport.browse': { run: () => setBrowsePlayers((open) => !open),
        unavailable: () => connection.liveSession && !playerOnly ? undefined : 'Available in Live World Global View.' },
      'player.selectRandom': { run: () => void findLivePlayer(),
        unavailable: () => connection.liveSession && !playerOnly ? undefined : 'Requires a live World session in Global View.' },
      'inspector.search.focus': { run: () => finder.current?.focus(), unavailable: () => playerOnly ? 'Entity lookup is unavailable in Player View.' : undefined },
      'inspector.events.open': { run: () => { if (detail) onEvents?.(detail.id) },
        unavailable: () => inspectionUnavailable() ?? (!onEvents ? 'Event navigation is unavailable.' : undefined) },
    },
  })
  useActionGroup({
    focused: (element) => Boolean(element?.matches('canvas[data-studio-map]') && !observerEditing),
    focus: () => selectedDetail.current?.focus(),
    handlers: {
      'selection.inspect': { run: () => selectedDetail.current?.focus(), unavailable: inspectionUnavailable },
    },
  })
  return <aside ref={panel} className="inspector" aria-label="Entity Inspector">
    <div className="panel-title"><span className="section-icon">◫</span> Inspector</div>
    {!playerOnly && <form className="find-entity" onSubmit={(e) => {
      e.preventDefault()
      if (connection.liveSession && /^(Player-|Gateway-Bot-)\d{6}$/.test(search)) {
        void findLivePlayer(search)
        return
      }
      if (!/^[0-9]{1,20}$/.test(search) || BigInt(search) <= 0n || BigInt(search) > 2n ** 64n - 1n) {
        setFindError('Enter a valid Entity ID.')
        return
      }
      setFindError('')
      setLocating(true)
      selectEntity(BigInt(search).toString())
    }}>
      <input ref={finder} title={actionHint('inspector.search.focus', keymap)} value={search}
        onChange={(e) => setSearch(e.currentTarget.value)} aria-label="Entity ID" placeholder={connection.liveSession ? 'Find Player by ID or name' : 'Find entity by ID'} />
      <button type="submit">Find</button>
      {connection.liveSession && <button type="button" title={actionHint('player.selectRandom', keymap)}
        onClick={() => invokeAction('player.selectRandom')}>Random Player</button>}
    </form>}
    {playerOnly ? <div className="inspector-body"><h2>{player?.bounds ? 'PLAYER FOG VIEW' : 'PLAYER AOI'}</h2>
      {player ? <dl><dt>Observer</dt><dd>#{player.actor}</dd><dt>Visible entities</dt><dd>{player.visible.length}</dd>
        {player.bounds ? <><dt>Camera area</dt><dd>{coordinates(player.bounds.Min)} to {coordinates(player.bounds.Max)}</dd></> :
          <><dt>Entry radius</dt><dd>{player.radius} world units</dd></>}
        <dt>Observation</dt><dd>{player.sequence}</dd>
        <dt>Entered</dt><dd>{player.entered.map((id) => '#' + id).join(', ') || '—'}</dd>
        <dt>Left</dt><dd>{player.left.map((id) => '#' + id).join(', ') || '—'}</dd></dl> : <p className="muted">Waiting for player observation.</p>}
      {playerObserverPanel}
    </div> : <div className="inspector-body">
      {findError && <p className="warning" role="alert">{findError}</p>}
      {detailIssue && <p className="warning" role="alert">{detailIssue.message}
        {detailIssue.stale && <> Showing the last successful inspection.</>}</p>}
      {!detail && !selection && <div className="empty-detail"><span>⊙</span><h3>No entity selected</h3><p>Select a map marker or inspect an Entity ID.</p></div>}
      {!detail && selection && !detailIssue && <p className="muted" role="status">Loading entity #{selection}…</p>}
      {debugObservers && <>
        {debugSources.length + (localDebug ? 1 : 0) > 1 &&
          <label className="player-observer-source">Debug Observer source
            <select value={debugSource?.id ?? ''} onChange={(event) => chooseDebugSource({ scope: observerScope, id: event.currentTarget.value })}>
              {localDebug && <option value="">World Runtime</option>}
              {debugSources.map(({ id }) => <option key={id} value={id}>{id}</option>)}
            </select>
          </label>}
        <DebugObserverPanel key={JSON.stringify([observerScope, debugSource?.instanceId])}
          connection={connection} space={space} source={debugSource} observerSource={observerSource}
          onEvents={onObserverEvents && (!debugSource || debugSource.history) ? (id) => onObserverEvents(id, debugSource) : undefined} allowEditing={allowObserverEditing} />
      </>}
      {connection.liveSession && <details open={browsePlayers} onToggle={(event) => setBrowsePlayers(event.currentTarget.open)}>
        <summary title={actionHint('player.viewport.browse', keymap)}>Viewport Players</summary>
        {browsePlayers && <LiveViewportPlayers key={query} connection={connection} space={space} />}
      </details>}
      {!nativeDebugComparison && canComparePlayers && <ObserverComparisonPanel key={query} query={query}
        instance={connection.instanceId} world={connection.worldId} space={space.id} ids={[]} blocked={observerEditing}
        player={playerObserverEntity && (localObserver || observerSource) ? { entityId: playerObserverEntity, source: observerSource } : undefined} />}
      {connection.liveSession && <LivePlayerControl session={connection.liveSession}
        player={!playerOnly && detail?.kind === 'player' ? detail.id : undefined} />}
      {detail && <><div ref={selectedDetail} tabIndex={-1} className="entity-heading" role="group" aria-label="Selected entity details"><i /><div><b>{detail.kind}</b><small>Entity #{detail.id}</small></div></div>
        {onEvents && <button type="button" onClick={() => invokeAction('inspector.events.open')}
          title={actionHint('inspector.events.open', keymap)}>Find entity events</button>}
        {onTraces && <button type="button" onClick={() => onTraces(detail.id)}>Find entity traces</button>}
        {playerObserverPanel}
        {!playerObserverPanel && playerObserverEntity && !!space.playerObserverEventSources?.length && onPlayerObserverEvents &&
          <button type="button" onClick={() => onPlayerObserverEvents(playerObserverEntity)}>Open Player Observer history</button>}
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
