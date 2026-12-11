import { StudioError } from './i18n/StudioError'
import { useI18n } from './i18n'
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
  const { t } = useI18n()
  const [command, setCommand] = useState('')
  const [operation, setOperation] = useState('')
  const [receipt, setReceipt] = useState<Receipt>()
  const [pending, setPending] = useState(false)
  const [error, setError] = useState<unknown>()
  async function inspect() {
    setReceipt(undefined)
    setPending(true)
    setError(undefined)
    try {
      const params = new URLSearchParams(query)
      params.set('command', command)
      if (operation) params.set('operation', operation)
      const result = await request(`/entity/${entityId}/receipt?${params}`, receiptSchema)
      if (result.id !== command || (result.operation ?? '') !== operation) throw new Error('Receipt scope differs from the request.')
      setReceipt(result)
    } catch (error) {
      setError(error)
    } finally {
      setPending(false)
    }
  }
  return <details><summary>{t('entityDetails.commandReceipt')}</summary>
    <form className="find-entity" onSubmit={(e) => { e.preventDefault(); void inspect() }}>
      {canSelectOperation && <select aria-label={t('entityDetails.receiptOperation')} value={operation} disabled={pending}
        onChange={(event) => { setOperation(event.currentTarget.value); setReceipt(undefined); setError(undefined) }}>
        <option value="">{t('entityDetails.gameCommand')}</option>
        <option value="schedule">{t('entityDetails.schedule')}</option>
        <option value="plan">{t('entityDetails.simPlan')}</option>
      </select>}
      <input aria-label={t(operation ? 'entityDetails.operationId' : 'entityDetails.commandId')} placeholder={t(operation ? 'entityDetails.operationId' : 'entityDetails.commandId')}
        value={command} maxLength={96} disabled={pending} onChange={(e) => setCommand(e.currentTarget.value)} />
      <button disabled={!command || pending}>{t('entityDetails.inspect')}</button>
    </form>
    {pending && <p className="muted" role="status">{t('entityDetails.loadingReceipt')}</p>}
    {Boolean(error) && <StudioError reason={error} />}
    {receipt && (receipt.found ? <dl>
      <dt>{t('entityDetails.outcome')}</dt><dd>{receipt.outcome || t('common.unavailable')}</dd>
      <dt>{t('entityDetails.authorityWorker')}</dt><dd>{receipt.owner || t('common.unavailable')}</dd>
      <dt>{t('entityDetails.epoch')}</dt><dd>{receipt.epoch || t('common.unavailable')}</dd>
      <dt>{t('entityDetails.storedRevision')}</dt><dd>{receipt.revision || t('common.unavailable')}</dd>
      {receipt.event && <><dt>{t('entityDetails.source')}</dt><dd>{t('entityDetails.businessRecord')}</dd>
        <dt>{t('entityDetails.eventId')}</dt><dd data-testid="receipt-event-id">{receipt.event.eventId}</dd></>}
    </dl> : <p className="muted">{t(operation ? 'entityDetails.receiptMissingOperation' : 'entityDetails.receiptMissingCommand')}</p>)}
  </details>
}

function BoundaryGhostLookup({ entityId, query }: { entityId: string; query: string }) {
  const { t, locale } = useI18n()
  const [attempt, setAttempt] = useState(0)
  const [result, setResult] = useState<BoundaryGhostReport>()
  const [error, setError] = useState<unknown>()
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
      if (!abort.signal.aborted) setError(failure)
    })
    return () => abort.abort()
  }, [attempt, entityId, query])
  return <section aria-label={t('entityDetails.workerGhosts')}>
    <button type="button" disabled={attempt > 0 && !result && !error} onClick={() => {
      setResult(undefined); setError(undefined); setAttempt(attempt + 1)
    }}>{t(result ? 'entityDetails.refreshGhosts' : 'entityDetails.inspectGhosts')}</button>
    {!!attempt && !result && !error && <p className="muted" role="status">{t('entityDetails.readingGhosts')}</p>}
    {Boolean(error) && <StudioError reason={error} />}
    {result && <>
      <ul aria-label={t('entityDetails.boundarySources')} className="muted">
        {result.sources.map((source) => <li key={source.workerId}>
          {source.workerId} · {source.status}
          {source.sampledAt && <> · <time dateTime={source.sampledAt}>{new Date(source.sampledAt).toLocaleTimeString(locale)}</time></>}
        </li>)}
      </ul>
      {result.replicas.length === 0 && <p className="muted">{t('entityDetails.noWorkerGhosts')}</p>}
      {result.replicas.map((replica) => <dl key={replica.replicaWorker + '/' + replica.supplierWorker + '/' + replica.sourceCell}>
        <dt>{replica.replicaWorker} / {replica.replicaCell}</dt>
        <dd>{t('entityDetails.supplier', { worker: replica.supplierWorker, cell: replica.sourceCell, epoch: replica.epoch, version: replica.viewVersion })}</dd>
      </dl>)}
    </>}
  </section>
}

function LivePlayerControl({ session, player }: { session: string; player?: string }) {
  const { t } = useI18n()
  const control = usePlayerControl('sandbox', undefined, false, { session, player })
  if (!player) return null
  return <section aria-label={t('entityDetails.liveControl')}>
    <button type="button" disabled={!control.active && !control.canEnter}
      onClick={() => invokeAction(control.active ? 'game.control.exit' : 'game.control.enter')}>
      {t(control.active ? 'entityDetails.releaseControl' : 'entityDetails.takeControl')}
    </button>
    {control.active && <p role="status">{t('entityDetails.controlled')}</p>}
    {control.error && <StudioError reason={control.error} />}
  </section>
}

export function Inspector({ connection, space, entityLinkFailure, onEvents, onObserverEvents, onPlayerObserverEvents, onTraces, allowObserverEditing }: {
  connection: Connected; space: Space; onEvents?: (id: string) => void; onObserverEvents?: (id: string, source?: PlayerObserverSource) => void; onPlayerObserverEvents?: (id: string, source?: PlayerObserverSource) => void; onTraces?: (id: string) => void; allowObserverEditing: boolean
  entityLinkFailure?: unknown
}) {
  const { t, locale, number } = useI18n()
  const selection = useWorld((s) => s.selected)
  const detail = useWorld((s) => s.detail)
  const playerOnly = useWorld((s) => s.playerOnly)
  const observerEditing = useWorld((s) => Boolean(s.observerDraft || s.playerAOIDraft || s.observerWritePending))
  const player = useWorld((s) => s.playerView)
  const troop = useWorld((s) => s.troop)
  const [search, setSearch] = useState('')
  const [findError, setFindError] = useState('')
  const [invalidID, setInvalidID] = useState(false)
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
      <label className="player-observer-source">{t('inspector.playerSource')}
        <select value={observerSource?.id ?? ''} onChange={(e) => chooseObserverSource({ scope: observerScope, id: e.currentTarget.value })}>
          {localObserver && <option value="">{t('inspector.worldRuntime')}</option>}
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
  const inspectionUnavailable = () => !detail || playerOnly ? t('inspector.inspectFirst') : undefined
  useActionGroup({
    focused: (element) => Boolean(element && panel.current?.contains(element)),
    focus: () => finder.current?.focus(),
    handlers: {
      'player.viewport.browse': { run: () => setBrowsePlayers((open) => !open),
        unavailable: () => connection.liveSession && !playerOnly ? undefined : t('availability.globalView') },
      'player.selectRandom': { run: () => void findLivePlayer(),
        unavailable: () => connection.liveSession && !playerOnly ? undefined : t('availability.needsLiveGlobal') },
      'inspector.search.focus': { run: () => finder.current?.focus(), unavailable: () => playerOnly ? t('availability.entityLookup') : undefined },
      'inspector.events.open': { run: () => { if (detail) onEvents?.(detail.id) },
        unavailable: () => inspectionUnavailable() ?? (!onEvents ? t('availability.events') : undefined) },
    },
  })
  useActionGroup({
    focused: (element) => Boolean(element?.matches('canvas[data-studio-map]') && !observerEditing),
    focus: () => selectedDetail.current?.focus(),
    handlers: {
      'selection.inspect': { run: () => selectedDetail.current?.focus(), unavailable: inspectionUnavailable },
    },
  })
  return <aside ref={panel} className="inspector" aria-label={t('inspector.label')}>
    <div className="panel-title"><span className="section-icon">◫</span> {t('nav.inspector')}</div>
    {Boolean(entityLinkFailure) && <StudioError reason={entityLinkFailure} />}
    {!playerOnly && <form className="find-entity" onSubmit={(e) => {
      e.preventDefault()
      setInvalidID(false)
      if (connection.liveSession && /^(Player-|Gateway-Bot-)\d{6}$/.test(search)) {
        void findLivePlayer(search)
        return
      }
      if (!/^[0-9]{1,20}$/.test(search) || BigInt(search) <= 0n || BigInt(search) > 2n ** 64n - 1n) {
        setFindError('')
        setInvalidID(true)
        return
      }
      setFindError('')
      setLocating(true)
      selectEntity(BigInt(search).toString())
    }}>
      <input ref={finder} title={actionHint('inspector.search.focus', keymap)} value={search}
        onChange={(e) => setSearch(e.currentTarget.value)} aria-label={t('inspector.id')} placeholder={connection.liveSession ? t('inspector.findPlayer') : t('inspector.findEntity')} />
      <button type="submit">{t('inspector.find')}</button>
      {connection.liveSession && <button type="button" title={actionHint('player.selectRandom', keymap)}
        onClick={() => invokeAction('player.selectRandom')}>{t('inspector.randomPlayer')}</button>}
    </form>}
    {playerOnly ? <div className="inspector-body"><h2>{player?.bounds ? t('inspector.playerFog') : t('inspector.playerView')}</h2>
      {player ? <dl><dt>{t('inspector.observer')}</dt><dd>#{player.actor}</dd><dt>{t('inspector.visibleEntities')}</dt><dd>{player.visible.length}</dd>
        {player.bounds ? <><dt>{t('inspector.cameraArea')}</dt><dd>{t('inspector.coordinateRange', { min: coordinates(player.bounds.Min), max: coordinates(player.bounds.Max) })}</dd></> :
          <><dt>{t('inspector.entryRadius')}</dt><dd>{t('observation.units', { value: number(player.radius) })}</dd></>}
        <dt>{t('inspector.observation')}</dt><dd>{player.sequence}</dd>
        <dt>{t('inspector.entered')}</dt><dd>{player.entered.map((id) => '#' + id).join(', ') || '—'}</dd>
        <dt>{t('inspector.left')}</dt><dd>{player.left.map((id) => '#' + id).join(', ') || '—'}</dd></dl> : <p className="muted">{t('inspector.waiting')}</p>}
      {playerObserverPanel}
    </div> : <div className="inspector-body">
      {invalidID && <p className="warning" role="alert">{t('inspector.invalidId')}</p>}
      {findError && <p className="warning" role="alert">{findError}</p>}
      {detailIssue && <p className="warning" role="alert">{detailIssue.message}
        {detailIssue.stale && <> {t('inspector.idStale')}</>}</p>}
      {!detail && !selection && <div className="empty-detail"><span>⊙</span><h3>{t('inspector.empty')}</h3><p>{t('inspector.selectHint')}</p></div>}
      {!detail && selection && !detailIssue && <p className="muted" role="status">{t('inspector.loadingEntity', { id: selection })}</p>}
      {debugObservers && <>
        {debugSources.length + (localDebug ? 1 : 0) > 1 &&
          <label className="player-observer-source">{t('inspector.debugSource')}
            <select value={debugSource?.id ?? ''} onChange={(event) => chooseDebugSource({ scope: observerScope, id: event.currentTarget.value })}>
              {localDebug && <option value="">{t('inspector.worldRuntime')}</option>}
              {debugSources.map(({ id }) => <option key={id} value={id}>{id}</option>)}
            </select>
          </label>}
        <DebugObserverPanel key={JSON.stringify([observerScope, debugSource?.instanceId])}
          connection={connection} space={space} source={debugSource} observerSource={observerSource}
          onEvents={onObserverEvents && (!debugSource || debugSource.history) ? (id) => onObserverEvents(id, debugSource) : undefined} allowEditing={allowObserverEditing} />
      </>}
      {connection.liveSession && <details open={browsePlayers} onToggle={(event) => setBrowsePlayers(event.currentTarget.open)}>
        <summary title={actionHint('player.viewport.browse', keymap)}>{t('inspector.viewportPlayers')}</summary>
        {browsePlayers && <LiveViewportPlayers key={query} connection={connection} space={space} />}
      </details>}
      {!nativeDebugComparison && canComparePlayers && <ObserverComparisonPanel key={query} query={query}
        instance={connection.instanceId} world={connection.worldId} space={space.id} ids={[]} blocked={observerEditing}
        player={playerObserverEntity && (localObserver || observerSource) ? { entityId: playerObserverEntity, source: observerSource } : undefined} />}
      {connection.liveSession && <LivePlayerControl session={connection.liveSession}
        player={!playerOnly && detail?.kind === 'player' ? detail.id : undefined} />}
      {detail && <><div ref={selectedDetail} tabIndex={-1} className="entity-heading" role="group" aria-label={t('inspector.selected')}><i /><div><b>{detail.kind}</b><small>{t('inspector.entityName', { id: detail.id })}</small></div></div>
        {onEvents && <button type="button" onClick={() => invokeAction('inspector.events.open')}
          title={actionHint('inspector.events.open', keymap)}>{t('inspector.events')}</button>}
        {onTraces && <button type="button" onClick={() => onTraces(detail.id)}>{t('inspector.traces')}</button>}
        {playerObserverPanel}
        {!playerObserverPanel && playerObserverEntity && !!space.playerObserverEventSources?.length && onPlayerObserverEvents &&
          <button type="button" onClick={() => onPlayerObserverEvents(playerObserverEntity)}>{t('inspector.observerHistory')}</button>}
        <details open><summary>{t('inspector.transform')}</summary><dl>
          <dt>{t('inspector.world')}</dt><dd>{connection.worldId}</dd>
          <dt>{t('inspector.position')}</dt><dd data-testid="entity-position">{coordinates(detail.position)}</dd>
          <dt>{t('inspector.velocity')}</dt><dd>{detail.velocity ? coordinates(detail.velocity) : t('common.unavailable')}</dd>
          <dt>{t('inspector.spatialCell')}</dt><dd data-testid="spatial-cell">{detail.spatialCell}</dd>
        </dl></details>
        <details open><summary>{t('inspector.authority')}</summary><dl>
          <dt>{t('inspector.authorityCell')}</dt><dd data-testid="authority-cell">{detail.authorityCell}</dd>
          <dt>{t('inspector.worker')}</dt><dd>{detail.authorityWorker || t('inspector.inProcess')}</dd>
          <dt>{t('inspector.epoch')}</dt><dd data-testid="authority-epoch">{detail.epoch}</dd>
          <dt>{t('inspector.stateVersion')}</dt><dd>{detail.version ?? t('common.unavailable')}</dd><dt>{t('inspector.viewVersion')}</dt><dd>{detail.viewVersion}</dd>
        </dl></details>
        <details open><summary>{t('inspector.ghosts')} <span>{detail.ghosts.length}</span></summary>
          {connection.queries.includes('entity-boundary-ghosts')
            ? <BoundaryGhostLookup key={query + '/' + detail.id} entityId={detail.id} query={query} />
            : detail.ghostsUnavailable ? <p className="muted detail-caption">{t('inspector.replicaInventoryMissing')}</p>
            : detail.ghosts.length === 0 && <p className="muted detail-caption">{t('inspector.noReplicas')}</p>}
          {detail.ghosts.map((g) => <dl key={g.replicaCell}><dt>{g.replicaCell}</dt>
            <dd>{t('entityDetails.ghostSource', { cell: g.sourceCell, epoch: g.epoch, version: g.viewVersion })}</dd></dl>)}
          {detail.ghostsOmitted && <p className="warning">{t('inspector.replicasTruncated')}</p>}
        </details>
        {detail.migration && <details open><summary>{t('inspector.migration')}</summary><dl>
          <dt>{t('inspector.phase')}</dt><dd>{detail.migration.stage}</dd>
          <dt>{t('inspector.operation')}</dt><dd>{detail.migration.id}</dd>
          <dt>{t('observation.source')}</dt><dd>{detail.migration.source} · {detail.migration.sourceCell} · {detail.migration.sourceEpoch}</dd>
          <dt>{t('inspector.target')}</dt><dd>{detail.migration.target} · {detail.migration.targetCell} · {detail.migration.targetEpoch}</dd>
        </dl></details>}
        {detail.timers && <details open><summary>{detail.timerScope === "durable" ? t('inspector.durableTimers') : t('inspector.planTimers')} <span>{detail.timers.length}</span></summary>
          <dl>{detail.timers.map((timer) => <div className="timer" key={timer.id}>
            <dt>{timer.group ?? timer.id}</dt><dd>{timer.at ? new Date(timer.at).toLocaleTimeString(locale) : timer.simTimeNs + " ns"}</dd></div>)}</dl>
          {detail.timersOmitted && <p className="warning">{t('inspector.timerTruncated')}</p>}
        </details>}
        {troop && connection.scenario?.actor === detail.id && <details open><summary>{t('inspector.march')}</summary><dl>
          <dt>{t('inspector.status')}</dt><dd>{troop.status}</dd><dt>{t('inspector.projectedPosition')}</dt><dd>{coordinates(troop.position)}</dd>
          <dt>{t('inspector.storedAnchor')}</dt><dd>{coordinates(troop.storedPosition)}</dd>
          <dt>{t('inspector.arrival')}</dt><dd>{troop.arrivalAt.startsWith('0001-') ? '—' : new Date(troop.arrivalAt).toLocaleTimeString(locale)}</dd>
          <dt>{t('inspector.waypoints')}</dt><dd>{troop.waypoints?.length ?? 0}</dd>
        </dl></details>}
        {connection.queries.includes('command-receipt') && <ReceiptLookup key={JSON.stringify([query, detail.id])} entityId={detail.id} query={query}
          canSelectOperation={connection.queries.includes('operation-receipt')} />}
        <details><summary>{t('inspector.components')}</summary>
          {detail.componentsOmitted ? <p className="warning">{t('inspector.componentsLimit')}</p> :
            Object.entries(detail.components ?? {}).map(([key, value]) =>
              <details className="component" key={key}><summary>{key}</summary><pre>{componentText(value)}</pre></details>)}
          {!detail.components && !detail.componentsOmitted && <p className="muted detail-caption">{t('inspector.noComponents')}</p>}
        </details>
      </>}
    </div>}
  </aside>
}
