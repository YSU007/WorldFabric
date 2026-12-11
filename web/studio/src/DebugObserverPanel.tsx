import { useI18n } from './i18n'
import { StudioError } from './i18n/StudioError'
import { ObserverLocation } from './ObserverLocation'
import { useEffect, useRef, useState } from 'react'
import {
  APIError, debugObserverReceiptSchema, debugObserverResultSchema, request, scope,
  type Connected, type DebugObserverConfiguration, type ObserverSource, type PlayerObserverSource, type Space,
} from './protocol'
import { useWorld } from './store'
import { ObserverComparisonPanel } from './ObserverComparisonPanel'
import { actionHint, invokeAction, useActionGroup, useKeymap } from './interaction'
import { debugObserverScenario, downloadDebugObserverScenario } from './debugObserverScenario'
import { acceptedConfiguration, type ConfigurationHistory, type HistoryAction } from './observerHistory'

type DebugOverride = { configuration?: DebugObserverConfiguration }
type DebugMutation = 'create' | 'configure' | 'reset' | 'resync' | 'remove'


const periodicSamplingLabels = {
  scheduled: 'debugObserver.scheduled',
  succeeded: 'debugObserver.succeeded',
  timed_out: 'debugObserver.timedOut',
  unavailable: 'debugObserver.unavailable',
} as const

const defaults: DebugObserverConfiguration = {
  shape: 'circle', radius: 12, width: 0, height: 0, hysteresis: 2, offset: { X: 0, Y: 0 }, maxEntities: 64, enabled: true,
}

export function DebugObserverPanel({ connection, space, source, observerSource, onEvents, allowEditing }: {
  connection: Connected; space: Space; source?: ObserverSource; observerSource?: PlayerObserverSource; onEvents?: (id: string) => void; allowEditing: boolean
}) {
  const { t, locale, number } = useI18n()
  const remoteEditable = connection.studioMode === 'production' && source?.canConfigure === true
  const sandboxEditable = !source && connection.studioMode === 'sandbox' && connection.control.includes('debug-observer')
  const editable = allowEditing && (remoteEditable || sandboxEditable)
  const observer = useWorld((state) => state.debugObserver)
  const draft = useWorld((state) => state.observerDraft)
  const playerEdit = useWorld((state) => Boolean(state.playerAOIDraft))
  const target = useWorld((state) => state.detail?.id)
  const selectedPlayer = useWorld((state) => state.detailLive && state.detail?.kind === 'player' ? state.detail.id : undefined)
  const localPlayer = space.playerObservers && connection.queries.includes('player-observer-membership')
  const player = (observerSource || localPlayer) && (selectedPlayer ?? connection.scenario?.actor)
  const [open, setOpen] = useState(false)
  const [loadedList, setLoadedList] = useState<string>()
  const lifetime = useRef<AbortController>(undefined)
  const editor = useRef<HTMLFormElement>(null)
  const keymap = useKeymap()
  const [step, setStep] = useState(1)
  const [axis, setAxis] = useState<'width' | 'height'>('width')
  const [ids, setIDs] = useState<string[]>([])
  const [filterTarget, setFilterTarget] = useState(false)
  const [search, setSearch] = useState('')
  const supportsTarget = connection.queries.includes('debug-observer-target')
  const targetFilter = filterTarget && supportsTarget ? target : undefined
  const displayed = search.trim() ? ids.filter((id) => id.includes(search.trim().replace(/^#/, ''))) : ids
  const [selected, setSelected] = useState('')
  const [history, setHistory] = useState<ConfigurationHistory<DebugOverride> & { observerId: string }>()
  const activeHistory = history && observer && history.observerId === observer.id && history.revision === observer.revision ? history : undefined
  const [pending, setPending] = useState(false)
  const [notice, setNotice] = useState<{ revision: string; entered: string; left: string } | 'closed'>()
  const [failure, setFailure] = useState<unknown>()
  const [refreshFailure, setRefreshFailure] = useState('')
  const periodic = connection.queries.includes('debug-observer-periodic')
  const liveInterval = observer?.effective.enabled ? observer.effective.updateIntervalMs ?? 0 : 0
  const confirmedId = observer?.id
  const query = scope(connection, space)
  if (source) {
    query.set('source', source.id)
    query.set('sourceInstance', source.instanceId)
  }
  const location = '/observers/debug'
  const serialized = query.toString()
  const listKey = JSON.stringify([serialized, targetFilter])
  const listReady = open && loadedList === listKey

  function verifyScope(result: { instanceId: string; worldId: string; spaceId: string }) {
    if (result.instanceId !== (source?.instanceId ?? connection.instanceId) || result.worldId !== connection.worldId || result.spaceId !== space.id) {
      throw new Error('Observer response belongs to another Runtime scope.')
    }
  }

  useEffect(() => {
    if (!open) return
    const abort = new AbortController()
    lifetime.current = abort
    const params = new URLSearchParams(serialized)
    if (targetFilter) params.set('target', targetFilter)
    setIDs([])
    setLoadedList(undefined)
    setHistory(undefined)
    setRefreshFailure('')
    setSelected('')
    setPending(true)
    setFailure(undefined)
    void request(`${location}?${params}`, debugObserverResultSchema, { signal: abort.signal }).then((result) => {
      if (abort.signal.aborted) return
      verifyScope(result)
      if (result.target !== targetFilter) throw new Error('Observer list target differs from the selected entity.')
      setIDs(result.ids ?? [])
      setLoadedList(listKey)
      setSelected((previous) => previous && result.ids?.includes(previous) ? previous : result.ids?.[0] ?? '')
    }).catch((error: unknown) => {
      if (!abort.signal.aborted) setFailure(error)
    }).finally(() => { if (!abort.signal.aborted) setPending(false) })
    return () => {
      abort.abort()
      lifetime.current = undefined
      useWorld.setState({ debugObserver: null, debugObserverSource: null, observerComparison: null, observerDraft: null, observerWritePending: false })
    }
  }, [open, serialized, targetFilter, listKey])

  async function inspect(id: string) {
    setSelected(id)
    useWorld.setState({ debugObserver: null, debugObserverSource: null, observerDraft: null })
    setFailure(undefined)
    setRefreshFailure('')
    setNotice(undefined)
    const signal = lifetime.current?.signal
    if (!id || !signal) return
    setPending(true)
    query.set('observer', id)
    try {
      const result = await request(`${location}?${query}`, debugObserverResultSchema, { signal })
      if (signal.aborted) return
      verifyScope(result)
      if (result.observer?.id !== id) throw new Error('Observer response does not match the selected ID.')
      if (useWorld.getState().instanceId === connection.instanceId && !useWorld.getState().playerOnly) {
        useWorld.setState({ debugObserver: result.observer, debugObserverSource: source ?? null })
      }
    } catch (error) {
      if (!signal.aborted) setFailure(error)
    } finally { if (!signal.aborted) setPending(false) }
  }

  useEffect(() => {
    if (!editable) useWorld.setState({ observerDraft: null })
  }, [editable])

  const editing = Boolean(draft) || playerEdit
  useEffect(() => {
    if (!open || pending || editing || !confirmedId || liveInterval === 0) return
    const abort = new AbortController()
    const params = new URLSearchParams(serialized)
    params.set('observer', confirmedId)
    const delay = Math.max(liveInterval, 400)
    async function refresh() {
      try {
        const next = await request(location + '?' + params, debugObserverResultSchema, { signal: abort.signal })
        if (abort.signal.aborted) return
        verifyScope(next)
        const sample = next.observer
        const state = useWorld.getState()
        const current = state.debugObserver
        if (!sample || !current || sample.id !== confirmedId || current.id !== confirmedId) return
        if (state.instanceId !== connection.instanceId || state.playerOnly || state.observerWritePending ||
          state.observerDraft || state.playerAOIDraft) return
        if (BigInt(sample.revision) >= BigInt(current.revision) &&
          Date.parse(sample.sampledAt) >= Date.parse(current.sampledAt)) {
          useWorld.setState({ debugObserver: sample, debugObserverSource: source ?? null })
        }
        setRefreshFailure('')
      } catch (error) {
        if (abort.signal.aborted) return
        setRefreshFailure(message(error))
        if (error instanceof APIError && ['not_found', 'permission_denied', 'unauthenticated'].includes(error.code)) {
          useWorld.setState({ debugObserver: null, debugObserverSource: null, observerComparison: null })
          return
        }
      }
      if (!abort.signal.aborted) timer = setTimeout(refresh, delay)
    }
    let timer = setTimeout(refresh, delay)
    return () => {
      abort.abort()
      clearTimeout(timer)
    }
  }, [open, pending, editing, confirmedId, liveInterval, serialized, connection.instanceId, targetFilter])

  function writeUnavailable(action: DebugMutation) {
    const state = useWorld.getState()
    if (!editable) return t('debugObserver.requiresManage')
    if (!open) return t('debugObserver.openInspector')
    if (!listReady || !lifetime.current || lifetime.current.signal.aborted) return t('debugObserver.waitingList')
    if (pending || state.observerWritePending) return t('debugObserver.waitingOperation')
    if (state.playerOnly || state.playerControl || state.playerAOIDraft) return t('debugObserver.finishPlayer')
    if ((action === 'create' || action === 'remove') && state.observerDraft) return t('debugObserver.finishAOI')
    if (action !== 'create' && !observer?.leaseExpiresAt) return t('debugObserver.inspectTemporary')
  }

  async function mutate(action: DebugMutation, restored?: { action: HistoryAction; value: DebugOverride }) {
    if (writeUnavailable(action)) return
    const signal = lifetime.current?.signal
    if (!signal) return
    if (remoteEditable && action === 'remove' &&
      !window.confirm(`Remove temporary Debug Observer #${observer?.id} on ${source?.id}?`)) return
    setPending(true)
    useWorld.setState({ observerWritePending: true, observerComparison: null })
    setFailure(undefined)
    setNotice(undefined)
    const bounds = space.bounds
    const anchor = { X: bounds.Min.X + (bounds.Max.X - bounds.Min.X) / 2, Y: bounds.Min.Y + (bounds.Max.Y - bounds.Min.Y) / 2 }
    const command = action === 'create'
      ? { action, requestId: crypto.randomUUID(), ...(target ? { target } : { position: anchor }), configuration: defaults }
      : { action, id: observer?.id, expectedRevision: action === 'resync' ? undefined : observer?.revision,
          configuration: action === 'configure' ? (restored ? restored.value.configuration : draft) : undefined }
    try {
      const result = await request(`${location}/control?${query}`, debugObserverReceiptSchema, {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(command), signal,
      })
      if (signal.aborted) return
      verifyScope(result)
      if (result.action !== action || (action !== 'create' && result.id !== observer?.id)) throw new Error('Unexpected Observer receipt.')
      if (useWorld.getState().instanceId !== connection.instanceId || useWorld.getState().playerOnly) return
      useWorld.setState({ debugObserver: result.observer ?? null, debugObserverSource: result.observer ? source ?? null : null, observerDraft: null })
      if (action === 'create' || action === 'remove') setHistory(undefined)
      if ((action === 'configure' || action === 'reset') && observer && result.observer && observer.revision !== result.observer.revision) {
        const previous = { configuration: observer.overridden ? observer.effective : undefined }
        setHistory({ ...acceptedConfiguration(activeHistory, result.observer.revision, previous, restored?.action), observerId: result.id })
      }
      if (action === 'create') setIDs((previous) => previous.includes(result.id) ? previous : [...previous, result.id])
      if (action === 'remove') setIDs((previous) => previous.filter((id) => id !== result.id))
      setSelected(action === 'remove' ? '' : result.id)
      setNotice(action === 'remove' ? 'closed' : {
        revision: result.observer?.revision ?? '—', entered: result.entered.join(', ') || '—', left: result.left.join(', ') || '—',
      })
    } catch (error) {
      if (!signal.aborted) setFailure(error)
    } finally {
      if (!signal.aborted) {
        useWorld.setState({ observerWritePending: false })
        setPending(false)
      }
    }
  }

  const hasLease = Boolean(observer?.leaseExpiresAt)
  const exportCatalog = editable && observer && hasLease && debugObserverScenario(connection.scenario, observer)
  function exportUnavailable() {
    if (!exportCatalog || !open || useWorld.getState().playerOnly) return t('debugObserver.exportRequires')
    const state = useWorld.getState()
    if (pending || state.observerDraft || state.playerAOIDraft || state.observerWritePending) return t('debugObserver.exportFinish')
  }
  function adjust(direction: number, { shiftKey, altKey }: { shiftKey: boolean; altKey: boolean }) {
    const current = useWorld.getState().observerDraft
    if (!current) return
    const field = current.shape === 'circle' ? 'radius' : axis
    const delta = direction * step * (altKey ? .1 : shiftKey ? 10 : 1)
    const size = Math.max(.01, Number(((Number.isFinite(current[field]) ? current[field] : .01) + delta).toFixed(4)))
    useWorld.setState({ observerDraft: { ...current, [field]: size } })
  }
  function cannotEdit() {
    if (useWorld.getState().playerAOIDraft) return t('debugObserver.finishPlayerObserver')
    if (!editable || !hasLease) return t('debugObserver.requiresEdit')
    if (!open || useWorld.getState().playerOnly) return t('debugObserver.openInspector')
    if (pending || useWorld.getState().observerWritePending) return t('debugObserver.waitingOperation')
  }
  function canUseDraft() {
    return cannotEdit() ?? (!useWorld.getState().observerDraft ? t('debugObserver.beginEdit') : undefined)
  }
  function historyUnavailable(action: HistoryAction) {
    return cannotEdit() ?? (useWorld.getState().observerDraft ? t('debugObserver.finishAOI') :
      !activeHistory?.[action].length ? 'No matching changes in this Observer session.' : undefined)
  }
  function restoreHistory(action: HistoryAction) {
    const value = activeHistory?.[action].at(-1)
    if (!value || historyUnavailable(action)) return
    void mutate(value.configuration ? 'configure' : 'reset', { action, value })
  }
  useActionGroup({
    focused: (element) => Boolean(element?.matches('canvas[data-studio-map]')),
    ownsNumericEditor: (element) => editor.current?.contains(element) ?? false,
    handlers: playerEdit ? {} : {
      'aoi.debug.create': { unavailable: () => writeUnavailable('create'), run: () => void mutate('create') },
      'aoi.debug.remove': { unavailable: () => writeUnavailable('remove'), run: () => void mutate('remove') },
      'aoi.debug.undo': { unavailable: () => historyUnavailable('undo'), run: () => restoreHistory('undo') },
      'aoi.debug.redo': { unavailable: () => historyUnavailable('redo'), run: () => restoreHistory('redo') },
      'aoi.debug.export': {
        unavailable: exportUnavailable,
        run: () => { if (exportCatalog) downloadDebugObserverScenario(exportCatalog) },
      },
      'aoi.edit.begin': {
        unavailable: () => cannotEdit() ?? (useWorld.getState().observerDraft ? t('debugObserver.editing') : undefined),
        run: () => { if (observer) useWorld.setState({ observerDraft: observer.effective }) },
      },
      'aoi.edit.cancel': { unavailable: canUseDraft, run: () => useWorld.setState({ observerDraft: null }) },
      'aoi.edit.apply': { unavailable: canUseDraft, run: () => editor.current?.requestSubmit() },
      'aoi.size.decrease': { unavailable: canUseDraft, run: (modifiers) => adjust(-1, modifiers) },
      'aoi.size.increase': { unavailable: canUseDraft, run: (modifiers) => adjust(1, modifiers) },
    },
  })
  return <details className="debug-observers" onToggle={(event) => {
    const expanded = event.currentTarget.open
    if (!expanded) setLoadedList(undefined)
    setOpen(expanded)
  }}>
    <summary>{t('debugObserver.observers')}</summary>
    {editable && <button type="button" disabled={Boolean(writeUnavailable('create'))} onClick={() => invokeAction('aoi.debug.create')}
      title={actionHint('aoi.debug.create', keymap)}>
      {target ? t('debugObserver.createFor', { id: target }) : t('debugObserver.center')}
    </button>}
    {supportsTarget && <label><input type="checkbox" checked={filterTarget && !!target} disabled={!target || pending || Boolean(draft)}
      onChange={(event) => setFilterTarget(event.currentTarget.checked)} / > {t('debugObserver.selectedOnly')}</label>}
    <input aria-label={t('debugObserver.search')} placeholder={t('debugObserver.filter')} value={search} maxLength={21}
      disabled={pending || Boolean(draft)} onChange={(event) => {
        setSearch(event.currentTarget.value)
        setSelected('')
        useWorld.setState({ debugObserver: null, debugObserverSource: null })
      }} />
    {!pending && !!search && displayed.length === 0 && <p role="status">{t('debugObserver.noMatch')}</p>}
    <form className="find-entity" onSubmit={(event) => { event.preventDefault(); void inspect(selected) }}>
      <select aria-label={t('debugObserver.observer')} value={selected} disabled={pending || Boolean(draft)}
        onChange={(event) => setSelected(event.currentTarget.value)}>
        <option value="">{t('debugObserver.choose')}</option>
        {displayed.map((id) => <option key={id} value={id}>#{id}</option>)}
      </select>
      <button disabled={!displayed.includes(selected) || pending || Boolean(draft)}>{t('debugObserver.inspect')}</button>
    </form>
    {open && connection.queries.includes('debug-observer-comparison') &&
      <ObserverComparisonPanel key={serialized} query={serialized} ids={ids} blocked={pending || Boolean(draft) || playerEdit}
        player={player ? { entityId: player, source: observerSource } : undefined}
        world={connection.worldId} instance={connection.instanceId} debugInstance={source?.instanceId} space={space.id} />}
    {!editable && <p className="muted">{t('debugObserver.readOnly')}</p>}
    {source && <p className="muted">{t('debugObserver.retained', { node: source.id })}</p>}
    {remoteEditable && <p className="warning">{t('debugObserver.temporaryChanges', { node: source?.id ?? '' })}</p>}
    {Boolean(failure) && <StudioError reason={failure} notice={failure instanceof APIError && failure.code === 'conflict' ? 'debugObserver.revisionConflict' : undefined} />}
    {refreshFailure && <StudioError reason={refreshFailure} fallback="debugObserver.refresh" />}
    {notice && <p role="status">{notice === 'closed' ? t('debugObserver.closed') : t('debugObserver.publication', notice)}</p>}
    {observer && <dl>
      <dt>{t('debugObserver.revision')}</dt><dd>#{observer.id} / <span data-testid="observer-revision">{observer.revision}</span></dd>
      <dt>{t('debugObserver.type')}</dt><dd>{t('debugObserver.observer')}</dd>
      <dt>{t('debugObserver.world')}</dt><dd>{connection.worldId}</dd>
      <dt>{t('debugObserver.space')}</dt><dd>{space.id}</dd>
      <ObserverLocation connection={connection} space={space} source={source} target={observer.target} />
      <dt>{t('debugObserver.anchor')}</dt><dd>{observer.target ? t('inspector.entityName', { id: observer.target }) : t('debugObserver.fixed')}</dd>
      <dt>{t('debugObserver.policy')}</dt><dd>{t('debugObserver.scope')}</dd>
      <dt>{t('debugObserver.configurationSource')}</dt><dd>{t(observer.overridden ? 'timeline.observerOverride' : 'timeline.creationDefaults')}</dd>
      <dt>{t('debugObserver.defaultShape')}</dt><dd>{t(observer.defaults.shape === 'circle' ? 'debugObserver.circle' : 'debugObserver.rectangle')}</dd>
      <dt>{t('debugObserver.effectiveShape')}</dt><dd>{t(observer.effective.shape === 'circle' ? 'debugObserver.circle' : 'debugObserver.rectangle')} · {t(observer.effective.enabled ? 'timeline.enabled' : 'timeline.disabled')}</dd>
      <dt>{t('debugObserver.effectiveSize')}</dt><dd>{observer.effective.shape === 'circle' ? observer.effective.radius : `${observer.effective.width} × ${observer.effective.height}`}</dd>
      <dt>{t('debugObserver.exitMargin')}</dt><dd>{t('observation.units', { value: number(observer.effective.hysteresis) })}</dd>
      {(periodic || !!observer.effective.updateIntervalMs) && <><dt>{t('debugObserver.updateInterval')}</dt><dd data-testid="observer-cadence">
        {observer.effective.updateIntervalMs ? observer.effective.updateIntervalMs + ' ms' : t('debugObserver.manual')}</dd></>}
      {observer.sampling && <><dt>{t('debugObserver.periodicSampling')}</dt><dd data-testid="observer-periodic-status">
        {t(periodicSamplingLabels[observer.sampling.status])}
        {observer.sampling.lastAttemptAt && <> · <time dateTime={observer.sampling.lastAttemptAt}>
          {new Date(observer.sampling.lastAttemptAt).toLocaleTimeString(locale)}</time></>}</dd></>}
      <dt>{t('debugObserver.reconciliation')}</dt><dd data-testid="observer-reconciliation-ns">
        {observer.diagnostics?.membershipReconciliationNs ? observer.diagnostics.membershipReconciliationNs + ' ns' : t('common.unavailable')}</dd>
      <dt>{t('debugObserver.sampled')}</dt><dd><time data-testid="observer-sampled-at" dateTime={observer.sampledAt}>{new Date(observer.sampledAt).toLocaleTimeString(locale)}</time></dd>
      {observer.leaseExpiresAt && <><dt>{t('debugObserver.lease')}</dt><dd><time dateTime={observer.leaseExpiresAt}>{new Date(observer.leaseExpiresAt).toLocaleTimeString(locale)}</time></dd></>}
      <dt>{t('debugObserver.visible')}</dt><dd data-testid="observer-members">{observer.membership.join(', ') || '—'}</dd>
    </dl>}
    {observer && onEvents && connection.queries.includes('debug-observer-events') &&
      <button type="button" onClick={() => onEvents(observer.id)}>{t('debugObserver.events')}</button>}
    {observer && editable && (!draft ? <div className="debug-observer-actions">
      <button type="button" disabled={pending || !observer.leaseExpiresAt || playerEdit} onClick={() => invokeAction('aoi.edit.begin')} title={actionHint('aoi.edit.begin', keymap)}>{t('debugObserver.edit')}</button>
      <button type="button" disabled={pending || !observer.leaseExpiresAt} onClick={() => void mutate('resync')}>{t('debugObserver.resample')}</button>
      <button type="button" disabled={pending || !hasLease || !observer.overridden} onClick={() => void mutate('reset')}>{t('debugObserver.reset')}</button>
      <button type="button" disabled={Boolean(writeUnavailable('remove'))} onClick={() => invokeAction('aoi.debug.remove')}
        title={actionHint('aoi.debug.remove', keymap)}>{t('debugObserver.close')}</button>
      {history && <button type="button" disabled={Boolean(historyUnavailable('undo'))}
        onClick={() => invokeAction('aoi.debug.undo')} title={actionHint('aoi.debug.undo', keymap)}>{t('debugObserver.undo')}</button>}
      {history && <button type="button" disabled={Boolean(historyUnavailable('redo'))}
        onClick={() => invokeAction('aoi.debug.redo')} title={actionHint('aoi.debug.redo', keymap)}>{t('debugObserver.redo')}</button>}
      {exportCatalog && <button type="button" disabled={Boolean(exportUnavailable())} onClick={() => invokeAction('aoi.debug.export')}
        title={actionHint('aoi.debug.export', keymap)}>{t('debugObserver.export')}</button>}
    </div> : <form ref={editor} className="debug-observer-editor" onSubmit={(event) => { event.preventDefault(); void mutate('configure') }}>
      <p>{t('debugObserver.preview')}</p>
      <label>{t('debugObserver.shape')}<select aria-label={t('debugObserver.aoiShape')} value={draft.shape} disabled={pending} onChange={(event) => {
        const circle = event.currentTarget.value === 'circle'
        useWorld.setState({ observerDraft: { ...draft, shape: circle ? 'circle' : 'rectangle',
          radius: circle ? 12 : 0, width: circle ? 0 : 24, height: circle ? 0 : 16 } })
      }}><option value="circle">{t('debugObserver.circle')}</option><option value="rectangle">{t('debugObserver.rectangle')}</option></select></label>
      {draft.shape === 'circle'
        ? <NumberField name={t('debugObserver.radius')} min={.01} value={draft.radius} disabled={pending} update={(radius) => useWorld.setState({ observerDraft: { ...draft, radius } })} />
        : <>
          <NumberField name={t('debugObserver.width')} min={.01} value={draft.width} disabled={pending} update={(width) => useWorld.setState({ observerDraft: { ...draft, width } })} />
          <NumberField name={t('debugObserver.height')} min={.01} value={draft.height} disabled={pending} update={(height) => useWorld.setState({ observerDraft: { ...draft, height } })} />
        </>}
      <label>{t('debugObserver.sizeStep')}<select value={step} onChange={(event) => setStep(Number(event.currentTarget.value))}>
        {[.1, .5, 1, 5].map((option) => <option key={option} value={option}>{t('observation.units', { value: number(option) })}</option>)}
      </select></label>
      {draft.shape === 'rectangle' && <label>{t('debugObserver.sizeAxis')}<select value={axis} onChange={(event) => setAxis(event.currentTarget.value as typeof axis)}>
        <option value="width">{t('debugObserver.width')}</option><option value="height">{t('debugObserver.height')}</option>
      </select></label>}
      <NumberField name={t('debugObserver.hysteresis')} min={0} value={draft.hysteresis} disabled={pending} update={(hysteresis) => useWorld.setState({ observerDraft: { ...draft, hysteresis } })} />
      <NumberField name={t('debugObserver.offsetX')} value={draft.offset.X} disabled={pending} update={(X) => useWorld.setState({ observerDraft: { ...draft, offset: { ...draft.offset, X } } })} />
      <NumberField name={t('debugObserver.offsetY')} value={draft.offset.Y} disabled={pending} update={(Y) => useWorld.setState({ observerDraft: { ...draft, offset: { ...draft.offset, Y } } })} />
      <NumberField name={t('debugObserver.limit')} min={1} max={512} step={1} value={draft.maxEntities} disabled={pending}
        update={(maxEntities) => useWorld.setState({ observerDraft: { ...draft, maxEntities } })} />
      {periodic && <label>{t('debugObserver.updateInterval')}<select value={draft.updateIntervalMs ?? 0} disabled={pending} onChange={(event) => {
        const interval = Number(event.currentTarget.value)
        useWorld.setState({ observerDraft: { ...draft, updateIntervalMs: interval || undefined } })
      }}>
        <option value={0}>{t('debugObserver.manual')}</option>
        {[...new Set([250, 500, 1000, 2000, 5000, draft.updateIntervalMs].filter((interval): interval is number => !!interval))]
          .sort((a, b) => a - b).map((interval) => <option key={interval} value={interval}>{interval} ms</option>)}
      </select></label>}
      <label><input type="checkbox" checked={draft.enabled} disabled={pending}
        onChange={(event) => useWorld.setState({ observerDraft: { ...draft, enabled: event.currentTarget.checked } })} / > {t('debugObserver.enabled')}</label>
      <div className="debug-observer-actions">
        <button type="submit" disabled={pending} title={actionHint('aoi.edit.apply', keymap)}>{t('debugObserver.apply')}</button>
        <button type="button" disabled={pending} onClick={() => invokeAction('aoi.edit.cancel')} title={actionHint('aoi.edit.cancel', keymap)}>{t('debugObserver.cancel')}</button>
      </div>
    </form>)}
  </details>
}

function NumberField({ name, value, min, max, step = 'any', disabled, update }: {
  name: string; value: number; min?: number; max?: number; step?: string | number; disabled: boolean; update: (value: number) => void
}) {
  return <label>{name}<input type="number" required value={Number.isFinite(value) ? value : ''} min={min} max={max} step={step}
    disabled={disabled} onChange={(event) => update(event.currentTarget.valueAsNumber)} /></label>
}

function message(error: unknown) {
  return error instanceof Error ? error.message : 'Debug Observer unavailable.'
}
