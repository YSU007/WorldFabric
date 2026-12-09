import { ObserverLocation } from './ObserverLocation'
import { useEffect, useRef, useState, type FormEvent } from 'react'
import { acceptedConfiguration, type ConfigurationHistory, type HistoryAction } from './observerHistory'
import {
  APIError, playerObserverSchema, request, scope,
  type Connected, type PlayerAOIConfiguration, type PlayerAOISettings, type PlayerObserverMembership, type PlayerObserverSource, type Space,
} from './protocol'
import { actionHint, invokeAction, useActionGroup, useKeymap } from './interaction'
import { playerAOIBoundary, useWorld } from './store'

const fields = [
  { key: 'radius', label: 'Player entry radius', min: '0', step: 'any' },
  { key: 'hysteresis', label: 'Player exit margin', min: '0', step: 'any' },
  { key: 'maxEntities', label: 'Player membership limit', min: '1', step: '1' },
] as const

type Draft = Record<(typeof fields)[number]['key'], string>
type Override = Partial<PlayerAOISettings>

function draftFrom(config: PlayerAOIConfiguration): Draft {
  return {
    radius: config.override.radius?.toString() ?? '',
    hysteresis: config.override.hysteresis?.toString() ?? '',
    maxEntities: config.override.maxEntities?.toString() ?? '',
  }
}

function newestConfiguration(current: PlayerAOIConfiguration | undefined, candidate: PlayerAOIConfiguration) {
  return !current || BigInt(candidate.revision) >= BigInt(current.revision) ? candidate : current
}

const readSetting = (value: number, zeroMeansUnlimited = false) => value === 0 && zeroMeansUnlimited ? 'Unlimited' : String(value)

export function PlayerObserverPanel({ connection, space, entity, source, onHistory, allowEditing }: {
  connection: Connected; space: Space; entity: string; source?: PlayerObserverSource; onHistory?: () => void; allowEditing: boolean
}) {
  const playerSample = useWorld((state) => state.playerView)
  const [inspected, setConfiguration] = useState<PlayerAOIConfiguration>()
  const [membership, setMembership] = useState<PlayerObserverMembership>()
  const [history, setHistory] = useState<ConfigurationHistory<Override>>()
  const sampled = !source && connection.scenario?.instanceId === connection.instanceId && playerSample?.actor === entity &&
    playerSample.aoi?.entityId === entity ? playerSample.aoi : undefined
  const configuration = inspected && sampled ? newestConfiguration(inspected, sampled) : inspected
  const activeHistory = history?.revision === configuration?.revision ? history : undefined
  const key = JSON.stringify([connection.instanceId, space.id, entity, source?.instanceId])
  const draft = useWorld((state) => state.playerAOIDraft?.key === key ? state.playerAOIDraft : null)
  const staleDraft = draft && configuration && draft.expectedRevision !== configuration.revision
  const otherMode = useWorld((state) => state.playerControl || Boolean(state.observerDraft))
  const editor = useRef<HTMLFormElement>(null)
  const keymap = useKeymap()
  const [pending, setPending] = useState(true)
  const [error, setError] = useState('')
  const [notice, setNotice] = useState('')
  const [membershipError, setMembershipError] = useState('')
  const [expanded, setExpanded] = useState(true)
  const membershipRequest = useRef<AbortController | undefined>(undefined)
  const lifetime = useRef<AbortController | undefined>(undefined)
  const readScope = scope(connection, space)
  if (source) {
    readScope.set('source', source.id)
    readScope.set('sourceInstance', source.instanceId)
  }
  const scoped = readScope.toString()
  const remoteEditable = connection.studioMode === 'production' && source?.canConfigure === true
  const sandboxEditable = !source && connection.studioMode === 'sandbox' && connection.control.includes('configure-player-observer')
  const editable = allowEditing && (remoteEditable || sandboxEditable)
  const location = '/observers/player'

  function clearDraft() {
    if (useWorld.getState().playerAOIDraft?.key === key) useWorld.setState({ playerAOIDraft: null })
  }

  function updateDraft(change: Draft) {
    const current = useWorld.getState().playerAOIDraft
    if (current?.key === key && !current.pending) useWorld.setState({ playerAOIDraft: { ...current, values: change } })
  }

  function canStartEdit() {
    const state = useWorld.getState()
    if (!editable || !configuration?.limits) return 'Player Observer configuration permission is required.'
    if (pending) return 'Wait for the Runtime operation to finish.'
    if (state.playerControl || state.observerDraft || state.playerAOIDraft) return 'Finish the active map mode first.'
  }

  function beginEdit() {
    if (!configuration?.limits || canStartEdit()) return
    useWorld.setState({ playerAOIDraft: { key, entity, expectedRevision: configuration.revision, defaults: configuration.defaults, maxOuterRadius: configuration.limits.maxOuterRadius,
      values: draftFrom(configuration), step: 1, pending: false } })
    document.querySelector<HTMLCanvasElement>('canvas[data-studio-map]')?.focus()
  }

  function adjustRadius(direction: number, modifiers: { shiftKey: boolean; altKey: boolean }) {
    const current = useWorld.getState().playerAOIDraft
    if (current?.key !== key || current.pending) return
    const { radius, limit } = playerAOIBoundary(current)
    if (!Number.isFinite(radius) || !(limit > 0)) return
    const delta = direction * current.step * (modifiers.altKey ? .1 : modifiers.shiftKey ? 10 : 1)
    const next = Math.min(limit, Math.max(Number.EPSILON, Number((radius + delta).toPrecision(12))))
    updateDraft({ ...current.values, radius: String(next) })
  }

  useActionGroup({
    focused: (element) => Boolean(element?.matches('canvas[data-studio-map]')),
    ownsNumericEditor: (element) => editor.current?.contains(element) ?? false,
    handlers: {
      'aoi.player.edit.begin': { unavailable: canStartEdit, run: beginEdit },
      'aoi.player.export': { unavailable: exportUnavailable, run: exportScenario },
      'aoi.player.undo': { unavailable: () => historyUnavailable('undo'), run: () => restoreHistory('undo') },
      'aoi.player.redo': { unavailable: () => historyUnavailable('redo'), run: () => restoreHistory('redo') },
      ...(draft ? {
        'aoi.edit.apply': { unavailable: () => pending ? 'Wait for the Runtime operation to finish.' :
          staleDraft ? 'Cancel and reopen the edit from the latest revision.' : undefined,
          run: () => editor.current?.requestSubmit() },
        'aoi.edit.cancel': { unavailable: () => pending ? 'Wait for the Runtime operation to finish.' : undefined, run: clearDraft },
        'aoi.size.decrease': { run: (modifiers) => adjustRadius(-1, modifiers) },
        'aoi.size.increase': { run: (modifiers) => adjustRadius(1, modifiers) },
      } : {}),
    },
  })

  function checked(result: Awaited<ReturnType<typeof readConfiguration>>) {
    if (result.instanceId !== (source?.instanceId ?? connection.instanceId) || result.worldId !== connection.worldId ||
        result.spaceId !== space.id || result.configuration.entityId !== entity) {
      throw new Error('Unexpected Player Observer scope.')
    }
    return result.configuration
  }

  function readConfiguration(signal: AbortSignal) {
    return request(location + '?' + scoped + '&entity=' + encodeURIComponent(entity), playerObserverSchema, { signal })
  }

  function showError(failure: unknown) {
    setError(failure instanceof APIError && failure.code === 'conflict'
      ? 'Another session changed this configuration. Refresh before applying.'
      : failure instanceof Error ? failure.message : 'Player Observer unavailable.')
  }

  async function refresh(signal: AbortSignal, background = false) {
    if (!background) {
      membershipRequest.current?.abort()
      setPending(true)
      setError('')
    }
    try {
      const requestSignal = background ? AbortSignal.any([signal, AbortSignal.timeout(4000)]) : signal
      const result = await readConfiguration(requestSignal)
      if (!signal.aborted) {
        const current = checked(result)
        setConfiguration((previous) => newestConfiguration(previous, current))
        const next = result.membership
        setMembership((previous) => previous?.projectionId === next?.projectionId && previous?.sequence === next?.sequence
          ? previous : next)
        setMembershipError('')
      }
    } catch (failure) {
      if (!signal.aborted) {
        if (source) {
          setMembership(undefined)
          if (!background || (failure instanceof APIError && ['unauthenticated', 'permission_denied', 'not_found'].includes(failure.code))) {
            setConfiguration(undefined)
            clearDraft()
          }
        }
        if (background) setMembershipError('Live membership unavailable. Retrying.')
        else showError(failure)
      }
    } finally {
      if (!signal.aborted && !background) setPending(false)
    }
  }

  useEffect(() => {
    const abort = new AbortController()
    lifetime.current = abort
    void refresh(abort.signal)
    return () => {
      abort.abort()
      lifetime.current = undefined
      clearDraft()
    }
  }, [scoped, entity])

  useEffect(() => {
    if (!source || pending || !expanded) return
    let stopped = false
    let next: ReturnType<typeof setTimeout> | undefined
    const schedule = () => {
      if (!stopped && document.visibilityState === 'visible') next = setTimeout(read, 2000)
    }
    const read = async () => {
      const request = new AbortController()
      membershipRequest.current = request
      try {
        await refresh(request.signal, true)
      } finally {
        if (membershipRequest.current === request) membershipRequest.current = undefined
        if (!request.signal.aborted) schedule()
      }
    }
    const visibility = () => {
      clearTimeout(next)
      membershipRequest.current?.abort()
      schedule()
    }
    document.addEventListener('visibilitychange', visibility)
    schedule()
    return () => {
      stopped = true
      clearTimeout(next)
      membershipRequest.current?.abort()
      document.removeEventListener('visibilitychange', visibility)
    }
  }, [scoped, entity, pending, expanded])

  useEffect(() => {
    if (!editable) clearDraft()
  }, [editable, key])

  useEffect(() => {
    if (inspected && sampled && BigInt(sampled.revision) > BigInt(inspected.revision)) {
      setConfiguration((previous) => newestConfiguration(previous, sampled))
    }
  }, [inspected, sampled])

  function historyUnavailable(action: HistoryAction) {
    if (!editable || !configuration?.limits) return 'Player Observer configuration permission is required.'
    if (pending || draft || otherMode) return 'Finish the active edit or map mode first.'
    if (!activeHistory?.[action].length) return 'No matching changes in this Observer session.'
  }

  function restoreHistory(action: HistoryAction) {
    const target = activeHistory?.[action].at(-1)
    if (!target || historyUnavailable(action)) return
    void write(Object.keys(target).length ? target : undefined, action)
  }

  async function write(override?: Override, action?: HistoryAction) {
    const signal = lifetime.current?.signal
    const world = useWorld.getState()
    if (!signal || !editable || !configuration?.limits || pending || world.playerControl || world.observerDraft ||
        (world.playerAOIDraft && (world.playerAOIDraft.key !== key || world.playerAOIDraft.pending))) return
    const expectedRevision = world.playerAOIDraft?.expectedRevision ?? configuration.revision
    if (expectedRevision !== configuration.revision) return
    const operation = override ? 'configure' : 'reset'
    const headers = { 'Content-Type': 'application/json' } as Record<string, string>
    if (remoteEditable && source) {
      const verb = override ? 'Apply AOI to' : 'Reset AOI for'
      const target = `player #${entity} on ${source.id}, ${connection.worldId} / ${space.id} (revision ${expectedRevision})`
      if (!window.confirm(`${verb} ${target}?`)) return
      headers['X-WorldFabric-Confirm-Player-Observer'] = [source.instanceId, operation, entity, expectedRevision].join('/')
    }
    membershipRequest.current?.abort()
    if (world.playerAOIDraft) useWorld.setState({ playerAOIDraft: { ...world.playerAOIDraft, pending: true } })
    setPending(true)
    setError('')
    setNotice('')
    try {
      const result = await request(location + '/control?' + scoped, playerObserverSchema, {
        method: 'POST', signal, headers,
        body: JSON.stringify({ action: operation, entityId: entity,
          expectedRevision, override }),
      })
      if (signal.aborted) return
      const accepted = checked(result)
      if (source) setMembership(result.membership)
      setConfiguration((previous) => newestConfiguration(previous, accepted))
      if (accepted.revision !== expectedRevision) {
        setHistory(acceptedConfiguration(activeHistory, accepted.revision, configuration.override, action))
      }
      clearDraft()
      setNotice('Runtime accepted revision ' + accepted.revision + '.')
    } catch (failure) {
      if (!signal.aborted) showError(failure)
    } finally {
      if (!signal.aborted) {
        const current = useWorld.getState().playerAOIDraft
        if (current?.key === key) useWorld.setState({ playerAOIDraft: { ...current, pending: false } })
        setPending(false)
      }
    }
  }

  function apply(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const current = useWorld.getState().playerAOIDraft
    if (!current || current.key !== key) return
    const override: Partial<PlayerAOISettings> = {}
    for (const { key } of fields) {
      if (current.values[key] !== '') override[key] = Number(current.values[key])
    }
    if (override.radius !== undefined && override.radius <= 0) {
      setError('The player entry radius must be positive.')
      return
    }
    void write(Object.keys(override).length > 0 ? override : undefined)
  }

  const matchingSample = !source && configuration && playerSample?.actor === entity && playerSample.aoi?.revision === configuration.revision
  const matchingMembership = configuration && membership?.configurationRevision === configuration.revision ? membership : undefined
  useEffect(() => {
    const state = useWorld.getState()
    if (!matchingMembership?.geometry || !configuration || matchingSample || state.selected !== entity ||
        state.instanceId !== connection.instanceId || state.spaceId !== space.id) return
    const observed = { entity, sample: matchingMembership, effective: configuration.effective, source }
    useWorld.setState({ selectedPlayerObservation: observed })
    return () => {
      if (useWorld.getState().selectedPlayerObservation === observed) useWorld.setState({ selectedPlayerObservation: null })
    }
  }, [matchingMembership, configuration?.effective.radius, configuration?.effective.hysteresis, configuration?.effective.maxEntities,
    matchingSample, entity, connection.instanceId, space.id, source])
  const geometry = matchingSample ? playerSample.geometry : matchingMembership?.geometry
  const visible = matchingSample ? playerSample.visible : matchingMembership?.visible
  const captured = visible?.length
  const duration = matchingSample ? playerSample.captureDurationNs : matchingMembership?.captureDurationNs
  const sampledAt = matchingSample ? playerSample.sampledAt : matchingMembership?.sampledAt
  const entered = matchingSample ? playerSample.entered.length : matchingMembership?.entered
  const left = matchingSample ? playerSample.left.length : matchingMembership?.left
  const hasOverride = configuration && Object.keys(configuration.override).length > 0
  const scenario = connection.scenario
  const exportableScenario = scenario?.actor === entity && connection.profile === 'mmo'
    ? scenario.definition.id : undefined

  function exportUnavailable() {
    if (!editable || !exportableScenario || !configuration) return 'Select the Sandbox scene’s player observer.'
    if (draft || pending) return 'Finish editing the Player Observer configuration.'
  }

  function exportScenario() {
    if (exportUnavailable() || !configuration || !exportableScenario) return
    const steps = []
    if (hasOverride) steps.push({ id: 'apply-overrides', kind: 'configure-player-aoi', playerAOI: configuration.override })
    steps.push({ id: 'check-effective-aoi', kind: 'assert-player-aoi', effectiveAOI: configuration.effective })
    const catalog = { schemaVersion: 'v1', cases: [{
      id: 'project-player-aoi', name: 'Player AOI configuration', base: exportableScenario, steps,
    }] }
    const url = URL.createObjectURL(new Blob([JSON.stringify(catalog, null, 2) + '\n'], { type: 'application/json' }))
    const link = document.createElement('a')
    link.href = url
    link.download = 'worldfabric-player-aoi.json'
    link.click()
    setTimeout(() => URL.revokeObjectURL(url), 1000)
  }
  return <details className="player-observer" open={expanded} onToggle={(event) => setExpanded(event.currentTarget.open)}>
    <summary>Player Observer configuration</summary>
    <div className="debug-observer-actions">
      <button type="button" disabled={pending} onClick={() => {
        const signal = lifetime.current?.signal
        if (signal) {
          clearDraft()
          setNotice('')
          void refresh(signal)
        }
      }}>Refresh player configuration</button>
      {onHistory && configuration && <button type="button" onClick={onHistory}>Player Observer history</button>}
      {editable && exportableScenario && configuration && !draft &&
        <button type="button" disabled={pending} onClick={() => invokeAction('aoi.player.export')}
          title={actionHint('aoi.player.export', keymap)}>Export AOI scenario</button>}
      {editable && configuration?.limits && !draft &&
        <button type="button" disabled={pending || otherMode} onClick={() => invokeAction('aoi.player.edit.begin')}
          title={actionHint('aoi.player.edit.begin', keymap)}>Edit player AOI</button>}
    </div>
    {pending && <p role="status">Reading or applying Player Observer configuration…</p>}
    {error && <p role="alert" className="warning">{error}</p>}
    {expanded && membershipError && <p role="status">{membershipError}</p>}
    {notice && <p role="status">{notice}</p>}
    {configuration && <>
      <dl>
        <dt>World / Space</dt><dd>{connection.worldId} / {space.id}</dd>
        <dt>Target entity</dt><dd>#{configuration.entityId}</dd>
        <ObserverLocation connection={connection} space={space} source={source} target={configuration.entityId} />
        <dt>Configuration revision</dt><dd data-testid="player-observer-revision">{configuration.revision}</dd>
        <dt>Visibility policy</dt><dd>Profile authorization</dd>
        <dt>Membership update</dt>
        <dd>{configuration.samplingMode === 'on-request' ? 'On game observation request' : 'Unavailable'}</dd>
        <dt>Visible members</dt><dd data-testid="player-observer-member-count">{captured ?? 'Awaiting sample for this revision'}</dd>
        <dt>Last sample entered / left</dt><dd data-testid="player-observer-enter-left">{entered === undefined ? 'Unavailable' : [entered, left].join(' / ')}</dd>
        <dt>Projection capture time</dt><dd data-testid="player-observer-capture-duration">
          {duration === undefined ? 'Unavailable' : (Number(duration) / 1_000_000).toFixed(3) + ' ms'}
        </dd>
        {source && <><dt>Committed observation body</dt>
          <dd data-testid="player-observer-payload">{matchingMembership?.payloadBytes ? matchingMembership.payloadBytes + ' bytes' : 'Unavailable'}</dd>
          <dt>Observation Worker</dt><dd data-testid="player-observer-worker">{matchingMembership?.workerRead?.workerId ?? 'Unavailable'}</dd>
          <dt>Worker candidate body</dt><dd data-testid="player-observer-worker-bytes">
            {matchingMembership?.workerRead ? matchingMembership.workerRead.candidatePayloadBytes + ' bytes' : 'Unavailable'}</dd>
          <dt>Foreground replica responses</dt><dd data-testid="player-observer-foreground-replica-bytes">{matchingMembership?.workerRead?.replicaResponseBytes !== undefined
            ? matchingMembership?.workerRead.replicaResponseBytes + ' bytes' : 'Unavailable'}</dd>
          <dt>Boundary Ghost candidates</dt><dd data-testid="player-observer-boundary-candidates">
            {matchingMembership?.workerRead ? matchingMembership.workerRead.boundaryCandidates + ' before visibility' : 'Unavailable'}</dd>
          <dt>Visible via boundary Ghost</dt><dd data-testid="player-observer-boundary-members">
            {matchingMembership?.workerRead?.boundaryMembers?.length ?? 'Unavailable'}</dd>
        </>}
        <dt>Excluded from sampled AOI</dt>
        <dd data-testid="player-observer-exclusions">{matchingMembership?.exclusions ? (
          [matchingMembership.exclusions.outsideEffectiveRegion + ' outside effective region',
            matchingMembership.exclusions.visibilityPolicy + ' by visibility policy',
            matchingMembership.exclusions.entityLimit + ' by entity limit'].join(' · ')
        ) : 'Unavailable'}</dd>
        {geometry && <>
          <dt>Sampled anchor</dt><dd>{geometry.center.X}, {geometry.center.Y}</dd>
          <dt>Sampled entry / exit radius</dt><dd>{geometry.radius} / {geometry.exitRadius} world units</dd>
        </>}
        {sampledAt && <><dt>Membership sampled</dt><dd><time dateTime={sampledAt}>{new Date(sampledAt).toLocaleTimeString()}</time></dd></>}
      </dl>
      {source && !remoteEditable && <p className="muted">Gateway changes require authorized Management access.</p>}
      {remoteEditable && <p className="warning">Apply and Reset update the active player on {source?.id} after confirmation.</p>}
      {visible && <details className="player-observer-members">
        <summary>Visible entity IDs</summary>
        <p>{visible.length ? visible.map((id) => '#' + id).join(', ') : 'Empty membership'}</p>
      </details>}
      <table className="player-observer-settings">
        <thead><tr><th>Setting</th><th>Default</th><th>Override</th><th>Effective</th></tr></thead>
        <tbody>{fields.map(({ key, label }) => <tr key={key}>
          <th scope="row">{label.replace('Player ', '')}</th>
          <td>{readSetting(configuration.defaults[key], key === 'maxEntities')}</td>
          <td>{configuration.override[key] ?? 'Inherited'}</td>
          <td data-testid={`player-observer-${key}`}>{readSetting(configuration.effective[key], key === 'maxEntities')}</td>
        </tr>)}</tbody>
      </table>
      {staleDraft && <p className="warning" role="alert">Runtime configuration is now revision {configuration.revision}.
        Cancel this draft from revision {draft.expectedRevision} and reopen the edit.</p>}
      {draft && configuration.limits && <form ref={editor} className="debug-observer-editor" onSubmit={apply}>
        <p>{draft.pending ? 'Requested AOI · waiting for Runtime confirmation.' :
          'Preview AOI · apply to update the Runtime. Drag the map handle to adjust the radius.'}</p>
        <p>Empty fields inherit the Profile defaults. Effective exit radius is limited to {configuration.limits.maxOuterRadius} world units.</p>
        {fields.map(({ key, label, min, step }) => <label key={key}>{label}
          <input type="number" min={min} step={step}
            max={key === 'maxEntities' ? configuration.limits?.maxEntities : configuration.limits?.maxOuterRadius}
            value={draft.values[key]} disabled={pending} placeholder={String(configuration.defaults[key])}
            onChange={(event) => updateDraft({ ...draft.values, [key]: event.currentTarget.value })} />
        </label>)}
        <label>Player radius key step
          <input type="number" min="0" step="any" value={draft.step} disabled={pending} onChange={(event) => {
            const step = Number(event.currentTarget.value)
            if (Number.isFinite(step) && step > 0) useWorld.setState({ playerAOIDraft: { ...draft, step } })
          }} />
        </label>
        <div className="debug-observer-actions">
          <button type="submit" disabled={pending || Boolean(staleDraft)} title={actionHint('aoi.edit.apply', keymap)}>Apply player AOI</button>
          <button type="button" disabled={pending} onClick={() => invokeAction('aoi.edit.cancel')}
            title={actionHint('aoi.edit.cancel', keymap)}>Cancel player AOI edit</button>
        </div>
      </form>}
      {editable && configuration.limits && !draft && <div className="debug-observer-actions">
        {hasOverride && <button type="button" disabled={pending || otherMode} onClick={() => void write()}>Reset player AOI</button>}
        {history && <button type="button" disabled={Boolean(historyUnavailable('undo'))}
          onClick={() => invokeAction('aoi.player.undo')}>Undo player AOI</button>}
        {history && <button type="button" disabled={Boolean(historyUnavailable('redo'))}
          onClick={() => invokeAction('aoi.player.redo')}>Redo player AOI</button>}
      </div>}
    </>}
  </details>
}
