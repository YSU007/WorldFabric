import { useLayoutEffect, useRef, useState } from 'react'
import { debugObserverResultSchema, playerObserverSchema, request, type DebugObserver, type PlayerObserverSource } from './protocol'
import { compareObserverSamples, observerComparisonColors, observerComparisonLabel, type ComparedObserver, type ObserverComparison } from './observerComparison'
import { useWorld } from './store'

type Scope = { query: string; instance: string; debugInstance?: string; world: string; space: string }
type PlayerChoice = { entityId: string; source?: PlayerObserverSource }
type Props = Scope & { ids: readonly string[]; blocked: boolean; player?: PlayerChoice }

function playerKey({ entityId, source }: PlayerChoice) {
  return JSON.stringify([entityId, source?.id, source?.instanceId])
}

function sampleTime(value: string) {
  return new Date(value).toLocaleTimeString(undefined, {
    hour: '2-digit', minute: '2-digit', second: '2-digit', fractionalSecondDigits: 3,
  })
}

function membershipRate(entered: number, left: number, from: string | undefined, to: string) {
  if (!from) return 'Unavailable'
  const seconds = (Date.parse(to) - Date.parse(from)) / 1000
  return seconds > 0 ? `${(entered / seconds).toFixed(1)} / ${(left / seconds).toFixed(1)} per s` : 'Unavailable'
}

export function ObserverComparisonPanel({ ids, blocked, player, ...scope }: Props) {
  const result = useWorld((state) => state.observerComparison)
  const [selected, select] = useState<string[]>([])
  const [players, setPlayers] = useState<PlayerChoice[]>([])
  const [open, setOpen] = useState(false)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const active = useRef<AbortController | undefined>(undefined)
  const choices = selected.filter((id) => ids.includes(id))
  const size = choices.length + players.length
  const playerSelected = player && players.some((choice) => playerKey(choice) === playerKey(player))

  function clear() {
    active.current?.abort()
    active.current = undefined
    useWorld.setState({ observerComparison: null })
  }

  useLayoutEffect(() => () => clear(), [])
  useLayoutEffect(() => {
    if (blocked) {
      clear()
      setLoading(false)
    }
  }, [blocked])

  function checkScope(response: { instanceId: string; worldId: string; spaceId: string }, instance = scope.instance) {
    if (response.instanceId !== instance || response.worldId !== scope.world || response.spaceId !== scope.space) {
      throw new Error('An Observer sample belongs to a different Runtime scope.')
    }
  }

  async function debugSamples(signal: AbortSignal): Promise<ObserverComparison> {
    const params = new URLSearchParams(scope.query)
    for (const id of choices) params.append('compare', id)
    const response = await request(`/observers/debug?${params}`, debugObserverResultSchema, { signal })
    checkScope(response, scope.debugInstance)
    if (!response.comparison || response.comparison.rows.length !== choices.length ||
        response.comparison.rows.some((row, index) => row.observer.id !== choices[index])) {
      throw new Error('Observer comparison did not match the requested IDs.')
    }
    return {
      ...response.comparison,
      rows: response.comparison.rows.map(({ observer: sample, difference }) => ({ observer: { type: 'debug', sample }, difference })),
    }
  }

  async function selectedSamples(signal: AbortSignal): Promise<ObserverComparison> {
    const debug = choices.map(async (id): Promise<ComparedObserver> => {
      const params = new URLSearchParams(scope.query)
      params.set('observer', id)
      const response = await request(`/observers/debug?${params}`, debugObserverResultSchema, { signal })
      checkScope(response, scope.debugInstance)
      if (response.observer?.id !== id) throw new Error('A Debug Observer sample differs from the selected ID.')
      return { type: 'debug', sample: response.observer }
    })
    const live = players.map(async (choice): Promise<ComparedObserver> => {
      const params = new URLSearchParams(scope.query)
      params.delete('source')
      params.delete('sourceInstance')
      params.set('entity', choice.entityId)
      if (choice.source) {
        params.set('source', choice.source.id)
        params.set('sourceInstance', choice.source.instanceId)
      }
      const sample = await request(`/observers/player?${params}`, playerObserverSchema, { signal })
      checkScope(sample, choice.source?.instanceId)
      if (sample.configuration.entityId !== choice.entityId) throw new Error('A Player Observer sample differs from the selected entity.')
      const membership = sample.membership
      if (!membership) throw new Error(`Player #${choice.entityId} has no retained Runtime membership.`)
      if (membership.configurationRevision !== sample.configuration.revision) {
        throw new Error(`Player #${choice.entityId} membership is awaiting the current configuration revision.`)
      }
      return { type: 'player', sample: { ...sample, membership }, source: choice.source?.id ?? 'World Runtime', key: playerKey(choice) }
    })
    return compareObserverSamples(await Promise.all([...debug, ...live]))
  }

  async function compare() {
    if (size < 2 || size > 4 || blocked || loading) return
    clear()
    const abort = new AbortController()
    active.current = abort
    setLoading(true)
    setError('')
    const signal = AbortSignal.any([abort.signal, AbortSignal.timeout(3000)])
    try {
      const comparison = await (players.length ? selectedSamples(signal) : debugSamples(signal))
      const current = useWorld.getState()
      if (!abort.signal.aborted && current.instanceId === scope.instance && current.spaceId === scope.space &&
          !current.playerOnly && !current.observerWritePending && !current.observerDraft && !current.playerAOIDraft) {
        useWorld.setState({ observerComparison: comparison })
      }
    } catch (failure) {
      if (!abort.signal.aborted) setError(failure instanceof Error ? failure.message : 'Observer comparison unavailable.')
    } finally {
      if (!abort.signal.aborted) {
        active.current = undefined
        setLoading(false)
        abort.abort()
      }
    }
  }

  return <details className="observer-comparison" onToggle={(event) => {
    const next = event.currentTarget.open
    setOpen(next)
    if (!next) { clear(); setLoading(false) }
  }}>
    <summary>Compare Observers</summary>
    {open && <>
      <fieldset className="observer-comparison-choices" disabled={blocked || loading}>
        <legend>Choose two to four Observers</legend>
        {ids.map((id) => <label key={id}>
          <input type="checkbox" checked={choices.includes(id)} disabled={size >= 4 && !choices.includes(id)}
            onChange={(event) => {
              clear()
              setError('')
              select(event.currentTarget.checked ? [...choices, id] : choices.filter((chosen) => chosen !== id))
            }} /> Observer #{id}
        </label>)}
        {players.map((choice) => <button key={playerKey(choice)} type="button" onClick={() => {
          clear()
          setError('')
          setPlayers(players.filter((entry) => playerKey(entry) !== playerKey(choice)))
        }}>Remove Player #{choice.entityId} · {choice.source?.id ?? 'World Runtime'}</button>)}
        {!player && players.length < 2 && <p className="muted">Select a player to add a retained projection.</p>}
        {player && !playerSelected && <button type="button" disabled={size >= 4} onClick={() => {
          clear()
          setError('')
          setPlayers([...players, player])
        }}>Add Player #{player.entityId} · {player.source?.id ?? 'World Runtime'}</button>}
      </fieldset>
      <button type="button" disabled={blocked || loading || size < 2} onClick={() => void compare()}>Compare samples</button>
      {loading && <p role="status">Reading Runtime samples…</p>}
      {error && <p role="alert" className="warning">{error}</p>}
      {result && <>
        <p className="muted">Retained samples {sampleTime(result.oldestSampleAt)} – {sampleTime(result.newestSampleAt)}. Membership is read from each Observer's latest retained projection.</p>
        <p>Shared members <b data-testid="observer-comparison-shared">{result.sharedMembers.length}</b></p>
        {result.sharedMembers.length > 0 && <details><summary>Shared entity IDs</summary>
          <p data-testid="observer-comparison-shared-ids">{result.sharedMembers.join(', ')}</p>
        </details>}
        {result.rows.map(({ observer, difference }, index) => observer.type === 'debug'
          ? <DebugComparisonRow key={observer.sample.id} observer={observer.sample} difference={difference} index={index} />
          : <PlayerComparisonRow key={observer.key} observer={observer} difference={difference} index={index} />)}
      </>}
    </>}
  </details>
}

function RowLabel({ index }: { index: number }) {
  const color = '#' + observerComparisonColors[index].toString(16).padStart(6, '0')
  return <span style={{ color }}>{observerComparisonLabel(index)}</span>
}

function Difference({ ids, testId }: { ids: string[]; testId: string }) {
  return ids.length > 0 && <details><summary>Entity IDs outside common set</summary>
    <p data-testid={testId}>{ids.join(', ')}</p>
  </details>
}

function DebugComparisonRow({ observer, difference, index }: { observer: DebugObserver; difference: string[]; index: number }) {
  const config = observer.effective
  const window = observer.diagnostics?.membershipWindow
  const shape = config.shape === 'circle' ? `Circle · radius ${config.radius}` : `Rectangle · ${config.width} × ${config.height}`
  return <section className="observer-comparison-row" aria-label={`Compared observer ${observer.id}`}>
    <h3><RowLabel index={index} /> Observer #{observer.id}</h3>
    <dl>
      <dt>Revision / shape</dt><dd>{observer.revision} · {shape}{config.enabled ? '' : ' · Disabled'}</dd>
      <dt>Hysteresis</dt><dd>{config.hysteresis} world units</dd>
      <dt>Sampled</dt><dd><time dateTime={observer.sampledAt}>{sampleTime(observer.sampledAt)}</time></dd>
      <dt>Visible members</dt><dd>{observer.membership.length}</dd>
      <dt>Outside common set</dt><dd>{difference.length}</dd>
      <dt>Enter / leave rate</dt><dd>{window ? membershipRate(window.entered, window.left, window.from, window.to) : 'Unavailable'}</dd>
      <dt>Ghost dependencies</dt><dd>{observer.diagnostics?.memberSource === 'logical-entity-index' ? 'None · logical index' : 'Unavailable'}</dd>
      <dt>Sample elapsed</dt><dd>{observer.diagnostics ? `${(Number(observer.diagnostics.samplingDurationNs) / 1e6).toFixed(3)} ms` : 'Unavailable'}</dd>
      <dt>Membership reconciliation</dt><dd>{observer.diagnostics?.membershipReconciliationNs
        ? observer.diagnostics.membershipReconciliationNs + ' ns' : 'Unavailable'}</dd>
      <dt>Network sync cost</dt><dd>Unavailable</dd>
    </dl>
    <Difference ids={difference} testId={`observer-comparison-difference-${observer.id}`} />
  </section>
}

function PlayerComparisonRow({ observer, difference, index }: {
  observer: Extract<ComparedObserver, { type: 'player' }>; difference: string[]; index: number
}) {
  const { configuration, membership } = observer.sample
  const { entityId, revision, effective } = configuration
  return <section className="observer-comparison-row" aria-label={`Compared Player Observer ${entityId} from ${observer.source}`}>
    <h3><RowLabel index={index} /> Player #{entityId} · {observer.source}</h3>
    <dl>
      <dt>Revision / shape</dt><dd>{revision} · Circle · radius {effective.radius}</dd>
      <dt>Hysteresis</dt><dd>{effective.hysteresis} world units</dd>
      <dt>Visibility policy</dt><dd>{configuration.visibilityPolicy}</dd>
      <dt>Sampled</dt><dd><time dateTime={membership.sampledAt}>{sampleTime(membership.sampledAt)}</time></dd>
      <dt>Projection / sequence</dt><dd>{membership.projectionId} / {membership.sequence}</dd>
      <dt>Visible members</dt><dd>{membership.visible.length}</dd>
      <dt>Outside common set</dt><dd>{difference.length}</dd>
      <dt>Sample enter / leave</dt><dd>{membership.reset ? 'Resynchronized baseline' : `${membership.entered} / ${membership.left}`}</dd>
      <dt>Enter / leave rate</dt><dd data-testid="observer-comparison-player-rate">
        {membershipRate(membership.entered, membership.left, membership.transitionFrom, membership.sampledAt)}
      </dd>
      <dt>Sample elapsed</dt><dd>{(Number(membership.captureDurationNs) / 1e6).toFixed(3)} ms</dd>
      <dt>Committed observation body</dt><dd>{membership.payloadBytes ? membership.payloadBytes + ' bytes' : 'Unavailable'}</dd>
      <dt>Observation Worker</dt><dd>{membership.workerRead?.workerId ?? 'Unavailable'}</dd>
      <dt>Worker candidate body</dt><dd>{membership.workerRead ? membership.workerRead.candidatePayloadBytes + ' bytes' : 'Unavailable'}</dd>
      <dt>Foreground replica responses</dt><dd>{membership.workerRead?.replicaResponseBytes !== undefined
        ? membership.workerRead.replicaResponseBytes + ' bytes' : 'Unavailable'}</dd>
      <dt>Boundary Ghost candidates</dt><dd>{membership.workerRead
        ? membership.workerRead.boundaryCandidates + ' before visibility' : 'Unavailable'}</dd>
      <dt>Visible via boundary Ghost</dt><dd>{membership.workerRead?.boundaryMembers?.length ?? 'Unavailable'}</dd>
      <dt>Map overlay</dt><dd>{membership.geometry ? 'Sampled anchor and entry / exit boundaries' : 'Unavailable for this projection'}</dd>
    </dl>
    <Difference ids={difference} testId={`observer-comparison-player-difference-${entityId}`} />
  </section>
}
