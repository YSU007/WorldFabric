import { translate, useI18n, type Locale } from './i18n'
import { StudioError } from './i18n/StudioError'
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

function sampleTime(value: string, locale: Locale) {
  return new Date(value).toLocaleTimeString(locale, {
    hour: '2-digit', minute: '2-digit', second: '2-digit', fractionalSecondDigits: 3,
  })
}

function membershipRate(entered: number, left: number, from: string | undefined, to: string, locale: Locale) {
  const seconds = from ? (Date.parse(to) - Date.parse(from)) / 1000 : 0
  if (seconds <= 0) return translate(locale, 'common.unavailable')
  const rate = new Intl.NumberFormat(locale, { minimumFractionDigits: 1, maximumFractionDigits: 1 })
  return translate(locale, 'observerCompare.ratePerSecond', {
    enter: rate.format(entered / seconds), leave: rate.format(left / seconds),
  })
}

export function ObserverComparisonPanel({ ids, blocked, player, ...scope }: Props) {
  const { t, locale, number } = useI18n()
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
    <summary>{t('observerCompare.title')}</summary>
    {open && <>
      <fieldset className="observer-comparison-choices" disabled={blocked || loading}>
        <legend>{t('observerCompare.choose')}</legend>
        {ids.map((id) => <label key={id}>
          <input type="checkbox" checked={choices.includes(id)} disabled={size >= 4 && !choices.includes(id)}
            onChange={(event) => {
              clear()
              setError('')
              select(event.currentTarget.checked ? [...choices, id] : choices.filter((chosen) => chosen !== id))
            }} /> {t('observerCompare.observer', { id })}
        </label>)}
        {players.map((choice) => <button key={playerKey(choice)} type="button" onClick={() => {
          clear()
          setError('')
          setPlayers(players.filter((entry) => playerKey(entry) !== playerKey(choice)))
        }}>{t('observerCompare.removePlayer', { id: choice.entityId, source: choice.source?.id ?? t('inspector.worldRuntime') })}</button>)}
        {!player && players.length < 2 && <p className="muted">{t('observerCompare.needsPlayer')}</p>}
        {player && !playerSelected && <button type="button" disabled={size >= 4} onClick={() => {
          clear()
          setError('')
          setPlayers([...players, player])
        }}>{t('observerCompare.addPlayer', { id: player.entityId, source: player.source?.id ?? t('inspector.worldRuntime') })}</button>}
      </fieldset>
      <button type="button" disabled={blocked || loading || size < 2} onClick={() => void compare()}>{t('observerCompare.compare')}</button>
      {loading && <p role="status">{t('observerCompare.reading')}</p>}
      {error && <StudioError reason={error} />}
      {result && <>
        <p className="muted">{t('observerCompare.range', { from: sampleTime(result.oldestSampleAt, locale), to: sampleTime(result.newestSampleAt, locale) })}</p>
        <p>{t('observerCompare.shared')} <b data-testid="observer-comparison-shared">{number(result.sharedMembers.length)}</b></p>
        {result.sharedMembers.length > 0 && <details><summary>{t('observerCompare.sharedIds')}</summary>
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
  const { t } = useI18n()
  return ids.length > 0 && <details><summary>{t('observerCompare.outsideIDs')}</summary>
    <p data-testid={testId}>{ids.join(', ')}</p>
  </details>
}

function DebugComparisonRow({ observer, difference, index }: { observer: DebugObserver; difference: string[]; index: number }) {
  const { t, locale, number } = useI18n()
  const config = observer.effective
  const window = observer.diagnostics?.membershipWindow
  const shape = config.shape === 'circle' ? t('timeline.circleRadius', { radius: config.radius }) : t('timeline.rectangleDimensions', { width: config.width, height: config.height })
  return <section className="observer-comparison-row" aria-label={t('observerCompare.comparedObserver', { id: observer.id })}>
    <h3><RowLabel index={index} /> {t('observerCompare.observer', { id: observer.id })}</h3>
    <dl>
      <dt>{t('observerCompare.revisionShape')}</dt><dd>{observer.revision} · {shape}{config.enabled ? '' : ' · ' + t('timeline.disabled')}</dd>
      <dt>{t('observerCompare.hysteresis')}</dt><dd>{t('playerObserver.worldUnits', { value: number(config.hysteresis) })}</dd>
      <dt>{t('observerCompare.sampled')}</dt><dd><time dateTime={observer.sampledAt}>{sampleTime(observer.sampledAt, locale)}</time></dd>
      <dt>{t('observerCompare.visible')}</dt><dd>{number(observer.membership.length)}</dd>
      <dt>{t('observerCompare.outside')}</dt><dd>{number(difference.length)}</dd>
      <dt>{t('observerCompare.rate')}</dt><dd>{window ? membershipRate(window.entered, window.left, window.from, window.to, locale) : t('common.unavailable')}</dd>
      <dt>{t('observerCompare.ghost')}</dt><dd>{observer.diagnostics?.memberSource === 'logical-entity-index' ? t('observerCompare.logicalIndex') : t('common.unavailable')}</dd>
      <dt>{t('observerCompare.elapsed')}</dt><dd>{observer.diagnostics ? `${(Number(observer.diagnostics.samplingDurationNs) / 1e6).toFixed(3)} ms` : t('common.unavailable')}</dd>
      <dt>{t('observerCompare.reconciliation')}</dt><dd>{observer.diagnostics?.membershipReconciliationNs
        ? observer.diagnostics.membershipReconciliationNs + ' ns' : t('common.unavailable')}</dd>
      <dt>{t('observerCompare.network')}</dt><dd>{t('common.unavailable')}</dd>
    </dl>
    <Difference ids={difference} testId={`observer-comparison-difference-${observer.id}`} />
  </section>
}

function PlayerComparisonRow({ observer, difference, index }: {
  observer: Extract<ComparedObserver, { type: 'player' }>; difference: string[]; index: number
}) {
  const { t, locale, number } = useI18n()
  const { configuration, membership } = observer.sample
  const { entityId, revision, effective } = configuration
  return <section className="observer-comparison-row" aria-label={t('observerCompare.comparedPlayer', { id: entityId, source: observer.source })}>
    <h3><RowLabel index={index} /> {t('observerCompare.player', { id: entityId, source: observer.source })}</h3>
    <dl>
      <dt>{t('observerCompare.revisionShape')}</dt><dd>{revision} · {t('timeline.circleRadius', { radius: effective.radius })}</dd>
      <dt>{t('observerCompare.hysteresis')}</dt><dd>{t('playerObserver.worldUnits', { value: number(effective.hysteresis) })}</dd>
      <dt>{t('observerCompare.visibilityPolicy')}</dt><dd>{configuration.visibilityPolicy}</dd>
      <dt>{t('observerCompare.sampled')}</dt><dd><time dateTime={membership.sampledAt}>{sampleTime(membership.sampledAt, locale)}</time></dd>
      <dt>{t('observerCompare.projection')}</dt><dd>{membership.projectionId} / {membership.sequence}</dd>
      <dt>{t('observerCompare.visible')}</dt><dd>{number(membership.visible.length)}</dd>
      <dt>{t('observerCompare.outside')}</dt><dd>{number(difference.length)}</dd>
      <dt>{t('observerCompare.sampleChanges')}</dt><dd>{membership.reset ? t('observerCompare.resynchronized') : `${membership.entered} / ${membership.left}`}</dd>
      <dt>{t('observerCompare.rate')}</dt><dd data-testid="observer-comparison-player-rate">
        {membershipRate(membership.entered, membership.left, membership.transitionFrom, membership.sampledAt, locale)}
      </dd>
      <dt>{t('observerCompare.elapsed')}</dt><dd>{(Number(membership.captureDurationNs) / 1e6).toFixed(3)} ms</dd>
      <dt>{t('observerCompare.committedBody')}</dt><dd>{membership.payloadBytes ? t('observerCompare.bodySize', { bytes: membership.payloadBytes }) : t('common.unavailable')}</dd>
      <dt>{t('observerCompare.worker')}</dt><dd>{membership.workerRead?.workerId ?? t('common.unavailable')}</dd>
      <dt>{t('observerCompare.candidateBody')}</dt><dd>{membership.workerRead ? t('observerCompare.bodySize', { bytes: membership.workerRead.candidatePayloadBytes }) : t('common.unavailable')}</dd>
      <dt>{t('observerCompare.foregroundReplicas')}</dt><dd>{membership.workerRead?.replicaResponseBytes !== undefined
        ? t('observerCompare.bodySize', { bytes: membership.workerRead.replicaResponseBytes }) : t('common.unavailable')}</dd>
      <dt>{t('observerCompare.boundaryCandidates')}</dt><dd>{membership.workerRead
        ? t('observerCompare.beforeVisibility', { count: membership.workerRead.boundaryCandidates }) : t('common.unavailable')}</dd>
      <dt>{t('observerCompare.boundaryVisible')}</dt><dd>{membership.workerRead?.boundaryMembers?.length ?? t('common.unavailable')}</dd>
      <dt>{t('observerCompare.overlay')}</dt><dd>{membership.geometry ? t('observerCompare.geometry') : t('observerCompare.noGeometry')}</dd>
    </dl>
    <Difference ids={difference} testId={`observer-comparison-player-difference-${entityId}`} />
  </section>
}
