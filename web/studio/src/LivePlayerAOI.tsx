import { useI18n, type MessageKey } from './i18n'
import { StudioError } from './i18n/StudioError'
import { useEffect, useState } from 'react'
import type { LiveWorldSession } from './LiveWorldLauncher'
import { z } from 'zod'
import { playerViewSchema, request, scope, type Connected, type Space } from './protocol'
import { useWorld } from './store'
import { finishRecording, startLivePlayerRecording, useRecording } from './recording'

export function useLivePlayerAOI(connection: Connected, space: Space) {
  const actor = useWorld((state) => state.playerOnly ? state.selected : null)
  const [status, setStatus] = useState<MessageKey>('observation.connecting')
  const [error, setError] = useState<unknown>()
  const [resynchronizations, setResynchronizations] = useState(0)
  const query = scope(connection, space).toString()
  const id = connection.instanceId
  const enabled = Boolean(connection.liveSession && actor)
  useEffect(() => {
    if (!enabled || !actor) return
    const controller = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    let sequence = 0n
    let leaseUntil = 0
    let recovering = false
    let backoff = 400
    const selection = actor
    const path = '/live-world/player-view?' + query + '&entity=' + selection
    const consumer = Array.from(crypto.getRandomValues(new Uint8Array(16)), (part) => part.toString(16).padStart(2, '0')).join('')
    const leasePath = path + '&consumer=' + consumer
    const release = () => request(leasePath, z.undefined(), {
      method: 'DELETE', keepalive: true, signal: AbortSignal.timeout(3000),
    }).catch(() => undefined)
    const active = () => {
      const state = useWorld.getState()
      return !controller.signal.aborted && state.instanceId === id && state.selected === selection && state.playerOnly
    }
    async function sample() {
      try {
        if (Date.now() >= leaseUntil) {
          await request(leasePath, z.undefined(), { method: 'POST', signal: AbortSignal.timeout(3000) })
          if (!active()) {
            void release()
            return
          }
          leaseUntil = Date.now() + 45_000
        }
        const view = await request(path, playerViewSchema,
          { signal: AbortSignal.any([controller.signal, AbortSignal.timeout(2500)]) })
        if (!active()) return
        if (view.actor !== selection) throw new Error('The observation returned a different Player.')
        if (Date.now() - Date.parse(view.sampledAt) > 5_000) {
          setError(undefined)
          setStatus('observation.waitingFresh')
          useWorld.setState({ playerView: null })
          sequence = 0n
          recovering = true
          backoff = Math.min(backoff * 2, 4000)
          if (active()) timer = setTimeout(sample, backoff)
          return
        }
        const next = BigInt(view.sequence)
        if (next > sequence) {
          const gap = sequence !== 0n && next !== sequence + 1n
          useWorld.setState({ playerView: view })
          const resynchronized = gap || view.resync || recovering
          if (resynchronized) setResynchronizations((count) => count + 1)
          setError(undefined)
          setStatus(resynchronized ? 'observation.resynchronized' : 'observation.live')
          recovering = false
          sequence = next
          backoff = 400
        }
      } catch (failure) {
        if (!active()) return
        useWorld.setState({ playerView: null })
        setError(failure)
        setStatus('observation.unavailable')
        sequence = 0n
        recovering = true
        backoff = Math.min(backoff * 2, 4000)
      }
      if (active()) timer = setTimeout(sample, backoff)
    }
    setStatus('observation.connecting')
    setError(undefined)
    setResynchronizations(0)
    void sample()
    return () => {
      controller.abort()
      clearTimeout(timer)
      if (leaseUntil > 0) void release()
    }
  }, [actor, enabled, query, id])
  return { status, error, resynchronizations }
}

export function LivePlayerAOI({ observation, connection, space, session, onEvents }: {
  observation: ReturnType<typeof useLivePlayerAOI>; connection: Connected; space: Space; session?: LiveWorldSession; onEvents?: (id: string) => void
}) {
  const { t, locale, number } = useI18n()
  const view = useWorld((state) => state.playerView)
  const running = useRecording((state) => state.running)
  const playerRecording = useRecording((state) => state.archive?.liveSessionId === session?.id)
  return <section className="live-player-aoi" aria-label={t('observation.actualAOI')}>
    <h2>{t('observation.actualAOI')}</h2>
    {observation.error ? <StudioError reason={observation.error} fallback={observation.status} />
      : <p role="status">{t(observation.status)}</p>}
    {view && onEvents && <button type="button" onClick={() => onEvents(view.actor)}>{t('observation.relatedEvents')}</button>}
    {session && (running && playerRecording ?
      <button type="button" onClick={() => finishRecording()}>{t('observation.stopRecording')}</button> :
      <button type="button" disabled={!view || running}
        onClick={() => startLivePlayerRecording(connection, space, session)}>{t('observation.record')}</button>)}
    {view && <dl>
      <div><dt>{t('observation.player')}</dt><dd>#{view.actor}</dd></div>
      <div><dt>{t('observation.source')}</dt><dd>{t('observation.actualObserver')}</dd></div>
      {view.aoi && <>
        <div><dt>{t('observation.revision')}</dt><dd>{view.aoi.revision}</dd></div>
        <div><dt>{t('observation.visibility')}</dt><dd>{view.aoi.visibilityPolicy}</dd></div>
        <div><dt>{t('observation.maxVisible')}</dt><dd>{number(view.aoi.effective.maxEntities)}</dd></div>
      </>}
      {view.geometry && <div><dt>{t('observation.radii')}</dt><dd>{t('observation.units', { value: number(view.geometry.radius) + ' / ' + number(view.geometry.exitRadius) })}</dd></div>}
      {view.captureDurationNs && <div><dt>{t('observation.capture')}</dt><dd>{t('observation.milliseconds', { value: (Number(view.captureDurationNs) / 1e6).toLocaleString(locale, { minimumFractionDigits: 2, maximumFractionDigits: 2 }) })}</dd></div>}
      <div><dt>{t('observation.resyncCount')}</dt><dd data-testid="live-aoi-resyncs">{number(observation.resynchronizations)}</dd></div>
      <div><dt>{t('observation.membership')}</dt><dd>{number(view.visible.length)}</dd></div>
      <div><dt>{t('observation.sequence')}</dt><dd data-testid="live-aoi-sequence">{view.sequence}</dd></div>
      <div><dt>{t('observation.changes')}</dt><dd>{number(view.entered.length)} / {number(view.left.length)}</dd></div>
      <div><dt>{t('observation.sampleTime')}</dt><dd>{new Date(view.sampledAt).toLocaleTimeString(locale)}</dd></div>
    </dl>}
  </section>
}
