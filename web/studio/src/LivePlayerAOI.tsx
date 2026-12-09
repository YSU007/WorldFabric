import { useEffect, useState } from 'react'
import type { LiveWorldSession } from './LiveWorldLauncher'
import { z } from 'zod'
import { playerViewSchema, request, scope, type Connected, type Space } from './protocol'
import { useWorld } from './store'
import { finishRecording, startLivePlayerRecording, useRecording } from './recording'

export function useLivePlayerAOI(connection: Connected, space: Space) {
  const actor = useWorld((state) => state.playerOnly ? state.selected : null)
  const [status, setStatus] = useState('Connecting to the actual Player Observer…')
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
        if (Date.now() - Date.parse(view.sampledAt) > 5_000) throw new Error('Waiting for a fresh Player observation.')
        const next = BigInt(view.sequence)
        if (next > sequence) {
          const gap = sequence !== 0n && next !== sequence + 1n
          useWorld.setState({ playerView: view })
          const resynchronized = gap || view.resync || recovering
          if (resynchronized) setResynchronizations((count) => count + 1)
          setStatus(resynchronized ? 'Membership resynchronized' : 'Actual Player Observer live')
          recovering = false
          sequence = next
          backoff = 400
        }
      } catch (failure) {
        if (!active()) return
        useWorld.setState({ playerView: null })
        setStatus(failure instanceof Error ? failure.message : 'Player observation unavailable.')
        sequence = 0n
        recovering = true
        backoff = Math.min(backoff * 2, 4000)
      }
      if (active()) timer = setTimeout(sample, backoff)
    }
    setStatus('Connecting to the actual Player Observer…')
    setResynchronizations(0)
    void sample()
    return () => {
      controller.abort()
      clearTimeout(timer)
      if (leaseUntil > 0) void release()
    }
  }, [actor, enabled, query, id])
  return { status, resynchronizations }
}

export function LivePlayerAOI({ observation, connection, space, session }: {
  observation: ReturnType<typeof useLivePlayerAOI>; connection: Connected; space: Space; session?: LiveWorldSession
}) {
  const view = useWorld((state) => state.playerView)
  const running = useRecording((state) => state.running)
  const playerRecording = useRecording((state) => state.archive?.liveSessionId === session?.id)
  return <section className="live-player-aoi" aria-label="Actual Player AOI">
    <h2>Actual Player AOI</h2>
    <p role="status">{observation.status}</p>
    {session && (running && playerRecording ?
      <button type="button" onClick={() => finishRecording()}>Stop Player AOI recording</button> :
      <button type="button" disabled={!view || running}
        onClick={() => startLivePlayerRecording(connection, space, session)}>Record Player AOI</button>)}
    {view && <dl>
      <div><dt>Player</dt><dd>#{view.actor}</dd></div>
      <div><dt>Source</dt><dd>Actual MMO Player Observer</dd></div>
      {view.aoi && <>
        <div><dt>Configuration revision</dt><dd>{view.aoi.revision}</dd></div>
        <div><dt>Visibility policy</dt><dd>{view.aoi.visibilityPolicy}</dd></div>
        <div><dt>Max visible</dt><dd>{view.aoi.effective.maxEntities}</dd></div>
      </>}
      {view.geometry && <div><dt>Entry / exit radius</dt><dd>{view.geometry.radius} / {view.geometry.exitRadius} units</dd></div>}
      {view.captureDurationNs && <div><dt>Latest capture</dt><dd>{(Number(view.captureDurationNs) / 1e6).toFixed(2)} ms</dd></div>}
      <div><dt>Studio resynchronizations</dt><dd data-testid="live-aoi-resyncs">{observation.resynchronizations}</dd></div>
      <div><dt>Actual membership</dt><dd>{view.visible.length}</dd></div>
      <div><dt>Sample sequence</dt><dd>{view.sequence}</dd></div>
      <div><dt>Latest sample Enter / Leave</dt><dd>{view.entered.length} / {view.left.length}</dd></div>
      <div><dt>Sample time</dt><dd>{new Date(view.sampledAt).toLocaleTimeString()}</dd></div>
    </dl>}
  </section>
}
