import { observationPayloadBytes, maxObservationPayloadBytes, maxWideObservationPayloadBytes } from './observationPayload'
import { operationObserver } from './renderMetrics'
import { useEffect, useMemo, useState } from 'react'
import { APIError, connectionSchema, frameSchema, isPermissionDenied, wideFrameSchema, request, scope } from './protocol'
import type { Bounds, Connected, Connection, Space, ViewportMode } from './protocol'
import { applyFrame, useWorld } from './store'
import { finishRecording, recordObservation, useRecording } from './recording'

export type ConnectionIssue = { status: 'permission denied' | 'unsupported' | 'error' | 'disconnected'; message: string }

export function useConnection(target = '') {
  const [connection, set] = useState<Connection>()
  const [issue, setIssue] = useState<ConnectionIssue>()
  const [refresh, update] = useState(0)
  useEffect(() => {
    const abort = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    async function poll() {
      try {
        const endpoint = target ? '/capabilities?' + new URLSearchParams({ connection: target }) : '/capabilities'
        const next = await request(endpoint, connectionSchema, { signal: abort.signal })
        if (abort.signal.aborted) return
        set((previous) => JSON.stringify(previous) === JSON.stringify(next) ? previous : next)
        setIssue(undefined)
      } catch (error) {
        if (abort.signal.aborted) return
        const code = error instanceof APIError ? error.code : undefined
        const status = code === 'permission_denied' || code === 'unauthenticated' ? 'permission denied' :
          code === 'unsupported' ? 'unsupported' : code === 'invalid_response' ? 'error' : 'disconnected'
        if (status === 'permission denied' || status === 'unsupported') set(undefined)
        setIssue({ status, message: error instanceof Error ? error.message : 'Management connection unavailable.' })
      }
      timer = setTimeout(poll, 2000)
    }
    void poll()
    return () => { abort.abort(); clearTimeout(timer) }
  }, [refresh, target])
  return { connection, issue, refresh: () => update((n) => n + 1) }
}

function urlFor(input: Connected, space: Space, bounds: Bounds, kind: string, cell: string, worker: string, mode: ViewportMode) {
  const query = scope(input, space)
  query.set('bounds', [bounds.Min.X, bounds.Min.Y, bounds.Max.X, bounds.Max.Y].map((n) => n.toFixed(4)).join(','))
  if (kind) query.set('kind', kind)
  if (cell) query.set('cell', cell)
  if (worker) query.set('worker', worker)
  if (mode !== 'standard') query.set(mode, '1')
  if (mode === 'wide' && input.wideMotionDelta) query.set('motion', '1')
  const scheme = location.protocol === 'https:' ? 'wss:' : 'ws:'
  return `${scheme}//${location.host}/studio/v1/stream?${query}`
}

export function useViewportStream(input: Connected, space: Space, kind: string, cell: string, worker: string, enabled: boolean, mode: ViewportMode, localBounds: Bounds | undefined, recordPayload: (bytes: number) => void) {
  const viewport = useWorld((state) => state.instanceId === input.instanceId ? state.viewport : null)
  const [resyncRequest, requestResync] = useState(0)
  const [resyncStatus, setResyncStatus] = useState<'pending' | 'complete' | 'failed'>()
  const connectedID = input.instanceId
  const spaceID = space.id
  const topology = space.topologyVersion
  const worldID = input.worldId
  const local = !!localBounds
  const requestedMode = viewport && !local ? mode : 'standard'
  const requestedBounds = localBounds ?? viewport ?? space.bounds
  const requestedWorker = worker || input.workerId || ''
  const url = enabled ? urlFor(input, space, requestedBounds, kind, cell, worker, requestedMode) : ''
  const subscription = useMemo(() => ({ url, bounds: requestedBounds }), [url, topology, resyncRequest])
  const [baseline, setBaseline] = useState<typeof subscription>()
  useEffect(() => {
    const { url } = subscription
    if (!url) return
    const wide = requestedMode === 'wide'
    if (wide && useRecording.getState().running) finishRecording('Recording ended when the wide viewport opened.')
    const maxFrame = wide ? maxWideObservationPayloadBytes : maxObservationPayloadBytes
    const schema = wide ? wideFrameSchema : frameSchema
    let active = true
    let socket: WebSocket | undefined
    let timer: ReturnType<typeof setTimeout>
    let watchdog: ReturnType<typeof setTimeout>
    let delay = 400
    let retry = true
    function connect() {
      if (!active) return
      useWorld.setState({ status: useWorld.getState().sampledAt ? 'reconnecting' : 'connecting' })
      const ws = socket = new WebSocket(url)
      retry = true
      const resetWatchdog = () => {
        clearTimeout(watchdog)
        watchdog = setTimeout(() => ws.close(), 15_000)
      }
      resetWatchdog()
      ws.onmessage = ({ data }) => {
        if (!active) return
        resetWatchdog()
        try {
          const bytes = typeof data === 'string' ? observationPayloadBytes(data, maxFrame) : undefined
          if (bytes === undefined) throw new Error('Invalid management frame size.')
          recordPayload(bytes)
          const frame = schema.parse(JSON.parse(data))
          if (frame.type === 'error') {
            if (frame.failure.code === 'budget_exceeded') useWorld.setState({
              viewportBudgetRejection: { bounds: subscription.bounds, space: spaceID, worker: requestedWorker, mode: requestedMode },
            })
            retry = !['budget_exceeded', 'unsupported', 'permission_denied', 'unauthenticated'].includes(frame.failure.code)
            throw new APIError(frame.failure.code, frame.failure.message)
          }
          if (frame.type === 'snapshot' && (frame.snapshot.worldId !== worldID || frame.snapshot.spaceId !== spaceID)) {
            throw new Error('Snapshot scope changed.')
          }
          if (frame.type === 'delta' && frame.delta.moves?.length && (!wide || !input.wideMotionDelta)) {
            throw new Error('Unexpected viewport delta encoding.')
          }
          const sample = operationObserver()
          const before = sample ? useWorld.getState().entities : undefined
          const started = sample ? performance.now() : undefined
          if (!applyFrame(frame)) throw new Error('Observation sequence changed. Resynchronizing.')
          if (sample && started !== undefined && before !== useWorld.getState().entities) {
            sample('entityUpdate', performance.now() - started)
          }
          if (frame.type === 'snapshot') {
            setBaseline(subscription)
            if (useWorld.getState().viewportBudgetRejection) useWorld.setState({ viewportBudgetRejection: null })
            if (resyncRequest) setResyncStatus((previous) => previous === 'pending' ? 'complete' : previous)
          }
          if (!wide && !local) recordObservation(frame, connectedID, worldID, spaceID, input.connectionId)
          delay = 400
        } catch (error) {
          const status = isPermissionDenied(error) ? 'permission denied' :
            error instanceof APIError && error.code === 'unsupported' ? 'unsupported' : 'error'
          useWorld.setState({ status, error: error instanceof Error ? error.message : 'Invalid management frame.' })
          if (resyncRequest && !retry) setResyncStatus((previous) => previous === 'pending' ? 'failed' : previous)
          ws.close()
        }
      }
      ws.onclose = () => {
        clearTimeout(watchdog)
        if (!active || !retry) return
        useWorld.setState({ status: 'reconnecting' })
        timer = setTimeout(connect, delay)
        delay = Math.min(delay * 2, 4000)
      }
    }
    if (useWorld.getState().sampledAt) timer = setTimeout(connect, 140)
    else connect()
    return () => {
      active = false
      clearTimeout(timer)
      clearTimeout(watchdog)
      socket?.close()
    }
  }, [subscription, connectedID, spaceID, worldID, input.connectionId, input.wideMotionDelta, resyncRequest, requestedMode, requestedWorker, local, recordPayload])
  return {
    ready: Boolean(url) && baseline === subscription,
    resyncStatus,
    resyncViewport: url ? () => {
      setResyncStatus('pending')
      requestResync((previous) => previous + 1)
    } : undefined,
  }
}
