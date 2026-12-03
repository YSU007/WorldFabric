import { useEffect, useState } from 'react'
import { APIError, connectionSchema, frameSchema, request, scope } from './protocol'
import type { Bounds, Connected, Connection, Space } from './protocol'
import { applyFrame, useWorld } from './store'

export function useConnection() {
  const [connection, set] = useState<Connection>()
  const [error, setError] = useState('')
  const [refresh, update] = useState(0)
  useEffect(() => {
    const abort = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    async function poll() {
      try {
        const next = await request('/capabilities', connectionSchema, { signal: abort.signal })
        if (abort.signal.aborted) return
        set((previous) => JSON.stringify(previous) === JSON.stringify(next) ? previous : next)
        setError('')
      } catch (error) {
        if (abort.signal.aborted) return
        setError(error instanceof Error ? error.message : 'Management connection unavailable.')
      }
      timer = setTimeout(poll, 2000)
    }
    void poll()
    return () => { abort.abort(); clearTimeout(timer) }
  }, [refresh])
  return { connection, error, refresh: () => update((n) => n + 1) }
}

function urlFor(input: Connected, space: Space, bounds: Bounds, kind: string, cell: string, worker: string) {
  const query = scope(input, space)
  query.set('bounds', [bounds.Min.X, bounds.Min.Y, bounds.Max.X, bounds.Max.Y].map((n) => n.toFixed(4)).join(','))
  if (kind) query.set('kind', kind)
  if (cell) query.set('cell', cell)
  if (worker) query.set('worker', worker)
  const scheme = location.protocol === 'https:' ? 'wss:' : 'ws:'
  return `${scheme}//${location.host}/studio/v1/stream?${query}`
}

export function useViewportStream(input: Connected, space: Space, kind: string, cell: string, worker: string, enabled: boolean) {
  const viewport = useWorld((state) => state.viewport)
  const connectedID = input.instanceId
  const spaceID = space.id
  const topology = space.topologyVersion
  const worldID = input.worldId
  const url = viewport && enabled ? urlFor(input, space, viewport, kind, cell, worker) : ''
  useEffect(() => {
    if (!url) return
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
          if (typeof data !== 'string' || data.length > 2 * 1024 * 1024) throw new Error('Invalid management frame size.')
          const frame = frameSchema.parse(JSON.parse(data))
          if (frame.type === 'error') {
            retry = frame.failure.code !== 'budget_exceeded' && frame.failure.code !== 'unsupported'
            throw new APIError(frame.failure.code, frame.failure.message)
          }
          if (frame.type === 'snapshot' && (frame.snapshot.worldId !== worldID || frame.snapshot.spaceId !== spaceID)) {
            throw new Error('Snapshot scope changed.')
          }
          if (!applyFrame(frame)) throw new Error('Observation sequence changed. Resynchronizing.')
          delay = 400
        } catch (error) {
          const status = error instanceof APIError && error.code === 'unsupported' ? 'unsupported' : 'error'
          useWorld.setState({ status, error: error instanceof Error ? error.message : 'Invalid management frame.' })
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
    timer = setTimeout(connect, 140)
    return () => {
      active = false
      clearTimeout(timer)
      clearTimeout(watchdog)
      socket?.close()
    }
  }, [url, connectedID, spaceID, worldID, topology])
}
