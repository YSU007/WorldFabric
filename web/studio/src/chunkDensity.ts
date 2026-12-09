import { useEffect, useState } from 'react'
import { chunkPopulationPageSchema, isPermissionDenied, request, scope, type Bounds, type ChunkPopulationPage, type Connected, type Space } from './protocol'
import { useWorld } from './store'

const maxChunks = 64

function chunkWindow(view: Bounds, space: Space) {
  const { bounds, chunkSize } = space
  const left = Math.max(bounds.Min.X, view.Min.X), right = Math.min(bounds.Max.X, view.Max.X)
  const bottom = Math.max(bounds.Min.Y, view.Min.Y), top = Math.min(bounds.Max.Y, view.Max.Y)
  if (!(right > left && top > bottom)) return ''
  const x = Math.floor(left / chunkSize), y = Math.floor(bottom / chunkSize)
  const width = Math.ceil(right / chunkSize) - x, height = Math.ceil(top / chunkSize) - y
  if (width < 1 || height < 1 || width > Math.floor(maxChunks / height)) return ''
  return `x=${x}&y=${y}&width=${width}&height=${height}`
}

export function useChunkDensity(connection: Connected, space: Space, enabled: boolean) {
  const window = useWorld((state) => enabled && state.instanceId === connection.instanceId && state.viewport
    ? chunkWindow(state.viewport, space) : '')
  const scoped = scope(connection, space).toString()
  const query = window ? scoped + '&' + window : ''
  const key = query ? query + '@' + space.topologyVersion : ''
  const [result, setResult] = useState<{ key: string; sample?: ChunkPopulationPage; failure?: string }>()
  useEffect(() => {
    if (!query) {
      setResult(undefined)
      return
    }
    const lifetime = new AbortController()
    const params = new URLSearchParams(query)
    const x = Number(params.get('x')), y = Number(params.get('y'))
    const width = Number(params.get('width')), height = Number(params.get('height'))
    let next: ReturnType<typeof setTimeout>
    async function refresh() {
      try {
        const sample = await request('/spatial/chunks?' + query, chunkPopulationPageSchema, {
          signal: AbortSignal.any([lifetime.signal, AbortSignal.timeout(2500)]),
        })
        if (lifetime.signal.aborted) return
        if (sample.instanceId !== connection.instanceId || sample.worldId !== connection.worldId ||
            sample.spaceId !== space.id || sample.topologyVersion !== space.topologyVersion ||
            sample.chunks.length !== width * height || sample.chunks.some((chunk, i) =>
              chunk.x !== String(x + i % width) || chunk.y !== String(y + Math.floor(i / width)))) {
          setResult({ key, failure: 'The Runtime Chunk source or window changed.' })
        } else {
          setResult({ key, sample })
        }
      } catch (error) {
        if (lifetime.signal.aborted) return
        setResult({ key, failure: error instanceof Error ? error.message : 'Chunk density unavailable.' })
        if (isPermissionDenied(error)) return
      }
      next = setTimeout(refresh, 1000)
    }
    next = setTimeout(refresh, 240)
    return () => { lifetime.abort(); clearTimeout(next) }
  }, [key, query, connection.instanceId, connection.worldId, space.id, space.topologyVersion])
  return { active: Boolean(key), ...(result?.key === key ? result : {}) }
}
