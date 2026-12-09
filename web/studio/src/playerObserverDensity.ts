import { useLayoutEffect, useState } from 'react'
import { isPermissionDenied, observerDensityBounds, playerObserverDensitySchema, request, scope, type Connected, type ObserverSource, type Space } from './protocol'
import { useWorld } from './store'

export function usePlayerObserverDensity(connection: Connected, space: Space, enabled: boolean, source?: ObserverSource, region?: string) {
  const [error, setError] = useState('')
  const { instanceId, worldId } = connection
  const { id: spaceId, topologyVersion } = space
  const expected = source?.instanceId ?? instanceId
  const scopeParameters = scope(connection, space)
  if (source) {
    scopeParameters.set('source', source.id)
    scopeParameters.set('sourceInstance', source.instanceId)
  }
  if (region) scopeParameters.set('bounds', region)
  const query = scopeParameters.toString()
  useLayoutEffect(() => {
    if (!enabled) return
    const lifetime = new AbortController()
    let next: ReturnType<typeof setTimeout>
    async function poll() {
      try {
        const signal = AbortSignal.any([lifetime.signal, AbortSignal.timeout(2500)])
        const sample = await request('/observers/player/density?' + query, playerObserverDensitySchema, { signal })
        if (lifetime.signal.aborted) return
        if (sample.instanceId !== expected || sample.worldId !== worldId || sample.spaceId !== spaceId ||
            sample.centers.topologyVersion !== topologyVersion || observerDensityBounds(sample.centers.region?.bounds) !== region) throw new Error('Player Observer density scope changed.')
        setError('')
        useWorld.setState({ playerObserverDensity: { viewInstanceId: instanceId, report: sample } })
      } catch (failure) {
        if (lifetime.signal.aborted) return
        useWorld.setState({ playerObserverDensity: null })
        setError(failure instanceof Error ? failure.message : 'Player Observer centers unavailable.')
        if (isPermissionDenied(failure)) return
      }
      next = setTimeout(poll, 1000)
    }
    setError('')
    void poll()
    return () => {
      lifetime.abort()
      clearTimeout(next)
      useWorld.setState({ playerObserverDensity: null })
    }
  }, [enabled, expected, instanceId, worldId, spaceId, topologyVersion, query, region])
  const sample = useWorld((state) => state.playerObserverDensity?.report)
  return { error, sample: sample?.instanceId === expected && sample.worldId === worldId &&
    sample.spaceId === spaceId && sample.centers.topologyVersion === topologyVersion &&
    observerDensityBounds(sample.centers.region?.bounds) === region ? sample : undefined }
}
