import { useEffect, useState } from 'react'
import { isPermissionDenied, request, topologyReportSchema, type TopologyReport } from './protocol'

export function useTopologyReport(query: string, enabled: boolean): { report?: TopologyReport; error?: string } {
  const [sample, setSample] = useState<{ query: string; report?: TopologyReport; error?: string }>()
  useEffect(() => {
    if (!enabled) return
    const abort = new AbortController()
    const expected = new URLSearchParams(query)
    let timer: ReturnType<typeof setTimeout>
    async function poll() {
      try {
        const signal = AbortSignal.any([abort.signal, AbortSignal.timeout(3000)])
        const report = await request('/topology?' + query, topologyReportSchema, { signal })
        if (abort.signal.aborted) return
        if (report.worldId !== expected.get('world') || report.spaceId !== expected.get('space')) {
          throw new Error('Topology response has a different scope.')
        }
        setSample({ query, report })
      } catch (failure) {
        if (!abort.signal.aborted) {
          const error = failure instanceof Error ? failure.message : 'Topology unavailable.'
          setSample((old) => ({ query, error, report: old?.query === query && !isPermissionDenied(failure) ? old.report : undefined }))
        }
      }
      if (!abort.signal.aborted) timer = setTimeout(poll, 2000)
    }
    void poll()
    return () => { abort.abort(); clearTimeout(timer) }
  }, [enabled, query])
  return enabled && sample?.query === query ? sample : {}
}

export const nodeConnectionLabel = {
  connected: 'Connected', unavailable: 'Unreachable', unsupported: 'Unsupported',
  unobserved: 'No management endpoint', identity_changed: 'Worker generation changed',
} as const

export function readinessLabel(ready?: boolean) {
  if (ready === true) return 'Ready'
  return ready === false ? 'Not ready' : 'Readiness unavailable'
}
