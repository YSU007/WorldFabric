import { useLayoutEffect, useState } from 'react'
import { diagnosticsReportSchema, isPermissionDenied, request, scope, type Connected, type Metric, type Space } from './protocol'
import { useWorld } from './store'

const source = 'meshnode.worker'
const tickLag = 'tick.latest.lag'

export function supportsWorkerLag(connection: Connected, space: Space) {
  return connection.diagnostics.includes(tickLag) && space.cells.some((cell) => cell.worker)
}

type WorkerTickSample = { worker: string; seconds: number; sampledAt: string }
type WorkerTickSeries = {
  instanceId: string
  spaceId: string
  topologyVersion: string
  workers: { id: string; sample?: WorkerTickSample }[]
}

function latestMetric(metrics: Metric[], worker: string, name: string, now: number) {
  return metrics.find((metric) => {
    if (metric.source !== source || metric.scope !== worker || metric.name !== name || !metric.instanceId || metric.type !== 'gauge') return false
    const age = now - Date.parse(metric.sampledAt)
    return age >= -1000 && age <= 5000
  })
}

export function useWorkerTickLag(connection: Connected, space: Space, enabled: boolean) {
  const [error, setError] = useState('')
  const { instanceId } = connection
  const { id: spaceId, topologyVersion } = space
  const query = scope(connection, space).toString()
  const workerKey = JSON.stringify([...new Set(space.cells.flatMap((cell) => cell.worker ? [cell.worker] : []))].sort())
  useLayoutEffect(() => {
    if (!enabled) return
    const lifetime = new AbortController()
    const workers: string[] = JSON.parse(workerKey)
    let next: ReturnType<typeof setTimeout>
    let published: WorkerTickSeries | undefined
    const clear = () => {
      if (published === useWorld.getState().workerTickLag) useWorld.setState({ workerTickLag: null })
      published = undefined
    }
    async function poll() {
      try {
        const signal = AbortSignal.any([lifetime.signal, AbortSignal.timeout(2000)])
        const report = await request('/diagnostics/report?' + query, diagnosticsReportSchema, { signal })
        if (lifetime.signal.aborted) return
        const now = Date.now()
        published = { instanceId, spaceId, topologyVersion, workers: workers.map((id) => {
          if (report.missingWorkers.includes(id)) return { id }
          const readiness = latestMetric(report.metrics, id, 'worker.ready', now)
          const lag = latestMetric(report.metrics, id, tickLag, now)
          if (!readiness || readiness.value !== '1' || readiness.unit !== 'boolean' ||
              !lag || lag.instanceId !== readiness.instanceId || lag.unit !== 'second') return { id }
          const seconds = lag.value === '' ? NaN : Number(lag.value)
          return Number.isFinite(seconds) && seconds >= 0 ? { id, sample: { worker: id, seconds, sampledAt: lag.sampledAt } } : { id }
        }) }
        setError('')
        useWorld.setState({ workerTickLag: published })
      } catch (err) {
        if (lifetime.signal.aborted) return
        clear()
        setError(err instanceof Error ? err.message : 'Worker tick lag unavailable.')
        if (isPermissionDenied(err)) return
      }
      next = setTimeout(poll, 1000)
    }
    setError('')
    void poll()
    return () => {
      lifetime.abort()
      clearTimeout(next)
      clear()
    }
  }, [enabled, instanceId, query, spaceId, topologyVersion, workerKey])
  const series = useWorld((state) => state.workerTickLag)
  return {
    error,
    series: series?.instanceId === instanceId && series.spaceId === spaceId && series.topologyVersion === topologyVersion ? series : undefined,
  }
}

export type { WorkerTickSeries }
