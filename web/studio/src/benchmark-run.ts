import { useEffect, useRef, useState } from 'react'
import { z } from 'zod'
import { request } from './protocol'

export const benchmarkState = z.enum(['running', 'passed', 'failed', 'cancelled', 'timed_out'])
export const benchmarkStateMessage = {
  running: 'world.state.running', passed: 'tests.status.passed', failed: 'tests.status.failed',
  cancelled: 'load.cancelled', timed_out: 'load.timedOut',
} as const
export const benchmarkIdentity = z.object({ id: z.string().regex(/^[1-9][0-9]{0,19}$/), startedAt: z.string() })
export const benchmarkRun = benchmarkIdentity.extend({ state: benchmarkState, finishedAt: z.string().optional() })
type BenchmarkIdentity = z.infer<typeof benchmarkIdentity>

export function ms(value: number | undefined, locale = 'en-US') {
  return value === undefined ? '—' : (value / 1_000_000).toLocaleString(locale, { minimumFractionDigits: 3, maximumFractionDigits: 3 })
}

export function saveBenchmark(content: string, format: 'json' | 'csv', name: string) {
  const link = document.createElement('a')
  link.href = URL.createObjectURL(new Blob([content], { type: format === 'csv' ? 'text/csv' : 'application/json' }))
  link.download = name + '.' + format
  link.click()
  setTimeout(() => URL.revokeObjectURL(link.href), 1000)
}

export function useBenchmarkRun<Config, Status extends { active?: BenchmarkIdentity }, Result extends { run?: BenchmarkIdentity }>(
  path: string, statusSchema: z.ZodType<Status>, resultSchema: z.ZodType<Result>,
) {
  const [result, setResult] = useState<Result>()
  const [pending, setPending] = useState(false)
  const [message, setMessage] = useState('')
  const [error, setError] = useState('')
  const [status, setStatus] = useState<Status>()
  const [statusError, setStatusError] = useState('')
  const active = useRef<AbortController | null>(null)
  const historyRequest = useRef<AbortController | null>(null)
  const latestRun: Status['active'] = status?.active
  const finishedRun = result?.run
  const runningRun = latestRun && finishedRun && latestRun.id === finishedRun.id &&
    latestRun.startedAt === finishedRun.startedAt ? undefined : latestRun
  const running = pending || runningRun !== undefined

  useEffect(() => () => {
    active.current?.abort()
    active.current = null
    historyRequest.current?.abort()
    historyRequest.current = null
  }, [])

  useEffect(() => {
    const controller = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    async function poll() {
      try {
        const next = await request(path + '/status', statusSchema, { signal: controller.signal })
        if (controller.signal.aborted) return
        setStatus(next)
        setStatusError('')
      } catch (err) {
        if (controller.signal.aborted) return
        setStatusError(err instanceof Error ? err.message : 'Benchmark status unavailable.')
      }
      timer = setTimeout(poll, running ? 300 : 1500)
    }
    void poll()
    return () => { controller.abort(); clearTimeout(timer) }
  }, [path, running, statusSchema])

  async function openHistory(id: string) {
    historyRequest.current?.abort()
    const controller = new AbortController()
    historyRequest.current = controller
    setError('')
    setMessage('')
    try {
      const saved = await request(path + '/history/' + encodeURIComponent(id), resultSchema, { signal: controller.signal })
      if (!controller.signal.aborted) setResult(saved)
    } catch (err) {
      if (!controller.signal.aborted) setError(err instanceof Error ? err.message : 'Benchmark report unavailable.')
    } finally {
      if (historyRequest.current === controller) historyRequest.current = null
    }
  }

  async function run(config: Config) {
    if (active.current || runningRun) return
    historyRequest.current?.abort()
    const controller = new AbortController()
    active.current = controller
    setPending(true)
    setMessage('')
    setError('')
    setResult(undefined)
    try {
      const report = await request(path + '/run', resultSchema, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        signal: controller.signal, body: JSON.stringify(config),
      })
      if (active.current === controller) setResult(report)
    } catch (err) {
      if (active.current !== controller) return
      if (controller.signal.aborted) setMessage('Cancellation requested')
      else setError(err instanceof Error ? err.message : 'Load test could not start.')
    } finally {
      if (active.current === controller) {
        active.current = null
        setPending(false)
      }
    }
  }

  const progress = status && { ...status, active: runningRun }
  return { result, status: progress, pending, running, message, error, statusError, run, openHistory,
    cancel: () => active.current?.abort() }
}
