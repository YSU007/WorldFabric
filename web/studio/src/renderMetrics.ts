import type { ProfilerOnRenderCallback } from 'react'
import { useWorld } from './store'
import { GPUTiming } from './gpuTiming'

const maxSamples = 2048
const measurementMS = 5000

export const reducedTileWindowBudget = 64

// Coarsen the tile window only after sustained CPU submission pressure.
export class TileRenderPressure {
  limited = false
  private consecutive = 0
  private earliestRecovery = 0
  private lastSubmission = -Infinity

  observe(durationMs: number, at: number): boolean {
    if (at - this.lastSubmission > 250) this.consecutive = 0
    this.lastSubmission = at
    const crossesThreshold = this.limited ? durationMs <= 8 && at >= this.earliestRecovery : durationMs >= 20
    this.consecutive = crossesThreshold ? this.consecutive + 1 : 0
    if (this.consecutive < (this.limited ? 12 : 6)) return false
    this.limited = !this.limited
    this.consecutive = 0
    if (this.limited) this.earliestRecovery = at + 10_000
    return true
  }
}

type RenderObserver = (durationMs: number, visibleEntities: number) => void
export type BrowserOperation = 'entityUpdate' | 'tileUpdate' | 'pointerSubmission' | 'keyboardPanSubmission' | 'gizmoSubmission'
type OperationObserver = (operation: BrowserOperation, durationMs: number) => void
type DurationSummary = { samples: number; retainedSamples: number; p50Ms: number; p95Ms: number; p99Ms: number }

let observer: RenderObserver | undefined
let operations: OperationObserver | undefined
let reactCommitObserver: ProfilerOnRenderCallback | undefined
let mapContext: WebGL2RenderingContext | null = null
let gpuTiming: GPUTiming | undefined

export function registerMapGPUContext(context: WebGL2RenderingContext | null) {
  mapContext = context
  return () => {
    if (mapContext === context) mapContext = null
    if (gpuTiming?.context === context) {
      gpuTiming.finish()
      gpuTiming = undefined
    }
  }
}

export function mapGPUSubmission(context: WebGL2RenderingContext | null) {
  return gpuTiming?.context === context ? gpuTiming : undefined
}

export const recordReactCommit: ProfilerOnRenderCallback = (...sample) => reactCommitObserver?.(...sample)

export function frameObserver() {
  return observer
}

export function operationObserver() {
  return operations
}

export type BrowserRenderReport = {
  version: 'v1'
  elapsedMs: number
  liveObservationMs: number
  browserFrameCallbacks: number
  browserCallbacksPerSecond: number
  renderSubmissions: number
  renderSubmissionsPerSecond: number
  paintCpuP50Ms: number
  paintCpuP95Ms: number
  paintCpuP99Ms: number
  gpuSubmissions?: DurationSummary
  maxVisibleEntities: number
  observationLODTransitions: number
  reactCommits?: { renderCpu: DurationSummary; firstCommitOffsetMs: number; lastCommitOffsetMs: number }
  operationDurations?: Partial<Record<BrowserOperation, DurationSummary>>
  jsHeapBeforeBytes?: number
  jsHeapAfterBytes?: number
  mainThreadLongTasks?: { count: number; totalMs: number; maxMs: number }
}

function jsHeapBytes() {
  const bytes = (performance as Performance & { memory?: { usedJSHeapSize: number } }).memory?.usedJSHeapSize
  return typeof bytes === 'number' && Number.isFinite(bytes) && bytes > 0 ? bytes : undefined
}

export function hasLiveMap(state: ReturnType<typeof useWorld.getState>) {
  return state.spatialOverview ? state.spatialStatus === 'live' : state.status === 'live'
}

export function measureBrowserRendering(signal: AbortSignal): Promise<BrowserRenderReport> {
  if (observer) return Promise.reject(new Error('A browser measurement is already running.'))
  if (document.visibilityState !== 'visible') return Promise.reject(new Error('Keep the Studio tab visible while measuring.'))
  if (signal.aborted) return Promise.reject(signal.reason)

  return new Promise((resolve, reject) => {
    const started = performance.now()
    const jsHeapBeforeBytes = jsHeapBytes()
    const lodAtStart = useWorld.getState().observationLODTransitions
    let observedSince = hasLiveMap(useWorld.getState()) ? started : undefined
    let observedMs = 0
    const stopTrackingLive = useWorld.subscribe((state, previous) => {
      if (hasLiveMap(state) === hasLiveMap(previous)) return
      const now = performance.now()
      if (observedSince !== undefined) observedMs += now - observedSince
      observedSince = hasLiveMap(state) ? now : undefined
    })
    const cpu: number[] = []
    const gpu: number[] = []
    let gpuCount = 0
    gpuTiming = GPUTiming.start(mapContext, (duration) => {
      gpuCount++
      if (gpu.length < maxSamples) gpu.push(duration)
    }, () => {
      gpu.length = 0
      gpuCount = 0
    })
    const reactDurations: number[] = []
    let reactCommitCount = 0
    let firstCommitOffsetMs: number | undefined
    let lastCommitOffsetMs: number | undefined
    const recordCommit: ProfilerOnRenderCallback = (_id, _phase, actualDuration, _startTime, commitTime) => {
      if (!Number.isFinite(actualDuration) || actualDuration < 0 || commitTime < started) return
      reactCommitCount++
      if (reactDurations.length < maxSamples) reactDurations.push(actualDuration)
      const offset = commitTime - started
      firstCommitOffsetMs ??= offset
      lastCommitOffsetMs = offset
    }
    const operationSamples = new Map<BrowserOperation, { count: number; durations: number[] }>()
    const recordOperation: OperationObserver = (operation, duration) => {
      if (!Number.isFinite(duration) || duration < 0) return
      let sample = operationSamples.get(operation)
      if (!sample) {
        sample = { count: 0, durations: [] }
        operationSamples.set(operation, sample)
      }
      sample.count++
      if (sample.durations.length < maxSamples) sample.durations.push(duration)
    }
    const longTasks = { count: 0, totalMs: 0, maxMs: 0 }
    function includeLongTasks(entries: PerformanceEntry[], ended = Infinity) {
      for (const entry of entries) {
        if (entry.startTime < started || entry.startTime + entry.duration > ended) continue
        longTasks.count++
        longTasks.totalMs += entry.duration
        longTasks.maxMs = Math.max(longTasks.maxMs, entry.duration)
      }
    }
    const longTaskObserver = typeof PerformanceObserver !== 'undefined' && PerformanceObserver.supportedEntryTypes.includes('longtask')
      ? new PerformanceObserver((entries) => includeLongTasks(entries.getEntries()))
      : undefined
    let callbacks = 0
    let renders = 0
    let maxVisibleEntities = 0
    let nextFrame = 0
    const record: RenderObserver = (duration, entities) => {
      renders++
      maxVisibleEntities = Math.max(maxVisibleEntities, entities)
      if (cpu.length < maxSamples) cpu.push(duration)
    }
    function track() {
      callbacks++
      nextFrame = requestAnimationFrame(track)
    }
    function cleanup() {
      if (observer === record) {
        observer = undefined
        operations = undefined
        reactCommitObserver = undefined
        gpuTiming?.finish()
        gpuTiming = undefined
      }
      stopTrackingLive()
      clearTimeout(timer)
      cancelAnimationFrame(nextFrame)
      longTaskObserver?.disconnect()
      signal.removeEventListener('abort', abort)
      document.removeEventListener('visibilitychange', visibility)
    }
    function abort() {
      cleanup()
      reject(signal.reason)
    }
    function visibility() {
      if (document.visibilityState === 'visible') return
      cleanup()
      reject(new Error('The Studio tab stopped being visible during measurement.'))
    }
    const timer = setTimeout(() => {
      const ended = performance.now()
      const elapsedMs = ended - started
      if (longTaskObserver) includeLongTasks(longTaskObserver.takeRecords(), ended)
      cleanup()
      if (!renders || !callbacks) {
        reject(new Error('No live map frames were rendered during measurement.'))
        return
      }
      const paintCpu = summarize(cpu, renders)
      const operationDurations = Object.fromEntries([...operationSamples].map(([name, sample]) =>
        [name, summarize(sample.durations, sample.count)]))
      resolve({
        version: 'v1', elapsedMs, liveObservationMs: observedMs + (observedSince === undefined ? 0 : ended - observedSince),
        browserFrameCallbacks: callbacks, browserCallbacksPerSecond: callbacks * 1000 / elapsedMs,
        renderSubmissions: renders, renderSubmissionsPerSecond: renders * 1000 / elapsedMs,
        paintCpuP50Ms: paintCpu.p50Ms, paintCpuP95Ms: paintCpu.p95Ms, paintCpuP99Ms: paintCpu.p99Ms, maxVisibleEntities,
        gpuSubmissions: gpu.length ? summarize(gpu, gpuCount) : undefined,
        operationDurations,
        reactCommits: firstCommitOffsetMs !== undefined && lastCommitOffsetMs !== undefined ? {
          renderCpu: summarize(reactDurations, reactCommitCount), firstCommitOffsetMs, lastCommitOffsetMs,
        } : undefined,
        observationLODTransitions: useWorld.getState().observationLODTransitions - lodAtStart,
        jsHeapBeforeBytes, jsHeapAfterBytes: jsHeapBytes(),
        mainThreadLongTasks: longTaskObserver ? longTasks : undefined,
      })
    }, measurementMS)
    longTaskObserver?.observe({ type: 'longtask' })
    observer = record
    operations = recordOperation
    reactCommitObserver = recordCommit
    nextFrame = requestAnimationFrame(track)
    signal.addEventListener('abort', abort, { once: true })
    document.addEventListener('visibilitychange', visibility)
  })
}


function summarize(durations: number[], count: number): DurationSummary {
  durations.sort((a, b) => a - b)
  const p = (fraction: number) => durations[Math.ceil(fraction * durations.length) - 1]
  return { samples: count, retainedSamples: durations.length, p50Ms: p(.5), p95Ms: p(.95), p99Ms: p(.99) }
}
