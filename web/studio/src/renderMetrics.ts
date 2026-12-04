const maxSamples = 2048
const measurementMS = 5000

type RenderObserver = (durationMs: number, visibleEntities: number) => void
let observer: RenderObserver | undefined

export function frameObserver() {
  return observer
}

export type BrowserRenderReport = {
  version: 'v1'
  elapsedMs: number
  browserFrameCallbacks: number
  browserCallbacksPerSecond: number
  renderSubmissions: number
  renderSubmissionsPerSecond: number
  paintCpuP50Ms: number
  paintCpuP95Ms: number
  paintCpuP99Ms: number
  maxVisibleEntities: number
  jsHeapBeforeBytes?: number
  jsHeapAfterBytes?: number
}

function jsHeapBytes() {
  const bytes = (performance as Performance & { memory?: { usedJSHeapSize: number } }).memory?.usedJSHeapSize
  return typeof bytes === 'number' && Number.isFinite(bytes) && bytes > 0 ? bytes : undefined
}

export function measureBrowserRendering(signal: AbortSignal): Promise<BrowserRenderReport> {
  if (observer) return Promise.reject(new Error('A browser measurement is already running.'))
  if (document.visibilityState !== 'visible') return Promise.reject(new Error('Keep the Studio tab visible while measuring.'))
  if (signal.aborted) return Promise.reject(signal.reason)

  return new Promise((resolve, reject) => {
    const started = performance.now()
    const jsHeapBeforeBytes = jsHeapBytes()
    const cpu: number[] = []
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
      if (observer === record) observer = undefined
      clearTimeout(timer)
      cancelAnimationFrame(nextFrame)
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
      const elapsedMs = performance.now() - started
      cleanup()
      if (!renders || !callbacks) {
        reject(new Error('No live map frames were rendered during measurement.'))
        return
      }
      cpu.sort((a, b) => a - b)
      const p = (fraction: number) => cpu[Math.ceil(fraction * cpu.length) - 1]
      resolve({
        version: 'v1', elapsedMs, browserFrameCallbacks: callbacks, browserCallbacksPerSecond: callbacks * 1000 / elapsedMs,
        renderSubmissions: renders, renderSubmissionsPerSecond: renders * 1000 / elapsedMs,
        paintCpuP50Ms: p(.5), paintCpuP95Ms: p(.95), paintCpuP99Ms: p(.99), maxVisibleEntities,
        jsHeapBeforeBytes, jsHeapAfterBytes: jsHeapBytes(),
      })
    }, measurementMS)
    observer = record
    nextFrame = requestAnimationFrame(track)
    signal.addEventListener('abort', abort, { once: true })
    document.addEventListener('visibilitychange', visibility)
  })
}
