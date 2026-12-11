import { createHash } from 'node:crypto'
import { closeSync, openSync, writeSync } from 'node:fs'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { expect, test, type CDPSession, type Locator, type Page, type Request, type WebSocketRoute } from '@playwright/test'
import { browserProcessMemory } from './browserProcessMemory'

const seconds = Number(process.env.WF_STUDIO_BROWSER_STABILITY_SECONDS ?? '600')
const exploration = process.env.WF_STUDIO_BROWSER_STABILITY_EXPLORATION === '1'

const metal = process.env.WF_STUDIO_STABILITY_GPU === 'metal'
const resourceMetrics = metal || process.env.WF_STUDIO_BROWSER_RESOURCE_METRICS === '1'
const alternateWorlds = process.env.WF_STUDIO_BROWSER_STABILITY_WORLD_SWITCH === '1'
async function chromiumResidentMemory(session: CDPSession) {
  try {
    const processes = await browserProcessMemory(session)
    if (!processes) return { state: 'unavailable' as const, reason: 'Process sampling requires Darwin or Linux.' }
    const rssBytes: Record<string, number> = {}
    let processCount = 0
    for (const process of processes) {
      if (process.rssBytes !== undefined) {
        rssBytes[process.type] = (rssBytes[process.type] ?? 0) + process.rssBytes
        processCount++
      }
    }
    return { state: 'sampled' as const, processCount, omittedProcesses: processes.length - processCount, rssBytes }
  } catch (error) {
    return { state: 'unavailable' as const, reason: error instanceof Error ? error.name : 'Process sample failed' }
  }
}

async function trackRealWebGLContexts(page: Page) {
  await page.addInitScript(() => {
    const raw = HTMLCanvasElement.prototype.getContext
    const registered = new WeakSet<WebGLRenderingContext | WebGL2RenderingContext>()
    const recent: WeakRef<WebGLRenderingContext | WebGL2RenderingContext>[] = []
    let created = 0
    let lost = 0
    let droppedSamples = 0
    let lostMap = 0
    const isMap = (canvas: HTMLCanvasElement | OffscreenCanvas) => canvas instanceof HTMLCanvasElement &&
      ['Live world map', 'Recorded viewport map'].includes(canvas.getAttribute('aria-label') ?? '')
    HTMLCanvasElement.prototype.getContext = function (this: HTMLCanvasElement, ...args: [string, unknown?]) {
      const result: unknown = Reflect.apply(raw, this, args)
      if ((result instanceof WebGLRenderingContext || result instanceof WebGL2RenderingContext) && !registered.has(result)) {
        registered.add(result)
        if (recent.length === 256) {
          recent.shift()
          droppedSamples++
        }
        recent.push(new WeakRef(result))
        created++
        this.addEventListener('webglcontextlost', (event) => {
          if (!event.isTrusted) return
          lost++
          if (isMap(this)) lostMap++
        }, { once: true })
      }
      return result
    } as typeof raw
    Object.defineProperty(window, '__studioContextSample', {
      value: () => {
        const active = recent.flatMap((ref) => {
          const context = ref.deref()
          return context && !context.isContextLost() ? [context] : []
        })
        return { created, lost, lostMap, droppedSamples, live: active.length,
          liveMap: active.filter((context) => isMap(context.canvas)).length }
      },
    })
  })
}

async function writeHeapSnapshot(cdp: CDPSession, path: string) {
  const file = openSync(path, 'w')
  const writeChunk = ({ chunk }: { chunk: string }) => { writeSync(file, chunk) }
  cdp.on('HeapProfiler.addHeapSnapshotChunk', writeChunk)
  try {
    await cdp.send('HeapProfiler.takeHeapSnapshot')
  } finally {
    cdp.off('HeapProfiler.addHeapSnapshotChunk', writeChunk)
    closeSync(file)
  }
}

async function explore(page: Page, canvas: Locator, aggregateStreams: Set<Request>, tiles: boolean) {
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  if (tiles) {
    const lod = explorer.getByRole('button', { name: 'Auto LOD' })
    await lod.click()
    await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
    await expect(explorer.getByRole('status')).toContainText('256 tiles · 6 entities')
    await expect.poll(() => aggregateStreams.size).toBe(1)
    const box = (await canvas.boundingBox())!
    await page.mouse.move(box.x + box.width * .46, box.y + box.height / 2)
    await page.mouse.wheel(0, -1640)
    await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
    await expect.poll(() => aggregateStreams.size).toBe(0)
    await canvas.press('Home')
    await expect(explorer.getByRole('status')).toContainText('256 tiles · 6 entities')
    await expect.poll(() => aggregateStreams.size).toBe(1)
    await lod.click()
    await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
    await expect.poll(() => aggregateStreams.size).toBe(0)
  }

  for (const distance of [45, -30]) {
    const map = (await canvas.boundingBox())!
    const x = map.x + map.width / 2, y = map.y + map.height / 2
    await page.mouse.move(x, y)
    await page.mouse.down({ button: 'middle' })
    await page.mouse.move(x + distance, y, { steps: 4 })
    await page.mouse.up({ button: 'middle' })
  }
  await canvas.press('Home')
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await inspector.getByText('Debug Observers', { exact: true }).click()
  await inspector.getByRole('button', { name: 'Create at Space center', exact: true }).click()
  await expect(inspector.getByTestId('observer-revision')).toHaveText('1')
  await inspector.getByRole('button', { name: 'Edit AOI', exact: true }).click()
  await canvas.press('BracketRight')
  await expect(inspector.getByRole('spinbutton', { name: 'Radius' })).toHaveValue('13')
  await canvas.press('Escape')
  await expect(inspector.getByTestId('observer-revision')).toHaveText('1')
  await inspector.getByRole('button', { name: 'Close Observer', exact: true }).click()
  await expect(inspector.getByTestId('observer-revision')).toHaveCount(0)
  await expect(inspector.getByRole('combobox', { name: 'Debug Observer', exact: true }).locator('option')).toHaveCount(1)

  await page.getByRole('button', { name: 'Shortcuts', exact: true }).click()
  await page.getByRole('button', { name: 'Keymap Settings', exact: true }).click()
  const settings = page.getByRole('dialog', { name: 'Keymap Settings' })
  await settings.getByLabel('Keymap preset').selectOption('developer')
  await expect(settings.getByRole('status')).toHaveText('Keymap saved.')
  await settings.getByRole('button', { name: 'Reset all', exact: true }).click()
  await settings.getByRole('button', { name: 'Close', exact: true }).click()
  await expect(settings).toHaveCount(0)
}

test('reconnects, records and releases the live map repeatedly in one Chromium tab', async ({ page, context, browser }, testInfo) => {
  expect(Number.isInteger(seconds) && seconds >= 15 && seconds <= 1800).toBe(true)
  test.setTimeout((seconds + 90) * 1000)
  const heapOutput = process.env.WF_STUDIO_BROWSER_HEAP_DIR
  if (heapOutput) {
    expect(seconds, 'Heap comparison needs at least 240 seconds.').toBeGreaterThanOrEqual(240)
    await mkdir(heapOutput, { recursive: true })
  }

  const open = new Map<WebSocketRoute, { upstream: WebSocketRoute; hasBaseline: boolean }>()
  const aggregateStreams = new Set<Request>()
  let openedAggregateStreams = 0
  if (exploration) {
    page.on('request', (request) => {
      if (new URL(request.url()).pathname === '/studio/v1/spatial/tiles/watch') {
        aggregateStreams.add(request)
        openedAggregateStreams++
      }
    })
    page.on('requestfinished', (request) => aggregateStreams.delete(request))
    page.on('requestfailed', (request) => aggregateStreams.delete(request))
  }
  let observedSnapshots = 0
  let observedDeltas = 0
  let reconnects = 0
  const browserErrors: { message: string; elapsedMs: number }[] = []
  const httpErrors = new Map<string, number>()
  const socketEvents: { state: string; instance: string | null; elapsedMs: number }[] = []
  let start = performance.now()
  function recordBrowserError(message: string) {
    if (browserErrors.length === 32) browserErrors.shift()
    browserErrors.push({ message, elapsedMs: Math.round(performance.now() - start) })
  }
  page.on('pageerror', (error) => recordBrowserError(error.message))
  page.on('console', (message) => {
    if (message.type() === 'warning' || message.type() === 'error') recordBrowserError(message.text())
  })
  page.on('response', (response) => {
    if (response.status() < 400) return
    const path = new URL(response.url()).pathname
    // Record method and status for Studio API errors without retaining query strings or credentials.
    if (!path.startsWith('/studio/v1/')) return
    const key = [response.request().method(), path.replace(/\/\d+(?=\/|$)/g, '/:id'), response.status()].join(' ')
    if (httpErrors.has(key) || httpErrors.size < 64) httpErrors.set(key, (httpErrors.get(key) ?? 0) + 1)
  })
  page.on('websocket', (socket) => {
    const url = new URL(socket.url())
    if (url.pathname !== '/studio/v1/stream') return
    function recordSocket(state: string) {
      if (socketEvents.length === 32) socketEvents.shift()
      socketEvents.push({ state, instance: url.searchParams.get('instance'), elapsedMs: Math.round(performance.now() - start) })
    }
    recordSocket('created')
    socket.on('close', () => recordSocket('closed'))
    socket.on('socketerror', () => recordSocket('error'))
  })
  await page.routeWebSocket('/studio/v1/stream?**', (socket) => {
    const upstream = socket.connectToServer()
    const stream = { upstream, hasBaseline: false }
    open.set(socket, stream)
    socket.onClose((code, reason) => {
      open.delete(socket)
      upstream.close({ code, reason })
    })
    upstream.onClose((code, reason) => {
      open.delete(socket)
      socket.close({ code, reason })
    })
    upstream.onMessage((raw) => {
      if (typeof raw !== 'string') throw new Error('Expected a text World observation frame.')
      const message = JSON.parse(raw)
      if (message.type === 'snapshot') {
        stream.hasBaseline = true
        observedSnapshots++
      }
      if (message.type === 'delta' && message.delta.upsert.length > 0) observedDeltas++
      socket.send(raw)
    })
  })

  if (resourceMetrics) await trackRealWebGLContexts(page)
  await page.goto('/#/world')
  const cdp = await context.newCDPSession(page)
  const browserMetrics = resourceMetrics ? await browser.newBrowserCDPSession() : undefined
  const worldless = page.getByRole('heading', { name: 'No active world' })
  const connected = page.getByRole('status').getByText('Live connection')
  const canvas = page.locator('canvas[aria-label="Live world map"]')
  const replay = page.getByRole('region', { name: 'Observation Replay' })
  await expect(worldless).toBeVisible()

  start = performance.now()
  const samples: object[] = []
  const testedWorlds = new Set<string>()
  let lostMapContexts = 0
  let gpu: { renderer?: string; driver?: string; compositing?: string; rasterization?: string } | undefined
  let saturatedRecordingFrames: number | undefined
  const runUntil = start + seconds * 1000
  let earlyHeap = false
  let lateHeap = false
  try {
    do {
      const loadingAt = performance.now()
      const world = !alternateWorlds || samples.length % 2 === 0 ? 'mmo-seamless' : 'mmo-aoi-ghost'
      if (alternateWorlds) await page.getByLabel('Scenario', { exact: true }).selectOption(world)
      await page.getByRole('button', { name: 'Load scenario' }).click()
      await expect(connected).toBeVisible({ timeout: 12_000 })
      await expect(canvas).toHaveCount(1, { timeout: 12_000 })
      const startupMs = Math.round(performance.now() - loadingAt)
      if (metal && browserMetrics && !gpu) {
        const { gpu: device } = await browserMetrics.send('SystemInfo.getInfo')
        const renderer = await canvas.evaluate((element: HTMLCanvasElement) => {
          const gl = element.getContext('webgl2') ?? element.getContext('webgl')
          const info = gl?.getExtension('WEBGL_debug_renderer_info')
          return info ? gl?.getParameter(info.UNMASKED_RENDERER_WEBGL) as string : undefined
        })
        gpu = { renderer, driver: device.devices[0]?.driverVendor, compositing: device.featureStatus?.gpu_compositing,
          rasterization: device.featureStatus?.rasterization }
        expect(gpu).toMatchObject({ renderer: expect.stringContaining('Metal'), driver: 'Apple',
          compositing: 'enabled', rasterization: 'enabled' })
      }
      const capabilities = await page.request.get('/studio/v1/capabilities')
      await expect(capabilities).toBeOK()
      expect((await capabilities.json()).worldId).toBe(world)
      if (exploration) await explore(page, canvas, aggregateStreams, world === 'mmo-seamless')
      await page.getByRole('button', { name: 'Replay', exact: true }).click()
      await replay.getByRole('button', { name: 'Record viewport' }).click()

      let snapshotsBeforeCut = observedSnapshots
      let disconnectedAt = performance.now()
      await expect.poll(() => {
        const ready = [...open.entries()].findLast(([, stream]) => stream.hasBaseline)
        if (!ready) return false
        const [socket, { upstream }] = ready
        snapshotsBeforeCut = observedSnapshots
        disconnectedAt = performance.now()
        open.delete(socket)
        upstream.close()
        socket.close()
        return true
      }, { timeout: 12_000 }).toBe(true)
      await expect.poll(() => observedSnapshots, { timeout: 12_000 }).toBeGreaterThan(snapshotsBeforeCut)
      await expect(connected).toBeVisible({ timeout: 12_000 })
      const reconnectMs = Math.round(performance.now() - disconnectedAt)
      reconnects++

      const deltasBeforeMove = observedDeltas
      await page.getByRole('button', { name: 'Playground' }).last().click()
      await page.getByRole('button', { name: 'East', exact: true }).click()
      await expect(page.getByText('move · Accepted')).toBeVisible()
      await expect.poll(() => observedDeltas).toBeGreaterThan(deltasBeforeMove)
      await page.getByRole('button', { name: 'Replay', exact: true }).click()
      await replay.getByRole('button', { name: 'Stop recording' }).click()
      if (exploration) {
        const seek = replay.getByRole('slider', { name: 'Replay position' })
        await seek.press('End')
        await expect(replay.getByLabel('Recorded viewport map')).toBeVisible()
      }
      const [download] = await Promise.all([
        page.waitForEvent('download'), replay.getByRole('button', { name: 'Export recording' }).click(),
      ])
      const path = await download.path()
      expect(path).toBeTruthy()
      const artifact = JSON.parse(await readFile(path!, 'utf8'))
      expect(createHash('sha256').update(artifact.data, 'utf8').digest('hex')).toBe(artifact.digest)
      const recorded = JSON.parse(artifact.data)
      expect(recorded.entries.some((entry: { frame: { type: string } }) => entry.frame.type === 'delta')).toBe(true)
      expect(new Set(recorded.entries.map((entry: { frame: { streamId: string } }) => entry.frame.streamId)).size).toBeGreaterThanOrEqual(2)
      await download.delete()

      if (seconds >= 120 && saturatedRecordingFrames === undefined) {
        await replay.getByRole('button', { name: 'Record viewport' }).click()
        await expect(replay.getByText('Recording reached its storage limit.')).toBeVisible({ timeout: 80_000 })
        const [bounded] = await Promise.all([
          page.waitForEvent('download'), replay.getByRole('button', { name: 'Export recording' }).click(),
        ])
        const boundedPath = await bounded.path()
        expect(boundedPath).toBeTruthy()
        const boundedArchive = JSON.parse(await readFile(boundedPath!, 'utf8'))
        expect(createHash('sha256').update(boundedArchive.data, 'utf8').digest('hex')).toBe(boundedArchive.digest)
        saturatedRecordingFrames = JSON.parse(boundedArchive.data).entries.length as number
        expect(saturatedRecordingFrames).toBeGreaterThan(0)
        expect(saturatedRecordingFrames).toBeLessThanOrEqual(240)
        await bounded.delete()
      }

      await page.getByRole('button', { name: 'Playground' }).last().click()
      await page.getByRole('button', { name: 'Unload', exact: true }).click()
      await expect(worldless).toBeVisible()
      await expect(canvas).toHaveCount(0)
      await expect.poll(() => open.size).toBe(0)
      await expect.poll(() => aggregateStreams.size).toBe(0)
      await cdp.send('HeapProfiler.collectGarbage')
      const { usedSize } = await cdp.send('Runtime.getHeapUsage')
      const { documents, nodes, jsEventListeners } = await cdp.send('Memory.getDOMCounters')
      const processMemory = browserMetrics ? await chromiumResidentMemory(browserMetrics) : undefined
      const webGL = resourceMetrics ? await page.evaluate(() =>
        (window as Window & { __studioContextSample?: () => { created: number; lost: number; lostMap: number; droppedSamples: number; live: number; liveMap: number } })
          .__studioContextSample?.()) : undefined
      samples.push({ elapsedMs: Math.round(performance.now() - start), heapUsedBytes: usedSize, documents, nodes,
        world, processMemory, webGL,
        jsEventListeners, openWebSockets: open.size, openAggregateStreams: aggregateStreams.size, openedAggregateStreams,
        canvases: await canvas.count(),
        startupMs, reconnectMs, recordFrames: recorded.entries.length, observedSnapshots, observedDeltas, reconnects })
      testedWorlds.add(world)
      if (metal) {
        expect(processMemory?.state).toBe('sampled')
        if (processMemory?.state === 'sampled') expect(processMemory.rssBytes.GPU).toBeGreaterThan(0)
      }
      if (resourceMetrics) {
        expect(webGL).toMatchObject({ liveMap: 0, droppedSamples: 0 })
        lostMapContexts = webGL?.lostMap ?? 0
      }
      if (heapOutput && !earlyHeap && performance.now() - start >= 90_000) {
        await writeHeapSnapshot(cdp, join(heapOutput, 'early.heapsnapshot'))
        earlyHeap = true
      }
      if (heapOutput && !lateHeap && performance.now() >= runUntil - 15_000) {
        await writeHeapSnapshot(cdp, join(heapOutput, 'late.heapsnapshot'))
        lateHeap = true
      }
    } while (performance.now() < runUntil || samples.length < 2)

    if (resourceMetrics) expect(lostMapContexts).toBeGreaterThanOrEqual(samples.length)
    if (alternateWorlds) {
      expect(testedWorlds).toEqual(new Set(['mmo-seamless', 'mmo-aoi-ghost']))
    }

  } finally {
    const report = {
      schemaVersion: 'v1', browser: browser.version(), requestedSeconds: seconds, exploration, resourceMetrics, alternateWorlds, gpu,
      elapsedMs: Math.round(performance.now() - start), saturatedRecordingFrames, samples, browserErrors, socketEvents,
      httpErrors: Object.fromEntries(httpErrors),
    }
    const json = JSON.stringify(report, null, 2)
    await writeFile(testInfo.outputPath('browser-stability.json'), json)
    if (process.env.WF_STUDIO_BROWSER_STABILITY_REPORT) {
      await writeFile(process.env.WF_STUDIO_BROWSER_STABILITY_REPORT, json)
    }
    await browserMetrics?.detach()
    await cdp.detach()
  }
  console.log(JSON.stringify({ cycles: samples.length, first: samples[0], last: samples.at(-1) }))
})
