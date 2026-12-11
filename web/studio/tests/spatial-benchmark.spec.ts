import { writeFile } from 'node:fs/promises'
import { expect, test } from '@playwright/test'
import { detailSchema, metricsSchema, spatialTileSchema } from '../src/protocol'

const worldEntities = Number(process.env.WF_STUDIO_BENCH_ENTITIES)
const layoutWidth = 1_024_000
const layoutHeight = 512_000
const columns = 16
const rows = 16

test('observes every tile of a real large Runtime from the browser', async ({ page, context }, info) => {
  expect(['', undefined]).toContain(process.env.WF_STUDIO_BENCH_LAYOUT)
  const cdp = await context.newCDPSession(page)
  await cdp.send('Network.enable')
  await cdp.send('Performance.enable')
  const streams = new Set<string>()
  let selectedDetailRequests = 0
  page.on('request', (request) => {
    if (new URL(request.url()).pathname.startsWith('/studio/v1/entity/')) selectedDetailRequests++
  })
  let aggregatePayloadBytes = 0
  cdp.on('Network.requestWillBeSent', ({ requestId, request }) => {
    if (new URL(request.url).pathname === '/studio/v1/spatial/tiles/watch') streams.add(requestId)
  })
  cdp.on('Network.dataReceived', ({ requestId, dataLength }) => {
    if (streams.has(requestId)) aggregatePayloadBytes += dataLength
  })
  let detailStreams = 0
  let totalDetailStreams = 0
  page.on('websocket', (socket) => {
    if (new URL(socket.url()).pathname !== '/studio/v1/stream') return
    detailStreams++
    totalDetailStreams++
    socket.on('close', () => detailStreams--)
  })
  const watch = page.waitForResponse((response) =>
    new URL(response.url()).pathname === '/studio/v1/spatial/tiles/watch' && response.ok())
  await page.goto('/#/world')
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  await expect(canvas).toBeVisible()
  await expect(explorer.getByRole('button', { name: 'Auto LOD' })).toHaveAttribute('aria-pressed', 'true')
  const stream = new URL((await watch).url())
  await expect(explorer.getByRole('status')).toContainText(
    `LOD 4 · 256 tiles · ${worldEntities.toLocaleString('en-US')} entities`)
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await expect(page.locator('header').getByRole('status')).toHaveText('Live connection')
  await expect.poll(() => detailStreams).toBe(0)
  await expect(page.getByRole('heading', { name: /VIEWPORT ENTITIES/ })).toHaveCount(0)
  expect([...stream.searchParams.entries()]).toEqual(expect.arrayContaining([
    ['level', '4'], ['x', '0'], ['y', '0'], ['width', '16'], ['height', '16'],
  ]))

  const sample = await page.evaluate(async (path) => {
    const started = performance.now()
    const response = await fetch(path, { cache: 'no-store', signal: AbortSignal.timeout(5000) })
    if (!response.ok) throw new Error('Full aggregate snapshot failed with HTTP ' + response.status)
    const bytes = await response.arrayBuffer()
    return { elapsedMs: performance.now() - started, bytes: bytes.byteLength,
      body: JSON.parse(new TextDecoder().decode(bytes)) as unknown }
  }, '/studio/v1/spatial/tiles?' + stream.searchParams)
  const baseline = spatialTileSchema.parse(sample.body)
  expect(baseline.coverage).toBe('complete')
  expect(baseline.consistency).toBe('atomic-space')
  expect(baseline.worldBounds).toEqual({ Min: { X: 0, Y: 0 }, Max: { X: layoutWidth, Y: layoutHeight } })
  expect(baseline.tiles).toHaveLength(columns * rows)
  expect(BigInt(baseline.logicalCount)).toBe(BigInt(worldEntities))
  expect(baseline.tiles.reduce((sum, tile) => sum + BigInt(tile.logicalCount), 0n)).toBe(BigInt(worldEntities))

  if (Number(process.env.WF_STUDIO_BENCH_MOVERS) === 0) {
    // Seeded position jitter is under one world unit and cannot cross these tile edges.
    const expected = new Uint32Array(columns * rows)
    const stride = layoutWidth / (worldEntities / 1000)
    const spacing = Math.min(8, stride / 100)
    for (let i = 0; i < worldEntities; i++) {
      const slot = i % 1000
      const x = Math.floor(i / 1000) * stride + (slot % 100) * spacing + Math.min(2, spacing / 4)
      const y = Math.floor(slot / 100) * (layoutHeight / 10) + 2
      expected[Math.floor(y / (layoutHeight / rows)) * columns + Math.floor(x / (layoutWidth / columns))]++
    }
    for (const tile of baseline.tiles) {
      expect(Number(tile.logicalCount)).toBe(expected[tile.y * columns + tile.x])
    }
  }
  const primary = await page.evaluate(() => navigator.platform.includes('Mac') ? 'Meta' : 'Control')
  await canvas.press(primary + '+a')
  await expect(explorer.getByText(/^\d+ selected$/)).toHaveCount(0)
  const initialPayloadBytes = aggregatePayloadBytes
  const cadence = await page.evaluate(() => new Promise<{ elapsedMs: number; callbacks: number }>((resolve) => {
    const start = performance.now()
    let callbacks = 0
    function frame(now: number) {
      callbacks++
      if (now - start >= 3000) resolve({ elapsedMs: now - start, callbacks })
      else requestAnimationFrame(frame)
    }
    requestAnimationFrame(frame)
  }))
  const metrics = await cdp.send('Performance.getMetrics')
  await cdp.detach()
  const heapBytes = metrics.metrics.find(({ name }) => name === 'JSHeapUsedSize')?.value ?? 0
  expect(heapBytes).toBeGreaterThan(0)
  expect(cadence.callbacks).toBeGreaterThan(10)
  expect(detailStreams).toBe(0)
  expect(totalDetailStreams).toBe(0)
  expect(selectedDetailRequests).toBe(0)
  expect(streams.size).toBe(1)
  expect(initialPayloadBytes).toBeGreaterThan(0)
  const aggregateStream = { initialPayloadBytes, windowPayloadBytes: aggregatePayloadBytes - initialPayloadBytes }
  const report = { worldEntities, tiles: baseline.tiles.length, worldBounds: baseline.worldBounds,
    fullTileSnapshot: { bytes: sample.bytes, requestToBodyMs: sample.elapsedMs }, aggregateStream, cadence, heapBytes, selection: { selectedDetailRequests, totalDetailStreams } }
  await page.screenshot({ path: info.outputPath('world-aggregates.png') })
  await writeFile(process.env.WF_STUDIO_BROWSER_REPORT ?? info.outputPath('world-aggregates.json'),
    JSON.stringify(report, null, 2) + '\n')
  console.log(JSON.stringify(report))
})

test('paints actual aggregate density in the rendered canvas', async ({ page, request }, info) => {
  test.skip(worldEntities !== 100_000 || Number(process.env.WF_STUDIO_BENCH_MOVERS) !== 0 ||
    Boolean(process.env.WF_STUDIO_BENCH_LAYOUT), 'Uses the stationary 100,000-entity reference layout')

  const watch = page.waitForResponse((response) =>
    new URL(response.url()).pathname === '/studio/v1/spatial/tiles/watch' && response.ok())
  await page.goto('/#/world')
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  await expect(explorer.getByRole('status')).toContainText('LOD 4 · 256 tiles · 100,000 entities')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  const stream = new URL((await watch).url())
  const response = await request.get('/studio/v1/spatial/tiles?' + stream.searchParams)
  await expect(response).toBeOK()
  const sample = spatialTileSchema.parse(await response.json())
  expect(sample.coverage).toBe('complete')

  const references = [{ x: 7, y: 7, count: '0' }, { x: 7, y: 8, count: '600' }, { x: 8, y: 8, count: '700' }]
  for (const { x, y, count } of references) {
    expect(sample.tiles.find((tile) => tile.x === x && tile.y === y)?.logicalCount).toBe(count)
  }
  for (const name of ['Cell boundaries', 'Chunk grid']) {
    await page.getByRole('checkbox', { name, exact: true }).uncheck()
  }
  await canvas.press('Home')
  await expect(page.getByTestId('map-camera-zoom')).toHaveText('1.00×')
  const renderer = await canvas.evaluate((element) => {
    const gl = (element as HTMLCanvasElement).getContext('webgl2')
    const extension = gl?.getExtension('WEBGL_debug_renderer_info')
    return gl && extension ? String(gl.getParameter(extension.UNMASKED_RENDERER_WEBGL)) : ''
  })
  expect(renderer).toMatch(process.env.WF_STUDIO_BENCH_GPU === 'metal' ? /Metal.*Apple|Apple.*Metal/i : /SwiftShader/i)
  const png = await canvas.screenshot({ path: info.outputPath('rendered-spatial-density.png'), scale: 'css' })
  const pixels = await page.evaluate(async ({ png, references, columns, rows, layoutWidth, layoutHeight }) => {
    const bitmap = new Image()
    bitmap.src = 'data:image/png;base64,' + png
    await bitmap.decode()
    const image = document.createElement('canvas')
    image.width = bitmap.naturalWidth
    image.height = bitmap.naturalHeight
    const context = image.getContext('2d', { willReadFrequently: true })!
    context.drawImage(bitmap, 0, 0)
    // Fit leaves a fixed margin around the full World. The rows of the World
    // point up while screenshot pixels point down. Sample the tile interiors.
    const fit = Math.min(image.width / layoutWidth, image.height / layoutHeight) * .83
    return references.map((tile) => {
      const worldX = (tile.x + .5) * layoutWidth / columns
      const worldY = (tile.y + .5) * layoutHeight / rows
      const x = Math.floor(image.width / 2 + (worldX - layoutWidth / 2) * fit)
      const y = Math.floor(image.height / 2 + (layoutHeight / 2 - worldY) * fit)
      const pixel = Array.from(context.getImageData(x, y, 1, 1).data)
      return { tile, pixel, x, y }
    })
  }, { png: png.toString('base64'), references, columns, rows, layoutWidth, layoutHeight })
  const [empty, sparse, dense] = pixels.map(({ pixel }) => pixel[1])
  expect(sparse).toBeGreaterThan(empty + 20)
  expect(dense).toBeGreaterThan(sparse)
  await writeFile(info.outputPath('rendered-spatial-density.json'), JSON.stringify({ pixels, renderer, worldBounds: sample.worldBounds }, null, 2) + '\n')
})

test('coarsens live Runtime tiles under sustained browser submission pressure', async ({ page, context }, info) => {
  test.skip(process.env.WF_STUDIO_TILE_RENDER_PRESSURE !== '1', 'Opt-in Chromium CPU pressure test')
  test.setTimeout(90_000)
  const cdp = await context.newCDPSession(page)
  const windows: { level: number; count: number }[] = []
  page.on('response', (response) => {
    const url = new URL(response.url())
    if (url.pathname !== '/studio/v1/spatial/tiles/watch' || !response.ok()) return
    windows.push({ level: Number(url.searchParams.get('level')),
      count: Number(url.searchParams.get('width')) * Number(url.searchParams.get('height')) })
  })
  await page.goto('/#/world')
  const map = page.getByLabel('Live world map')
  const status = page.getByRole('region', { name: 'World Explorer' }).locator('.map-note')
  await expect(status).toContainText('LOD 4 · 256 tiles')
  await page.getByRole('checkbox', { name: 'Tile boundaries', exact: true }).check()
  const box = (await map.boundingBox())!
  const center = { x: box.x + box.width / 2, y: box.y + box.height / 2 }
  const pan = async (cycles: number) => {
    await page.mouse.move(center.x, center.y)
    await page.mouse.down({ button: 'middle' })
    try {
      for (let cycle = 0; cycle < cycles; cycle++) {
        await page.mouse.move(center.x + (cycle % 2) * 9, center.y + (cycle % 2) * 7)
        await page.evaluate(() => new Promise<void>((resolve) =>
          requestAnimationFrame(() => requestAnimationFrame(() => resolve()))))
      }
    } finally {
      await page.mouse.up({ button: 'middle' })
    }
  }
  try {
    await cdp.send('Emulation.setCPUThrottlingRate', { rate: 58 })
    for (let bout = 0; bout < 4 && !windows.some((window) => window.count === 64); bout++) await pan(28)
    await expect(status).toContainText('LOD 3 · 64 tiles', { timeout: 20_000 })
    await expect(status).toContainText('Browser render budget limits tile detail')
  } finally {
    await cdp.send('Emulation.setCPUThrottlingRate', { rate: 1 })
    await cdp.detach()
  }
  await page.waitForTimeout(10_000)
  for (let bout = 0; bout < 3 && windows.at(-1)?.count !== 256; bout++) await pan(20)
  await expect(status).toContainText('LOD 4 · 256 tiles')
  await expect(status).not.toContainText('Browser render budget limits tile detail')
  await expect(status).toContainText(worldEntities.toLocaleString('en-US') + ' entities')
  expect(windows).toEqual([{ level: 4, count: 256 }, { level: 3, count: 64 }, { level: 4, count: 256 }])
  await writeFile(info.outputPath('runtime-render-pressure-windows.json'), JSON.stringify({ worldEntities, windows }, null, 2) + '\n')
})

test('keeps dense viewports aggregated until the detailed budget can cover the viewport', async ({ page }) => {
  test.skip(worldEntities !== 100_000 || Number(process.env.WF_STUDIO_BENCH_MOVERS) !== 0,
    'Uses the stationary 100,000-entity reference layout')
  await page.goto('/#/world')
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  const status = explorer.getByRole('status')
  await expect(canvas).toBeVisible()
  await expect(explorer.getByRole('button', { name: 'Auto LOD' })).toHaveAttribute('aria-pressed', 'true')
  await expect(status).toContainText('256 tiles · 100,000 entities')
  let detailedSockets = 0
  page.on('websocket', (socket) => {
    if (new URL(socket.url()).pathname === '/studio/v1/stream') detailedSockets++
  })

  await explorer.getByRole('button', { name: 'Go to', exact: true }).click()
  const coordinates = page.getByRole('dialog', { name: 'Go to coordinate' })
  await coordinates.getByRole('spinbutton', { name: 'X (world units)' }).fill('512002.5')
  await coordinates.getByRole('spinbutton', { name: 'Y (world units)' }).fill('256002.5')
  await coordinates.getByRole('button', { name: 'Center map' }).click()
  // Keyboard zoom preserves the exact camera center across this large Space.
  const zoomIn = async (steps: number) => {
    for (let index = 0; index < steps; index++) await canvas.press('=')
  }
  await zoomIn(10)
  await expect(status).toContainText('Density above detailed viewport budget')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  expect(detailedSockets).toBe(0)

  await zoomIn(21)
  await expect(status).toContainText('Runtime detail budget exceeded; zoom in')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')

  await zoomIn(10)
  await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
  await expect(page.getByRole('heading', { name: /VIEWPORT ENTITIES/ })).toBeVisible()
  const list = page.getByRole('button', { name: /benchmark-entity #/ })
  await expect(list.first()).toBeVisible()
  await expect(explorer.getByText('Partial viewport.', { exact: false })).toHaveCount(0)
  expect(detailedSockets).toBeGreaterThan(0)
})

test('measures continuous real camera navigation against a stationary aggregate consumer', async ({ page, context, request }, info) => {
  test.skip(process.env.WF_STUDIO_BENCH_NAVIGATION !== '1' || worldEntities !== 100_000,
    'Explicit navigation comparison on the 100,000-entity reference fixture')
  test.setTimeout(60_000)
  const cdp = await context.newCDPSession(page)
  await cdp.send('Network.enable')
  await cdp.send('Performance.enable')
  const streams = new Map<string, string>()
  let opens = 0, cancels = 0, tileBytes = 0, detailBytes = 0, baselines = 0, detailErrors = 0
  let peakTileRequests = 0, activeDetailSockets = 0, peakDetailSockets = 0
  cdp.on('Network.requestWillBeSent', ({ requestId, request }) => {
    if (new URL(request.url).pathname === '/studio/v1/spatial/tiles/watch') {
      streams.set(requestId, request.url)
      peakTileRequests = Math.max(peakTileRequests, streams.size)
      opens++
    }
  })
  cdp.on('Network.loadingFailed', ({ requestId, canceled }) => {
    if (streams.delete(requestId) && canceled) cancels++
  })
  cdp.on('Network.loadingFinished', ({ requestId }) => { streams.delete(requestId) })
  cdp.on('Network.dataReceived', ({ requestId, dataLength }) => {
    if (streams.has(requestId)) tileBytes += dataLength
  })
  page.on('websocket', (socket) => {
    if (new URL(socket.url()).pathname !== '/studio/v1/stream') return
    peakDetailSockets = Math.max(peakDetailSockets, ++activeDetailSockets)
    socket.on('close', () => activeDetailSockets--)
    socket.on('framereceived', ({ payload }) => {
      const { type } = JSON.parse(String(payload))
      if (type === 'snapshot') baselines++
      if (type === 'error') detailErrors++
      else detailBytes += Buffer.byteLength(payload)
    })
  })

  const watch = page.waitForResponse((response) =>
    new URL(response.url()).pathname === '/studio/v1/spatial/tiles/watch' && response.ok())
  await page.goto('/#/world')
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  const entireWorld = explorer.getByRole('status').filter({ hasText: '100,000 entities' })
  await expect(entireWorld).toBeVisible()
  const observed = new URL((await watch).url())
  const scope = new URLSearchParams()
  for (const name of ['world', 'space']) scope.set(name, observed.searchParams.get(name)!)
  async function runtimeCounters() {
    const response = await request.get('http://127.0.0.1:8110/management/v1/diagnostics?' + scope)
    await expect(response).toBeOK()
    const values = metricsSchema.parse(await response.json())
    const metric = (name: string) => {
      const row = values.find((m) => m.name === name)
      expect(row?.instanceId).toBe(observed.searchParams.get('instance'))
      const value = Number(row?.value)
      expect(Number.isFinite(value)).toBe(true)
      return value
    }
    const tick = metric('simulation.tick')
    return {
      at: values.find((m) => m.name === 'simulation.tick')!.sampledAt,
      tick,
      entities: metric('entities'),
      cpuSeconds: metric('runtime.process.cpu.total_seconds'),
      rss: metric('runtime.process.memory.rss'),
      goroutines: metric('runtime.go.goroutines'),
    }
  }
  const browserCounters = async () => {
    const response = await cdp.send('Performance.getMetrics')
    return Object.fromEntries(response.metrics.filter(({ name }) =>
      name === 'TaskDuration' || name === 'JSHeapUsedSize').map(({ name, value }) => [name, value]))
  }
  async function measure(work: () => Promise<void>) {
    const runtimeBefore = await runtimeCounters()
    const browserBefore = await browserCounters()
    const initial = { opens, cancels, tileBytes, detailBytes, baselines, detailErrors }
    const began = performance.now()
    await work()
    const elapsedMs = performance.now() - began
    const runtimeAfter = await runtimeCounters()
    const browserAfter = await browserCounters()
    expect(runtimeBefore.entities).toBe(worldEntities)
    expect(runtimeAfter.entities).toBe(worldEntities)
    expect(runtimeAfter.tick).toBeGreaterThan(runtimeBefore.tick)
    expect(runtimeAfter.cpuSeconds).toBeGreaterThan(runtimeBefore.cpuSeconds)
    return {
      elapsedMs, opens: opens - initial.opens, cancellations: cancels - initial.cancels,
      tileBytes: tileBytes - initial.tileBytes, detailBytes: detailBytes - initial.detailBytes,
      detailBaselines: baselines - initial.baselines, detailErrors: detailErrors - initial.detailErrors,
      runtimeBefore, runtimeAfter, browserBefore, browserAfter,
    }
  }
  const box = (await canvas.boundingBox())!
  const center = { x: box.x + box.width / 2, y: box.y + box.height / 2 }
  const settle = () => page.evaluate(() => new Promise<void>((resolve) => {
    const start = performance.now()
    function next(at: number) {
      if (at - start >= 170) resolve()
      else requestAnimationFrame(next)
    }
    requestAnimationFrame(next)
  }))
  const windows = []
  for (let pair = 0; pair < 2; pair++) {
    const stationary = await measure(async () => {
      for (let slot = 0; slot < 12; slot++) await settle()
    })
    expect(stationary.opens).toBe(0)
    expect(stationary.cancellations).toBe(0)
    expect(stationary.tileBytes).toBeGreaterThan(0)
    const navigation = await measure(async () => {
      for (let action = 0; action < 3; action++) {
        await page.mouse.move(center.x, center.y)
        await page.mouse.wheel(0, -820)
        await settle()
        await page.mouse.down({ button: 'middle' })
        await page.mouse.move(center.x + box.width * .29, center.y + (action % 2 ? -.2 : .2) * box.height, { steps: 8 })
        await page.mouse.up({ button: 'middle' })
        await settle()
        await canvas.press('Home')
        await expect(entireWorld).toBeVisible()
        await settle()
      }
    })
    expect(navigation.opens).toBeGreaterThanOrEqual(3)
    expect(navigation.cancellations).toBeGreaterThanOrEqual(2)
    expect(navigation.tileBytes).toBeGreaterThan(0)
    await expect.poll(() => streams.size).toBe(1)
    windows.push({ stationary, navigation })
  }
  const trustedWheels = 'data-measured-zoom-inputs'
  await canvas.evaluate((element, attr) => {
    let count = 0
    element.addEventListener('wheel', (event) => {
      if (event.isTrusted && event instanceof WheelEvent && event.deltaY) element.setAttribute(attr, String(++count))
    }, { passive: true })
  }, trustedWheels)
  peakTileRequests = streams.size
  peakDetailSockets = activeDetailSockets
  const burstCycles = 12
  const inputsPerCycle = 16
  const burst = await measure(async () => {
    await page.mouse.move(center.x, center.y)
    for (let cycle = 0; cycle < burstCycles; cycle++) {
      for (let input = 0; input < inputsPerCycle; input++) {
        await page.mouse.wheel(0, input < inputsPerCycle / 2 ? -1050 : 1050)
      }
    }
    await canvas.press('Home')
    await expect(entireWorld).toBeVisible()
    await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
    await expect.poll(() => [streams.size, activeDetailSockets]).toEqual([1, 0])
  })
  const deliveredInputs = Number(await canvas.getAttribute(trustedWheels))
  expect(deliveredInputs).toBe(burstCycles * inputsPerCycle)
  expect(peakTileRequests).toBeLessThanOrEqual(4)
  expect(peakDetailSockets).toBeLessThanOrEqual(8)
  expect(burst.opens).toBeLessThan(deliveredInputs)
  const zoomBurst = { ...burst, deliveredInputs, peakTileRequests, peakDetailSockets }
  const report = { worldEntities, movers: Number(process.env.WF_STUDIO_BENCH_MOVERS), cameraGesturesPerNavigation: 9, windows, zoomBurst }
  await writeFile(info.outputPath('camera-navigation-comparison.json'), JSON.stringify(report, null, 2) + '\n')
  console.log(JSON.stringify(report))
  await cdp.detach()
})

test('releases large-world observation resources after sustained navigation with two browsers', async ({ page, browser, request }, info) => {
  const seconds = Number(process.env.WF_STUDIO_BENCH_STABILITY_SECONDS ?? 0)
  test.skip(seconds === 0 || worldEntities !== 100_000, 'Opt in to the real 100,000-entity browser stability experiment.')
  expect(Number.isInteger(seconds) && seconds >= 60 && seconds <= 600).toBe(true)
  test.setTimeout((seconds + 90) * 1000)
  const origin = info.project.use.baseURL!
  let openedDetail = 0, detailBaselines = 0
  page.on('websocket', (socket) => {
    if (new URL(socket.url()).pathname !== '/studio/v1/stream') return
    openedDetail++
    socket.on('framereceived', ({ payload }) => {
      if (JSON.parse(String(payload)).type === 'snapshot') detailBaselines++
    })
  })
  await page.goto(origin + '/#/world')
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  const worldStatus = (p: typeof page) => p.getByRole('region', { name: 'World Explorer' }).getByRole('status').filter({ hasText: '100,000 entities' })
  await expect(worldStatus(page)).toBeVisible()
  const capabilityResponse = await request.get(origin + '/studio/v1/capabilities')
  await expect(capabilityResponse).toBeOK()
  const caps = await capabilityResponse.json()
  const scope = new URLSearchParams({ instance: caps.instanceId, world: caps.worldId, space: caps.spaces[0].id })
  const target = await request.get(origin + '/studio/v1/entity/50001?' + scope)
  await expect(target).toBeOK()
  const { position } = detailSchema.parse(await target.json())

  const peerContext = await browser.newContext()
  const peer = await peerContext.newPage()
  const cdp = await page.context().newCDPSession(page)
  const errors: string[] = []
  let errorCount = 0
  for (const consumer of [page, peer]) consumer.on('pageerror', (error) => {
    errorCount++
    if (errors.length < 8) errors.push(error.message)
  })
  const began = performance.now()
  let cycles = 0
  const responses = async (base: string) => {
    const response = await request.get(base + '/diagnostics?' + scope)
    await expect(response).toBeOK()
    return metricsSchema.parse(await response.json())
  }
  const val = (rows: ReturnType<typeof metricsSchema.parse>, name: string) => {
    const row = rows.find((current) => current.name === name)
    expect(row?.instanceId).toBe(caps.instanceId)
    const number = Number(row?.value)
    expect(Number.isFinite(number)).toBe(true)
    return number
  }
  const studioCounts = async () => {
    const rows = await responses(origin + '/studio/v1')
    const detailed = rows.some(({ name }) => name === 'studio.observation.detail.open')
    return {
      tiles: val(rows, 'studio.observation.tiles.open'),
      details: detailed ? val(rows, 'studio.observation.detail.open') : null,
      tileBytes: val(rows, 'studio.observation.tiles.payload_bytes'),
      detailBytes: detailed ? val(rows, 'studio.observation.detail.payload_bytes') : null,
      cancelledTiles: val(rows, 'studio.observation.tiles.cancelled_reads'),
    }
  }
  const sample = async () => {
    await cdp.send('HeapProfiler.collectGarbage')
    const heap = await cdp.send('Runtime.getHeapUsage')
    const rows = await responses('http://127.0.0.1:8110/management/v1')
    return {
      elapsedMs: performance.now() - began, cycles, entityCount: val(rows, 'entities'),
      tick: val(rows, 'simulation.tick'), runtimeRss: val(rows, 'runtime.process.memory.rss'),
      runtimeGoroutines: val(rows, 'runtime.go.goroutines'), jsRetainedBytes: heap.usedSize,
      studio: await studioCounts(),
    }
  }
  const samples: Awaited<ReturnType<typeof sample>>[] = []
  try {
    await peer.goto(origin + '/#/world')
    await expect(worldStatus(peer)).toBeVisible()
    await expect.poll(async () => (await studioCounts()).tiles).toBe(2)
    samples.push(await sample())
    while (performance.now() - began < seconds * 1000) {
      const before = detailBaselines
      await explorer.getByRole('button', { name: 'Go to', exact: true }).click()
      const goTo = page.getByRole('dialog', { name: 'Go to coordinate' })
      await goTo.getByRole('spinbutton', { name: 'X (world units)' }).fill(String(position.X))
      await goTo.getByRole('spinbutton', { name: 'Y (world units)' }).fill(String(position.Y))
      await goTo.getByRole('button', { name: 'Center map' }).click()
      const box = (await canvas.boundingBox())!
      await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2)
      await page.mouse.wheel(0, -11000)
      await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
      await expect.poll(() => detailBaselines).toBeGreaterThan(before)
      await canvas.press('Home')
      await expect(worldStatus(page)).toBeVisible()
      await expect(worldStatus(peer)).toBeVisible()
      await expect.poll(async () => {
        const now = await studioCounts()
        return [now.tiles, now.details]
      }).toEqual([2, 0])
      cycles++
      if (performance.now() - began - samples.at(-1)!.elapsedMs >= 15_000) samples.push(await sample())
    }
    samples.push(await sample())
    expect(cycles).toBeGreaterThan(10)
    expect(detailBaselines).toBeGreaterThanOrEqual(cycles)
    expect(errorCount, JSON.stringify(errors)).toBe(0)
    expect(samples.every((entry) => entry.entityCount === worldEntities && entry.studio.tiles === 2 && (entry.cycles === 0 ? entry.studio.details === null : entry.studio.details === 0))).toBe(true)
    expect(samples.at(-1)!.tick).toBeGreaterThan(samples[0].tick)

    await page.goto('about:blank')
    await peer.goto('about:blank')
    await expect.poll(async () => {
      const now = await studioCounts()
      return [now.tiles, now.details]
    }).toEqual([0, 0])
    const released = await sample()
    expect(released.jsRetainedBytes).toBeLessThan(samples[0].jsRetainedBytes)
    expect(released.studio.detailBytes).toBeGreaterThan(0)
    expect(released.studio.tileBytes).toBeGreaterThan(samples[0].studio.tileBytes)
    const report = { worldEntities, movers: Number(process.env.WF_STUDIO_BENCH_MOVERS), seconds, cycles,
      openedDetail, detailBaselines, samples, released, errorCount }
    await writeFile(info.outputPath('large-world-stability.json'), JSON.stringify(report, null, 2) + '\n')
    console.log(JSON.stringify(report))
  } finally {
    await cdp.detach()
    await peerContext.close()
  }
})

test('uses measured aggregate frame bytes to coarsen a live world', async ({ page }, info) => {
  test.skip(process.env.WF_STUDIO_TILE_NETWORK_BUDGET !== '1', 'Opt-in aggregate frame budget experiment')
  test.setTimeout(60_000)
  const windows: { url: string; level: number; tiles: number }[] = []
  page.on('response', (response) => {
    const parsed = new URL(response.url())
    if (parsed.pathname !== '/studio/v1/spatial/tiles/watch' || !response.ok()) return
    windows.push({ url: response.url(), level: Number(parsed.searchParams.get('level')),
      tiles: Number(parsed.searchParams.get('width')) * Number(parsed.searchParams.get('height')) })
  })
  await page.goto('/#/world')
  const status = page.getByRole('region', { name: 'World Explorer' }).locator('.map-note')
  await expect(status).toContainText('LOD 4 · 256 tiles')
  const first = windows.find((window) => window.tiles === 256)!
  const frameBytes = (url: string) => page.evaluate(async (path) => {
    const response = await fetch(path, { signal: AbortSignal.timeout(6000), cache: 'no-store' })
    if (!response.ok || !response.body) throw new Error('Missing live aggregate stream.')
    const reader = response.body.getReader()
    try {
      for (let total = 0; ; ) {
        const { value, done } = await reader.read()
        if (done) throw new Error('No baseline frame in aggregate stream.')
        const end = value.indexOf(10)
        if (end !== -1) return total + end + 1
        total += value.byteLength
      }
    } finally {
      await reader.cancel()
      reader.releaseLock()
    }
  }, url)
  const fullBytes = await frameBytes(first.url)
  const budgetBytes = 8 * 1024
  expect(fullBytes).toBeGreaterThan(budgetBytes)

  const chooseBudget = async (value: string) => {
    await page.getByRole('button', { name: 'Commands', exact: true }).click()
    const palette = page.getByRole('dialog', { name: 'Command Palette' })
    await palette.getByRole('combobox', { name: 'Search commands' }).fill('navigation settings')
    await palette.getByRole('option', { name: 'Navigation settings' }).click()
    const settings = page.getByRole('dialog', { name: 'Navigation Settings' })
    await settings.getByLabel('Aggregate frame target').selectOption(value)
    await settings.getByRole('button', { name: 'Close' }).click()
  }
  await chooseBudget('8')
  await expect(status).toContainText(/LOD [0-3] · [1-9][0-9]* tiles/)
  await expect(status).toContainText('Aggregate frame target limits tile detail')
  await expect(status).toContainText(worldEntities.toLocaleString('en-US') + ' entities')
  const smaller = windows.at(-1)!
  expect(smaller.tiles).toBeLessThan(first.tiles)
  const reducedBytes = await frameBytes(smaller.url)
  expect(reducedBytes).toBeLessThanOrEqual(budgetBytes)

  await chooseBudget('256')
  await expect(status).toContainText('LOD 4 · 256 tiles')
  await expect(status).not.toContainText('Aggregate frame target limits tile detail')
  await expect(status).toContainText(worldEntities.toLocaleString('en-US') + ' entities')
  await writeFile(info.outputPath('live-network-tile-budget.json'), JSON.stringify({
    worldEntities, budgetBytes, fullBytes, reducedBytes, fullTiles: first.tiles, reducedTiles: smaller.tiles,
  }, null, 2) + '\n')
})
