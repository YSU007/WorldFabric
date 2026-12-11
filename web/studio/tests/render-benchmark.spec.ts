import { execFile } from 'node:child_process'
import { promisify } from 'node:util'
import { createHash } from 'node:crypto'
import { readFile, writeFile } from 'node:fs/promises'
import { test, expect, type CDPSession, type Page, type WebSocket } from '@playwright/test'
import { browserProcessMemory } from './browserProcessMemory'

const execute = promisify(execFile)

const worldEntities = Number(process.env.WF_STUDIO_BENCH_ENTITIES ?? '1000')
const expanded = process.env.WF_STUDIO_BENCH_EXPANDED === '1'
const wide = process.env.WF_STUDIO_BENCH_WIDE === '1'
const recordingMode = process.env.WF_STUDIO_BENCH_RECORDING

const presentationTrace = process.env.WF_STUDIO_BENCH_PRESENTATION === '1'
const compositorTrace = presentationTrace || process.env.WF_STUDIO_BENCH_COMPOSITOR === '1'
const presentationStage = 'Display::FrameDisplayed'
const compositorStages = ['Display::DrawAndSwap', 'RasterTask', 'SkiaOutputSurfaceImplOnGpu::SwapBuffers'] as const

async function startCompositorTrace(cdp: CDPSession) {
  const durations = new Map<string, number[]>(compositorStages.map((name) => [name, []]))
  const displayedTimestamps = new Set<number>()
  const completed = new Promise<boolean>((resolve) => cdp.once('Tracing.tracingComplete', ({ dataLossOccurred }) => {
    resolve(dataLossOccurred)
  }))
  cdp.on('Tracing.dataCollected', ({ value }) => {
    for (const event of value) {
      if (event.ph === 'X' && typeof event.dur === 'number' && event.dur > 0) durations.get(event.name)?.push(event.dur)
      if (presentationTrace && event.name === presentationStage && typeof event.ts === 'number' && event.ts > 0) {
        displayedTimestamps.add(event.ts)
      }
    }
  })
  await cdp.send('Tracing.start', { transferMode: 'ReportEvents', traceConfig: {
    recordMode: 'recordUntilFull', traceBufferSizeInKb: 8192,
    enableArgumentFilter: true, includedCategories: ['benchmark', 'cc', 'viz', 'gpu',
      ...(presentationTrace ? ['disabled-by-default-display.framedisplayed'] : [])],
  } })
  return async () => {
    await cdp.send('Tracing.end')
    expect(await completed, 'Chromium compositor trace must cover the entire sample').toBe(false)
    expect(durations.get('Display::DrawAndSwap')!.length, 'Chromium completed compositor draws').toBeGreaterThan(3)
    const stages = compositorStages.map((name) => {
      const values = durations.get(name)!
      const sorted = [...values].sort((a, b) => a - b)
      return { name, timed: values.length, durationsUs: values,
        durationP95Us: sorted.length ? sorted[Math.ceil(sorted.length * .95) - 1] : undefined }
    })
    const timestampsUs = [...displayedTimestamps].sort((a, b) => a - b)
    if (presentationTrace) expect(timestampsUs.length, 'Chromium display feedback was not collected').toBeGreaterThan(3)
    const intervalsUs = timestampsUs.slice(1).map((timestamp, index) => timestamp - timestampsUs[index])
    const sortedIntervals = [...intervalsUs].sort((a, b) => a - b)
    const elapsedUs = intervalsUs.length ? timestampsUs.at(-1)! - timestampsUs[0] : 0
    const presentation = elapsedUs > 0 ? {
      source: presentationStage, timestampsUs, intervalsUs,
      elapsedUs, samplesPerSecond: intervalsUs.length * 1e6 / elapsedUs,
      intervalP95Us: sortedIntervals[Math.ceil(sortedIntervals.length * .95) - 1],
    } : undefined
    return { stages, presentation }
  }
}

async function positionViewport(page: Page) {
  await page.goto('/#/world')
  const canvas = page.locator('canvas[aria-label="Live world map"]')
  await expect(canvas).toBeVisible({ timeout: 20_000 })
  if (expanded) await page.getByLabel('Viewport entity limit').selectOption('expanded')
  const actor = wide ? '4950' : '350'
  await page.getByLabel('Entity ID', { exact: true }).fill(actor)
  await page.getByRole('button', { name: 'Find', exact: true }).click()
  await expect(page.getByText('Entity #' + actor, { exact: true })).toBeVisible()
  await expect(page.getByTestId('authority-cell')).toHaveText('bench-cell')
  if (wide && presentationTrace) {
    await canvas.press('Home')
    await expect(page.getByTestId('map-camera-zoom')).toHaveText('1.00×')
    await canvas.press('F')
    for (let step = 0; step < 5; step++) await canvas.press('=')
  } else {
    const target = await canvas.boundingBox()
    expect(target).toBeTruthy()
    await page.mouse.move(target!.x + target!.width / 2, target!.y + target!.height / 2)
    await page.mouse.wheel(0, -Math.log(wide ? 3.4 : worldEntities / (expanded ? 700 : 285)) / 0.0013)
  }
  if (wide) await page.getByLabel('Viewport entity limit').selectOption('wide')
}

test('records Chromium frame cadence and heap while observing a seeded live World', async ({ page, context, browser }, testInfo) => {
  let currentSocket: WebSocket | undefined
  let snapshotEntities = 0
  let totalEntities = 0
  let deltas = 0
  let compactMovementUpdates = 0
  let receivedPayloadBytes = 0
  let snapshotPayloadBytes = 0
  const encoder = new TextEncoder()
  page.on('websocket', (socket) => {
    if (!socket.url().includes('/studio/v1/stream?')) return
    const params = new URL(socket.url()).searchParams
    if (wide && params.get('wide') !== '1' || expanded && params.get('expanded') !== '1') return
    currentSocket = socket
    socket.on('framereceived', ({ payload }) => {
      if (currentSocket !== socket || typeof payload !== 'string') return
      const frame = JSON.parse(payload)
      const bytes = encoder.encode(payload).byteLength
      receivedPayloadBytes += bytes
      if (frame.type === 'snapshot') {
        snapshotEntities = frame.snapshot.entities.length
        totalEntities = frame.snapshot.totalEntities
        snapshotPayloadBytes = bytes
      }
      if (frame.type === 'delta') {
        const moves = frame.delta.moves?.length ?? 0
        compactMovementUpdates += moves
        if (frame.delta.upsert.length || moves) deltas++
      }
    })
  })
  await positionViewport(page)
  await expect.poll(() => totalEntities).toBe(worldEntities)
  if (wide) {
    await expect.poll(() => snapshotEntities).toBe(10_000)
    await expect(page.getByRole('heading', { name: 'VIEWPORT ENTITIES 10000' })).toBeVisible()
    const pages = page.locator('[aria-label="Viewport entity pages"]')
    await expect(pages.getByRole('button', { name: 'Previous' })).toBeDisabled()
    await pages.getByRole('button', { name: 'Next' }).click()
    await expect(pages.getByRole('button', { name: 'Previous' })).toBeEnabled()
    await page.getByRole('button', { name: 'Replay', exact: true }).click()
    await expect(page.getByRole('button', { name: 'Record viewport' })).toBeDisabled()
    await page.getByRole('button', { name: 'Event Timeline' }).click()
  } else {
    await expect.poll(() => snapshotEntities).toBeGreaterThan(expanded ? 999 : 0)
  }
  await expect.poll(() => deltas).toBeGreaterThan(1)
  const recording = page.getByRole('region', { name: 'Observation Replay' })
  if (recordingMode) {
    expect(wide).toBe(false)
    expect(['off', 'on', 'saturation']).toContain(recordingMode)
    await page.getByRole('button', { name: 'Replay', exact: true }).click()
    await expect(recording.getByRole('button', { name: 'Record viewport' })).toBeEnabled()
  }

  const cdp = await context.newCDPSession(page)
  const gpuSession = await browser.newBrowserCDPSession()
  const gpuInfo = await gpuSession.send('SystemInfo.getInfo')
  const processMemoryBefore = await browserProcessMemory(gpuSession)
  const canvasRenderer = await page.getByLabel('Live world map').evaluate((canvas: HTMLCanvasElement) => {
    const webgl = canvas.getContext('webgl2') ?? canvas.getContext('webgl')
    const info = webgl?.getExtension('WEBGL_debug_renderer_info')
    return info ? webgl?.getParameter(info.UNMASKED_RENDERER_WEBGL) as string : undefined
  })
  const gpu = {
    canvasRenderer,
    devices: gpuInfo.gpu.devices.map(({ vendorId, deviceId, deviceString, driverVendor, driverVersion }) =>
      ({ vendorId, deviceId, deviceString, driverVendor, driverVersion })),
    webgl: gpuInfo.gpu.featureStatus?.webgl,
    gpuCompositing: gpuInfo.gpu.featureStatus?.gpu_compositing,
    rasterization: gpuInfo.gpu.featureStatus?.rasterization,
  }
  if (process.env.WF_STUDIO_BENCH_GPU === 'metal') {
    expect(gpu.canvasRenderer).toContain('Metal')
    expect(gpu.devices[0]?.driverVendor).toBe('Apple')
    expect(gpu.gpuCompositing).toBe('enabled')
    expect(gpu.rasterization).toBe('enabled')
    expect(processMemoryBefore?.some((entry) => entry.type === 'GPU' && !!entry.rssBytes)).toBe(true)
  }
  await cdp.send('Performance.enable')
  const before = Object.fromEntries((await cdp.send('Performance.getMetrics')).metrics.map(({ name, value }) => [name, value]))
  if (recordingMode && recordingMode !== 'off') await recording.getByRole('button', { name: 'Record viewport' }).click()
  const stopCompositor = compositorTrace ? await startCompositorTrace(cdp) : undefined
  const firstDelta = deltas
  const firstMovementUpdates = compactMovementUpdates
  const initialPayloadBytes = receivedPayloadBytes
  const window = await page.evaluate((durationMs) => new Promise<{ timestampsMs: number[]; elapsedMs: number }>((resolve) => {
    const timestampsMs: number[] = []
    const started = performance.now()
    function observe(timestamp: number) {
      if (timestampsMs.length < 2048) timestampsMs.push(timestamp)
      if (timestamp - started >= durationMs) resolve({ timestampsMs, elapsedMs: timestamp - started })
      else requestAnimationFrame(observe)
    }
    requestAnimationFrame(observe)
  }), recordingMode === 'off' || recordingMode === 'on' ? 3000 : 5000)
  const after = Object.fromEntries((await cdp.send('Performance.getMetrics')).metrics.map(({ name, value }) => [name, value]))
  const traced = await stopCompositor?.()
  const processMemoryAfter = await browserProcessMemory(gpuSession)
  await gpuSession.detach()
  await cdp.detach()
  const movingDeltas = deltas - firstDelta
  const compactMoves = compactMovementUpdates - firstMovementUpdates
  const windowPayloadBytes = receivedPayloadBytes - initialPayloadBytes
  expect(window.timestampsMs.length).toBeGreaterThan(10)
  expect(movingDeltas).toBeGreaterThan(3)
  if (wide) {
    expect(new URL(currentSocket!.url()).searchParams.get('motion')).toBe('1')
    expect(compactMoves).toBe(10_000 * movingDeltas)
  }
  expect(windowPayloadBytes).toBeGreaterThan(0)
  expect(after.JSHeapUsedSize).toBeGreaterThan(0)
  let recordingResult: object | undefined
  if (recordingMode && recordingMode !== 'off') {
    if (recordingMode === 'saturation') {
      await expect(recording.getByText('Recording reached its storage limit.')).toBeVisible({ timeout: 10_000 })
      await expect(recording.getByRole('button', { name: 'Record viewport' })).toBeEnabled()
    } else {
      await recording.getByRole('button', { name: 'Stop recording' }).click()
    }
    const pending = page.waitForEvent('download')
    await recording.getByRole('button', { name: 'Export recording' }).click()
    const file = await (await pending).path()
    expect(file).toBeTruthy()
    const raw = await readFile(file!, 'utf8')
    const artifact = JSON.parse(raw)
    expect(createHash('sha256').update(artifact.data).digest('hex')).toBe(artifact.digest)
    const archive = JSON.parse(artifact.data)
    const first = archive.entries[0].frame
    const recordedDeltas = archive.entries.filter((entry: { frame: { type: string } }) => entry.frame.type === 'delta').length
    expect(first.snapshot.entities).toHaveLength(snapshotEntities)
    expect(archive.instanceId).toBe(first.snapshot.instanceId)
    expect(recordedDeltas).toBeGreaterThan(3)
    expect(archive.telemetry.some((sample: { kind: string }) => sample.kind === 'metrics')).toBe(true)
    recordingResult = { recordedDeltas, recordedEntities: first.snapshot.entities.length,
      telemetrySamples: archive.telemetry.length, exportBytes: encoder.encode(raw).byteLength }
    const output = process.env.WF_STUDIO_BROWSER_REPORT
    if (output) await writeFile(output + '.recording.json', raw)
  }
  let renderer: unknown
  if (process.env.WF_STUDIO_PROFILE_BROWSER === '1') {
    await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
    await page.getByText('Browser rendering', { exact: true }).click()
    await page.getByRole('button', { name: 'Measure browser rendering' }).click()
    const forcedTaskFloor = process.env.WF_STUDIO_BENCH_LONG_TASK_PROBE === '1'
      ? await page.evaluate(() => new Promise<number>((resolve) => {
        setTimeout(() => {
          const start = performance.now()
          while (performance.now() - start < 80) { /* Bounded test task executed on the browser main thread. */ }
          resolve(Math.floor(performance.now() - start))
        }, 0)
      })) : undefined
    const exportMetrics = page.getByRole('button', { name: 'Export browser metrics' })
    await expect(exportMetrics).toBeVisible({ timeout: 10_000 })
    const pending = page.waitForEvent('download')
    await exportMetrics.click()
    const reportFile = await (await pending).path()
    expect(reportFile).toBeTruthy()
    const metrics = JSON.parse(await readFile(reportFile!, 'utf8'))
    expect(metrics.renderSubmissions).toBeGreaterThan(3)
    expect(metrics.paintCpuP95Ms).toBeGreaterThan(0)
    expect(metrics.mainThreadLongTasks?.count).toBeGreaterThanOrEqual(0)
    expect(metrics.mainThreadLongTasks?.totalMs).toBeGreaterThanOrEqual(metrics.mainThreadLongTasks?.maxMs)
    if (forcedTaskFloor !== undefined) {
      expect(metrics.mainThreadLongTasks.count).toBeGreaterThan(0)
      expect(metrics.mainThreadLongTasks.maxMs).toBeGreaterThanOrEqual(forcedTaskFloor)
    }
    expect(metrics.browserFrameCallbacks).toBeGreaterThan(metrics.renderSubmissions)
    if (wide) expect(metrics.maxVisibleEntities).toBe(10_000)
    else expect(metrics.maxVisibleEntities).toBeGreaterThan(expanded ? 999 : 0)
    expect(metrics.maxVisibleEntities).toBeLessThanOrEqual(snapshotEntities)
    renderer = metrics
  }
  expect(currentSocket).toBeDefined()
  const report = {
    schemaVersion: 'v1', browser: browser.version(), worldEntities: totalEntities, snapshotEntities,
    movingDeltas, compactMoves, sampledViewport: new URL(currentSocket!.url()).searchParams.get('bounds'),
    websocket: { snapshotPayloadBytes, windowPayloadBytes, payloadBytesPerSecond: windowPayloadBytes * 1000 / window.elapsedMs },
    frameCadence: window, heap: { beforeBytes: before.JSHeapUsedSize, afterBytes: after.JSHeapUsedSize },
    mainThread: { taskSeconds: after.TaskDuration - before.TaskDuration, layoutSeconds: after.LayoutDuration - before.LayoutDuration },
    renderer, compositor: traced?.stages, presentation: traced?.presentation, gpu,
    processMemory: { before: processMemoryBefore, after: processMemoryAfter },
    recordingMode, recording: recordingResult,
  }
  const json = JSON.stringify(report, null, 2)
  const output = testInfo.outputPath('browser-baseline.json')
  await writeFile(output, json)
  const reportPath = process.env.WF_STUDIO_BROWSER_REPORT
  if (reportPath) await writeFile(reportPath, json)
  console.log(JSON.stringify({ worldEntities: totalEntities, snapshotEntities, movingDeltas: report.movingDeltas,
    callbacks: window.timestampsMs.length, heapBytes: report.heap.afterBytes }))
})

test('aggregates a real wide viewport when zoomed out and restores individual rendering on zoom in', async ({ page }) => {
  test.skip(process.env.WF_STUDIO_BENCH_OVERVIEW !== '1' || !wide || worldEntities !== 10_000,
    'Requires the seeded ten-thousand-entity wide viewport benchmark.')
  await page.goto('/#/world')
  const canvas = page.locator('canvas[aria-label="Live world map"]')
  await expect(canvas).toBeVisible()
  await page.getByLabel('Viewport entity limit').selectOption('wide')
  await expect(page.getByRole('heading', { name: 'VIEWPORT ENTITIES 10000' })).toBeVisible()
  const center = (await canvas.boundingBox())!
  await page.mouse.move(center.x + center.width / 2, center.y + center.height / 2)
  const zoom = Math.log(1.75) / 0.0013
  await page.mouse.wheel(0, zoom)
  await expect(canvas).toHaveAttribute('data-render-mode', 'overview')
  const hint = page.getByText('Viewport density · Click the map to zoom in', { exact: true })
  await expect(hint).toBeVisible()
  await expect(canvas).toHaveAttribute('aria-description', 'Density overview of the observed viewport. Click to zoom in.')
  if (process.env.WF_STUDIO_OVERVIEW_REPORT) {
    await page.getByRole('region', { name: 'World Explorer' }).screenshot({ path: process.env.WF_STUDIO_OVERVIEW_REPORT + '.png' })
  }
  await expect(page.getByRole('heading', { name: 'VIEWPORT ENTITIES 10000' })).toBeVisible()

  await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
  await page.getByText('Browser rendering', { exact: true }).click()
  await page.getByRole('button', { name: 'Measure browser rendering' }).click()
  const exportMetrics = page.getByRole('button', { name: 'Export browser metrics' })
  await expect(exportMetrics).toBeVisible({ timeout: 10_000 })
  const downloaded = page.waitForEvent('download')
  await exportMetrics.click()
  const artifact = await (await downloaded).path()
  const metrics = JSON.parse(await readFile(artifact!, 'utf8'))
  expect(metrics.renderSubmissions).toBeGreaterThan(3)
  expect(metrics.maxVisibleEntities).toBeLessThanOrEqual(1)
  if (process.env.WF_STUDIO_OVERVIEW_REPORT) {
    await writeFile(process.env.WF_STUDIO_OVERVIEW_REPORT, JSON.stringify(metrics, null, 2))
  }
  const overview = (await canvas.boundingBox())!
  await page.mouse.click(overview.x + overview.width / 2, overview.y + overview.height / 2)
  await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
  await expect(hint).toBeHidden()
  await expect(page.getByRole('heading', { name: 'VIEWPORT ENTITIES 10000' })).toBeVisible()
})

test('imports a bounded wfctl recording from the same real Runtime', async ({ page }, testInfo) => {
  test.skip(wide || worldEntities !== 1000, 'Requires the local striped Runtime recording fixture.')
  test.setTimeout(60_000)
  const capture = await execute('web/studio/.build/wfctl', [
    'recordings', 'capture', '-runtime', 'http://127.0.0.1:8110',
    '-world', 'bench-world', '-space', 'bench-space', '-bounds', '0,0,32,16',
    '-frames', '4', '-interval', '250ms',
  ], { cwd: '../..', timeout: 10_000 })
  const path = testInfo.outputPath('cli-recording.json')
  await writeFile(path, capture.stdout)
  const inspection = await execute('web/studio/.build/wfctl', ['recordings', 'inspect', '-file', path],
    { cwd: '../..', timeout: 10_000 })
  expect(JSON.parse(inspection.stdout)).toMatchObject({ worldId: 'bench-world', spaceId: 'bench-space',
    integrity: 'verified', snapshots: 1, deltas: 3 })
  const frames = JSON.parse(JSON.parse(capture.stdout).data).entries.map((entry: { frame: unknown }) => entry.frame)
  expect(frames[0].snapshot.entities.find((item: { id: string }) => item.id === '1')).toBeDefined()
  expect(frames[3].delta.upsert.find((item: { id: string }) => item.id === '1').position.Y)
    .toBeGreaterThan(frames[0].snapshot.entities.find((item: { id: string }) => item.id === '1').position.Y)
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  const replay = page.getByRole('region', { name: 'Observation Replay' })
  await replay.locator('input[type=file]').setInputFiles(path)
  await expect(replay.getByText(/Integrity verified/)).toBeVisible()
  await expect(replay.getByText('4 recorded frames', { exact: true })).toBeVisible()
  await replay.getByLabel('Recorded entity').selectOption('1')
  await replay.getByLabel('Replay position').fill('3')
  await expect(replay.getByText(/Authority bench-cell · Epoch/)).toBeVisible()
})

test('submits visible live entities in indexed WebGL batches', async ({ page }, testInfo) => {
  test.skip(process.env.WF_STUDIO_BENCH_BATCHES !== '1' || !wide || worldEntities !== 100_000,
    'Requires the clustered wide viewport fixture and the graphics submission probe.')
  await positionViewport(page)
  const map = page.locator('canvas[aria-label="Live world map"]')
  await expect(map).toHaveAttribute('data-render-mode', 'detail')
  await expect(page.getByRole('heading', { name: 'VIEWPORT ENTITIES 10000' })).toBeVisible()
  const labelToggle = page.getByRole('checkbox', { name: 'Entity labels', exact: true })
  await labelToggle.check()
  await expect(map).toHaveAttribute('data-entity-labels', '1')
  await map.press('Escape')
  await expect(map).not.toHaveAttribute('data-entity-labels', /.*/)
  await labelToggle.uncheck()
  const selectedDetailIDs = new Set<string>()
  page.on('request', (request) => {
    const match = new URL(request.url()).pathname.match(/^\/studio\/v1\/entity\/(\d+)$/)
    if (match) selectedDetailIDs.add(match[1])
  })
  const primary = await page.evaluate(() => navigator.platform.includes('Mac') ? 'Meta' : 'Control')
  await map.press(primary + '+a')
  const selection = page.getByText('512 selected', { exact: true })
  await expect(selection).toBeVisible()
  const selected = Number.parseInt((await selection.textContent())!, 10)
  await expect.poll(() => selectedDetailIDs.size).toBe(1)
  await map.press('Escape')
  await expect(selection).toHaveCount(0)
  await page.getByLabel('Authority rings', { exact: true }).uncheck()
  await page.getByLabel('Chunk grid', { exact: true }).uncheck()
  await page.getByLabel('Cell boundaries', { exact: true }).uncheck()

  async function sample() {
    return map.evaluate(async (canvas: HTMLCanvasElement) => {
      const gl = canvas.getContext('webgl2') ?? canvas.getContext('webgl')
      if (!gl) throw new Error('The live map has no WebGL context.')
      const rendererInfo = gl.getExtension('WEBGL_debug_renderer_info')
      const renderer = rendererInfo ? String(gl.getParameter(rendererInfo.UNMASKED_RENDERER_WEBGL)) : ''
      const draws: number[] = []
      const draw = gl.drawElements
      gl.drawElements = function (mode, count, type, offset) {
        draw.call(gl, mode, count, type, offset)
        if (mode === gl.TRIANGLES && draws.length < 4096) draws.push(count)
      }
      try {
        await new Promise((resolve) => setTimeout(resolve, 1250))
        return { renderer, draws, largest: draws.reduce((biggest, size) => Math.max(biggest, size), 0) }
      } finally {
        gl.drawElements = draw
      }
    })
  }

  const visible = await sample()
  await page.getByLabel('Entities', { exact: true }).uncheck()
  const hidden = await sample()
  expect(visible.draws.length).toBeGreaterThan(1)
  expect(hidden.draws.length).toBeGreaterThan(1)
  expect(visible.largest).toBeGreaterThanOrEqual(60_000)
  expect(hidden.largest).toBeLessThan(visible.largest / 4)
  if (process.env.WF_STUDIO_BENCH_GPU === 'metal') expect(visible.renderer).toContain('Metal')
  const json = JSON.stringify({ entities: 10_000, selection: { selected, distinctDetailEntities: selectedDetailIDs.size }, visible, hidden })
  expect(selectedDetailIDs.size).toBe(1)
  await writeFile(testInfo.outputPath('webgl-submissions.json'), json)
  console.log(json)
})
