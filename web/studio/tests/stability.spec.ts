import { createHash } from 'node:crypto'
import { closeSync, openSync, writeSync } from 'node:fs'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { expect, test, type CDPSession, type WebSocketRoute } from '@playwright/test'

const seconds = Number(process.env.WF_STUDIO_BROWSER_STABILITY_SECONDS ?? '600')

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

test('reconnects, records and releases the live map repeatedly in one Chromium tab', async ({ page, context, browser }, testInfo) => {
  expect(Number.isInteger(seconds) && seconds >= 15 && seconds <= 1800).toBe(true)
  test.setTimeout((seconds + 90) * 1000)
  const heapOutput = process.env.WF_STUDIO_BROWSER_HEAP_DIR
  if (heapOutput) {
    expect(seconds, 'Heap comparison needs at least 240 seconds.').toBeGreaterThanOrEqual(240)
    await mkdir(heapOutput, { recursive: true })
  }

  const open = new Map<WebSocketRoute, { upstream: WebSocketRoute; hasBaseline: boolean }>()
  let observedSnapshots = 0
  let observedDeltas = 0
  let reconnects = 0
  const browserErrors: { message: string; elapsedMs: number }[] = []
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

  await page.goto('/')
  const cdp = await context.newCDPSession(page)
  const worldless = page.getByRole('heading', { name: 'No active world' })
  const connected = page.getByRole('status').getByText('Live connection')
  const canvas = page.locator('canvas[aria-label="Live world map"]')
  const replay = page.getByRole('region', { name: 'Observation Replay' })
  await expect(worldless).toBeVisible()

  start = performance.now()
  const samples: object[] = []
  let saturatedRecordingFrames: number | undefined
  const runUntil = start + seconds * 1000
  let earlyHeap = false
  let lateHeap = false
  try {
    do {
      const loadingAt = performance.now()
      await page.getByRole('button', { name: 'Load scenario' }).click()
      await expect(connected).toBeVisible({ timeout: 12_000 })
      await expect(canvas).toHaveCount(1, { timeout: 12_000 })
      const startupMs = Math.round(performance.now() - loadingAt)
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
      await cdp.send('HeapProfiler.collectGarbage')
      const { usedSize } = await cdp.send('Runtime.getHeapUsage')
      const { documents, nodes, jsEventListeners } = await cdp.send('Memory.getDOMCounters')
      samples.push({ elapsedMs: Math.round(performance.now() - start), heapUsedBytes: usedSize, documents, nodes,
        jsEventListeners, openWebSockets: open.size, canvases: await canvas.count(),
        startupMs, reconnectMs, recordFrames: recorded.entries.length, observedSnapshots, observedDeltas, reconnects })
      if (heapOutput && !earlyHeap && performance.now() - start >= 90_000) {
        await writeHeapSnapshot(cdp, join(heapOutput, 'early.heapsnapshot'))
        earlyHeap = true
      }
      if (heapOutput && !lateHeap && performance.now() >= runUntil - 15_000) {
        await writeHeapSnapshot(cdp, join(heapOutput, 'late.heapsnapshot'))
        lateHeap = true
      }
    } while (performance.now() < runUntil || samples.length < 2)

  } finally {
    const report = {
      schemaVersion: 'v1', browser: browser.version(), requestedSeconds: seconds,
      elapsedMs: Math.round(performance.now() - start), saturatedRecordingFrames, samples, browserErrors, socketEvents,
    }
    const json = JSON.stringify(report, null, 2)
    await writeFile(testInfo.outputPath('browser-stability.json'), json)
    if (process.env.WF_STUDIO_BROWSER_STABILITY_REPORT) {
      await writeFile(process.env.WF_STUDIO_BROWSER_STABILITY_REPORT, json)
    }
    await cdp.detach()
  }
  console.log(JSON.stringify({ cycles: samples.length, first: samples[0], last: samples.at(-1) }))
})
