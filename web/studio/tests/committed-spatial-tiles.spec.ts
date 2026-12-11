import { loadavg } from 'node:os'
import { writeFile } from 'node:fs/promises'
import { expect, test } from '@playwright/test'
import { chunkPopulationPageSchema, metricsSchema, spatialTileSchema } from '../src/protocol'
import { watchTiles } from '../src/spatialTileStream'

test('shows committed world tiles and preserves counts across a real Worker outage', async ({ page, request }, info) => {
  test.setTimeout(60_000)
  await page.goto('/#/world')
  await expect(page.locator('.connection-status')).toHaveText('Live connection', { timeout: 15_000 })
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const population = explorer.getByText('World population', { exact: true })
  const failover = process.env.WF_STUDIO_COMMITTED_TILES_PROVIDER_FAILOVER === '1'
  const eastTimers = failover ? '0' : '1'
  const timerHotspots = explorer.getByRole('button', { name: 'Timer hotspots', exact: true })
  const map = explorer.getByLabel('Live world map')
  const timerPanel = explorer.getByRole('complementary', { name: 'Runtime timer hotspots' })
  const expectTimerHotspots = async () => {
    await expect(timerPanel.getByRole('status')).toHaveText(eastTimers + ' committed pending timers')
    if (failover) await expect(map).not.toHaveAttribute('data-timer-hotspot-cells', /.+/)
    else await expect(map).toHaveAttribute('data-timer-hotspot-cells', 'east')
  }
  await population.click()
  await expect(explorer.getByTestId('world-population')).toHaveText('1')
  await expect(explorer.getByRole('table', { name: 'Runtime Cell populations' }).getByRole('row', { name: 'east 1 1 ' + eastTimers, exact: true })).toBeVisible()
  await expect(explorer.getByRole('table', { name: 'Runtime Cell populations' }).getByRole('row', { name: 'west 0 0 0', exact: true })).toBeVisible()
  await expect(explorer.getByRole('table', { name: 'Runtime Worker populations' }).getByRole('row', { name: 'east 1 1', exact: true })).toBeVisible()
  await expect(explorer.getByRole('table', { name: 'Runtime Worker populations' }).getByRole('row', { name: 'west 0 0', exact: true })).toBeVisible()
  await population.click()
  await timerHotspots.click()
  await expectTimerHotspots()
  const lagButton = explorer.getByRole('button', { name: 'Worker tick lag', exact: true })
  const lagPanel = explorer.getByRole('complementary', { name: 'Worker tick lag' })
  const lagSamples = new Map<string, number>()
  page.on('response', async (response) => {
    if (!response.ok() || new URL(response.url()).pathname !== '/studio/v1/diagnostics/report') return
    const data = await response.json().catch(() => undefined)
    for (const metric of data?.metrics ?? []) {
      if (metric.source === 'meshnode.worker' && metric.name === 'tick.latest.lag' && metric.unit === 'second' && lagSamples.size < 32) {
        lagSamples.set(metric.scope + '/' + metric.sampledAt, Number(metric.value))
      }
    }
  })
  await lagButton.click()
  const lagRow = (worker: string) => lagPanel.locator('li[data-worker="' + worker + '"]')
  await expect(map).toHaveAttribute('data-worker-tick-lag-cells', /^(east,west|west,east)$/)
  for (const worker of ['east', 'west']) {
    await expect.poll(async () => {
      const sample = await lagRow(worker).evaluate((row) => ({
        timestamp: row.querySelector('time')?.dateTime,
        seconds: Number(row.querySelector<HTMLElement>('[data-tick-lag-seconds]')?.dataset.tickLagSeconds),
      }))
      return lagSamples.get(worker + '/' + sample.timestamp) === sample.seconds
    }).toBe(true)
  }
  const chunkLayer = page.getByRole('checkbox', { name: 'Chunk density', exact: true })
  const received = page.waitForResponse((response) =>
    new URL(response.url()).pathname === '/studio/v1/spatial/chunks' && response.ok())
  await chunkLayer.check()
  const response = await received
  const chunkPage = chunkPopulationPageSchema.parse(await response.json())
  const otherInstance = new URL(response.url())
  otherInstance.searchParams.set('instance', 'unrelated-runtime')
  expect((await request.get(otherInstance.href)).status()).toBe(404)
  expect(chunkPage.storageCluster).toMatch(/^[1-9]\d*$/)
  expect(chunkPage.storageRevision).toMatch(/^[1-9]\d*$/)
  const occupiedChunks = chunkPage.chunks.filter((chunk) => chunk.logicalCount !== '0')
  expect(occupiedChunks).toEqual([{ x: '1', y: '0', bounds: { Min: { X: 8, Y: 0 }, Max: { X: 16, Y: 8 } }, logicalCount: '1' }])
  const chunkLegend = explorer.getByRole('status').filter({ hasText: 'Committed Chunk density' })
  await expect(chunkLegend).toContainText(chunkPage.chunks.length + ' Chunks')
  await expect(map).toHaveAttribute('data-runtime-chunk-density', String(chunkPage.chunks.length))
  await page.screenshot({ path: info.outputPath('committed-chunk-density.png') })
  await writeFile(info.outputPath('committed-chunk-before.json'), JSON.stringify(chunkPage, null, 2) + '\n')
  await chunkLayer.uncheck()
  await expect(map).not.toHaveAttribute('data-runtime-chunk-density', /.+/)
  const aggregate = explorer.getByRole('status').filter({ hasText: /Committed Space/ })
  await explorer.getByRole('button', { name: 'Auto LOD' }).click()
  await expect(aggregate).toContainText(/256 tiles · 1 entit/)
  await expect(page.locator('.statusbar')).toContainText('Committed 1')
  await expect(aggregate).toContainText('Provider west')
  const movers = explorer.getByRole('button', { name: 'Mover density', exact: true })
  const tileCapabilities = await (await request.get('/studio/v1/capabilities')).json()
  expect(tileCapabilities.queries).toContain('committed-spatial-tile-movers')
  const moverQuery = new URLSearchParams({
    instance: tileCapabilities.instanceId, world: tileCapabilities.worldId, space: tileCapabilities.spaces[0].id,
    view: 'committed', population: 'committed-movers',
  })
  const moverResponse = await request.get('/studio/v1/spatial/tiles?' + moverQuery)
  await expect(moverResponse).toBeOK()
  const committedMovers = spatialTileSchema.parse(await moverResponse.json())
  expect(committedMovers.population).toBe('committed-movers')
  await movers.click()
  const moverCount = BigInt(committedMovers.logicalCount).toLocaleString()
  await expect(explorer.getByRole('status').filter({ hasText: 'Committed mover density' })).toContainText('· ' + moverCount + ' mover')
  await expect(page.locator('.statusbar')).toContainText('Committed movers ' + moverCount)
  await expect(explorer.getByText('Tile window authority distribution', { exact: true })).toHaveCount(0)
  await expect(explorer.getByText('Tile window pending timers', { exact: true })).toHaveCount(0)
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  const moverReplay = page.getByRole('region', { name: 'Observation Replay' })
  await moverReplay.getByRole('button', { name: 'Record aggregates' }).click()
  await expect(moverReplay.getByText(/^[2-9] recorded frames$/)).toBeVisible()
  await moverReplay.getByRole('button', { name: 'Stop recording' }).click()
  await moverReplay.getByRole('slider', { name: 'Replay position' }).press('End')
  await expect(moverReplay.getByTestId('recorded-tile-coverage')).toContainText('Committed movers: ' + moverCount)
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  await movers.click()
  await expect(aggregate).toContainText('Provider west')
  if (!failover) {
    const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
    const entity = process.env.WF_STUDIO_COMMITTED_TILES_ENTITY!
    await inspector.getByLabel('Entity ID', { exact: true }).fill(entity)
    await inspector.getByRole('button', { name: 'Find', exact: true }).click()
    await expect(inspector.getByTestId('authority-cell')).toHaveText('east')
    await expect(inspector.getByTestId('authority-epoch')).toHaveText('2')
    await inspector.getByText('Command receipt', { exact: true }).click()
    await inspector.getByLabel('Command ID').fill(process.env.WF_STUDIO_COMMITTED_TILES_COMMAND!)
    await inspector.getByRole('button', { name: 'Inspect', exact: true }).click()
    await expect(inspector.getByTestId('receipt-event-id')).toHaveText(process.env.WF_STUDIO_COMMITTED_TILES_RECEIPT!)
    await expect(map).toHaveAttribute('data-render-mode', 'aggregate')
  }
  await aggregate.getByText('Committed authority distribution', { exact: true }).click()
  const authorities = aggregate.locator('dl[aria-label="Committed authority counts"]')
  await expect(authorities.locator('dt')).toHaveText(['east'])
  await expect(authorities.locator('dd')).toHaveText(['1'])
  const regional = aggregate.getByText('Tile window authority distribution', { exact: true })
  const groupedResponse = page.waitForResponse((response) => {
    const url = new URL(response.url())
    return url.pathname === '/studio/v1/spatial/tiles' && url.searchParams.get('group') === 'region-authority' && response.ok()
  })
  await regional.click()
  const groupedBody = spatialTileSchema.parse(await (await groupedResponse).json())
  expect(groupedBody.authorityCountsScope).toBe('tile-window')
  expect(groupedBody.authorityCounts).toEqual([{ nodeId: 'east', count: '1' }])
  expect(groupedBody.spatialWorkerCounts?.workers).toEqual([{ nodeId: 'east', count: '1' }])
  const regionalCounts = aggregate.locator('dl[aria-label="Tile window authority counts"]')
  await expect(regionalCounts.locator('dt')).toHaveText(['east'])
  await expect(regionalCounts.locator('dd')).toHaveText(['1'])
  const workerRows = aggregate.locator('dl[aria-label="Tile window spatial Worker counts"]')
  await expect(workerRows.locator('dt')).toHaveText(['east'])
  await expect(workerRows.locator('dd')).toHaveText(['1'])
  await regional.click()
  const regionalTimers = aggregate.getByText('Tile window pending timers', { exact: true })
  await regionalTimers.click()
  await expect(aggregate.getByTestId('regional-persistent-timers')).toHaveText(eastTimers + ' pending committed timers in these tiles')
  await regionalTimers.click()
  const classification = aggregate.getByText('Entity type distribution', { exact: true })
  await classification.click()
  const kinds = aggregate.locator('dl[aria-label="Entity type counts"]')
  await expect(kinds.locator('dt')).toHaveText(['committed-tiles-subject', 'provider-failover', 'unpopulated', 'Other types'])
  const expected = failover ? ['0', '1', '0', '0'] : ['1', '0', '0', '0']
  await expect(kinds.locator('dd')).toHaveText(expected)
  const selectedKind = failover ? 'provider-failover' : 'committed-tiles-subject'
  await kinds.getByRole('button', { name: 'unpopulated', exact: true }).click()
  const emptyType = explorer.getByRole('status').filter({ hasText: /Committed unpopulated aggregates/ })
  await expect(emptyType).toContainText('256 tiles · 0 entities')
  await expect(explorer.getByLabel('Live world map')).toHaveAttribute('data-render-mode', 'aggregate')
  await explorer.getByRole('button', { name: 'Clear entity type filter' }).click()
  await expect(explorer.getByLabel('Live world map')).toBeFocused()
  await expect(aggregate).toContainText('Provider west')
  await aggregate.getByText('Committed authority distribution', { exact: true }).click()
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  const replay = page.getByRole('region', { name: 'Observation Replay' })
  await replay.getByRole('button', { name: 'Record aggregates' }).click()
  await expect(replay.getByText(/^[2-9] recorded frames$/)).toBeVisible()
  await authorities.getByRole('button', { name: 'east', exact: true }).click()
  const scoped = explorer.getByRole('status').filter({ hasText: /Committed authority east/ })
  await expect(scoped).toContainText(/256 tiles · 1 entity/)
  await expect(explorer.getByLabel('Live world map')).toBeFocused()
  await expect(page.locator('.statusbar')).toContainText('Authority east 1')
  await expect(explorer.getByRole('button', { name: 'Local detail', exact: true })).toHaveCount(0)
  await replay.getByRole('button', { name: 'Stop recording' }).click()
  const download = page.waitForEvent('download')
  await replay.getByRole('button', { name: 'Export recording' }).click()
  const artifact = info.outputPath('authority-observation.json')
  await (await download).saveAs(artifact)
  await replay.getByRole('slider', { name: 'Replay position' }).press('End')
  await expect(replay.getByTestId('recorded-tile-coverage')).toContainText('Authority east total: 1 logical entities')
  await explorer.getByRole('button', { name: 'Clear authority filter', exact: true }).click()
  await expect(aggregate).toContainText('Provider west')
  await aggregate.getByText('Committed authority distribution', { exact: true }).click()
  await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
  const metrics = page.getByRole('table', { name: 'Runtime metric samples' })
  const committedIndex = metrics.getByRole('row').filter({ has: page.getByRole('cell', { name: 'spatial.committed.tiles.active', exact: true }) })
    .filter({ has: page.getByRole('cell', { name: 'west', exact: true }) })
  await expect(committedIndex.getByRole('cell')).toHaveText([
    'spatial.committed.tiles.active', 'west', '5', 'tile', 'gauge', 'authority.committed_tiles', /./,
  ])
  const easternPublication = metrics.getByRole('row').filter({ has: page.getByRole('cell', { name: 'spatial.tiles.active', exact: true }) })
    .filter({ has: page.getByRole('cell', { name: 'east', exact: true }) })
  await expect(easternPublication.getByRole('cell')).toHaveText([
    'spatial.tiles.active', 'east', '5', 'tile', 'gauge', 'meshnode.worker', /./,
  ])
  await page.screenshot({ path: info.outputPath('spatial-tile-profiler.png') })
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  const sampled = await page.locator('.statusbar time').textContent()
  expect(sampled).toBeTruthy()
  await aggregate.getByText('Aggregate sample', { exact: true }).click()
  const sampleDetails = aggregate.locator('dl[aria-label="Aggregate sample details"]')
  await expect(sampleDetails).toContainText('Exact · one committed storage revision')
  await expect(sampleDetails).toContainText('Complete sources')
  await expect(sampleDetails.locator('dd').filter({ hasText: /^1 logical entity$/ })).toHaveCount(2)
  const health = aggregate.getByText('Cluster health', { exact: true })
  await health.click()
  const nodes = aggregate.locator('dl[aria-label="Runtime node health"]')
  const state = (worker: string) => nodes.locator('div').filter({ has: page.locator('dt').filter({ hasText: new RegExp('^' + worker + '$') }) }).locator('dd')
  await expect(state('west')).toHaveText('Ready')
  await expect(state('east')).toHaveText('Ready')
  const stopped = await request.post(process.env.WF_STUDIO_COMMITTED_TILES_OUTAGE!)
  expect(stopped.status()).toBe(204)
  await expect(page.locator('.connection-status')).toHaveText('Disconnected')
  await expect(page.locator('.statusbar time')).not.toHaveText(sampled!)
  await expect(aggregate).toContainText(/256 tiles · 1 entit/)
  await expect(aggregate).toContainText(failover ? 'Provider east' : 'Provider west')
  const after = await request.get(response.url())
  await expect(after).toBeOK()
  const afterChunks = chunkPopulationPageSchema.parse(await after.json())
  expect(afterChunks.storageCluster).toBe(chunkPage.storageCluster)
  expect(BigInt(afterChunks.storageRevision!)).toBeGreaterThanOrEqual(BigInt(chunkPage.storageRevision!))
  expect(afterChunks.chunks).toEqual(chunkPage.chunks)
  await writeFile(info.outputPath('committed-chunk-after.json'), JSON.stringify(afterChunks, null, 2) + '\n')
  await expect(aggregate.getByText(/Partial health sample/)).toBeVisible()
  await expect(sampleDetails).toContainText('Exact · one committed storage revision')
  await expect(sampleDetails).toContainText('Complete sources')
  await expect(sampleDetails).toContainText('Current sample')
  await expect(state(failover ? 'west' : 'east')).toHaveText('Unreachable')
  await expect(lagRow(failover ? 'west' : 'east')).toContainText('Sample unavailable')
  await expect(map).toHaveAttribute('data-worker-tick-lag-cells', failover ? 'east' : 'west')
  await expect(map).toHaveAttribute('data-missing-worker-lag-cells', failover ? 'west' : 'east')
  await population.click()
  await expect(explorer.getByTestId('world-population')).toHaveText('1')
  await expect(explorer.getByRole('table', { name: 'Runtime Cell populations' }).getByRole('row', { name: 'east 1 1 ' + eastTimers, exact: true })).toBeVisible()
  await expect(explorer.getByRole('table', { name: 'Runtime Cell populations' }).getByRole('row', { name: 'west 0 0 0', exact: true })).toBeVisible()
  await expect(explorer.getByRole('table', { name: 'Runtime Worker populations' }).getByRole('row', { name: 'east 1 1' })).toBeVisible()
  await expect(explorer.getByRole('table', { name: 'Runtime Worker populations' }).getByRole('row', { name: 'west 0 0' })).toBeVisible()
  await population.press('Escape')
  await expect(population).toBeFocused()
  await expect(explorer.getByTestId('world-population')).toHaveCount(0)
  await expectTimerHotspots()
  await expect(state(failover ? 'east' : 'west')).toHaveText('Ready')
  await expect(authorities.locator('dt')).toHaveText(['east'])
  await expect(authorities.locator('dd')).toHaveText(['1'])
  await expect(page.locator('.statusbar')).toContainText('Committed 1')
  await classification.click()
  await expect(kinds.locator('dd')).toHaveText(expected)
  await kinds.getByRole('button', { name: selectedKind, exact: true }).click()
  const filtered = explorer.getByRole('status').filter({ hasText: 'Committed ' + selectedKind + ' aggregates' })
  await expect(filtered).toContainText(/256 tiles · 1 entity/)
  await expect(filtered).toContainText(failover ? 'Provider east' : 'Provider west')
  await expect(explorer.getByLabel('Live world map')).toHaveAttribute('data-render-mode', 'aggregate')
  await replay.getByRole('button', { name: 'Record aggregates' }).click()
  await expect(replay.getByText(/^[2-9] recorded frames$/)).toBeVisible()
  await replay.getByRole('button', { name: 'Stop recording' }).click()
  await replay.getByRole('slider', { name: 'Replay position' }).press('End')
  await expect(replay.getByTestId('recorded-tile-coverage')).toContainText(selectedKind + ' total: 1 logical entities')
  await page.screenshot({ path: info.outputPath(failover ? 'committed-provider-failover.png' : 'committed-count-with-worker-down.png') })
  await lagButton.click()
  await expect(lagPanel).toHaveCount(0)
  await expect(map).not.toHaveAttribute('data-worker-tick-lag-cells', /.+/)
  await expect(map).not.toHaveAttribute('data-missing-worker-lag-cells', /.+/)
})

test('observes the entire committed large Space without detailed entity traffic', async ({ page, context }, info) => {
  const total = Number(process.env.WF_STUDIO_COMMITTED_TILES_LARGE)
  test.skip(!Number.isSafeInteger(total) || total <= 0, 'Requires the opt-in persistent large Space fixture.')
  const cdp = await context.newCDPSession(page)
  await cdp.send('Network.enable')
  const requests = new Set<string>()
  let streamBytes = 0
  cdp.on('Network.requestWillBeSent', ({ requestId, request }) => {
    if (new URL(request.url).pathname === '/studio/v1/spatial/tiles/watch') requests.add(requestId)
  })
  cdp.on('Network.dataReceived', ({ requestId, dataLength }) => {
    if (requests.has(requestId)) streamBytes += dataLength
  })
  let activeDetails = 0
  let detailConnections = 0
  page.on('websocket', (socket) => {
    if (new URL(socket.url()).pathname !== '/studio/v1/stream') return
    activeDetails++
    detailConnections++
    socket.on('close', () => activeDetails--)
  })
  const initialStream = page.waitForResponse((response) => {
    const url = new URL(response.url())
    return url.pathname === '/studio/v1/spatial/tiles/watch' && response.ok() &&
      url.searchParams.get('width') === '16' && url.searchParams.get('height') === '16'
  })
  await page.goto('/#/world')
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  await expect(explorer.getByTitle('Runtime tick cadence')).toHaveText('Tick per Worker')
  const canvas = explorer.getByLabel('Live world map')
  await expect(canvas).toBeVisible()
  const autoLOD = explorer.getByRole('button', { name: 'Auto LOD' })
  if (await autoLOD.getAttribute('aria-pressed') !== 'true') await autoLOD.click()
  const stream = new URL((await initialStream).url())
  const aggregate = explorer.getByRole('status').filter({ hasText: /Committed Space/ })
  await expect(aggregate).toContainText('256 tiles · ' + total.toLocaleString('en-US') + ' entities')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await expect(page.locator('.connection-status')).toHaveText('Live connection')
  await expect.poll(() => activeDetails).toBe(0)
  const initialDetailConnections = detailConnections
  await expect.poll(() => streamBytes).toBeGreaterThan(0)
  const reply = await page.evaluate(async (path) => {
    const response = await fetch(path, { cache: 'no-store', signal: AbortSignal.timeout(5000) })
    if (!response.ok) throw new Error('Committed tile snapshot failed with HTTP ' + response.status)
    const bytes = await response.arrayBuffer()
    return { bytes: bytes.byteLength, body: JSON.parse(new TextDecoder().decode(bytes)) as unknown }
  }, '/studio/v1/spatial/tiles?' + stream.searchParams)
  const sample = spatialTileSchema.parse(reply.body)
  expect(sample.consistency).toBe('committed-authority')
  expect(sample.coverage).toBe('complete')
  expect(sample.storageClusterId).toBe(process.env.WF_STUDIO_COMMITTED_TILES_STORAGE)
  expect(BigInt(sample.revision)).toBeGreaterThanOrEqual(BigInt(process.env.WF_STUDIO_COMMITTED_TILES_MIN_REVISION!))
  expect(sample.worldBounds).toEqual({ Min: { X: -512_000, Y: -256_000 }, Max: { X: 512_000, Y: 256_000 } })
  expect(sample.tiles).toHaveLength(256)
  expect(Number(sample.logicalCount)).toBe(total)
  expect(sample.tiles.reduce((count, tile) => count + Number(tile.logicalCount), 0)).toBe(total)
  const expected = new Uint32Array(256)
  for (let lease = 0; lease < total; lease++) {
    const column = lease * 7 % 16
    const row = (Math.floor(lease / 16) * 5 + lease) % 16
    expected[row * 16 + column]++
  }
  for (const tile of sample.tiles) expect(Number(tile.logicalCount)).toBe(expected[tile.y * 16 + tile.x])
  await page.waitForTimeout(1200)
  expect(activeDetails).toBe(0)
  expect(detailConnections).toBe(initialDetailConnections)
  await page.screenshot({ path: info.outputPath('committed-large-world.png') })
  await writeFile(info.outputPath('committed-large-world.json'), JSON.stringify({
    total, tiles: sample.tiles.length, coverage: sample.coverage, revision: sample.revision,
    storageCluster: sample.storageClusterId, worldBounds: sample.worldBounds, snapshotBytes: reply.bytes, streamBytes, activeDetails, initialDetailConnections, detailConnections,
  }, null, 2))
  await cdp.detach()
})

test('samples sustained observation in two browsers on a durable Mesh', async ({ page, browser, request }, info) => {
  const seconds = Number(process.env.WF_STUDIO_DURABLE_AGGREGATE_STABILITY_SECONDS ?? 0)
  test.skip(seconds === 0, 'Requires the opt-in durable observation stability window.')
  expect(Number.isInteger(seconds) && seconds >= 60 && seconds <= 480).toBe(true)
  const paired = process.env.WF_STUDIO_DURABLE_AGGREGATE_PAIRED_BASELINE === '1'
  const workload = process.env.WF_STUDIO_DURABLE_AGGREGATE_OBSERVATION ?? 'navigation'
  expect(['navigation', 'aggregate-only', 'management-only']).toContain(workload)
  const targetKiB = Number(process.env.WF_STUDIO_DURABLE_AGGREGATE_TARGET_KIB ?? 256)
  expect([8, 256]).toContain(targetKiB)
  if (targetKiB === 8) expect(workload).toBe('aggregate-only')
  const navigationInput = process.env.WF_STUDIO_DURABLE_AGGREGATE_NAVIGATION_INPUT ?? 'wheel'
  expect(['wheel', 'keyboard']).toContain(navigationInput)
  const idleSeconds = paired ? seconds : 15
  test.setTimeout((seconds + idleSeconds + (paired ? idleSeconds : 0) + 100) * 1000)
  const total = Number(process.env.WF_STUDIO_COMMITTED_TILES_LARGE)
  expect([10_000, 100_000]).toContain(total)
  const origin = info.project.use.baseURL!
  const capabilityResponse = await request.get(origin + '/studio/v1/capabilities')
  await expect(capabilityResponse).toBeOK()
  const caps = await capabilityResponse.json()
  const worldScope = new URLSearchParams({ world: caps.worldId, space: caps.spaces[0].id })
  const studioScope = new URLSearchParams(worldScope)
  studioScope.set('instance', caps.instanceId)
  const workers = [process.env.WF_STUDIO_COMMITTED_TILES_WEST!, process.env.WF_STUDIO_COMMITTED_TILES_EAST!]
  expect(workers.every((url) => new URL(url).hostname === '127.0.0.1')).toBe(true)
  const names = [
    'tick.attempts', 'tick.failures', 'tick.latest.duration', 'tick.latest.lag',
    'runtime.process.cpu.total_seconds', 'runtime.process.memory.rss', 'runtime.go.goroutines',
  ]
  const read = async (endpoint: string, scope: URLSearchParams) => {
    const response = await request.get(endpoint + '/diagnostics?' + scope)
    await expect(response).toBeOK()
    return metricsSchema.parse(await response.json())
  }
  const sampleWorkers = (phase: string) => Promise.all(workers.map(async (url, index) => {
    const id = index === 0 ? 'west' : 'east'
    const metrics = await read(url + '/management/v1', worldScope)
    const values = names.map((name) => metrics.find((row) => row.name === name && row.scope === id))
    expect(values.slice(0, 2).every(Boolean)).toBe(true)
    expect(values.slice(4).every(Boolean)).toBe(true)
    return { phase, worker: id, recordedAt: new Date().toISOString(), hostLoadAverage: loadavg(),
      measurements: values.filter((row) => !!row) }
  }))
  const studioStreams = async () => {
    const metrics = await read(origin + '/studio/v1', studioScope)
    const metric = (name: string) => {
      const row = metrics.find((metric) => metric.name === name && metric.instanceId === caps.instanceId)
      return row ? Number(row.value) : undefined
    }
    return { tiles: metric('studio.observation.tiles.open'), details: metric('studio.observation.detail.open') }
  }

  const idleWindow = async (phase: string) => {
    const values = await sampleWorkers(phase + '-start')
    await new Promise((resolve) => setTimeout(resolve, idleSeconds * 1000))
    return values.concat(await sampleWorkers(phase + '-end'))
  }
  const baseline = await idleWindow('baseline')

  if (workload === 'management-only') {
    const lifetime = new AbortController()
    const query = new URLSearchParams(worldScope)
    const window = { level: 4, x: 0, y: 0, width: 16, height: 16 }
    for (const [key, value] of Object.entries(window)) query.set(key, String(value))
    query.set('view', 'committed')
    query.set('group', 'authority')
    const frameCounts = [0, 0]
    const sessions = [0, 0]
    const errors: unknown[] = []
    const clients = frameCounts.map(async (_, i) => {
      while (!lifetime.signal.aborted) {
        // Renew before Management's 90-second per-stream limit.
        const renewal = AbortSignal.timeout(75_000)
        const signal = AbortSignal.any([renewal, lifetime.signal])
        try {
          const response = await fetch(workers[0] + '/management/v1/spatial/tiles/watch?' + query, { signal })
          expect(response.status).toBe(200)
          sessions[i]++
          await watchTiles(response, window, (sample) => {
            expect(sample.coverage).toBe('complete')
            expect(sample.consistency).toBe('committed-authority')
            expect(sample.logicalCount).toBe(String(total))
            expect(sample.tiles).toHaveLength(256)
            expect(sample.storageClusterId).toBe(process.env.WF_STUDIO_COMMITTED_TILES_STORAGE)
            frameCounts[i]++
          })
        } catch (error) {
          if (!signal.aborted) {
            errors.push(error)
            return
          }
        }
      }
    })
    const samples = []
    try {
      await expect.poll(() => { expect(errors).toEqual([]); return Math.min(...frameCounts) }).toBeGreaterThan(0)
      samples.push(...await sampleWorkers('observation-start'))
      const stopAt = performance.now() + seconds * 1000
      while (performance.now() < stopAt) {
        expect(errors).toEqual([])
        const remaining = stopAt - performance.now()
        if (remaining > 0) await new Promise((resolve) => setTimeout(resolve, Math.min(5_000, remaining)))
        samples.push(...await sampleWorkers('observation'))
      }
      samples.push(...await sampleWorkers('observation-end'))
      expect(Math.min(...frameCounts)).toBeGreaterThan(1)
      expect(errors).toEqual([])
    } finally {
      lifetime.abort()
      await Promise.all(clients)
    }
    expect([undefined, 0]).toContain((await studioStreams()).tiles)
    expect([undefined, 0]).toContain((await studioStreams()).details)
    const recovery = paired ? await idleWindow('recovery') : undefined
    const report = { total, workload, seconds, idleSeconds, frameCounts, sessions,
      streamsAfter: await studioStreams(), baseline, samples, recovery }
    await writeFile(info.outputPath('durable-observation-stability.json'), JSON.stringify(report, null, 2) + '\n')
    return
  }

  const payloadBytes = async () => {
    const metrics = await read(origin + '/studio/v1', studioScope)
    return metrics.find((row) => row.name === 'studio.observation.tiles.payload_bytes' && row.instanceId === caps.instanceId)?.value ?? '0'
  }
  const traffic = { beforeConnect: await payloadBytes(), activeStart: '0', activeEnd: '0' }
  let activeDetails = 0
  let detailBaselines = 0
  let failedDetails = 0
  let emptyDetailBaselines = 0
  let totalDetailConnections = 0
  const peer = await browser.newPage()
  for (const viewer of [page, peer]) {
    if (targetKiB === 8) await viewer.addInitScript((budget) => {
      try { localStorage.setItem('worldfabric.studio.navigation.v1', JSON.stringify({ version: 1, aggregateBudgetKiB: budget })) }
      catch { /* Browser-owned preferences require a document origin. */ }
    }, targetKiB)
    viewer.on('websocket', (socket) => {
      if (new URL(socket.url()).pathname !== '/studio/v1/stream') return
      activeDetails++
      totalDetailConnections++
      socket.on('close', () => activeDetails--)
      socket.on('framereceived', ({ payload }) => {
        const frame = JSON.parse(String(payload))
        if (frame.type === 'error') failedDetails++
        if (frame.type !== 'snapshot') return
        if (frame.snapshot.entities.length > 0) detailBaselines++
        else emptyDetailBaselines++
      })
    })
  }
  const totalLabel = total.toLocaleString('en-US') + ' entities'
  const currentWorld = (target: typeof page) => target.getByRole('region', { name: 'World Explorer' }).getByRole('status')
    .filter({ hasText: totalLabel }).filter({ hasText: targetKiB === 8 ? /LOD [0-3] ·/ : '256 tiles' })
  const samples = []
  const renderers: string[] = []
  let cycles = 0
  let measurementsStarted: number | undefined
  try {
    await page.goto(origin + '/#/world')
    await peer.goto(origin + '/#/world')
    await expect(currentWorld(page)).toBeVisible()
    await expect(currentWorld(peer)).toBeVisible()
    await expect.poll(async () => (await studioStreams()).tiles).toBe(2)
    for (const viewer of [page, peer]) {
      const renderer = await viewer.getByLabel('Live world map').evaluate((canvas: HTMLCanvasElement) => {
        const gl = canvas.getContext('webgl2')
        const debug = gl?.getExtension('WEBGL_debug_renderer_info')
        return gl && debug ? String(gl.getParameter(debug.UNMASKED_RENDERER_WEBGL)) : 'unavailable'
      })
      if (process.env.WF_STUDIO_GPU_TIMING_E2E === '1') expect(renderer).toContain('Metal')
      renderers.push(renderer)
    }
    const explorer = page.getByRole('region', { name: 'World Explorer' })
    const map = explorer.getByLabel('Live world map')
    const coordinates = page.getByRole('dialog', { name: 'Go to coordinate' })
    const box = (await map.boundingBox())!
    const pivot = { x: Math.round(box.x + box.width / 2), y: Math.round(box.y + box.height / 2) }
    const readPosition = async (testId: string) => {
      const value = await page.getByTestId(testId).innerText()
      const match = /^([-\d.]+), ([-\d.]+)$/.exec(value)
      if (!match) throw new Error('Unexpected camera coordinate: ' + value)
      return { x: Number(match[1]), y: Number(match[2]) }
    }
    await expect(page.getByTestId('map-camera-center')).toHaveText(/^[-\d.]+, [-\d.]+$/)
    await page.bringToFront()
    await expect.poll(() => page.evaluate(() => document.hasFocus())).toBe(true)
    let target = { x: -480000, y: -240000 }
    if (navigationInput === 'wheel' && workload === 'navigation') {
      const cameraCenter = await readPosition('map-camera-center')
      await page.mouse.move(pivot.x, pivot.y)
      await expect(page.getByTestId('map-cursor-coordinate')).toHaveText(/^[-\d.]+, [-\d.]+$/)
      const anchor = await readPosition('map-cursor-coordinate')
      target = { x: target.x - (anchor.x - cameraCenter.x), y: target.y - (anchor.y - cameraCenter.y) }
    }
    samples.push(...await sampleWorkers('observation-start'))
    const observations = await Promise.all([page, peer].map((viewer) => currentWorld(viewer).innerText()))
    traffic.activeStart = await payloadBytes()
    measurementsStarted = performance.now()
    while (performance.now() - measurementsStarted < seconds * 1000) {
      if (workload === 'aggregate-only') {
        await expect(currentWorld(page)).toBeVisible()
        await expect(currentWorld(peer)).toBeVisible()
        await expect.poll(async () => (await studioStreams()).tiles).toBe(2)
        expect([undefined, 0]).toContain((await studioStreams()).details)
        expect(totalDetailConnections).toBe(0)
        samples.push(...await sampleWorkers('observation'))
        const remainingMs = seconds * 1000 - (performance.now() - measurementsStarted)
        if (remainingMs > 0) await new Promise((resolve) => setTimeout(resolve, Math.min(5000, remainingMs)))
        continue
      }
      // Center on an actual fixture marker. The final view covers fewer than
      // a tile's entities even at the 100,000-entity reference scale.
      await explorer.getByRole('button', { name: 'Go to', exact: true }).click()
      await coordinates.getByRole('spinbutton', { name: 'X (world units)' }).fill(String(target.x))
      await coordinates.getByRole('spinbutton', { name: 'Y (world units)' }).fill(String(target.y))
      await coordinates.getByRole('button', { name: 'Center map' }).click()
      const before = detailBaselines
      if (navigationInput === 'keyboard') {
        await map.focus()
        for (let step = 0; step < 36; step++) await map.press('=')
      } else {
        await page.mouse.move(pivot.x, pivot.y)
        await page.mouse.wheel(0, -6200)
      }
      await expect(map).toHaveAttribute('data-render-mode', 'detail')
      await expect.poll(() => detailBaselines).toBeGreaterThan(before)
      await expect(currentWorld(peer)).toBeVisible()

      await map.press('Home')
      await expect(currentWorld(page)).toBeVisible()
      await expect.poll(async () => [activeDetails, (await studioStreams()).tiles]).toEqual([0, 2])
      if (cycles % 4 === 0) samples.push(...await sampleWorkers('observation'))
      cycles++
    }
    samples.push(...await sampleWorkers('observation-end'))
    traffic.activeEnd = await payloadBytes()
    expect(BigInt(traffic.activeEnd)).toBeGreaterThan(BigInt(traffic.activeStart))
    if (workload === 'aggregate-only') expect(totalDetailConnections).toBe(0)
    else expect(cycles).toBeGreaterThanOrEqual(12)
    expect(failedDetails).toBe(0)
    await page.goto('about:blank')
    await peer.goto('about:blank')
    if (workload === 'aggregate-only') {
      await expect.poll(async () => (await studioStreams()).tiles).toBe(0)
      expect([undefined, 0]).toContain((await studioStreams()).details)
    } else {
      await expect.poll(studioStreams).toEqual({ tiles: 0, details: 0 })
    }
    samples.push(...await sampleWorkers('released'))
    const durationMs = performance.now() - measurementsStarted
    const recovery = paired ? await idleWindow('recovery') : undefined
    const report = { total, workload, navigationInput, targetKiB, observations, traffic, seconds, idleSeconds, durationMs, cycles, detailBaselines,
      emptyDetailBaselines, totalDetailConnections, failedDetails, renderers, streamsAfter: await studioStreams(), baseline, samples, recovery }
    await writeFile(info.outputPath('durable-observation-stability.json'), JSON.stringify(report, null, 2) + '\n')
  } catch (error) {
    const failure = { total, workload, navigationInput, seconds, idleSeconds, cycles, detailBaselines, emptyDetailBaselines,
      totalDetailConnections, failedDetails, activeDetails, baseline, samples,
      elapsedMs: measurementsStarted === undefined ? undefined : performance.now() - measurementsStarted }
    await writeFile(info.outputPath('durable-observation-failed.json'), JSON.stringify(failure, null, 2) + '\n')
    throw error
  } finally {
    await peer.close()
  }
})

test('renders committed planned movement from a real SLG Worker pair', async ({ page, request }, info) => {
  const march = process.env.WF_STUDIO_COMMITTED_PLAN_MARCH
  test.skip(!march, 'Requires the actual persistent EventDriven SLG fixture.')
  test.setTimeout(60_000)
  await page.goto('/#/world')
  const caps = await request.get('/studio/v1/capabilities')
  await expect(caps).toBeOK()
  expect((await caps.json()).queries).toContain('committed-spatial-tile-plan-movers')
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const autoLOD = explorer.getByRole('button', { name: 'Auto LOD' })
  await expect(autoLOD).toBeVisible({ timeout: 15_000 })
  if (await autoLOD.getAttribute('aria-pressed') !== 'true') await autoLOD.click()
  await explorer.getByRole('button', { name: 'Mover density', exact: true }).click()
  const planned = explorer.getByRole('status').filter({ hasText: 'Committed planned mover density' })
  await expect(planned).toContainText('· 0 movers')
  await expect(page.locator('.statusbar')).toContainText('Committed planned movers 0')
  await page.getByText('World population', { exact: true }).click()
  const population = page.getByRole('definition').filter({ hasText: 'Committed planned movers' })
  await expect(population.getByText('Committed planned movers: 0', { exact: true })).toBeVisible()
  const result = await request.post(march!)
  expect(result.status()).toBe(204)
  await expect(planned).toContainText('· 1 mover')
  await expect(population.getByText('Committed planned movers: 1', { exact: true })).toBeVisible()
  await expect(explorer.getByLabel('Live world map')).toHaveAttribute('data-render-mode', 'aggregate')
  await page.screenshot({ path: info.outputPath('committed-slg-plan-moving.png') })
  await expect(planned).toContainText('· 0 movers', { timeout: 15_000 })
  await expect(population.getByText('Committed planned movers: 0', { exact: true })).toBeVisible()
  await expect(page.locator('.statusbar')).toContainText('Committed planned movers 0')
})
