import { readFile, writeFile } from 'node:fs/promises'
import { expect, test } from '@playwright/test'
import type { Metric } from '../src/protocol'

test.afterEach(async ({ page, request, baseURL }, info) => {
  if (info.status !== info.expectedStatus && !page.isClosed()) {
    await page.screenshot({ path: info.outputPath('live-world-before-cleanup.png'), timeout: 3000 }).catch(() => undefined)
  }
  const response = await request.get('/studio/v1/live-world', { timeout: 5000 })
  if (!response.ok()) return
  const { session } = await response.json()
  if (!session || ['failed', 'stopped'].includes(session.state)) return
  expect(baseURL).toBeTruthy()
  await request.delete('/studio/v1/live-world/' + session.id, { headers: { Origin: baseURL! }, timeout: 5000 })
  await expect.poll(async () => {
    const response = await request.get('/studio/v1/live-world', { timeout: 5000 })
    return response.ok() ? (await response.json()).session?.state : null
  }, { timeout: 20_000 }).toMatch(/^(failed|stopped)$/)
})

test('launches and reconnects to the same real managed MMO world', async ({ page }, info) => {
  const stabilityMinutes = Number(process.env.WF_STUDIO_LIVE_STABILITY_MINUTES ?? 0)
  if (!Number.isInteger(stabilityMinutes) || stabilityMinutes < 0 || stabilityMinutes > 60) {
    throw new Error('WF_STUDIO_LIVE_STABILITY_MINUTES must be an integer from 0 to 60.')
  }
  test.setTimeout(120_000 + stabilityMinutes * 60_000)
  await page.goto('/#/world')
  const launcher = page.getByRole('region', { name: 'Live World Sandbox' })
  await launcher.getByLabel('Launch preset', { exact: true }).selectOption('large')
  await expect(launcher.getByLabel('Players', { exact: true })).toHaveValue('10000')
  await expect(launcher.getByLabel('Workers', { exact: true })).toHaveValue('4')
  await launcher.getByLabel('Launch preset', { exact: true }).selectOption('quick')
  await expect(launcher.getByLabel('Players', { exact: true })).toHaveValue('100')
  await launcher.getByLabel('Map').selectOption('open-world')
  await expect(launcher.getByText('10,000 × 10,000 world units · 2 cells')).toBeVisible()
  const exportedConfig = page.waitForEvent('download')
  await launcher.getByRole('button', { name: 'Export configuration', exact: true }).click()
  const configPath = info.outputPath('live-world-config.json')
  await (await exportedConfig).saveAs(configPath)
  await launcher.getByLabel('Map').selectOption('small-arena')
  await launcher.getByLabel('Import configuration').setInputFiles(configPath)
  await expect(launcher.getByLabel('Map')).toHaveValue('open-world')
  await launcher.getByRole('button', { name: 'Launch world' }).click()
  await expect(page.getByRole('region', { name: 'World Explorer' })).toBeVisible({ timeout: 60_000 })
  const world = (await (await page.request.get('/studio/v1/capabilities')).json()) as {
    worldId: string; instanceId: string; mode: string
  }
  expect(world.worldId).toMatch(/^live-/)
  await expect(page.getByTestId('live-player-count')).toHaveText('100', { timeout: 20_000 })
  const overview = '/studio/v1/worlds/overview?' + new URLSearchParams({ instance: world.instanceId, world: world.worldId })
  await expect.poll(async () => {
    const response = await page.request.get(overview)
    return response.ok() ? await response.json() : null
  }, { timeout: 20_000 }).toMatchObject({ worldId: world.worldId, coverage: 'complete', knownLogicalCount: '100' })
  const map = page.locator('canvas[data-studio-map]')
  await expect(map).toBeVisible()
  await map.focus()
  await page.keyboard.press('Home')
  const status = page.getByRole('group', { name: 'World observation status' })
  await expect(status.getByText('Committed sample', { exact: true })).toBeVisible()
  await page.getByText('World population', { exact: true }).click()
  const cellRows = page.getByRole('table', { name: 'Runtime Cell populations' }).locator('tbody tr')
  const workerRows = page.getByRole('table', { name: 'Runtime Worker populations' }).locator('tbody tr')
  await expect(cellRows).toHaveCount(2)
  await expect(workerRows).toHaveCount(2)
  for (const rows of [cellRows, workerRows]) {
    const values = await rows.evaluateAll((entries) => entries.map((row) =>
      Array.from(row.querySelectorAll('td')).slice(0, 2).map((cell) => Number(cell.textContent?.replaceAll(',', '')))))
    expect(values.reduce((totals, [spatial, authority]) => [totals[0] + spatial, totals[1] + authority], [0, 0])).toEqual([100, 100])
  }
  await page.getByText('World population', { exact: true }).click()
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await inspector.getByRole('button', { name: 'Random Player', exact: true }).click()
  const selection = inspector.getByRole('group', { name: 'Selected entity details' })
  await expect(selection.getByText(/^Entity #\d+$/)).toBeVisible()
  await expect(selection.getByText(/^player$/i)).toBeVisible()
  await inspector.getByLabel('Entity ID').fill('7')
  await inspector.getByRole('button', { name: 'Find', exact: true }).click()
  await expect(selection.getByText('Entity #7', { exact: true })).toBeVisible()
  await map.focus()
  await page.keyboard.press('f')
  const initialMap = (await map.boundingBox())!
  await page.mouse.move(initialMap.x + initialMap.width * .24, initialMap.y + initialMap.height * .63)
  await page.mouse.wheel(0, -1600)
  await expect(map).toHaveAttribute('data-render-mode', 'detail', { timeout: 15_000 })
  const position = inspector.getByTestId('entity-position')
  await expect(position).toBeVisible()
  const previousPosition = await position.textContent()
  await page.getByRole('button', { name: 'Player trail', exact: true }).click()
  await expect(position).not.toHaveText(previousPosition ?? '', { timeout: 10_000 })
  await expect.poll(async () => Number(await map.getAttribute('data-live-player-trail-samples'))).toBeGreaterThan(1)
  await map.focus()
  await page.keyboard.press('Home')
  await expect(status.getByText('Committed sample', { exact: true })).toBeVisible()
  await expect(selection.getByText('Entity #7', { exact: true })).toBeVisible()
  const follow = page.getByRole('button', { name: 'Follow', exact: true })
  await expect(follow).toBeEnabled({ timeout: 10_000 })
  await follow.click()
  await expect(follow).toHaveAttribute('aria-pressed', 'true')
  await page.getByRole('button', { name: 'Player AOI', exact: true }).click()
  const diagnostics = page.getByRole('region', { name: 'Actual Player AOI' })
  await expect(diagnostics.getByText('#7', { exact: true })).toBeVisible({ timeout: 20_000 })
  await expect(follow).toHaveAttribute('aria-pressed', 'true')
  const zoom = page.locator('[data-coordinate-value]').nth(2)
  await expect.poll(async () => parseFloat((await zoom.textContent()) ?? '')).toBeGreaterThan(5)
  const zoomBefore = parseFloat((await zoom.textContent()) ?? '')
  const playerMap = (await map.boundingBox())!
  await page.mouse.move(playerMap.x + playerMap.width * .24, playerMap.y + playerMap.height * .63)
  await page.mouse.wheel(0, -240)
  await expect.poll(async () => parseFloat((await zoom.textContent()) ?? '')).toBeGreaterThan(zoomBefore)
  await expect(follow).toHaveAttribute('aria-pressed', 'true')
  const observation = '/studio/v1/live-world/player-view?' + new URLSearchParams({
    instance: world.instanceId, world: world.worldId, space: 'overworld', entity: '7',
  })
  const frame = await (await page.request.get(observation)).json() as { actor: string; visible: unknown[]; sequence: string }
  expect(frame.actor).toBe('7')
  await expect(diagnostics.getByText('Actual membership')).toBeVisible()
  await expect.poll(async () => Number((await (await page.request.get(observation)).json()).sequence)).toBeGreaterThan(Number(frame.sequence))
  const resyncs = diagnostics.getByTestId('live-aoi-resyncs')
  const beforeResync = Number(await resyncs.textContent())
  const interruption = page.waitForEvent('requestfailed', {
    predicate: (request) => request.method() === 'GET' && request.url().includes('/live-world/player-view?'),
  })
  await page.route('**/live-world/player-view?*', (route) => route.abort('connectionreset'), { times: 1 })
  await interruption
  await expect.poll(async () => Number(await resyncs.textContent()), { timeout: 12_000 }).toBeGreaterThan(beforeResync)
  await expect(diagnostics.getByText('#7', { exact: true })).toBeVisible()
  await expect(follow).toHaveAttribute('aria-pressed', 'true')
  await page.screenshot({ path: info.outputPath('live-world-player-aoi.png') })
  await diagnostics.getByRole('button', { name: 'Record Player AOI' }).click()
  const atRecord = BigInt((await (await page.request.get(observation)).json()).sequence)
  await expect.poll(async () => BigInt((await (await page.request.get(observation)).json()).sequence)).toBeGreaterThan(atRecord + 2n)
  await diagnostics.getByRole('button', { name: 'Stop Player AOI recording' }).click()
  await page.getByRole('button', { name: 'Global View', exact: true }).click()
  await expect(diagnostics).toHaveCount(0)
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  await expect(page.getByLabel('Recorded actual Player AOI map')).toBeVisible()
  const replayFile = page.waitForEvent('download')
  await page.getByRole('button', { name: 'Export recording', exact: true }).click()
  const archivePath = info.outputPath('live-world-player-aoi.json')
  await (await replayFile).saveAs(archivePath)
  const recorded = JSON.parse(JSON.parse(await readFile(archivePath, 'utf8')).data)
  expect(recorded.liveWorldConfig).toMatchObject({ mapId: 'open-world', scenario: 'random-walk', workers: 2, serverPlayers: 100 })
  await page.getByRole('button', { name: 'Event Timeline', exact: true }).click()
  await page.screenshot({ path: info.outputPath('live-world-global.png') })
  await page.getByRole('button', { name: 'Test Lab', exact: true }).click()
  await page.getByRole('button', { name: 'Verify current Live World' }).click()
  await expect(page.getByText('Committed Player count matches successful MMO admissions')).toBeVisible({ timeout: 10_000 })
  const session = async () => (await (await page.request.get('/studio/v1/live-world')).json()).session
  const measurementSession = (await session()).id
  await page.getByRole('button', { name: 'Load Lab', exact: true }).click()
  await page.getByRole('button', { name: 'Measure current Live World' }).click()
  const exportMeasurement = page.getByRole('button', { name: 'Export Live World measurements' })
  await expect(exportMeasurement).toBeEnabled({ timeout: 20_000 })
  const measurement = page.waitForEvent('download')
  await exportMeasurement.click()
  const metricsPath = info.outputPath('live-world-measurement.json')
  await (await measurement).saveAs(metricsPath)
  const summary = JSON.parse(await readFile(metricsPath, 'utf8'))
  expect(summary.liveSessionId).toBe(measurementSession)
  expect(summary.samples.length).toBeGreaterThan(1)
  expect(summary.samples.some((sample: { metrics: { scope: string }[] }) => sample.metrics.some((metric) => metric.scope === 'node-0'))).toBe(true)
  const before = await session()
  await page.getByRole('button', { name: 'Commands', exact: true }).click()
  const commands = page.getByRole('combobox', { name: 'Search commands' })
  await commands.fill('Pause or resume map display')
  await commands.press('Enter')
  await expect(page.getByText('Map display paused', { exact: true })).toBeVisible()
  await expect.poll(async () => BigInt((await session()).acceptedInput), { timeout: 15_000 }).toBeGreaterThan(BigInt(before.acceptedInput))
  await page.getByRole('button', { name: 'Resume map display', exact: true }).click()
  await expect(page.getByText('Map display paused', { exact: true })).not.toBeVisible()
  expect(before).toMatchObject({ state: 'running', workersReady: 2, playersJoined: 100 })
  expect(before.id).toBeTruthy()
  await page.reload()
  await expect(map).toBeVisible()
  await expect.poll(async () => Number((await session()).rounds), { timeout: 20_000 }).toBeGreaterThan(Number(before.rounds))
  expect((await session()).id).toBe(before.id)
  expect((await (await page.request.get('/studio/v1/capabilities')).json()).instanceId).toBe(world.instanceId)
  if (stabilityMinutes) {
    const entered = Date.now()
    const cdp = await page.context().newCDPSession(page)
    await cdp.send('Performance.enable')
    const samples = []
    let rounds = -1
    let accepted = -1
    do {
      if (samples.length) await page.waitForTimeout(55_000)
      const live = await session()
      expect(live.id).toBe(before.id)
      expect(live.playersJoined).toBe(100)
      expect(live.observersOpen).toBe(100)
      expect(Number(live.rounds)).toBeGreaterThan(rounds)
      rounds = Number(live.rounds)
      expect(Number(live.acceptedInput)).toBeGreaterThan(accepted)
      accepted = Number(live.acceptedInput)
      await inspector.getByLabel('Entity ID').fill(String(7 + samples.length % 10))
      await inspector.getByRole('button', { name: 'Find', exact: true }).click()
      await expect(follow).toBeEnabled()
      await page.getByRole('button', { name: 'Player AOI', exact: true }).click()
      await expect(diagnostics.getByText('Actual membership')).toBeVisible()
      await page.getByRole('button', { name: 'Global View', exact: true }).click()
      await map.focus()
      await page.keyboard.press('Home')
      const bounds = await map.boundingBox()
      expect(bounds).not.toBeNull()
      await page.mouse.move(bounds!.x + bounds!.width / 2, bounds!.y + bounds!.height / 2)
      await page.mouse.wheel(0, -160)
      const { metrics } = await cdp.send('Performance.getMetrics')
      const topology = await page.request.get('/studio/v1/diagnostics?' + new URLSearchParams({
        world: world.worldId, space: 'overworld', instance: world.instanceId,
      }))
      const diagnosticsSample = topology.ok() ? await topology.json() : null
      const sample = { elapsedMs: Date.now() - entered, live, metrics, diagnostics: diagnosticsSample }
      samples.push(sample)
      await writeFile(info.outputPath('live-world-stability.json'), JSON.stringify(samples))
      if (samples.length % 5 === 0) await page.reload()
    } while (Date.now() - entered < stabilityMinutes * 60_000)
    await cdp.detach()
  }
  await page.getByRole('button', { name: /^Live World(?: · Running)?$/ }).click()
  await page.getByRole('button', { name: 'Pause bot movement' }).click()
  await expect.poll(async () => (await session()).botsPaused).toBe(true)
  await page.getByRole('button', { name: 'Resume bot movement' }).click()
  await expect.poll(async () => (await session()).botsPaused).toBe(false)
  page.once('dialog', (dialog) => dialog.accept())
  await page.getByRole('button', { name: 'Stop world' }).click()
  await expect.poll(async () => (await session()).state, { timeout: 20_000 }).toBe('stopped')
  await page.reload()
  await launcher.getByLabel('Recent configurations', { exact: true }).selectOption('0')
  await expect(launcher.getByLabel('Map', { exact: true })).toHaveValue('open-world')
  await expect(launcher.getByLabel('Players', { exact: true })).toHaveValue('100')
  await expect(launcher.getByRole('button', { name: 'Launch world' })).toBeEnabled()
})

test('keeps one selected Player and actual AOI during durable authority migration', async ({ page }, info) => {
  test.setTimeout(240_000)
  await page.goto('/#/world')
  const launcher = page.getByRole('region', { name: 'Live World Sandbox' })
  await launcher.getByLabel('Scenario').selectOption('cross-cell')
  await launcher.getByLabel('Players', { exact: true }).fill('100')
  await launcher.getByText('Advanced configuration').click()
  await launcher.getByLabel('Active movers', { exact: true }).fill('50')
  await launcher.getByLabel('Active server-driven Player Observers').fill('16')
  await launcher.getByLabel('AOI radius', { exact: true }).fill('100')
  await launcher.getByRole('button', { name: 'Launch world' }).click()
  await expect(page.getByRole('region', { name: 'World Explorer' })).toBeVisible({ timeout: 40_000 })
  await expect(page.getByTestId('live-player-count')).toHaveText('100')
  const map = page.locator('canvas[data-studio-map]')
  await map.focus()
  await page.keyboard.press('Home')
  await expect(map).toHaveAttribute('data-render-mode', 'aggregate', { timeout: 20_000 })
  const box = (await map.boundingBox())!
  await page.mouse.move(box.x + box.width * .24, box.y + box.height * .63)
  await page.mouse.wheel(0, -1600)
  await expect(map).toHaveAttribute('data-render-mode', 'detail', { timeout: 15_000 })

  const world = await (await page.request.get('/studio/v1/capabilities')).json()
  const scope = new URLSearchParams({ world: world.worldId, instance: world.instanceId, space: 'overworld' })
  const playerID = '7'
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await inspector.getByLabel('Entity ID').fill(playerID)
  await inspector.getByRole('button', { name: 'Find', exact: true }).click()
  const follow = page.getByRole('button', { name: 'Follow', exact: true })
  await expect(follow).toBeEnabled()
  await map.focus()
  await page.keyboard.press('f')
  await page.keyboard.press('t')
  await expect(follow).toHaveAttribute('aria-pressed', 'true')
  await page.getByRole('button', { name: 'Player AOI', exact: true }).click()
  const diagnostic = page.getByRole('region', { name: 'Actual Player AOI' })
  await expect(diagnostic.getByText('#' + playerID, { exact: true })).toBeVisible()
  const detailURL = '/studio/v1/entity/' + playerID + '?' + scope
  const readDetail = async () => {
    const response = await page.request.get(detailURL)
    return response.ok() ? await response.json() : null
  }
  const previous = await readDetail()
  expect(previous).not.toBeNull()
  await expect.poll(async () => {
    const next = await readDetail()
    return next?.id === playerID && BigInt(next.epoch) > BigInt(previous.epoch) &&
      next.spatialCell !== previous.spatialCell && next.authorityWorker !== previous.authorityWorker
  }, { timeout: 30_000 }).toBe(true)
  await expect(follow).toHaveAttribute('aria-pressed', 'true')
  await expect(diagnostic.getByText('#' + playerID, { exact: true })).toBeVisible({ timeout: 10_000 })
  const query = scope.toString() + '&entity=' + playerID
  const actual = await (await page.request.get('/studio/v1/live-world/player-view?' + query)).json()
  expect(actual.actor).toBe(playerID)
  const configuration = await (await page.request.get('/studio/v1/observers/player?' + query)).json()
  expect(configuration.configuration.entityId).toBe(playerID)
  expect(configuration.configuration.revision).toBe(actual.aoi.revision)
  await inspector.getByRole('button', { name: 'Edit player AOI' }).click()
  const radius = inspector.getByRole('spinbutton', { name: 'Player entry radius', exact: true })
  await radius.fill('1')
  await inspector.getByRole('spinbutton', { name: 'Player exit margin', exact: true }).fill('0')
  expect((await (await page.request.get('/studio/v1/observers/player?' + query)).json()).configuration.revision)
    .toBe(configuration.configuration.revision)
  await inspector.getByRole('button', { name: 'Apply player AOI', exact: true }).click()
  await expect.poll(async () => {
    const response = await page.request.get('/studio/v1/observers/player?' + query)
    return response.ok() ? (await response.json()).configuration.effective.radius : null
  }).toBe(1)
  await expect.poll(async () => {
    const response = await page.request.get('/studio/v1/live-world/player-view?' + query)
    return response.ok() ? (await response.json()).radius : null
  }).toBe(1)
  await page.getByRole('button', { name: 'Global View', exact: true }).click()
  const observerEvents = page.getByRole('region', { name: 'Event Timeline' })
  await inspector.getByRole('button', { name: 'Player Observer history', exact: true }).click()
  await expect(observerEvents.locator('summary').getByText('aoi.leave', { exact: true }).first()).toBeVisible({ timeout: 20_000 })
  await page.getByRole('button', { name: 'Player AOI', exact: true }).click()
  await expect(diagnostic.getByText('#' + playerID, { exact: true })).toBeVisible()
  await inspector.getByRole('button', { name: 'Edit player AOI' }).click()
  await radius.fill('100')
  await inspector.getByRole('button', { name: 'Apply player AOI', exact: true }).click()
  await expect.poll(async () => {
    const response = await page.request.get('/studio/v1/live-world/player-view?' + query)
    return response.ok() ? (await response.json()).radius : null
  }).toBe(100)
  await page.getByRole('button', { name: 'Global View', exact: true }).click()
  await inspector.getByRole('button', { name: 'Player Observer history', exact: true }).click()
  await expect(observerEvents.locator('summary').getByText('aoi.enter', { exact: true }).first()).toBeVisible({ timeout: 20_000 })
  await inspector.getByRole('button', { name: 'Find entity events' }).click()
  const timeline = page.getByRole('region', { name: 'Event Timeline' })
  await expect(timeline.getByLabel('Event scope filter')).toHaveValue(playerID)
  await expect(timeline.locator('summary .event-authority').filter({ hasText: 'authority.handoff.stage · COMMITTED' }).first()).toBeVisible({ timeout: 15_000 })

  await inspector.getByRole('button', { name: 'Find entity traces' }).click()
  const traces = page.getByRole('region', { name: 'Trace Explorer' })
  await expect(traces.getByRole('textbox', { name: 'Trace search value' })).toHaveValue(playerID)
  const linked = traces.getByRole('region', { name: 'Matching trace IDs' }).getByRole('button').first()
  await expect(linked).toBeVisible({ timeout: 15_000 })
  await linked.click()
  await expect(traces.getByRole('button', { name: 'Find related events' })).toBeVisible({ timeout: 15_000 })
  await page.screenshot({ path: info.outputPath('live-world-migration-trace.png') })

  const session = await (await page.request.get('/studio/v1/live-world')).json()
  await page.getByRole('navigation', { name: 'Workspaces' }).getByRole('link', { name: 'Diagnostics', exact: true }).click()
  await expect(timeline.getByLabel('Event scope filter')).toHaveValue(playerID)
  const handoff = timeline.locator('details.event').filter({
    hasText: 'authority.handoff.stage · COMMITTED',
    has: page.getByRole('button', { name: 'Inspect trace', exact: true, includeHidden: true }),
  }).first()
  await handoff.locator('summary').click({ timeout: 15_000 })
  await handoff.getByRole('button', { name: 'Inspect trace', exact: true }).click()
  await expect(traces.getByLabel('Trace search value')).toHaveValue(/^[a-f0-9]{32}$/)
  const selectedTrace = await traces.getByLabel('Trace search value').inputValue()
  await page.getByRole('combobox', { name: 'Language', exact: true }).selectOption('zh-CN')
  await expect(page.getByLabel('调用追踪搜索值')).toHaveValue(selectedTrace)
  await expect(page.getByRole('heading', { name: '调用追踪浏览器', exact: true })).toBeVisible()
  await page.screenshot({ path: info.outputPath('live-world-migration-trace-zh.png') })
  await page.getByRole('combobox', { name: '语言', exact: true }).selectOption('en-US')
  const span = traces.locator('details.trace-span').filter({
    has: page.getByRole('button', { name: 'Worker metrics', exact: true, includeHidden: true }),
  }).first()
  await span.locator('summary').click({ timeout: 15_000 })
  await span.getByRole('button', { name: 'Worker metrics', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'Profiler', exact: true })).toBeVisible()
  await expect(page.getByText(/^Trace time range:/)).toBeVisible({ timeout: 10_000 })
  await page.screenshot({ path: info.outputPath('live-world-trace-worker-metrics.png') })
  await page.getByRole('combobox', { name: 'Language', exact: true }).selectOption('zh-CN')
  await expect(page.getByText(/^调用追踪时间范围：/)).toBeVisible()
  await page.screenshot({ path: info.outputPath('live-world-trace-worker-metrics-zh.png') })
  await page.getByRole('combobox', { name: '语言', exact: true }).selectOption('en-US')
  await page.getByRole('button', { name: 'Return to World', exact: true }).click()
  await expect(inspector.getByText('Entity #7', { exact: true })).toBeVisible()
  await expect(follow).toHaveAttribute('aria-pressed', 'true')
  await page.getByRole('button', { name: 'Chaos Lab', exact: true }).click()
  const recovery = page.getByRole('region', { name: 'Live World recovery' })
  const victim = (await readDetail()).authorityWorker
  await recovery.getByLabel('Live World Worker').selectOption(victim)
  page.once('dialog', (dialog) => dialog.accept())
  await recovery.getByRole('button', { name: 'Restart managed Worker' }).click()
  await expect(recovery.getByText('Worker ' + victim + ' is ready again in this Live World.')).toBeVisible({ timeout: 40_000 })
  expect((await (await page.request.get('/studio/v1/live-world')).json()).session.id).toBe(session.session.id)
  await page.getByRole('button', { name: 'Player AOI', exact: true }).click()
  await expect(diagnostic.getByText('#' + playerID, { exact: true })).toBeVisible({ timeout: 10_000 })
  await expect(follow).toHaveAttribute('aria-pressed', 'true')
  await page.getByRole('button', { name: 'Global View', exact: true }).click()
  await page.bringToFront()
  const control = inspector.getByRole('region', { name: 'Live World Player Control' })
  await control.getByRole('button', { name: 'Take Player control' }).click()
  await expect(page.getByTestId('interaction-mode')).toHaveText('Player Control')
  await page.keyboard.down('d')
  try {
    await expect.poll(async () => {
      const active = await (await page.request.get('/studio/v1/capabilities')).json()
      const currentScope = new URLSearchParams({ world: active.worldId, instance: active.instanceId, space: 'overworld' })
      const reply = await page.request.get('/studio/v1/entity/' + playerID + '?' + currentScope)
      const detail = reply.ok() ? await reply.json() : null
      return detail?.velocity?.X === 8 && detail?.velocity?.Y === 0
    }, { timeout: 5000 }).toBe(true)
  } finally {
    await page.keyboard.up('d')
  }
  await page.keyboard.press('Escape')
  await expect(page.getByTestId('interaction-mode')).not.toHaveText('Player Control')
  const beforeReload = (await (await page.request.get('/studio/v1/live-world')).json()).session
  await page.reload()
  await expect(map).toBeVisible()
  await expect.poll(async () => {
    const current = (await (await page.request.get('/studio/v1/live-world')).json()).session
    return current.id === beforeReload.id && BigInt(current.rounds) > BigInt(beforeReload.rounds)
  }, { timeout: 20_000 }).toBe(true)
  await map.focus()
  await page.keyboard.press('Home')
  await expect(map).toHaveAttribute('data-render-mode', 'aggregate', { timeout: 20_000 })
  await inspector.getByLabel('Entity ID').fill('75')
  await inspector.getByRole('button', { name: 'Find', exact: true }).click()
  await expect(inspector.getByText('Entity #75', { exact: true })).toBeVisible()
  const pointerMap = (await map.boundingBox())!
  await page.mouse.move(pointerMap.x + pointerMap.width * .24, pointerMap.y + pointerMap.height * .63)
  await page.mouse.wheel(0, -1600)
  await expect(map).toHaveAttribute('data-render-mode', 'detail', { timeout: 20_000 })
  await map.focus()
  await page.keyboard.press('f')
  const camera = page.getByTestId('map-camera-center')
  await expect(camera).not.toHaveText('—')
  await page.keyboard.press('Escape')
  await expect(inspector.getByText('Entity #75', { exact: true })).not.toBeVisible()
  const focused = (await map.boundingBox())!
  const clickedPlayer = inspector.getByText(/^Entity #\d+$/)
  await expect.poll(async () => {
    if (!(await clickedPlayer.isVisible())) {
      await page.mouse.click(focused.x + focused.width / 2, focused.y + focused.height / 2)
    }
    return clickedPlayer.isVisible()
  }, { timeout: 10_000 }).toBe(true)
  await expect(inspector.getByText(/^player$/i)).toBeVisible()
  await inspector.getByText('Viewport Players', { exact: true }).click()
  const selectedCell = (await inspector.getByTestId('spatial-cell').textContent({ timeout: 5000 }))!
  await inspector.getByLabel('Spatial Cell', { exact: true }).selectOption(selectedCell, { timeout: 5000 })
  await inspector.getByRole('button', { name: 'Sample movement for this page' }).click({ timeout: 8000 })
  await inspector.getByLabel('Reported movement', { exact: true }).selectOption('still', { timeout: 10_000 })
  const sampledPlayers = inspector.getByText(/matching sampled Players/)
  await expect.poll(async () => parseInt((await sampledPlayers.textContent({ timeout: 5000 })) ?? '', 10)).toBeGreaterThan(0)
  await inspector.getByRole('button', { name: 'Select nearest to a Cell boundary' }).click()
  await expect(inspector.getByTestId('spatial-cell')).toHaveText(selectedCell)
  await expect(inspector.getByText(/^player$/i)).toBeVisible()
  await page.getByRole('button', { name: /^Live World(?: · Running)?$/ }).click()
  await launcher.getByRole('button', { name: 'Pause bot movement' }).click()
  await expect(launcher.getByRole('button', { name: 'Resume bot movement' })).toBeVisible({ timeout: 20_000 })
  await launcher.getByRole('button', { name: 'Resume bot movement' }).click()
  await expect(launcher.getByRole('button', { name: 'Pause bot movement' })).toBeVisible({ timeout: 20_000 })
  page.once('dialog', (dialog) => dialog.accept())
  await page.getByRole('button', { name: 'Stop world' }).click()
  await expect(launcher.getByRole('button', { name: 'Launch world' })).toBeEnabled({ timeout: 15_000 })
})

test('presents actual Player membership changes and excludes unseen global Players', async ({ page }) => {
  test.setTimeout(100_000)
  await page.goto('/#/world')
  const launcher = page.getByRole('region', { name: 'Live World Sandbox' })
  await launcher.getByLabel('Scenario').selectOption('aoi-stress')
  await launcher.getByLabel('Players', { exact: true }).fill('48')
  await launcher.getByText('Advanced configuration').click()
  await launcher.getByLabel('Active server-driven Player Observers').fill('8')
  await launcher.getByLabel('AOI radius', { exact: true }).fill('64')
  await launcher.getByRole('button', { name: 'Launch world' }).click()
  await expect(page.getByTestId('live-player-count')).toHaveText('48', { timeout: 40_000 })

  const world = await (await page.request.get('/studio/v1/capabilities')).json()
  const query = new URLSearchParams({ world: world.worldId, instance: world.instanceId, space: 'overworld', entity: '3' })
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await inspector.getByLabel('Entity ID').fill('3')
  await inspector.getByRole('button', { name: 'Find', exact: true }).click()
  await page.getByRole('button', { name: 'Player AOI', exact: true }).click()
  const diagnostic = page.getByRole('region', { name: 'Actual Player AOI' })
  const map = page.locator('canvas[data-studio-map]')
  await expect(diagnostic.getByText('#3', { exact: true })).toBeVisible()
  const geometry = () => map.getAttribute('data-player-observation-geometry')
  await expect.poll(async () => JSON.parse(await geometry() ?? '{}')).toMatchObject({ radius: 64, exitRadius: 67 })

  const frameURL = '/studio/v1/live-world/player-view?' + query
  const diagnosticURL = '/studio/v1/observers/player?' + query
  const get = async (path: string) => {
    const reply = await page.request.get(path)
    return reply.ok() ? await reply.json() : null
  }
  const initial = await get(frameURL)
  expect(initial.visible.length).toBeGreaterThan(4)
  await expect.poll(async () => {
    const frame = await get(frameURL)
    const observer = (await get(diagnosticURL))?.membership
    if (!frame || observer?.sequence !== frame.sequence) return false
    return JSON.stringify(observer.visible) === JSON.stringify(frame.visible.map((member: { id: string }) => member.id).sort(
      (a: string, b: string) => BigInt(a) < BigInt(b) ? -1 : BigInt(a) > BigInt(b) ? 1 : 0,
    ))
  }).toBe(true)
  await expect.poll(async () => {
    const frame = await get(frameURL)
    if (!frame || BigInt(frame.sequence) <= BigInt(initial.sequence)) return false
    return frame.visible.some((member: { id: string; version: string }) =>
      initial.visible.some((before: { id: string; version: string }) => before.id === member.id &&
        BigInt(member.version) > BigInt(before.version)))
  }, { timeout: 10_000 }).toBe(true)

  await inspector.getByRole('button', { name: 'Edit player AOI' }).click()
  await inspector.getByRole('spinbutton', { name: 'Player entry radius', exact: true }).fill('1')
  await inspector.getByRole('spinbutton', { name: 'Player exit margin', exact: true }).fill('0')
  await inspector.getByRole('button', { name: 'Apply player AOI', exact: true }).click()
  await expect.poll(async () => JSON.parse(await geometry() ?? '{}')).toMatchObject({ radius: 1, exitRadius: 1 })
  const narrow = await get(frameURL)
  expect(narrow.visible.length).toBeLessThan(initial.visible.length)
  const renderedMembership = diagnostic.locator('div').filter({ hasText: 'Actual membership' }).locator('dd')
  await expect(renderedMembership).toHaveText(String(narrow.visible.length))
  const global = await get('/studio/v1/worlds/overview?' + new URLSearchParams({ instance: world.instanceId, world: world.worldId }))
  expect(global.knownLogicalCount).toBe('48')
  expect(narrow.visible.length).toBeLessThan(Number(global.knownLogicalCount))

  await page.getByRole('button', { name: 'Global View', exact: true }).click()
  await inspector.getByRole('button', { name: 'Player Observer history', exact: true }).click()
  const timeline = page.getByRole('region', { name: 'Event Timeline' })
  await expect(timeline.locator('summary').getByText('aoi.leave', { exact: true }).first()).toBeVisible({ timeout: 15_000 })
  await page.getByRole('button', { name: 'Player AOI', exact: true }).click()
  await expect(diagnostic.getByText('#3', { exact: true })).toBeVisible()
  await inspector.getByRole('button', { name: 'Edit player AOI' }).click()
  await inspector.getByRole('spinbutton', { name: 'Player entry radius', exact: true }).fill('64')
  await inspector.getByRole('button', { name: 'Apply player AOI', exact: true }).click()
  await expect.poll(async () => JSON.parse(await geometry() ?? '{}')).toMatchObject({ radius: 64 })
  await page.getByRole('button', { name: 'Global View', exact: true }).click()
  await inspector.getByRole('button', { name: 'Player Observer history', exact: true }).click()
  await expect(timeline.locator('summary').getByText('aoi.enter', { exact: true }).first()).toBeVisible({ timeout: 15_000 })
})

test('measures observation overhead in one unchanged Live World', async ({ browser, page, request, baseURL }, info) => {
  test.skip(process.env.WF_STUDIO_LIVE_OVERHEAD !== '1', 'Enable the explicit Live World observation comparison.')
  test.setTimeout(160_000)
  const directory = await (await request.get('/studio/v1/live-world')).json()
  const map = directory.maps.find((candidate: { id: string }) => candidate.id === 'open-world')
  expect(map).toBeTruthy()
  const start = await request.post('/studio/v1/live-world', {
    headers: { Origin: baseURL! },
    data: { config: { map } },
  })
  expect(start.status()).toBe(202)
  const id = (await start.json()).id
  const live = async () => (await (await request.get('/studio/v1/live-world')).json()).session
  await expect.poll(async () => (await live()).state, { timeout: 60_000 }).toBe('running')
  const caps = await (await request.get('/studio/v1/capabilities')).json()
  const diagnosis = '/studio/v1/diagnostics?' + new URLSearchParams({
    world: caps.worldId, instance: caps.instanceId, space: 'overworld',
  })
  type Sample = {
    at: string; latencyMs: number; acceptedInput: string; rejectedInput: string; freshObservers: number; metrics: Metric[]
  }
  const measurements: { name: string; samples: Sample[] }[] = []
  const selectedMetrics = new Set([
    'tick.attempts', 'tick.failures', 'tick.latest.duration', 'tick.latest.lag', 'runtime.go.goroutines',
    'runtime.process.memory.rss', 'runtime.process.cpu.total_seconds', 'storage.authority_txn.completed',
    'runtime.service.socket.received_bytes', 'runtime.service.socket.sent_bytes', 'studio.observation.tiles.open',
    'studio.observation.detail.open', 'studio.observation.tiles.payload_bytes', 'studio.observation.detail.payload_bytes',
  ])
  async function collect(name: string, interval = 1800) {
    const samples = []
    for (let index = 0; index < 5; index++) {
      if (index > 0) await new Promise((done) => setTimeout(done, interval))
      const queryStartedAt = performance.now()
      const response = await request.get(diagnosis)
      const latencyMs = performance.now() - queryStartedAt
      expect(response.ok()).toBe(true)
      const data: Metric[] = await response.json()
      const session = await live()
      expect(session.id).toBe(id)
      samples.push({ at: new Date().toISOString(), latencyMs, acceptedInput: session.acceptedInput,
        rejectedInput: session.rejectedInput, freshObservers: session.observersFresh,
        metrics: data.filter((metric) => selectedMetrics.has(metric.name)) })
    }
    measurements.push({ name, samples })
    await writeFile(info.outputPath('live-world-observation-overhead.json'), JSON.stringify({ sessionId: id, measurements }))
  }

  await collect('runtime-without-browser')
  await page.goto('/#/world')
  const canvas = page.locator('canvas[data-studio-map]')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await collect('global-aggregate')

  const bounds = (await canvas.boundingBox())!
  await page.mouse.move(bounds.x + bounds.width * .24, bounds.y + bounds.height * .63)
  await page.mouse.wheel(0, -1600)
  await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
  await collect('detailed-viewport')

  await canvas.focus()
  await page.keyboard.press('Home')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await inspector.getByLabel('Entity ID').fill('7')
  await inspector.getByRole('button', { name: 'Find', exact: true }).click()
  const follow = page.getByRole('button', { name: 'Follow', exact: true })
  await follow.click()
  await expect(follow).toHaveAttribute('aria-pressed', 'true')
  await collect('tracked-player-aggregate')

  await page.getByRole('button', { name: 'Player AOI', exact: true }).click()
  const diagnostic = page.getByRole('region', { name: 'Actual Player AOI' })
  await expect(diagnostic.getByText('#7', { exact: true })).toBeVisible()
  await collect('actual-player-aoi')
  await diagnostic.getByRole('button', { name: 'Record Player AOI' }).click()
  await collect('recorded-player-aoi')
  await diagnostic.getByRole('button', { name: 'Stop Player AOI recording' }).click()

  const other = await browser.newPage()
  try {
    await other.goto(baseURL! + '/#/world')
    await expect(other.locator('canvas[data-studio-map]')).toHaveAttribute('data-render-mode', 'aggregate')
    await collect('player-aoi-and-second-studio')
  } finally {
    await other.close()
  }
})

test('explores a live 10,000-Player world without downloading its population', async ({ page }, info) => {
  test.skip(process.env.WF_STUDIO_LIVE_LARGE !== '1', 'Explicitly enable the high-resource managed Chromium run.')
  test.setTimeout(840_000)
  await page.goto('/#/world')
  const launcher = page.getByRole('region', { name: 'Live World Sandbox' })
  await launcher.getByLabel('Map').selectOption('open-world')
  await launcher.getByLabel('Workers', { exact: true }).selectOption('4', { timeout: 8000 })
  await launcher.getByLabel('Players', { exact: true }).fill('10000')
  await launcher.getByText('Advanced configuration').click()
  await launcher.getByLabel('Cell layout').selectOption('grid')
  await launcher.getByLabel('Runtime tick (ms)').fill('1000')
  await launcher.getByLabel('Active server-driven Player Observers').fill('256')
  await launcher.getByLabel('Start moving at spawn').check()
  page.once('dialog', (dialog) => dialog.accept())
  const launchResponse = page.waitForResponse((response) =>
    response.url().endsWith('/studio/v1/live-world') && response.request().method() === 'POST')
  await launcher.getByRole('button', { name: 'Launch world' }).click()
  expect((await launchResponse).status()).toBe(202)
  const session = async () => (await (await page.request.get('/studio/v1/live-world')).json()).session
  await expect.poll(async () => {
    const report = await session()
    return report?.workersReady === 4 && report.state === 'spawning' && report.playersJoined < 10000
  }, { timeout: 90_000 }).toBe(true)
  await expect(page.getByTestId('live-player-count')).toHaveText('10,000', { timeout: 540_000 })
  const before = await session()
  expect(before).toMatchObject({ state: 'running', playersJoined: 10000, workersReady: 4, observersOpen: 256 })
  const caps = await (await page.request.get('/studio/v1/capabilities')).json()
  const query = new URLSearchParams({ world: caps.worldId, instance: caps.instanceId, space: 'overworld' })
  const overview = '/studio/v1/worlds/overview?' + new URLSearchParams({ world: caps.worldId, instance: caps.instanceId })
  await expect.poll(async () => {
    const response = await page.request.get(overview)
    return response.ok() ? await response.json() : null
  }, { timeout: 30_000 }).toMatchObject({ knownLogicalCount: '10000', coverage: 'complete' })
  const initial = await (await page.request.get(overview)).json()
  expect(Number(initial.spaces[0].committedMovers)).toBeGreaterThan(8000)
  const map = page.locator('canvas[data-studio-map]')
  await expect(map).toHaveAttribute('data-render-mode', 'aggregate')
  await page.screenshot({ path: info.outputPath('live-10000-global.png') })

  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await inspector.getByLabel('Entity ID').fill('2048')
  await inspector.getByRole('button', { name: 'Find', exact: true }).click()
  await expect(inspector.getByText('Entity #2048', { exact: true })).toBeVisible({ timeout: 35_000 })
  await map.focus()
  await page.keyboard.press('f')
  const box = (await map.boundingBox())!
  await page.mouse.move(box.x + box.width * .24, box.y + box.height * .63)
  await page.mouse.wheel(0, -1600)
  await expect(map).toHaveAttribute('data-render-mode', 'detail', { timeout: 20_000 })
  await map.focus()
  await page.keyboard.press('t')
  await expect(page.getByRole('button', { name: 'Follow', exact: true })).toHaveAttribute('aria-pressed', 'true')
  await page.getByRole('button', { name: 'Player AOI', exact: true }).click()
  const activeAOI = page.getByRole('region', { name: 'Actual Player AOI' })
  await expect(activeAOI.getByText('#2048', { exact: true })).toBeVisible({ timeout: 40_000 })
  const path = '/studio/v1/live-world/player-view?' + query + '&entity=2048'
  const first = await (await page.request.get(path)).json()
  expect(first.actor).toBe('2048')
  await expect.poll(async () => {
    const response = await page.request.get(path)
    const sample = response.ok() ? await response.json() : null
    return sample != null && sample.sequence !== first.sequence &&
      (sample.geometry.center.X !== first.geometry.center.X || sample.geometry.center.Y !== first.geometry.center.Y)
  }, { timeout: 45_000 }).toBe(true)
  await page.screenshot({ path: info.outputPath('live-10000-player-aoi.png') })
  await writeFile(info.outputPath('live-10000-summary.json'), JSON.stringify({
    initialPopulation: initial, initialSession: before, observedPlayer: first.actor,
    actualPlayerSampleSequence: first.sequence, actualMembership: first.visible.length,
  }))
})

test('uses shared commands and restarts the same configuration as a new session', async ({ page }) => {
  test.setTimeout(120_000)
  await page.goto('/#/world')
  const launcher = page.getByRole('region', { name: 'Live World Sandbox' })
  await launcher.getByLabel('Players', { exact: true }).fill('8')
  await launcher.getByRole('button', { name: 'Launch world' }).click()
  const read = async () => (await (await page.request.get('/studio/v1/live-world')).json()).session
  await expect(page.getByTestId('live-player-count')).toHaveText('8', { timeout: 40_000 })
  const initial = await read()
  async function command(label: string) {
    await page.getByRole('button', { name: 'Commands', exact: true }).click()
    const search = page.getByRole('combobox', { name: 'Search commands' })
    await search.fill(label)
    const choice = page.getByRole('option').filter({ hasText: label })
    await expect(choice).toHaveAttribute('aria-disabled', 'false')
    await search.press('Enter')
    await expect(search).not.toBeVisible()
  }
  await command('Pause Live World bot movement')
  await expect.poll(async () => (await read()).botsPaused).toBe(true)
  const paused = await read()
  await command('Resume Live World bot movement')
  await expect.poll(async () => {
    const current = await read()
    return !current.botsPaused && BigInt(current.rounds) > BigInt(paused.rounds)
  }).toBe(true)
  page.once('dialog', (dialog) => dialog.accept())
  await command('Stop Live World')
  await expect.poll(async () => (await read()).state, { timeout: 15_000 }).toBe('stopped')
  await expect(launcher.getByRole('button', { name: 'Restart world' })).toBeEnabled()
  page.once('dialog', (dialog) => dialog.accept())
  await launcher.getByRole('button', { name: 'Restart world' }).click()
  await expect.poll(async () => {
    const session = await read()
    return session?.state === 'running' && session.id !== initial.id && session.playersJoined === 8
  }, { timeout: 40_000 }).toBe(true)
  expect((await read()).config).toEqual(initial.config)
  const prior = await read()
  await page.getByRole('button', { name: /^Live World(?: · Running)?$/ }).click()
  page.once('dialog', (dialog) => dialog.accept())
  await launcher.getByRole('button', { name: 'Reset world' }).click()
  await expect.poll(async () => {
    const session = await read()
    return session?.state === 'running' && session.id !== prior.id && session.playersJoined === 8
  }, { timeout: 40_000 }).toBe(true)
  expect((await read()).config).toEqual(initial.config)
  page.once('dialog', (dialog) => dialog.accept())
  await launcher.getByRole('button', { name: 'Stop world' }).click()
  await expect.poll(async () => (await read()).state, { timeout: 15_000 }).toBe('stopped')
  page.once('dialog', (dialog) => dialog.accept())
  await launcher.getByRole('button', { name: 'Remove stopped session' }).click()
  await expect.poll(async () => await read()).toBeNull()
})
