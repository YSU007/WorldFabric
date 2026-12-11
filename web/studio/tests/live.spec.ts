import { readFile, writeFile } from 'node:fs/promises'
import { expect, test, type Page } from '@playwright/test'
import { readRecording } from '../src/recordingArchive'

const sandboxOrigin = 'http://127.0.0.1:' + (process.env.WF_STUDIO_SANDBOX_PORT ?? '8097')
const attachedOrigin = 'http://127.0.0.1:' + (process.env.WF_STUDIO_ATTACHED_PORT ?? '8098')

test('attaches to a separately running WorldFabric process', async ({ page }) => {
  await page.goto(attachedOrigin + '/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await expect(page.getByRole('button', { name: /rover/ })).toBeVisible()
  await page.getByRole('button', { name: /rover/ }).click()
  await expect(page.getByTestId('authority-cell')).toHaveText('origin')
  await expect(page.getByRole('button', { name: 'Playground' }).first()).toBeDisabled()
  await page.getByRole('button', { name: 'Diagnostics' }).click()
  await expect(page.getByRole('row').filter({ hasText: 'scheduled.commands' })).toBeVisible()
})

test('explains Live World setup in a Sandbox without managed Runtime binaries', async ({ page }) => {
  await page.goto(sandboxOrigin + '/#/world')
  await page.getByRole('button', { name: 'Live World setup', exact: true }).click()
  const setup = page.getByRole('dialog', { name: 'Live World Sandbox' })
  await expect(setup.getByText('Managed Runtime binaries are unavailable.', { exact: false })).toBeVisible()
  await expect(setup.getByText('make studio', { exact: true })).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(setup).toHaveCount(0)
  await expect(page.getByRole('button', { name: 'Load scenario' })).toBeEnabled()
})

test('keeps genuine observation available while the map renderer loads', async ({ page }) => {
  let releaseRenderer: () => void = () => {}
  const held = new Promise<void>((resolve) => { releaseRenderer = resolve })
  await page.route('**/assets/renderer-*.js', async (route) => {
    await held
    await route.continue()
  })
  let releaseEvents: () => void = () => {}
  const heldEvents = new Promise<void>((resolve) => { releaseEvents = resolve })
  await page.route('**/studio/v1/events?*', async (route) => { await heldEvents; await route.continue() })
  const renderer = page.waitForRequest((request) => /\/assets\/renderer-[^/]+\.js$/.test(request.url()))
  try {
    await page.goto('/#/world')
    await page.getByRole('button', { name: 'Load scenario' }).click()
    await renderer
    const map = page.getByRole('region', { name: 'World Explorer' })
    await expect(map.getByRole('status')).toHaveText('Loading the world map renderer…')
    await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
    await expect(map.locator('canvas[aria-label="Live world map"]')).toHaveCount(0)
    const timeline = page.getByRole('region', { name: 'Event Timeline' })
    const unavailableMatch = timeline.getByText('No matching events in this subscription.')
    await timeline.getByLabel('Event scope filter').fill('awaiting-absent-event-1234')
    await expect(timeline.getByRole('status')).toHaveText('Connecting to Runtime event sources.')
    await expect(unavailableMatch).toHaveCount(0)
    releaseEvents()
    await expect(unavailableMatch).toBeVisible()
    await page.getByRole('button', { name: 'player #1', exact: true }).click()
    await expect(page.getByTestId('authority-cell')).toHaveText('west')
    releaseRenderer()
    await expect(map.locator('canvas[aria-label="Live world map"]')).toHaveCount(1)
    await expect(map.getByText('Loading the world map renderer…')).toHaveCount(0)
    await expect(page.getByTestId('authority-cell')).toHaveText('west')
  } finally {
    releaseRenderer()
    releaseEvents()
    const stopped = await page.request.delete('/studio/v1/scenario', { headers: { Origin: new URL(page.url()).origin } })
    await expect(stopped).toBeOK()
  }
})

test('reports actual Sandbox catalog and benchmark availability after a transport interruption', async ({ page }) => {
  const catalog = '**/studio/v1/scenarios'
  let release: () => void = () => {}
  const waiting = new Promise<void>((resolve) => { release = resolve })
  await page.route(catalog, async (route) => { await waiting; await route.abort('connectionreset') })
  await page.goto('/#/world')
  try {
    await expect(page.getByRole('status').filter({ hasText: 'Loading available scenarios.' })).toBeVisible()
    await expect(page.getByRole('button', { name: 'Load scenario' })).toBeDisabled()
  } finally {
    release()
  }
  await expect(page.getByRole('button', { name: 'Retry loading scenarios' })).toBeVisible()
  await page.unroute(catalog)
  const fresh = page.waitForResponse((response) => response.url().endsWith('/studio/v1/scenarios') && response.ok())
  await page.getByRole('button', { name: 'Retry loading scenarios' }).click()
  const items = await (await fresh).json()
  expect(items).toEqual(expect.arrayContaining([expect.objectContaining({ id: 'mmo-seamless' })]))
  await page.getByRole('button', { name: 'Load scenario' }).click()

  const status = '**/studio/v1/load/status'
  let releaseStatus: () => void = () => {}
  const holdStatus = new Promise<void>((resolve) => { releaseStatus = resolve })
  await page.route(status, async (route) => { await holdStatus; await route.continue() })
  try {
    await page.getByRole('button', { name: 'Load Lab' }).click()
    const lab = page.getByRole('region', { name: 'Load Lab' })
    await expect(lab.getByRole('status')).toHaveText('Loading benchmark status.')
    const received = page.waitForResponse((response) => response.url().endsWith('/studio/v1/load/status') && response.ok())
    releaseStatus()
    expect(await (await received).json()).toMatchObject({ history: [] })
    await expect(lab.getByText('No benchmark runs yet.')).toBeVisible()
  } finally {
    releaseStatus()
    await page.unroute(status)
    const stopped = await page.request.delete('/studio/v1/scenario', { headers: { Origin: new URL(page.url()).origin } })
    await expect(stopped).toBeOK()
  }
})

test('uses real MMO inputs, observes Cell authority, and resynchronizes a disconnected stream', async ({ page }) => {
  await page.goto('/#/world')
  await expect(page.getByRole('heading', { name: 'No active world' })).toBeVisible()
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const canvas = page.locator('canvas[aria-label="Live world map"]')
  await expect(canvas).toBeVisible()
  await expect(page.getByRole('button', { name: 'player #1', exact: true })).toBeVisible()
  await expect(async () => {
    const rect = await canvas.boundingBox()
    if (!rect) throw new Error('World map unavailable')
    const scale = Math.min(rect.width / 128, rect.height / 80) * .83
    await page.mouse.click(rect.x + rect.width / 2 - 8 * scale, rect.y + rect.height / 2)
    await expect(page.getByTestId('authority-cell')).toHaveText('west', { timeout: 600 })
  }).toPass({ timeout: 5000 })
  await expect(page.getByTestId('authority-epoch')).toHaveText('1')

  await page.getByLabel('Chunk grid').uncheck()
  await expect(page.getByLabel('Chunk grid')).not.toBeChecked()
  await page.getByRole('button', { name: 'Playground' }).last().click()
  await page.getByRole('button', { name: 'East', exact: true }).click()
  await expect(page.getByText('move · Accepted')).toBeVisible()
  await expect(page.getByTestId('spatial-cell')).toHaveText('east')
  await expect(page.getByTestId('authority-cell')).toHaveText('east')
  await expect(page.getByTestId('authority-epoch')).toHaveText('2')
  await page.getByRole('button', { name: 'Stop movement' }).click()
  await page.getByRole('button', { name: 'Event Timeline' }).click()
  await expect(page.getByText('observed.authority.changed', { exact: true }).last()).toBeVisible()
  const transition = page.locator('details.event').filter({ hasText: 'authority.local.changed' }).first()
  await expect(transition.getByText('Runtime', { exact: true })).toBeVisible()
  const committed = page.locator('details.event').filter({ has: page.getByText('command.committed', { exact: true }) }).first()
  await expect(committed.getByText('Runtime', { exact: true })).toBeVisible()
  await committed.locator('summary').click()
  await expect(committed.getByText('in_process_receipt', { exact: false })).toBeVisible()
  const observed = page.locator('details.event').filter({ has: page.getByText('observed.authority.changed', { exact: true }) })
  await page.getByLabel('Event class').selectOption('observation')
  await expect(transition).toHaveCount(0)
  await expect(observed.last().getByText('Sample-derived', { exact: true })).toBeVisible()
  await observed.last().locator('summary').click()
  const sampled = JSON.parse((await observed.last().locator('pre').textContent())!)
  expect(sampled).toMatchObject({
    schemaVersion: 'v1', type: 'observed.authority.changed', eventOrigin: 'sample.derived', eventClass: 'observation',
    worldId: 'mmo-seamless', spaceId: 'overworld', entityId: '1', cellId: 'east', epoch: '2',
    topologyVersion: expect.stringMatching(/^[1-9][0-9]*$/), logicalTick: expect.stringMatching(/^[1-9][0-9]*$/),
    simTimeNs: expect.stringMatching(/^[1-9][0-9]*$/), stateVersion: sampled.payload.current.version,
  })
  expect(sampled.eventId).toBe(sampled.sourceGeneration + ':' + sampled.sequence)
  expect(sampled.sourceId).toBe(sampled.instanceId)
  expect(sampled.traceId).toBeUndefined()
  expect(sampled.commandId).toBeUndefined()
  await page.getByLabel('Event class').selectOption('lifecycle')
  await expect(transition).toBeVisible()
  await transition.locator('summary').click()
  const native = JSON.parse((await transition.locator('pre').textContent())!)
  expect(native).toMatchObject({
    schemaVersion: 'v1', eventOrigin: 'native.runtime', eventClass: 'lifecycle', type: 'authority.local.changed',
    instanceId: sampled.instanceId, worldId: sampled.worldId, spaceId: sampled.spaceId, sourceId: 'local',
    entityId: sampled.entityId, cellId: sampled.cellId, epoch: sampled.epoch,
  })
  expect(native.eventId).toBe(native.sourceGeneration + ':' + native.sequence)
  expect(native.sourceGeneration).not.toBe(sampled.sourceGeneration)
  await expect(observed).toHaveCount(0)

  // Switch view before reconnecting so Playwright can interrupt the next
  // actual upstream transport. Snapshot and deltas still come from Go.
  await page.getByRole('button', { name: 'Player AOI', exact: true }).click()
  await expect(page.getByText('PLAYER VISIBILITY', { exact: true })).toBeVisible()
  let interrupted = false
  await page.routeWebSocket('/studio/v1/stream?**', (browser) => {
    const upstream = browser.connectToServer()
    if (!interrupted) {
      interrupted = true
      upstream.onMessage(() => { upstream.close(); browser.close() })
    }
  })
  await page.getByRole('button', { name: 'Admin', exact: true }).click()
  await expect.poll(() => interrupted).toBe(true)
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByLabel('Entity ID', { exact: true }).fill('1')
  await page.getByRole('button', { name: 'Find', exact: true }).click()
  await expect(page.getByTestId('authority-cell')).toHaveText('east')

  await page.getByLabel('Entity ID', { exact: true }).fill('9999')
  await page.getByRole('button', { name: 'Find', exact: true }).click()
  await expect(page.getByRole('alert')).toContainText('not found')
  await page.getByRole('button', { name: 'Playground' }).last().click()
  await page.getByRole('button', { name: 'Unload', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'No active world' })).toBeVisible()
})

test('shows SLG routing and independent sticky authority', async ({ page }) => {
  await page.goto('/#/world')
  await page.getByLabel('Scenario', { exact: true }).selectOption('slg-sticky')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Playground' }).last().click()
  await page.getByRole('button', { name: 'Inspect actor' }).click()
  await expect(page.getByTestId('spatial-cell')).toHaveText('west')
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await expect(inspector.getByText('Player Observer configuration', { exact: true })).toHaveCount(0)
  await inspector.getByText('Debug Observers', { exact: true }).click()
  await inspector.getByRole('button', { name: /Create for entity #/ }).click()
  await expect(inspector.getByTestId('observer-revision')).toHaveText('1')
  await inspector.getByRole('button', { name: 'Close Observer', exact: true }).click()
  await expect(inspector.getByTestId('observer-revision')).toHaveCount(0)
  await page.getByRole('button', { name: 'March', exact: true }).click()
  await expect(page.getByText('march · Accepted')).toBeVisible()
  await expect(page.getByTestId('spatial-cell')).toHaveText('east', { timeout: 8000 })
  await expect(page.getByTestId('authority-cell')).toHaveText('west')
  await expect(page.getByTestId('authority-epoch')).toHaveText('1')
  await page.getByText('World population', { exact: true }).click()
  const cells = page.getByRole('table', { name: 'Runtime Cell populations' })
  await expect(cells.getByRole('row', { name: 'east 3 2' })).toBeVisible()
  await expect(cells.getByRole('row', { name: 'west 1 2' })).toBeVisible()
  await expect(page.getByTestId('world-population')).toHaveText('4')
  await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
  await page.getByText('Observed Cell distribution', { exact: true }).click()
  await expect(page.getByText(/Current viewport sample · 4 entities/)).toBeVisible()
  const spatial = page.getByRole('figure', { name: 'Spatial Cell density' })
  const authority = page.getByRole('figure', { name: 'Authority Cell distribution' })
  await expect(spatial.getByRole('button', { name: 'west · 1 sampled entities' })).toBeVisible()
  await expect(authority.getByRole('button', { name: 'west · 2 sampled entities' })).toBeVisible()
  await expect(authority.getByRole('button', { name: 'east · 2 sampled entities' })).toBeVisible()
  await spatial.getByRole('button', { name: 'east · 3 sampled entities' }).click()
  await expect(page.getByLabel('Cell filter')).toHaveValue('east')
  await page.getByLabel('Cell filter').selectOption('')
  await page.getByRole('button', { name: 'Event Timeline' }).click()
  const timer = page.locator('details.event').filter({ hasText: 'timer.fired' }).last()
  await expect(timer.getByText('Runtime', { exact: true })).toBeVisible()
  await timer.locator('summary').click()
  await expect(timer.locator('pre')).toContainText('"sourceId": "local"')
  await expect(timer.locator('pre')).toContainText('"deadlineNs"')
  const fired = JSON.parse((await timer.locator('pre').textContent())!)
  expect(fired.commandId).toBeTruthy()
  expect(fired.payload.operationScope).toBe('plan')
  await expect(timer.getByText('Operation scope', { exact: true })).toBeVisible()
  await timer.getByRole('button', { name: 'Related command events' }).click()
  await expect(page.getByLabel('Event scope field')).toHaveValue('commandId')
  await expect(page.getByLabel('Event scope filter')).toHaveValue(fired.commandId)
  const committed = page.locator('details.event').filter({ has: page.getByText('command.committed', { exact: true }) })
  await expect(committed).toHaveCount(1)
  await committed.locator('summary').click()
  expect(JSON.parse((await committed.locator('pre').textContent())!)).toMatchObject({
    commandId: fired.commandId, entityId: fired.entityId, eventOrigin: 'native.runtime',
    payload: { operationScope: 'plan', outcome: 'applied' },
  })
  await page.getByRole('button', { name: 'Playground' }).last().click()
  await page.getByRole('button', { name: 'Unload', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'No active world' })).toBeVisible()
})

test('draws the actual SLG march route independently of scenario history', async ({ page }, info) => {
  let historyFailures = 0
  await page.route('**/studio/v1/scenario-events?*', async (route) => {
    historyFailures++
    await route.abort('failed')
  })
  await page.goto(sandboxOrigin + '/#/world')
  await page.getByLabel('Scenario', { exact: true }).selectOption('slg-sticky')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  try {
    await expect(page.locator('.connection-status')).toHaveText('Live connection')
    const explorer = page.getByRole('region', { name: 'World Explorer' })
    const canvas = explorer.getByLabel('Live world map')
    const zoom = page.getByTestId('map-camera-zoom')
    const center = page.getByTestId('map-camera-center')
    await expect(zoom).toHaveText(/×$/)
    await canvas.press('Home')
    const autoLOD = explorer.getByRole('button', { name: 'Auto LOD' })
    if (await autoLOD.getAttribute('aria-pressed') === 'true') await autoLOD.click()
    await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
    const layer = page.getByRole('checkbox', { name: 'March route' })
    if (!await layer.isChecked()) await layer.check()
    await page.getByRole('button', { name: 'Playground' }).last().click()
    const commands: string[] = []
    page.on('request', (request) => {
      if (request.method() === 'POST' && new URL(request.url()).pathname === '/studio/v1/command') {
        commands.push(request.postDataJSON().action)
      }
    })
    const box = (await canvas.boundingBox())!
    await canvas.click({ button: 'right', position: { x: box.width / 2, y: box.height / 2 } })
    const actions = explorer.getByRole('menu', { name: 'Map actions' })
    await expect(actions).toBeVisible()
    expect(commands).toEqual([])
    await page.keyboard.press('Escape')
    await expect(actions).toHaveCount(0)
    await page.getByLabel('Speed', { exact: true }).fill('1')
    const moving = page.waitForResponse(async (response) => {
      if (!response.ok() || new URL(response.url()).pathname !== '/studio/v1/troop') return false
      const sample = await response.json()
      return sample.status === 'marching' && sample.waypoints?.length >= 2
    })
    await page.getByRole('button', { name: 'March', exact: true }).click()
    await expect(page.getByText('march · Accepted')).toBeVisible()
    expect(commands).toEqual(['march'])
    await expect(actions).toHaveCount(0)
    const { waypoints } = await (await moving).json()
    const start = waypoints[0].position
    const end = waypoints[1].position
    expect(end).not.toEqual(start)
    const middle = { X: (start.X + end.X) / 2, Y: (start.Y + end.Y) / 2 }
    const [cameraX, cameraY] = (await center.innerText()).split(', ').map(Number)
    const cameraZoom = Number((await zoom.innerText()).replace('×', ''))
    expect(Number.isFinite(cameraX + cameraY + cameraZoom)).toBe(true)
    const routePixels = async (file?: string) => {
      const png = await canvas.screenshot({ path: file, scale: 'css' })
      return page.evaluate(async ({ source, middle, cameraX, cameraY, cameraZoom }) => {
        const bitmap = new Image()
        bitmap.src = 'data:image/png;base64,' + source
        await bitmap.decode()
        const image = document.createElement('canvas')
        image.width = bitmap.naturalWidth
        image.height = bitmap.naturalHeight
        const context = image.getContext('2d', { willReadFrequently: true })!
        context.drawImage(bitmap, 0, 0)
        const x = Math.round(image.width / 2 + (middle.X - cameraX) * cameraZoom)
        const y = Math.round(image.height / 2 + (cameraY - middle.Y) * cameraZoom)
        if (x < 12 || y < 12 || x >= image.width - 12 || y >= image.height - 12) throw new Error('Route midpoint left the viewport')
        const { data } = context.getImageData(x - 12, y - 12, 25, 25)
        let violet = 0
        for (let i = 0; i < data.length; i += 4) {
          if (data[i] > 75 && data[i + 2] > 112 && data[i + 2] > data[i] + 20 && data[i + 1] <= data[i] + 12) violet++
        }
        return violet
      }, { source: png.toString('base64'), middle, cameraX, cameraY, cameraZoom })
    }
    await expect.poll(() => routePixels()).toBeGreaterThan(12)
    const enabled = await routePixels(info.outputPath('actual-slg-march-route.png'))
    await layer.uncheck()
    await expect.poll(() => routePixels()).toBeLessThan(enabled - 12)
    const disabled = await routePixels()
    await layer.check()
    await expect.poll(() => routePixels()).toBeGreaterThan(disabled + 12)
    expect(historyFailures).toBeGreaterThan(0)
    await writeFile(info.outputPath('actual-slg-march-route.json'),
      JSON.stringify({ waypoints, middle, enabled, disabled, historyFailures }, null, 2) + '\n')
  } finally {
    await page.request.delete('/studio/v1/scenario')
  }
})

test('shows the live SLG timer hotspots from authoritative queued work', async ({ page }, info) => {
  await page.goto(sandboxOrigin + '/#/world')
  await page.getByLabel('Scenario', { exact: true }).selectOption('slg-sticky')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  try {
    await expect(page.locator('.connection-status')).toHaveText('Live connection')
    const explorer = page.getByRole('region', { name: 'World Explorer' })
    const canvas = explorer.getByLabel('Live world map')
    const hotspots = explorer.getByRole('complementary', { name: 'Runtime timer hotspots' })
    const toggle = explorer.getByRole('button', { name: 'Timer hotspots', exact: true })
    await canvas.press('Home')
    const autoLOD = explorer.getByRole('button', { name: 'Auto LOD' })
    await expect(autoLOD).toBeVisible()
    if (await autoLOD.getAttribute('aria-pressed') !== 'true') await autoLOD.click()
    await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
    const capabilitiesResponse = await page.request.get('/studio/v1/capabilities')
    await expect(capabilitiesResponse).toBeOK()
    const capabilities = await capabilitiesResponse.json()
    const actor = capabilities.scenario.actor
    const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
    await inspector.getByLabel('Entity ID', { exact: true }).fill(actor)
    await inspector.getByRole('button', { name: 'Find', exact: true }).click()
    await expect(inspector.getByRole('group', { name: 'Selected entity details' })).toContainText('Entity #' + actor)
    await expect(inspector.getByTestId('spatial-cell')).toHaveText('west')
    await expect(inspector.getByTestId('authority-cell')).toHaveText('west')
    await expect(inspector.getByTestId('authority-epoch')).toHaveText('1')
    expect(capabilities.queries).toContain('spatial-tile-plan-movers')
    expect(capabilities.queries).not.toContain('spatial-tile-movers')
    const movers = explorer.getByRole('button', { name: 'Mover density', exact: true })
    await movers.click()
    const movement = explorer.getByRole('status').filter({ hasText: 'Planned mover density' })
    await page.getByText('World population', { exact: true }).click()
    const population = page.getByRole('definition').filter({ hasText: 'Planned movers' })
    await expect(movement).toContainText('· 0 movers')
    await expect(population.getByText('Planned movers: 0', { exact: true })).toBeVisible()
    await page.getByRole('button', { name: 'Replay', exact: true }).click()
    const replay = page.getByRole('region', { name: 'Observation Replay' })
    await replay.getByRole('button', { name: 'Record aggregates' }).click()
    await expect(replay.getByText(/^[1-9] recorded frames?$/)).toBeVisible()
    await inspector.getByText('Public components', { exact: true }).click()
    const route = inspector.locator('details.component').filter({ has: page.getByText('slg.route', { exact: true }) })
    await route.locator('summary').click()
    await expect(route.locator('pre')).toContainText('"status":"idle"')
    const actualSample = page.waitForResponse(async (response) => {
      if (!response.ok() || new URL(response.url()).pathname !== '/studio/v1/worlds/overview') return false
      const sample = await response.json()
      return BigInt(sample.spaces?.[0]?.positionedTimers ?? '0') > 0n
    }, { timeout: 10_000 })
    await toggle.click()
    await page.getByRole('button', { name: 'Playground' }).last().click()
    await page.getByLabel('Speed', { exact: true }).fill('6')
    await page.getByRole('button', { name: 'March', exact: true }).click()
    await expect(page.getByText('march · Accepted')).toBeVisible()
    await expect(movement).toContainText('· 1 mover')
    await expect(population.getByText('Planned movers: 1', { exact: true })).toBeVisible()
    await expect(route.locator('pre')).toContainText('"status":"marching"')
    const timers = inspector.locator('details').filter({ has: page.getByText(/Pending plan timers/) })
    await expect(timers.getByText('slg.march', { exact: true }).first()).toBeVisible()
    await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
    const { spaces: [space] } = await (await actualSample).json()
    expect(space.plannedMovers).toBe('1')
    expect(space.scheduledMovers).toBeUndefined()
    const positions = space.cellPopulations.filter((cell: { pendingTimers: string }) => BigInt(cell.pendingTimers) > 0n)
    const expectedCells = positions.map((cell: { cellId: string }) => cell.cellId).join(',')
    expect(positions.reduce((sum: bigint, cell: { pendingTimers: string }) => sum + BigInt(cell.pendingTimers), 0n)).toBe(BigInt(space.positionedTimers))
    await expect(hotspots.getByRole('status')).toHaveText(space.positionedTimers + ' positioned pending timers')
    await expect(canvas).toHaveAttribute('data-timer-hotspot-cells', expectedCells)
    await page.screenshot({ path: info.outputPath('runtime-timer-hotspots.png') })
    await expect(hotspots.getByRole('status')).toHaveText('0 positioned pending timers', { timeout: 15_000 })
    await expect(movement).toContainText('· 0 movers')
    await expect(population.getByText('Planned movers: 0', { exact: true })).toBeVisible()
    await expect(canvas).not.toHaveAttribute('data-timer-hotspot-cells', /.+/)
    await toggle.click()
    await expect(hotspots).toHaveCount(0)
    await page.getByRole('button', { name: 'Replay', exact: true }).click()
    await replay.getByRole('button', { name: 'Stop recording' }).click()
    await replay.getByRole('slider', { name: 'Replay position' }).press('End')
    await expect(replay.getByTestId('recorded-tile-coverage')).toContainText('Planned movers: 0')
    const download = page.waitForEvent('download')
    await replay.getByRole('button', { name: 'Export recording' }).click()
    const recording = await readRecording(await readFile((await (await download).path())!, 'utf8'))
    expect(recording.integrity).toBe('verified')
    const samples = recording.archive.entries.flatMap(({ frame }) => frame.type === 'spatial-tiles' ? [frame] : [])
    expect(samples.map((frame) => frame.window.population)).toEqual(samples.map(() => 'scheduled-position-movers'))
    const populations = samples.map((frame) => frame.tileFrame.page.logicalCount)
    expect(populations[0]).toBe('0')
    expect(populations).toContain('1')
    expect(populations.at(-1)).toBe('0')
    await inspector.getByRole('button', { name: 'Find entity events' }).click()
    const timeline = page.getByRole('region', { name: 'Event Timeline' })
    await expect(timeline.getByLabel('Event scope field')).toHaveValue('entityId')
    await expect(timeline.getByLabel('Event scope filter')).toHaveValue(actor)
    const firedTimer = timeline.locator('details.event').filter({ has: page.getByText('timer.fired', { exact: true }) }).first()
    await expect(firedTimer.getByText('Runtime', { exact: true })).toBeVisible()
    await firedTimer.locator('summary').click()
    expect(JSON.parse((await firedTimer.locator('pre').textContent())!)).toMatchObject({
      entityId: actor, eventOrigin: 'native.runtime', type: 'timer.fired',
    })
  } finally {
    await page.request.delete(sandboxOrigin + '/studio/v1/scenario', { headers: { Origin: sandboxOrigin } })
  }
})

test('runs an isolated Test Lab and records an observation replay', async ({ page }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const catalog = '**/studio/v1/verify/catalog'
  let release: () => void = () => {}
  const held = new Promise<void>((resolve) => { release = resolve })
  await page.route(catalog, async (route) => { await held; await route.continue() })
  await page.getByRole('button', { name: 'Playground' }).last().click()
  await page.getByRole('button', { name: 'Open scenario in Test Lab' }).click()
  const lab = page.getByRole('region', { name: 'Test Lab' })
  const run = lab.getByRole('button', { name: 'Run assertions' })
  try {
    await expect(lab.getByRole('status')).toHaveText('Loading available tests.')
    await expect(run).toBeDisabled()
  } finally {
    release()
  }
  await expect(lab.getByLabel('Test scenario')).toHaveValue('mmo-seamless')
  await expect(run).toBeEnabled()
  await page.unroute(catalog)
  await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
  const samples = page.getByRole('table', { name: 'Runtime metric samples' })
  await expect(samples.getByRole('cell', { name: 'simulation.tick' })).toBeVisible()
  await page.getByRole('button', { name: 'Verify the current Sandbox scenario' }).click()
  await expect(lab.getByLabel('Test scenario')).toHaveValue('mmo-seamless')
  await run.click()
  await expect(lab.getByText(/commit crossing command · command/)).toBeVisible()
  await expect(lab.getByText(/release sandbox resources · cleanup/)).toBeVisible()
  await expect(lab.getByRole('status')).toHaveText(/Passed/, { timeout: 8000 })
  await expect(lab.getByText('advance authority and Epoch')).toBeVisible()
  await lab.getByText('Runtime evidence', { exact: true }).click()
  await expect(lab.getByRole('list', { name: 'Captured native events' }).locator('summary').filter({ hasText: 'spatial.cell.changed' })).toBeVisible()
  await expect(lab.getByRole('list', { name: 'Captured runtime metrics' }).getByText(/simulation.time/)).toBeVisible()

  await lab.getByRole('button', { name: 'Open live viewport recording' }).click()
  const replay = page.getByRole('region', { name: 'Observation Replay' })
  await expect(replay.getByRole('button', { name: 'Record viewport' })).toBeEnabled()
  await page.getByRole('button', { name: 'Test Lab', exact: true }).click()
  await lab.getByLabel('Test scenario').selectOption('suite:local-regressions')
  await lab.getByRole('button', { name: 'Run assertions' }).click()
  await expect(lab.getByRole('status')).toHaveText(/·.*sandbox|·.*actor|·.*command/, { timeout: 4000 })
  await expect(lab.getByRole('status')).toHaveText(/Passed/, { timeout: 12_000 })
  await expect(lab.getByRole('region', { name: 'slg-sticky', exact: true })
    .getByText('retain original authority and Epoch')).toBeVisible()

  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  await page.getByRole('button', { name: 'Test Lab', exact: true }).click()
  await lab.getByText('Recent runs', { exact: true }).click()
  await lab.getByRole('button', { name: 'local-regressions', exact: true }).click()
  await expect(lab.getByRole('region', { name: 'slg-march', exact: true })).toBeVisible()
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  await page.getByRole('button', { name: 'Record viewport' }).click()
  await expect(page.getByText(/[2-9][0-9]* recorded frames/)).toBeVisible()
  await page.getByRole('button', { name: 'Stop recording' }).click()
  await expect(page.getByLabel('Recorded viewport map')).toBeVisible()
  await expect(page.getByText('Recorded sample')).toBeVisible()
  const position = replay.getByRole('slider', { name: 'Replay position' })
  await replay.press('ArrowRight')
  await expect(position).toHaveValue('1')
  await replay.press('Shift+ArrowLeft')
  await expect(position).toHaveValue('0')
  await replay.getByLabel('Playback speed').selectOption('0.25')
  await replay.press('Space')
  await expect(replay.getByRole('button', { name: 'Pause replay' })).toBeVisible()
  await replay.press('Space')
  await expect(replay.getByRole('button', { name: 'Play recording' })).toBeVisible()
  await page.getByRole('button', { name: 'Playground' }).last().click()
  await page.getByRole('button', { name: 'Unload', exact: true }).click()
})

test.afterEach(async ({ request }) => {
  await request.delete('/studio/v1/scenario', { headers: { Origin: sandboxOrigin } })
})

test('opens the AOI and Ghost Playground preset in the same real Test Lab registry', async ({ page }) => {
  test.setTimeout(45_000)
  await page.goto('/#/world')
  await page.getByLabel('Scenario', { exact: true }).selectOption({ label: 'AOI and Ghost' })
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const current = await (await page.request.get('/studio/v1/capabilities')).json()
  expect(current).toMatchObject({ worldId: 'mmo-aoi-ghost', scenario: { definition: { id: 'mmo-aoi-ghost' } } })
  await page.getByRole('button', { name: 'Playground', exact: true }).click()
  await page.getByRole('button', { name: 'Open scenario in Test Lab' }).click()
  const lab = page.getByRole('region', { name: 'Test Lab' })
  await expect(lab.getByLabel('Test scenario')).toHaveValue('mmo-aoi-ghost')
  await lab.getByRole('button', { name: 'Run assertions' }).click()
  await expect(lab.getByRole('status')).toHaveText(/Passed/, { timeout: 12_000 })
  await expect(lab.getByText('verify canonical Ghost replica and creation event')).toBeVisible()
  await expect(lab.getByText('verify player AOI membership changed')).toBeVisible()
  await lab.getByText('Runtime evidence', { exact: true }).click()
  await expect(lab.getByRole('list', { name: 'Captured native events' })).toContainText('ghost.created')
})

test('runs the Playground large-world experiment against a real independent Runtime', async ({ page }) => {
  test.setTimeout(45_000)
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Playground', exact: true }).click()
  await expect(page.getByRole('button', { name: 'Worker Failure and Recovery', exact: true })).toHaveCount(0)
  const before = await (await page.request.get('/studio/v1/capabilities')).json()
  await page.getByRole('button', { name: 'Large Scale World', exact: true }).click()
  const lab = page.getByRole('region', { name: 'Load Lab' })
  await expect(lab.getByLabel('World entities')).toHaveValue('100000')
  await expect(lab.getByLabel('Viewport entities')).toHaveValue('1000')
  await lab.getByLabel('Phase duration (ms)').fill('1000')
  const result = page.waitForResponse((response) => response.url().endsWith('/studio/v1/load/run') && response.ok())
  await lab.getByRole('button', { name: 'Run benchmark' }).click()
  await page.getByRole('button', { name: 'Load Lab', exact: true }).click()
  await expect(lab.getByRole('status')).toHaveText('Benchmark complete', { timeout: 25_000 })
  const { report } = await (await result).json()
  expect(report.config).toMatchObject({ entities: 100000, visible: 1000, movers: 1000, observers: 8 })
  const observation = report.phases.find((phase: { mode: string }) => phase.mode === 'studio-stream')
  expect(observation).toMatchObject({ observedEntities: 1000, streamSnapshots: 1 })
  expect(observation.streamDeltas).toBeGreaterThan(0)
  const after = await (await page.request.get('/studio/v1/capabilities')).json()
  expect(after.scenario.instanceId).toBe(before.scenario.instanceId)
})

test('measures a real local Runtime and exports Load Lab evidence', async ({ page }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Load Lab' }).click()
  const lab = page.getByRole('region', { name: 'Load Lab' })
  await lab.getByLabel('Phase duration (ms)').fill('1000')
  await lab.getByLabel('Runtime AOI observers').fill('2')
  await lab.getByLabel('AOI radius').fill('24')
  const opened = page.waitForResponse(async (response) => response.url().endsWith('/studio/v1/load/status') &&
    response.ok() && Boolean((await response.json()).active))
  const finished = page.waitForResponse((response) => response.url().endsWith('/studio/v1/load/run') && response.ok())
  await lab.getByRole('button', { name: 'Run benchmark' }).click()
  await expect(lab.getByTestId('load-current-ticks')).toHaveText(/^[1-9][0-9]*$/)
  await expect(lab.getByTestId('load-current-samples')).toHaveText(/^[1-9][0-9]*$/)
  await page.route('**/studio/v1/load/status', (route) => route.abort('failed'), { times: 1 })
  await expect(lab.getByRole('alert')).toContainText('Showing stale benchmark progress.')
  await expect(lab.getByTestId('load-current-samples')).toHaveText(/^[1-9][0-9]*$/)
  await expect(lab.getByRole('alert')).toHaveCount(0)
  const { id, startedAt } = (await (await opened).json()).active
  expect((await (await finished).json()).run).toEqual({ id, startedAt })
  await expect(lab.getByRole('status')).toHaveText('Benchmark complete', { timeout: 12_000 })
  const comparison = lab.getByRole('table', { name: 'Runtime and Management comparison' })
  await expect(comparison.getByRole('columnheader', { name: 'AOI pulls' })).toBeVisible()
  const runtime = comparison.getByRole('row', { name: /^Runtime only/ })
  await expect(runtime.getByRole('cell').nth(-2)).toHaveText(/^[1-9][0-9]*$/)
  await expect(runtime.getByRole('cell').last()).toHaveText(/^[1-9][0-9]* \/ [1-9][0-9]* \/ [0-9]+$/)
  await expect(comparison.getByRole('row', { name: /^Management idle/ })).toBeVisible()
  await expect(comparison.getByRole('row', { name: /^Active viewport/ })).toContainText('100')
  await expect(comparison.getByRole('row', { name: /^Studio connected/ })).toBeVisible()
  await expect(comparison.getByRole('row', { name: /^Studio WebSocket/ })).toContainText('100')
  const download = page.waitForEvent('download')
  await lab.getByRole('button', { name: 'Export CSV' }).click()
  expect((await download).suggestedFilename()).toBe('worldfabric-local-benchmark.csv')
  await page.getByRole('button', { name: 'Event Timeline' }).click()
  await page.getByRole('button', { name: 'Load Lab' }).click()
  const history = lab.getByRole('table', { name: 'Benchmark history' })
  await history.getByRole('row').filter({ hasText: 'Passed' }).getByRole('button', { name: 'Open report' }).first().click()
  await expect(comparison.getByRole('row', { name: /^Studio WebSocket/ })).toContainText('100')

  await lab.getByRole('button', { name: 'Run benchmark' }).click()
  await expect(lab.getByTestId('load-current-ticks')).toHaveText(/^[1-9][0-9]*$/)
  await lab.getByRole('button', { name: 'Cancel benchmark' }).click()
  await expect(history.getByText('Cancelled', { exact: true })).toBeVisible()
  await expect(lab.getByRole('button', { name: 'Run benchmark' })).toBeEnabled()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
})

if (process.env.WF_STUDIO_WIDE_LOAD_E2E === '1') {
  test('compares two complete wide viewport consumers in Load Lab', async ({ page }) => {
    await page.goto('/#/world')
    await page.getByRole('button', { name: 'Load scenario' }).click()
    await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
    await page.getByRole('button', { name: 'Load Lab' }).click()
    const lab = page.getByRole('region', { name: 'Load Lab' })
    await lab.getByLabel('World entities').selectOption('100000')
    await lab.getByLabel('Viewport entities').selectOption('10000')
    await lab.getByLabel('Entity layout').selectOption('clustered')
    await lab.getByLabel('Active movers').fill('10000')
    await lab.getByLabel('API consumers').fill('2')
    await lab.getByLabel('Runtime AOI observers').fill('32')
    await lab.getByLabel('AOI radius').fill('64')
    const result = page.waitForResponse((response) =>
      response.url().endsWith('/studio/v1/load/run') && response.request().method() === 'POST',
    )
    await lab.getByRole('button', { name: 'Run benchmark' }).click()
    await expect(lab.getByRole('status')).toHaveText('Benchmark complete', { timeout: 24_000 })
    const response = await result
    expect(response.ok()).toBe(true)
    const { report } = await response.json()
    expect(report.config).toMatchObject({ entities: 100000, visible: 10000, movers: 10000, consumers: 2, layout: 'clustered' })
    expect(report.phases.map((phase: { mode: string }) => phase.mode)).toEqual([
      'runtime-only', 'management-idle', 'management-live', 'studio-idle', 'studio-stream',
    ])
    expect(report.phases[2]).toMatchObject({ observedEntities: 10000 })
    expect(report.phases[2].pageRequests).toBe(20 * report.phases[2].viewSamples)
    expect(report.phases[4]).toMatchObject({ observedEntities: 10000, streamSnapshots: 2 })
    expect(report.phases[4].streamDeltas).toBeGreaterThan(0)
    expect(report.phases[4].streamPayloadBytes).toBeGreaterThan(0)
    const comparison = lab.getByRole('table', { name: 'Runtime and Management comparison' })
    await expect(comparison.getByRole('row', { name: /^Studio WebSocket/ }).getByRole('cell', { name: '10000', exact: true })).toBeVisible()
    await expect(lab.getByText('Clustered layout', { exact: true })).toBeVisible()
  })
}

async function waitForRecordedCrossing(page: Page, actor: string) {
  // This Timeline event arrives in the same viewport delta that the recorder captures.
  await page.getByRole('button', { name: 'Event Timeline', exact: true }).click()
  const timeline = page.getByRole('region', { name: 'Event Timeline' })
  await timeline.getByLabel('Event scope field').selectOption('entityId')
  await timeline.getByLabel('Event scope filter').fill(actor)
  const event = timeline.locator('details.event > summary').getByText('observed.authority.changed', { exact: true })
  await expect(event).toBeVisible()
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
}

test('seeks a recorded Runtime delta and verifies imported recording integrity', async ({ page, request }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const caps = await (await request.get('/studio/v1/capabilities')).json()
  const actor = caps.scenario.actor
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  const replay = page.getByRole('region', { name: 'Observation Replay' })
  await replay.getByRole('button', { name: 'Record viewport' }).click()
  await expect(replay.getByText(/^[1-9]\d* recorded frames$/)).toBeVisible()
  const move = await request.post('/studio/v1/command', {
    headers: { Origin: sandboxOrigin },
    data: { instanceId: caps.scenario.instanceId, id: 'recorded-crossing', action: 'move', vector: { X: 4, Y: 0 } },
  })
  await expect(move).toBeOK()
  expect((await move.json()).accepted).toBe(true)
  await waitForRecordedCrossing(page, actor)
  await replay.getByRole('button', { name: 'Stop recording' }).click()
  const seek = replay.getByLabel('Replay position')
  await expect(seek).toHaveAttribute('title', /Seek recording backward \(.*\) · Seek recording forward \(.*\)/)
  await expect(replay.getByRole('button', { name: 'Play recording' })).toHaveAttribute('title', /Play or pause recording \(Space\)/)
  const finalFrame = Number(await seek.getAttribute('max'))
  expect(finalFrame).toBeGreaterThan(2)
  await seek.press('ArrowRight')
  await expect(seek).toHaveValue('1')
  await seek.press('ArrowLeft')
  await expect(seek).toHaveValue('0')
  await seek.press('ArrowRight')
  await seek.press('Shift+ArrowRight')
  await expect(seek).toHaveValue(String(Math.min(11, finalFrame)))
  await seek.press('Shift+ArrowLeft')
  await expect(seek).toHaveValue(String(Math.max(0, Math.min(11, finalFrame) - 10)))
  await seek.press('Home')
  await expect(seek).toHaveValue('0')
  const recordedEventSearch = replay.getByLabel('Find recorded events')
  await recordedEventSearch.press('Space')
  await expect(recordedEventSearch).toHaveValue(' ')
  await expect(replay.getByRole('button', { name: 'Play recording' })).toBeVisible()
  await expect(seek).toHaveValue('0')
  await seek.press('Space')
  await expect(replay.getByRole('button', { name: 'Pause replay' })).toBeVisible()
  await seek.press('Space')
  await expect(replay.getByRole('button', { name: 'Play recording' })).toBeVisible()
  await seek.press('Home')
  const first = replay.getByLabel('Recorded entity')
  await first.selectOption(actor)
  await expect(replay.getByText(/Authority west/)).toBeVisible()
  await seek.fill((await seek.getAttribute('max'))!)
  await expect(replay.getByText(/Authority east/)).toBeVisible()
  await seek.fill('0')
  await replay.getByLabel('Playback speed').selectOption('0.25')
  await replay.getByRole('button', { name: 'Play recording' }).click()
  await expect(replay.getByRole('button', { name: 'Pause replay' })).toBeVisible()
  await replay.getByRole('button', { name: 'Pause replay' }).click()
  await expect(replay.getByRole('button', { name: 'Play recording' })).toBeVisible()
  await replay.getByRole('button', { name: 'Play recording' }).click()
  await expect(replay.getByRole('button', { name: 'Pause replay' })).toBeVisible()
  await seek.fill((await seek.getAttribute('max'))!)
  await expect(replay.getByText(/Authority east/)).toBeVisible()
  await replay.getByLabel('Find recorded events').fill('observed.authority.changed')
  const match = replay.getByRole('list', { name: 'Recorded event matches' })
    .getByRole('button', { name: 'observed.authority.changed #' + actor, exact: true })
  await match.click()
  await expect(replay.getByText(/Authority east/)).toBeVisible()

  await seek.fill((await seek.getAttribute('max'))!)
  await replay.getByText('Recorded metrics', { exact: true }).click()
  await expect(replay.getByRole('table', { name: 'Recorded metric samples' }).getByText('simulation.tick', { exact: true })).toBeVisible()

  const [download] = await Promise.all([
    page.waitForEvent('download'), replay.getByRole('button', { name: 'Export recording' }).click(),
  ])
  const path = await download.path()
  expect(path).toBeTruthy()
  const { readFile } = await import('node:fs/promises')
  const original = await readFile(path!)
  const packageData = JSON.parse(original.toString('utf8'))
  const { execFile } = await import('node:child_process')
  const { promisify } = await import('node:util')
  const inspection = await promisify(execFile)(process.env.GO ?? 'go',
    ['run', './cmd/wfctl', 'recordings', 'inspect', '-file', path!], { cwd: '../..', timeout: 10_000 })
  const summary = JSON.parse(inspection.stdout)
  expect(summary).toMatchObject({ worldId: 'mmo-seamless', profile: 'mmo', profileVersion: 'v1', integrity: 'verified' })
  expect(summary.deltas).toBeGreaterThan(0)
  expect(summary.nativeEvents).toBeGreaterThan(0)
  expect(summary.metricSamples).toBeGreaterThan(0)
  const recorded = JSON.parse(packageData.data)
  expect(recorded.profileVersion).toBe('v1')
  const frames = recorded.entries.map((entry: { frame: { type: string; streamId: string } }) => entry.frame)
  const snapshots = frames.filter((frame: { type: string }) => frame.type === 'snapshot')
  expect(snapshots.length).toBeGreaterThan(0)
  expect(summary.snapshots).toBe(snapshots.length)
  expect(new Set(snapshots.map((frame: { streamId: string }) => frame.streamId))).toEqual(
    new Set(frames.map((frame: { streamId: string }) => frame.streamId)),
  )
  expect(recorded.entries.some((entry: { frame: { type: string } }) => entry.frame.type === 'delta')).toBe(true)
  expect(recorded.telemetry.some((point: { kind: string }) => point.kind === 'events')).toBe(true)
  expect(recorded.telemetry.some((point: { kind: string }) => point.kind === 'metrics')).toBe(true)

  const input = replay.locator('input[type=file]')
  packageData.data = packageData.data.replace('mmo-seamless', 'changed-world')
  await input.setInputFiles({
    name: 'tampered.json', mimeType: 'application/json', buffer: Buffer.from(JSON.stringify(packageData)),
  })
  await expect(replay.getByRole('alert')).toHaveText(/SHA-256 integrity/)
  await page.evaluate(() => {
    const digest = SubtleCrypto.prototype.digest
    SubtleCrypto.prototype.digest = async function (...args) {
      await new Promise<void>((resolve) => document.addEventListener('resume-recording-digest', () => resolve(), { once: true }))
      SubtleCrypto.prototype.digest = digest
      return digest.apply(this, args)
    }
  })
  try {
    await input.setInputFiles({ name: 'recording.json', mimeType: 'application/json', buffer: original })
    await expect(replay.getByRole('status')).toHaveText('Checking recording integrity…')
    await expect(replay.getByRole('button', { name: 'Record viewport' })).toBeDisabled()
  } finally {
    await page.evaluate(() => document.dispatchEvent(new Event('resume-recording-digest')))
  }
  await expect(replay.getByRole('status')).toHaveCount(0)
  await expect(replay.getByText(/Integrity verified/)).toBeVisible()
})

test('persists real observation recordings with bounded device retention', async ({ page, request }, info) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const { scenario } = await (await request.get('/studio/v1/capabilities')).json()
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  const replay = page.getByRole('region', { name: 'Observation Replay' })
  const shelf = replay.locator('details.saved-recordings')
  const saved = shelf.getByRole('list', { name: 'Saved observation recordings' })
  const items = saved.getByRole('listitem')
  await shelf.getByText('Saved recordings', { exact: true }).click()
  await expect(shelf.getByText('No saved recordings.')).toBeVisible()

  for (let index = 0; index < 5; index++) {
    await replay.getByRole('button', { name: 'Record viewport' }).click()
    await expect(replay.getByText(/^[1-9]\d* recorded frames$/)).toBeVisible()
    if (index === 4) {
      const move = await request.post('/studio/v1/command', {
        headers: { Origin: new URL(page.url()).origin },
        data: { instanceId: scenario.instanceId, id: 'retained-crossing', action: 'move', vector: { X: 4, Y: 0 } },
      })
      await expect(move).toBeOK()
      expect((await move.json()).accepted).toBe(true)
      await waitForRecordedCrossing(page, scenario.actor)
      if (await shelf.getAttribute('open') === null) await shelf.getByText('Saved recordings', { exact: true }).click()
    }
    await replay.getByRole('button', { name: 'Stop recording' }).click()
    await shelf.getByRole('button', { name: 'Save on this device' }).click()
    await expect(shelf.getByText('Recording saved on this device.')).toBeVisible()
    await expect(items).toHaveCount(Math.min(index + 1, 4))
  }

  await page.reload()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const workspaces = page.getByRole('navigation', { name: 'Workspaces' })
  const recordings = workspaces.getByRole('link', { name: 'Recordings', exact: true })
  await recordings.click()
  await expect(items).toHaveCount(4)
  await shelf.getByRole('searchbox', { name: 'Search recordings by world or space' }).fill('mmo-seamless')
  await items.first().getByRole('button', { name: 'Open saved recording' }).click()
  await expect(replay.getByText(/Integrity verified/)).toBeVisible()
  const seek = replay.getByLabel('Replay position')
  await seek.fill((await seek.getAttribute('max'))!)
  await replay.getByLabel('Recorded entity').selectOption(scenario.actor)
  await expect(replay.getByText(/Authority east/)).toBeVisible()
  await replay.getByLabel('Find recorded events').fill('observed.authority.changed')
  const eventText = 'observed.authority.changed #' + scenario.actor
  await replay.getByRole('list', { name: 'Recorded event matches' }).getByRole('button', { name: eventText, exact: true }).click()
  const event = page.getByTestId('selected-recorded-event')
  await expect(event.locator('summary')).toContainText(eventText)
  await expect(event.locator('pre')).toBeVisible()
  await page.screenshot({ path: info.outputPath('saved-recording-event-en.png') })
  await page.getByRole('combobox', { name: 'Language', exact: true }).selectOption('zh-CN')
  await expect(page.getByLabel('录制的实体')).toHaveValue(scenario.actor)
  await expect(event.locator('summary')).toContainText(eventText)
  await expect(event.locator('pre')).toBeVisible()
  await page.screenshot({ path: info.outputPath('saved-recording-event-zh.png') })
  await page.getByRole('combobox', { name: '语言', exact: true }).selectOption('en-US')
  await items.last().getByRole('button', { name: 'Delete saved recording' }).click()
  await expect(items).toHaveCount(3)

  await page.clock.setFixedTime(Date.now() + 8 * 24 * 60 * 60 * 1000)
  await workspaces.getByRole('link', { name: 'Diagnostics', exact: true }).click()
  await recordings.click()
  await expect(shelf.getByText('No saved recordings.')).toBeVisible()
  const counts = await page.evaluate(async () => {
    const opening = indexedDB.open('worldfabric-observations')
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      opening.onsuccess = () => resolve(opening.result)
      opening.onerror = () => reject(opening.error)
    })
    try {
      const tx = db.transaction(['index', 'data'])
      return await Promise.all(['index', 'data'].map((name) => new Promise<number>((resolve, reject) => {
        const count = tx.objectStore(name).count()
        count.onsuccess = () => resolve(count.result)
        count.onerror = () => reject(count.error)
      })))
    } finally { db.close() }
  })
  expect(counts).toEqual([0, 0])
})

test('shows measured tile query latency in the Runtime-connected Profiler', async ({ page, request }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const caps = await (await request.get('/studio/v1/capabilities')).json()
  const query = new URLSearchParams({ instance: caps.instanceId, world: caps.worldId, space: 'overworld', width: '1', height: '1' })
  const url = '/studio/v1/spatial/tiles?' + query
  for (const _ of [0, 1]) {
    const result = await request.get(url)
    await expect(result).toBeOK()
    expect(Number((await result.json()).logicalCount)).toBeGreaterThan(0)
  }
  query.set('instance', 'restarted-fixture')
  expect((await request.get('/studio/v1/spatial/tiles?' + query)).ok()).toBe(false)
  await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
  const metricName = 'studio.observation.tiles.query_duration'
  const row = page.getByRole('table', { name: 'Runtime metric samples' }).getByRole('row')
    .filter({ has: page.getByRole('cell', { name: metricName, exact: true }) })
  await expect(row.getByRole('cell').nth(2)).toHaveText('2')
  await expect(row.getByRole('cell').nth(5)).toHaveText('studio.server')
  await page.getByLabel('Metric', { exact: true }).selectOption(metricName)
  const histogram = page.getByRole('table', { name: 'overworld histogram' })
  await expect(histogram.getByRole('caption')).toContainText('2 samples')
  const counts = await histogram.locator('tbody tr td:last-child').allTextContents()
  expect(counts.reduce((sum, value) => sum + Number(value), 0)).toBe(2)
})

test('shows actual Runtime tile maintenance after moving the Sandbox actor', async ({ page, request }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const caps = await (await request.get('/studio/v1/capabilities')).json()
  await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
  const table = page.getByRole('table', { name: 'Runtime metric samples' })
  const metric = (name: string) => table.getByRole('row')
    .filter({ has: page.getByRole('cell', { name: 'spatial.tiles.maintenance.' + name, exact: true }) })
  const operations = metric('operations')
  const elapsed = metric('elapsed')
  await expect(operations.getByRole('cell').nth(3)).toHaveText('operation')
  await expect(elapsed.getByRole('cell').nth(3)).toHaveText('nanosecond')
  const beforeOperations = Number(await operations.getByRole('cell').nth(2).textContent())
  const beforeElapsed = Number(await elapsed.getByRole('cell').nth(2).textContent())
  expect(beforeOperations).toBeGreaterThan(0)
  expect(beforeElapsed).toBeGreaterThan(0)
  const result = await request.post('/studio/v1/command', {
    headers: { Origin: sandboxOrigin },
    data: { instanceId: caps.scenario.instanceId, id: 'tile-metric-motion', action: 'move', vector: { X: 4, Y: 0 } },
  })
  await expect(result).toBeOK()
  expect((await result.json()).accepted).toBe(true)
  await expect.poll(async () => Number(await operations.getByRole('cell').nth(2).textContent())).toBeGreaterThan(beforeOperations)
  await expect.poll(async () => Number(await elapsed.getByRole('cell').nth(2).textContent())).toBeGreaterThan(beforeElapsed)
})

test('re-executes an actual fixed-Tick simulation and identifies input divergence', async ({ page, request }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const connection = await (await request.get('/studio/v1/capabilities')).json()
  const query = new URLSearchParams({ instance: connection.instanceId, world: connection.worldId, space: 'overworld', entity: connection.scenario.actor })
  const readPlayer = async () => {
    const response = await request.get('/studio/v1/observers/player?' + query)
    expect(response.ok(), await response.text()).toBe(true)
    return (await response.json()).configuration
  }
  const initialObserver = await readPlayer()
  const mutations: string[] = []
  page.on('request', (sent) => {
    if (sent.method() === 'POST') mutations.push(new URL(sent.url()).pathname)
  })
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  await expect(page.getByRole('region', { name: 'Observation Replay' })).toBeVisible()
  await page.getByRole('button', { name: 'Simulation re-execution' }).click()
  await expect(page.getByRole('region', { name: 'Observation Replay' })).toHaveCount(0)
  const replay = page.getByRole('region', { name: 'Deterministic Simulation Replay' })
  await replay.getByLabel('Seed').fill('1729')
  await replay.getByRole('button', { name: 'Record fixed-Tick scenario' }).click()
  await replay.getByRole('button', { name: 'Verify determinism' }).click()
  await expect(replay.getByRole('status')).toHaveText(/Simulation matched/)
  await replay.getByText('Recorded Runtime events', { exact: true }).click()
  await expect(replay.getByText(/authority.local.changed/)).toBeVisible()
  await expect(replay.getByText(/timer.fired.*Timer 2/)).toBeVisible()

  const downloaded = page.waitForEvent('download')
  await replay.getByRole('button', { name: 'Export simulation log' }).click()
  const path = await (await downloaded).path()
  expect(path).toBeTruthy()
  const { readFile } = await import('node:fs/promises')
  const log = JSON.parse(await readFile(path!, 'utf8'))
  log.plan.inputs[2].position.X += 1
  await replay.locator('input[type=file]').setInputFiles({
    name: 'changed-input.json', mimeType: 'application/json', buffer: Buffer.from(JSON.stringify(log)),
  })
  await replay.getByRole('button', { name: 'Verify determinism' }).click()
  await expect(replay.getByRole('status')).toHaveText(/Simulation diverged/)
  await expect(replay.getByText(/First difference at input 3/)).toBeVisible()
  await replay.getByRole('button', { name: 'Re-execute inputs', exact: true }).click()
  await expect(replay.getByRole('status')).toHaveText('Input re-execution · 6 inputs executed')
  await expect(replay.getByText(/First difference/)).toHaveCount(0)
  expect(mutations).toEqual([
    '/studio/v1/replay/simulation/record', '/studio/v1/replay/simulation/verify', '/studio/v1/replay/simulation/verify',
    '/studio/v1/replay/simulation/execute',
  ])
  expect(await readPlayer()).toEqual(initialObserver)
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Observation playback' }).click()
  await expect(page.getByRole('region', { name: 'Observation Replay' })).toBeVisible()
  const denied = await request.post(attachedOrigin + '/studio/v1/replay/simulation/record', {
    headers: { Origin: attachedOrigin }, data: { seed: '1729' },
  })
  expect(denied.status()).toBe(501)
  const deniedExecution = await request.post(attachedOrigin + '/studio/v1/replay/simulation/execute', {
    headers: { Origin: attachedOrigin }, data: log.plan,
  })
  expect(deniedExecution.status()).toBe(501)
  expect(await denied.json()).toMatchObject({ code: 'unsupported' })
})

test('executes a configured project scenario with the same real Test Lab executor', async ({ page, request }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Test Lab', exact: true }).click()
  const lab = page.getByRole('region', { name: 'Test Lab' })
  await lab.getByLabel('Test scenario').selectOption('project-east-crossing')
  await expect(lab.getByText(/seeded MMO scout advances its authority Epoch/)).toBeVisible()
  await lab.getByRole('button', { name: 'Run assertions' }).click()
  await expect(lab.getByRole('status')).toHaveText(/Passed/, { timeout: 8_000 })
  await expect(lab.getByText(/east-authority · assertion/)).toBeVisible()
  await expect(lab.getByText(/release sandbox resources · cleanup/)).toBeVisible()
  await lab.getByText('Runtime evidence', { exact: true }).click()
  await expect(lab.getByRole('list', { name: 'Captured native events' }).locator('summary').filter({ hasText: 'authority.local.changed' })).toBeVisible()
  const measurements = lab.getByRole('list', { name: 'Scenario measurements' })
  await expect(measurements.getByText(/scenario.seed · 18446744073709551615/)).toBeVisible()
  await expect(measurements.getByText(/initial.aoi.radius · 2 world units/)).toBeVisible()
  const response = await request.get('/studio/v1/verify/history')
  expect(response.ok(), await response.text()).toBe(true)
  const [reported] = await response.json()
  expect(reported.scenario).toMatchObject({
    scenario: 'project-east-crossing', passed: true,
    evidence: { events: [expect.objectContaining({ type: 'authority.local.changed', logicalTick: expect.any(String) })] },
  })
  expect(reported.scenario.evidence.events[0].instanceId).toBe(reported.scenario.instanceId)
  const download = page.waitForEvent('download')
  const junitLink = lab.getByRole('link', { name: 'Export JUnit' })
  const junitURL = await junitLink.getAttribute('href')
  await junitLink.click()
  expect((await download).suggestedFilename()).toBe('worldfabric-test-' + reported.id + '.xml')
  const junit = await request.get(junitURL!)
  expect(junit.ok()).toBe(true)
  const junitReport = await page.evaluate((payload) => {
    const document = new DOMParser().parseFromString(payload, 'application/xml')
    const root = document.documentElement
    return { name: root.getAttribute('name'), cases: [...root.querySelectorAll('testcase')].map((row) => row.getAttribute('name')),
      failures: root.getAttribute('failures') }
  }, await junit.text())
  expect(junitReport).toEqual({
    name: reported.scenario.scenario, cases: reported.scenario.steps.map((step: { id: string }) => step.id), failures: '0',
  })
  await page.getByRole('button', { name: 'Playground' }).last().click()
  await expect(page.getByLabel('Scenario').getByRole('option', { name: 'Project eastward crossing' })).toHaveCount(0)
  await page.getByRole('button', { name: 'Unload', exact: true }).click()
})

test('reports real failed and capability-blocked Test Lab outcomes with cleanup and JUnit', async ({ page, request }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Test Lab', exact: true }).click()
  const lab = page.getByRole('region', { name: 'Test Lab' })
  const cases = [
    { id: 'project-premature-east-authority', state: 'Failed', step: 'project-premature-east-authority',
      detail: 'has authority west at Epoch', junit: 'failure' },
    { id: 'project-requires-managed-runtime', state: 'Blocked', step: 'capabilities',
      detail: 'required runtime capability unavailable: managed-runtime', junit: 'skipped' },
  ]
  for (const outcome of cases) {
    await lab.getByLabel('Test scenario').selectOption(outcome.id)
    await lab.getByRole('button', { name: 'Run assertions' }).click()
    await expect(lab.getByRole('status')).toHaveText(new RegExp('^' + outcome.state))
    await expect(lab.getByText(outcome.detail, { exact: false })).toBeVisible()
    await expect(lab.getByText(/release sandbox resources · cleanup/)).toBeVisible()
    const history = await request.get('/studio/v1/verify/history')
    const [run] = await history.json()
    expect(run.scenario).toMatchObject({ scenario: outcome.id, status: outcome.state.toLowerCase(), passed: false,
      steps: expect.arrayContaining([expect.objectContaining({
        id: outcome.step, status: outcome.state.toLowerCase(), details: expect.stringContaining(outcome.detail),
      }), expect.objectContaining({ id: 'cleanup', status: 'passed' })]) })
    const junit = await request.get((await lab.getByRole('link', { name: 'Export JUnit' }).getAttribute('href'))!)
    expect(junit.ok()).toBe(true)
    expect(await junit.text()).toContain('<' + outcome.junit + ' message=')
  }
  const unsupported = await page.evaluate(async () => {
    return (await fetch('/studio/v1/verify/watch', { method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ experiment: 'worker-link-recovery', confirm: true }) })).status
  })
  expect(unsupported).toBe(501)
  await expect(lab.getByRole('option', { name: 'Worker command link delay and recovery' })).toHaveCount(0)
})

test('runs a project suite with the built-in Scenario Framework in Test Lab', async ({ page, request }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Test Lab', exact: true }).click()
  const lab = page.getByRole('region', { name: 'Test Lab' })
  await lab.getByLabel('Test scenario').selectOption('suite:project-authority-regressions')
  await lab.getByRole('button', { name: 'Run assertions' }).click()
  await expect(lab.getByRole('status')).toHaveText(/Passed/, { timeout: 12_000 })
  await expect(lab.getByRole('region', { name: 'project-east-crossing', exact: true })
    .getByText(/east-authority · assertion/)).toBeVisible()
  await expect(lab.getByRole('region', { name: 'slg-sticky', exact: true })
    .getByText('retain original authority and Epoch')).toBeVisible()
  const response = await request.get('/studio/v1/verify/history')
  expect(response.ok()).toBe(true)
  const [entry] = await response.json()
  expect(entry.suite.reports.map((item: { scenario: string }) => item.scenario)).toEqual(['project-east-crossing', 'slg-sticky'])
  expect(new Set(entry.suite.reports.map((item: { instanceId: string }) => item.instanceId)).size).toBe(2)
  const junitURL = await lab.getByRole('link', { name: 'Export JUnit' }).getAttribute('href')
  const junit = await request.get(junitURL!)
  expect(junit.ok()).toBe(true)
  const xml = await junit.text()
  expect(xml).toContain('project-east-crossing')
  expect(xml).toContain('slg-sticky')
})

test('blocks project game input when the isolated Runtime lacks required resources', async ({ page, request }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Test Lab', exact: true }).click()
  const lab = page.getByRole('region', { name: 'Test Lab' })
  await lab.getByLabel('Test scenario').selectOption('project-required-resources-unavailable')
  await lab.getByRole('button', { name: 'Run assertions' }).click()
  await expect(lab.getByRole('status')).toHaveText(/Blocked/)
  await expect(lab.getByText(/at least 7 entities required, Runtime reported 6/)).toBeVisible()
  await expect(lab.getByText(/release sandbox resources · cleanup/)).toBeVisible()
  await lab.getByText('Runtime evidence', { exact: true }).click()
  await expect(lab.getByRole('list', { name: 'Scenario measurements' })
    .getByText('resources.entities · 6 entities · management.snapshot')).toBeVisible()
  const response = await request.get('/studio/v1/verify/history')
  expect(response.ok()).toBe(true)
  const [entry] = await response.json()
  expect(entry.scenario.status).toBe('blocked')
  expect(entry.scenario.steps.map((step: { id: string }) => step.id)).toEqual([
    'initialize', 'capabilities', 'required-resources', 'cleanup',
  ])
})

test('uses the project deadline for a real crossing longer than the built-in deadline', async ({ page, request }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Test Lab', exact: true }).click()
  const lab = page.getByRole('region', { name: 'Test Lab' })
  await lab.getByLabel('Test scenario').selectOption('project-slow-east-crossing')
  await lab.getByRole('button', { name: 'Run assertions' }).click()
  await expect(lab.getByRole('status')).toHaveText(/Passed/, { timeout: 18_000 })
  const response = await request.get('/studio/v1/verify/history')
  expect(response.ok()).toBe(true)
  const [entry] = await response.json()
  const awaitCrossing = entry.scenario.steps.find((step: { id: string }) => step.id === 'project-await-slow-crossing')
  expect(awaitCrossing.passed).toBe(true)
  expect(Date.parse(awaitCrossing.finishedAt) - Date.parse(awaitCrossing.startedAt)).toBeGreaterThan(6_000)
})

test('runs the shared performance regression with a real Runtime in Test Lab', async ({ page }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Test Lab', exact: true }).click()
  const lab = page.getByRole('region', { name: 'Test Lab' })
  await lab.getByLabel('Test scenario').selectOption('performance-regression')
  await lab.getByRole('button', { name: 'Run assertions' }).click()
  await expect(lab.getByRole('status')).toHaveText(/Passed/, { timeout: 15_000 })
  await expect(lab.getByText('Verify real Tick cadence and work budget')).toBeVisible()
  await lab.getByText('Runtime evidence', { exact: true }).click()
  const evidence = lab.getByRole('list', { name: 'Scenario measurements' })
  await expect(evidence.getByText(/runtime-only.completed_ticks/)).toBeVisible()
  await expect(evidence.getByText(/management-live.management_response_p95/)).toBeVisible()
  const download = page.waitForEvent('download')
  await lab.getByRole('link', { name: 'Export JUnit' }).click()
  expect((await download).suggestedFilename()).toContain('.xml')
})

test('runs the shared Debug Observer configuration scenario in Test Lab', async ({ page }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Test Lab', exact: true }).click()
  const lab = page.getByRole('region', { name: 'Test Lab' })
  await lab.getByLabel('Test scenario').selectOption('debug-observer-configuration')
  await lab.getByRole('button', { name: 'Run assertions' }).click()
  await expect(lab.getByRole('status')).toHaveText(/Passed/)
  await expect(lab.getByText('Resolve competing revisions and verify the resync baseline', { exact: false })).toBeVisible()
  await expect(lab.getByText('Remove both observers and verify their slots are released', { exact: false })).toBeVisible()
  await lab.getByText('Runtime evidence', { exact: true }).click()
  const native = lab.getByRole('list', { name: 'Captured native events' })
  await expect(native.locator('summary').filter({ hasText: /^observer\.configuration\.changed/ }).first()).toBeVisible()
  await expect(native.locator('summary').filter({ hasText: /^authority\.local\.changed/ })).toBeVisible()
  const archived = page.waitForEvent('download')
  await lab.getByRole('link', { name: 'Export JUnit' }).click()
  expect((await archived).suggestedFilename()).toContain('.xml')
})

test('retries the real guard strike once and verifies the same fixture in Test Lab', async ({ page }) => {
  await page.goto('/#/world')
  await page.getByLabel('Scenario', { exact: true }).selectOption('mmo-idempotent-command')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'npc #2', exact: true }).click()
  await page.getByText('Public components', { exact: true }).click()
  const health = page.locator('details.component').filter({ has: page.getByText('mmo.health', { exact: true }) })
  await health.locator('summary').click()
  await expect(health.locator('pre')).toHaveText('100')
  await page.getByRole('button', { name: 'Playground' }).last().click()
  await page.getByRole('button', { name: 'Strike guard' }).click()
  const attempt = page.getByText('strike · Accepted', { exact: true }).locator('..')
  await expect(attempt).toBeVisible()
  const command = await attempt.locator('code').innerText()
  await expect(health.locator('pre')).toHaveText('90')
  await page.getByRole('button', { name: 'Retry same ID' }).click()
  await expect(attempt.locator('code')).toHaveText(command)
  await expect(health.locator('pre')).toHaveText('90')

  await page.getByRole('button', { name: 'Test Lab', exact: true }).click()
  const lab = page.getByRole('region', { name: 'Test Lab' })
  await lab.getByLabel('Test scenario').selectOption('mmo-idempotent-command')
  await lab.getByRole('button', { name: 'Run assertions' }).click()
  await expect(lab.getByRole('status')).toHaveText(/Passed/)
  await expect(lab.getByText('verify a single native command commit')).toBeVisible()
  await lab.getByText('Runtime evidence', { exact: true }).click()
  await expect(lab.getByRole('list', { name: 'Scenario measurements' }).getByText(/retry_health.*90/)).toBeVisible()
})

test('renders the SLG troop fog view and links native visibility transitions', async ({ page }, info) => {
  type FogSample = { sequence: string; bounds: { Min: { X: number; Y: number }; Max: { X: number; Y: number } } }
  const samples = new Map<string, FogSample['bounds']>()
  page.on('response', async (response) => {
    if (new URL(response.url()).pathname !== '/studio/v1/player-view' || !response.ok()) return
    const { sequence, bounds } = await response.json() as FogSample
    if (!bounds) return
    samples.set(sequence, bounds)
    if (samples.size > 16) samples.delete(samples.keys().next().value!)
  })
  await page.goto('/#/world')
  await page.getByLabel('Scenario', { exact: true }).selectOption('slg-sticky')
  const loaded = page.waitForResponse((reply) => reply.url().endsWith('/scenario') && reply.request().method() === 'POST')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  const scenario = await (await loaded).json() as { instanceId: string }
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await expect(page.getByRole('button', { name: 'city #3', exact: true })).toBeVisible()
  await page.getByRole('button', { name: 'Player fog view' }).click()
  await expect(page.getByRole('heading', { name: 'PLAYER FOG VIEW' })).toBeVisible()
  const canvas = page.getByLabel('Live world map')
  await expect(page.getByText('Outside the Runtime observation bounds', { exact: false })).toBeVisible()
  const readCoverage = () => canvas.evaluate((element) => {
    const raw = (element as HTMLCanvasElement).dataset.playerFogCoverage
    return raw ? JSON.parse(raw) as FogSample : undefined
  })
  const matchesRuntimeSample = async () => {
    const coverage = await readCoverage()
    if (!coverage || JSON.stringify(samples.get(coverage.sequence)) !== JSON.stringify(coverage.bounds)) return
    return coverage
  }
  await expect.poll(matchesRuntimeSample).toBeDefined()
  const initialBounds = (await readCoverage())!.bounds
  const players = page.locator('section').filter({ has: page.getByRole('heading', { name: 'PLAYER VISIBILITY' }) })
  await expect(players.getByText('#2', { exact: true })).toBeVisible()
  await expect(players.getByText('#3', { exact: true })).toHaveCount(0)
  const moved = await page.request.post('/studio/v1/command', {
    headers: { Origin: sandboxOrigin },
    data: { instanceId: scenario.instanceId, id: 'browser-fog-march', action: 'march', vector: { X: 19, Y: 0 }, speed: 18 },
  })
  expect(moved.ok()).toBeTruthy()
  expect((await moved.json()).accepted).toBe(true)
  await expect(players.getByText('#4', { exact: true })).toBeVisible({ timeout: 8000 })
  await expect(players.getByText('#2', { exact: true })).toHaveCount(0)
  await expect(players.getByText('#3', { exact: true })).toHaveCount(0)
  await expect.poll(async () => (await matchesRuntimeSample())?.bounds.Min.X ?? initialBounds.Min.X)
    .toBeGreaterThan(initialBounds.Min.X)
  await page.screenshot({ path: info.outputPath('slg-authorized-fog-coverage.png') })
  await page.getByRole('button', { name: 'Admin', exact: true }).click()
  await expect(canvas).not.toHaveAttribute('data-player-fog-coverage', /./)
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Event Timeline' }).click()
  const entered = page.locator('details.event').filter({ has: page.getByText('aoi.enter', { exact: true }) }).filter({ hasText: '#4' }).last()
  const left = page.locator('details.event').filter({ has: page.getByText('aoi.leave', { exact: true }) }).filter({ hasText: '#2' }).last()
  for (const item of [entered, left]) {
    await expect(item.getByText('Runtime', { exact: true })).toBeVisible()
    await item.locator('summary').click()
    await expect(item.locator('pre')).toContainText('slg_troop_camera')
  }
  const enteredEvent = JSON.parse((await entered.locator('pre').textContent())!)
  const leftEvent = JSON.parse((await left.locator('pre').textContent())!)
  expect(enteredEvent.payload.observerRef).toBeTruthy()
  expect(enteredEvent.payload.observerRef).toBe(leftEvent.payload.observerRef)
})

test('pans, zooms, box selects, and follows a real entity through viewport subscriptions', async ({ page }) => {
  const bounds: number[][] = []
  page.on('websocket', (socket) => {
    const url = new URL(socket.url())
    const viewport = url.searchParams.get('bounds')?.split(',').map(Number)
    if (url.pathname !== '/studio/v1/stream' || viewport?.length !== 4 || viewport.some((value) => !Number.isFinite(value))) return
    socket.on('framereceived', ({ payload }) => {
      if (typeof payload === 'string' && JSON.parse(payload).type === 'snapshot') bounds.push(viewport)
    })
  })
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const width = ([minX, , maxX]: number[]) => maxX - minX
  const center = ([minX, , maxX]: number[]) => (minX + maxX) / 2
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  const minimap = explorer.getByRole('button', { name: 'World overview' }).locator('canvas')
  await expect(canvas).toBeVisible()
  await expect(minimap).toBeVisible()
  const response = await page.request.get('/studio/v1/capabilities')
  await expect(response).toBeOK()
  const { bounds: worldBounds } = (await response.json()).spaces[0]
  // A fitted map includes the camera margin. The bounded startup query uses the exact World extent.
  await expect.poll(() => width(bounds.at(-1) ?? [0, 0, 0, 0])).toBeGreaterThan(worldBounds.Max.X - worldBounds.Min.X)
  const first = bounds.at(-1)!
  await canvas.focus()
  const beforeKeyboard = center(first)
  await page.keyboard.down('d')
  await expect.poll(() => center(bounds.at(-1)!)).toBeGreaterThan(beforeKeyboard + 2)
  const filter = explorer.getByLabel('Entity type filter', { exact: true })
  await filter.focus()
  await page.keyboard.up('d')
  await page.keyboard.type('wasd')
  await expect(filter).toHaveValue('wasd')
  await filter.clear()
  await expect.poll(() => center(bounds.at(-1)!)).toBeGreaterThan(beforeKeyboard)
  const afterBlur = center(bounds.at(-1)!)
  await page.keyboard.press('Home')
  await expect.poll(() => center(bounds.at(-1)!)).toBeCloseTo(afterBlur, 1)
  await canvas.press('Home')
  await expect.poll(() => center(bounds.at(-1)!)).toBeCloseTo(beforeKeyboard, 1)
  const beforeZoom = await minimap.evaluate((element: HTMLCanvasElement) => element.toDataURL())
  const rect = (await canvas.boundingBox())!
  const midX = rect.x + rect.width / 2
  const midY = rect.y + rect.height / 2

  await page.mouse.move(midX, midY)
  await page.mouse.wheel(0, -500)
  await expect.poll(() => width(bounds.at(-1)!)).toBeLessThan(width(first) * 0.75)
  await expect.poll(() => minimap.evaluate((element: HTMLCanvasElement) => element.toDataURL())).not.toBe(beforeZoom)

  const zoomed = bounds.at(-1)!
  const cameraCenter = explorer.getByTestId('map-camera-center')
  const stableCenter = await cameraCenter.textContent()
  await expect(cameraCenter).not.toHaveText('—')
  await page.mouse.down()
  await page.mouse.move(midX + 3, midY)
  await page.mouse.up()
  await expect(cameraCenter).toHaveText(stableCenter!)
  expect(bounds.at(-1)).toEqual(zoomed)
  await page.mouse.move(midX, midY)
  await page.mouse.down()
  await page.mouse.move(midX + 80, midY, { steps: 6 })
  await page.mouse.up()
  await expect.poll(() => center(bounds.at(-1)!)).toBeLessThan(center(zoomed) - 5)

  await explorer.getByRole('button', { name: 'Fit world', exact: true }).click()
  await expect.poll(() => width(bounds.at(-1)!)).toBeCloseTo(width(first), 1)
  await canvas.press('v')
  const selectTool = explorer.getByRole('button', { name: '□ Select', exact: true })
  await expect(selectTool).toHaveAttribute('aria-pressed', 'true')
  await page.mouse.move(midX, midY)
  await page.mouse.down({ button: 'middle' })
  await page.mouse.move(midX + 80, midY, { steps: 6 })
  await page.mouse.up({ button: 'middle' })
  await expect.poll(() => center(bounds.at(-1)!)).toBeLessThan(beforeKeyboard - 5)
  const middlePan = center(bounds.at(-1)!)
  await page.keyboard.down('Space')
  await page.mouse.down()
  await page.mouse.move(midX - 80, midY, { steps: 6 })
  await page.mouse.up()
  await page.keyboard.up('Space')
  await expect.poll(() => center(bounds.at(-1)!)).toBeGreaterThan(middlePan + 12)
  await expect(selectTool).toHaveAttribute('aria-pressed', 'true')
  await canvas.press('Home')
  await expect.poll(() => center(bounds.at(-1)!)).toBeCloseTo(beforeKeyboard, 1)
  await page.mouse.move(rect.x + rect.width * .1, rect.y + rect.height * .1)
  await page.mouse.down()
  await page.mouse.move(rect.x + rect.width * .9, rect.y + rect.height * .9, { steps: 6 })
  await page.mouse.up()
  await expect(explorer.getByText(/^[2-9] selected$/)).toBeVisible()
  await canvas.press('Escape')
  await expect(explorer.getByText(/selected$/)).toHaveCount(0)

  await page.getByLabel('Entity ID', { exact: true }).fill('1')
  await page.getByRole('button', { name: 'Find', exact: true }).click()
  await expect(page.getByTestId('authority-cell')).toHaveText('west')
  const follow = explorer.getByRole('button', { name: 'Follow' })
  await expect(follow).toBeEnabled()
  await canvas.press('f')
  await expect.poll(() => center(bounds.at(-1)!)).toBeLessThan(-5)
  await canvas.press('t')
  await expect(follow).toHaveAttribute('aria-pressed', 'true')
  await expect.poll(() => center(bounds.at(-1)!)).toBeLessThan(-5)
  const followed = center(bounds.at(-1)!)
  await page.getByRole('button', { name: 'Playground' }).last().click()
  await page.getByRole('button', { name: 'East', exact: true }).click()
  await expect(page.getByTestId('authority-cell')).toHaveText('east')
  await expect.poll(() => center(bounds.at(-1)!)).toBeGreaterThan(followed + 12)
  await page.getByRole('button', { name: 'Stop movement' }).click()
})

test('extends and toggles real map selections using pointer modifiers', async ({ page }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
  await canvas.press('Home')
  const cap = await (await page.request.get('/studio/v1/capabilities')).json()
  const { id: space, bounds } = cap.spaces[0]
  const query = new URLSearchParams({ world: cap.worldId, instance: cap.instanceId, space })
  const box = (await canvas.boundingBox())!
  const scale = Math.min(box.width / (bounds.Max.X - bounds.Min.X), box.height / (bounds.Max.Y - bounds.Min.Y)) * .83
  const pick = async (id: number) => {
    const response = await page.request.get('/studio/v1/entity/' + id + '?' + query)
    await expect(response).toBeOK()
    const { position } = await response.json()
    return {
      x: box.width / 2 + (position.X - (bounds.Min.X + bounds.Max.X) / 2) * scale,
      y: box.height / 2 - (position.Y - (bounds.Min.Y + bounds.Max.Y) / 2) * scale,
    }
  }
  const primary = await page.evaluate(() => navigator.platform.includes('Mac') ? 'Meta' : 'Control')
  const actor = await pick(1)
  const neighbor = await pick(6)
  const selected = explorer.getByText('2 selected', { exact: true })
  const first = page.getByRole('button', { name: / #1$/ })
  await canvas.click({ position: actor })
  await expect(first).toHaveAttribute('aria-pressed', 'true')
  await canvas.click({ position: neighbor, modifiers: ['Shift'] })
  await expect(selected).toBeVisible()
  await canvas.click({ position: neighbor, modifiers: [primary] })
  await expect(selected).toHaveCount(0)
  await expect(first).toHaveAttribute('aria-pressed', 'true')
  await canvas.click({ position: actor, modifiers: [primary] })
  await expect(first).toHaveAttribute('aria-pressed', 'false')
})

test('opens map actions from the pointer and keyboard without controlling the player', async ({ page }, info) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  await expect(canvas).toBeVisible()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const capabilities = await (await page.request.get('/studio/v1/capabilities')).json()
  const actor = capabilities.scenario.actor as string
  const state = async () => {
    const response = await page.request.get('/studio/v1/player-view?instance=' + capabilities.instanceId)
    await expect(response).toBeOK()
    return response.json()
  }
  const before = await state()
  await page.getByLabel('Entity ID', { exact: true }).fill(actor)
  await page.getByRole('button', { name: 'Find', exact: true }).click()
  await expect(page.getByTestId('authority-cell')).toHaveText('west')
  await canvas.press('f')
  await canvas.press('Escape')

  const box = (await canvas.boundingBox())!
  await canvas.click({ button: 'right', position: { x: box.width / 2, y: box.height / 2 } })
  const menu = explorer.getByRole('menu', { name: 'Map actions' })
  const target = menu.getByRole('menuitem', { name: 'Focus entity #' + actor })
  await expect(target).toBeFocused()
  await page.screenshot({ path: info.outputPath('world-map-context-menu.png') })
  await target.press('ArrowDown')
  await expect(menu.getByRole('menuitem', { name: 'Center map here' })).toBeFocused()
  await menu.getByRole('menuitem', { name: 'Center map here' }).press('Escape')
  await expect(menu).toHaveCount(0)
  await expect(canvas).toBeFocused()
  await canvas.press('Shift+m')
  await expect(menu).toBeVisible()
  await target.press('Enter')
  await expect(menu).toHaveCount(0)
  await expect(page.getByTestId('authority-cell')).toHaveText('west')
  await canvas.press('Escape')
  await canvas.dblclick({ position: { x: box.width / 2, y: box.height / 2 } })
  await expect(page.getByTestId('authority-cell')).toHaveText('west')
  const after = await state()
  const playerPosition = (view: typeof before) => view.visible.find(({ id }: { id: string }) => id === actor).position
  expect(playerPosition(after)).toEqual(playerPosition(before))
  expect(after.aoi.revision).toBe(before.aoi.revision)

  await page.getByRole('button', { name: 'Player AOI', exact: true }).click()
  await canvas.press('Shift+m')
  await expect(menu).toHaveCount(0)
})

test('releases actual map pointer capture when a modal takes focus', async ({ page }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const canvas = page.getByLabel('Live world map')
  const box = (await canvas.boundingBox())!
  const x = box.x + box.width * .72, y = box.y + box.height * .32
  await canvas.evaluate((element) => {
    element.addEventListener('gotpointercapture', (event) => {
      element.dataset.capturedPointer = String((event as PointerEvent).pointerId)
    }, { once: true })
  })
  await page.mouse.move(x, y)
  await page.mouse.down({ button: 'middle' })
  await page.mouse.move(x + 1, y)
  const capture = await canvas.getAttribute('data-captured-pointer')
  expect(capture).toMatch(/^\d+$/)
  expect(await canvas.evaluate((element, pointer) => element.hasPointerCapture(Number(pointer)), capture)).toBe(true)
  const palette = page.getByRole('dialog', { name: 'Command Palette' })
  const primary = await page.evaluate(() => /mac/i.test(navigator.platform) ? 'Meta' : 'Control')
  await page.keyboard.press(primary + '+k')
  await expect(palette).toBeVisible()
  await expect.poll(() => canvas.evaluate((element, pointer) => element.hasPointerCapture(Number(pointer)), capture)).toBe(false)
  const outgoing: string[] = []
  page.on('request', (request) => {
    if (new URL(request.url()).pathname === '/studio/v1/command') outgoing.push(request.url())
  })
  await page.mouse.move(x + 180, y)
  await page.mouse.up({ button: 'middle' })
  await page.keyboard.press('Escape')
  await expect(palette).toHaveCount(0)
  await expect(canvas).toBeFocused()
  expect(outgoing).toEqual([])
})

test('routes scoped Inspector and Timeline keys without moving the Runtime camera', async ({ page }) => {
  const worldSubscriptions = new Set<string>()
  page.on('websocket', (socket) => {
    const url = new URL(socket.url())
    const bounds = url.searchParams.get('bounds')
    if (url.pathname === '/studio/v1/stream' && bounds) worldSubscriptions.add(bounds)
  })
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const capabilities = await (await page.request.get('/studio/v1/capabilities')).json()
  const actor = capabilities.scenario.actor
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  const finder = inspector.getByLabel('Entity ID', { exact: true })
  await finder.fill(actor)
  await inspector.getByRole('button', { name: 'Find', exact: true }).click()
  await expect(page.getByTestId('authority-cell')).toHaveText('west')
  await expect.poll(() => [...worldSubscriptions].some((bounds) => {
    const [left, , right] = bounds.split(',').map(Number)
    return Math.abs(left + (right - left) / 2 + 8) < .01
  })).toBe(true)
  const command = await page.request.post('/studio/v1/command', {
    headers: { Origin: sandboxOrigin },
    data: { instanceId: capabilities.instanceId, id: 'timeline-keyboard-actor', action: 'move', vector: { X: 4, Y: 0 } },
  })
  await expect(command).toBeOK()
  const canvas = page.getByLabel('Live world map')
  await canvas.press('Enter')
  const detail = inspector.getByRole('group', { name: 'Selected entity details' })
  await expect(detail).toBeFocused()
  await page.keyboard.press('f')
  await expect(finder).toBeFocused()
  await detail.focus()
  await page.keyboard.press('e')
  const timeline = page.getByRole('region', { name: 'Event Timeline' })
  const rows = timeline.locator('.event > summary')
  await expect.poll(() => rows.count()).toBeGreaterThan(1)
  await timeline.getByRole('button', { name: 'Next event' }).click()
  await expect(rows.nth(0)).toBeFocused()
  await page.keyboard.press('ArrowDown')
  await expect(rows.nth(1)).toBeFocused()
  await page.keyboard.press('ArrowUp')
  await expect(rows.nth(0)).toBeFocused()
  await page.keyboard.press('f')
  const filter = timeline.getByLabel('Event scope filter')
  await expect(filter).toBeFocused()
  expect(worldSubscriptions.size).toBeGreaterThan(0)
  const initialSubscriptions = [...worldSubscriptions]
  await page.keyboard.type('wasd', { delay: 70 })
  await expect(filter).toHaveValue(/wasd/)
  expect([...worldSubscriptions]).toEqual(initialSubscriptions)
})

test('explores one live world from global tiles to a Player Observer revision', async ({ page }, info) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  await expect(canvas).toBeVisible({ timeout: 12_000 })
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await explorer.getByRole('button', { name: 'Auto LOD' }).click()
  await canvas.press('Home')
  await expect(explorer.getByRole('status')).toContainText('256 tiles · 6 entities')

  const bounds = (await canvas.boundingBox())!
  await page.mouse.move(bounds.x + bounds.width * .45, bounds.y + bounds.height / 2)
  await page.mouse.wheel(0, -1700)
  await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
  const capabilities = await (await page.request.get('/studio/v1/capabilities')).json()
  const actor = capabilities.scenario.actor as string
  await page.getByLabel('Entity ID', { exact: true }).fill(actor)
  await page.getByRole('button', { name: 'Find', exact: true }).click()
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await expect(inspector.getByTestId('authority-cell')).toHaveText('west')
  await canvas.press('f')
  await canvas.press('t')
  await expect(explorer.getByRole('button', { name: 'Follow', exact: true })).toHaveAttribute('aria-pressed', 'true')

  await page.getByRole('button', { name: 'Player AOI', exact: true }).click()
  const playerView = async () => {
    const response = await page.request.get('/studio/v1/player-view?instance=' + capabilities.instanceId)
    await expect(response).toBeOK()
    return response.json()
  }
  const baseline = await playerView()
  expect(baseline.visible.length).toBeGreaterThan(1)
  expect(BigInt(baseline.captureDurationNs)).toBeGreaterThan(0n)
  await expect(inspector.getByRole('button', { name: 'Edit player AOI', exact: true })).toBeEnabled()
  await canvas.press('p')
  await inspector.getByLabel('Player entry radius').fill('2')
  await inspector.getByLabel('Player exit margin').fill('0')
  expect((await playerView()).aoi.revision).toBe(baseline.aoi.revision)
  await canvas.press('Enter')
  await expect(inspector.getByTestId('player-observer-revision')).toHaveText('2')
  await expect.poll(async () => (await playerView()).visible.map(({ id }: { id: string }) => id)).toEqual([actor])
  const accepted = await playerView()
  expect(accepted.aoi.revision).toBe('2')
  expect(BigInt(accepted.captureDurationNs)).toBeGreaterThan(0n)
  await expect(inspector.getByTestId('player-observer-capture-duration')).toHaveText(/^\d+\.\d{3} ms$/)

  // Drop the next real detailed transport and forward all reconnect traffic.
  // The accepted AOI belongs to the same Runtime and must survive the reconnect.
  let interrupted = false
  await page.routeWebSocket('/studio/v1/stream?**', (browser) => {
    const upstream = browser.connectToServer()
    if (!interrupted) {
      interrupted = true
      upstream.onMessage(() => { upstream.close(); browser.close() })
    }
  })
  await page.getByRole('button', { name: 'Admin', exact: true }).click()
  await expect.poll(() => interrupted).toBe(true)
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  expect(await playerView()).toMatchObject({ aoi: { revision: '2' }, visible: [{ id: actor }] })
  await page.getByLabel('Entity ID', { exact: true }).fill(actor)
  await page.getByRole('button', { name: 'Find', exact: true }).click()
  await inspector.getByRole('button', { name: 'Player Observer history', exact: true }).click()
  const timeline = page.getByRole('region', { name: 'Event Timeline' })
  await expect(timeline.getByText('Player Observer #' + actor + ' history', { exact: true })).toBeVisible()
  await expect(timeline.locator('summary').filter({ hasText: /observer\.configuration\.changed/ })).toHaveCount(1)
  await expect(timeline.locator('summary').filter({ hasText: /aoi\.leave/ })).toHaveCount(baseline.visible.length - 1)
  await page.screenshot({ path: info.outputPath('world-exploration-observer.png') })
  const changed = timeline.locator('details.event').filter({ has: page.getByText('observer.configuration.changed', { exact: true }) })
  await changed.locator('summary').click()
  const native = JSON.parse((await changed.locator('pre').textContent())!)
  expect(native.traceId).toMatch(/^[0-9a-f]{32}$/)
  expect(native.spanId).toMatch(/^[0-9a-f]{16}$/)
  const traceScope = new URLSearchParams({ world: 'mmo-seamless', space: 'overworld', instance: capabilities.instanceId })
  const trace = await page.request.get('/studio/v1/traces/' + native.traceId + '?' + traceScope)
  await expect(trace).toBeOK()
  expect(await trace.json()).toMatchObject({ traceId: native.traceId, spans: [
    { name: 'mmo.observer.configure', entityId: actor, sourceId: 'local', spanId: native.spanId },
  ], sources: [{ sourceId: 'local', role: 'runtime', generation: capabilities.instanceId }] })
  traceScope.set('space', 'other-space')
  expect((await page.request.get('/studio/v1/traces/' + native.traceId + '?' + traceScope)).status()).toBe(404)
  await changed.getByRole('button', { name: 'Inspect trace' }).click()
  const tracePanel = page.getByRole('region', { name: 'Trace Explorer' })
  await expect(tracePanel.getByText('mmo.observer.configure', { exact: true })).toBeVisible()
  await canvas.press('Home')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await inspector.getByRole('button', { name: 'Find entity traces' }).click()
  await expect(tracePanel.getByLabel('Search traces by')).toHaveValue('entity')
  await expect(tracePanel.getByLabel('Trace search value')).toHaveValue(actor)
  await tracePanel.getByRole('region', { name: 'Matching trace IDs' }).getByRole('button', { name: native.traceId, exact: true }).click()
  await expect(tracePanel.getByText('mmo.observer.configure', { exact: true })).toBeVisible()
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await page.screenshot({ path: info.outputPath('world-exploration-observer-trace.png') })

  const panel = inspector.locator('details.player-observer')
  await panel.getByRole('button', { name: 'Edit player AOI', exact: true }).click()
  const radius = panel.getByLabel('Player entry radius')
  await radius.fill('3')
  await radius.press('Shift+Escape')
  await expect(radius).toHaveCount(0)
  expect((await playerView()).aoi.revision).toBe('2')

  const download = page.waitForEvent('download')
  await panel.getByRole('button', { name: 'Export AOI scenario', exact: true }).click()
  const artifact = info.outputPath('world-exploration-aoi.json')
  await (await download).saveAs(artifact)
  const catalog = JSON.parse(await readFile(artifact, 'utf8'))
  const [entry] = catalog.cases
  expect(entry).toMatchObject({ base: 'mmo-seamless', steps: [
    { kind: 'configure-player-aoi', playerAOI: { radius: 2, hysteresis: 0 } },
    { kind: 'assert-player-aoi', effectiveAOI: { radius: 2, hysteresis: 0 } },
  ] })
  const { execFile } = await import('node:child_process')
  const { promisify } = await import('node:util')
  const result = await promisify(execFile)(process.env.GO ?? 'go',
    ['run', './cmd/wfctl', 'scenarios', 'run', '-catalog', artifact, '-id', entry.id,
      '-junit', info.outputPath('world-exploration-aoi.junit.xml')], { cwd: '../..', timeout: 15_000 })
  const report = JSON.parse(result.stdout)
  expect(report.passed).toBe(true)
  await page.getByRole('button', { name: 'Playground', exact: true }).last().click()
  await page.getByRole('button', { name: 'Unload', exact: true }).click()
  await expect(canvas).toHaveCount(0)
  expect((await page.request.get('/studio/v1/player-view?instance=' + capabilities.instanceId)).status()).toBe(404)
})

test('applies the default camera keys with precise modifiers and bounded selection', async ({ page }) => {
  await page.clock.install()
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const map = page.getByLabel('Live world map')
  const camera = page.getByTestId('map-camera-center')
  const zoom = page.getByTestId('map-camera-zoom')
  await expect(camera).toHaveText(/^-?\d+(?:\.\d+)?, -?\d+(?:\.\d+)?$/)
  await map.press('Home')
  await expect(zoom).toHaveText('1.00×')
  const center = async () => (await camera.textContent())!.split(',').map(Number)
  const home = await center()
  expect(home).toHaveLength(2)
  expect(home.every(Number.isFinite)).toBe(true)

  // Equal animation time makes the comparison independent of the runner's frame rate.
  await page.clock.pauseAt(await page.evaluate(() => Date.now() + 1000))
  const movement = async (key: 'w' | 'ArrowUp', modifier?: 'Shift' | 'Alt') => {
    await map.press('Home')
    await page.clock.runFor(32)
    expect(await center()).toEqual(home)
    await expect(map).toBeFocused()
    if (modifier) await page.keyboard.down(modifier)
    await page.keyboard.down(key)
    await page.clock.runFor(160)
    await page.keyboard.up(key)
    if (modifier) await page.keyboard.up(modifier)
    await page.clock.runFor(32)
    const distance = (await center())[1] - home[1]
    expect(distance).toBeGreaterThan(0)
    return distance
  }

  const regular = await movement('w')
  expect(await movement('w', 'Shift')).toBeGreaterThan(regular * 1.4)
  expect(await movement('w', 'Alt')).toBeLessThan(regular * .55)
  await movement('ArrowUp')
  await page.clock.resume()

  await map.press('Home')
  await expect(zoom).toHaveText('1.00×')
  await map.press('=')
  await expect(zoom).not.toHaveText('1.00×')
  const magnified = parseFloat((await zoom.textContent())!)
  await map.press('-')
  await expect.poll(async () => parseFloat((await zoom.textContent())!)).toBeLessThan(magnified)
  await map.press('g')
  const coordinates = page.getByRole('dialog', { name: 'Go to coordinate' })
  await expect(coordinates).toBeVisible()
  await coordinates.getByRole('spinbutton', { name: 'X (world units)' }).fill('-4')
  await coordinates.getByRole('spinbutton', { name: 'Y (world units)' }).fill('2')
  await coordinates.getByRole('button', { name: 'Center map' }).click()
  await expect.poll(center).toEqual([-4, 2])

  await map.press('Home')
  await expect(page.getByRole('heading', { name: 'VIEWPORT ENTITIES 6' })).toBeVisible()
  const primary = await page.evaluate(() => navigator.platform.includes('Mac') ? 'Meta' : 'Control')
  await map.press(primary + '+a')
  await expect(page.getByText('6 selected', { exact: true })).toBeVisible()
  const groupFit = page.getByRole('button', { name: 'Fit selection', exact: true })
  await expect(groupFit).toHaveAttribute('title', 'Fit selected entities (Shift+F)')
  await groupFit.click()
  await expect(zoom).not.toHaveText('1.00×')
  const fittedCenter = await center()
  const fittedZoom = (await zoom.textContent())!
  await map.press('Home')
  await expect(zoom).toHaveText('1.00×')
  await map.press('f')
  await expect(zoom).toHaveText('1.00×')
  await map.press('Shift+f')
  await expect(zoom).toHaveText(fittedZoom)
  await expect.poll(center).toEqual(fittedCenter)
  await map.press('Escape')
  await expect(page.getByText('6 selected', { exact: true })).toHaveCount(0)
  await map.press('?')
  await expect(page.getByRole('dialog', { name: 'Keyboard Shortcuts' })).toBeVisible()
})

test('toggles bounded labels and real Runtime tile boundaries as independent layers', async ({ page }, info) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const map = explorer.getByLabel('Live world map')
  const statusBar = page.getByRole('group', { name: 'World observation status' })
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await expect(statusBar).toContainText('Loaded 6')
  await expect(statusBar.getByTestId('interaction-mode')).toHaveText('Explore')
  const labels = page.getByRole('checkbox', { name: 'Entity labels', exact: true })
  const boundaries = page.getByRole('checkbox', { name: 'Tile boundaries', exact: true })
  await expect(labels).not.toBeChecked()
  await expect(boundaries).not.toBeChecked()
  await labels.check()
  await expect(map).toHaveAttribute('data-entity-labels', '6')
  await page.screenshot({ path: info.outputPath('runtime-entity-labels.png') })
  await labels.uncheck()
  await expect(map).not.toHaveAttribute('data-entity-labels', /.*/)
  await explorer.getByRole('button', { name: 'Auto LOD' }).click()
  await expect(explorer.getByRole('status')).toContainText('256 tiles · 6 entities')
  await expect(statusBar).toContainText('LOD 4 · Tiles 256')
  await expect(statusBar.getByText('Loaded', { exact: false })).toHaveCount(0)
  await page.getByRole('button', { name: 'Commands', exact: true }).click()
  await page.getByRole('combobox', { name: 'Search commands' }).fill('tile boundaries')
  await page.getByRole('option', { name: /Toggle Tile boundaries/ }).click()
  await expect(boundaries).toBeChecked()
  await expect(map).toHaveAttribute('data-tile-boundaries', '256')
  await page.screenshot({ path: info.outputPath('runtime-tile-boundaries.png') })
  await boundaries.uncheck()
  await expect(map).not.toHaveAttribute('data-tile-boundaries', /.*/)
  await expect(explorer.getByRole('status')).toContainText('256 tiles · 6 entities')
})

test('records and replays real spatial coverage across observation LOD switches', async ({ page }, info) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  await expect(canvas).toBeVisible()
  await explorer.getByRole('button', { name: 'Auto LOD' }).click()
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await expect(explorer.getByRole('status')).toContainText('256 tiles · 6 entities')
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  const panel = page.getByRole('region', { name: 'Observation Replay' })
  const includeCamera = panel.getByRole('checkbox', { name: 'Include map camera' })
  await expect(includeCamera).not.toBeChecked()
  await includeCamera.check()
  await panel.getByRole('button', { name: 'Record aggregates' }).click()
  await expect(panel.getByText(/^[2-9] recorded frames$/)).toBeVisible({ timeout: 5000 })
  const bounds = (await canvas.boundingBox())!
  await page.mouse.move(bounds.x + bounds.width * .45, bounds.y + bounds.height / 2)
  await page.mouse.wheel(0, -1700)
  await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
  await canvas.press('Home')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await expect(explorer.getByRole('status')).toContainText('256 tiles · 6 entities')
  await panel.getByRole('button', { name: 'Stop recording' }).click()
  await expect(panel.getByLabel('Recorded aggregate map')).toBeVisible()
  const coverage = panel.getByTestId('recorded-tile-coverage')
  await expect(coverage).toContainText('LOD 4 · 256 tiles')
  await expect(coverage).toContainText('6 logical entities')
  await expect(coverage).toContainText('complete coverage')
  const pending = page.waitForEvent('download')
  await panel.getByRole('button', { name: 'Export recording' }).click()
  const artifact = info.outputPath('recorded-spatial-observation.json')
  await (await pending).saveAs(artifact)
  const { readFile } = await import('node:fs/promises')
  const wrapper = JSON.parse(await readFile(artifact, 'utf8'))
  expect(wrapper.version).toBe('v3')
  const entries = JSON.parse(wrapper.data).entries as Array<{
    camera?: { Min: { X: number; Y: number }; Max: { X: number; Y: number } }
    frame: { type: string; tileFrame?: { type: string; streamId: string; page: { logicalCount: string } } }
  }>
  const tileEntries = entries.filter((entry) => entry.frame.type === 'spatial-tiles')
  expect(tileEntries.some(({ frame }) => frame.tileFrame?.type === 'delta')).toBe(true)
  expect(tileEntries.every(({ frame }) => frame.tileFrame?.page.logicalCount === '6')).toBe(true)
  expect(new Set(tileEntries.map(({ frame }) => frame.tileFrame?.streamId)).size).toBeGreaterThan(1)
  const viewport = entries.findIndex((entry) => entry.frame.type === 'snapshot')
  expect(viewport).toBeGreaterThan(0)
  const initialCamera = entries[0].camera!
  const closeCamera = entries[viewport].camera!
  expect(Object.keys(initialCamera).sort()).toEqual(['Max', 'Min'])
  expect(closeCamera.Max.X - closeCamera.Min.X).toBeLessThan(initialCamera.Max.X - initialCamera.Min.X)
  const camera = panel.getByTestId('recorded-camera-bounds')
  await expect(camera).toContainText(initialCamera.Min.X.toPrecision(8))

  await panel.locator('input[type=file]').first().setInputFiles(artifact)
  await expect(panel.getByText('Integrity verified')).toBeVisible()
  const seek = panel.getByRole('slider', { name: 'Replay position' })
  await seek.focus()
  await seek.press('Home')
  for (let i = 0; i < viewport; i++) await seek.press('ArrowRight')
  await expect(panel.getByLabel('Recorded viewport map')).toBeVisible()
  await expect(camera).toContainText(closeCamera.Min.X.toPrecision(8))
  await seek.press('End')
  await expect(panel.getByLabel('Recorded aggregate map')).toBeVisible()
  await expect(coverage).toContainText('complete coverage')
  await expect(camera).toContainText(entries.at(-1)!.camera!.Min.X.toPrecision(8))
  await page.screenshot({ path: info.outputPath('recorded-spatial-observation.png') })

  const { createHash } = await import('node:crypto')
  const invalid = JSON.parse(wrapper.data)
  invalid.entries[0].camera.Max.X = invalid.entries[0].camera.Min.X
  const data = JSON.stringify(invalid)
  const corrupt = JSON.stringify({ ...wrapper, data, digest: createHash('sha256').update(data).digest('hex') })
  await panel.locator('input[type=file]').first().setInputFiles({
    name: 'invalid-camera.json', mimeType: 'application/json', buffer: Buffer.from(corrupt),
  })
  await expect(panel.getByRole('alert')).toHaveText('Unsupported recording contents.')
})

test('records scoped Runtime Observer events and replays the effective configuration', async ({ page }, info) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const capabilities = await (await page.request.get('/studio/v1/capabilities')).json()
  const actor = capabilities.scenario.actor as string
  await page.getByLabel('Entity ID', { exact: true }).fill(actor)
  await page.getByRole('button', { name: 'Find', exact: true }).click()
  await expect(page.getByTestId('authority-cell')).toHaveText('west')
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  const panel = page.getByRole('region', { name: 'Observation Replay' })
  const include = panel.getByRole('checkbox', { name: 'Include Player Observer #' + actor + ' events' })
  await expect(include).not.toBeChecked()
  await include.check()
  const captions = panel.getByText(/recorded Observer events/)
  await panel.getByRole('button', { name: 'Record viewport' }).click()
  const world = 'mmo-seamless'
  const query = new URLSearchParams({ instance: capabilities.instanceId, world, space: 'overworld' })
  const playerView = async () => {
    const result = await page.request.get('/studio/v1/player-view?instance=' + capabilities.instanceId)
    await expect(result).toBeOK()
    return result.json()
  }
  const baseline = await playerView()
  expect(baseline.visible.length).toBeGreaterThan(1)
  await expect(captions).toBeVisible()
  const originalEvents = Number((await captions.textContent())!.split(' ')[0])
  const frames = panel.getByText(/recorded frames$/)
  const count = async () => Number((await frames.textContent())!.split(' ')[0])
  const originalFrames = await count()
  const apply = await page.request.post('/studio/v1/observers/player/control?' + query, {
    headers: { Origin: new URL(page.url()).origin },
    data: { action: 'configure', entityId: actor, expectedRevision: '1', override: { radius: 2, hysteresis: 0 } },
  })
  await expect(apply).toBeOK()
  expect((await playerView()).visible.map(({ id }: { id: string }) => id)).toEqual([actor])
  await expect.poll(async () => Number((await captions.textContent())!.split(' ')[0])).toBeGreaterThan(originalEvents)
  await expect.poll(count).toBeGreaterThan(originalFrames + 2)
  await panel.getByRole('button', { name: 'Stop recording' }).click()
  const pending = page.waitForEvent('download')
  await panel.getByRole('button', { name: 'Export recording' }).click()
  const artifact = info.outputPath('recorded-player-observer.json')
  await (await pending).saveAs(artifact)
  const { readFile } = await import('node:fs/promises')
  const packageData = JSON.parse(await readFile(artifact, 'utf8'))
  const recorded = JSON.parse(packageData.data)
  expect(recorded.entries.map((entry: { observer?: unknown }) => entry.observer)).toContainEqual(expect.objectContaining({
    kind: 'player', id: actor, revision: '1', shape: 'circle', center: baseline.geometry.center,
    members: baseline.visible.map(({ id }: { id: string }) => id),
  }))
  expect(recorded.entries.at(-1).observer).toMatchObject({
    kind: 'player', id: actor, revision: '2', shape: 'circle', radius: 2, hysteresis: 0, members: [actor],
  })
  const changes = recorded.telemetry.flatMap((point: { page?: { events: unknown[] } }) => point.page?.events ?? [])
    .filter((event: { payload: { observerEntity?: string } }) => event.payload.observerEntity === actor)
  expect(changes.filter((event: { type: string }) => event.type === 'observer.configuration.changed')).toHaveLength(1)
  expect(changes).toContainEqual(expect.objectContaining({
    type: 'observer.configuration.changed', traceId: expect.stringMatching(/^[0-9a-f]{32}$/),
    payload: expect.objectContaining({ configurationRevision: '2', effectiveConfiguration: expect.objectContaining({ radius: 2 }) }),
  }))
  expect(changes.filter((event: { type: string; payload: { configurationRevision: string } }) =>
    event.type === 'aoi.leave' && event.payload.configurationRevision === '2')).toHaveLength(baseline.visible.length - 1)

  await panel.locator('input[type=file]').first().setInputFiles(artifact)
  await expect(panel.getByText('Integrity verified')).toBeVisible()
  await panel.getByLabel('Find recorded events').fill('observer.configuration.changed')
  await panel.getByRole('list', { name: 'Recorded event matches' }).getByRole('button', { name: /observer.configuration.changed/ }).click()
  await expect(panel.getByTestId('selected-recorded-event').getByRole('region', { name: 'Effective AOI' })).toContainText('Circle · radius 2')
  await panel.getByRole('slider', { name: 'Replay position' }).press('End')
  await expect(panel.getByTestId('recorded-observer-area')).toContainText('Revision 2 · Circle · radius 2 · Exit margin 0')
  await expect(panel.getByTestId('recorded-observer-members')).toHaveText('Recorded members 1')
  await expect(panel.getByLabel('Recorded viewport map')).toHaveAttribute('data-recorded-member-markers', '1')
  await panel.getByTestId('recorded-observer-members').click()
  await expect(panel.getByText('#' + actor, { exact: true })).toBeVisible()
  await panel.getByRole('slider', { name: 'Replay position' }).press('Home')
  await expect(panel.getByTestId('recorded-observer-members')).toHaveText('Recorded members ' + baseline.visible.length)
  await expect(panel.getByLabel('Recorded viewport map')).toHaveAttribute('data-recorded-member-markers', String(baseline.visible.length))
  expect((await playerView()).aoi.revision).toBe('2')
  await page.screenshot({ path: info.outputPath('recorded-player-observer.png') })
})

test('records a real Debug Observer rectangle and its historical area', async ({ page }, info) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await inspector.getByText('Debug Observers', { exact: true }).click()
  await inspector.getByRole('button', { name: 'Create at Space center' }).click()
  await expect(inspector.getByTestId('observer-revision')).toHaveText('1')
  const id = await inspector.getByRole('combobox', { name: 'Debug Observer' }).inputValue()
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  const replay = page.getByRole('region', { name: 'Observation Replay' })
  await replay.getByRole('checkbox', { name: 'Include Debug Observer #' + id + ' events' }).check()
  await replay.getByRole('button', { name: 'Record viewport' }).click()
  await expect(replay.getByText(/recorded frames$/)).toBeVisible()

  await page.getByRole('button', { name: 'Playground', exact: true }).last().click()
  await inspector.getByRole('button', { name: 'Edit AOI' }).click()
  await inspector.getByLabel('AOI shape').selectOption('rectangle')
  await inspector.getByRole('spinbutton', { name: 'Width' }).fill('20')
  await inspector.getByRole('spinbutton', { name: 'Height' }).fill('10')
  await inspector.getByRole('button', { name: 'Apply AOI', exact: true }).click()
  await expect(inspector.getByTestId('observer-revision')).toHaveText('2')
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  const frames = replay.getByText(/recorded frames$/)
  const count = async () => Number((await frames.textContent())!.split(' ')[0])
  const before = await count()
  await expect.poll(count).toBeGreaterThan(before)
  await replay.getByRole('button', { name: 'Stop recording' }).click()
  await replay.getByRole('slider', { name: 'Replay position' }).press('Home')
  await expect(replay.getByTestId('recorded-observer-area')).toContainText('Revision 1 · Circle · radius 12')
  await replay.getByRole('slider', { name: 'Replay position' }).press('End')
  await expect(replay.getByTestId('recorded-observer-area')).toContainText('Revision 2 · Rectangle · 20 × 10 · Exit margin 2')
  const caps = await (await page.request.get('/studio/v1/capabilities')).json()
  const scope = new URLSearchParams({ instance: caps.instanceId, world: caps.worldId, space: caps.spaces[0].id, observer: id })
  const debugResponse = await page.request.get('/studio/v1/observers/debug?' + scope)
  await expect(debugResponse).toBeOK()
  const { observer } = await debugResponse.json()
  await expect(replay.getByTestId('recorded-observer-members')).toHaveText('Recorded members ' + observer.membership.length)
  await expect(replay.getByLabel('Recorded viewport map')).toHaveAttribute('data-recorded-member-markers', String(observer.membership.length))
  const download = page.waitForEvent('download')
  await replay.getByRole('button', { name: 'Export recording' }).click()
  await (await download).saveAs(info.outputPath('recorded-debug-observer.json'))
  await page.screenshot({ path: info.outputPath('recorded-debug-observer.png') })
})

test('draws and expires actual Player AOI membership markers', async ({ page }, info) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  await expect(canvas).toBeVisible()
  await explorer.getByRole('button', { name: 'Player AOI', exact: true }).click()
  await expect(explorer.getByText('Ring = Entered', { exact: false })).toBeVisible()

  const response = await page.request.get('/studio/v1/capabilities')
  await expect(response).toBeOK()
  const connected = await response.json()
  const entity = connected.scenario.actor
  const query = new URLSearchParams({ instance: connected.instanceId, world: connected.worldId,
    space: connected.spaces[0].id, entity })
  const sample = async () => {
    const read = await page.request.get('/studio/v1/observers/player?' + query)
    await expect(read).toBeOK()
    return (await read.json()).membership
  }
  await expect.poll(async () => (await sample())?.visible.length).toBeGreaterThan(1)
  const originalCount = (await sample()).visible.length
  await expect(canvas).toHaveAttribute('data-player-observation-geometry', JSON.stringify((await sample()).geometry))

  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await inspector.getByRole('button', { name: 'Edit player AOI', exact: true }).click()
  await inspector.getByLabel('Player entry radius').fill('2')
  await inspector.getByLabel('Player exit margin').fill('0')
  await inspector.getByLabel('Player membership limit').fill('1')
  await inspector.getByRole('button', { name: 'Apply player AOI', exact: true }).click()
  await expect(canvas).toHaveAttribute('data-player-aoi-changes', JSON.stringify({ entered: 0, left: originalCount - 1 }))
  await expect.poll(async () => (await sample())?.visible).toEqual([entity])
  const geometry = (await sample()).geometry
  expect(geometry).toMatchObject({ radius: 2, exitRadius: 2 })
  await expect(canvas).toHaveAttribute('data-player-observation-geometry', JSON.stringify(geometry))
  await page.screenshot({ path: info.outputPath('player-observer-leave-markers.png') })
  await expect(canvas).not.toHaveAttribute('data-player-aoi-changes', /./, { timeout: 4500 })

  await inspector.getByRole('button', { name: 'Reset player AOI', exact: true }).click()
  await expect(canvas).toHaveAttribute('data-player-aoi-changes', JSON.stringify({ entered: originalCount - 1, left: 0 }))
  await expect.poll(async () => (await sample())?.visible.length).toBe(originalCount)
  await explorer.getByRole('button', { name: 'Admin', exact: true }).click()
  await expect(canvas).not.toHaveAttribute('data-player-aoi-changes', /./)
})

test('undoes and redoes Player AOI through authorized Runtime revisions', async ({ page }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const caps = await (await page.request.get('/studio/v1/capabilities')).json()
  const query = new URLSearchParams({ instance: caps.instanceId, world: 'mmo-seamless', space: 'overworld' })
  const control = '/studio/v1/observers/player/control?' + query
  const settings = async () => {
    const response = await page.request.get('/studio/v1/observers/player?' + query + '&entity=' + caps.scenario.actor)
    await expect(response).toBeOK()
    return (await response.json()).configuration
  }
  const defaults = (await settings()).effective
  await page.getByRole('button', { name: 'Player AOI', exact: true }).click()
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  const revision = inspector.getByTestId('player-observer-revision')
  await expect(revision).toHaveText('1')
  await expect(inspector.getByText('Observer host', { exact: true })).toBeVisible()
  await expect(inspector.getByText('In-process Runtime', { exact: true })).toBeVisible()
  await expect(inspector.getByText('mmo-seamless / overworld', { exact: true })).toBeVisible()
  await inspector.getByRole('button', { name: 'Edit player AOI', exact: true }).click()
  await inspector.getByLabel('Player entry radius').fill('7')
  await inspector.getByRole('button', { name: 'Apply player AOI', exact: true }).click()
  await expect(revision).toHaveText('2')
  const undo = inspector.getByRole('button', { name: 'Undo player AOI', exact: true })
  const redo = inspector.getByRole('button', { name: 'Redo player AOI', exact: true })
  await expect(redo).toBeDisabled()
  await undo.click()
  await expect(revision).toHaveText('3')
  expect(await settings()).toMatchObject({ revision: '3', effective: defaults, override: {} })
  await redo.click()
  await expect(revision).toHaveText('4')
  expect(await settings()).toMatchObject({ revision: '4', effective: { radius: 7 } })

  const external = await page.request.post(control, { headers: { Origin: new URL(page.url()).origin },
    data: { action: 'configure', entityId: caps.scenario.actor, expectedRevision: '4', override: { radius: 8 } } })
  await expect(external).toBeOK()
  await expect(revision).toHaveText('5')
  await expect(undo).toBeDisabled()
  await expect(redo).toBeDisabled()
  expect(await settings()).toMatchObject({ revision: '5', effective: { radius: 8 } })
})

test('preserves the base revision of concurrent Player Observer edits', async ({ page, context }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const caps = await (await page.request.get('/studio/v1/capabilities')).json()
  const query = new URLSearchParams({ instance: caps.instanceId, world: 'mmo-seamless', space: 'overworld' })
  await page.getByRole('button', { name: 'Player AOI', exact: true }).click()
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  const canvas = page.getByRole('region', { name: 'World Explorer' }).getByLabel('Live world map')
  const revision = inspector.getByTestId('player-observer-revision')
  await expect(revision).toHaveText('1')
  await inspector.getByRole('button', { name: 'Edit player AOI', exact: true }).click()
  await inspector.getByLabel('Player entry radius').fill('7')

  let writes = 0
  page.on('request', (request) => {
    if (request.method() === 'POST' && new URL(request.url()).pathname === '/studio/v1/observers/player/control') writes++
  })
  const second = await context.newPage()
  try {
    const response = await second.request.post(new URL('/studio/v1/observers/player/control?' + query, page.url()).href, {
      headers: { Origin: new URL(page.url()).origin },
      data: { action: 'configure', entityId: caps.scenario.actor, expectedRevision: '1', override: { radius: 10 } },
    })
    await expect(response).toBeOK()
  } finally {
    await second.close()
  }
  await expect(revision).toHaveText('2')
  await expect(inspector.getByRole('alert')).toContainText('Cancel this draft from revision 1')
  await expect(inspector.getByLabel('Player entry radius')).toHaveValue('7')
  await expect(inspector.getByRole('button', { name: 'Apply player AOI', exact: true })).toBeDisabled()
  await canvas.press('Enter')
  expect(writes).toBe(0)
  await canvas.press('Escape')
  await expect(inspector.getByTestId('player-observer-radius')).toHaveText('10')
  await inspector.getByRole('button', { name: 'Edit player AOI', exact: true }).click()
  await inspector.getByLabel('Player entry radius').fill('8')
  await canvas.press('Enter')
  await expect(revision).toHaveText('3')
  await expect(inspector.getByTestId('player-observer-radius')).toHaveText('8')
  expect(writes).toBe(1)
})

test('runs declared AOI and tile assertions against the real Sandbox', async ({ page }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Test Lab', exact: true }).click()
  const lab = page.getByRole('region', { name: 'Test Lab' })
  await lab.getByLabel('Test scenario').selectOption('project-observer-and-tiles')
  await lab.getByRole('button', { name: 'Run assertions' }).click()
  await expect(lab.getByRole('status')).toHaveText(/Passed/)
  await lab.getByText('Runtime evidence', { exact: true }).click()
  const measurements = lab.getByRole('list', { name: 'Scenario measurements' })
  await expect(measurements.getByText(/shrink-player-view.aoi.revision · 2/)).toBeVisible()
  await expect(measurements.getByText(/check-actual-self.aoi.members · 1/)).toBeVisible()
  await expect(measurements.getByText(/check-entire-space.tiles.entities · 6/)).toBeVisible()
  await expect(measurements.getByText(/check-player-tiles.tiles.entities · 1/)).toBeVisible()
  await expect(measurements.getByText(/check-npc-tiles.tiles.entities · 5/)).toBeVisible()
  await expect(measurements.getByText(/check-restored-view.aoi.members · 3/)).toBeVisible()
  await expect(measurements.getByText(/await-guard.aoi.members · 2/)).toBeVisible()
  await expect(lab.getByText(/release sandbox resources · cleanup/)).toBeVisible()
})

test('undoes and redoes a real Debug Observer edit and preserves a newer external revision', async ({ page }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const capabilities = await (await page.request.get('/studio/v1/capabilities')).json()
  const panel = page.locator('.debug-observers')
  await panel.getByText('Debug Observers', { exact: true }).click()
  await panel.getByRole('button', { name: 'Create at Space center' }).click()
  const revision = panel.getByTestId('observer-revision')
  await expect(revision).toHaveText('1')
  const id = await panel.getByLabel('Debug Observer', { exact: true }).inputValue()
  const scope = new URLSearchParams({ instance: capabilities.instanceId, world: capabilities.worldId, space: 'overworld' })
  const read = async () => {
    const response = await page.request.get('/studio/v1/observers/debug?' + scope + '&observer=' + id)
    await expect(response).toBeOK()
    return (await response.json()).observer
  }
  await panel.getByRole('button', { name: 'Edit AOI', exact: true }).click()
  await panel.getByLabel('Radius', { exact: true }).fill('16')
  await panel.getByRole('button', { name: 'Apply AOI', exact: true }).click()
  await expect(revision).toHaveText('2')
  expect(await read()).toMatchObject({ revision: '2', overridden: true, effective: { radius: 16 } })
  const undo = panel.getByRole('button', { name: 'Undo Debug AOI', exact: true })
  const redo = panel.getByRole('button', { name: 'Redo Debug AOI', exact: true })
  await undo.click()
  await expect(revision).toHaveText('3')
  expect(await read()).toMatchObject({ revision: '3', overridden: false, effective: { radius: 12 } })
  await redo.click()
  await expect(revision).toHaveText('4')
  const last = await read()
  expect(last).toMatchObject({ revision: '4', overridden: true, effective: { radius: 16 } })
  const concurrent = await page.request.post('/studio/v1/observers/debug/control?' + scope, {
    headers: { Origin: sandboxOrigin }, data: { action: 'configure', id, expectedRevision: '4',
      configuration: { ...last.effective, radius: 9 } },
  })
  await expect(concurrent).toBeOK()
  await undo.click()
  await expect(panel.getByRole('alert')).toContainText('This revision changed.')
  expect(await read()).toMatchObject({ revision: '5', effective: { radius: 9 } })
  await panel.getByRole('button', { name: 'Inspect', exact: true }).click()
  await expect(revision).toHaveText('5')
  await expect(undo).toBeDisabled()
})

test('refreshes actual periodic Debug Observer samples without a browser resample command', async ({ page }, info) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'player #1', exact: true }).click()
  const panel = page.getByLabel('Entity Inspector').locator('.debug-observers')
  await panel.getByText('Debug Observers', { exact: true }).click()
  await panel.getByRole('button', { name: 'Create for entity #1', exact: true }).click()
  await expect(panel.getByTestId('observer-cadence')).toHaveText('Manual')
  await expect(panel.getByTestId('observer-periodic-status')).toHaveCount(0)
  const controls: string[] = []
  page.on('request', (request) => {
    if (request.method() === 'POST' && new URL(request.url()).pathname === '/studio/v1/observers/debug/control') {
      controls.push(request.postDataJSON().action)
    }
  })
  await panel.getByRole('button', { name: 'Edit AOI', exact: true }).click()
  await panel.getByRole('combobox', { name: 'Update interval', exact: true }).selectOption('250')
  await expect(panel.getByTestId('observer-cadence')).toHaveText('Manual')
  await panel.getByRole('button', { name: 'Apply AOI', exact: true }).click()
  await expect(panel.getByTestId('observer-revision')).toHaveText('2')
  await expect(panel.getByTestId('observer-cadence')).toHaveText('250 ms')
  const sampledAt = panel.getByTestId('observer-sampled-at')
  const initial = await sampledAt.getAttribute('datetime')
  await expect.poll(() => sampledAt.getAttribute('datetime')).not.toBe(initial)
  await expect(panel.getByTestId('observer-periodic-status')).toContainText('Latest periodic sample succeeded')
  await expect(panel.getByTestId('observer-periodic-status').locator('time')).toHaveAttribute('datetime', /^\d{4}-/)
  await expect(panel.getByTestId('observer-revision')).toHaveText('2')
  await expect(panel.getByTestId('observer-members')).toContainText('1')
  await panel.getByText('Debug Observers', { exact: true }).scrollIntoViewIfNeeded()
  await page.screenshot({ path: info.outputPath('periodic-debug-observer.png') })
  await panel.getByRole('button', { name: 'Reset', exact: true }).click()
  await expect(panel.getByTestId('observer-cadence')).toHaveText('Manual')
  await expect(panel.getByTestId('observer-revision')).toHaveText('3')
  await expect(panel.getByTestId('observer-periodic-status')).toHaveCount(0)
  expect(controls).toEqual(['configure', 'reset'])
})

test('awaits actual periodic Debug Observer membership in Test Lab', async ({ page }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Test Lab', exact: true }).click()
  const lab = page.getByRole('region', { name: 'Test Lab' })
  await lab.getByLabel('Test scenario').selectOption('project-periodic-debug-observer')
  await lab.getByRole('button', { name: 'Run assertions' }).click()
  await expect(lab.getByRole('status')).toHaveText(/Passed/)
  await lab.getByText('Runtime evidence', { exact: true }).click()
  const measurements = lab.getByRole('list', { name: 'Scenario measurements' })
  await expect(measurements.getByText(/check-starting-member.observer.members · 1/)).toBeVisible()
  await expect(measurements.getByText(/await-empty-survey.observer.members · 0/)).toBeVisible()
  await expect(lab.getByText(/release sandbox resources · cleanup/)).toBeVisible()
})

test('verifies actual tile publication revision after crossing in Test Lab', async ({ page }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Test Lab', exact: true }).click()
  const lab = page.getByRole('region', { name: 'Test Lab' })
  await lab.getByLabel('Test scenario').selectOption('project-tile-revision')
  await lab.getByRole('button', { name: 'Run assertions' }).click()
  await expect(lab.getByRole('status')).toHaveText(/Passed/)
  await lab.getByText('Runtime evidence', { exact: true }).click()
  const measurements = lab.getByRole('list', { name: 'Scenario measurements' })
  const before = await measurements.getByText(/before-tiles.tiles.revision/).innerText()
  const after = await measurements.getByText(/after-tiles.tiles.revision/).innerText()
  expect(BigInt((after.match(/· (\d+)/) ?? [])[1])).toBeGreaterThan(BigInt((before.match(/· (\d+)/) ?? [])[1]))
  await expect(measurements.getByText(/world-total.tiles.entities · 1/)).toBeVisible()
})

test('exports an accepted Debug AOI scenario and runs it through wfctl and Test Lab', async ({ page }, info) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'player #1', exact: true }).click()
  const panel = page.getByLabel('Entity Inspector').locator('.debug-observers')
  await panel.getByText('Debug Observers', { exact: true }).click()
  await panel.getByRole('button', { name: 'Create for entity #1', exact: true }).click()
  await expect(panel.getByTestId('observer-revision')).toHaveText('1')
  await panel.getByRole('button', { name: 'Edit AOI', exact: true }).click()
  await panel.getByLabel('AOI shape').selectOption('rectangle')
  await panel.getByRole('spinbutton', { name: 'Width', exact: true }).fill('18')
  await panel.getByRole('spinbutton', { name: 'Height', exact: true }).fill('8')
  await expect(panel.getByRole('button', { name: 'Export AOI scenario' })).toHaveCount(0)
  await panel.getByRole('button', { name: 'Apply AOI', exact: true }).click()
  await expect(panel.getByTestId('observer-revision')).toHaveText('2')
  await expect(panel.getByTestId('observer-reconciliation-ns')).toHaveText(/^[1-9]\d* ns$/)
  await page.getByRole('button', { name: 'Commands', exact: true }).click()
  await page.getByRole('combobox', { name: 'Search commands' }).fill('export debug aoi')
  const exportCommand = page.getByRole('option', { name: /^Export Debug AOI scenario/ })
  await expect(exportCommand).toHaveAttribute('aria-disabled', 'false')
  const download = page.waitForEvent('download')
  await exportCommand.click()
  const artifact = info.outputPath('accepted-debug-aoi.json')
  await (await download).saveAs(artifact)
  const catalog = JSON.parse(await readFile(artifact, 'utf8'))
  const [entry] = catalog.cases
  expect(entry.base).toBe('mmo-seamless')
  expect(entry.steps[0].debugObserver).toMatchObject({ target: 'actor', configuration: { shape: 'circle' } })
  expect(entry.steps[2].debugObserver.configuration).toMatchObject({ shape: 'rectangle', width: 18, height: 8 })
  expect(entry.steps[2].members).toBeUndefined()

  const { execFile } = await import('node:child_process')
  const { promisify } = await import('node:util')
  const result = await promisify(execFile)(process.env.GO ?? 'go',
    ['run', './cmd/wfctl', 'scenarios', 'run', '-catalog', artifact, '-id', entry.id,
      '-junit', info.outputPath('accepted-debug-aoi.xml')], { cwd: '../..', timeout: 10_000 })
  const report = JSON.parse(result.stdout)
  expect(report.passed).toBe(true)
  expect(report.evidence.measurements).toContainEqual(expect.objectContaining({ name: 'apply-observer-override.observer.revision', value: '2' }))
  expect(report.steps.at(-1)).toMatchObject({ id: 'cleanup', status: 'passed' })

  await page.getByRole('button', { name: 'Test Lab', exact: true }).click()
  const lab = page.getByRole('region', { name: 'Test Lab' })
  await lab.getByLabel('Test scenario').selectOption('project-debug-observer')
  await lab.getByRole('button', { name: 'Run assertions' }).click()
  await expect(lab.getByRole('status')).toHaveText(/Passed/)
  await lab.getByText('Runtime evidence', { exact: true }).click()
  const measurements = lab.getByRole('list', { name: 'Scenario measurements' })
  await expect(measurements.getByText(/wider.observer.members · 2/)).toBeVisible()
  await expect(measurements.getByText(/after-resync.observer.members · 1/)).toBeVisible()
  await expect(lab.getByText(/release sandbox resources · cleanup/)).toBeVisible()
  await page.screenshot({ path: info.outputPath('declared-debug-aoi-test-lab.png') })
})

test('resizes the live workbench by keyboard and pointer without losing the observed entity', async ({ page }) => {
  await page.goto(attachedOrigin + '/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: /rover/ }).click()
  await expect(page.getByTestId('authority-cell')).toHaveText('origin')

  const canvas = page.locator('canvas[aria-label="Live world map"]')
  const inspector = page.getByRole('separator', { name: 'Resize inspector' })
  const observations = page.getByRole('separator', { name: 'Resize observation panels' })
  await expect(canvas).toBeVisible()
  const initialMap = (await canvas.boundingBox())!
  await inspector.focus()
  await inspector.press('ArrowLeft')
  await expect(inspector).toHaveAttribute('aria-valuenow', '320')
  await expect.poll(async () => (await canvas.boundingBox())!.width).toBeLessThan(initialMap.width)
  await inspector.press('Home')
  await expect(inspector).toHaveAttribute('aria-valuenow', '220')
  await inspector.press('ArrowRight')
  await expect(inspector).toHaveAttribute('aria-valuenow', '220')
  await inspector.press('End')
  await expect(inspector).toHaveAttribute('aria-valuenow', '500')

  await observations.focus()
  await observations.press('ArrowUp')
  await expect(observations).toHaveAttribute('aria-valuenow', '30')
  await expect.poll(async () => (await canvas.boundingBox())!.height).toBeLessThan(initialMap.height)
  const position = (await observations.boundingBox())!
  await page.mouse.move(position.x + position.width / 2, position.y + position.height / 2)
  await page.mouse.down()
  await page.mouse.move(position.x + position.width / 2, position.y + position.height / 2 - 60, { steps: 5 })
  await page.mouse.up()
  expect(Number(await observations.getAttribute('aria-valuenow'))).toBeGreaterThan(30)
  await expect(page.getByTestId('authority-cell')).toHaveText('origin')

  await observations.press('Home')
  await expect(observations).toHaveAttribute('aria-valuenow', '0')
  await canvas.focus()
  await canvas.press('v')
  await expect(page.getByRole('button', { name: '□ Select', exact: true })).toHaveAttribute('aria-pressed', 'true')
  await canvas.press('h')
  await expect(page.getByRole('button', { name: /↔ Pan/ })).toHaveAttribute('aria-pressed', 'true')
  await canvas.press('Escape')
  await expect(page.getByTestId('authority-cell')).toHaveCount(0)

  await page.setViewportSize({ width: 620, height: 850 })
  await expect(inspector).toBeHidden()
  await expect(observations).toBeVisible()
  await expect(canvas).toBeVisible()
})

test('uses Runtime kind indexes across aggregate scopes and recordings', async ({ page }, info) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  await expect(canvas).toBeVisible()
  const caps = await (await page.request.get('/studio/v1/capabilities')).json()
  const space = caps.spaces[0]
  expect(space.spatialTileKinds).toEqual(['npc', 'player'])
  const readRoot = async (kind: string) => {
    const query = new URLSearchParams({ instance: caps.instanceId, world: caps.worldId, space: space.id })
    if (kind) query.set('kind', kind)
    const result = await page.request.get('/studio/v1/spatial/tiles?' + query)
    await expect(result).toBeOK()
    return result.json()
  }
  const [all, actors, npcs] = await Promise.all([readRoot(''), readRoot('player'), readRoot('npc')])
  expect(actors).toMatchObject({ entityKind: 'player', logicalCount: '1' })
  expect(npcs).toMatchObject({ entityKind: 'npc' })
  expect(BigInt(actors.logicalCount) + BigInt(npcs.logicalCount)).toEqual(BigInt(all.logicalCount))

  await explorer.getByRole('button', { name: 'Auto LOD' }).click()
  const status = explorer.getByRole('status')
  await expect(status).toContainText('Space aggregates')
  const filter = explorer.getByLabel('Entity type filter', { exact: true })
  await expect(status).toContainText('256 tiles')
  const distribution = explorer.getByText('Entity type distribution', { exact: true })
  const requestedDistribution = page.waitForResponse((response) => {
    const url = new URL(response.url())
    return url.pathname === '/studio/v1/spatial/tiles' && url.searchParams.get('group') === 'kind'
  })
  await distribution.click()
  const groupedResponse = await requestedDistribution
  expect(groupedResponse.ok(), await groupedResponse.text()).toBe(true)
  const grouped = await groupedResponse.json()
  expect(grouped.logicalCount).toBe(all.logicalCount)
  expect(grouped.revision).toBe(all.revision)
  expect(grouped.kindCounts).toEqual({ kinds: [
    { kind: 'npc', count: npcs.logicalCount }, { kind: 'player', count: actors.logicalCount },
  ], other: '0' })
  const counts = explorer.getByRole('definition').filter({ hasText: /^1$/ })
  await expect(counts).toHaveCount(1)
  await explorer.getByRole('button', { name: 'player', exact: true }).click()
  await expect(status).toContainText('player aggregates · LOD 4 · 256 tiles · 1 entity')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')

  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  const replay = page.getByRole('region', { name: 'Observation Replay' })
  await replay.getByRole('button', { name: 'Record aggregates' }).click()
  await expect(replay.getByText(/recorded frames$/)).toBeVisible()
  await filter.fill('npc')
  await expect(status).toContainText('npc aggregates · LOD 4 · 256 tiles · ' + npcs.logicalCount + ' entities')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await replay.getByRole('button', { name: 'Stop recording' }).click()
  const seek = replay.getByRole('slider', { name: 'Replay position' })
  await seek.press('Home')
  await expect(replay.getByTestId('recorded-tile-coverage')).toContainText('player total: 1 logical entities')
  await seek.press('End')
  await expect(replay.getByTestId('recorded-tile-coverage')).toContainText('npc total: ' + npcs.logicalCount + ' logical entities')
  const download = page.waitForEvent('download')
  await replay.getByRole('button', { name: 'Export recording' }).click()
  await (await download).saveAs(info.outputPath('recorded-kind-tiles.json'))

  await filter.fill('not-indexed')
  await expect(filter).toHaveAttribute('title', 'This entity type uses the detailed viewport.')
  await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
  await filter.clear()
  await expect(status).toContainText('Space aggregates · LOD 4 · 256 tiles · ' + all.logicalCount + ' entities')
})

test('shows density from the real fixed-tick mover index', async ({ page, request }, info) => {
  await page.goto(sandboxOrigin + '/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.locator('.connection-status')).toHaveText('Live connection')
  const caps = await (await request.get(sandboxOrigin + '/studio/v1/capabilities')).json()
  const scope = new URLSearchParams({ world: caps.worldId, space: 'overworld', instance: caps.instanceId })
  const actor = async () => {
    const response = await request.get(sandboxOrigin + '/studio/v1/entity/' + caps.scenario.actor + '?' + scope)
    await expect(response).toBeOK()
    return response.json()
  }
  const autoLOD = page.getByRole('button', { name: 'Auto LOD', exact: true })
  await expect(autoLOD).toHaveAttribute('aria-pressed', 'false')
  await autoLOD.click()
  const density = page.getByRole('button', { name: 'Mover density' })
  const canvas = page.getByLabel('Live world map')
  const status = page.getByRole('status').filter({ hasText: /Scheduled mover density/ })
  await density.click()
  await expect(density).toHaveAttribute('aria-pressed', 'true')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await expect(status).toContainText('0 movers')
  await page.getByRole('button', { name: 'Playground', exact: true }).click()
  await page.getByRole('button', { name: 'Enter Player Control', exact: true }).click()
  await expect(canvas).toBeFocused()
  await page.keyboard.down('d')
  try {
    await expect.poll(async () => (await actor()).velocity.X).toBeGreaterThan(0)
    await expect(status).toContainText('1 mover')
    const movers = await request.get(sandboxOrigin + '/studio/v1/spatial/tiles?' + scope + '&population=scheduled-movers')
    await expect(movers).toBeOK()
    expect(await movers.json()).toMatchObject({ population: 'scheduled-movers', logicalCount: '1', coverage: 'complete' })
    await page.screenshot({ path: info.outputPath('scheduled-mover-density.png') })
  } finally {
    await page.keyboard.up('d')
  }
  await expect.poll(async () => (await actor()).velocity).toEqual({ X: 0, Y: 0 })
  await expect(status).toContainText('0 movers')
  await canvas.press('Escape')
  await density.click()
  await expect(density).toHaveAttribute('aria-pressed', 'false')
  await expect(page.getByRole('status').filter({ hasText: /Space aggregates/ })).toContainText('6 entities')
})

test('prefetches the next live tile window before the camera crosses its coverage', async ({ page }) => {
  const requests: { x: number; width: number; level: number }[] = []
  page.on('request', (request) => {
    const url = new URL(request.url())
    if (url.pathname !== '/studio/v1/spatial/tiles/watch' || url.searchParams.get('population') !== 'scheduled-movers') return
    const integer = (name: string) => Number(url.searchParams.get(name))
    requests.push({ x: integer('x'), width: integer('width'), level: integer('level') })
  })
  await page.goto(sandboxOrigin + '/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.locator('.connection-status')).toHaveText('Live connection')
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const map = explorer.getByLabel('Live world map')
  await explorer.getByRole('button', { name: 'Auto LOD', exact: true }).click()
  await explorer.getByRole('button', { name: 'Mover density', exact: true }).click()
  await map.press('Home')
  for (let i = 0; i < 6; i++) await map.press('=')
  await expect.poll(() => requests.at(-1)?.width ?? 16).toBeLessThan(12)
  await expect(explorer.locator('[role=status].map-note')).toContainText('Scheduled mover density')
  await expect(explorer.locator('[role=status].map-note')).not.toContainText('Stale aggregates')
  const current = requests.at(-1)!
  const tileWidth = 128 / 2 ** current.level
  const rightEdge = -64 + (current.x + current.width) * tileWidth

  const box = (await map.boundingBox())!
  const cursorX = Math.floor(box.x + box.width - 6)
  await page.mouse.move(cursorX, Math.round(box.y + box.height / 2))
  const cursor = page.getByTestId('map-cursor-coordinate')
  await expect(cursor).toHaveText(/^[-\d.]+, [-\d.]+$/)
  const rightAtPointer = Number((await cursor.innerText()).split(',')[0])
  const unitsPerPixel = rightAtPointer / (cursorX - (box.x + box.width / 2))
  const viewportHalf = unitsPerPixel * (box.width / 2 + 4)
  const moveTo = async (x: number) => {
    await explorer.getByRole('button', { name: 'Go to', exact: true }).click()
    const dialog = page.getByRole('dialog', { name: 'Go to coordinate' })
    await dialog.getByRole('spinbutton', { name: 'X (world units)' }).fill(String(x))
    await dialog.getByRole('spinbutton', { name: 'Y (world units)' }).fill('0')
    await dialog.getByRole('button', { name: 'Center map' }).click()
    await expect.poll(async () => Number((await page.getByTestId('map-camera-center').innerText()).split(',')[0])).toBeCloseTo(x, 5)
  }
  const before = requests.length
  await moveTo(rightEdge - viewportHalf - tileWidth * .55)
  await page.waitForTimeout(400)
  expect(requests.length).toBe(before)
  await moveTo(rightEdge - viewportHalf - tileWidth * .1)
  await expect.poll(() => requests.length).toBeGreaterThan(before)
  const prefetched = requests.at(-1)!
  expect(prefetched.level).toBe(current.level)
  expect(prefetched.x + prefetched.width).toBeGreaterThan(current.x + current.width)
  await expect(explorer.locator('[role=status].map-note')).not.toContainText('Stale aggregates')
  await expect(explorer.locator('[role=status].map-note')).toContainText('0 movers')
})

test('switches between Runtime spatial tiles and real detailed observation', async ({ page }) => {
  const requests: URL[] = []
  let detailStreams = 0
  let openAggregateStreams = 0
  const tileStream = '/studio/v1/spatial/tiles/watch'
  function closed(url: string) {
    if (new URL(url).pathname === tileStream) openAggregateStreams--
  }
  page.on('requestfinished', (request) => closed(request.url()))
  page.on('requestfailed', (request) => closed(request.url()))
  page.on('websocket', (socket) => {
    if (new URL(socket.url()).pathname !== '/studio/v1/stream') return
    detailStreams++
    socket.on('close', () => detailStreams--)
  })
  page.on('request', (request) => {
    const url = new URL(request.url())
    if (url.pathname === tileStream) {
      requests.push(url)
      openAggregateStreams++
    }
  })
  await page.goto(attachedOrigin + '/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  await expect(canvas).toBeVisible()
  await expect.poll(() => detailStreams).toBeGreaterThan(0)
  await explorer.getByRole('button', { name: 'Auto LOD' }).click()
  await expect(explorer.getByRole('status')).toContainText(/Space aggregates · LOD 4 · 256 tiles · 2 entities/)
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await expect.poll(() => detailStreams).toBe(0)
  await expect.poll(() => openAggregateStreams).toBe(1)
  await expect(page.getByRole('button', { name: /rover/ })).toHaveCount(0)
  expect(requests.at(-1)).toBeTruthy()
  expect(requests.at(-1)!.searchParams.get('width')).toBe('16')
  const box = (await canvas.boundingBox())!
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2)
  await page.mouse.wheel(0, -1600)
  await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
  await expect.poll(() => detailStreams).toBeGreaterThan(0)
  await expect.poll(() => openAggregateStreams).toBe(0)
  await expect(page.getByRole('button', { name: /landmark/ })).toBeVisible()
  await page.route('**/spatial/tiles/watch?*', (route) => route.abort('connectionreset'), { times: 1 })
  const attemptsBeforeFit = requests.length
  await canvas.press('Home')
  await expect.poll(() => requests.length).toBeGreaterThanOrEqual(attemptsBeforeFit + 2)
  await expect(explorer.getByRole('status')).toContainText('2 entities')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await expect.poll(() => detailStreams).toBe(0)
  await expect.poll(() => openAggregateStreams).toBe(1)
  await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
  const samples = page.getByRole('table', { name: 'Runtime metric samples' })
  await page.getByText('Browser rendering', { exact: true }).click()
  await expect(page.getByTestId('live-observation-lod-transitions')).toHaveText('3')
  const tilesOpen = samples.getByRole('row').filter({ hasText: 'studio.observation.tiles.open' })
  const detailOpen = samples.getByRole('row').filter({ hasText: 'studio.observation.detail.open' })
  await expect(tilesOpen.getByRole('cell').nth(2)).toHaveText('1')
  await expect(detailOpen.getByRole('cell').nth(2)).toHaveText('0')
  for (const name of ['studio.observation.tiles.payload_bytes', 'studio.observation.detail.payload_bytes']) {
    const row = samples.getByRole('row').filter({ hasText: name })
    await expect(row.getByRole('cell').nth(2)).toHaveText(/^[1-9][0-9]*$/)
    await expect(row.getByRole('cell', { name: 'studio.server', exact: true })).toBeVisible()
  }
})

test('chooses a smaller full-world tile window for a small map canvas', async ({ page }) => {
  await page.goto(attachedOrigin + '/#/world')
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  const status = explorer.getByRole('status')
  await expect(canvas).toBeVisible()
  await explorer.getByRole('button', { name: 'Auto LOD' }).click()
  await expect(status).toContainText('LOD 4 · 256 tiles · 2 entities')

  const nextWindow = page.waitForRequest((request) => {
    const url = new URL(request.url())
    return url.pathname === '/studio/v1/spatial/tiles/watch' && url.searchParams.get('level') === '3'
  })
  await page.setViewportSize({ width: 470, height: 780 })
  expect(new URL((await nextWindow).url()).searchParams.get('width')).toBe('8')
  await expect(status).toHaveText(/^Space aggregates · LOD 3 · 64 tiles · 2 entities/)
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await page.setViewportSize({ width: 1440, height: 920 })
  await expect(status).toHaveText(/^Space aggregates · LOD 4 · 256 tiles · 2 entities/)
})

test('keeps the last real tile frame visible until the replacement viewport arrives', async ({ page }, info) => {
  await page.goto(attachedOrigin + '/#/world')
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  const status = explorer.getByRole('status')
  await expect(canvas).toBeVisible()
  await explorer.getByRole('button', { name: 'Auto LOD' }).click()
  await expect(status).toContainText('256 tiles · 2 entities')
  await explorer.getByText('Aggregate sample', { exact: true }).click()
  const details = explorer.locator('dl[aria-label="Aggregate sample details"]')
  await expect(details).toContainText('Exact · one Runtime snapshot')
  await expect(details).toContainText('Current sample')
  await expect(details.locator('time')).toHaveAttribute('datetime', /^\d{4}-/)
  await expect(details.locator('dd').filter({ hasText: /^2 logical entities$/ })).toHaveCount(2)
  const history = details.getByTestId('historical-tile-cache')
  await expect(history).toHaveText('0 · 0 encoded bytes')

  let allowTileRequest!: () => void
  const tileGate = new Promise<void>((resolve) => { allowTileRequest = resolve })
  await page.route('**/spatial/tiles/watch?*', async (route) => {
    await tileGate
    await route.continue()
  }, { times: 1 })
  const box = (await canvas.boundingBox())!
  await page.mouse.move(box.x + box.width / 2, box.y + box.height * .72)
  await page.mouse.wheel(0, -400)
  await expect(status).toContainText('Stale aggregates · Loading new tile window…')
  await expect(status).toContainText('Single diagonal · Prior tile sample')
  await expect(details).toContainText('Stale · last received sample')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await expect(canvas).toHaveAttribute('data-stale-tile-coverage', 'true')
  await expect(canvas).toHaveAttribute('data-tile-coverage', 'complete')
  await page.screenshot({ path: info.outputPath('stale-tile-coverage.png') })
  allowTileRequest()
  await expect(status).toHaveText(/^Space aggregates · LOD /)
  await expect(status).not.toContainText('256 tiles')
  await expect(details).toContainText('Current sample')
  await expect(canvas).not.toHaveAttribute('data-stale-tile-coverage', /./)
  await expect(history).toHaveText(/^1 · [1-9][\d,.\s]* encoded bytes$/)
  let allowReturnToWorld!: () => void
  const returnGate = new Promise<void>((resolve) => { allowReturnToWorld = resolve })
  await page.route('**/spatial/tiles/watch?*', async (route) => {
    await returnGate
    await route.continue()
  }, { times: 1 })
  try {
    await canvas.press('Home')
    await expect(status).toContainText('Stale aggregates · Loading new tile window… · Space aggregates · LOD 4 · 256 tiles · 2 entities')
    await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  } finally {
    allowReturnToWorld()
  }
  await expect(status).toHaveText(/^Space aggregates · LOD 4 · 256 tiles · 2 entities/)

  let restoreTiles!: () => void
  const expiryGate = new Promise<void>((resolve) => { restoreTiles = resolve })
  const tileRoute = '**/spatial/tiles/watch?*'
  const pauseTiles = async (route: import('@playwright/test').Route) => {
    await expiryGate
    // Some held requests have already hit the browser's stream timeout.
    await route.continue().catch(() => {})
  }
  await page.route(tileRoute, pauseTiles)
  try {
    await page.mouse.move(box.x + box.width / 2, box.y + box.height * .72)
    await page.mouse.wheel(0, -400)
    await expect(canvas).toHaveAttribute('data-stale-tile-coverage', 'true')
    await expect(canvas).not.toHaveAttribute('data-tile-coverage', /./, { timeout: 8000 })
    await expect(status).not.toContainText('256 tiles · 2 entities')
    await expect(explorer.getByText('No entities in this viewport.')).toHaveCount(0)
  } finally {
    restoreTiles()
    await page.unroute(tileRoute, pauseTiles)
  }
  await canvas.press('Home')
  await expect(status).toHaveText(/^Space aggregates · LOD 4 · 256 tiles · 2 entities/)
  if (!await history.isVisible()) await explorer.getByText('Aggregate sample', { exact: true }).click()
  await expect(history).toHaveText('0 · 0 encoded bytes', { timeout: 8000 })
  await explorer.getByText('Aggregate sample', { exact: true }).click()
  await expect(history).not.toBeVisible()

  let waiting = false
  let release: (() => void) | undefined
  let delayNextViewport = true
  await page.routeWebSocket(/\/studio\/v1\/stream\?/, (browser) => {
    const upstream = browser.connectToServer()
    if (!delayNextViewport) return
    delayNextViewport = false
    const held: Array<string | Buffer> = []
    upstream.onMessage((message) => {
      if (release) {
        // This test holds a single live stream briefly and preserves frame order.
        if (held.length < 32) held.push(message)
        waiting = true
      } else {
        browser.send(message)
      }
    })
    release = () => {
      release = undefined
      for (const message of held) browser.send(message)
      held.length = 0
    }
  })

  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2)
  await page.mouse.wheel(0, -1600)
  await expect.poll(() => waiting).toBe(true)
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await expect(status).toContainText('Stale aggregates · Loading detailed viewport…')
  await expect(canvas).toHaveAttribute('data-stale-tile-coverage', 'true')
  await expect(page.locator('header').getByRole('status')).toHaveText('Stale aggregates')
  await expect(explorer.getByText('No entities in this viewport.')).toHaveCount(0)
  await expect(page.getByRole('button', { name: /landmark/ })).toHaveCount(0)
  release?.()
  await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
  await expect(canvas).not.toHaveAttribute('data-tile-coverage', /./)
  await expect(page.getByRole('button', { name: /landmark/ })).toBeVisible()
  await expect(explorer.getByText('Stale aggregates', { exact: false })).toHaveCount(0)
})

test('edits a real sandbox Debug Observer and keeps gizmo preview local', async ({ page }, info) => {
  const gameCommands: string[] = []
  page.on('request', (request) => {
    if (new URL(request.url()).pathname === '/studio/v1/command' && request.method() === 'POST') gameCommands.push(request.url())
  })
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const panel = page.getByRole('complementary', { name: 'Entity Inspector' })
  await panel.getByText('Debug Observers', { exact: true }).click()
  await panel.getByRole('button', { name: 'Create at Space center' }).click()
  await expect(panel.getByTestId('observer-revision')).toHaveText('1')
  await expect(panel.getByText('Observer host', { exact: true })).toBeVisible()
  await expect(panel.getByText('In-process Runtime', { exact: true })).toBeVisible()
  await expect(panel.getByText('Anchor authority Worker', { exact: true })).toHaveCount(0)
  const scope = new URLSearchParams({ world: 'mmo-seamless', space: 'overworld' })
  const capResponse = await page.request.get('/studio/v1/capabilities')
  const capabilities = await capResponse.json()
  scope.set('instance', capabilities.instanceId)
  scope.set('observer', await panel.getByRole('combobox', { name: 'Debug Observer' }).inputValue())
  const read = async () => {
    const response = await page.request.get('/studio/v1/observers/debug?' + scope)
    expect(response.ok()).toBe(true)
    return (await response.json()).observer
  }
  const before = await read()
  const canvas = page.getByLabel('Live world map')
  await canvas.press('Home')
  await canvas.press('e')
  const radius = panel.getByRole('spinbutton', { name: 'Radius' })
  await expect(page.getByTestId('interaction-mode')).toHaveText('AOI Edit')
  await canvas.press('BracketRight')
  await expect(radius).toHaveValue('13')
  expect((await read()).effective.radius).toBe(12)
  await canvas.press('BracketLeft')
  await expect(radius).toHaveValue('12')
  const box = (await canvas.boundingBox())!
  const fit = Math.min(box.width / 128, box.height / 80) * .83
  const x = box.x + box.width / 2
  const y = box.y + box.height / 2
  await page.mouse.move(x + 12 * fit, y)
  await page.mouse.down()
  await page.mouse.move(x + 45 * fit, y, { steps: 6 })
  await page.mouse.up()
  await expect.poll(async () => Number(await panel.getByRole('spinbutton', { name: 'Radius' }).inputValue())).toBeGreaterThan(40)
  expect((await read()).revision).toBe(before.revision)
  expect((await read()).effective.radius).toBe(12)
  await canvas.press('Enter')
  await expect(panel.getByTestId('observer-revision')).toHaveText('2')
  const after = await read()
  expect(after.effective.radius).toBeGreaterThan(40)
  expect(after.membership.length).toBeGreaterThan(before.membership.length)
  await expect(panel.getByRole('status')).toContainText(/Entered: [0-9]/)
  await panel.getByRole('button', { name: 'Find Observer events' }).click()
  const timeline = page.getByRole('region', { name: 'Event Timeline' })
  await expect(timeline.getByText('Debug Observer #' + scope.get('observer') + ' history')).toBeVisible()
  const changeEvent = timeline.locator('details.event').filter({
    has: page.getByText('observer.configuration.changed', { exact: true }),
  })
  await expect(changeEvent).toHaveCount(1)
  await changeEvent.locator('summary').click()
  const nativeEvent = JSON.parse((await changeEvent.locator('pre').textContent())!)
  expect(nativeEvent).toMatchObject({
    eventOrigin: 'native.runtime', type: 'observer.configuration.changed',
    payload: { observerId: scope.get('observer'), configurationRevision: '2', previouslyOverridden: false, overridden: true,
      previousConfiguration: { shape: 'circle', radius: 12 }, effectiveConfiguration: { shape: 'circle', radius: after.effective.radius } },
  })
  await expect(changeEvent.getByRole('region', { name: 'Previous AOI' })).toContainText('Circle · radius 12')
  await expect(changeEvent.getByRole('region', { name: 'Effective AOI' })).toContainText(`Circle · radius ${after.effective.radius}`)
  await page.screenshot({ path: info.outputPath('observer-configuration-history.png') })
  await timeline.getByRole('button', { name: 'Show all events', exact: true }).click()
  await expect(timeline.getByText('Debug Observer #' + scope.get('observer') + ' history')).toHaveCount(0)
  await panel.getByRole('button', { name: 'Edit AOI' }).click()
  await panel.getByLabel('AOI shape').selectOption('rectangle')
  const draftWidth = panel.getByRole('spinbutton', { name: 'Width' })
  await draftWidth.fill('31')
  await draftWidth.press('Escape')
  await expect(panel.getByRole('button', { name: 'Edit AOI' })).toBeVisible()
  await expect(canvas).toBeFocused()
  await expect(timeline).toBeVisible()
  await expect(panel.getByText('Debug Observers', { exact: true })).toBeVisible()
  expect(await read()).toMatchObject({ revision: after.revision, effective: after.effective, membership: after.membership })

  await panel.getByRole('button', { name: 'Edit AOI' }).click()
  await panel.getByLabel('AOI shape').selectOption('rectangle')
  const width = panel.getByRole('spinbutton', { name: 'Width' })
  const height = panel.getByRole('spinbutton', { name: 'Height' })
  const offsetX = panel.getByRole('spinbutton', { name: 'Offset X' })
  const offsetY = panel.getByRole('spinbutton', { name: 'Offset Y' })
  const number = async (input: typeof width) => Number(await input.inputValue())
  const dragHandle = async (x0: number, y0: number, x1: number, y1: number) => {
    await page.mouse.move(x + x0 * fit, y - y0 * fit)
    await page.mouse.down()
    await page.mouse.move(x + x1 * fit, y - y1 * fit, { steps: 6 })
    await page.mouse.up()
  }
  await page.mouse.move(x + 12 * fit, y)
  await page.mouse.down()
  await page.mouse.move(x + 16 * fit, y, { steps: 3 })
  await expect.poll(() => number(width)).toBeGreaterThan(28)
  await page.evaluate(() => window.dispatchEvent(new Event('blur')))
  await page.mouse.up()
  await expect(width).toHaveValue('24')

  await dragHandle(12, 0, 20, 0)
  await dragHandle(0, 8, 0, 14)
  await dragHandle(0, 0, 5, 4)
  const requested = { width: await number(width), height: await number(height),
    offset: { X: await number(offsetX), Y: await number(offsetY) } }
  expect(requested.width).toBeCloseTo(40, 0)
  expect(requested.height).toBeCloseTo(28, 0)
  expect(requested.offset.X).toBeCloseTo(5, 0)
  expect(requested.offset.Y).toBeCloseTo(4, 0)
  expect((await read()).effective).toEqual(after.effective)
  await page.screenshot({ path: info.outputPath('rectangle-debug-observer-preview.png') })
  await canvas.press('Enter')
  await expect(panel.getByTestId('observer-revision')).toHaveText('3')
  expect((await read()).effective).toMatchObject({ shape: 'rectangle', ...requested, hysteresis: 2 })
  await panel.getByRole('button', { name: 'Reset', exact: true }).click()
  await expect(panel.getByTestId('observer-revision')).toHaveText('4')
  expect((await read()).membership).toEqual(before.membership)
  await panel.getByRole('button', { name: 'Close Observer' }).click()
  await expect(panel.getByRole('status')).toHaveText('Observer closed.')
  expect((await page.request.get('/studio/v1/observers/debug?' + scope)).status()).toBe(404)
  expect(gameCommands).toEqual([])
  await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
  const diagnostics = page.getByRole('table', { name: 'Runtime metric samples' })
  const open = diagnostics.getByRole('row').filter({ hasText: 'observers.debug.open' })
  await expect(open.getByRole('cell').nth(2)).toHaveText('0')
  const updates = diagnostics.getByRole('row').filter({ hasText: 'observers.debug.configuration.updates' })
  await expect(updates.getByRole('cell').nth(2)).toHaveText('3')
})

test('routes configurable Studio shortcuts across maps, dialogs and workspaces', async ({ page }, info) => {
  const viewCenters: number[][] = []
  page.on('websocket', (socket) => {
    const url = new URL(socket.url())
    if (url.pathname !== '/studio/v1/stream') return
    const bounds = url.searchParams.get('bounds')?.split(',').map(Number) ?? []
    if (bounds.length === 4) viewCenters.push([(bounds[0] + bounds[2]) / 2, (bounds[1] + bounds[3]) / 2])
  })
  await page.goto(attachedOrigin + '/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const canvas = page.getByLabel('Live world map')
  await expect(canvas).toBeVisible()
  const select = page.getByRole('button', { name: '□ Select', exact: true })
  const pan = page.getByRole('button', { name: '↔ Pan', exact: true })
  const primary = await page.evaluate(() => navigator.platform.includes('Mac') ? 'Meta' : 'Control')
  const palette = page.getByRole('dialog', { name: 'Command Palette' })
  const search = palette.getByRole('combobox', { name: 'Search commands' })
  await canvas.press('F2')
  await expect(search).toBeFocused()
  await search.press('Escape')
  await expect(canvas).toBeFocused()
  await canvas.press(primary + '+k')
  await expect(search).toBeFocused()
  await search.fill('camera follow')
  await expect(palette.getByRole('option')).toHaveCount(1)
  await expect(palette.getByRole('option')).toContainText('Follow selected entity')
  await search.fill('saved views')
  await expect(palette.getByRole('option')).toHaveCount(1)
  await expect(palette.getByRole('option')).toContainText('Camera bookmarks')
  await search.fill('trace')
  await expect(palette.getByRole('option', { name: /Open Trace Explorer/ })).toHaveAttribute('aria-disabled', 'true')
  await search.press('Enter')
  await expect(palette).toBeVisible()
  await search.fill('keymap')
  await search.press('Enter')

  const settings = page.getByRole('dialog', { name: 'Keymap Settings' })
  const shortcutSearch = settings.getByRole('textbox', { name: 'Search shortcuts' })
  await expect(shortcutSearch).toBeFocused()
  await shortcutSearch.fill('apply aoi')
  await expect(settings.getByText('Capability · Observer configuration', { exact: true })).toBeVisible()
  await expect(settings.getByText('Permission · Control of the current Observer', { exact: true })).toBeVisible()
  await expect(settings.getByText('Confirmation · Production Player Observer changes', { exact: true })).toBeVisible()
  await shortcutSearch.clear()
  const modal = (await settings.boundingBox())!
  const viewport = page.viewportSize()!
  expect(modal.x + modal.width / 2).toBeCloseTo(viewport.width / 2, 0)
  expect(modal.y + modal.height / 2).toBeCloseTo(viewport.height / 2, 0)
  await page.screenshot({ path: info.outputPath('keymap-settings.png') })
  await settings.getByRole('textbox', { name: 'Search shortcuts' }).fill('box select')
  await settings.getByRole('combobox', { name: 'Action category' }).selectOption('Selection')
  const add = settings.getByRole('button', { name: 'Add shortcut for Box select' })
  await add.click()
  const capture = settings.getByLabel('New shortcut for Box select')
  await capture.press('h')
  await expect(settings.getByRole('alert')).toContainText('conflicts with')
  await capture.press(primary + '+l')
  await expect(settings.getByRole('alert')).toContainText('cannot be used')
  await capture.press('b')
  await expect(settings.getByRole('status')).toHaveText('Keymap saved.')
  await settings.getByRole('button', { name: 'Remove V from Box select' }).click()
  await settings.getByRole('textbox', { name: 'Search shortcuts' }).fill('chunk grid')
  await settings.getByRole('combobox', { name: 'Action category' }).selectOption('Layers')
  await settings.getByRole('button', { name: 'Add shortcut for Toggle Chunk grid' }).click()
  await settings.getByLabel('New shortcut for Toggle Chunk grid').press('j')
  await expect(settings.getByRole('status')).toHaveText('Keymap saved.')
  await settings.getByRole('button', { name: 'Add shortcut for Toggle Chunk grid' }).click()
  await settings.getByLabel('New shortcut for Toggle Chunk grid').press('Shift+J')
  await settings.getByRole('textbox', { name: 'Search shortcuts' }).fill('Shift+J')
  await expect(settings.getByRole('button', { name: 'Remove Shift+J from Toggle Chunk grid' })).toBeVisible()
  await expect(settings.getByRole('button', { name: 'Add shortcut for Toggle Cell borders' })).toHaveCount(0)
  await settings.getByRole('textbox', { name: 'Search shortcuts' }).fill('box select')
  await settings.getByRole('combobox', { name: 'Action category' }).selectOption('Selection')

  const downloadPromise = page.waitForEvent('download')
  await settings.getByRole('button', { name: 'Export Keymap' }).click()
  const download = await downloadPromise
  expect(download.suggestedFilename()).toBe('worldfabric-keymap.json')
  const path = (await download.path())!
  await settings.getByRole('button', { name: 'Restore shortcut defaults for Box select' }).click()
  await expect(settings.getByRole('button', { name: 'Remove V from Box select' })).toBeVisible()
  await settings.getByRole('button', { name: 'Reset all' }).click()
  await settings.getByLabel('Import Keymap').setInputFiles(path)
  await expect(settings.getByRole('status')).toHaveText('Keymap saved.')
  await settings.getByRole('button', { name: /Remove B from Box select/ }).waitFor()
  await settings.getByLabel('Import Keymap').setInputFiles({
    name: 'invalid.json', mimeType: 'application/json', buffer: Buffer.from('{"version":42,"overrides":{}}'),
  })
  await expect(settings.getByRole('alert')).toContainText('Unsupported Keymap')
  await settings.getByRole('textbox', { name: 'Search shortcuts' }).press('Escape')
  await expect(canvas).toBeFocused()
  await expect(select).toHaveAttribute('title', 'Box select (B)')
  await canvas.press('v')
  await expect(pan).toHaveAttribute('aria-pressed', 'true')
  await canvas.press('b')
  await expect(select).toHaveAttribute('aria-pressed', 'true')

  await page.reload()
  await expect(canvas).toBeVisible()
  await expect(select).toHaveAttribute('title', 'Box select (B)')
  const filter = page.getByLabel('Entity type filter')
  await expect.poll(() => viewCenters.length).toBeGreaterThan(0)
  const beforeText = viewCenters.at(-1)
  await filter.pressSequentially('wasd')
  await expect(filter).toHaveValue('wasd')
  await filter.press('b')
  await expect(pan).toHaveAttribute('aria-pressed', 'true')
  await filter.fill('')
  await page.waitForTimeout(330)
  expect(viewCenters.at(-1)).toEqual(beforeText)
  await canvas.press('g')
  const coordinate = page.getByRole('dialog', { name: 'Go to coordinate' })
  await expect(coordinate.getByRole('spinbutton', { name: 'X (world units)' })).toBeFocused()
  await page.keyboard.press('b')
  await expect(pan).toHaveAttribute('aria-pressed', 'true')
  await coordinate.getByRole('button', { name: 'Close' }).focus()
  await page.keyboard.press('d')
  await page.keyboard.press('b')
  await expect(pan).toHaveAttribute('aria-pressed', 'true')
  expect(viewCenters.at(-1)).toEqual(beforeText)
  await page.keyboard.press('Shift+/')
  await expect(page.getByRole('dialog')).toHaveCount(1)
  await expect(coordinate).toBeVisible()
  await coordinate.getByRole('spinbutton', { name: 'X (world units)' }).fill('5')
  await coordinate.getByRole('spinbutton', { name: 'Y (world units)' }).fill('-3')
  await coordinate.getByRole('button', { name: 'Center map' }).click()
  await expect(coordinate).toBeHidden()
  await expect(canvas).toBeFocused()
  await expect.poll(() => viewCenters.at(-1)).toEqual([5, -3])

  const chunks = page.getByRole('checkbox', { name: 'Chunk grid' })
  await expect(chunks.locator('..')).toHaveAttribute('title', 'Toggle Chunk grid (J / Shift+J)')
  const previous = await chunks.isChecked()
  await canvas.focus()
  await canvas.evaluate((element) => {
    const presses: boolean[] = []
    element.addEventListener('keydown', (event) => {
      if (event instanceof KeyboardEvent && event.isTrusted && event.code === 'KeyJ') {
        presses.push(event.repeat)
        element.dataset.observedKeyRepeat = JSON.stringify(presses)
      }
    })
  })
  await page.keyboard.down('KeyJ')
  await page.keyboard.down('KeyJ')
  await page.keyboard.down('KeyJ')
  await page.keyboard.up('KeyJ')
  await expect(canvas).toHaveAttribute('data-observed-key-repeat', '[false,true,true]')
  if (previous) await expect(chunks).not.toBeChecked()
  else await expect(chunks).toBeChecked()
  await canvas.press(primary + '+k')
  await search.fill('chunk grid')
  await search.press('Enter')
  if (previous) await expect(chunks).toBeChecked()
  else await expect(chunks).not.toBeChecked()
  await canvas.press(primary + '+k')
  await search.fill('open replay')
  await search.press('Enter')
  await expect(page.getByRole('region', { name: 'Observation Replay' })).toBeVisible()
  await canvas.press(primary + '+k')
  await expect(palette.getByRole('option').first()).toContainText('Open Replay')
  await search.press('Escape')
  await page.getByRole('button', { name: 'Shortcuts', exact: true }).click()
  const reference = page.getByRole('dialog', { name: 'Keyboard Shortcuts' })
  await expect(reference.getByText('Box select', { exact: true })).toBeVisible()
  await expect(reference.getByRole('button', { name: 'Keymap Settings' })).toBeVisible()
  await reference.getByRole('button', { name: 'Close' }).click()
  await expect(reference).toBeHidden()
})

test('routes supported Runtime map layers through the Command Palette', async ({ page }) => {
  await page.goto('/#/world')
  const scenario = page.getByLabel('Scenario', { exact: true })
  const load = page.getByRole('button', { name: 'Load scenario' })
  await load.click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const palette = page.getByRole('dialog', { name: 'Command Palette' })
  const toggle = async (label: string) => {
    const layer = page.getByRole('checkbox', { name: label, exact: true })
    await expect(layer).toBeEnabled()
    const previous = await layer.isChecked()
    await page.getByRole('button', { name: 'Commands', exact: true }).click()
    await palette.getByRole('combobox').fill('Toggle ' + label)
    await palette.getByRole('option', { name: 'Toggle ' + label }).click()
    await expect(layer).toBeChecked({ checked: !previous })
    await layer.setChecked(previous)
    await expect(layer).toBeChecked({ checked: previous })
  }
  for (const label of ['Player AOI', 'Cell boundaries', 'Chunk grid', 'Authority rings', 'Ghost replicas', 'Chunk density']) {
    await toggle(label)
  }
  await page.getByRole('button', { name: 'Playground', exact: true }).last().click()
  await page.getByRole('button', { name: 'Unload', exact: true }).click()
  // The old Playground unmounts when Sandbox returns to the unloaded state.
  await expect(page.getByRole('heading', { name: 'No active world' })).toBeVisible()
  await scenario.selectOption('slg-sticky')
  await expect(scenario).toHaveValue('slg-sticky')
  const loaded = page.waitForResponse((response) =>
    response.request().method() === 'POST' && new URL(response.url()).pathname === '/studio/v1/scenario')
  await load.click()
  const runtime = await loaded
  expect(runtime.ok(), 'SLG Runtime accepted the scenario').toBe(true)
  expect((await runtime.json()).definition.id).toBe('slg-sticky')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await toggle('March route')
})

test('keeps native Chromium IME composition inside the Command Palette', async ({ page }) => {
  await page.goto(attachedOrigin + '/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Commands', exact: true }).click()
  const palette = page.getByRole('dialog', { name: 'Command Palette' })
  const search = palette.getByRole('combobox', { name: 'Search commands' })
  await expect(search).toBeFocused()
  await search.evaluate((input) => {
    input.addEventListener('keydown', (event) => {
      if (event instanceof KeyboardEvent && event.key === 'Enter') input.dataset.composingEnter = String(event.isComposing && event.isTrusted)
    })
  })
  const input = await page.context().newCDPSession(page)
  try {
    const composition = 'saved views'
    await input.send('Input.imeSetComposition', { text: composition, selectionStart: composition.length, selectionEnd: composition.length })
    await expect(search).toHaveValue(composition)
    await expect(palette.getByRole('option')).toContainText('Camera bookmarks')
    await search.press('Enter')
    await expect(search).toHaveAttribute('data-composing-enter', 'true')
    await expect(palette).toBeVisible()
    await input.send('Input.insertText', { text: composition })
    await search.press('Enter')
    await expect(search).not.toBeVisible()
    await expect(page.getByRole('dialog', { name: 'Camera bookmarks' })).toBeVisible()
  } finally {
    await input.detach()
  }
})

test('isolates Player Control from camera keys and stops the real actor after disconnect', async ({ page, request }) => {
  const centers: number[][] = []
  const keyboardCommands: string[] = []
  let acceptedReleases = 0
  page.on('websocket', (socket) => {
    const url = new URL(socket.url())
    if (url.pathname !== '/studio/v1/stream') return
    const bounds = url.searchParams.get('bounds')?.split(',').map(Number) ?? []
    if (bounds.length === 4) centers.push([(bounds[0] + bounds[2]) / 2, (bounds[1] + bounds[3]) / 2])
  })
  page.on('request', (sent) => {
    if (new URL(sent.url()).pathname === '/studio/v1/command' && sent.method() === 'POST') {
      keyboardCommands.push(sent.postDataJSON().action)
    }
  })
  page.on('response', (response) => {
    const sent = response.request()
    if (response.ok() && new URL(sent.url()).pathname === '/studio/v1/command' &&
        sent.method() === 'POST' && sent.postDataJSON().action === 'keyboard-leave') acceptedReleases++
  })
  await page.goto(sandboxOrigin + '/#/world')
  try {
    await page.getByRole('button', { name: 'Load scenario' }).click()
    await expect(page.locator('.connection-status')).toHaveText('Live connection')
    const canvas = page.getByLabel('Live world map')
    await canvas.press('Home')
    await expect.poll(() => centers.length).toBeGreaterThan(0)
    const capabilities = await (await request.get(sandboxOrigin + '/studio/v1/capabilities')).json()
    const query = new URLSearchParams({ world: capabilities.worldId, space: 'overworld', instance: capabilities.instanceId })
    const actor = async () => {
      const response = await request.get(sandboxOrigin + '/studio/v1/entity/' + capabilities.scenario.actor + '?' + query)
      await expect(response).toBeOK()
      return response.json()
    }
    const initialCenter = centers.at(-1)
    await page.keyboard.down('d')
    await expect.poll(() => centers.at(-1)).not.toEqual(initialCenter)
    await page.keyboard.up('d')
    expect(keyboardCommands).toEqual([])
    expect((await actor()).velocity).toEqual({ X: 0, Y: 0 })
    await canvas.press('Home')
    await expect.poll(() => centers.at(-1)).toEqual(initialCenter)

    await page.getByRole('button', { name: 'Playground', exact: true }).click()
    const enter = page.getByRole('button', { name: 'Enter Player Control', exact: true })
    const mode = page.getByTestId('interaction-mode')
    await enter.click()
    await expect(mode).toHaveText('Player Control')
    await expect(canvas).toBeFocused()
    const gameCenter = centers.at(-1)
    const position = (await actor()).position.X
    await page.keyboard.down('d')
    await page.keyboard.down('ArrowRight')
    await page.keyboard.up('d')
    await expect.poll(async () => (await actor()).position.X).toBeGreaterThan(position + 7)
    expect((await actor()).velocity.X).toBeGreaterThan(0)
    expect(centers.at(-1)).toEqual(gameCenter)
    await page.keyboard.up('ArrowRight')
    await expect.poll(async () => (await actor()).velocity).toEqual({ X: 0, Y: 0 })

    await page.keyboard.down('d')
    await expect.poll(async () => (await actor()).velocity.X).toBeGreaterThan(0)
    await page.getByLabel('Entity type filter').focus()
    await expect.poll(async () => (await actor()).velocity).toEqual({ X: 0, Y: 0 })
    await page.keyboard.up('d')
    await page.getByLabel('Entity type filter').press('d')
    expect((await actor()).velocity).toEqual({ X: 0, Y: 0 })
    await page.getByLabel('Entity type filter').fill('')

    await canvas.focus()
    await page.keyboard.down('d')
    await expect.poll(async () => (await actor()).velocity.X).toBeGreaterThan(0)
    await page.evaluate(() => window.dispatchEvent(new Event('blur')))
    await expect(mode).toHaveText('Explore')
    await expect.poll(async () => (await actor()).velocity).toEqual({ X: 0, Y: 0 })
    await page.keyboard.up('d')

    await enter.click()
    await expect(mode).toHaveText('Player Control')
    await canvas.press('Shift+Escape')
    await expect(mode).toHaveText('Explore')
    await expect.poll(async () => (await actor()).velocity).toEqual({ X: 0, Y: 0 })

    await enter.click()
    await expect(mode).toHaveText('Player Control')
    await page.keyboard.down('d')
    await expect.poll(async () => (await actor()).velocity.X).toBeGreaterThan(0)
    const releasesBeforeDisconnect = acceptedReleases
    await page.context().setOffline(true)
    await expect(mode).toHaveText('Explore')
    await expect.poll(async () => (await actor()).velocity, { timeout: 2500 }).toEqual({ X: 0, Y: 0 })
    expect(acceptedReleases).toBe(releasesBeforeDisconnect)
    await page.context().setOffline(false)
    await page.keyboard.up('d')
    const stopped = (await actor()).position
    await expect(page.locator('.connection-status')).toHaveText('Live connection')
    expect((await actor()).position).toEqual(stopped)
    await expect(mode).toHaveText('Explore')

    const denied = await request.post(sandboxOrigin + '/studio/v1/command', {
      headers: { Origin: attachedOrigin },
      data: { instanceId: capabilities.instanceId, id: 'cross-origin-keyboard', action: 'keyboard-enter' },
    })
    expect(denied.status()).toBe(403)
    await page.goto(attachedOrigin + '/#/world')
    await expect(page.getByRole('button', { name: 'Enter Player Control', exact: true })).toHaveCount(0)
    const unsupported = await request.post(attachedOrigin + '/studio/v1/command', {
      headers: { Origin: attachedOrigin },
      data: { instanceId: capabilities.instanceId, id: 'read-only-keyboard', action: 'keyboard-enter' },
    })
    expect(unsupported.status()).toBe(501)
  } finally {
    const stopped = await request.delete(sandboxOrigin + '/studio/v1/scenario', { headers: { Origin: sandboxOrigin } })
    await expect(stopped).toBeOK()
  }
})

test('applies navigation preferences to actual Runtime viewport subscriptions', async ({ page }, info) => {
  const snapshots: number[][] = []
  const commands: string[] = []
  page.on('request', (request) => {
    if (new URL(request.url()).pathname === '/studio/v1/command') commands.push(request.url())
  })
  page.on('websocket', (socket) => {
    const url = new URL(socket.url())
    const bounds = url.searchParams.get('bounds')?.split(',').map(Number)
    if (url.pathname !== '/studio/v1/stream' || bounds?.length !== 4) return
    socket.on('framereceived', ({ payload }) => {
      if (typeof payload === 'string' && JSON.parse(payload).type === 'snapshot') snapshots.push(bounds)
    })
  })
  const current = () => snapshots.at(-1) ?? [0, 0, 0, 0]
  const width = () => current()[2] - current()[0]
  const centerX = () => (current()[0] + current()[2]) / 2
  const centerY = () => (current()[1] + current()[3]) / 2
  await page.goto(attachedOrigin + '/#/world')
  const canvas = page.getByLabel('Live world map')
  await expect(canvas).toBeVisible()
  const open = async () => {
    await page.getByRole('button', { name: 'Commands', exact: true }).click()
    await page.getByRole('combobox', { name: 'Search commands' }).fill('navigation settings')
    await page.getByRole('option', { name: 'Navigation settings Studio' }).click()
    const dialog = page.getByRole('dialog', { name: 'Navigation Settings' })
    await expect(dialog).toBeVisible()
    return dialog
  }
  let dialog = await open()
  await dialog.getByLabel('Vertical wheel and scroll').selectOption('pan')
  await dialog.getByLabel('Zoom sensitivity').press('End')
  await dialog.getByLabel('Pointer pan sensitivity').press('End')
  await dialog.getByLabel('Keyboard camera speed').press('End')
  await dialog.getByLabel('Smooth zoom').check()
  await page.screenshot({ path: info.outputPath('navigation-settings.png') })
  await dialog.getByRole('button', { name: 'Close', exact: true }).click()

  snapshots.length = 0
  await page.reload()
  await expect(canvas).toBeVisible()
  dialog = await open()
  await expect(dialog.getByLabel('Vertical wheel and scroll')).toHaveValue('pan')
  await expect(dialog.getByLabel('Keyboard camera speed')).toHaveValue('3')
  await expect(dialog.getByLabel('Smooth zoom')).toBeChecked()
  await dialog.getByRole('button', { name: 'Close', exact: true }).click()

  const capabilities = await page.request.get(attachedOrigin + '/studio/v1/capabilities')
  await expect(capabilities).toBeOK()
  const { bounds: worldBounds } = (await capabilities.json()).spaces[0]
  await canvas.press('Home')
  const box = (await canvas.boundingBox())!
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2)
  // A restored view can publish before Home finishes fitting the map.
  const fittedUnitsPerPixel = Math.max(
    (worldBounds.Max.X - worldBounds.Min.X) / box.width,
    (worldBounds.Max.Y - worldBounds.Min.Y) / box.height,
  ) / .83
  await expect.poll(width).toBeCloseTo((box.width + 8) * fittedUnitsPerPixel, 1)
  await expect.poll(centerX).toBeCloseTo((worldBounds.Min.X + worldBounds.Max.X) / 2, 1)
  await expect.poll(centerY).toBeCloseTo((worldBounds.Min.Y + worldBounds.Max.Y) / 2, 1)
  const baseline = [centerX(), centerY(), width()]
  const worldUnitsPerPixel = baseline[2] / (box.width + 8)
  await page.mouse.wheel(25, 40)
  await expect.poll(centerX).toBeCloseTo(baseline[0] + 25 * 3 * worldUnitsPerPixel, 1)
  await expect.poll(centerY).toBeCloseTo(baseline[1] - 40 * 3 * worldUnitsPerPixel, 1)
  expect(width()).toBeCloseTo(baseline[2], 1)

  const panned = current()
  const zoomBox = (await canvas.boundingBox())!
  await page.mouse.move(zoomBox.x + zoomBox.width / 4, zoomBox.y + zoomBox.height / 2)
  const anchor = await canvas.evaluateHandle((element) => ({ event: new Promise<{ x: number; y: number }>((resolve) => {
    element.addEventListener('wheel', (event) => {
      const pointer = event as WheelEvent
      const rect = element.getBoundingClientRect()
      // Account for the public viewport's four logical pixels of overscan on each edge.
      resolve({ x: (pointer.clientX - rect.left - rect.width / 2) / (rect.width + 8),
        y: (rect.top + rect.height / 2 - pointer.clientY) / (rect.height + 8) })
    }, { once: true, capture: true })
  }) }))
  await page.keyboard.down('Control')
  await page.mouse.wheel(0, -120)
  await page.keyboard.up('Control')
  const at = await anchor.evaluate(({ event }) => event)
  await anchor.dispose()
  expect(at.x).toBeLessThan(-.15)
  const atCursor = (bounds: number[]) => {
    return [(bounds[0] + bounds[2]) / 2 + at.x * (bounds[2] - bounds[0]),
      (bounds[1] + bounds[3]) / 2 + at.y * (bounds[3] - bounds[1])]
  }
  await expect.poll(width).toBeLessThan(baseline[2] * .8)
  const beforeAnchor = atCursor(panned)
  await expect.poll(() => atCursor(current())[0]).toBeCloseTo(beforeAnchor[0], 1)
  await expect.poll(() => atCursor(current())[1]).toBeCloseTo(beforeAnchor[1], 1)

  await page.emulateMedia({ reducedMotion: 'reduce' })
  dialog = await open()
  await dialog.getByLabel('Invert pointer pan').check()
  await dialog.getByRole('button', { name: 'Close', exact: true }).click()
  const beforeInvert = centerX()
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2)
  await page.mouse.wheel(30, 0)
  await expect.poll(centerX).toBeLessThan(beforeInvert - 1)
  const beforeReducedZoom = width()
  await canvas.press('Equal')
  await expect.poll(width).toBeLessThan(beforeReducedZoom * .7)
  const keyboardPan = async () => {
    const before = centerX()
    await canvas.focus()
    await expect(canvas).toBeFocused()
    await page.keyboard.down('d')
    await page.evaluate(() => new Promise<void>((resolve) => {
      let frames = 0
      const next = () => { if (++frames === 8) resolve(); else requestAnimationFrame(next) }
      requestAnimationFrame(next)
    }))
    await page.keyboard.up('d')
    await expect.poll(centerX).toBeGreaterThan(before)
    return centerX() - before
  }
  const fast = await keyboardPan()
  dialog = await open()
  await dialog.getByLabel('Keyboard camera speed').press('Home')
  await dialog.getByRole('button', { name: 'Close', exact: true }).click()
  await expect(page.getByRole('button', { name: 'Commands', exact: true })).toBeFocused()
  const slow = await keyboardPan()
  expect(fast).toBeGreaterThan(slow * 2)
  expect(commands).toEqual([])
})

test('paints bounded Runtime Chunk density at a detailed camera scale', async ({ page }, info) => {
  await page.goto(sandboxOrigin + '/#/world')
  await page.getByLabel('Scenario', { exact: true }).selectOption('mmo-seamless')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  try {
    await expect(page.locator('.connection-status')).toHaveText('Live connection')
    const explorer = page.getByRole('region', { name: 'World Explorer' })
    const canvas = explorer.getByLabel('Live world map')
    const capsResponse = await page.request.get('/studio/v1/capabilities')
    await expect(capsResponse).toBeOK()
    const caps = await capsResponse.json()
    expect(caps.queries).toContain('chunk-population')
    const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
    await inspector.getByRole('textbox', { name: 'Entity ID' }).fill(caps.scenario.actor)
    await inspector.getByRole('button', { name: 'Find', exact: true }).click()
    await expect(inspector.getByRole('group', { name: 'Selected entity details' })).toContainText(caps.scenario.actor)
    await canvas.press('F')
    for (let i = 0; i < 5; i++) await canvas.press('=')
    const sampleResponse = page.waitForResponse((response) =>
      new URL(response.url()).pathname === '/studio/v1/spatial/chunks')
    const layer = page.getByRole('checkbox', { name: 'Chunk density', exact: true })
    await layer.check()
    const response = await sampleResponse
    expect(response.ok()).toBe(true)
    const sample = await response.json()
    expect(sample.worldId).toBe(caps.worldId)
    expect(sample.instanceId).toBe(caps.instanceId)
    expect(sample.chunks.length).toBeGreaterThan(0)
    expect(sample.chunks.length).toBeLessThanOrEqual(64)
    expect(sample.chunks.some((chunk: { logicalCount: string }) => BigInt(chunk.logicalCount) > 0n)).toBe(true)
    const status = explorer.getByRole('status').filter({ hasText: 'Runtime Chunk density' })
    await expect(status).toContainText(sample.chunks.length + ' Chunks')
    await expect(status).toBeVisible()
    const map = await canvas.boundingBox()
    const legend = await status.boundingBox()
    expect(legend!.y).toBeGreaterThan(map!.y + map!.height / 2)
    await expect(canvas).toHaveAttribute('data-runtime-chunk-density', String(sample.chunks.length))
    await page.screenshot({ path: info.outputPath('runtime-chunk-density.png') })
    await writeFile(info.outputPath('runtime-chunk-density.json'), JSON.stringify(sample, null, 2) + '\n')
    await layer.uncheck()
    await expect(canvas).not.toHaveAttribute('data-runtime-chunk-density', /.+/)
  } finally {
    await page.request.delete('/studio/v1/scenario')
  }
})

test('navigates real camera destinations, history, and scoped bookmarks', async ({ page, request }, info) => {
  const snapshots: number[][] = []
  page.on('websocket', (socket) => {
    const url = new URL(socket.url())
    const bounds = url.searchParams.get('bounds')?.split(',').map(Number)
    if (url.pathname !== '/studio/v1/stream' || bounds?.length !== 4) return
    socket.on('framereceived', ({ payload }) => {
      if (typeof payload === 'string' && JSON.parse(payload).type === 'snapshot') snapshots.push(bounds)
    })
  })
  const center = () => {
    const [left, bottom, right, top] = snapshots.at(-1) ?? [0, 0, 0, 0]
    return [left + (right - left) / 2, bottom + (top - bottom) / 2]
  }
  const width = () => {
    const [left, , right] = snapshots.at(-1) ?? [0, 0, Infinity]
    return right - left
  }
  const at = async (X: number, Y: number) => {
    await expect.poll(() => center()[0]).toBeCloseTo(X, 3)
    await expect.poll(() => center()[1]).toBeCloseTo(Y, 3)
  }
  const stopScenario = () => request.delete(sandboxOrigin + '/studio/v1/scenario', { headers: { Origin: sandboxOrigin } })
  await page.goto(sandboxOrigin + '/#/world')
  try {
    await page.getByRole('button', { name: 'Load scenario' }).click()
    await expect(page.locator('.connection-status')).toHaveText('Live connection')
    const explorer = page.getByRole('region', { name: 'World Explorer' })
    const canvas = explorer.getByLabel('Live world map')
    const previous = explorer.getByRole('button', { name: 'Previous view', exact: true })
    const next = explorer.getByRole('button', { name: 'Next view', exact: true })
    const area = page.getByRole('dialog', { name: 'Zoom to area' })
    const bookmarks = page.getByRole('dialog', { name: 'Camera bookmarks' })
    const openArea = () => explorer.getByRole('button', { name: 'Area', exact: true }).click()
    const openBookmarks = () => explorer.getByRole('button', { name: 'Bookmarks', exact: true }).click()
    const fit = () => area.getByRole('button', { name: 'Fit area', exact: true }).click()
    await expect.poll(width).toBeGreaterThan(128)
    await expect(previous).toBeDisabled()
    await expect(next).toBeDisabled()

    await openArea()
    await area.getByLabel('Cell', { exact: true }).selectOption('east')
    await fit()
    await at(32, 0)
    const [eastMinX, eastMinY, eastMaxX, eastMaxY] = snapshots.at(-1)!
    expect(eastMinX).toBeLessThan(0)
    expect(eastMinY).toBeLessThan(-40)
    expect(eastMaxX).toBeGreaterThan(64)
    expect(eastMaxY).toBeGreaterThan(40)
    await previous.click()
    await at(0, 0)
    await next.click()
    await at(32, 0)

    await openArea()
    await area.getByLabel('Area type').selectOption('chunk')
    await area.getByLabel('Chunk X').fill('-2')
    await area.getByLabel('Chunk Y').fill('0')
    const chunkSample = page.waitForResponse((response) =>
      new URL(response.url()).pathname === '/studio/v1/spatial/chunks/-2/0')
    await area.getByRole('button', { name: 'Read Chunk population' }).click()
    const chunkResponse = await chunkSample
    expect(chunkResponse.ok()).toBe(true)
    const chunk = await chunkResponse.json()
    expect(chunk.bounds).toEqual({ Min: { X: -16, Y: 0 }, Max: { X: -8, Y: 8 } })
    await expect(area.getByRole('status')).toContainText('Logical entities: ' + chunk.logicalCount)
    await page.screenshot({ path: info.outputPath('chunk-population.png') })
    await writeFile(info.outputPath('chunk-population.json'), JSON.stringify(chunk, null, 2) + '\n')
    await fit()
    await at(-12, 4)
    const chunkView = snapshots.at(-1)
    await openBookmarks()
    await bookmarks.getByLabel('Bookmark name').fill('West chunk')
    await bookmarks.getByRole('button', { name: 'Save current view' }).click()
    await expect(bookmarks.getByRole('button', { name: 'Open view West chunk' })).toBeVisible()
    await page.screenshot({ path: info.outputPath('camera-bookmarks.png') })
    await bookmarks.getByRole('button', { name: 'Close' }).click()

    await openArea()
    await area.getByLabel('Area type').selectOption('region')
    for (const [label, value] of [['Minimum X', '5'], ['Minimum Y', '-4'], ['Maximum X', '25'], ['Maximum Y', '8']]) {
      await area.getByLabel(label).fill(value)
    }
    await fit()
    await at(15, 2)
    await canvas.press('Home')
    await at(0, 0)
    await expect.poll(width).toBeGreaterThan(128)

    await page.reload()
    await expect(page.locator('.connection-status')).toHaveText('Live connection')
    await openBookmarks()
    await bookmarks.getByRole('button', { name: 'Open view West chunk' }).click()
    await expect.poll(() => snapshots.at(-1)).toEqual(chunkView)

    const minimap = explorer.getByRole('button', { name: 'World overview' })
    const box = (await minimap.locator('canvas').boundingBox())!
    const overviewScale = Math.min(box.width / 128, box.height / 80) * .83
    await page.mouse.click(box.x + box.width / 2 + 16 * overviewScale, box.y + box.height / 2)
    await expect.poll(() => center()[0]).toBeCloseTo(16, 0)
    await expect(canvas).toBeFocused()
    await minimap.press('Enter')
    await expect(page.getByRole('dialog', { name: 'Go to coordinate' })).toBeVisible()
    await page.keyboard.press('Escape')

    await canvas.press('Home')
    await page.getByRole('button', { name: 'player #1', exact: true }).click()
    await explorer.getByRole('button', { name: 'Fit selection' }).click()
    await at(-8, 0)
    await expect.poll(width).toBeLessThan(10)

    await canvas.press('Home')
    await expect.poll(width).toBeGreaterThan(128)
    await explorer.getByRole('button', { name: '□ Select', exact: true }).click()
    const map = (await canvas.boundingBox())!
    const scale = Math.min(map.width / 128, map.height / 80) * .83
    const middleX = map.x + map.width / 2
    const middleY = map.y + map.height / 2
    await page.mouse.move(middleX - 11 * scale, middleY - 4 * scale)
    await page.mouse.down()
    await page.mouse.move(middleX - 2 * scale, middleY + 3 * scale, { steps: 4 })
    await page.mouse.up()
    await expect(explorer.getByText('2 selected')).toBeVisible()
    await explorer.getByRole('button', { name: 'Fit selection' }).click()
    await at(-6.5, 0.5)
    const [selectionMinX, selectionMinY, selectionMaxX, selectionMaxY] = snapshots.at(-1)!
    expect(selectionMinX).toBeLessThan(-8)
    expect(selectionMinY).toBeLessThan(0)
    expect(selectionMaxX).toBeGreaterThan(-5)
    expect(selectionMaxY).toBeGreaterThan(1)

    const before = await (await request.get(sandboxOrigin + '/studio/v1/capabilities')).json()
    const updated = await request.post(sandboxOrigin + '/studio/v1/scenario', {
      headers: { Origin: sandboxOrigin }, data: { id: 'mmo-seamless' },
    })
    await expect(updated).toBeOK()
    expect((await updated.json()).instanceId).not.toBe(before.instanceId)
    await expect.poll(width).toBeGreaterThan(128)
    await openBookmarks()
    await expect(bookmarks.getByText('No saved views for this Space.')).toBeVisible()
    await expect(bookmarks.getByRole('button', { name: 'Open view West chunk' })).toHaveCount(0)
  } finally {
    await expect(await stopScenario()).toBeOK()
  }
})

test('compares real Debug Observers and isolates the player view', async ({ page }, info) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const capabilities = await (await page.request.get('/studio/v1/capabilities')).json()
  const scope = new URLSearchParams({ instance: capabilities.instanceId, world: capabilities.worldId, space: 'overworld' })
  const base = '/studio/v1/observers/debug'
  const headers = { Origin: sandboxOrigin }
  const create = async (label: string, X: number, shape: object) => {
    const response = await page.request.post(base + '/control?' + scope, { headers, data: {
      action: 'create', requestId: 'compare-' + label, position: { X, Y: 0 },
      configuration: { enabled: true, maxEntities: 16, hysteresis: 1, ...shape },
    } })
    expect(response.ok(), await response.text()).toBe(true)
    return (await response.json()).observer as { id: string; membership: string[] }
  }
  try {
    await page.getByRole('button', { name: 'Player AOI', exact: true }).click()
    const visibility = page.getByText('PLAYER VISIBILITY', { exact: true })
    await expect(visibility).toBeVisible()
    const playerRows = page.locator('section').filter({ has: visibility }).locator('.scene-row small')
    const readPlayer = async () => {
      const response = await page.request.get('/studio/v1/player-view?instance=' + capabilities.instanceId)
      expect(response.ok()).toBe(true)
      const result = await response.json() as { visible: { id: string }[] }
      return result.visible.map((entity) => entity.id)
    }
    const playerBefore = await readPlayer()
    expect(playerBefore.length).toBeGreaterThan(0)
    await expect(playerRows).toHaveText(playerBefore.map((id) => '#' + id))
    await page.getByRole('button', { name: 'Admin', exact: true }).click()
    const left = await create('left', -8, { shape: 'circle', radius: 5 })
    const right = await create('right', 0, { shape: 'rectangle', width: 14, height: 14 })
    const common = left.membership.filter((id) => right.membership.includes(id))
    expect(common.length).toBeGreaterThan(0)
    expect(left.membership.length).toBeGreaterThan(common.length)
    expect(right.membership.length).toBeGreaterThan(common.length)
    expect(left.membership).toContain(capabilities.scenario.actor)
    expect(right.membership).not.toContain(capabilities.scenario.actor)
    const panel = page.getByRole('complementary', { name: 'Entity Inspector' })
    await panel.getByText('Debug Observers', { exact: true }).click()
    await panel.getByText('Compare Observers', { exact: true }).click()
    await panel.getByRole('checkbox', { name: 'Observer #' + left.id, exact: true }).check()
    await panel.getByRole('checkbox', { name: 'Observer #' + right.id, exact: true }).check()
    await panel.getByRole('button', { name: 'Compare samples', exact: true }).click()
    await expect(panel.getByTestId('observer-comparison-shared')).toHaveText(String(common.length))
    await panel.getByText('Shared entity IDs', { exact: true }).click()
    await expect(panel.getByTestId('observer-comparison-shared-ids')).toHaveText(common.join(', '))
    for (const observer of [left, right]) {
      const row = panel.getByRole('region', { name: 'Compared observer ' + observer.id })
      await expect(row).toContainText('None · logical index')
      await row.getByText('Entity IDs outside common set', { exact: true }).click()
      await expect(row.getByTestId('observer-comparison-difference-' + observer.id)).toHaveText(
        observer.membership.filter((id) => !common.includes(id)).join(', '))
    }
    const canvas = page.getByLabel('Live world map')
    await expect(canvas).toHaveAttribute('data-compared-observers', '2')
    await expect(panel.getByRole('region', { name: 'Compared observer ' + left.id })).toContainText('Circle · radius 5')
    const rightRow = panel.getByRole('region', { name: 'Compared observer ' + right.id })
    await expect(rightRow).toContainText('Rectangle · 14 × 14')
    await expect(rightRow).toContainText('1 world units')
    const resampled = await page.request.post(base + '/control?' + scope, { headers,
      data: { action: 'resync', id: right.id } })
    expect(resampled.ok()).toBe(true)
    expect((await resampled.json()).observer.diagnostics.membershipWindow).toMatchObject({ entered: 0, left: 0 })
    await panel.getByRole('button', { name: 'Compare samples', exact: true }).click()
    await expect(rightRow).toContainText('0.0 / 0.0 per s')
    await panel.getByText('Compare Observers', { exact: true }).scrollIntoViewIfNeeded()
    await page.screenshot({ path: info.outputPath('observer-comparison.png') })
    const actor = capabilities.scenario.actor
    const inspectPlayer = await page.request.get('/studio/v1/observers/player?' + scope + '&entity=' + actor)
    await expect(inspectPlayer).toBeOK()
    const retained = await inspectPlayer.json() as { membership: { visible: string[]; projectionId: string; configurationRevision: string }; configuration: { revision: string; effective: { radius: number } } }
    expect(retained.membership.configurationRevision).toBe(retained.configuration.revision)
    expect(retained.membership.visible).toEqual(playerBefore)
    expect((retained.membership as { geometry?: unknown }).geometry).toBeDefined()
    await panel.getByRole('checkbox', { name: 'Observer #' + right.id, exact: true }).uncheck()
    await panel.getByRole('button', { name: 'Add Player #' + actor + ' · World Runtime' }).click()
    await panel.getByRole('button', { name: 'Compare samples', exact: true }).click()
    const shared = left.membership.filter((id) => retained.membership.visible.includes(id))
    await expect(panel.getByTestId('observer-comparison-shared')).toHaveText(String(shared.length))
    await panel.getByText('Shared entity IDs', { exact: true }).click()
    await expect(panel.getByTestId('observer-comparison-shared-ids')).toHaveText(shared.join(', '))
    const playerComparison = panel.getByRole('region', { name: 'Compared Player Observer ' + actor + ' from World Runtime' })
    await expect(playerComparison).toContainText(retained.membership.projectionId)
    await expect(playerComparison).toContainText('Circle · radius ' + retained.configuration.effective.radius)
    await expect(canvas).toHaveAttribute('data-compared-observers', '2')
    await expect(playerComparison).toContainText('Sampled anchor and entry / exit boundaries')
    const outside = retained.membership.visible.filter((id) => !left.membership.includes(id))
    expect(outside.length).toBeGreaterThan(0)
    await playerComparison.getByText('Entity IDs outside common set', { exact: true }).click()
    await expect(playerComparison.getByTestId('observer-comparison-player-difference-' + actor)).toHaveText(outside.join(', '))
    await page.screenshot({ path: info.outputPath('mixed-observer-comparison.png') })
    const control = '/studio/v1/observers/player/control?' + scope
    const changed = await page.request.post(control, { headers, data: {
      action: 'configure', entityId: actor, expectedRevision: retained.configuration.revision,
      override: { radius: 2, hysteresis: 0, maxEntities: 1 },
    } })
    await expect(changed).toBeOK()
    const accepted = await changed.json() as { configuration: { revision: string } }
    expect(await readPlayer()).toEqual([actor])
    const observed = await page.request.get('/studio/v1/events?' + scope + '&worker=local&playerObserver=' + actor)
    await expect(observed).toBeOK()
    const native = await observed.json() as {
      events: { type: string; entityId: string; eventOrigin: string; payload: { configurationRevision: string } }[]
    }
    const leaves = native.events.filter((event) => event.type === 'aoi.leave' &&
      event.eventOrigin === 'native.runtime' && event.payload.configurationRevision === accepted.configuration.revision)
    const departed = playerBefore.filter((id) => id !== actor).sort()
    expect(departed.length).toBeGreaterThan(0)
    expect(leaves.map((event) => event.entityId).sort()).toEqual(departed)
    const comparedRead = page.waitForResponse((response) => {
      const url = new URL(response.url())
      return url.pathname === '/studio/v1/observers/player' && url.searchParams.get('entity') === actor && response.ok()
    })
    await panel.getByRole('button', { name: 'Compare samples', exact: true }).click()
    const { membership: transition } = await (await comparedRead).json() as {
      membership: {
        projectionId: string; sequence: string; sampledAt: string; transitionFrom: string
        entered: number; left: number; configurationRevision: string; visible: string[]
      }
    }
    expect(transition.configurationRevision).toBe(accepted.configuration.revision)
    expect(transition.visible).toEqual([actor])
    const elapsed = Date.parse(transition.sampledAt) - Date.parse(transition.transitionFrom)
    expect(elapsed).toBeGreaterThan(0)
    const expectedRate = `${(transition.entered * 1000 / elapsed).toFixed(1)} / ${(transition.left * 1000 / elapsed).toFixed(1)} per s`
    await expect(playerComparison).toContainText(transition.projectionId + ' / ' + transition.sequence)
    await expect(playerComparison.getByTestId('observer-comparison-player-rate')).toHaveText(expectedRate)
    await writeFile(info.outputPath('actual-player-transition-rate.json'), JSON.stringify({ transition, elapsed, expectedRate, leaves }, null, 2) + '\n')
    const reset = await page.request.post(control, { headers, data: {
      action: 'reset', entityId: actor, expectedRevision: accepted.configuration.revision,
    } })
    await expect(reset).toBeOK()
    await page.getByRole('button', { name: 'Player AOI', exact: true }).click()
    await expect(visibility).toBeVisible()
    await expect(panel.getByText('Compare Observers', { exact: true })).toHaveCount(0)
    await expect(canvas).not.toHaveAttribute('data-compared-observers', /[1-4]/)
    expect(await readPlayer()).toEqual(playerBefore)
    await expect(playerRows).toHaveText(playerBefore.map((id) => '#' + id))
  } finally {
    await page.request.delete('/studio/v1/scenario', { headers })
  }
})

test('applies revised Player Observer AOI to real MMO membership', async ({ page }, info) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const capabilities = await (await page.request.get('/studio/v1/capabilities')).json()
  const entity = capabilities.scenario.actor as string
  const scope = new URLSearchParams({ instance: capabilities.instanceId, world: capabilities.worldId, space: 'overworld' })
  const headers = { Origin: sandboxOrigin }
  const configurationURL = '/studio/v1/observers/player?' + scope + '&entity=' + entity
  const read = async (url: string) => {
    const response = await page.request.get(url)
    expect(response.ok(), await response.text()).toBe(true)
    return response.json()
  }
  try {
    await page.getByRole('button', { name: 'Player AOI', exact: true }).click()
    const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
    await expect(inspector.getByTestId('player-observer-revision')).toHaveText('1')
    const baseline = (await read(configurationURL)).configuration
    const readView = () => read('/studio/v1/player-view?instance=' + capabilities.instanceId)
    const original = await readView()
    expect(original.aoi.revision).toBe('1')
    expect(original.visible.map((member: { id: string }) => member.id)).toContain(entity)
    expect(original.visible.length).toBeGreaterThan(1)
    const firstMembership = (await read(configurationURL)).membership
    expect(firstMembership.visible).toEqual(original.visible.map((member: { id: string }) => member.id).sort())
    expect(firstMembership.configurationRevision).toBe('1')
    await expect(inspector.getByTestId('player-observer-capture-duration')).toHaveText(/^[0-9]+\.[0-9]{3} ms$/)

    await inspector.getByRole('button', { name: 'Edit player AOI', exact: true }).click()
    await inspector.getByLabel('Player entry radius').fill('2')
    await inspector.getByLabel('Player exit margin').fill('0')
    await inspector.getByLabel('Player membership limit').fill('1')
    expect((await read(configurationURL)).configuration).toEqual(baseline)
    expect((await readView()).aoi.revision).toBe('1')
    await inspector.getByRole('button', { name: 'Apply player AOI', exact: true }).click()
    await expect(inspector.getByTestId('player-observer-revision')).toHaveText('2')
    await expect(inspector.getByTestId('player-observer-radius')).toHaveText('2')
    await expect.poll(async () => {
      const view = await readView()
      return { revision: view.aoi.revision, visible: view.visible.map((member: { id: string }) => member.id) }
    }).toEqual({ revision: '2', visible: [entity] })
    await expect(inspector.getByText('Runtime accepted revision 2.')).toBeVisible()
    await expect.poll(async () => (await read(configurationURL)).membership).toMatchObject({
      projectionId: firstMembership.projectionId, configurationRevision: '2', visible: [entity],
    })
    await page.screenshot({ path: info.outputPath('player-observer-configuration.png') })

    await inspector.getByRole('button', { name: 'Edit player AOI', exact: true }).click()
    await inspector.getByLabel('Player entry radius').fill('4')
    await inspector.getByRole('button', { name: 'Cancel player AOI edit', exact: true }).click()
    expect((await read(configurationURL)).configuration).toMatchObject({ revision: '2', effective: { radius: 2 } })

    const controlURL = '/studio/v1/observers/player/control?' + scope
    const staleReset = { action: 'reset', entityId: entity, expectedRevision: '1' }
    expect((await page.request.post(controlURL, { headers, data: staleReset })).status()).toBe(409)
    expect((await page.request.post(controlURL, {
      headers: { Origin: 'https://outside.example.invalid' }, data: { ...staleReset, expectedRevision: '2' },
    })).status()).toBe(403)
    await inspector.getByRole('button', { name: 'Reset player AOI', exact: true }).click()
    await expect(inspector.getByTestId('player-observer-revision')).toHaveText('3')
    expect((await read(configurationURL)).configuration).toMatchObject({ revision: '3', effective: baseline.defaults, override: {} })
    await expect.poll(async () => {
      const view = await readView()
      return { revision: view.aoi.revision, count: view.visible.length }
    }).toEqual({ revision: '3', count: original.visible.length })

    await page.getByRole('button', { name: 'Admin', exact: true }).click()
    await page.getByRole('button', { name: 'player #' + entity, exact: true }).click()
    await inspector.getByRole('button', { name: 'Player Observer history', exact: true }).click()
    const timeline = page.getByRole('region', { name: 'Event Timeline' })
    await expect(timeline.getByText('Player Observer #' + entity + ' history', { exact: true })).toBeVisible()
    const accepted = timeline.locator('details.event').filter({ has: page.getByText('observer.configuration.changed', { exact: true }) })
    await expect(accepted).toHaveCount(2)
    const applied = accepted.filter({ has: page.locator('pre').filter({ hasText: '"configurationRevision": "2"' }) })
    await applied.locator('summary').click()
    await expect(applied.getByRole('region', { name: 'Previous AOI' })).toContainText('Circle · radius ' + baseline.defaults.radius)
    await expect(applied.getByRole('region', { name: 'Effective AOI' })).toContainText('Circle · radius 2')
    const rejected = timeline.locator('details.event').filter({ has: page.getByText('observer.configuration.rejected', { exact: true }) })
    await expect(rejected).toContainText('revision_conflict')
    await rejected.locator('summary').click()
    const rejection = JSON.parse((await rejected.locator('pre').textContent())!)
    const rejectedTrace = await page.request.get('/studio/v1/traces/' + rejection.traceId + '?' + scope)
    await expect(rejectedTrace).toBeOK()
    expect(await rejectedTrace.json()).toMatchObject({ spans: [
      { name: 'mmo.observer.configure', error: true, spanId: rejection.spanId, entityId: entity },
    ] })

    const native = await read('/studio/v1/events?' + scope + '&worker=local&playerObserver=' + entity)
    const membership = native.events as {
      type: string; entityId: string; eventOrigin: string
      payload: { configurationRevision: string; observerEntity: string; observationSequence: string }
    }[]
    const changed = original.visible.map((member: { id: string }) => member.id).filter((id: string) => id !== entity)
    for (const [type, revision] of [['aoi.leave', '2'], ['aoi.enter', '3']]) {
      const observed = membership.filter((event) => event.type === type && event.payload.configurationRevision === revision)
      expect(observed.map((event) => event.entityId).sort()).toEqual([...changed].sort())
      for (const event of observed) {
        expect(event).toMatchObject({ eventOrigin: 'native.runtime',
          payload: { observerEntity: entity, observationSequence: expect.stringMatching(/^[1-9][0-9]*$/) } })
      }
    }
    await page.screenshot({ path: info.outputPath('player-observer-history.png') })
    await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
    const diagnostics = page.getByRole('table', { name: 'Runtime metric samples' })
    const updates = diagnostics.getByRole('row').filter({ hasText: 'observers.player.configuration.updates' })
    const rejections = diagnostics.getByRole('row').filter({ hasText: 'observers.player.configuration.rejections' })
    await expect(updates.getByRole('cell').nth(2)).toHaveText('2')
    await expect(rejections.getByRole('cell').nth(2)).toHaveText('1')
    await expect(rejections.getByRole('cell', { name: 'profile.mmo', exact: true })).toBeVisible()
  } finally {
    await page.request.delete('/studio/v1/scenario', { headers })
  }
})

test('runs the shared Player Observer configuration scenario in Test Lab', async ({ page }, info) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Test Lab', exact: true }).click()
  const lab = page.getByRole('region', { name: 'Test Lab' })
  await lab.getByLabel('Test scenario').selectOption('player-observer-configuration')
  await lab.getByRole('button', { name: 'Run assertions' }).click()
  await expect(lab.getByRole('status')).toHaveText(/Passed/)
  await expect(lab.getByText('Observe the actual player member leave after removing hysteresis', { exact: false })).toBeVisible()
  await expect(lab.getByText('Match native enter and leave to their effective configuration revisions', { exact: false })).toBeVisible()
  await expect(lab.getByText('Keep an in-range diagnostic entity out of the real player projection')).toBeVisible()
  await lab.getByText('Runtime evidence', { exact: true }).click()
  const native = lab.getByRole('list', { name: 'Captured native events' })
  await expect(native.locator('summary').filter({ hasText: /^aoi\.leave/ }).first()).toBeVisible()
  await expect(native.locator('summary').filter({ hasText: /^observer\.configuration\.rejected/ })).toBeVisible()
  await expect(native.locator('summary').filter({ hasText: /^observer\.closed/ })).toBeVisible()
  const archived = page.waitForEvent('download')
  await lab.getByRole('link', { name: 'Export JUnit' }).click()
  expect((await archived).suggestedFilename()).toContain('.xml')
  await page.screenshot({ path: info.outputPath('player-observer-scenario.png') })
})

test('drags and applies the real Player Observer AOI gizmo with isolated shortcuts', async ({ page }, info) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const capabilities = await (await page.request.get('/studio/v1/capabilities')).json()
  const entity = capabilities.scenario.actor as string
  const query = new URLSearchParams({ instance: capabilities.instanceId, world: capabilities.worldId, space: 'overworld', entity })
  const readConfiguration = async () => {
    const response = await page.request.get('/studio/v1/observers/player?' + query)
    expect(response.ok(), await response.text()).toBe(true)
    return (await response.json()).configuration
  }
  try {
    await page.getByRole('button', { name: 'Player AOI', exact: true }).click()
    const map = page.getByLabel('Live world map')
    const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
    await expect(inspector.getByRole('button', { name: 'Edit player AOI', exact: true })).toBeEnabled()
    const baseline = await readConfiguration()
    await map.focus()
    await page.keyboard.press('p')
    await expect(page.getByTestId('interaction-mode')).toHaveText('AOI Edit')
    await expect(page.getByRole('button', { name: 'Enter Player Control', exact: true })).toBeDisabled()
    const radius = inspector.getByLabel('Player entry radius')
    await radius.fill('4')
    const commands: string[] = []
    page.on('request', (sent) => {
      if (new URL(sent.url()).pathname === '/studio/v1/command' && sent.method() === 'POST') commands.push(sent.postDataJSON().action)
    })
    await radius.focus()
    await page.keyboard.down('d')
    await page.waitForTimeout(250)
    await page.keyboard.up('d')
    expect(commands).toEqual([])
    const actor = await page.request.get('/studio/v1/entity/' + entity + '?' + query)
    await expect(actor).toBeOK()
    expect((await actor.json()).velocity).toEqual({ X: 0, Y: 0 })
    await inspector.getByLabel('Player exit margin').fill('0')
    await expect(map).toHaveAttribute('data-player-aoi-handle', /"x":/)
    await map.focus()
    await page.keyboard.press('BracketLeft')
    await expect(radius).toHaveValue('3')
    await inspector.getByLabel('Player radius key step').fill('0.5')
    await map.focus()
    await page.keyboard.press('Alt+BracketRight')
    await expect(radius).toHaveValue('3.05')
    await page.keyboard.press('Shift+BracketRight')
    await expect(radius).toHaveValue('8.05')
    expect(await readConfiguration()).toEqual(baseline)
    await radius.focus()
    await radius.press('Escape')
    await expect(page.getByTestId('interaction-mode')).toHaveText('Player observation')
    await expect(map).toBeFocused()
    await expect(inspector.getByText('Player Observer configuration', { exact: true })).toBeVisible()
    await expect(map).not.toHaveAttribute('data-player-aoi-handle', /./)
    expect(await readConfiguration()).toEqual(baseline)

    await inspector.getByRole('button', { name: 'Edit player AOI', exact: true }).click()
    await radius.fill('6')
    await inspector.getByLabel('Player exit margin').fill('0')
    await expect(map).toHaveAttribute('data-player-aoi-handle', /"radius":6}/)
    const handle = JSON.parse((await map.getAttribute('data-player-aoi-handle'))!) as { x: number, y: number }
    const box = await map.boundingBox()
    if (!box) throw new Error('Missing real world map')
    await page.mouse.move(box.x + handle.x, box.y + handle.y)
    await page.mouse.down()
    await page.mouse.move(box.x + handle.x - 19, box.y + handle.y, { steps: 5 })
    await page.mouse.up()
    await expect.poll(async () => Number(await radius.inputValue())).toBeLessThan(6)
    const preview = Number(await radius.inputValue())
    expect(preview).toBeGreaterThan(0)
    expect(await readConfiguration()).toEqual(baseline)
    await page.screenshot({ path: info.outputPath('player-observer-gizmo.png') })
    let deliver!: () => void
    let requests = 0
    const heldRequest = new Promise<void>((resolve) => { deliver = resolve })
    await page.route('**/studio/v1/observers/player/control?**', async (route) => {
      requests++
      await heldRequest
      await route.continue()
    })
    await map.focus()
    await map.evaluate((element) => {
      const repeats: boolean[] = []
      element.addEventListener('keydown', (event) => {
        if (event instanceof KeyboardEvent && event.key === 'Enter' && event.isTrusted) {
          repeats.push(event.repeat)
          element.dataset.observedApplyRepeats = JSON.stringify(repeats)
        }
      })
    })
    try {
      await page.keyboard.down('Enter')
      await expect(inspector.getByText('Requested AOI · waiting for Runtime confirmation.')).toBeVisible()
      await page.keyboard.down('Enter')
      await page.keyboard.down('Enter')
      await expect(map).toHaveAttribute('data-observed-apply-repeats', '[false,true,true]')
      expect(await readConfiguration()).toEqual(baseline)
    } finally {
      await page.keyboard.up('Enter')
      deliver()
    }
    await expect(inspector.getByTestId('player-observer-revision')).toHaveText('2')
    const accepted = await readConfiguration()
    expect(requests).toBe(1)
    expect(accepted.effective.radius).toBeCloseTo(preview, 10)
    const download = page.waitForEvent('download')
    await inspector.getByRole('button', { name: 'Export AOI scenario', exact: true }).click()
    const catalogPath = info.outputPath('worldfabric-player-aoi.json')
    await (await download).saveAs(catalogPath)
    const exported = JSON.parse(await readFile(catalogPath, 'utf8'))
    expect(exported).toEqual({
      schemaVersion: 'v1', cases: [{ id: 'project-player-aoi', name: 'Player AOI configuration',
        base: 'mmo-seamless', steps: [
          { id: 'apply-overrides', kind: 'configure-player-aoi', playerAOI: accepted.override },
          { id: 'check-effective-aoi', kind: 'assert-player-aoi', effectiveAOI: accepted.effective },
        ],
      }],
    })
    expect(accepted.effective.hysteresis).toBe(0)

    await page.getByRole('button', { name: 'Admin', exact: true }).click()
    await page.getByRole('button', { name: 'player #' + entity, exact: true }).click()
    await expect(inspector.getByRole('button', { name: 'Edit player AOI', exact: true })).toBeEnabled()
    await page.getByRole('button', { name: 'Replay', exact: true }).click()
    await expect(inspector.getByRole('button', { name: 'Edit player AOI', exact: true })).toHaveCount(0)
    await map.focus()
    await page.keyboard.press('p')
    await expect(page.getByTestId('interaction-mode')).toHaveText('Replay workspace')
    expect(await readConfiguration()).toEqual(accepted)
  } finally {
    await page.request.delete('/studio/v1/scenario', { headers: { Origin: sandboxOrigin } })
  }
})

test('inspects a single live Runtime entity over the whole-world aggregate', async ({ page }, info) => {
  const entityPath = /\/studio\/v1\/entity\/[0-9]+$/
  let detailStreams = 0
  const scopedRequests: URL[] = []
  page.on('websocket', (socket) => {
    if (new URL(socket.url()).pathname !== '/studio/v1/stream') return
    detailStreams++
    socket.on('close', () => detailStreams--)
  })
  page.on('request', (request) => {
    const url = new URL(request.url())
    if (entityPath.test(url.pathname)) scopedRequests.push(url)
  })
  await page.goto(attachedOrigin + '/#/world')
  const marker = page.getByRole('button', { name: /rover/ })
  await expect(marker).toBeVisible()
  const entity = (await marker.innerText()).match(/#([0-9]+)/)![1]
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  await explorer.getByRole('button', { name: 'Auto LOD' }).click()
  const overview = explorer.getByRole('status').filter({ hasText: 'Space aggregates' })
  await expect(overview).toContainText('2 entities')
  await expect.poll(() => detailStreams).toBe(0)
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await inspector.getByRole('textbox', { name: 'Entity ID' }).fill(entity)
  await inspector.getByRole('button', { name: 'Find', exact: true }).click()
  await expect(inspector.getByTestId('authority-cell')).toHaveText('origin')
  await expect(canvas).toHaveAttribute('data-inspected-entity', entity)
  await expect(overview).toContainText('2 entities')
  await expect.poll(() => scopedRequests.length).toBeGreaterThan(1)
  for (const url of scopedRequests) {
    expect(url.pathname).toBe('/studio/v1/entity/' + entity)
    for (const scope of ['instance', 'world', 'space']) expect(url.searchParams.get(scope)).toBeTruthy()
  }
  await expect(marker).toHaveCount(0)
  expect(detailStreams).toBe(0)
  await page.screenshot({ path: info.outputPath('selected-entity-over-aggregates.png') })

  const inspection = '**/studio/v1/entity/' + entity + '?*'
  await page.route(inspection, (route) => route.abort('connectionreset'))
  await expect(inspector.getByRole('alert')).toContainText('Showing the last successful inspection.')
  await expect(canvas).not.toHaveAttribute('data-inspected-entity', entity)
  await expect(overview).toContainText('2 entities')
  await page.unroute(inspection)
  await expect(canvas).toHaveAttribute('data-inspected-entity', entity)
  await expect(inspector.getByRole('alert')).toHaveCount(0)
  await canvas.press('Escape')
  await expect(inspector.getByText('No entity selected')).toBeVisible()
  await expect(canvas).not.toHaveAttribute('data-inspected-entity', entity)
  await expect(page.waitForRequest((request) => entityPath.test(new URL(request.url()).pathname),
    { timeout: 1000 })).rejects.toThrow(/Timeout/)
  expect(detailStreams).toBe(0)
})

test('mixes a bounded local Runtime viewport with continuous whole-world aggregates', async ({ page }, info) => {
  const scopes: URL[] = []
  const current = new Set<string>()
  page.on('websocket', (socket) => {
    const url = new URL(socket.url())
    if (url.pathname !== '/studio/v1/stream') return
    scopes.push(url)
    current.add(socket.url())
    socket.on('close', () => current.delete(socket.url()))
  })
  await page.goto(attachedOrigin + '/#/world')
  const map = page.getByRole('region', { name: 'World Explorer' })
  const canvas = map.getByLabel('Live world map')
  const status = map.getByRole('status').filter({ hasText: 'Space aggregates' })
  await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
  const initial = scopes.at(-1)!.searchParams.get('bounds')!.split(',').map(Number)
  await map.getByRole('button', { name: 'Auto LOD' }).click()
  await expect(status).toContainText('2 entities')
  await expect.poll(() => current.size).toBe(0)
  const local = map.getByRole('button', { name: 'Local detail', exact: true })
  await local.click()
  await expect(canvas).toHaveAttribute('data-render-mode', 'mixed')
  await expect(canvas).toHaveAttribute('data-local-detail-entities', /^[1-2]$/)
  await expect(status).toContainText('2 entities')
  await expect(status).toContainText('Live detail within outlined area')
  const requested = scopes.at(-1)!
  const aperture = requested.searchParams.get('bounds')!.split(',').map(Number)
  expect((aperture[2] - aperture[0]) * 3).toBeLessThan(initial[2] - initial[0])
  expect((aperture[3] - aperture[1]) * 3).toBeLessThan(initial[3] - initial[1])
  expect(requested.searchParams.has('wide')).toBe(false)
  expect(requested.searchParams.has('expanded')).toBe(false)
  expect(current.size).toBe(1)
  await page.screenshot({ path: info.outputPath('bounded-live-detail-and-runtime-aggregates.png') })

  const prior = scopes.length
  const box = (await canvas.boundingBox())!
  await page.mouse.move(box.x + box.width * .45, box.y + box.height * .45)
  await page.mouse.down({ button: 'middle' })
  await page.mouse.move(box.x + box.width * .46, box.y + box.height * .68, { steps: 8 })
  await page.mouse.up({ button: 'middle' })
  await expect.poll(() => scopes.length).toBeGreaterThan(prior)
  await expect(canvas).toHaveAttribute('data-render-mode', 'mixed')
  expect(scopes.at(-1)!.searchParams.get('bounds')).not.toBe(requested.searchParams.get('bounds'))
  expect(current.size).toBe(1)
  await local.click()
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await expect(canvas).not.toHaveAttribute('data-local-detail-entities', /./)
  await expect(status).toContainText('2 entities')
  await expect.poll(() => current.size).toBe(0)
})

test('finds multiple real Debug Observers for the selected entity', async ({ page }, info) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const header = { Origin: new URL(page.url()).origin }
  try {
    const scope = await (await page.request.get('/studio/v1/capabilities')).json()
    const query = new URLSearchParams({ instance: scope.instanceId, world: scope.worldId, space: scope.spaces[0].id })
    const configuration = { shape: 'circle', radius: 2, hysteresis: 0, offset: { X: 0, Y: 0 }, maxEntities: 8, enabled: true }
    const ids: string[] = []
    for (const [index, target] of ['1', '2', '1'].entries()) {
      const made = await page.request.post('/studio/v1/observers/debug/control?' + query, {
        headers: header, data: { action: 'create', requestId: 'target-observer-' + index, target, configuration },
      })
      await expect(made).toBeOK()
      ids.push((await made.json()).id)
    }
    await page.getByRole('button', { name: 'player #1', exact: true }).click()
    const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
    await expect(inspector.getByText('Entity #1', { exact: true })).toBeVisible()
    const panel = inspector.locator('details.debug-observers')
    await panel.locator('summary').click()
    const list = panel.getByRole('combobox', { name: 'Debug Observer', exact: true })
    await expect(list.locator('option')).toHaveText(['Select an Observer', ...ids.map((id) => '#' + id)])
    const filtered = page.waitForResponse((response) => {
      const url = new URL(response.url())
      return url.pathname === '/studio/v1/observers/debug' && url.searchParams.get('target') === '1' && response.ok()
    })
    await panel.getByRole('checkbox', { name: 'Observers for selected entity' }).check()
    const result = await (await filtered).json()
    expect(result.target).toBe('1')
    expect(result.ids).toEqual([ids[0], ids[2]])
    await expect(list.locator('option')).toHaveText(['Select an Observer', '#' + ids[0], '#' + ids[2]])
    const search = panel.getByRole('textbox', { name: 'Search Debug Observers' })
    await search.fill('#' + ids[1])
    await expect(panel.getByRole('status')).toHaveText('No matching Debug Observers.')
    await search.fill('#' + ids[2])
    await list.selectOption(ids[2])
    await panel.getByRole('button', { name: 'Inspect', exact: true }).click()
    await expect(panel.getByText('Entity #1', { exact: true })).toBeVisible()
    await expect(panel.getByText('Debug Observer', { exact: true })).toBeVisible()
    await page.screenshot({ path: info.outputPath('scoped-debug-observer-inspector.png') })
  } finally {
    const stopped = await page.request.delete('/studio/v1/scenario', { headers: header })
    await expect(stopped).toBeOK()
  }
})

test('offers camera and selection actions through the visible map menu', async ({ page }, info) => {
  const detailWidths: number[] = []
  page.on('websocket', (socket) => {
    const url = new URL(socket.url())
    if (url.pathname !== '/studio/v1/stream') return
    const points = url.searchParams.get('bounds')!.split(',').map(Number)
    detailWidths.push(points[2] - points[0])
  })
  await page.goto(attachedOrigin + '/#/world')
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  const actions = explorer.getByRole('button', { name: 'Map actions', exact: true })
  const menu = explorer.getByRole('menu', { name: 'Map actions' })
  await expect(page.getByRole('button', { name: /rover/ })).toBeVisible()
  await expect(actions).toBeEnabled()
  // At attachment the fallback request covers exactly the 64-unit Space.
  // Wait for the live camera to publish its wider, fitted viewport.
  await expect.poll(() => detailWidths.at(-1) ?? 0).toBeGreaterThan(64)
  const initial = detailWidths.at(-1)!
  await actions.click()
  await expect(menu).toBeVisible()
  const zoom = menu.getByRole('menuitem', { name: 'Zoom in', exact: true })
  await expect(zoom).toHaveAttribute('title', /Zoom in \(.+\)/)
  await expect(zoom.locator('kbd')).toHaveText('+ / =')
  await zoom.click()
  await expect.poll(() => detailWidths.at(-1) ?? initial).toBeLessThan(initial)
  await expect(menu).toHaveCount(0)
  await expect(canvas).toBeFocused()

  await actions.click()
  await menu.getByRole('menuitem', { name: 'Select loaded entities' }).click()
  await expect(explorer.getByText('2 selected', { exact: true })).toBeVisible()
  await actions.click()
  await expect(menu.getByRole('menuitem', { name: 'Clear selection' })).toHaveAttribute('title', /Escape/)
  await page.screenshot({ path: info.outputPath('map-actions-menu.png') })
  await menu.getByRole('menuitem', { name: 'Clear selection' }).click()
  await expect(explorer.getByText('2 selected', { exact: true })).toHaveCount(0)
  await expect(canvas).toBeFocused()

  await page.getByRole('button', { name: 'Shortcuts', exact: true }).click()
  await page.getByRole('dialog', { name: 'Keyboard Shortcuts' }).getByRole('button', { name: 'Keymap Settings' }).click()
  const settings = page.getByRole('dialog', { name: 'Keymap Settings' })
  await settings.getByRole('textbox', { name: 'Search shortcuts' }).fill('zoom in')
  await settings.getByRole('button', { name: 'Add shortcut for Zoom in' }).click()
  await settings.getByLabel('New shortcut for Zoom in').press('x')
  await expect(settings.getByRole('status')).toHaveText('Keymap saved.')
  await settings.getByRole('button', { name: 'Close', exact: true }).click()
  await actions.click()
  await expect(zoom.locator('kbd')).toHaveText('+ / = / X')
  await expect(zoom).toHaveAttribute('title', /X/)
})

test('reconnects to the same Debug Observer and resynchronizes its real member baseline', async ({ page }, info) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const headers = { Origin: new URL(page.url()).origin }
  try {
    const caps = await (await page.request.get('/studio/v1/capabilities')).json()
    const scope = new URLSearchParams({ instance: caps.instanceId, world: caps.worldId, space: caps.spaces[0].id })
    const read = async () => {
      const response = await page.request.get('/studio/v1/observers/debug?' + scope)
      await expect(response).toBeOK()
      return (await response.json()).observer
    }
    const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
    const panel = inspector.locator('details.debug-observers')
    await panel.locator('summary').click()
    await panel.getByRole('button', { name: 'Create at Space center' }).click()
    await expect(panel.getByTestId('observer-revision')).toHaveText('1')
    scope.set('observer', await panel.getByRole('combobox', { name: 'Debug Observer', exact: true }).inputValue())
    await panel.getByRole('button', { name: 'Edit AOI' }).click()
    await panel.getByRole('spinbutton', { name: 'Radius', exact: true }).fill('14')
    await panel.getByRole('button', { name: 'Apply AOI', exact: true }).click()
    await expect(panel.getByTestId('observer-revision')).toHaveText('2')
    const configured = await read()
    expect(configured.effective.radius).toBe(14)
    expect(configured.membership.length).toBeGreaterThan(0)

    const command = panel.getByRole('button', { name: 'Inspect', exact: true })
    await page.route((url) => url.pathname === '/studio/v1/observers/debug' && url.searchParams.get('observer') === configured.id,
      (route) => route.abort('connectionreset'), { times: 1 })
    await command.click()
    await expect(panel.getByRole('alert')).toBeVisible()
    await expect(panel.getByTestId('observer-revision')).toHaveCount(0)
    const retained = await read()
    expect(retained).toMatchObject({ id: configured.id, revision: '2', membership: configured.membership })
    await command.click()
    await expect(panel.getByRole('alert')).toHaveCount(0)
    await expect(panel.getByTestId('observer-revision')).toHaveText('2')

    const resample = page.waitForResponse((response) => new URL(response.url()).pathname === '/studio/v1/observers/debug/control' &&
      response.request().postDataJSON().action === 'resync')
    await panel.getByRole('button', { name: 'Resample', exact: true }).click()
    const response = await resample
    expect(response.ok()).toBe(true)
    const result = await response.json()
    expect(result).toMatchObject({ id: configured.id, entered: [], left: [],
      observer: { id: configured.id, revision: '2', effective: configured.effective, membership: configured.membership } })
    expect(new Date(result.observer.sampledAt).getTime()).toBeGreaterThan(new Date(configured.sampledAt).getTime())
    await panel.getByRole('button', { name: 'Find Observer events' }).click()
    const event = page.getByRole('region', { name: 'Event Timeline' }).locator('details.event').filter({
      has: page.getByText('observer.resynced', { exact: true }),
    })
    await expect(event).toHaveCount(1)
    await event.locator('summary').click()
    expect(JSON.parse((await event.locator('pre').textContent())!)).toMatchObject({
      eventOrigin: 'native.runtime', payload: { observerId: configured.id, configurationRevision: '2' },
    })
    await page.screenshot({ path: info.outputPath('observer-reconnect-and-resync.png') })
  } finally {
    const stopped = await page.request.delete('/studio/v1/scenario', { headers })
    await expect(stopped).toBeOK()
  }
})

test('stops held camera and Runtime movement when Chromium switches tabs', async ({ page, context, request }) => {
  test.skip(process.env.WF_STUDIO_NATIVE_FOCUS_E2E !== '1', 'Requires headed Chromium with native tab focus.')
  const centers: number[] = []
  page.on('websocket', (socket) => {
    const url = new URL(socket.url())
    if (url.pathname !== '/studio/v1/stream') return
    const bounds = url.searchParams.get('bounds')?.split(',').map(Number)
    if (bounds?.length === 4) centers.push((bounds[0] + bounds[2]) / 2)
  })
  await page.goto(sandboxOrigin + '/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.locator('.connection-status')).toHaveText('Live connection')
  const session = await context.newCDPSession(page)
  const background = await context.newPage()
  const backgroundSession = await context.newCDPSession(background)
  try {
    await session.send('Emulation.setFocusEmulationEnabled', { enabled: false })
    await backgroundSession.send('Emulation.setFocusEmulationEnabled', { enabled: false })
    await background.goto('about:blank')
    await page.bringToFront()
    await expect.poll(() => page.evaluate(() => document.hasFocus())).toBe(true)
    await page.evaluate(() => {
      document.documentElement.dataset.browserBackground = '0'
      window.addEventListener('blur', (event) => {
        if (event.isTrusted && !document.hasFocus()) {
          const count = Number(document.documentElement.dataset.browserBackground)
          document.documentElement.dataset.browserBackground = String(count + 1)
        }
      })
    })
    const browserBackground = page.locator('html')
    const canvas = page.getByLabel('Live world map')
    await canvas.press('Home')
    await expect.poll(() => centers.length).toBeGreaterThan(0)
    const start = centers.at(-1)
    await page.keyboard.down('d')
    await expect.poll(() => centers.at(-1)).not.toEqual(start)
    await background.bringToFront()
    await expect.poll(() => page.evaluate(() => document.hasFocus())).toBe(false)
    await expect(browserBackground).not.toHaveAttribute('data-browser-background', '0')
    await page.bringToFront()
    await expect.poll(() => page.evaluate(() => document.hasFocus())).toBe(true)
    // Allow the last scheduled viewport update to settle before asserting
    // that returning to the tab without keyup does not resume movement.
    await page.waitForTimeout(300)
    const stopped = centers.at(-1)
    await page.waitForTimeout(450)
    expect(centers.at(-1)).toEqual(stopped)
    await page.keyboard.up('d')

    await canvas.evaluate((element) => element.addEventListener('pointerdown', (event) => {
      if (event instanceof PointerEvent && event.isTrusted && event.button === 1) element.dataset.nativePanPointer = String(event.pointerId)
    }, { once: true }))
    const map = (await canvas.boundingBox())!
    const x = map.x + map.width / 2
    const y = map.y + map.height / 2
    await page.mouse.move(x, y)
    await page.mouse.down({ button: 'middle' })
    const captured = await canvas.getAttribute('data-native-pan-pointer')
    expect(captured).toBeTruthy()
    const hasCapture = () => canvas.evaluate((element, id) => element.hasPointerCapture(Number(id)), captured)
    expect(await hasCapture()).toBe(true)
    await page.mouse.move(x + 70, y, { steps: 3 })
    const beforePointerSwitch = Number(await browserBackground.getAttribute('data-browser-background'))
    await background.bringToFront()
    await expect.poll(async () => Number(await browserBackground.getAttribute('data-browser-background'))).toBeGreaterThan(beforePointerSwitch)
    await expect.poll(hasCapture).toBe(false)
    await page.bringToFront()
    await expect.poll(() => page.evaluate(() => document.hasFocus())).toBe(true)
    await page.waitForTimeout(300)
    const stoppedPan = centers.at(-1)
    await page.mouse.move(x + 150, y, { steps: 3 })
    await page.waitForTimeout(300)
    expect(centers.at(-1)).toEqual(stoppedPan)
    await page.mouse.up({ button: 'middle' })

    const caps = await (await request.get(sandboxOrigin + '/studio/v1/capabilities')).json()
    const query = new URLSearchParams({ world: caps.worldId, space: 'overworld', instance: caps.instanceId })
    const speed = async () => {
      const response = await request.get(sandboxOrigin + '/studio/v1/entity/' + caps.scenario.actor + '?' + query)
      await expect(response).toBeOK()
      return (await response.json()).velocity.X
    }
    await page.getByRole('button', { name: 'Playground', exact: true }).click()
    await page.getByRole('button', { name: 'Enter Player Control', exact: true }).click()
    const mode = page.getByTestId('interaction-mode')
    await expect(mode).toHaveText('Player Control')
    await page.keyboard.down('d')
    await expect.poll(speed).toBeGreaterThan(0)
    const beforeSwitch = Number(await browserBackground.getAttribute('data-browser-background'))
    await background.bringToFront()
    await expect.poll(async () => Number(await browserBackground.getAttribute('data-browser-background'))).toBeGreaterThan(beforeSwitch)
    await expect(mode).toHaveText('Explore')
    await expect.poll(speed).toBe(0)
    await page.bringToFront()
    await expect.poll(() => page.evaluate(() => document.hasFocus())).toBe(true)
    expect(await speed()).toBe(0)
    await page.keyboard.up('d')
  } finally {
    await background.close()
    await request.delete(sandboxOrigin + '/studio/v1/scenario', { headers: { Origin: sandboxOrigin } })
  }
})

test('releases the actual Player Control lease on trusted document hiding', async ({ page, request }, info) => {
  await page.goto(sandboxOrigin + '/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.locator('.connection-status')).toHaveText('Live connection')
  try {
    const caps = await (await request.get(sandboxOrigin + '/studio/v1/capabilities')).json()
    const query = new URLSearchParams({ world: caps.worldId, space: 'overworld', instance: caps.instanceId })
    const speed = async () => {
      const response = await request.get(sandboxOrigin + '/studio/v1/entity/' + caps.scenario.actor + '?' + query)
      await expect(response).toBeOK()
      return (await response.json()).velocity.X
    }
    await page.getByRole('button', { name: 'Playground', exact: true }).click()
    await page.getByRole('button', { name: 'Enter Player Control', exact: true }).click()
    await expect(page.getByTestId('interaction-mode')).toHaveText('Player Control')
    await page.evaluate(() => {
      const events: { type: string; trusted: boolean; hidden: boolean; focused: boolean }[] = []
      const record = (event: Event) => {
        events.push({ type: event.type, trusted: event.isTrusted, hidden: document.hidden, focused: document.hasFocus() })
        sessionStorage.setItem('studio-test-visibility', JSON.stringify(events))
      }
      window.addEventListener('blur', record)
      document.addEventListener('visibilitychange', record)
      // Observe the outgoing request before Chromium discards this document.
      // Dispatch still uses the real fetch and normal Studio and Runtime validation.
      const fetch = window.fetch.bind(window)
      window.fetch = (input, init) => {
        if (input === '/studio/v1/command' && typeof init?.body === 'string') {
          const { action, id, instanceId } = JSON.parse(init.body)
          if (action === 'keyboard-leave') {
            sessionStorage.setItem('studio-test-visibility-release', JSON.stringify({ action, id, instanceId }))
          }
        }
        return fetch(input, init)
      }
    })
    await page.keyboard.down('d')
    await expect.poll(speed).toBeGreaterThan(0)

    await page.goto(sandboxOrigin + '/studio/v1/capabilities?navigation=hidden')
    const observed = await page.evaluate(() => ({
      events: JSON.parse(sessionStorage.getItem('studio-test-visibility') || '[]'),
      release: JSON.parse(sessionStorage.getItem('studio-test-visibility-release') || 'null'),
    }))
    await writeFile(info.outputPath('navigation-visibility.json'), JSON.stringify(observed, null, 2) + '\n')
    expect(observed.events[0]).toMatchObject({ type: 'visibilitychange', trusted: true, hidden: true, focused: true })
    expect(observed.release).toEqual({ action: 'keyboard-leave', id: expect.any(String), instanceId: caps.instanceId })
    await expect.poll(speed).toBe(0)
    await page.keyboard.up('d')
  } finally {
    const stopped = await request.delete(sandboxOrigin + '/studio/v1/scenario', { headers: { Origin: sandboxOrigin } })
    await expect(stopped).toBeOK()
  }
})

test('preserves a real AOI drag in a million-unit world with a large signed offset', async ({ page }, info) => {
  let sampled: number[] | undefined
  page.on('websocket', (socket) => {
    const url = new URL(socket.url())
    const bounds = url.searchParams.get('bounds')?.split(',').map(Number)
    if (url.pathname !== '/studio/v1/stream' || bounds?.length !== 4 || !bounds.every(Number.isFinite)) return
    socket.on('framereceived', ({ payload }) => {
      if (typeof payload === 'string' && JSON.parse(payload).type === 'snapshot') sampled = bounds
    })
  })
  await page.goto('/#/world')
  await page.getByLabel('Scenario', { exact: true }).selectOption('mmo-large-coordinate')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  try {
    await expect(page.locator('.connection-status')).toHaveText('Live connection')
    const caps = await (await page.request.get('/studio/v1/capabilities')).json()
    const [space] = caps.spaces
    const center = { X: 1e12 + 500_000, Y: -2e12 + 500_000 }
    expect(space.bounds).toEqual({ Min: { X: 1e12, Y: -2e12 }, Max: { X: 1e12 + 1e6, Y: -2e12 + 1e6 } })
    const scope = new URLSearchParams({ instance: caps.instanceId, world: caps.worldId, space: space.id })
    const explorer = page.getByRole('region', { name: 'World Explorer' })
    const canvas = explorer.getByLabel('Live world map')
    await expect(explorer.getByRole('status')).toContainText('6 entities')
    const localDetail = explorer.getByRole('button', { name: 'Local detail', exact: true })
    await expect(localDetail).toBeEnabled()
    const overviewBounds = (await canvas.boundingBox())!
    const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
    const panel = inspector.locator('details.debug-observers')
    await panel.locator('summary').click()
    await panel.getByRole('button', { name: 'Create at Space center' }).click()
    await expect(panel.getByTestId('observer-revision')).toHaveText('1')
    scope.set('observer', await panel.getByRole('combobox', { name: 'Debug Observer', exact: true }).inputValue())
    const read = async () => {
      const response = await page.request.get('/studio/v1/observers/debug?' + scope)
      await expect(response).toBeOK()
      return (await response.json()).observer
    }
    const before = await read()
    expect(before.center).toEqual(center)
    expect(before.effective.radius).toBe(12)
    expect(before.membership).toContain(caps.scenario.target)
    await canvas.press('Home')
    for (let count = 0; count < 48; count++) await canvas.press('=')
    await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
    await expect(localDetail).toBeDisabled()
    await expect.poll(async () => (await canvas.boundingBox())!.y).toBe(overviewBounds.y)
    await expect.poll(() => sampled ? sampled[2] - sampled[0] : Infinity).toBeLessThan(130)
    const coordinates = page.locator('.statusbar .coords b')
    const samplePointer = async (x: number, y: number) => {
      const previous = await coordinates.count() ? await coordinates.textContent() : ''
      await page.mouse.move(x, y)
      await expect(coordinates).not.toHaveText(previous ?? '')
      await expect(coordinates).toHaveText(/^[-\d]+\.\d{2}, [-\d]+\.\d{2}$/)
      const [worldX, worldY] = (await coordinates.innerText()).split(', ').map(Number)
      return { x, y, worldX, worldY }
    }
    // Overscan and asynchronous transport make a snapshot's Bounds unsuitable
    // for hit testing. Use pointer coordinates after the current panel layout settles.
    const cameraLocation = async () => {
      let projection: { x: number; y: number; scale: number } | undefined
      await expect.poll(async () => {
        const box = (await canvas.boundingBox())!
        const start = await samplePointer(Math.floor(box.x + box.width * .35), Math.floor(box.y + box.height * .35))
        const end = await samplePointer(Math.floor(box.x + box.width * .65), Math.floor(box.y + box.height * .65))
        const scale = (end.x - start.x) / (end.worldX - start.worldX)
        const scaleY = (end.y - start.y) / (start.worldY - end.worldY)
        projection = { x: start.x + (center.X - start.worldX) * scale, y: start.y - (center.Y - start.worldY) * scaleY, scale }
        return Math.abs(scale / scaleY - 1)
      }).toBeLessThan(.005)
      return projection!
    }
    await canvas.press('e')
    await expect(page.getByTestId('interaction-mode')).toHaveText('AOI Edit')
    const readHandles = () => canvas.evaluate((element) => {
      const raw = (element as HTMLCanvasElement).dataset.debugAoiHandles
      const handles: { id: string; point: { x: number; y: number } }[] = raw ? JSON.parse(raw) : []
      const bounds = element.getBoundingClientRect()
      return handles.map(({ id, point }) => ({ id, x: bounds.x + point.x, y: bounds.y + point.y }))
    })
    await expect(canvas).toHaveAttribute('data-debug-aoi-handles', /"radius"/)
    const handles = await readHandles()
    const originHandle = handles.find(({ id }) => id === 'offset')!
    const radiusHandle = handles.find(({ id }) => id === 'radius')!
    const scale = (radiusHandle.x - originHandle.x) / before.effective.radius
    expect(scale).toBeGreaterThan(0)
    expect(radiusHandle.y).toBe(originHandle.y)
    const radius = panel.getByRole('spinbutton', { name: 'Radius', exact: true })
    await page.mouse.move(radiusHandle.x, radiusHandle.y)
    await page.mouse.down()
    await page.mouse.move(radiusHandle.x - 10 * scale, radiusHandle.y, { steps: 7 })
    // Check that the preview changes before the drag is released.
    await expect.poll(async () => Number(await radius.inputValue())).toBeLessThan(3)
    await page.mouse.up()
    await expect.poll(async () => Number(await radius.inputValue())).toBeLessThan(3)
    expect(Number(await radius.inputValue())).toBeGreaterThan(1)
    expect(await read()).toMatchObject({ revision: '1', membership: before.membership, effective: { radius: 12 } })
    await page.screenshot({ path: info.outputPath('large-coordinate-aoi-preview.png') })
    await canvas.press('Enter')
    await expect(panel.getByTestId('observer-revision')).toHaveText('2')
    const after = await read()
    expect(after.center).toEqual(center)
    expect(after.effective.radius).toBeGreaterThan(1)
    expect(after.effective.radius).toBeLessThan(3)
    expect(after.membership).not.toContain(caps.scenario.target)
    await expect(panel.getByRole('status')).toContainText('Left:')
    await page.screenshot({ path: info.outputPath('large-coordinate-aoi-effective.png') })

    const dragHandle = async (id: string, dx: number, dy: number) => {
      await expect(canvas).toHaveAttribute('data-debug-aoi-handles', new RegExp('"' + id + '"'))
      const handle = (await readHandles()).find((entry) => entry.id === id)!
      await page.mouse.move(handle.x, handle.y)
      await page.mouse.down()
      await page.mouse.move(handle.x + dx * scale, handle.y - dy * scale, { steps: 6 })
      await page.mouse.up()
    }
    await panel.getByRole('button', { name: 'Edit AOI' }).click()
    await panel.getByLabel('AOI shape').selectOption('rectangle')
    const width = panel.getByRole('spinbutton', { name: 'Width' })
    const height = panel.getByRole('spinbutton', { name: 'Height' })
    const offsetX = panel.getByRole('spinbutton', { name: 'Offset X' })
    const offsetY = panel.getByRole('spinbutton', { name: 'Offset Y' })
    const amount = async (input: typeof width) => Number(await input.inputValue())
    await dragHandle('width', -9, 0)
    await dragHandle('height', 0, -6)
    await dragHandle('offset', -5, 1)
    await expect.poll(() => amount(width)).toBeCloseTo(6, 0)
    await expect.poll(() => amount(height)).toBeCloseTo(4, 0)
    await expect.poll(() => amount(offsetX)).toBeCloseTo(-5, 0)
    await expect.poll(() => amount(offsetY)).toBeCloseTo(1, 0)
    expect(await read()).toMatchObject({ revision: '2', effective: { shape: 'circle' } })
    await panel.getByRole('button', { name: 'Apply AOI', exact: true }).click()
    await expect(panel.getByTestId('observer-revision')).toHaveText('3')
    const rectangle = await read()
    expect(rectangle.effective.shape).toBe('rectangle')
    expect(rectangle.center.X - center.X).toBeCloseTo(-5, 0)
    expect(rectangle.center.Y - center.Y).toBeCloseTo(1, 0)
    expect(rectangle.membership).toContain(caps.scenario.target)
    await page.screenshot({ path: info.outputPath('large-coordinate-rectangle.png') })

    await canvas.press('v')
    const selection = await cameraLocation()
    await page.mouse.move(selection.x - 11 * selection.scale, selection.y + 2 * selection.scale)
    await page.mouse.down()
    await page.mouse.move(selection.x - 3 * selection.scale, selection.y - 3 * selection.scale, { steps: 6 })
    await page.mouse.up()
    await expect(explorer.getByText('2 selected', { exact: true })).toBeVisible()
    await canvas.press('Escape')
    await expect(explorer.getByText('2 selected', { exact: true })).toHaveCount(0)
    const hit = await cameraLocation()
    await page.mouse.click(hit.x - 5 * hit.scale, hit.y - hit.scale)
    await expect(inspector.getByTestId('authority-cell')).toHaveText('west')
    await expect(coordinates).toHaveText(/^100000049999[45]\.\d{2}, -1999999499999\.\d{2}$/)
    const [displayX, displayY] = (await coordinates.innerText()).split(', ').map(Number)
    expect(displayX - center.X).toBeCloseTo(-5, 0)
    expect(displayY - center.Y).toBeCloseTo(1, 0)
  } finally {
    const stopped = await page.request.delete('/studio/v1/scenario', { headers: { Origin: new URL(page.url()).origin } })
    await expect(stopped).toBeOK()
  }
})

test('shows real retained Debug Observer density by Cell and removes disabled cursors', async ({ page }, info) => {
  await page.goto(sandboxOrigin + '/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  try {
    await expect(page.locator('.connection-status')).toHaveText('Live connection')
    const caps = await (await page.request.get('/studio/v1/capabilities')).json()
    const params = new URLSearchParams({ instance: caps.instanceId, world: caps.worldId, space: 'overworld', density: 'true' })
    const path = '/studio/v1/observers/debug?'
    const readDensity = async () => {
      const response = await page.request.get(path + params)
      await expect(response).toBeOK()
      return (await response.json()).density
    }
    expect((await readDensity()).total).toBe('0')
    const wrongWorld = new URLSearchParams(params)
    wrongWorld.set('world', 'unrelated-world')
    expect((await page.request.get(path + wrongWorld)).status()).toBe(404)
    const mergedQuery = new URLSearchParams(params)
    mergedQuery.set('observer', '1')
    expect((await page.request.get(path + mergedQuery)).status()).toBe(400)
    const explorer = page.getByRole('region', { name: 'World Explorer' })
    const canvas = explorer.getByLabel('Live world map')
    const toggle = explorer.getByRole('button', { name: 'Debug Observer density', exact: true })
    const density = explorer.getByRole('complementary', { name: 'Debug Observer density' })
    await canvas.press('Home')
    await toggle.click()
    await expect(density.getByRole('status')).toHaveText('0 enabled Debug Observers')
    const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
    await inspector.getByText('Debug Observers', { exact: true }).click()
    await inspector.getByRole('button', { name: 'Create at Space center', exact: true }).click()
    const revision = inspector.getByTestId('observer-revision')
    await expect(revision).toHaveText('1')
    await expect(density.getByRole('status')).toHaveText('1 enabled Debug Observers')
    await expect(canvas).toHaveAttribute('data-debug-observer-density-cells', 'east')
    expect((await readDensity()).cells).toEqual([{ cellId: 'east', count: '1' }, { cellId: 'west', count: '0' }])
    await inspector.getByRole('button', { name: 'Edit AOI' }).click()
    await inspector.getByRole('spinbutton', { name: 'Offset X' }).fill('-6')
    await expect(canvas).toHaveAttribute('data-debug-observer-density-cells', 'east')
    await inspector.getByRole('button', { name: 'Apply AOI', exact: true }).click()
    await expect(revision).toHaveText('2')
    await expect(canvas).toHaveAttribute('data-debug-observer-density-cells', 'west')
    expect((await readDensity()).cells).toEqual([{ cellId: 'east', count: '0' }, { cellId: 'west', count: '1' }])
    expect(await density.locator('time').getAttribute('datetime')).toBeTruthy()
    await page.screenshot({ path: info.outputPath('debug-observer-density.png') })
    await inspector.getByRole('button', { name: 'Edit AOI' }).click()
    await inspector.getByRole('checkbox', { name: 'Enabled', exact: true }).uncheck()
    await inspector.getByRole('button', { name: 'Apply AOI', exact: true }).click()
    await expect(revision).toHaveText('3')
    await expect(density.getByRole('status')).toHaveText('0 enabled Debug Observers')
    await expect(canvas).not.toHaveAttribute('data-debug-observer-density-cells', /.+/)
    expect((await readDensity()).total).toBe('0')
    await inspector.getByRole('button', { name: 'Close Observer', exact: true }).click()
    await expect(revision).toHaveCount(0)
    await toggle.click()
    await expect(density).toHaveCount(0)
  } finally {
    await page.request.delete(sandboxOrigin + '/studio/v1/scenario', { headers: { Origin: sandboxOrigin } })
  }
})

test('waits for the scoped Observer catalog before enabling its Runtime create action', async ({ page }) => {
  await page.goto(sandboxOrigin + '/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  try {
    await expect(page.locator('.connection-status')).toHaveText('Live connection')
    const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
    const catalog = (url: URL) => url.pathname === '/studio/v1/observers/debug' && !url.searchParams.has('observer')
    let release: () => void = () => {}
    const waiting = new Promise<void>((resolve) => { release = resolve })
    let upstreamStatus: number | undefined
    await page.route(catalog, async (route) => {
      const response = await route.fetch()
      upstreamStatus = response.status()
      await waiting
      await route.fulfill({ response })
    })
    const create = inspector.getByRole('button', { name: 'Create at Space center', exact: true })
    try {
      await inspector.getByText('Debug Observers', { exact: true }).click()
      await expect.poll(() => upstreamStatus).toBe(200)
      await expect(create).toBeDisabled()
      await expect(inspector.getByTestId('observer-revision')).toHaveCount(0)
    } finally {
      release()
    }
    await expect(create).toBeEnabled()
    const accepted = page.waitForResponse((response) => new URL(response.url()).pathname === '/studio/v1/observers/debug/control' &&
      response.request().method() === 'POST')
    await create.click()
    expect((await accepted).ok()).toBe(true)
    await expect(inspector.getByTestId('observer-revision')).toHaveText('1')
    await inspector.getByRole('button', { name: 'Close Observer', exact: true }).click()
    await expect(inspector.getByTestId('observer-revision')).toHaveCount(0)
    await page.unroute(catalog)
  } finally {
    await page.request.delete(sandboxOrigin + '/studio/v1/scenario', { headers: { Origin: sandboxOrigin } })
  }
})

test('exposes visible keyboard focus and restores it after an accessible command dialog', async ({ page }, info) => {
  await page.goto(sandboxOrigin + '/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  try {
    await expect(page.locator('.connection-status')).toHaveText('Live connection')
    const explorer = page.getByRole('region', { name: 'World Explorer' })
    const selection = explorer.getByRole('button', { name: 'Select', exact: false }).first()
    const fit = explorer.getByRole('button', { name: 'Fit world', exact: true })
    const canvas = explorer.getByLabel('Live world map')
    const commands = page.getByRole('button', { name: 'Commands', exact: true })
    const palette = page.getByRole('dialog', { name: 'Command Palette' })
    const search = palette.getByRole('combobox', { name: 'Search commands' })
    const close = palette.getByRole('button', { name: 'Close', exact: true })

    await selection.focus()
    await page.keyboard.press('Tab')
    await expect(fit).toBeFocused()
    await expect(fit).toHaveCSS('outline-style', 'solid')
    await expect(fit).toHaveCSS('outline-width', '2px')
    await expect(fit).toHaveAttribute('title', /Home/)
    await page.keyboard.press('Enter')
    await expect(fit).toBeFocused()
    for (let index = 0; index < 24 && !await canvas.evaluate((map) => document.activeElement === map); index++) {
      await page.keyboard.press('Tab')
    }
    await expect(canvas).toBeFocused()
    await expect(canvas).toHaveCSS('outline-style', 'solid')

    const mac = await page.evaluate(() => /Mac/.test(navigator.platform))
    await page.keyboard.press(mac ? 'Meta+k' : 'Control+k')
    await expect(palette).toBeVisible()
    await expect(search).toBeFocused()
    await search.fill('Fit world')
    const option = palette.getByRole('option', { name: /Fit world/i })
    await expect(option).toHaveAttribute('aria-selected', 'true')
    await expect(search).toHaveAttribute('aria-activedescendant', (await option.getAttribute('id'))!)
    await page.keyboard.press('Shift+Tab')
    await expect(close).toBeFocused()
    await page.keyboard.press('Tab')
    await expect(search).toBeFocused()
    await expect(page.getByRole('textbox', { name: 'Entity type filter' })).toHaveCount(0)
    await page.locator('input[aria-label="Entity type filter"]').evaluate((element) => element.focus())
    await expect(search).toBeFocused()
    await page.screenshot({ path: info.outputPath('accessible-command-palette.png') })
    await page.keyboard.press('Escape')
    await expect(palette).toHaveCount(0)
    await expect(canvas).toBeFocused()
    await expect(commands).toHaveAttribute('title', /K/i)

    await commands.click()
    await expect(search).toBeFocused()
    await page.keyboard.press('Escape')
    await expect(commands).toBeFocused()
  } finally {
    await page.request.delete(sandboxOrigin + '/studio/v1/scenario', { headers: { Origin: sandboxOrigin } })
  }
})

test('cancels old player observation before unloading the actual Sandbox Runtime', async ({ page }) => {
  test.setTimeout(60_000)
  await page.goto(sandboxOrigin + '/#/world')
  const liveSample = page.waitForResponse((response) => new URL(response.url()).pathname === '/studio/v1/player-view' && response.ok())
  await page.getByRole('button', { name: 'Load scenario' }).click()
  const instance = new URL((await liveSample).url()).searchParams.get('instance')
  expect(instance).toBeTruthy()
  await page.getByRole('button', { name: 'Playground' }).last().click()
  let released!: () => void
  let stopped!: () => void
  const stoppedRuntime = new Promise<void>((resolve) => { stopped = resolve })
  const delayAcknowledgement = new Promise<void>((resolve) => { released = resolve })
  await page.route('**/studio/v1/scenario', async (route) => {
    if (route.request().method() !== 'DELETE') return route.continue()
    const response = await route.fetch()
    expect(response.ok()).toBeTruthy()
    stopped()
    await delayAcknowledgement
    await route.fulfill({ response })
  })
  const acknowledgement = page.waitForResponse((response) => response.request().method() === 'DELETE' &&
    new URL(response.url()).pathname === '/studio/v1/scenario', { timeout: 30_000 })
  try {
    const unload = page.getByRole('button', { name: 'Unload', exact: true })
    await expect(unload).toBeEnabled({ timeout: 12_000 })
    await unload.press('Enter')
    await stoppedRuntime
    const stalePoll = page.waitForRequest((request) => {
      const url = new URL(request.url())
      return url.pathname === '/studio/v1/player-view' && url.searchParams.get('instance') === instance
    }, { timeout: 1200 }).then(() => 'sent', () => 'cancelled')
    expect(await stalePoll).toBe('cancelled')
  } finally {
    released()
  }
  expect((await acknowledgement).ok()).toBe(true)
  await expect(page.getByRole('heading', { name: 'No active world' })).toBeVisible({ timeout: 12_000 })
})

test('keeps both live cursor readouts in sync and clears them when the pointer leaves', async ({ page }) => {
  await page.goto(sandboxOrigin + '/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.locator('.connection-status')).toHaveText('Live connection')
  const canvas = page.getByLabel('Live world map')
  await canvas.press('Home')
  const position = page.getByTestId('map-cursor-coordinate')
  const summary = page.getByTestId('status-map-cursor')
  const box = (await canvas.boundingBox())!
  for (const x of [.45, .60]) {
    const previous = await position.innerText()
    await page.mouse.move(box.x + box.width * x, box.y + box.height / 2)
    await expect(position).not.toHaveText(previous)
    const expected = (await position.innerText()).split(', ').map((value) => Number(value).toFixed(2)).join(', ')
    await expect(summary).toHaveText('XY ' + expected)
    await expect(summary).toBeVisible()
  }
  const center = page.getByTestId('map-camera-center')
  const zoom = page.getByTestId('map-camera-zoom')
  const initial = { center: await center.innerText(), zoom: await zoom.innerText() }
  await page.mouse.down({ button: 'middle' })
  try {
    await page.mouse.move(box.x + box.width * .54, box.y + box.height / 2, { steps: 4 })
  } finally {
    await page.mouse.up({ button: 'middle' })
  }
  await expect(center).not.toHaveText(initial.center)
  const afterDrag = await center.innerText()
  await page.mouse.wheel(180, 0)
  await expect(center).not.toHaveText(afterDrag)
  await expect(zoom).toHaveText(initial.zoom)
  await canvas.press('=')
  await expect(zoom).not.toHaveText(initial.zoom)

  await page.getByRole('button', { name: 'Commands', exact: true }).hover()
  await expect(position).toHaveText('—')
  await expect(summary).toBeHidden()
})

test('measures actual map updates and trusted input during live rendering', async ({ page }, info) => {
  test.setTimeout(60_000)
  await page.goto(sandboxOrigin + '/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.locator('.connection-status')).toHaveText('Live connection')
  const panel = page.getByRole('complementary', { name: 'Entity Inspector' })
  await panel.getByText('Debug Observers', { exact: true }).click()
  await panel.getByRole('button', { name: 'Create at Space center' }).click()
  await expect(panel.getByTestId('observer-revision')).toHaveText('1')
  const canvas = page.getByLabel('Live world map')
  await page.getByRole('button', { name: 'Auto LOD', exact: true }).click()
  await canvas.press('Home')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
  const measurement = page.locator('details.browser-rendering')
  await measurement.getByText('Browser rendering', { exact: true }).click()
  await measurement.getByRole('button', { name: 'Measure browser rendering' }).click()
  await expect(measurement.getByRole('status')).toHaveText('Measuring live map rendering')
  await canvas.focus()
  await page.keyboard.down('d')
  try {
    await page.evaluate(() => new Promise<void>((resolve) => {
      requestAnimationFrame(() => requestAnimationFrame(() => requestAnimationFrame(() => resolve())))
    }))
  } finally {
    await page.keyboard.up('d')
  }
  const box = (await canvas.boundingBox())!
  const x = box.x + box.width / 2
  const y = box.y + box.height / 2
  await page.mouse.move(x, y)
  await page.mouse.wheel(0, -1600)
  await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
  await expect(page.getByRole('heading', { name: /^VIEWPORT ENTITIES [1-9][0-9]*$/ })).toBeVisible()
  await canvas.press('Home')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  const button = measurement.getByRole('button', { name: 'Export browser metrics' })
  await expect(button).toBeVisible({ timeout: 10_000 })
  const artifact = page.waitForEvent('download')
  await button.click()
  const reportPath = info.outputPath('live-browser-operation-metrics.json')
  await (await artifact).saveAs(reportPath)
  const { elapsedMs, liveObservationMs, observationLODTransitions, operationDurations, reactCommits,
    gpuSubmissions } = JSON.parse(await readFile(reportPath, 'utf8'))
  const elapsedGPU = measurement.getByText('Map WebGL draw elapsed P95', { exact: true }).locator('..').locator('dd')
  if (gpuSubmissions) {
    expect(gpuSubmissions.samples).toBeGreaterThan(0)
    expect(gpuSubmissions.retainedSamples).toBeLessThanOrEqual(Math.min(2048, gpuSubmissions.samples))
    expect(gpuSubmissions.p50Ms).toBeGreaterThan(0)
    expect(gpuSubmissions.p95Ms).toBeGreaterThanOrEqual(gpuSubmissions.p50Ms)
    expect(gpuSubmissions.p99Ms).toBeGreaterThanOrEqual(gpuSubmissions.p95Ms)
    await expect(elapsedGPU).toContainText('ms')
  } else {
    await expect(elapsedGPU).toHaveText('Unavailable')
  }
  if (process.env.WF_STUDIO_GPU_TIMING_E2E === '1') {
    const driver = await canvas.evaluate((element) => {
      const gl = (element as HTMLCanvasElement).getContext('webgl2')
      const info = gl?.getExtension('WEBGL_debug_renderer_info')
      return info && gl ? gl.getParameter(info.UNMASKED_RENDERER_WEBGL) as string : ''
    })
    expect(driver).toContain('Metal')
    expect(gpuSubmissions, 'native Apple Metal GPU elapsed query produced samples').toBeDefined()
  }
  expect(liveObservationMs).toBeGreaterThan(0)
  expect(liveObservationMs).toBeLessThanOrEqual(elapsedMs)
  expect(observationLODTransitions).toBeGreaterThanOrEqual(1)
  for (const name of ['entityUpdate', 'tileUpdate', 'pointerSubmission', 'keyboardPanSubmission']) {
    const sample = operationDurations[name]
    expect(sample, name).toBeTruthy()
    expect(sample.samples, name).toBeGreaterThan(0)
    expect(sample.retainedSamples, name).toBeLessThanOrEqual(Math.min(sample.samples, 2048))
    expect(sample.p50Ms, name).toBeGreaterThanOrEqual(0)
    expect(sample.p95Ms, name).toBeGreaterThanOrEqual(sample.p50Ms)
    expect(sample.p99Ms, name).toBeGreaterThanOrEqual(sample.p95Ms)
  }
  if (process.env.WF_STUDIO_EXPECT_REACT_PROFILE === '1') {
    expect(reactCommits.renderCpu.samples).toBeGreaterThan(2)
    expect(reactCommits.renderCpu.retainedSamples).toBeLessThanOrEqual(2048)
    expect(reactCommits.renderCpu.p99Ms).toBeGreaterThanOrEqual(reactCommits.renderCpu.p95Ms)
    expect(reactCommits.firstCommitOffsetMs).toBeGreaterThanOrEqual(0)
    expect(reactCommits.lastCommitOffsetMs).toBeLessThanOrEqual(elapsedMs)
    await expect(measurement.getByText('React commits', { exact: true }).locator('..')).toContainText(/commits · render CPU P95/)
  } else {
    expect(reactCommits).toBeUndefined()
  }
  for (const label of ['Entity state update', 'Tile decode and update']) {
    await expect(measurement.getByText(label, { exact: true }).locator('..')).toContainText(/P95 .+ ms/)
  }
  await panel.getByRole('button', { name: 'Edit AOI' }).click()
  await expect(page.getByTestId('interaction-mode')).toHaveText('AOI Edit')
  const current = (await canvas.boundingBox())!
  const fit = Math.min(current.width / 128, current.height / 80) * .83
  const centerX = current.x + current.width / 2
  const centerY = current.y + current.height / 2
  const capabilities = await (await page.request.get('/studio/v1/capabilities')).json()
  const observerId = await panel.getByLabel('Debug Observer', { exact: true }).inputValue()
  const scope = new URLSearchParams({ instance: capabilities.instanceId, world: capabilities.worldId, space: 'overworld', observer: observerId })
  const readConfiguration = async () => {
    const response = await page.request.get('/studio/v1/observers/debug?' + scope)
    await expect(response).toBeOK()
    const { observer } = await response.json()
    return { revision: observer.revision, effective: observer.effective }
  }
  const original = await readConfiguration()
  expect(original).toMatchObject({ revision: '1', effective: { radius: 12 } })
  let writes = 0
  page.on('request', (request) => {
    if (request.method() === 'POST' && new URL(request.url()).pathname === '/studio/v1/observers/debug/control') writes++
  })
  await canvas.evaluate((element) => {
    let moves = 0
    element.addEventListener('pointermove', (event) => {
      if (event instanceof PointerEvent && event.isTrusted && (event.buttons & 1) === 1) element.setAttribute('data-test-pressed-moves', String(++moves))
    })
  })
  await measurement.getByRole('button', { name: 'Measure browser rendering' }).click()
  await expect(measurement.getByRole('status')).toHaveText('Measuring live map rendering')
  await page.mouse.move(centerX + 12 * fit, centerY)
  await page.mouse.down()
  const previewRadii = [26, 14, 24, 16, 22, 20]
  try {
    for (const radius of previewRadii) {
      await page.mouse.move(centerX + radius * fit, centerY, { steps: 8 })
    }
  } finally {
    await page.mouse.up()
  }
  const pressedMoves = Number(await canvas.getAttribute('data-test-pressed-moves'))
  expect(pressedMoves).toBeGreaterThanOrEqual(24)
  const radius = Number(await panel.getByRole('spinbutton', { name: 'Radius' }).inputValue())
  expect(radius).toBeCloseTo(20, 0)
  expect(await readConfiguration()).toEqual(original)
  await canvas.press('Escape')
  await expect(panel.getByTestId('observer-revision')).toHaveText('1')
  expect(await readConfiguration()).toEqual(original)
  expect(writes).toBe(0)
  await writeFile(info.outputPath('live-gizmo-preview-stress.json'), JSON.stringify({
    commandedMoves: previewRadii.length * 8, pressedMoves, previewRadius: radius, runtimeConfiguration: original, writes,
  }, null, 2) + '\n')
  await expect(measurement.getByText('AOI drag to render submission', { exact: true }).locator('..')).toContainText(/P95 .+ ms/, { timeout: 10_000 })
  const gizmoArtifact = page.waitForEvent('download')
  await button.click()
  const gizmoPath = info.outputPath('live-gizmo-operation-metrics.json')
  await (await gizmoArtifact).saveAs(gizmoPath)
  const gizmo = JSON.parse(await readFile(gizmoPath, 'utf8')).operationDurations.gizmoSubmission
  expect(gizmo.samples).toBeGreaterThan(0)
  expect(gizmo.retainedSamples).toBeLessThanOrEqual(Math.min(gizmo.samples, 2048))
  expect(gizmo.p50Ms).toBeGreaterThanOrEqual(0)
  expect(gizmo.p95Ms).toBeGreaterThanOrEqual(gizmo.p50Ms)
  expect(gizmo.p99Ms).toBeGreaterThanOrEqual(gizmo.p95Ms)
})

test('releases actual GPU profiler queries after completion and world unload', async ({ page }, info) => {
  test.skip(process.env.WF_STUDIO_GPU_TIMING_E2E !== '1', 'requires a WebGL2 elapsed query backend')
  await page.addInitScript(() => {
    const elapsedQuery = 0x88bf
    const prototype = WebGL2RenderingContext.prototype
    const originalBegin = prototype.beginQuery
    const originalDelete = prototype.deleteQuery
    const active = new Set<WebGLQuery>()
    const summary = { issued: 0, deleted: 0, pending: 0, peak: 0 }
    Object.assign(window, { studioGpuQueryAudit: summary })
    prototype.beginQuery = function(target, query) {
      originalBegin.call(this, target, query)
      if (target === elapsedQuery) {
        active.add(query)
        summary.issued++
        summary.pending = active.size
        summary.peak = Math.max(summary.peak, active.size)
      }
    }
    prototype.deleteQuery = function(query) {
      originalDelete.call(this, query)
      if (query && active.delete(query)) {
        summary.deleted++
        summary.pending = active.size
      }
    }
  })
  const read = () => page.evaluate(() => (window as unknown as {
    studioGpuQueryAudit: { issued: number; deleted: number; pending: number; peak: number }
  }).studioGpuQueryAudit)
  await page.goto(sandboxOrigin + '/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.locator('.connection-status')).toHaveText('Live connection')
  const canvas = page.getByLabel('Live world map')
  await canvas.focus()
  await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
  const measurement = page.locator('details.browser-rendering')
  await measurement.getByText('Browser rendering', { exact: true }).click()
  const measure = measurement.getByRole('button', { name: 'Measure browser rendering' })
  await measure.click()
  await canvas.press('=')
  await expect.poll(async () => (await read()).issued).toBeGreaterThan(0)
  await expect(measurement.getByRole('button', { name: 'Export browser metrics' })).toBeVisible({ timeout: 12_000 })
  await expect.poll(async () => (await read()).pending).toBe(0)
  const completed = await read()
  expect(completed.deleted).toBe(completed.issued)
  expect(completed.peak).toBeLessThanOrEqual(8)

  await measure.click()
  await canvas.press('-')
  await expect.poll(async () => (await read()).issued).toBeGreaterThan(completed.issued)
  await expect(measurement.getByRole('status')).toHaveText('Measuring live map rendering')
  await page.getByRole('button', { name: 'Playground', exact: true }).last().click()
  await page.getByRole('button', { name: 'Unload', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'No active world' })).toBeVisible()
  await expect.poll(async () => (await read()).pending).toBe(0)
  const unloaded = await read()
  expect(unloaded.deleted).toBe(unloaded.issued)
  expect(unloaded.peak).toBeLessThanOrEqual(8)
  await writeFile(info.outputPath('webgl-query-lifecycle.json'), JSON.stringify({ completed, unloaded }, null, 2))
})

test('reports actual scoped observation payload rates for detailed and aggregate streams', async ({ page }, info) => {
  await page.goto(sandboxOrigin + '/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.locator('.connection-status')).toHaveText('Live connection')
  const status = page.getByTestId('observation-payload-rate')
  await expect(status).toContainText(/[1-9][0-9,.]* B\/s/, { timeout: 10_000 })
  const mapDrawRate = page.getByTestId('map-draw-rate')
  await expect(mapDrawRate).toHaveAttribute('title', /Successful Pixi map draws/)
  await expect(mapDrawRate).toContainText(/[1-9][0-9,.]*\/s/, { timeout: 10_000 })
  const detail = await status.innerText()
  const drawRate = await mapDrawRate.innerText()
  const map = page.getByRole('region', { name: 'World Explorer' })
  const canvas = map.getByLabel('Live world map')
  const originalCanvas = (await canvas.elementHandle())!
  await map.getByRole('button', { name: 'Auto LOD', exact: true }).click()
  await canvas.press('Home')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await expect(status).toHaveAttribute('title', /Received tile and detailed observation payload/)
  const responses = new Map<string, number>()
  await page.exposeFunction('observeRealStreamPayload', (url: string, size: number) => {
    const path = new URL(url).pathname
    responses.set(path, (responses.get(path) ?? 0) + size)
  })
  await page.evaluate(() => {
    const original = window.fetch
    window.fetch = async function(input, init) {
      const response = await original.call(this, input, init)
      if (response.ok && new URL(response.url).pathname === '/studio/v1/spatial/tiles/watch') {
        const copy = response.clone()
        void (async () => {
          const reader = copy.body?.getReader()
          if (!reader) return
          try {
            const sample = await reader.read()
            if (sample.value) await (window as unknown as {
              observeRealStreamPayload: (url: string, size: number) => Promise<void>
            }).observeRealStreamPayload(copy.url, sample.value.byteLength)
          } finally {
            await reader.cancel().catch(() => undefined)
          }
        })().catch(() => undefined)
      }
      return response
    }
  })
  await map.getByRole('button', { name: 'Auto LOD', exact: true }).click()
  await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
  await map.getByRole('button', { name: 'Auto LOD', exact: true }).click()
  await canvas.press('Home')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await expect.poll(() => responses.get('/studio/v1/spatial/tiles/watch') ?? 0).toBeGreaterThan(0)
  const detailedBytesPerSecond = Number(detail.replace(/[^0-9]/g, ''))
  await expect.poll(async () => Number((await status.innerText()).replace(/[^0-9]/g, '')),
    { timeout: 10_000 }).toBeGreaterThan(detailedBytesPerSecond * 2)
  const aggregate = await status.innerText()
  await map.getByRole('button', { name: 'Player AOI', exact: true }).click()
  await expect(status).toHaveCount(0)
  await expect(mapDrawRate).toHaveCount(0)
  expect(await originalCanvas.evaluate((element) => element.isConnected)).toBe(true)
  await writeFile(info.outputPath('scoped-observation-payload.json'), JSON.stringify({
    detail, aggregate, drawRate, receivedTileBodySample: responses.get('/studio/v1/spatial/tiles/watch'),
  }, null, 2))
})

test('draws actual retained Player Observer centers by Cell as the player crosses', async ({ page }, info) => {
  await page.goto(sandboxOrigin + '/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.locator('.connection-status')).toHaveText('Live connection')
  const caps = await (await page.request.get('/studio/v1/capabilities')).json()
  expect(caps.queries).toContain('player-observer-density')
  const scope = new URLSearchParams({ instance: caps.instanceId, world: caps.worldId, space: 'overworld' })
  const endpoint = '/studio/v1/observers/player/density?' + scope
  const read = async () => {
    const response = await page.request.get(endpoint)
    await expect(response).toBeOK()
    return response.json()
  }
  const map = page.getByRole('region', { name: 'World Explorer' })
  const canvas = map.getByLabel('Live world map')
  const panel = map.getByRole('complementary', { name: 'Player Observer density' })
  const toggle = map.getByRole('button', { name: 'Player Observer density', exact: true })
  await canvas.press('Home')
  await toggle.click()
  await expect(panel.getByRole('status')).toHaveText('1 sampled of 1 open Player Observer sessions')
  await expect(canvas).toHaveAttribute('data-player-observer-density-cells', 'west')
  const viewportLimit = map.getByRole('button', { name: 'Limit Observer density to the viewport', exact: true })
  await viewportLimit.click()
  await expect(panel.getByText('0 sampled outside the viewport')).toBeVisible()
  await viewportLimit.click()
  const before = await read()
  expect(before.centers.cells).toEqual([{ cellId: 'east', count: '0' }, { cellId: 'west', count: '1' }])
  expect(before.unobservedSessions).toBe('0')
  await expect(canvas).not.toHaveAttribute('data-debug-observer-density-cells', /.+/)
  const command = await page.request.post('/studio/v1/command', {
    headers: { Origin: sandboxOrigin },
    data: { instanceId: caps.scenario.instanceId, id: 'player-density-crossing', action: 'move', vector: { X: 6, Y: 0 } },
  })
  await expect(command).toBeOK()
  expect((await command.json()).accepted).toBe(true)
  await expect(canvas).toHaveAttribute('data-player-observer-density-cells', 'east', { timeout: 12_000 })
  await expect(panel.getByText('east', { exact: true })).toBeVisible()
  await expect(panel.getByText('west', { exact: true })).toHaveCount(0)
  const after = await read()
  expect(after.centers.cells).toEqual([{ cellId: 'east', count: '1' }, { cellId: 'west', count: '0' }])
  expect(Date.parse(after.centers.oldestSampleAt)).toBeGreaterThan(Date.parse(before.centers.oldestSampleAt))
  await page.screenshot({ path: info.outputPath('player-observer-density.png') })
  await map.getByRole('button', { name: 'Player AOI', exact: true }).click()
  await expect(toggle).toHaveCount(0)
  await expect(panel).toHaveCount(0)
  await expect(canvas).not.toHaveAttribute('data-player-observer-density-cells', /.+/)
})

test('rejects a shortcut when the actual character and physical key collide', async ({ page, context }, info) => {
  await page.clock.install()
  await page.goto(sandboxOrigin + '/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.locator('.connection-status')).toHaveText('Live connection')
  const cdp = await context.newCDPSession(page)
  await page.getByRole('button', { name: 'Shortcuts', exact: true }).click()
  await page.getByRole('button', { name: 'Keymap Settings', exact: true }).click()
  const settings = page.getByRole('dialog', { name: 'Keymap Settings' })
  await settings.getByRole('textbox', { name: 'Search shortcuts' }).fill('Fit world')
  await settings.getByRole('button', { name: 'Add shortcut for Fit world', exact: true }).click()
  const capture = settings.getByRole('textbox', { name: 'New shortcut for Fit world', exact: true })
  await expect(capture).toBeFocused()
  await capture.evaluate((input) => {
    input.addEventListener('keydown', (event) => {
      if (!(event instanceof KeyboardEvent)) return
      input.setAttribute('data-observed-key', JSON.stringify({ code: event.code, key: event.key, trusted: event.isTrusted }))
    }, { once: true })
  })
  const stroke = { code: 'KeyA', key: 'q', windowsVirtualKeyCode: 65 }
  await cdp.send('Input.dispatchKeyEvent', { type: 'rawKeyDown', ...stroke })
  await cdp.send('Input.dispatchKeyEvent', { type: 'keyUp', ...stroke })
  await expect(settings.getByRole('alert')).toHaveText('Fit world conflicts with Pan left for this key.')
  await expect(capture).toHaveAttribute('data-observed-key', '{"code":"KeyA","key":"q","trusted":true}')
  await capture.press('Escape')
  await settings.press('Escape')
  await expect(settings).toHaveCount(0)

  const map = page.getByLabel('Live world map')
  const camera = page.getByTestId('map-camera-center')
  await expect(map).toBeVisible()
  await expect(camera).toHaveText(/^-?\d+(?:\.\d+)?, -?\d+(?:\.\d+)?$/)
  await page.clock.pauseAt(await page.evaluate(() => Date.now() + 1000))
  await map.press('Home')
  await page.clock.runFor(32)
  const initial = Number((await camera.innerText()).split(',')[0])
  await cdp.send('Input.dispatchKeyEvent', { type: 'rawKeyDown', ...stroke })
  try {
    await page.clock.runFor(96)
    expect(Number((await camera.innerText()).split(',')[0])).toBeLessThan(initial)
  } finally {
    await cdp.send('Input.dispatchKeyEvent', { type: 'keyUp', ...stroke })
  }
  // Publish the final pre-release pan before checking that movement has stopped.
  await page.clock.runFor(16)
  const stopped = await camera.innerText()
  await page.clock.runFor(160)
  expect(await camera.innerText()).toBe(stopped)
  await writeFile(info.outputPath('keymap-layout-conflict.json'), JSON.stringify({
    code: stroke.code, key: stroke.key, trusted: true, rejection: 'Fit world conflicts with Pan left for this key.',
    initial, stopped,
  }, null, 2))
  await cdp.detach()
})
