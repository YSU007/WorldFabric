import { expect, test, type Page } from '@playwright/test'

const sandboxOrigin = 'http://127.0.0.1:' + (process.env.WF_STUDIO_SANDBOX_PORT ?? '8097')
const attachedOrigin = 'http://127.0.0.1:' + (process.env.WF_STUDIO_ATTACHED_PORT ?? '8098')

test('attaches to a separately running WorldFabric process', async ({ page }) => {
  await page.goto(attachedOrigin)
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await expect(page.getByRole('button', { name: /rover/ })).toBeVisible()
  await page.getByRole('button', { name: /rover/ }).click()
  await expect(page.getByTestId('authority-cell')).toHaveText('origin')
  await expect(page.getByRole('button', { name: 'Playground' }).first()).toBeDisabled()
  await page.getByRole('button', { name: 'Diagnostics' }).click()
  await expect(page.getByRole('row').filter({ hasText: 'scheduled.commands' })).toBeVisible()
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
    await page.goto('/')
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
  await page.goto('/')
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
  await page.goto('/')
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
  await page.getByRole('button', { name: 'Player AOI' }).click()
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
  await page.goto('/')
  await page.getByLabel('Scenario', { exact: true }).selectOption('slg-sticky')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Playground' }).last().click()
  await page.getByRole('button', { name: 'Inspect actor' }).click()
  await expect(page.getByTestId('spatial-cell')).toHaveText('west')
  await page.getByRole('button', { name: 'March', exact: true }).click()
  await expect(page.getByText('march · Accepted')).toBeVisible()
  await expect(page.getByTestId('spatial-cell')).toHaveText('east', { timeout: 8000 })
  await expect(page.getByTestId('authority-cell')).toHaveText('west')
  await expect(page.getByTestId('authority-epoch')).toHaveText('1')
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

test('runs an isolated Test Lab and records an observation replay', async ({ page }) => {
  await page.goto('/')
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
  await page.getByRole('button', { name: /Profiler$/ }).click()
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
  await page.getByRole('button', { name: 'Playground' }).last().click()
  await page.getByRole('button', { name: 'Unload', exact: true }).click()
})

test.afterEach(async ({ request }) => {
  await request.delete('/studio/v1/scenario', { headers: { Origin: sandboxOrigin } })
})

test('opens the AOI and Ghost Playground preset in the same real Test Lab registry', async ({ page }) => {
  test.setTimeout(45_000)
  await page.goto('/')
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
  await page.goto('/')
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
  await page.goto('/')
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
    await page.goto('/')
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
  await page.goto('/')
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

test('persists real observation recordings with bounded device retention', async ({ page, request }) => {
  await page.goto('/')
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
      await shelf.getByText('Saved recordings', { exact: true }).click()
    }
    await replay.getByRole('button', { name: 'Stop recording' }).click()
    await shelf.getByRole('button', { name: 'Save on this device' }).click()
    await expect(shelf.getByText('Recording saved on this device.')).toBeVisible()
    await expect(items).toHaveCount(Math.min(index + 1, 4))
  }

  await page.reload()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  await shelf.getByText('Saved recordings', { exact: true }).click()
  await expect(items).toHaveCount(4)
  await items.first().getByRole('button', { name: 'Open saved recording' }).click()
  await expect(replay.getByText(/Integrity verified/)).toBeVisible()
  const seek = replay.getByLabel('Replay position')
  await seek.fill((await seek.getAttribute('max'))!)
  await replay.getByLabel('Recorded entity').selectOption(scenario.actor)
  await expect(replay.getByText(/Authority east/)).toBeVisible()
  await items.last().getByRole('button', { name: 'Delete saved recording' }).click()
  await expect(items).toHaveCount(3)

  await page.clock.setFixedTime(Date.now() + 8 * 24 * 60 * 60 * 1000)
  await page.getByRole('button', { name: 'Event Timeline', exact: true }).click()
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  await shelf.getByText('Saved recordings', { exact: true }).click()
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

test('re-executes an actual fixed-Tick simulation and identifies input divergence', async ({ page }) => {
  await page.goto('/')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  await page.getByRole('button', { name: 'Simulation re-execution' }).click()
  const replay = page.getByRole('region', { name: 'Deterministic Simulation Replay' })
  await replay.getByLabel('Seed').fill('1729')
  await replay.getByRole('button', { name: 'Record fixed-Tick scenario' }).click()
  await replay.getByRole('button', { name: 'Re-execute inputs' }).click()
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
  await replay.getByRole('button', { name: 'Re-execute inputs' }).click()
  await expect(replay.getByRole('status')).toHaveText(/Simulation diverged/)
  await expect(replay.getByText(/First difference at input 3/)).toBeVisible()
})

test('executes a configured project scenario with the same real Test Lab executor', async ({ page, request }) => {
  await page.goto('/')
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
  await page.goto('/')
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
  await page.goto('/')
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
  await page.goto('/')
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
  await page.goto('/')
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
  await page.goto('/')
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

test('retries the real guard strike once and verifies the same fixture in Test Lab', async ({ page }) => {
  await page.goto('/')
  await page.getByLabel('Scenario', { exact: true }).selectOption('mmo-idempotent-command')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'npc #2', exact: true }).click()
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

test('renders the SLG troop fog view and links native visibility transitions', async ({ page }) => {
  await page.goto('/')
  await page.getByLabel('Scenario', { exact: true }).selectOption('slg-sticky')
  const loaded = page.waitForResponse((reply) => reply.url().endsWith('/scenario') && reply.request().method() === 'POST')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  const scenario = await (await loaded).json() as { instanceId: string }
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await expect(page.getByRole('button', { name: 'city #3', exact: true })).toBeVisible()
  await page.getByRole('button', { name: 'Player fog view' }).click()
  await expect(page.getByRole('heading', { name: 'PLAYER FOG VIEW' })).toBeVisible()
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
  await page.getByRole('button', { name: 'Admin', exact: true }).click()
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
  await page.goto('/')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const width = ([minX, , maxX]: number[]) => maxX - minX
  const center = ([minX, , maxX]: number[]) => (minX + maxX) / 2
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  const minimap = explorer.getByLabel('World overview')
  await expect(canvas).toBeVisible()
  await expect(minimap).toBeVisible()
  const response = await page.request.get('/studio/v1/capabilities')
  await expect(response).toBeOK()
  const { bounds: worldBounds } = (await response.json()).spaces[0]
  // A fitted map includes the camera margin. The bounded startup query uses the exact World extent.
  await expect.poll(() => width(bounds.at(-1) ?? [0, 0, 0, 0])).toBeGreaterThan(worldBounds.Max.X - worldBounds.Min.X)
  const first = bounds.at(-1)!
  const beforeZoom = await minimap.evaluate((element: HTMLCanvasElement) => element.toDataURL())
  const rect = (await canvas.boundingBox())!
  const midX = rect.x + rect.width / 2
  const midY = rect.y + rect.height / 2

  await page.mouse.move(midX, midY)
  await page.mouse.wheel(0, -500)
  await expect.poll(() => width(bounds.at(-1)!)).toBeLessThan(width(first) * 0.75)
  await expect.poll(() => minimap.evaluate((element: HTMLCanvasElement) => element.toDataURL())).not.toBe(beforeZoom)

  const zoomed = bounds.at(-1)!
  await page.mouse.down()
  await page.mouse.move(midX + 80, midY, { steps: 6 })
  await page.mouse.up()
  await expect.poll(() => center(bounds.at(-1)!)).toBeLessThan(center(zoomed) - 5)

  await explorer.getByRole('button', { name: 'Fit' }).click()
  await expect.poll(() => width(bounds.at(-1)!)).toBeCloseTo(width(first), 1)
  await canvas.press('v')
  await expect(explorer.getByRole('button', { name: 'Select' })).toHaveAttribute('aria-pressed', 'true')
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
  await follow.click()
  await expect(follow).toHaveAttribute('aria-pressed', 'true')
  await expect.poll(() => center(bounds.at(-1)!)).toBeLessThan(-5)
  const followed = center(bounds.at(-1)!)
  await page.getByRole('button', { name: 'Playground' }).last().click()
  await page.getByRole('button', { name: 'East', exact: true }).click()
  await expect(page.getByTestId('authority-cell')).toHaveText('east')
  await expect.poll(() => center(bounds.at(-1)!)).toBeGreaterThan(followed + 12)
  await page.getByRole('button', { name: 'Stop movement' }).click()
})

test('resizes the live workbench by keyboard and pointer without losing the observed entity', async ({ page }) => {
  await page.goto(attachedOrigin)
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
