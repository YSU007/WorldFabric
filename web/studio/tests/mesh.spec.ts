import { readFile } from 'node:fs/promises'
import { expect, test } from '@playwright/test'

test('renders and exports acknowledged migration events from real Workers', async ({ page, request }) => {
  test.setTimeout(45_000)
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Event Timeline' }).click()
  const eventType = page.getByLabel('Event type', { exact: true })
  await eventType.selectOption('world.created')
  const creation = page.locator('details.event').filter({ has: page.getByText('world.created', { exact: true }) })
  await expect(creation).toHaveCount(1)
  await creation.locator('summary').click()
  const provisioned = JSON.parse((await creation.locator('pre').textContent())!)
  expect(provisioned).toMatchObject({ eventOrigin: 'native.runtime', topologyVersion: '1',
    payload: { reason: 'durable_topology_initialized' } })
  expect(BigInt(provisioned.payload.revision)).toBeGreaterThan(0n)
  await eventType.selectOption('')
  const headers = { Authorization: 'Bearer mesh-example-client-token' }
  const west = 'http://127.0.0.1:8251'
  const created = await request.post(west + '/v1/spawn', {
    headers,
    data: { Kind: 'native-timeline-test', Position: { X: -8, Y: 0 } },
  })
  expect(created.ok(), await created.text()).toBe(true)
  const entityId = (await created.json()).entity
  const commandId = 'studio-native-browser-handoff'
  await expect(page.getByRole('button', { name: /native-timeline-test/ })).toBeVisible()
  await page.getByRole('button', { name: /native-timeline-test/ }).click()
  await expect(page.getByTestId('authority-cell')).toHaveText('west')

  const moved = await request.post(west + '/v2/command', {
    headers,
    data: { id: commandId, command: { Target: entityId, Kind: 1, Vector: { X: 8, Y: 0 } } },
  })
  expect(moved.ok(), await moved.text()).toBe(true)
  await expect(page.getByTestId('authority-cell')).toHaveText('east')

  await page.getByLabel('Event type', { exact: true }).selectOption('world.created')
  const selectedInspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await selectedInspector.getByRole('button', { name: 'Find entity events' }).click()
  await expect(page.getByLabel('Event scope field')).toHaveValue('entityId')
  await expect(page.getByLabel('Event scope filter')).toHaveValue(String(entityId))
  await expect(page.getByLabel('Event type', { exact: true })).toHaveValue('')
  await expect(page.getByText('authority.handoff.stage · TARGET_READY', { exact: true })).toBeVisible()
  await page.getByLabel('Event scope field').selectOption('commandId')
  await page.getByLabel('Event scope filter').fill(commandId)
  await expect(page.getByText('authority.handoff.stage · TARGET_READY', { exact: true })).toBeVisible()
  await expect(page.getByText('authority.handoff.stage · COMMITTED', { exact: true })).toBeVisible()
  await expect(page.getByText('authority.handoff.stage · FORWARDING', { exact: true })).toBeVisible()
  const ready = page.locator('details.event').filter({ hasText: 'TARGET_READY' })
  await expect(ready.getByText('Runtime', { exact: true })).toBeVisible()
  await ready.locator('summary').click()
  await expect(ready.locator('pre')).toContainText('"sourceId": "east"')
  await expect(ready.locator('pre')).toContainText('"receivedAt"')
  await expect(ready.locator('pre')).toContainText('"migrationId"')

  await page.getByRole('button', { name: 'Pause feed' }).click()
  await expect(page.getByRole('button', { name: 'Resume feed' })).toBeVisible()
  const pending = page.waitForEvent('download')
  await page.getByRole('button', { name: 'Export events' }).click()
  const file = await (await pending).path()
  expect(file).toBeTruthy()
  const events = JSON.parse(await readFile(file!, 'utf8'))
  const handoff = events.filter((event: { type: string }) => event.type === 'authority.handoff.stage')
  expect(handoff.map((event: { payload: { stage: string } }) => event.payload.stage).sort()).toEqual([
    'COMMITTED', 'COMMITTING', 'FORWARDING', 'FROZEN', 'PREPARING', 'TARGET_READY', 'TRANSFERRING',
  ])
  expect(new Set(handoff.map((event: { migrationId: string }) => event.migrationId)).size).toBe(1)
  const spatial = events.find((event: { type: string }) => event.type === 'spatial.cell.changed')
  expect(spatial).toMatchObject({ migrationId: handoff[0].migrationId, cellId: 'east', eventOrigin: 'native.runtime',
    payload: { previousCell: 'west', targetCell: 'east', authorityCell: 'east' } })
  const written = events.find((event: { type: string }) => event.type === 'entity.state.changed')
  expect(written).toMatchObject({ migrationId: spatial.migrationId, traceId: spatial.traceId,
    stateVersion: spatial.stateVersion, eventOrigin: 'native.runtime', payload: { revision: spatial.payload.revision } })
  expect(events.some((event: { type: string }) => event.type === 'command.committed')).toBe(true)
  expect(events.every((event: { eventOrigin: string }) => event.eventOrigin === 'native.runtime')).toBe(true)
  await page.getByRole('button', { name: 'Resume feed' }).click()
  await page.getByLabel('Event scope field').selectOption('migrationId')
  await page.getByLabel('Event scope filter').fill(handoff[0].migrationId)
  await expect(ready).toBeVisible()
  if ((await ready.getAttribute('open')) === null) await ready.locator('summary').click()
  await ready.getByRole('button', { name: 'Inspect trace' }).click()
  const inspector = page.getByRole('region', { name: 'Trace Explorer' })
  await expect(inspector.getByText('east · collected', { exact: false })).toBeVisible()
  await expect(inspector.getByText('west · collected', { exact: false })).toBeVisible()
  await expect(inspector.getByText('authority.transaction', { exact: true }).first()).toBeVisible()
  await expect(inspector.getByText('world.handoff', { exact: true }).first()).toBeVisible()
  const critical = inspector.getByRole('region', { name: 'Observed critical path' })
  await expect(critical.getByText(/ms covered \/ .* ms root/)).toBeVisible()
  await critical.getByRole('button', { name: 'Show path root' }).click()
  await expect(inspector.locator('details.trace-on-path[open]').first()).toBeVisible()
  await expect(inspector.locator('[title="RPC client duration"]').first()).toBeVisible()
  await expect(inspector.getByText(/parent-based sampling/).first()).toBeVisible()
  const eastSpan = inspector.locator('details.trace-span').filter({
    has: page.locator('summary').getByText('east', { exact: true }),
  }).first()
  await expect(eastSpan).toBeVisible()
  if ((await eastSpan.getAttribute('open')) === null) await eastSpan.locator('summary').click()
  await eastSpan.getByRole('button', { name: 'Inspect node east' }).click()
  const traceTopology = page.getByRole('region', { name: 'Cluster topology' })
  const eastNode = traceTopology.getByRole('article', { name: 'Worker east' })
  await expect(eastNode).toHaveAttribute('aria-current', 'true')
  await expect(eastNode.getByText('Ready', { exact: true })).toBeVisible()
  await eastNode.getByRole('button', { name: 'Metrics', exact: true }).click()
  const nodeSamples = page.getByRole('table', { name: 'Runtime metric samples' })
  await expect(nodeSamples.getByRole('cell', { name: 'east', exact: true }).first()).toBeVisible()
  await expect(nodeSamples.getByRole('cell', { name: 'west', exact: true })).toHaveCount(0)
  await page.getByRole('button', { name: 'Trace Explorer', exact: true }).click()
  await expect(inspector.getByText('east · collected', { exact: false })).toBeVisible()
  await inspector.getByLabel('Search traces by').selectOption('command')
  await inspector.getByLabel('Trace search value').fill(commandId)
  await inspector.getByRole('button', { name: 'Find trace' }).click()
  const related = inspector.getByRole('region', { name: 'Matching trace IDs' })
  const matched = related.getByRole('button', { name: /^[0-9a-f]{32}$/ }).first()
  await expect(matched).toBeVisible()
  await matched.click()
  await expect(inspector.getByText('east · collected', { exact: false })).toBeVisible()

  await inspector.getByRole('button', { name: 'Inspect entity #' + entityId }).click()
  const entityInspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await expect(entityInspector.getByText('Entity #' + entityId, { exact: true })).toBeVisible()

  const correlation = handoff.find((event: { correlationId?: string }) => event.correlationId)?.correlationId
  expect(correlation).toBeTruthy()
  await inspector.getByLabel('Search traces by').selectOption('correlation')
  await inspector.getByLabel('Trace search value').fill(correlation)
  await inspector.getByRole('button', { name: 'Find trace' }).click()
  await expect(matched).toBeVisible()

  await entityInspector.getByRole('button', { name: 'Find entity traces' }).click()
  await expect(inspector.getByLabel('Search traces by')).toHaveValue('entity')
  await expect(inspector.getByLabel('Trace search value')).toHaveValue(String(entityId))
  await expect(matched).toBeVisible()

  await inspector.getByLabel('Search traces by').selectOption('migration')
  await inspector.getByLabel('Trace search value').fill(handoff[0].migrationId)
  await inspector.getByRole('button', { name: 'Find trace' }).click()
  await expect(matched).toBeVisible()

  await page.getByRole('button', { name: 'Cluster Explorer' }).click()
  const topology = page.getByRole('region', { name: 'Cluster topology' })
  const observedRPCs = topology.getByRole('list', { name: 'Acknowledged Worker RPCs' })
  await expect(observedRPCs.getByText(/west → east · handoff\.ready/)).toBeVisible()
  const east = topology.getByRole('article', { name: 'Worker east' })
  await expect(east.getByText('Connected', { exact: true })).toBeVisible()
  await expect(east.getByText('Ready', { exact: true })).toBeVisible()
  await expect(topology.getByRole('article', { name: 'Worker west' }).getByText('Ready', { exact: true })).toBeVisible()
  const coordinator = topology.getByRole('article', { name: 'Coordinator coordinator' })
  const ingress = topology.getByRole('article', { name: 'Gateway gateway' })
  await expect(ingress.getByText('Mesh ingress routing', { exact: true })).toBeVisible()
  const workerRouting = topology.getByRole('article', { name: 'Worker west' })
  await expect(workerRouting.getByText('Entity authority routing', { exact: true })).toBeVisible()
  for (const node of [coordinator, ingress, workerRouting]) {
    await expect(node.locator('small[title]')).toHaveAttribute('title', /\S+/)
  }
  await expect(coordinator.getByText('Connected', { exact: true })).toBeVisible()
  await expect(coordinator.getByText('Ready', { exact: true })).toBeVisible()
  const storage = topology.getByRole('table', { name: 'Configured etcd endpoints' })
  await expect(storage.getByText('Responding', { exact: true })).toBeVisible()
  await expect(storage.getByRole('columnheader', { name: 'Database file' })).toBeVisible()
  await expect(storage.getByRole('columnheader', { name: 'Database in use' })).toBeVisible()
  const storageSample = await page.waitForResponse((response) =>
    new URL(response.url()).pathname === '/studio/v1/storage' && response.ok())
  const [etcd] = (await storageSample.json()).endpoints
  expect(BigInt(etcd.dbSizeBytes)).toBeGreaterThanOrEqual(BigInt(etcd.dbInUseBytes))
  expect(BigInt(etcd.dbInUseBytes)).toBeGreaterThan(0n)
  const storageRow = storage.getByRole('row').nth(1)
  const displayBytes = (bytes: string) => BigInt(bytes).toLocaleString('en-US') + ' B'
  await expect(storageRow.getByRole('cell').nth(6)).toHaveText(displayBytes(etcd.dbSizeBytes))
  await expect(storageRow.getByRole('cell').nth(7)).toHaveText(displayBytes(etcd.dbInUseBytes))
  const membership = topology.getByRole('table', { name: 'etcd cluster membership' })
  await expect(membership.getByRole('cell', { name: 'Voter', exact: true })).toBeVisible()
  await expect(membership.getByRole('cell', { name: 'Responding via 1', exact: true })).toBeVisible()

  const filterNode = east.getByRole('button', { name: 'Filter map' })
  const eastStream = page.waitForEvent('websocket', (socket) => new URL(socket.url()).searchParams.get('worker') === 'east')
  await filterNode.click()
  await eastStream
  await expect(filterNode).toHaveAttribute('aria-pressed', 'true')
  await page.getByRole('button', { name: /native-timeline-test/ }).click()
  await expect(page.getByRole('complementary', { name: 'Entity Inspector' })
    .getByText('Entity #' + entityId, { exact: true })).toBeVisible()
  await filterNode.click()
  await east.getByRole('button', { name: 'Metrics' }).click()
  const samples = page.getByRole('table', { name: 'Runtime metric samples' })
  await expect(samples.getByText('runtime.go.goroutines', { exact: true })).toBeVisible()
  const processCPU = samples.getByRole('row').filter({ has: page.getByText('runtime.process.cpu.total_seconds', { exact: true }) })
  await expect(processCPU.getByRole('cell', { name: 'os.getrusage', exact: true })).toBeVisible()
  const peak = samples.getByRole('row').filter({ has: page.getByText('runtime.process.memory.peak_rss', { exact: true }) })
  await expect(peak.getByRole('cell', { name: 'byte', exact: true })).toBeVisible()
  const resident = samples.getByRole('row').filter({ has: page.getByText('runtime.process.memory.rss', { exact: true }) })
  await expect(resident.first().getByRole('cell', { name: 'byte', exact: true })).toBeVisible()
  await expect.poll(async () => Number(await resident.first().getByRole('cell').nth(2).textContent())).toBeGreaterThan(0)

  await expect(samples.getByText('runtime.process.cpu.active_cores', { exact: true })).toBeVisible()
  const browserRendering = page.locator('details.browser-rendering')
  await browserRendering.getByText('Browser rendering', { exact: true }).click()
  await browserRendering.getByRole('button', { name: 'Measure browser rendering' }).click()
  for (let index = 0; index < 3; index++) {
    const motion = await request.post('http://127.0.0.1:8252/v2/command', {
      headers, data: { id: 'measure-render-motion-' + index, command: { Target: entityId, Kind: 1, Vector: { X: 9 + index, Y: 0 } } },
    })
    expect(motion.ok(), await motion.text()).toBe(true)
  }
  await expect(browserRendering.getByText('Browser animation callbacks/s', { exact: true })).toBeVisible({ timeout: 10_000 })
  await expect(browserRendering.getByText('Map paint CPU P95', { exact: true })).toBeVisible()
  await expect(browserRendering.getByText('JavaScript heap', { exact: true })).toBeVisible()
  await expect(samples.getByText('JavaScript heap', { exact: true })).toHaveCount(0)
  await expect(samples.getByText('storage.authority_txn.latest_duration', { exact: true })).toBeVisible()
  await expect(samples.getByText('tick.success.rate', { exact: true })).toBeVisible()
  const metricPath = '**/studio/v1/diagnostics/report?*'
  await page.route(metricPath, async (route) => {
    const response = await route.fetch()
    expect(response.ok()).toBe(true)
    const report = await response.json()
    const eastTicks = report.metrics.filter((metric: { scope: string; name: string }) =>
      metric.scope === 'east' && ['tick.latest.duration', 'tick.latest.lag'].includes(metric.name))
    expect(eastTicks).toHaveLength(2)
    expect(eastTicks[0].sampledAt).toBe(eastTicks[1].sampledAt)
    expect(eastTicks[0].instanceId).toBe(eastTicks[1].instanceId)
    for (const metric of eastTicks) {
      expect(metric).toMatchObject({ unit: 'second', type: 'gauge', source: 'meshnode.worker' })
      expect(Number(metric.value)).toBeGreaterThanOrEqual(0)
    }
    await new Promise((resolve) => setTimeout(resolve, 5200))
    await route.fulfill({ response })
  }, { times: 1 })
  const duration = samples.getByRole('row').filter({ has: page.getByText('tick.latest.duration', { exact: true }) })
  await expect(duration.getByText('Stale')).toBeVisible({ timeout: 10_000 })
  await expect(duration.getByText('Stale')).toHaveCount(0)
  await expect(samples.getByText('west', { exact: true })).toHaveCount(0)
  await page.getByLabel('Metric', { exact: true }).selectOption('runtime.go.gc.pauses')
  await expect(page.getByRole('table', { name: 'east histogram' })).toBeVisible()

  await page.getByRole('button', { name: 'Cluster Explorer' }).click()
  await east.getByRole('button', { name: 'Events' }).click()
  await expect(page.getByLabel('Event scope filter')).toHaveValue('east')

  const player = await request.post('http://127.0.0.1:8270/v1/join', {
    headers: { Authorization: 'Bearer worldfabric-studio-local' },
    data: { Name: 'studio-gateway-observer', Position: { X: -1, Y: 0 } },
  })
  expect(player.ok(), await player.text()).toBe(true)
  const { token: session, entity: observerID } = await player.json()
  const projection = await request.post('http://127.0.0.1:8270/v1/observe', {
    headers: { Authorization: 'Bearer ' + session }, data: {},
  })
  expect(projection.ok(), await projection.text()).toBe(true)
  await page.getByRole('button', { name: 'Cluster Explorer' }).click()
  const gateway = topology.getByRole('article', { name: 'Gateway gateway' })
  await expect(gateway.getByText('Connected', { exact: true })).toBeVisible()
  await gateway.getByRole('button', { name: 'Events' }).click()
  await expect(page.getByLabel('Event scope filter')).toHaveValue('gateway')
  const lifecycleEvent = (type: string) => page.locator('details.event').filter({
    has: page.locator('summary').getByText(type, { exact: true }),
  }).filter({ has: page.locator('summary').getByText('#' + observerID, { exact: true }) })
  const observerCreated = lifecycleEvent('observer.created')
  await expect(observerCreated.getByText('Runtime', { exact: true })).toBeVisible()
  await observerCreated.locator('summary').click()
  const payload = JSON.parse(await observerCreated.locator('pre').innerText()).payload
  expect(payload.scope).toBe('player_projection')
  expect(payload.reason).toBe('first_projection')
  expect(payload.observerRef).toMatch(/^[0-9a-f]{32}$/)
  expect(payload.observerRef).not.toBe(session)
  const entered = page.locator('details.event').filter({ hasText: 'aoi.enter' }).first()
  await expect(entered.getByText('Runtime', { exact: true })).toBeVisible()
  await entered.locator('summary').click()
  await expect(entered.locator('pre')).toContainText('"scope": "player_projection"')
  await entered.getByRole('button', { name: 'Inspect trace' }).click()
  await expect(inspector.getByText('gateway · collected', { exact: false })).toBeVisible()
  await expect(inspector.getByText('POST /v1/observe', { exact: true }).first()).toBeVisible()
  const workerSpan = inspector.locator('summary').filter({ hasText: /POST \/internal\/v4\/observation/ })
    .filter({ has: page.getByText(/^(west|east)$/) }).first()
  await expect(workerSpan).toBeVisible()
  await workerSpan.click()
  await inspector.getByRole('button', { name: 'Parent: POST · gateway', exact: true }).click()
  await expect(inspector.locator('details[open] > summary').filter({ has: page.getByText('gateway', { exact: true }) }).first()).toBeVisible()
  await inspector.getByRole('button', { name: 'Find related events' }).click()
  await expect(page.getByLabel('Event scope filter')).toHaveValue(/^[0-9a-f]{32}$/)
  await expect(page.locator('details.event > summary').getByText('aoi.enter', { exact: true }).first()).toBeVisible()

  const tracedEvent = page.locator('details.event').filter({ hasText: 'aoi.enter' }).first()
  if ((await tracedEvent.getAttribute('open')) === null) await tracedEvent.locator('summary').click()
  await tracedEvent.getByRole('button', { name: 'Inspect trace' }).click()
  const projectionSpan = inspector.locator('details.trace-span').filter({
    has: page.getByText('gateway.observe.projection', { exact: true }),
  }).first()
  await projectionSpan.locator('summary').click()
  await projectionSpan.getByRole('button', { name: /Open linked trace/ }).click()
  await expect(inspector.getByText('POST /v1/join', { exact: true }).first()).toBeVisible()
  const left = await request.post('http://127.0.0.1:8270/v1/leave', {
    headers: { Authorization: 'Bearer ' + session }, data: {},
  })
  expect(left.ok(), await left.text()).toBe(true)
  await page.getByRole('button', { name: 'Cluster Explorer' }).click()
  await gateway.getByRole('button', { name: 'Events' }).click()
  const observerClosed = lifecycleEvent('observer.closed')
  await expect(observerClosed.getByText('Runtime', { exact: true })).toBeVisible()
  await observerClosed.locator('summary').click()
  const closed = JSON.parse(await observerClosed.locator('pre').innerText()).payload
  expect(closed.observerRef).toBe(payload.observerRef)
  expect(closed.reason).toBe('player_left')
})

test('inspects the selected Player Observer and its exact history from the real Gateway', async ({ page, request }, info) => {
  const gateway = 'http://127.0.0.1:8270'
  const join = async (name: string, x: number) => {
    const response = await request.post(gateway + '/v1/join', {
      headers: { Authorization: 'Bearer worldfabric-studio-local' },
      data: { Name: name, Position: { X: x, Y: 0 } },
    })
    expect(response.ok(), await response.text()).toBe(true)
    return await response.json() as { token: string; entity: number }
  }
  const first = await join('studio-scoped-observer-west', -1)
  const second = await join('studio-scoped-observer-east', 1)
  try {
    const frameBytes = new Map<number, number>()
    for (const observer of [first, second]) {
      const response = await request.post(gateway + '/v1/observe', {
        headers: { Authorization: 'Bearer ' + observer.token }, data: {},
      })
      expect(response.ok(), await response.text()).toBe(true)
      frameBytes.set(observer.entity, (await response.body()).length)
    }
    expect(frameBytes.get(first.entity)).toBeGreaterThan(0)
    expect(frameBytes.get(second.entity)).toBeGreaterThan(0)
    await page.goto('/#/world')
    await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
    const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
    const firstInspection = page.waitForResponse((response) => {
      const url = new URL(response.url())
      return url.pathname === '/studio/v1/observers/player' && url.searchParams.get('entity') === String(first.entity)
    })
    await inspector.getByLabel('Entity ID').fill(String(first.entity))
    await inspector.getByRole('button', { name: 'Find', exact: true }).click()
    const initial = await firstInspection
    expect(initial.ok(), await initial.text()).toBe(true)
    const sourceURL = new URL(initial.url())
    expect(sourceURL.searchParams.get('source')).toBe('gateway')
    const observed = await initial.json()
    expect(observed.instanceId).toBe(sourceURL.searchParams.get('sourceInstance'))
    expect(observed.membership.configurationRevision).toBe(observed.configuration.revision)
    expect(observed.configuration.samplingMode).toBe('on-request')
    expect(observed.membership.visible).toContain(String(second.entity))
    expect(observed.membership.payloadBytes).toBe(String(frameBytes.get(first.entity)))
    expect(observed.membership.workerRead.candidatePayloadBytes).toBeGreaterThan(0)
    expect(observed.membership.geometry).toEqual({ center: { X: -1, Y: 0 },
      radius: observed.configuration.effective.radius, exitRadius: observed.configuration.effective.radius + observed.configuration.effective.hysteresis })
    const canvas = page.getByLabel('Live world map')
    await expect(canvas).toHaveAttribute('data-player-observation-geometry', JSON.stringify(observed.membership.geometry))
    const panel = inspector.locator('details.player-observer')
    await expect(panel.getByText('Gateway ' + sourceURL.searchParams.get('source'), { exact: true })).toBeVisible()
    await expect(panel.getByText('On game observation request', { exact: true })).toBeVisible()
    await expect(panel.getByTestId('player-observer-worker-bytes')).toHaveText(observed.membership.workerRead.candidatePayloadBytes + ' bytes')
    await expect(panel.getByTestId('player-observer-boundary-candidates')).toHaveText(observed.membership.workerRead.boundaryCandidates + ' before visibility')
    await expect(panel.getByTestId('player-observer-revision')).toHaveText('1')
    await expect(panel.getByTestId('player-observer-payload')).toHaveText(frameBytes.get(first.entity) + ' bytes')
    await expect(panel.getByText(observed.worldId + ' / ' + observed.spaceId, { exact: true })).toBeVisible()
    await expect(panel.getByText('#' + first.entity, { exact: true })).toBeVisible()
    await expect(panel.getByText('Gateway changes require authorized Management access.')).toBeVisible()
    await expect(panel.getByRole('button', { name: 'Edit player AOI', exact: true })).toHaveCount(0)
    await panel.getByText('Visible entity IDs', { exact: true }).click()
    await expect(panel.getByText('#' + second.entity, { exact: false })).toBeVisible()
    await page.screenshot({ path: info.outputPath('gateway-player-observer.png') })
    await expect(inspector.getByTestId('authority-cell')).toHaveText('west')
    await inspector.getByText('Compare Observers', { exact: true }).click()
    await inspector.getByRole('button', { name: 'Add Player #' + first.entity + ' · gateway' }).click()
    for (const [field, value] of [['source', 'east'], ['sourceInstance', 'old-generation'], ['space', 'incorrect-space']]) {
      const wrong = new URL(sourceURL)
      wrong.searchParams.set(field, value)
      expect((await request.get(wrong.toString())).status()).toBe(404)
    }
    const received = page.waitForResponse((response) => {
      const url = new URL(response.url())
      return url.pathname === '/studio/v1/events' && url.searchParams.get('playerObserver') === String(first.entity)
    })
    await inspector.getByRole('button', { name: 'Player Observer history', exact: true }).click()
    const response = await received
    expect(response.ok(), await response.text()).toBe(true)
    expect(new URL(response.url()).searchParams.get('worker')).toBe('gateway')
    const pageResult = await response.json()
    expect(pageResult.events.length).toBeGreaterThan(1)
    expect(pageResult.events.every((event: { payload: { observerEntity: string } }) =>
      event.payload.observerEntity === String(first.entity))).toBe(true)
    const timeline = page.getByRole('region', { name: 'Event Timeline' })
    await expect(timeline.getByText('Player Observer #' + first.entity + ' history', { exact: true })).toBeVisible()
    await expect(timeline.locator('summary').getByText('observer.created', { exact: true })).toBeVisible()
    await expect(timeline.locator('summary').getByText('aoi.enter', { exact: true }).first()).toBeVisible()

    const pending = page.waitForEvent('download')
    await timeline.getByRole('button', { name: 'Export events' }).click()
    const download = await pending
    const filename = info.outputPath('gateway-player-observer-history.json')
    await download.saveAs(filename)
    const exported = JSON.parse(await readFile(filename, 'utf8'))
    expect(exported.map((event: { eventId: string }) => event.eventId).sort())
      .toEqual(pageResult.events.map((event: { eventId: string }) => event.eventId).sort())

    await inspector.getByLabel('Entity ID').fill(String(second.entity))
    await inspector.getByRole('button', { name: 'Find', exact: true }).click()
    await expect(inspector.getByText('Entity #' + second.entity, { exact: true })).toBeVisible()
    await panel.getByText('Visible entity IDs', { exact: true }).click()
    await expect(panel.getByText('#' + first.entity, { exact: false })).toBeVisible()
    await expect(inspector.getByTestId('authority-cell')).toHaveText('east')
    const secondURL = new URL(sourceURL)
    secondURL.searchParams.set('entity', String(second.entity))
    const secondRuntime = await request.get(secondURL.toString())
    await expect(secondRuntime).toBeOK()
    const secondSample = await secondRuntime.json()
    expect(secondSample.membership.projectionId).not.toEqual(observed.membership.projectionId)
    expect(secondSample.membership.payloadBytes).toEqual(String(frameBytes.get(second.entity)))
    expect(secondSample.membership.geometry.center).toEqual({ X: 1, Y: 0 })
    await expect(canvas).toHaveAttribute('data-player-observation-geometry', JSON.stringify(secondSample.membership.geometry))

    await inspector.getByRole('button', { name: 'Add Player #' + second.entity + ' · gateway' }).click()
    await inspector.getByRole('button', { name: 'Compare samples', exact: true }).click()
    const expectedShared = observed.membership.visible.filter((id: string) => secondSample.membership.visible.includes(id))
    expect(expectedShared).toEqual([String(first.entity), String(second.entity)].sort((a, b) => Number(a) - Number(b)))
    await expect(inspector.getByTestId('observer-comparison-shared')).toHaveText(String(expectedShared.length))
    await expect(canvas).toHaveAttribute('data-compared-observers', '2')
    await expect(canvas).not.toHaveAttribute('data-player-observation-geometry', /./)
    const aoiLayer = page.getByRole('checkbox', { name: 'Player AOI', exact: true })
    await expect(aoiLayer).toBeChecked()
    await aoiLayer.uncheck()
    await expect(canvas).not.toHaveAttribute('data-compared-observers', /./)
    await aoiLayer.check()
    await expect(canvas).toHaveAttribute('data-compared-observers', '2')
    await expect(page.getByText('Solid = Entry · Dashed = Exit', { exact: false })).toBeVisible()
    await inspector.getByText('Shared entity IDs', { exact: true }).click()
    await expect(inspector.getByTestId('observer-comparison-shared-ids')).toHaveText(expectedShared.join(', '))
    for (const [actor, sample] of [[first, observed], [second, secondSample]] as const) {
      const row = inspector.getByRole('region', { name: 'Compared Player Observer ' + actor.entity + ' from gateway' })
      await expect(row).toContainText(sample.membership.projectionId)
      await expect(row).toContainText(frameBytes.get(actor.entity) + ' bytes')
      await expect(row).toContainText(sample.membership.workerRead.candidatePayloadBytes + ' bytes')
      await expect(row).toContainText(sample.membership.workerRead.boundaryCandidates + ' before visibility')
    }
    await page.screenshot({ path: info.outputPath('gateway-player-comparison.png') })
    const switched = page.waitForResponse((next) =>
      new URL(next.url()).searchParams.get('playerObserver') === String(second.entity))
    await inspector.getByRole('button', { name: 'Player Observer history', exact: true }).click()
    const secondPage = await switched
    expect(secondPage.ok(), await secondPage.text()).toBe(true)
    await expect(timeline.getByText('Player Observer #' + second.entity + ' history', { exact: true })).toBeVisible()
    await expect(timeline.getByText('Player Observer #' + first.entity + ' history', { exact: true })).toHaveCount(0)
    await expect(timeline.locator('summary').getByText('observer.created', { exact: true })).toHaveCount(1)
  } finally {
    for (const observer of [first, second]) {
      await request.post(gateway + '/v1/leave', {
        headers: { Authorization: 'Bearer ' + observer.token }, data: {},
      })
    }
  }
})

test('records actual Worker events and trace references alongside viewport frames', async ({ page, request }) => {
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  const replay = page.getByRole('region', { name: 'Observation Replay' })
  await replay.getByRole('button', { name: 'Record viewport' }).click()
  const headers = { Authorization: 'Bearer mesh-example-client-token' }
  const endpoint = 'http://127.0.0.1:8251'
  const created = await request.post(endpoint + '/v1/spawn', {
    headers, data: { Kind: 'recording-mesh', Position: { X: -8, Y: 0 } },
  })
  expect(created.ok()).toBe(true)
  const id = (await created.json()).entity
  const command = 'recorded-mesh-handoff'
  const moved = await request.post(endpoint + '/v2/command', {
    headers, data: { id: command, command: { Target: id, Kind: 1, Vector: { X: 8, Y: 0 } } },
  })
  expect(moved.ok()).toBe(true)
  await expect(replay.getByText(/\b([8-9]|[1-9][0-9]+) recorded frames/)).toBeVisible()
  await replay.getByRole('button', { name: 'Stop recording' }).click()
  await replay.getByLabel('Find recorded events').fill(command)
  const matches = replay.getByRole('list', { name: 'Recorded event matches' })
  await expect(matches.getByRole('button', { name: /authority.handoff.stage/ }).first()).toBeVisible()
  const download = page.waitForEvent('download')
  await replay.getByRole('button', { name: 'Export recording' }).click()
  const path = await (await download).path()
  expect(path).toBeTruthy()
  const file = JSON.parse(await readFile(path!, 'utf8'))
  const data = JSON.parse(file.data)
  const captured = data.telemetry.filter((point: { kind: string }) => point.kind === 'events')
    .flatMap((point: { page: { events: Record<string, string>[] } }) => point.page.events)
    .filter((event: Record<string, string>) => event.commandId === command)
  expect(captured.some((event: Record<string, string>) =>
    event.eventOrigin === 'native.runtime' && event.traceId && event.sourceId === 'west')).toBe(true)
  expect(data.telemetry.some((point: { kind: string }) => point.kind === 'metrics')).toBe(true)
})

test('filters native events and follows real rejection evidence to a focused Worker', async ({ page, request }) => {
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const capabilities = await (await request.get('/studio/v1/capabilities')).json()
  const headers = { Authorization: 'Bearer mesh-example-client-token' }
  const west = 'http://127.0.0.1:8251'
  const created = await request.post(west + '/v1/spawn', {
    headers, data: { Kind: 'timeline-focus', Position: { X: -8, Y: 0 } },
  })
  expect(created.ok()).toBe(true)
  const id = String((await created.json()).entity)
  const command = 'rejected-timeline-scope'
  const rejected = await request.post(west + '/v2/command', {
    headers,
    data: { id: command, command: { Target: Number(id), Kind: 1, Vector: { X: -7, Y: 0 }, ExpectedVersion: 999999999 } },
  })
  expect(rejected.status()).toBe(409)

  const scopeField = page.getByLabel('Event scope field')
  const query = page.getByLabel('Event scope filter')
  const origin = page.getByLabel('Event origin')
  const severity = page.getByLabel('Event severity')
  await origin.selectOption('native.runtime')
  for (const [field, text] of [['worldId', capabilities.worldId], ['cellId', 'west'], ['workerId', 'west'], ['entityId', id]]) {
    await scopeField.selectOption(field)
    await query.fill(text)
    await expect(page.locator('details.event > summary').filter({ hasText: 'entity.created' })
      .filter({ has: page.getByText('#' + id, { exact: true }) })).toBeVisible()
  }
  await scopeField.selectOption('commandId')
  await query.fill(command)
  await severity.selectOption('Warning')
  await expect(page.locator('details.event')).toHaveCount(1)
  const event = page.locator('details.event').filter({ hasText: 'command.rejected' })
  await event.locator('summary').click()
  await expect(event.getByText('version_conflict', { exact: true })).toBeVisible()
  await expect(event.locator('.event-details time')).toHaveCount(3)
  await expect(event.locator('pre')).toContainText('"commandId": "' + command + '"')
  await event.getByRole('button', { name: 'Inspect entity' }).click()
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await expect(inspector.getByText('Entity #' + id, { exact: true })).toBeVisible()
  await event.getByRole('button', { name: 'Inspect trace' }).click()
  const trace = page.getByRole('region', { name: 'Trace Explorer' })
  const failure = trace.getByRole('list', { name: 'Runtime failure evidence' }).getByRole('listitem')
  await expect(failure).toHaveText('west · command.rejected · version_conflict · HTTP 409')
  await trace.getByRole('button', { name: 'Find related events' }).click()
  await expect(event).toBeVisible()
  await event.locator('summary').click()
  await event.getByRole('button', { name: 'Inspect node' }).click()
  const worker = page.getByRole('article', { name: 'Worker west' })
  await expect(worker).toHaveAttribute('aria-current', 'true')
  await expect(worker).toBeFocused()
})

test('shows a native state write with its actual durable command receipt', async ({ page, request }) => {
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const capabilities = await (await request.get('/studio/v1/capabilities')).json()
  const east = 'http://127.0.0.1:8252'
  const headers = { Authorization: 'Bearer mesh-example-client-token' }
  const create = await request.post(east + '/v1/spawn', {
    headers, data: { Kind: 'timeline-state-change', Position: { X: 8, Y: 0 } },
  })
  expect(create.ok()).toBe(true)
  const id = (await create.json()).entity
  const command = 'durable-state-browser'
  const move = await request.post(east + '/v2/command', {
    headers, data: { id: command, command: { Target: id, Kind: 1, Vector: { X: 9, Y: 0 } } },
  })
  expect(move.ok()).toBe(true)
  const scope = new URLSearchParams({
    instance: capabilities.instanceId, world: capabilities.worldId, space: capabilities.spaces[0].id, command,
  })
  const receipt = await request.get('/studio/v1/entity/' + id + '/receipt?' + scope)
  expect(receipt.ok()).toBe(true)
  const committed = await receipt.json()
  expect(committed.found).toBe(true)

  await page.getByLabel('Event scope field').selectOption('commandId')
  await page.getByLabel('Event scope filter').fill(command)
  const event = page.locator('details.event').filter({ has: page.getByText('entity.state.changed', { exact: true }) })
  await expect(event.getByText('Runtime', { exact: true })).toBeVisible()
  await event.locator('summary').click()
  await expect(event.locator('pre')).toContainText('"stateVersion": "' + committed.version + '"')
  await expect(event.locator('pre')).toContainText('"revision": "' + committed.revision + '"')
  await event.getByRole('button', { name: 'Inspect trace' }).click()
  const trace = page.getByRole('region', { name: 'Trace Explorer' })
  await expect(trace.getByText('authority.transaction', { exact: true }).first()).toBeVisible()
})

test('marks real journal overwrite and resynchronizes the current viewport', async ({ page, request }) => {
  test.setTimeout(60_000)
  const west = 'http://127.0.0.1:8251'
  const headers = { Authorization: 'Bearer mesh-example-client-token' }
  let suspendPoll = false
  let resumePoll!: () => void
  const pollBarrier = new Promise<void>((resolve) => { resumePoll = resolve })
  await page.route('**/studio/v1/events?*', async (route) => {
    const query = new URL(route.request().url()).searchParams
    if (suspendPoll && query.get('worker') === 'west') await pollBarrier
    await route.continue()
  })
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const created = await request.post(west + '/v1/spawn', {
    headers, data: { Kind: 'viewport-resync-target', Position: { X: -8, Y: 0 } },
  })
  expect(created.ok(), await created.text()).toBe(true)
  const entityId = (await created.json()).entity
  const entity = String(entityId)
  await page.getByLabel('Event scope field').selectOption('entityId')
  await page.getByLabel('Event scope filter').fill(entity)
  await expect(page.locator('details.event > summary').getByText('entity.created', { exact: true })).toBeVisible()

  async function move(id: string, x: number) {
    const response = await request.post(west + '/v2/command', {
      headers, data: { id, command: { Target: entityId, Kind: 1, Vector: { X: x, Y: 0 } } },
    })
    expect(response.ok(), await response.text()).toBe(true)
  }
  suspendPoll = true
  try {
    // Suspend only the browser's event poll. The Runtime journal and snapshot stream keep running.
    const blocked = page.waitForRequest((incoming) => {
      const url = new URL(incoming.url())
      return url.pathname === '/studio/v1/events' && url.searchParams.get('worker') === 'west' &&
        Number(url.searchParams.get('after')) > 0
    })
    await blocked
    for (let i = 0; i < 280; i++) await move('overwrite-' + i, i % 2 === 0 ? -6 : -8)
  } finally {
    suspendPoll = false
    resumePoll()
  }
  const gap = page.getByText(/Event history gap: .*west · overwritten/)
  await expect(gap).toBeVisible()

  const newSocket = page.waitForEvent('websocket', { predicate: (socket) => socket.url().includes('/studio/v1/stream?') })
  const nextFrame = newSocket.then(async (socket) => {
    const frame = await socket.waitForEvent('framereceived')
    return { socket, snapshot: JSON.parse(frame.payload.toString()) }
  })
  await page.getByRole('button', { name: 'Resync viewport' }).click()
  const { socket, snapshot } = await nextFrame
  expect(snapshot).toMatchObject({ type: 'snapshot', sequence: '1' })
  expect(snapshot.snapshot.entities).toEqual(expect.arrayContaining([
    expect.objectContaining({ id: entity, position: { X: -8, Y: 0 } }),
  ]))
  await expect(page.getByText('Viewport resynchronized from a fresh snapshot')).toBeVisible()
  await expect(gap).toBeVisible()

  const nextMove = socket.waitForEvent('framereceived', { predicate: (frame) => {
    const message = JSON.parse(frame.payload.toString())
    return message.type === 'delta' && message.delta.upsert.some((row: { id: string; position: { X: number } }) =>
      row.id === entity && row.position.X === -6)
  } })
  await move('overwrite-after-resync', -6)
  const frame = JSON.parse((await nextMove).payload.toString())
  expect(frame.streamId).toBe(snapshot.streamId)
  expect(BigInt(frame.sequence)).toBe(BigInt(frame.base) + 1n)
  await page.getByLabel('Event scope field').selectOption('commandId')
  await page.getByLabel('Event scope filter').fill('overwrite-after-resync')
  await expect(page.locator('details.event > summary').getByText('entity.state.changed', { exact: true })).toBeVisible()
})

test('correlates real Worker events with the matching sampled Profiler window', async ({ page, request }) => {
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
  await page.getByLabel('Metric', { exact: true }).selectOption('tick.attempts')
  await page.getByLabel('Runtime event source').selectOption('west')
  await page.getByLabel('Time window', { exact: true }).selectOption('30')
  const samples = page.getByRole('table', { name: 'Runtime metric samples' })
  const sample = samples.getByRole('row').filter({
    has: page.getByRole('cell', { name: 'tick.attempts', exact: true }),
  }).filter({
    has: page.getByRole('cell', { name: 'west', exact: true }),
  })
  await expect(sample).toBeVisible()

  const headers = { Authorization: 'Bearer mesh-example-client-token' }
  const first = await request.post('http://127.0.0.1:8251/v1/spawn', {
    headers, data: { Kind: 'profiler-window-west', Position: { X: -9, Y: 0 } },
  })
  expect(first.ok(), await first.text()).toBe(true)
  const second = await request.post('http://127.0.0.1:8252/v1/spawn', {
    headers, data: { Kind: 'profiler-window-east', Position: { X: 9, Y: 0 } },
  })
  expect(second.ok(), await second.text()).toBe(true)
  const workerEntity = String((await first.json()).entity)
  const otherEntity = String((await second.json()).entity)

  const window = page.getByRole('region', { name: 'Events in the metric window' })
  const table = window.getByRole('table', { name: 'Runtime events in sampled interval' })
  const row = table.getByRole('row').filter({ has: page.getByRole('cell', { name: '#' + workerEntity, exact: true }) })
  await expect(row.getByText('entity.created', { exact: true })).toBeVisible()
  await expect(table.getByRole('cell', { name: '#' + otherEntity, exact: true })).toHaveCount(0)
  const { instanceId, worldId, spaces } = await (await request.get('/studio/v1/capabilities')).json()
  const query = new URLSearchParams({ instance: instanceId, world: worldId, space: spaces[0].id,
    type: 'entity.created', entity: workerEntity, worker: 'west' })
  const native = await request.get('/studio/v1/events?' + query)
  expect(native.ok(), await native.text()).toBe(true)
  const [event] = (await native.json()).events
  expect(event).toMatchObject({ eventOrigin: 'native.runtime', sourceId: 'west' })
  await expect(row.locator('time')).toHaveAttribute('datetime', event.timestamp)
  await row.getByRole('button', { name: 'Inspect trace' }).click()
  const traceView = page.getByRole('region', { name: 'Trace Explorer' })
  await expect(traceView.getByLabel('Trace search value')).toHaveValue(event.traceId)
  await expect(traceView.getByText('POST /v1/spawn', { exact: true }).first()).toBeVisible()
})

test('compares actual Worker timer, cross-authority RPC and replica pressure', async ({ page, request }, testInfo) => {
  type Sample = { name: string; scope: string; instanceId: string; sampledAt: string; value: string; unit: string; source: string }
  const frames: Sample[][] = []
  page.on('response', async (response) => {
    if (response.ok() && response.url().includes('/studio/v1/diagnostics/report?')) {
      const report = await response.json().catch(() => undefined)
      if (report) frames.push(report.metrics)
    }
  })
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
  const table = page.getByRole('table', { name: 'Worker pressure' })
  const workers = table.getByRole('rowheader')
  await expect(workers).toHaveCount(2)
  await expect(table.getByRole('button', { name: 'Chart Authority RPC for west' })).toBeVisible()
  await expect(table.getByRole('button', { name: 'Chart Tick lag for west' })).toBeVisible()
  await expect(table.getByRole('button', { name: 'Chart Tick lag for east' })).toBeVisible()
  await expect(table.getByRole('columnheader', { name: 'Tick lag' })).toHaveAttribute('aria-sort', 'descending')
  const sortedLag = await table.getByRole('button', { name: /Chart Tick lag/ }).allTextContents()
  const lag = sortedLag.map((value) => Number.parseFloat(value.replaceAll(',', '')))
  expect(lag[0]).toBeGreaterThanOrEqual(lag[1])
  const baseline = frames.flat().reduce((latest, metric) => Math.max(latest, Date.parse(metric.sampledAt)), 0)
  expect(baseline).toBeGreaterThan(0)

  const headers = { Authorization: 'Bearer mesh-example-client-token' }
  const west = 'http://127.0.0.1:8251'
  const east = 'http://127.0.0.1:8252'
  const entity = await request.post(east + '/v1/spawn', {
    headers, data: { Kind: 'profiler-pressure', Position: { X: 3, Y: 0 } },
  })
  expect(entity.ok(), await entity.text()).toBe(true)
  const id = (await entity.json()).entity
  const timer = await request.post(east + '/v2/timer', {
    headers, data: { id: 'profiler-pressure-timer', at: new Date(Date.now() + 120_000).toISOString(),
      command: { Target: id, Kind: 1, Vector: { X: 4, Y: 0 } } },
  })
  expect(timer.ok(), await timer.text()).toBe(true)

  const gateway = 'http://127.0.0.1:8270'
  const player = await request.post(gateway + '/v1/join', {
    headers: { Authorization: 'Bearer worldfabric-studio-local' },
    data: { Name: 'profiler-pressure-observer', Position: { X: -1, Y: 0 } },
  })
  expect(player.ok(), await player.text()).toBe(true)
  const observer = { Authorization: 'Bearer ' + (await player.json()).token }
  for (let index = 0; index < 6; index++) {
    const moved = await request.post(west + '/v2/command', {
      headers, data: { id: 'profiler-pressure-' + index, command: { Target: id, Kind: 1, Vector: { X: 3 + index % 2, Y: 0 } } },
    })
    expect(moved.ok(), await moved.text()).toBe(true)
    expect((await moved.json()).node).toBe('east')
    const projection = await request.post(gateway + '/v1/observe', { headers: observer, data: {} })
    expect(projection.ok(), await projection.text()).toBe(true)
  }

  const verifiedRate = (name: string, counterName: string, scope?: string) => {
    const samples = frames.flat()
    return samples.find((rate) => {
      if (rate.name !== name || (scope && rate.scope !== scope) || Number(rate.value) <= 0 ||
          Date.parse(rate.sampledAt) <= baseline) return false
      const counters = samples.filter((m) => m.name === counterName && m.scope === rate.scope && m.instanceId === rate.instanceId)
      const current = counters.find((m) => m.sampledAt === rate.sampledAt)
      return current && counters.some((previous) => {
        const seconds = (Date.parse(rate.sampledAt) - Date.parse(previous.sampledAt)) / 1000
        const delta = BigInt(current.value) - BigInt(previous.value)
        return seconds > 0 && delta > 0n && Math.abs(Number(delta) / seconds / Number(rate.value) - 1) < 0.01
      })
    })
  }
  await expect.poll(() => verifiedRate('rpc.authority.rate', 'rpc.attempts', 'west')).toMatchObject({
    unit: 'call/second', source: 'meshnode.worker (sampled counter)',
  })
  await expect.poll(() => verifiedRate('replica.egress.rate', 'replica.bytes')).toMatchObject({
    unit: 'byte/second', source: 'meshnode.worker (sampled counter)',
  })
  const rpc = verifiedRate('rpc.authority.rate', 'rpc.attempts', 'west')!
  const replica = verifiedRate('replica.egress.rate', 'replica.bytes')!
  const socketRates = [
    ['service.socket.receive_rate', 'runtime.service.socket.received_bytes', 'west'],
    ['service.socket.send_rate', 'runtime.service.socket.sent_bytes', 'west'],
    ['service.socket.receive_rate', 'runtime.service.socket.received_bytes', 'gateway'],
    ['service.socket.send_rate', 'runtime.service.socket.sent_bytes', 'gateway'],
  ] as const
  for (const [rate, counter, node] of socketRates) {
    await expect.poll(() => verifiedRate(rate, counter, node)).toMatchObject({
      unit: 'byte/second', source: 'net.service_listener (sampled counter)',
    })
  }

  await page.getByLabel('Rank Workers by').selectOption('rpc.authority.rate')
  await expect(table.getByRole('columnheader', { name: 'Authority RPC' })).toHaveAttribute('aria-sort', 'descending')
  const sortedRPC = await table.getByRole('button', { name: /Chart Authority RPC/ }).allTextContents()
  const authorityRates = sortedRPC.map((value) => Number.parseFloat(value.replaceAll(',', '')))
  expect(authorityRates[0]).toBeGreaterThanOrEqual(authorityRates[1])
  await page.getByLabel('Rank Workers by').selectOption('worker.pending.timers')
  await expect(workers.first()).toHaveText('east')
  const pending = table.getByRole('button', { name: 'Chart Pending timers for east' })
  await expect.poll(async () => Number(await pending.textContent())).toBeGreaterThan(0)
  await pending.click()
  await expect(page.getByLabel('Metric', { exact: true })).toHaveValue('worker.pending.timers')
  await expect(page.getByLabel('Runtime event source')).toHaveValue('east')
  await page.getByLabel('Metric', { exact: true }).selectOption('worker.observer.retained')
  const samples = page.getByRole('table', { name: 'Runtime metric samples' })
  const observed = samples.getByRole('row').filter({ has: page.getByRole('cell', { name: 'worker.observer.retained', exact: true }) })
    .filter({ has: page.getByRole('cell', { name: 'west', exact: true }) })
  await expect.poll(async () => Number(await observed.getByRole('cell').nth(2).textContent())).toBeGreaterThan(0)
  await page.getByLabel('Metric', { exact: true }).selectOption('service.socket.send_rate')
  const outbound = samples.getByRole('row').filter({ has: page.getByRole('cell', { name: 'service.socket.send_rate', exact: true }) })
    .filter({ has: page.getByRole('cell', { name: 'gateway', exact: true }) })
  await expect(outbound.getByRole('cell', { name: 'byte/second', exact: true })).toBeVisible()
  const forwarded = await request.post(west + '/v2/command', {
    headers, data: { id: 'cluster-authority-route-proof', command: { Target: id, Kind: 1, Vector: { X: 5, Y: 0 } } },
  })
  expect(forwarded.ok(), await forwarded.text()).toBe(true)
  expect((await forwarded.json()).node).toBe('east')
  await page.getByRole('button', { name: 'Cluster Explorer' }).click()
  const cluster = page.getByRole('region', { name: 'Cluster topology' })
  const confirmedRoutes = cluster.getByRole('list', { name: 'Acknowledged Worker RPCs' })
  await expect(confirmedRoutes.getByText(/west → east · command.forward/)).toBeVisible()
  await testInfo.attach('real-worker-pressure', { body: JSON.stringify({ rpc, replica, frames }), contentType: 'application/json' })
})

test('plots real Cell density and current authority before and after a distributed handoff', async ({ page, request }) => {
  const headers = { Authorization: 'Bearer mesh-example-client-token' }
  const west = 'http://127.0.0.1:8251'
  const east = 'http://127.0.0.1:8252'
  const kind = 'profiler-cell-distribution-proof'
  await page.goto('/#/world')
  await page.getByLabel('Entity type filter').fill(kind)
  await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
  const samples = page.getByRole('table', { name: 'Runtime metric samples' })
  const entityCount = (worker: string) => samples.getByRole('row')
    .filter({ has: page.getByRole('cell', { name: 'worker.real', exact: true }) })
    .filter({ has: page.getByRole('cell', { name: worker, exact: true }) }).getByRole('cell').nth(2)
  const westTotal = entityCount('west')
  const eastTotal = entityCount('east')
  await expect(westTotal).toHaveText(/^[0-9]+$/)
  await expect(eastTotal).toHaveText(/^[0-9]+$/)
  const westBefore = Number(await westTotal.textContent())
  const eastBefore = Number(await eastTotal.textContent())

  const source = await request.post(west + '/v1/spawn', {
    headers, data: { Kind: kind, Position: { X: -9, Y: 0 } },
  })
  expect(source.ok(), await source.text()).toBe(true)
  const target = await request.post(east + '/v1/spawn', {
    headers, data: { Kind: kind, Position: { X: 9, Y: 0 } },
  })
  expect(target.ok(), await target.text()).toBe(true)
  const id = (await source.json()).entity
  await expect(westTotal).toHaveText(String(westBefore + 1))
  await expect(eastTotal).toHaveText(String(eastBefore + 1))
  await page.getByText('Observed Cell distribution', { exact: true }).click()
  const spatial = page.getByRole('figure', { name: 'Spatial Cell density' })
  const authority = page.getByRole('figure', { name: 'Authority Cell distribution' })
  await expect(spatial.getByRole('button', { name: 'west · 1 sampled entities' })).toBeVisible()
  await expect(spatial.getByRole('button', { name: 'east · 1 sampled entities' })).toBeVisible()
  await expect(authority.getByRole('button', { name: 'west · 1 sampled entities' })).toHaveAttribute('title', 'Authority Worker · west')
  await expect(authority.getByRole('button', { name: 'east · 1 sampled entities' })).toHaveAttribute('title', 'Authority Worker · east')

  const moved = await request.post(west + '/v2/command', {
    headers, data: { id: kind + '-move', command: { Target: id, Kind: 1, Vector: { X: 10, Y: 0 } } },
  })
  expect(moved.ok(), await moved.text()).toBe(true)
  expect(await moved.json()).toMatchObject({ node: 'east' })
  await expect(spatial.getByRole('button', { name: 'west · 0 sampled entities' })).toBeVisible()
  await expect(spatial.getByRole('button', { name: 'east · 2 sampled entities' })).toBeVisible()
  await expect(authority.getByRole('button', { name: 'west · 0 sampled entities' })).toBeVisible()
  await expect(authority.getByRole('button', { name: 'east · 2 sampled entities' })).toHaveAttribute('title', 'Authority Worker · east')
  await expect(westTotal).toHaveText(String(westBefore))
  await expect(eastTotal).toHaveText(String(eastBefore + 2))
})

test('ranks actual Worker-owned boundary Ghost strips', async ({ page, request }) => {
  test.skip(process.env.WF_STUDIO_BOUNDARY_GHOST_E2E !== '1', 'Requires the boundary Ghost Mesh fixture configuration.')
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
  const pressure = page.getByRole('table', { name: 'Worker pressure' })
  const west = pressure.getByRole('button', { name: 'Chart Boundary Ghosts for west' })
  const east = pressure.getByRole('button', { name: 'Chart Boundary Ghosts for east' })
  await expect(west).toBeVisible()
  await expect(east).toBeVisible()
  const westBefore = Number(await west.textContent())
  const eastBefore = Number(await east.textContent())
  let replica = ''
  for (let index = 0; index < 3; index++) {
    const res = await request.post('http://127.0.0.1:8252/v1/spawn', {
      headers: { Authorization: 'Bearer mesh-example-client-token' },
      data: { Kind: 'boundary-hotspot', Position: { X: 2 + index, Y: 0 } },
    })
    expect(res.ok(), await res.text()).toBe(true)
    replica = String((await res.json()).entity)
  }
  await expect.poll(async () => Number(await west.textContent())).toBe(westBefore + 3)
  await expect(east).toHaveText(String(eastBefore))
  await page.getByLabel('Rank Workers by').selectOption('ghost.boundary.replicas')
  await expect(pressure.getByRole('rowheader').first()).toHaveText('west')
  await west.click()
  await expect(page.getByLabel('Metric', { exact: true })).toHaveValue('ghost.boundary.replicas')
  await expect(page.getByLabel('Runtime event source')).toHaveValue('west')
  await page.getByLabel('Entity ID', { exact: true }).fill(replica)
  await page.getByRole('button', { name: 'Find', exact: true }).click()
  await expect(page.getByTestId('authority-cell')).toHaveText('east')
  const inventory = page.getByRole('region', { name: 'Worker boundary Ghosts' })
  const sample = inventory.getByRole('button', { name: /^(Inspect|Refresh) boundary replicas$/ })
  const westSource = inventory.getByRole('list', { name: 'Boundary sources' }).getByText(/west · complete/)
  // The Profiler and the per-entity inventory sample independently across Worker refreshes.
  await expect(async () => {
    await sample.click({ timeout: 2000 })
    await expect(inventory.getByText('west / west', { exact: true })).toBeVisible({ timeout: 1000 })
    await expect(westSource).toBeVisible({ timeout: 1000 })
  }).toPass({ timeout: 10_000 })
  await expect(inventory.getByText(/Supplier east \/ east.*epoch/)).toBeVisible()
})

test('restores real Profiler history and filters it by the chosen time window', async ({ page }) => {
  test.setTimeout(60_000)
  await page.goto('/#/world')
  const diagnostics = page.getByRole('navigation', { name: 'Workspaces' })
    .getByRole('link', { name: 'Diagnostics', exact: true })
  const profiler = page.getByRole('navigation', { name: 'Workspace tools' })
    .getByRole('link', { name: 'Profiler', exact: true })
  await diagnostics.click()
  await profiler.click()
  await page.getByLabel('Metric', { exact: true }).selectOption('tick.attempts')
  const firstPlotted = page.getByLabel('Oldest plotted sample')
  await expect(firstPlotted).toBeVisible()
  const original = (await firstPlotted.getAttribute('datetime'))!
  await expect.poll(() => Date.now() - Date.parse(original), {
    timeout: 40_000, intervals: [500],
  }).toBeGreaterThan(31_000)
  await page.getByRole('button', { name: 'Return to World', exact: true }).click()
  await expect(page.getByRole('region', { name: 'World Explorer', exact: true })).toBeVisible()
  await expect(firstPlotted).toHaveCount(0)
  const retained = page.waitForResponse((response) =>
    response.url().includes('historyMetric=tick.attempts') && response.ok())
  await diagnostics.click()
  await profiler.click()
  await page.getByLabel('Metric', { exact: true }).selectOption('tick.attempts')
  const report = await (await retained).json()
  expect(report.history).toEqual(expect.arrayContaining([expect.objectContaining({ name: 'tick.attempts', scope: 'west' })]))
  await page.getByLabel('Time window', { exact: true }).selectOption('120')
  await expect.poll(async () => Date.parse((await firstPlotted.getAttribute('datetime'))!))
    .toBeLessThanOrEqual(Date.parse(original))
  await page.getByLabel('Time window', { exact: true }).selectOption('30')
  await expect.poll(async () => Date.parse((await firstPlotted.getAttribute('datetime'))!))
    .toBeGreaterThan(Date.parse(original))
})

test('shows actual acknowledged same-Cell motion batches', async ({ page, request }) => {
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Event Timeline' }).click()
  await page.getByLabel('Event type', { exact: true }).selectOption('tick.motion.committed')
  await page.getByLabel('Event scope field').selectOption('workerId')
  await page.getByLabel('Event scope filter').fill('west')
  const headers = { Authorization: 'Bearer mesh-example-client-token' }
  for (let index = 0; index < 2; index++) {
    const result = await request.post('http://127.0.0.1:8251/v1/spawn', {
      headers, data: { Kind: 'live-cell-motion', Position: { X: -12, Y: index }, Velocity: { X: -0.1, Y: 0 } },
    })
    expect(result.ok(), await result.text()).toBe(true)
    expect(await result.json()).toMatchObject({ node: 'west', cell: 'west' })
  }
  const summaries = page.locator('details.event').filter({ has: page.getByText('tick.motion.committed', { exact: true }) })
  const latest = summaries.last()
  await expect(latest).toBeVisible()
  await expect(latest.getByText('Runtime', { exact: true })).toBeVisible()
  const capability = await (await request.get('/studio/v1/capabilities')).json()
  const scope = new URLSearchParams({ instance: capability.instanceId, world: capability.worldId, space: capability.spaces[0].id,
    worker: 'west', type: 'tick.motion.committed' })
  await expect.poll(async () => {
    const response = await request.get('/studio/v1/events?' + scope)
    expect(response.ok()).toBe(true)
    const events = (await response.json()).events
    return events.some((event: { eventOrigin: string; workerId: string; cellId: string; payload: { acknowledgedBatches: string; committedRows: string } }) =>
      event.eventOrigin === 'native.runtime' && event.workerId === 'west' && event.cellId === 'west' &&
      event.payload.acknowledgedBatches === '1' && event.payload.committedRows === '2')
  }).toBe(true)
})

test('looks up three distinct durable receipts for the same operation ID', async ({ page, request }) => {
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const caps = await (await request.get('/studio/v1/capabilities')).json()
  expect(caps.queries).toContain('operation-receipt')
  const east = 'http://127.0.0.1:8252'
  const headers = { Authorization: 'Bearer mesh-example-client-token' }
  const created = await request.post(east + '/v1/spawn', {
    headers, data: { Kind: 'receipt-namespace-subject', Position: { X: 10, Y: 0 } },
  })
  expect(created.ok(), await created.text()).toBe(true)
  const id = (await created.json()).entity
  const operationId = 'shared-mesh-receipt'
  const write = (key: string) => ({ Target: id, Kind: 3, Key: key, Component: { Public: true, Data: 'YXBwbGllZA==' } })
  const game = await request.post(east + '/v2/command', { headers, data: { id: operationId, command: write('command') } })
  expect(game.ok(), await game.text()).toBe(true)
  const timer = await request.post(east + '/v2/timer', { headers,
    data: { id: operationId, at: new Date(Date.now() + 60_000).toISOString(), command: write('timer') },
  })
  expect(timer.ok(), await timer.text()).toBe(true)
  const plan = await request.post(east + '/v3/plan', { headers,
    data: { id: operationId, group: 'receipt-lookup', command: write('plan'), timers: [] },
  })
  expect(plan.ok(), await plan.text()).toBe(true)

  await page.getByRole('button', { name: /receipt-namespace-subject/ }).click()
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await inspector.getByText('Command receipt', { exact: true }).click()
  const operation = inspector.getByLabel('Receipt operation')
  const keys: string[] = []
  const query = new URLSearchParams({
    world: caps.worldId, space: caps.spaces[0].id, instance: caps.instanceId, command: operationId,
  })
  for (const kind of ['', 'schedule', 'plan']) {
    await operation.selectOption(kind)
    await inspector.getByLabel(kind ? 'Operation ID' : 'Command ID').fill(operationId)
    const awaited = page.waitForResponse((response) => response.request().method() === 'GET' && response.url().includes('/receipt?'))
    await inspector.getByRole('button', { name: 'Inspect', exact: true }).click()
    const response = await awaited
    expect(response.ok(), await response.text()).toBe(true)
    const receipt = await response.json()
    expect(receipt).toMatchObject({ id: operationId, found: true, outcome: 'applied' })
    if (kind) {
      expect(receipt.event).toMatchObject({
        type: 'business.operation.receipt', operation: kind, operationId,
      })
      expect(receipt.event.commandId).toBeUndefined()
    } else {
      expect(receipt.event).toMatchObject({ type: 'business.command.receipt', commandId: operationId })
    }
    keys.push(receipt.event.eventId)
    await expect(inspector.getByTestId('receipt-event-id')).toHaveText(receipt.event.eventId)
  }
  expect(new Set(keys).size).toBe(3)
  expect(caps.queries).toContain('event-filter-operation')
  await page.getByLabel('Event scope field').selectOption('operationId')
  await page.getByLabel('Event scope filter').fill(operationId)
  const commits = page.locator('details.event').filter({ has: page.getByText('command.committed', { exact: true }) })
  await expect(commits).toHaveCount(2)
  for (const kind of ['schedule', 'plan']) {
    const events = new URLSearchParams({
      world: caps.worldId, space: caps.spaces[0].id, instance: caps.instanceId, worker: 'east',
      entity: id, type: 'command.committed', operation: kind, operationId,
    })
    const report = await request.get('/studio/v1/events?' + events)
    expect(report.ok(), await report.text()).toBe(true)
    const found = (await report.json()).events
    expect(found).toHaveLength(1)
    expect(found[0]).toMatchObject({ operation: kind, operationId, eventOrigin: 'native.runtime' })
    expect(found[0].commandId).toBeUndefined()
  }
  await commits.first().locator('summary').click()
  await expect(commits.first().getByRole('button', { name: 'Inspect trace' })).toBeVisible()
  query.set('operation', 'fire')
  const rejected = await request.get('/studio/v1/entity/' + id + '/receipt?' + query)
  expect(rejected.status()).toBe(400)
})
