import { writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { expect, test } from '@playwright/test'

test('resumes real Mesh events and rebuilds the viewport after one Worker restarts', async ({ page, request }) => {
  test.setTimeout(75_000)
  const fixture = process.env.WF_STUDIO_WORKER_RECOVERY_FIXTURE!
  const west = process.env.WF_STUDIO_WORKER_RECOVERY_WEST!
  const east = process.env.WF_STUDIO_WORKER_RECOVERY_EAST!
  const headers = { Authorization: 'Bearer ' + process.env.WF_STUDIO_WORKER_RECOVERY_CLIENT_TOKEN }
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible({ timeout: 15_000 })
  const created = await request.post(west + '/v1/spawn', {
    headers, data: { Kind: 'browser-recovery-entity', Position: { X: -8, Y: 0 } },
  })
  expect(created.ok(), await created.text()).toBe(true)
  const { entity, epoch } = await created.json()
  const item = page.getByRole('button', { name: /browser-recovery-entity/ })
  await item.click()
  await expect(page.getByTestId('authority-epoch')).toHaveText(String(epoch))
  await page.getByLabel('Event scope field').selectOption('entityId')
  await page.getByLabel('Event scope filter').fill(String(entity))
  const row = (type: string) => page.locator('details.event > summary').getByText(type, { exact: true })
  await expect(row('entity.created')).toBeVisible()
  const scopeResponse = await request.get('/studio/v1/capabilities')
  const { instanceId, worldId, spaces } = await scopeResponse.json()
  const scope = new URLSearchParams({ instance: instanceId, world: worldId, space: spaces[0].id })
  const walker = await request.post(west + '/v1/spawn', {
    headers, data: { Kind: 'cross-node-trace', Position: { X: -7, Y: 0 } },
  })
  expect(walker.ok(), await walker.text()).toBe(true)
  await page.getByRole('button', { name: 'Cluster Explorer' }).click()
  const distribution = page.getByRole('table', { name: 'Authority distribution' })
  const westCount = distribution.getByRole('row', { name: /^west\b/ }).getByRole('cell').first()
  const eastCount = distribution.getByRole('row', { name: /^east\b/ }).getByRole('cell').first()
  await expect(westCount).toHaveText('2')
  await expect(eastCount).toHaveText('0')
  const crossing = 'cross-before-browser-recovery'
  const crossed = await request.post(west + '/v2/command', {
    headers, data: { id: crossing, command: { Target: (await walker.json()).entity, Kind: 1, Vector: { X: 7, Y: 0 } } },
  })
  expect(crossed.ok(), await crossed.text()).toBe(true)
  await expect(westCount).toHaveText('1')
  await expect(eastCount).toHaveText('1')
  const another = await request.post(west + '/v1/spawn', {
    headers, data: { Kind: 'other-recovered-entity', Position: { X: -5, Y: 0 } },
  })
  expect(another.ok(), await another.text()).toBe(true)
  const { entity: otherEntity } = await another.json()
  await page.getByRole('button', { name: 'Event Timeline' }).click()
  await page.getByLabel('Event scope field').selectOption('entityId')
  await page.getByLabel('Event scope filter').fill(String(entity))
  await expect(row('entity.created')).toBeVisible()
  const query = new URLSearchParams(scope)
  query.set('worker', 'west')
  query.set('command', crossing)
  const captured = await request.get('/studio/v1/events?' + query)
  expect(captured.ok()).toBe(true)
  const stage = (await captured.json()).events.find((event: { type: string; traceId?: string }) =>
    event.type === 'authority.handoff.stage' && event.traceId)
  expect(stage.traceId).toMatch(/^[0-9a-f]{32}$/)

  const completeTrace = await request.get('/studio/v1/traces/' + stage.traceId + '?' + scope)
  expect(completeTrace.ok(), await completeTrace.text()).toBe(true)
  const allSpans = (await completeTrace.json()).spans
  const timeout = allSpans.find((span: { name: string; kind: number; sourceId: string; transportError?: string }) =>
    span.name === 'POST' && span.kind === 3 && span.sourceId === 'west' && span.transportError === 'timeout')
  expect(timeout).toBeDefined()
  expect(timeout.error).toBe(true)
  expect(timeout.httpStatus).toBeUndefined()
  expect(allSpans).toContainEqual(expect.objectContaining({
    name: 'POST /internal/v2/ready', sourceId: 'east', parentSpanId: timeout.spanId, httpStatus: 200,
  }))
  await page.getByRole('button', { name: 'Trace Explorer' }).click()
  const traceView = page.getByRole('region', { name: 'Trace Explorer' })
  await traceView.getByLabel('Trace search value').fill(stage.traceId)
  await traceView.getByRole('button', { name: 'Find trace' }).click()
  await expect(traceView.getByRole('img', { name: 'Transport timeout' })).toBeVisible()
  await page.getByRole('button', { name: 'Event Timeline' }).click()
  await page.getByLabel('Event scope field').selectOption('entityId')

  await writeFile(join(fixture, 'cursor-seeded'), '')
  await expect(page.getByText('Event source unavailable: west', { exact: true })).toBeVisible()
  const liveEast = await request.post(east + '/v1/spawn', {
    headers, data: { Kind: 'surviving-east', Position: { X: 8, Y: 0 } },
  })
  expect(liveEast.ok(), await liveEast.text()).toBe(true)
  await page.getByLabel('Event scope filter').fill(String((await liveEast.json()).entity))
  await expect(row('entity.created')).toBeVisible()
  await expect(page.getByText('Event source unavailable: west', { exact: true })).toBeVisible()
  const wrongWorld = new URLSearchParams(scope)
  wrongWorld.set('worker', 'east')
  wrongWorld.set('world', 'unregistered-world')
  expect((await request.get('/studio/v1/events?' + wrongWorld)).status()).toBe(404)

  await page.getByRole('button', { name: 'Trace Explorer' }).click()
  const inspector = page.getByRole('region', { name: 'Trace Explorer' })
  await inspector.getByLabel('Trace search value').fill(stage.traceId)
  await inspector.getByRole('button', { name: 'Find trace' }).click()
  await expect(inspector.getByText('west · Unavailable', { exact: true })).toBeVisible()
  await expect(inspector.getByText(/^east · Collected(?: ·|$)/)).toBeVisible()
  const eastSpan = inspector.locator('details.trace-span').filter({ has: page.getByText('east', { exact: true }) }).first()
  await eastSpan.locator('summary').click()
  await expect(eastSpan.locator('pre')).toContainText('"sourceId": "east"')

  await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
  await expect(page.getByText('Worker metrics unavailable: west', { exact: true })).toBeVisible()
  await expect(page.getByText('World observation is disconnected.', { exact: true })).toBeVisible()
  const samples = page.getByRole('table', { name: 'Runtime metric samples' })
  await expect(samples.getByRole('row').filter({
    has: page.getByRole('cell', { name: 'tick.attempts', exact: true }),
  }).getByRole('cell', { name: 'east', exact: true })).toBeVisible()
  await expect(samples.getByRole('cell', { name: 'west', exact: true })).toHaveCount(0)
  const metricReply = await request.get('/studio/v1/diagnostics/report?' + scope)
  expect(metricReply.ok(), await metricReply.text()).toBe(true)
  const report = await metricReply.json()
  expect(report.missingWorkers).toEqual(['west'])
  const inventory = report.metrics.find((metric: { name: string }) => metric.name === 'worker.real')
  expect(inventory).toMatchObject({ scope: 'east', source: 'meshnode.worker' })
  expect(inventory.instanceId).toMatch(/^[a-f0-9]{32}$/)
  expect(report.metrics.some((metric: { scope: string }) => metric.scope === 'west')).toBe(false)
  expect((await request.get('/studio/v1/diagnostics/report?' + wrongWorld)).status()).toBe(404)
  await page.getByRole('button', { name: 'Inspect node west' }).click()
  const topology = page.getByRole('region', { name: 'Cluster topology' })
  const unreachable = topology.getByRole('article', { name: 'Worker west' })
  await expect(unreachable).toHaveAttribute('aria-current', 'true')
  await expect(unreachable.getByText('Unreachable', { exact: true })).toBeVisible()
  await expect(topology.getByRole('article', { name: 'Worker east' }).getByText('Ready', { exact: true })).toBeVisible()
  await expect(topology.getByRole('article', { name: 'Gateway gateway' })
    .getByText('Mesh ingress reachable 1/2', { exact: true })).toBeVisible()
  await unreachable.getByRole('button', { name: 'Events', exact: true }).click()
  await expect(page.getByText('Event source unavailable: west', { exact: true })).toBeVisible()
  const recovery = page.waitForResponse(async (response) => {
    const url = new URL(response.url())
    if (url.pathname !== '/studio/v1/events' || url.searchParams.get('worker') !== 'west' ||
      !url.searchParams.get('generation') || !response.ok()) return false
    const body = await response.json()
    return body.gap?.includes('generation_changed') === true
  })
  await writeFile(join(fixture, 'outage-observed'), '')
  const response = await recovery
  const previous = new URL(response.url()).searchParams.get('generation')
  expect(previous).toMatch(/^[a-f0-9]{32}$/)
  expect((await response.json()).next.generation).not.toBe(previous)
  const retired = new URLSearchParams(scope)
  retired.set('worker', 'east')
  expect((await request.get('/studio/v1/events?' + retired)).status()).toBe(404)
  await expect(page.getByText(/Event history gap: .*west · generation changed/)).toBeVisible()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await item.click()
  await expect(page.getByTestId('authority-epoch')).toHaveText(String(Number(epoch) + 1))
  await page.getByLabel('Event scope field').selectOption('entityId')
  await page.getByLabel('Event scope filter').fill(String(entity))
  await expect(row('authority.persistence.recovered')).toBeVisible()
  await expect(row('entity.created')).toHaveCount(0)
  await page.getByLabel('Event scope field').selectOption('workerId')
  await page.getByLabel('Event scope filter').fill('west')
  await expect(row('authority.persistence.recovered')).toHaveCount(2)
  await expect(row('worker.recovered')).toHaveCount(1)
  const recoveryRow = page.locator('details.event').filter({ has: page.getByText('worker.recovered', { exact: true }) })
  await recoveryRow.locator('summary').click()
  const workerRecovery = JSON.parse((await recoveryRow.locator('pre').textContent())!)
  expect(workerRecovery).toMatchObject({
    eventOrigin: 'native.runtime', sourceId: 'west', sourceGeneration: (await response.json()).next.generation,
    payload: { reason: 'first_entity_reattached' },
  })
  expect([String(entity), String(otherEntity)]).toContain(workerRecovery.entityId)
  const recoveredCapabilities = await request.get('/studio/v1/capabilities')
  expect(recoveredCapabilities.ok()).toBe(true)
  const persisted = new URLSearchParams(scope)
  persisted.set('instance', (await recoveredCapabilities.json()).instanceId)
  persisted.set('worker', 'west')
  persisted.set('entity', workerRecovery.entityId)
  persisted.set('type', 'authority.persistence.recovered')
  const persistedReply = await request.get('/studio/v1/events?' + persisted)
  expect(persistedReply.ok(), await persistedReply.text()).toBe(true)
  expect((await persistedReply.json()).events).toContainEqual(expect.objectContaining({
    epoch: workerRecovery.epoch, traceId: workerRecovery.traceId,
    payload: expect.objectContaining({ revision: workerRecovery.payload.revision }),
  }))

  const commandId = 'movement-after-browser-recovery'
  const moved = await request.post(west + '/v2/command', {
    headers, data: { id: commandId, command: { Target: entity, Kind: 1, Vector: { X: -6, Y: 0 } } },
  })
  expect(moved.ok(), await moved.text()).toBe(true)
  await page.getByLabel('Event scope field').selectOption('commandId')
  await page.getByLabel('Event scope filter').fill(commandId)
  await expect(row('entity.state.changed')).toBeVisible()
  await expect(page.getByTestId('entity-position')).toHaveText('-6.00, 0.00')

  await page.getByRole('button', { name: 'Cluster Explorer' }).click()
  const gateway = topology.getByRole('article', { name: 'Gateway gateway' })
  const coordinator = topology.getByRole('article', { name: 'Coordinator coordinator' })
  await expect(gateway.getByText('Connected', { exact: true })).toBeVisible()
  await expect(gateway.getByText('Mesh ingress reachable 2/2', { exact: true })).toBeVisible()
  await expect(coordinator.getByText('Connected', { exact: true })).toBeVisible()
  const topologyScope = new URLSearchParams(scope)
  topologyScope.set('instance', persisted.get('instance')!)
  const readNodeIDs = async () => {
    const reply = await request.get('/studio/v1/topology?' + topologyScope)
    expect(reply.ok(), await reply.text()).toBe(true)
    const report = await reply.json()
    return Object.fromEntries(report.nodes.map((node: { id: string; instanceId?: string }) => [node.id, node.instanceId]))
  }
  const westRecovery = topology.getByRole('article', { name: 'Worker west' }).getByText(/Durable authority reattached/)
  await expect(westRecovery).toBeVisible()
  expect(Date.parse((await westRecovery.locator('time').getAttribute('datetime'))!)).toBe(Date.parse(workerRecovery.timestamp))
  const originalNodes = await readNodeIDs()
  expect(originalNodes.gateway).toBeTruthy()
  expect(originalNodes.coordinator).toBeTruthy()
  await writeFile(join(fixture, 'dependents-ready'), '')
  for (const node of [gateway, coordinator]) {
    await expect(node.getByText('Unreachable', { exact: true })).toBeVisible()
    await expect(node.getByText(/Last seen/)).toBeVisible()
  }
  await expect(topology.getByRole('article', { name: 'Worker east' }).getByText('Ready', { exact: true })).toBeVisible()
  await expect(topology.getByRole('article', { name: 'Worker west' }).getByText('Ready', { exact: true })).toBeVisible()
  await writeFile(join(fixture, 'dependents-down'), '')
  await expect(gateway.getByText('Connected', { exact: true })).toBeVisible()
  await expect(coordinator.getByText('Connected', { exact: true })).toBeVisible()
  await expect(gateway.getByText(/Management reconnected/)).toBeVisible()
  await expect(coordinator.getByText(/Management reconnected/)).toBeVisible()
  const recoveredNodes = await readNodeIDs()
  expect(recoveredNodes.gateway).not.toBe(originalNodes.gateway)
  expect(recoveredNodes.coordinator).not.toBe(originalNodes.coordinator)
})
