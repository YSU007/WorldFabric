import { writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { expect, test } from '@playwright/test'

test('reports cross-Worker clock skew after a real durable handoff', async ({ page, request }) => {
  const west = process.env.WF_STUDIO_TRACE_CLOCK_WEST!
  const artifacts = process.env.WF_STUDIO_TRACE_CLOCK_ARTIFACTS!
  const headers = { Authorization: 'Bearer mesh-example-client-token' }

  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection', { exact: true })).toBeVisible()
  const capabilities = await (await request.get('/studio/v1/capabilities')).json()
  const scope = new URLSearchParams({
    instance: capabilities.instanceId, world: capabilities.worldId, space: capabilities.spaces[0].id,
  })
  const spawned = await request.post(west + '/v1/spawn', {
    headers, data: { Kind: 'clock-skew-witness', Position: { X: -8, Y: 0 } },
  })
  await expect(spawned).toBeOK()
  const entity = await spawned.json()
  const command = 'chromium-clock-skew-' + Date.now()
  const moved = await request.post(west + '/v2/command', {
    headers, data: { id: command, command: { Target: entity.entity, Kind: 1, Vector: { X: 8, Y: 0 } } },
  })
  await expect(moved).toBeOK()
  const authority = await moved.json()
  expect(authority).toMatchObject({ entity: entity.entity, node: 'east', epoch: entity.epoch + 1 })

  const byCommand = new URLSearchParams(scope)
  byCommand.set('worker', 'west')
  byCommand.set('command', command)
  const eventPage = await request.get('/studio/v1/events?' + byCommand)
  await expect(eventPage).toBeOK()
  const { events } = await eventPage.json()
  const witness = events.find((event: { type: string; traceId?: string }) => event.type === 'authority.handoff.stage' && event.traceId)
  const traceId: string = witness.traceId
  const traceReply = await request.get('/studio/v1/traces/' + traceId + '?' + scope)
  await expect(traceReply).toBeOK()
  const report = await traceReply.json()
  expect(report.traceId).toBe(traceId)
  expect(report.analysis.limitations).toContain('clock-skew-possible')

  const spans = report.spans as { spanId: string; parentSpanId?: string; sourceId: string; startTimeNs: string; name: string }[]
  const indexed = new Map(spans.map((span) => [span.spanId, span]))
  const ready = spans.find((span) => span.sourceId === 'east' && span.name === 'POST /internal/v2/ready')
  expect(ready).toBeDefined()
  const parent = indexed.get(ready!.parentSpanId!)
  expect(parent?.sourceId).toBe('west')
  const inversion = BigInt(parent!.startTimeNs) - BigInt(ready!.startTimeNs)
  expect(inversion).toBeGreaterThan(0n)

  await page.getByRole('button', { name: 'Trace Explorer' }).click()
  const inspector = page.getByRole('region', { name: 'Trace Explorer' })
  await inspector.getByLabel('Trace search value').fill(traceId)
  await inspector.getByRole('button', { name: 'Find trace' }).click()
  await expect(inspector.getByText('Cross-node timestamps suggest possible clock skew or asynchronous work.', { exact: true })).toBeVisible()
  await expect(inspector.getByText('A child timestamp falls outside its parent interval.', { exact: true })).toBeVisible()
  await expect(inspector.locator('summary').filter({ hasText: /POST \/internal\/v2\/ready/ }).filter({
    has: page.getByText('east', { exact: true }),
  })).toBeVisible()
  await writeFile(join(artifacts, 'clock-trace.json'), JSON.stringify({
    authority, event: witness, inversionNs: inversion.toString(), report,
  }, null, 2))
  await page.screenshot({ path: join(artifacts, 'clock-trace-chromium.png'), fullPage: true })
})
