import { readFile } from 'node:fs/promises'
import { expect, test } from '@playwright/test'

test('observes an independently hosted custom WorldFabric Profile', async ({ page, request }) => {
  const runtime = 'http://127.0.0.1:8123/management/v1'
  const capabilities = await request.get(runtime + '/capabilities')
  expect(capabilities.ok()).toBe(true)
  const caps = await capabilities.json()
  expect(caps).toMatchObject({ profile: 'beacon', profileVersion: 'v1', worldId: 'beacon-world', mode: 'in-process',
    spaces: [expect.objectContaining({ id: 'observation-field' })],
  })
  const scope = new URLSearchParams({ instance: caps.instanceId, world: caps.worldId, space: caps.spaces[0].id })
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await expect(page.getByRole('button', { name: 'Playground' }).first()).toBeDisabled()
  await expect(page.getByText(/in-process\s*·\s*beacon/)).toBeVisible()
  await page.getByRole('button', { name: /survey-beacon/ }).click()
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await inspector.getByText('Public components', { exact: true }).click()
  await inspector.locator('details.component summary').filter({ hasText: /^signal$/ }).click()
  await expect(inspector.getByText(/transmitting/)).toBeVisible()
  await expect(page.getByTestId('authority-cell')).toHaveText('beacon-cell')

  const scopedDetails = await request.get(runtime + '/entity/1?' + scope)
  expect(scopedDetails.ok()).toBe(true)
  const details = await scopedDetails.json()
  expect(details).toMatchObject({ id: '1', kind: 'survey-beacon', components: { signal: Buffer.from('transmitting').toString('base64') } })
  await page.getByRole('button', { name: 'Event Timeline' }).click()
  await page.getByLabel('Event scope field').selectOption('entityId')
  await page.getByLabel('Event scope filter').fill(details.id)
  const timer = page.locator('details.event').filter({ has: page.getByText('timer.fired', { exact: true }) })
  await expect(timer).toHaveCount(1)
  await timer.locator('summary').click()
  const recorded = JSON.parse((await timer.locator('pre').textContent())!)
  expect(recorded).toMatchObject({ eventOrigin: 'native.runtime', instanceId: caps.instanceId, entityId: details.id,
    stateVersion: details.version, type: 'timer.fired',
  })
  expect(recorded.logicalTick).toBeDefined()

  const gauge = 'profile.beacon.transmitting'
  expect(caps.diagnostics).toContain(gauge)
  const diagnostics = await request.get(runtime + '/diagnostics?' + scope)
  expect(diagnostics.ok()).toBe(true)
  const metrics = await diagnostics.json()
  const sample = metrics.find((metric: { name: string }) => metric.name === gauge)
  expect(sample).toMatchObject({ value: '1', unit: 'beacon', source: 'profile.beacon', scope: caps.spaces[0].id,
    type: 'gauge', instanceId: caps.instanceId })
  expect(Date.parse(sample.sampledAt)).toBeGreaterThanOrEqual(Date.parse(recorded.timestamp))
  await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
  await page.getByLabel('Metric', { exact: true }).selectOption(gauge)
  const row = page.getByRole('table', { name: 'Runtime metric samples' }).getByRole('row', { name: new RegExp(gauge) })
  await expect(row.getByRole('cell', { name: '1', exact: true })).toBeVisible()
  await expect(row.getByRole('cell', { name: 'profile.beacon', exact: true })).toBeVisible()

  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  const replay = page.getByRole('region', { name: 'Observation Replay' })
  await replay.getByRole('button', { name: 'Record viewport' }).click()
  await expect(replay.getByText(/recorded frames/)).toBeVisible()
  await replay.getByRole('button', { name: 'Stop recording' }).click()
  await expect(replay.getByText(/beacon v1/)).toBeVisible()
  const pending = page.waitForEvent('download')
  await replay.getByRole('button', { name: 'Export recording' }).click()
  const path = await (await pending).path()
  expect(path).toBeTruthy()
  const exported = JSON.parse(await readFile(path!, 'utf8'))
  expect(JSON.parse(exported.data)).toMatchObject({
    worldId: caps.worldId, profile: caps.profile, profileVersion: caps.profileVersion, runtimeVersion: caps.engineVersion,
  })
})
