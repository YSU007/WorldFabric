import { expect, test } from '@playwright/test'

test('reports actual retained span expiry in Chromium without classifying an unknown ID', async ({ page, request }) => {
  test.setTimeout(360_000)
  const west = 'http://127.0.0.1:8251'
  const headers = { Authorization: 'Bearer mesh-example-client-token' }
  const created = await request.post(west + '/v1/spawn', {
    headers, data: { Kind: 'retention-observed', Position: { X: -8, Y: 0 } },
  })
  expect(created.ok(), await created.text()).toBe(true)
  const { entity } = await created.json()
  const commandId = 'retention-local-write'
  const moved = await request.post(west + '/v2/command', {
    headers, data: { id: commandId, command: { Target: entity, Kind: 1, Vector: { X: -6, Y: 0 } } },
  })
  expect(moved.ok(), await moved.text()).toBe(true)

  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByLabel('Event scope field').selectOption('commandId')
  await page.getByLabel('Event scope filter').fill(commandId)
  const state = page.locator('details.event').filter({ has: page.getByText('entity.state.changed', { exact: true }) })
  await state.locator('summary').click()
  await state.getByRole('button', { name: 'Inspect trace' }).click()

  const inspector = page.getByRole('region', { name: 'Trace Explorer' })
  const trace = await inspector.getByLabel('Trace search value').inputValue()
  expect(trace).toMatch(/^[0-9a-f]{32}$/)
  const transaction = inspector.locator('details.trace-span').filter({ has: page.getByText('authority.transaction', { exact: true }) }).first()
  await transaction.locator('summary').click()
  await expect(transaction.locator('pre')).toContainText('"startTimeNs"')
  await expect(transaction.locator('pre')).toContainText('"endTimeNs"')
  await expect(transaction.locator('pre')).toContainText('"sourceId": "west"')

  const capabilities = await request.get('/studio/v1/capabilities')
  expect(capabilities.ok()).toBe(true)
  const { instanceId, worldId, spaces } = await capabilities.json()
  const scope = new URLSearchParams({ instance: instanceId, world: worldId, space: spaces[0].id })
  const read = async (id: string) => {
    const response = await request.get('/studio/v1/traces/' + id + '?' + scope)
    expect(response.ok(), await response.text()).toBe(true)
    return await response.json()
  }
  const captured = await read(trace)
  expect(captured.spans.length).toBeGreaterThan(0)
  expect(captured.sources.find((source: { sourceId: string }) => source.sourceId === 'west').retentionSeconds).toBe(300)

  // Leave the Studio page while awaiting the actual retention window.
  await page.goto('about:blank')
  await expect.poll(async () => {
    const report = await read(trace)
    return report.sources.some((source: { sourceId: string; expired?: boolean }) => source.sourceId === 'west' && source.expired)
  }, { timeout: 325_000, intervals: [5000, 10000] }).toBe(true)

  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Trace Explorer' }).click()
  await inspector.getByLabel('Trace search value').fill(trace)
  await inspector.getByRole('button', { name: 'Find trace' }).click()
  await expect(inspector.getByText(/west · Collected · retention expired/)).toBeVisible()
  await expect(inspector.getByText('Known spans expired from retention.')).toBeVisible()
  await expect(inspector.locator('details.trace-span')).toHaveCount(0)

  const unseen = '8016ffe0cc84bdcc026c9bdd783bd115'
  await inspector.getByLabel('Trace search value').fill(unseen)
  await inspector.getByRole('button', { name: 'Find trace' }).click()
  await expect(inspector.getByText('No retained spans for this trace.')).toBeVisible()
  await expect(inspector.getByText(/retention expired/)).toHaveCount(0)
})
