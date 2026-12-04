import { expect, test } from '@playwright/test'

test('links native regional Ghost events by the actual replica hold', async ({ page }) => {
  await page.goto('/')
  await expect(page.getByText('Live connection', { exact: true })).toBeVisible()
  await page.getByRole('button', { name: 'Event Timeline' }).click()
  await page.getByLabel('Event scope field').selectOption('entityId')
  await page.getByLabel('Event scope filter').fill(process.env.WF_STUDIO_REGIONAL_REPLICA_ENTITY!)
  await page.getByLabel('Event type').selectOption('ghost.updated')
  const changed = page.locator('details.event')
  await expect(changed).toHaveCount(1)
  await expect(changed.getByText('Runtime', { exact: true })).toBeVisible()
  await changed.locator('summary').click()
  const ref = process.env.WF_STUDIO_REGIONAL_REPLICA_REF!
  await expect(changed.getByText(ref, { exact: true })).toBeVisible()
  await expect(changed.locator('pre')).toContainText('"supplierWorker": "east"')
  await changed.getByRole('button', { name: 'Related replica events' }).click()
  await expect(page.getByLabel('Event scope field')).toHaveValue('replicaRef')
  await expect(page.getByLabel('Event scope filter')).toHaveValue(ref)
  await expect(page.locator('details.event')).toHaveCount(3)
  for (const phase of ['ghost.created', 'ghost.updated', 'ghost.removed']) {
    const row = page.locator('details.event').filter({ has: page.getByText(phase, { exact: true }) })
    await expect(row.getByText('Runtime', { exact: true })).toBeVisible()
  }
})
