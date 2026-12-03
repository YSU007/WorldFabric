import { expect, test } from '@playwright/test'

test('attaches to a separately running WorldFabric process', async ({ page }) => {
  await page.goto('http://127.0.0.1:8098')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await expect(page.getByRole('button', { name: /rover/ })).toBeVisible()
  await page.getByRole('button', { name: /rover/ }).click()
  await expect(page.getByTestId('authority-cell')).toHaveText('origin')
  await expect(page.getByRole('button', { name: 'Playground' }).first()).toBeDisabled()
  await page.getByRole('button', { name: 'Diagnostics' }).click()
  await expect(page.getByRole('row').filter({ hasText: 'scheduled.commands' })).toBeVisible()
})

test('uses real MMO inputs, observes Cell authority, and resynchronizes a disconnected stream', async ({ page }) => {
  await page.goto('/')
  await expect(page.getByRole('heading', { name: 'No active world' })).toBeVisible()
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const canvas = page.locator('canvas[aria-label="Live world map"]')
  await expect(canvas).toBeVisible()
  const rect = await canvas.boundingBox()
  if (!rect) throw new Error('World map unavailable')
  const scale = Math.min(rect.width / 128, rect.height / 80) * .83
  await page.mouse.click(rect.x + rect.width / 2 - 8 * scale, rect.y + rect.height / 2)
  await expect(page.getByTestId('authority-cell')).toHaveText('west')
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
  await page.getByRole('button', { name: 'Event Timeline' }).click()
  await expect(page.getByText('timer.fired', { exact: true }).last()).toBeVisible()
  await page.getByRole('button', { name: 'Playground' }).last().click()
  await page.getByRole('button', { name: 'Unload', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'No active world' })).toBeVisible()
})

test('runs an isolated Test Lab and records an observation replay', async ({ page }) => {
  await page.goto('/')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByRole('button', { name: 'Test Lab' }).click()
  await page.getByRole('button', { name: 'Run assertions' }).click()
  const lab = page.getByRole('region', { name: 'Test Lab' })
  await expect(lab.getByRole('status')).toHaveText(/Passed/, { timeout: 8000 })
  await expect(lab.getByText('advance authority and Epoch')).toBeVisible()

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
  await request.delete('/studio/v1/scenario', { headers: { Origin: 'http://127.0.0.1:8097' } })
})
