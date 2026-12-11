import { expect, test } from '@playwright/test'

const origin = process.env.WF_STUDIO_WORLD_POPULATION_ORIGIN
test.skip(!origin, 'requires a real multi-Space World with mTLS Management and Studio')

test('shows a complete World population and opens another actual Space', async ({ browser }, testInfo) => {
  const client = await browser.newContext({
    ignoreHTTPSErrors: true,
    locale: 'en-US',
    clientCertificates: [{ origin: origin!, certPath: process.env.WF_STUDIO_WORLD_POPULATION_CERT!,
      keyPath: process.env.WF_STUDIO_WORLD_POPULATION_KEY! }],
  })
  try {
    const page = await client.newPage()
    await page.goto(origin! + '/#/world')
    const count = page.getByTestId('world-population')
    const spaces = page.getByRole('combobox', { name: 'Active space' })
    await expect(spaces).toHaveValue('east')
    await expect(page.getByTestId('status-world-population')).toHaveCount(0)
    await page.getByText('World population', { exact: true }).click()
    await expect(count).toHaveText('1,007')
    await expect(page.getByTestId('status-world-population')).toHaveText('Authorized World total 1,007')
    const population = page.getByLabel('World Space populations')
    await expect(population).toContainText('600')
    await expect(population).toContainText('407')
    await expect(page.getByText('Independent Space samples', { exact: true })).toBeVisible()
    const cellPopulations = page.getByRole('table', { name: 'Runtime Cell populations' })
    await expect(cellPopulations).toBeVisible()
    const headers = cellPopulations.getByRole('columnheader')
    await expect(headers).toHaveText(['Cell', 'Spatial', 'Authority', 'Timers'])
    const firstHeading = await headers.first().evaluate((cell) => {
      const style = getComputedStyle(cell)
      return { padding: parseFloat(style.paddingRight), whiteSpace: style.whiteSpace }
    })
    expect(firstHeading.padding).toBeGreaterThan(0)
    expect(firstHeading.whiteSpace).toBe('nowrap')
    await expect(page.locator('.connection-status')).toHaveText('Live connection', { timeout: 15_000 })
    await page.screenshot({ path: testInfo.outputPath('world-population.png') })
    await population.getByRole('button', { name: 'west', exact: true }).click()
    await expect(spaces).toHaveValue('west')
    await page.getByText('World population', { exact: true }).click()
    await expect(count).toHaveText('1,007')
    await expect(page.getByTestId('status-world-population')).toHaveText('Authorized World total 1,007')
    await expect(page.getByLabel('World Space populations').getByRole('button', { name: 'east', exact: true })).toBeVisible()
  } finally {
    await client.close()
  }
})
