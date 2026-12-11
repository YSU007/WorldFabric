import { expect, test } from '@playwright/test'

const origin = process.env.WF_STUDIO_PRODUCTION_ORIGIN
test.skip(!origin, 'requires two real durable Spaces and an authenticated Production Studio')

test('shows authorized durable Space counts and switches the Runtime scope from the World overview', async ({ browser }, info) => {
  const connect = (role: '' | 'LIMITED_') => browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin: origin!, certPath: process.env[`WF_STUDIO_WORLD_ROSTER_${role}CERT`]!,
      keyPath: process.env[`WF_STUDIO_WORLD_ROSTER_${role}KEY`]! }],
  })
  const granted = await connect('')
  const restricted = await connect('LIMITED_')
  try {
    const page = await granted.newPage()
    await page.goto(origin! + '/#/world')
    const selector = page.getByRole('combobox', { name: 'Management connection' })
    await expect(selector).toHaveValue('surface', { timeout: 15_000 })
    const explorer = page.getByRole('region', { name: 'World Explorer' })
    await explorer.getByText('World population', { exact: true }).click()
    await expect(explorer.getByTestId('world-population')).toHaveText('3')
    await expect(page.getByTestId('status-world-population')).toHaveText('Authorized World total 3')
    const populations = explorer.getByRole('definition', { name: 'World Space populations' }).or(explorer.locator('dl[aria-label="World Space populations"]'))
    await expect(populations).toContainText('surface')
    await page.screenshot({ path: info.outputPath('authorized-durable-world-population.png') })
    await explorer.getByRole('button', { name: 'caverns', exact: true }).click()
    await expect(selector).toHaveValue('caverns')
    await expect(page.getByLabel('Active space')).toHaveValue('caverns')
    const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
    await inspector.getByLabel('Entity ID', { exact: true }).fill(process.env.WF_STUDIO_WORLD_ROSTER_ENTITY!)
    await inspector.getByRole('button', { name: 'Find', exact: true }).click()
    await expect(inspector.getByRole('group', { name: 'Selected entity details' })).toContainText('cavern-landmark')
    await page.screenshot({ path: info.outputPath('durable-caverns-scope.png') })

    const limitedPage = await restricted.newPage()
    await limitedPage.goto(origin! + '/#/world')
    await expect(limitedPage.getByLabel('Management connection').getByRole('option', { name: 'caverns' })).toHaveCount(0)
    const limitedExplorer = limitedPage.getByRole('region', { name: 'World Explorer' })
    await limitedExplorer.getByText('World population', { exact: true }).click()
    await expect(limitedExplorer.getByTestId('world-population')).toHaveText('1')
    await expect(limitedPage.getByTestId('status-world-population')).toHaveText('Authorized World total 1')
    await expect(limitedExplorer.getByRole('button', { name: 'caverns' })).toHaveCount(0)
  } finally {
    await granted.close()
    await restricted.close()
  }
})
