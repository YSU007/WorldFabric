import { writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { expect, test, type Page } from '@playwright/test'
import { nextSnapshot } from './management-stream'

test('switches safely between matching Worlds in two real durable clusters', async ({ browser }) => {
  test.setTimeout(45_000)
  const origin = process.env.WF_STUDIO_PRODUCTION_ORIGIN!
  const fixture = process.env.WF_STUDIO_MULTI_CLUSTER_FIXTURE!
  const entityId = process.env.WF_STUDIO_CLUSTER_ENTITY!
  const client = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_CONTROL_CERT!, keyPath: process.env.WF_STUDIO_CONTROL_KEY! }],
  })
  const page = await client.newPage()
  const alphaStream = nextSnapshot(page, 'alpha')
  await page.goto(origin + '/#/world')
  const alpha = await alphaStream
  expect(alpha.snapshot.entities).toEqual(expect.arrayContaining([
    expect.objectContaining({ id: entityId, position: { X: -8, Y: 0 }, authorityWorker: 'west' }),
    expect.objectContaining({ position: { X: 8, Y: 0 }, authorityWorker: 'east' }),
  ]))

  async function expectScope(page: Page, world: string, instance: string) {
    await page.getByRole('button', { name: /World Administration$/ }).click()
    const administration = page.getByRole('region', { name: 'World Administration' })
    await expect(administration.getByText(world, { exact: true })).toBeVisible()
    await expect(administration.getByText(instance, { exact: true })).toBeVisible()
  }
  await expectScope(page, alpha.snapshot.worldId, alpha.snapshot.instanceId)

  await page.getByRole('button', { name: 'Trace Explorer' }).click()
  const trace = page.getByRole('region', { name: 'Trace Explorer' })
  await trace.getByRole('combobox', { name: 'Search traces by' }).selectOption('command')
  await trace.getByRole('textbox', { name: 'Trace search value' }).fill('alpha-trace-authorization')
  const find = trace.getByRole('button', { name: 'Find trace' })
  const matches = trace.getByRole('region', { name: 'Matching trace IDs' })
  await find.click()
  const traceId = process.env.WF_STUDIO_CLUSTER_TRACE!
  expect(traceId).toMatch(/^[0-9a-f]{32}$/)
  await expect(matches.getByRole('button', { name: traceId, exact: true })).toBeVisible()

  const related = (url: URL) => url.pathname === '/studio/v1/traces/associations' && url.searchParams.get('command') === 'alpha-trace-authorization'
  await page.route(related, (route) => {
    const url = new URL(route.request().url())
    url.searchParams.set('world', 'ungranted-trace-world')
    return route.continue({ url: url.toString() })
  })
  const denied = page.waitForResponse((response) => related(new URL(response.url())) && response.status() === 403)
  await find.click()
  expect(await (await denied).json()).toMatchObject({ code: 'permission_denied' })
  await expect(trace.getByRole('alert')).toContainText('Related event access denied:')
  await expect(matches).toHaveCount(0)
  await expect(trace.getByText('No linked trace IDs', { exact: false })).toHaveCount(0)

  await page.unroute(related)
  await trace.getByRole('textbox', { name: 'Trace search value' }).fill('not-a-committed-command')
  await find.click()
  await expect(matches.getByText('No linked trace IDs', { exact: false })).toBeVisible()
  await expect(trace.getByRole('alert')).toHaveCount(0)

  await trace.getByRole('textbox', { name: 'Trace search value' }).fill('alpha-trace-authorization')
  await find.click()
  await expect(matches.getByRole('button', { name: traceId, exact: true })).toBeVisible()
  await expect(trace.getByRole('alert')).toHaveCount(0)
  await matches.getByRole('button', { name: traceId, exact: true }).click()
  await expect(trace.getByRole('button', { name: 'Find related events' })).toBeVisible()

  const selector = page.getByRole('combobox', { name: 'Management connection' })
  const betaStream = nextSnapshot(page, 'beta')
  await selector.selectOption('beta')
  const beta = await betaStream
  expect(beta.snapshot.worldId).toBe(alpha.snapshot.worldId)
  expect(beta.snapshot.instanceId).not.toBe(alpha.snapshot.instanceId)
  expect(beta.snapshot.entities).toEqual(expect.arrayContaining([
    expect.objectContaining({ id: entityId, position: { X: -4, Y: 0 }, authorityWorker: 'west' }),
    expect.objectContaining({ position: { X: 4, Y: 0 }, authorityWorker: 'east' }),
  ]))
  await expect(page.getByText('Synchronized', { exact: true })).toBeVisible()
  await expectScope(page, beta.snapshot.worldId, beta.snapshot.instanceId)
  await expect(page.getByRole('region', { name: 'World Administration' })
    .getByText(alpha.snapshot.instanceId, { exact: true })).toHaveCount(0)

  const altered = new URLSearchParams(beta.url.searchParams)
  altered.set('instance', alpha.snapshot.instanceId)
  expect((await client.request.get(origin + '/studio/v1/entity/' + entityId + '?' + altered)).status()).toBe(404)
  expect((await client.request.get(origin + '/studio/v1/capabilities?connection=mixed')).status()).toBe(503)

  const alphaPage = await client.newPage()
  const alphaAgain = nextSnapshot(alphaPage, 'alpha')
  await alphaPage.goto(origin + '/#/world')
  const previous = await alphaAgain
  const original = previous.snapshot.entities.find(({ id }: { id: string }) => id === entityId)
  expect(original.epoch).toBe('1')
  const retiredScope = origin + '/studio/v1/entity/' + entityId + '?' + previous.url.searchParams
  await expect(alphaPage.getByRole('status').getByText('Live connection')).toBeVisible()
  await writeFile(join(fixture, 'production-alpha-live'), '')

  const resumedStream = nextSnapshot(alphaPage, 'alpha', previous.snapshot.instanceId)
  await expect(alphaPage.getByRole('status').getByText('Disconnected')).toBeVisible()
  expect((await client.request.get(retiredScope)).status()).toBe(503)
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const betaScope = origin + '/studio/v1/entity/' + entityId + '?' + beta.url.searchParams
  const stillBeta = await client.request.get(betaScope)
  await expect(stillBeta).toBeOK()
  expect(await stillBeta.json()).toMatchObject({ position: { X: -4, Y: 0 }, epoch: '1' })
  await writeFile(join(fixture, 'production-alpha-unavailable'), '')

  const resumed = await resumedStream
  expect(resumed.snapshot.instanceId).not.toBe(previous.snapshot.instanceId)
  expect(resumed.snapshot.entities).toContainEqual(expect.objectContaining({
    id: entityId, position: { X: -8, Y: 0 }, authorityWorker: 'west', epoch: '2',
  }))
  expect((await client.request.get(retiredScope)).status()).toBe(404)
  await expect(alphaPage.getByRole('status').getByText('Live connection')).toBeVisible()
  await expectScope(alphaPage, resumed.snapshot.worldId, resumed.snapshot.instanceId)
  await expect(alphaPage.getByRole('region', { name: 'World Administration' })
    .getByText(previous.snapshot.instanceId, { exact: true })).toHaveCount(0)
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await client.close()
})
