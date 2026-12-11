import { writeFile } from 'node:fs/promises'
import { expect, test } from '@playwright/test'

test('links native regional Ghost events by the actual replica hold', async ({ page }) => {
  await page.goto('/#/world')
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

test("shows the actual player's attributed boundary Ghost", async ({ page }, info) => {
  const player = process.env.WF_STUDIO_REGIONAL_REPLICA_PLAYER
  test.skip(!player, 'Requires the isolated live Gateway attribution fixture.')
  await page.goto('/#/world')
  await expect(page.getByText('Live connection', { exact: true })).toBeVisible()
  await page.getByLabel('Entity ID', { exact: true }).fill(player!)
  const sample = page.waitForResponse((response) => {
    const url = new URL(response.url())
    return response.ok() && url.pathname === '/studio/v1/observers/player' && url.searchParams.get('entity') === player
  })
  await page.getByRole('button', { name: 'Find', exact: true }).click()
  const actual = await (await sample).json()
  const replica = process.env.WF_STUDIO_REGIONAL_REPLICA_ENTITY
  expect(actual.membership.visible).toContain(replica)
  expect(actual.membership.workerRead.boundaryCandidates).toBe(1)
  expect(actual.membership.workerRead.workerId).toBe('west')
  expect(actual.membership.workerRead.replicaResponseBytes).toBe('0')
  const bytes = page.getByTestId('player-observer-foreground-replica-bytes')
  await expect(bytes).toHaveText('0 bytes')
  await bytes.scrollIntoViewIfNeeded()
  const observationWorker = page.getByTestId('player-observer-worker')
  await expect(observationWorker).toHaveText(actual.membership.workerRead.workerId)
  await observationWorker.scrollIntoViewIfNeeded()
  await expect(observationWorker).toBeInViewport()
  await page.screenshot({ path: info.outputPath('player-observer-worker.png') })
  await writeFile(info.outputPath('player-observer-worker.json'), JSON.stringify({
    observer: player, workerRead: actual.membership.workerRead, visible: actual.membership.visible,
  }, null, 2) + '\n')
  expect(actual.membership.workerRead.boundaryMembers).toEqual([replica])
  await expect(page.getByTestId('player-observer-boundary-members')).toHaveText('1')
  const canvas = page.getByLabel('Live world map')
  await expect(canvas).toHaveAttribute('data-boundary-ghost-members', '1')
  await expect(page.getByText('□ Visible via boundary Ghost', { exact: false })).toBeVisible()
  const layer = page.getByRole('checkbox', { name: 'Ghost replicas', exact: true })
  await layer.uncheck()
  await expect(canvas).not.toHaveAttribute('data-boundary-ghost-members', /./)
  await layer.check()
  await expect(canvas).toHaveAttribute('data-boundary-ghost-members', '1')
  await page.screenshot({ path: info.outputPath('boundary-attributed-members.png') })
  const density = page.getByRole('button', { name: 'Ghost density', exact: true })
  await density.click()
  const strips = page.getByRole('complementary', { name: 'Boundary Ghost density' })
  await expect(strips.getByText('west ← east / east · 1 replica', { exact: true })).toBeVisible({ timeout: 12_000 })
  await expect(canvas).toHaveAttribute('data-ghost-density-regions', /^[1-9]\d*$/)
  await page.screenshot({ path: info.outputPath('boundary-ghost-density.png') })
  await density.click()
  await expect(strips).toHaveCount(0)
  await expect(canvas).not.toHaveAttribute('data-ghost-density-regions', /./)
})

test('compares actual Player Observer replica read costs', async ({ page }, info) => {
  const player = process.env.WF_STUDIO_REGIONAL_REPLICA_PLAYER
  const secondPlayer = process.env.WF_STUDIO_REGIONAL_REPLICA_COMPARE
  test.skip(!player || !secondPlayer || secondPlayer === '0', 'Requires two real retained Gateway Player Observers.')
  await page.goto('/#/world')
  await expect(page.getByText('Live connection', { exact: true })).toBeVisible()
  const canvas = page.getByLabel('Live world map')
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  const endpoint = 'boundary-gateway'
  await inspector.getByLabel('Entity ID', { exact: true }).fill(player!)
  await inspector.getByRole('button', { name: 'Find', exact: true }).click()
  await inspector.getByText('Compare Observers', { exact: true }).click()
  await inspector.getByRole('button', { name: `Add Player #${player} · ${endpoint}`, exact: true }).click()
  await inspector.getByLabel('Entity ID', { exact: true }).fill(secondPlayer!)
  await inspector.getByRole('button', { name: 'Find', exact: true }).click()
  await inspector.getByRole('button', { name: `Add Player #${secondPlayer} · ${endpoint}`, exact: true }).click()
  const compareResponse = (entity: string) => page.waitForResponse((response) => {
    const url = new URL(response.url())
    return response.ok() && url.pathname === '/studio/v1/observers/player' && url.searchParams.get('entity') === entity
  }).then((response) => response.json())
  const compared = Promise.all([compareResponse(player!), compareResponse(secondPlayer!)])
  await inspector.getByRole('button', { name: 'Compare samples', exact: true }).click()
  const reports = await compared
  const anchored = await Promise.all([player!, secondPlayer!].map(async (entity, i) => {
    const row = inspector.getByRole('region', { name: `Compared Player Observer ${entity} from ${endpoint}`, exact: true })
    const bodyBytes = reports[i].membership.workerRead.replicaResponseBytes
    await expect(row.getByText('Foreground replica responses', { exact: true }).locator('xpath=following-sibling::dd[1]')).toHaveText(bodyBytes + ' bytes')
    const visibleGhosts = reports[i].membership.workerRead.boundaryMembers.length
    await expect(row.getByText('Visible via boundary Ghost', { exact: true }).locator('xpath=following-sibling::dd[1]')).toHaveText(String(visibleGhosts))
    return { entity, bodyBytes, visibleGhosts, membership: reports[i].membership.visible }
  }))
  expect(anchored[0].bodyBytes).toBe('0')
  expect(BigInt(anchored[1].bodyBytes)).toBeGreaterThan(0n)
  expect(anchored.map((observer) => observer.visibleGhosts)).toEqual([1, 0])
  const common = anchored[0].membership.filter((id: string) => anchored[1].membership.includes(id))
  await expect(inspector.getByTestId('observer-comparison-shared')).toHaveText(String(common.length))
  await expect(canvas).toHaveAttribute('data-compared-observers', '2')
  await inspector.getByTestId('observer-comparison-shared').scrollIntoViewIfNeeded()
  await page.screenshot({ path: info.outputPath('player-replica-comparison.png') })
  await writeFile(info.outputPath('player-replica-comparison.json'), JSON.stringify({ observers: anchored, common }, null, 2) + '\n')
})

test('shows actual Worker boundary replication payload metrics', async ({ page }, info) => {
  test.skip(process.env.WF_STUDIO_BOUNDARY_PAYLOAD_BROWSER !== '1', 'Requires the isolated boundary replication fixture.')
  await page.goto('/#/world')
  await expect(page.getByText('Live connection', { exact: true })).toBeVisible()
  await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
  const pressure = page.getByRole('table', { name: 'Worker pressure' })
  const metric = pressure.getByRole('button', { name: 'Chart Boundary Ghost payload for west', exact: true })
  await expect(metric).toHaveText(/^[1-9][0-9.,]* B\/s$/, { timeout: 12_000 })
  await metric.click()
  await expect(page.getByLabel('Metric', { exact: true })).toHaveValue('ghost.boundary.payload_rate')
  await expect(page.getByText('Shared Worker boundary replication · Supplier response bodies')).toBeVisible()
  await page.screenshot({ path: info.outputPath('boundary-replication-payload.png') })
})


test('reports actual candidates excluded by the Runtime', async ({ page }, info) => {
  const player = process.env.WF_STUDIO_REGIONAL_REPLICA_PLAYER
  test.skip(!player || process.env.WF_STUDIO_REGIONAL_REPLICA_CASE !== 'reports actual candidates excluded by the Runtime',
    'Requires an actual retained projection with an excluded candidate.')
  await page.goto('/#/world')
  await expect(page.getByText('Live connection', { exact: true })).toBeVisible()
  await page.getByLabel('Entity ID', { exact: true }).fill(player!)
  const sample = page.waitForResponse((response) => {
    const url = new URL(response.url())
    return response.ok() && url.pathname === '/studio/v1/observers/player' && url.searchParams.get('entity') === player
  })
  await page.getByRole('button', { name: 'Find', exact: true }).click()
  const { membership } = await (await sample).json()
  expect(membership.exclusions).toEqual({ outsideEffectiveRegion: 1, visibilityPolicy: 0, entityLimit: 0 })
  expect(membership.visible).not.toContain(process.env.WF_STUDIO_REGIONAL_REPLICA_ENTITY)
  await expect(page.getByTestId('player-observer-exclusions')).toHaveText('1 outside effective region · 0 by visibility policy · 0 by entity limit')
  await expect(page.getByTestId('map-player-observer-exclusions')).toHaveText('Excluded candidates · Region 1 · Policy 0 · Limit 0')
  await writeFile(info.outputPath('player-observer-exclusions.json'), JSON.stringify({
    exclusions: membership.exclusions, visible: membership.visible,
  }, null, 2) + '\n')
  await page.screenshot({ path: info.outputPath('player-observer-exclusions.png') })
})
