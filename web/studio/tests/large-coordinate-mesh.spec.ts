import { expect, test } from '@playwright/test'

test('fits the real large Mesh, then inspects the migrated entity at sub-unit precision', async ({ page }, info) => {
  const viewports: number[][] = []
  page.on('websocket', (socket) => {
    const url = new URL(socket.url())
    const bounds = url.searchParams.get('bounds')?.split(',').map(Number)
    if (url.pathname !== '/studio/v1/stream' || bounds?.length !== 4 || !bounds.every(Number.isFinite)) return
    socket.on('framereceived', ({ payload }) => {
      if (typeof payload === 'string' && JSON.parse(payload).type === 'snapshot') viewports.push(bounds)
    })
  })
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  const auto = explorer.getByRole('button', { name: 'Auto LOD' })
  if ((await auto.getAttribute('aria-pressed')) === 'false') await auto.click()
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await expect(explorer.getByRole('status').filter({ hasText: /Committed Space/ })).toContainText('2 entities')
  await page.screenshot({ path: info.outputPath('large-mesh-overview.png') })
  const entity = process.env.WF_STUDIO_LARGE_MESH_ENTITY!
  await page.getByLabel('Entity ID', { exact: true }).fill(entity)
  await page.getByRole('button', { name: 'Find', exact: true }).click()
  await expect(page.getByTestId('authority-cell')).toHaveText('east')
  await canvas.press('f')
  for (let i = 0; i < 60; i++) await page.keyboard.press('=')
  await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
  await expect.poll(async () => {
    const bounds = viewports.at(-1)
    const box = await canvas.boundingBox()
    return bounds && box ? box.width / (bounds[2] - bounds[0]) : 0
  }).toBeGreaterThan(48)
  const [left, bottom, right, top] = viewports.at(-1)!
  expect(left + (right - left) / 2).toBeCloseTo(1e12 + 500001.125, 2)
  expect(bottom + (top - bottom) / 2).toBeCloseTo(-2e12 + 125001.25, 2)
  console.log(JSON.stringify({ left, bottom, right, top, width: right - left }))
  const selected = page.getByRole('group', { name: 'Selected entity details' })
  await canvas.press('Escape')
  await expect(selected).toHaveCount(0)
  const box = (await canvas.boundingBox())!
  await canvas.click({ position: { x: box.width / 2, y: box.height / 2 } })
  await expect(page.getByTestId('authority-cell')).toHaveText('east')
  await expect(selected).toContainText('Entity #' + entity)
  await page.screenshot({ path: info.outputPath('large-mesh-inspected-entity.png') })
})
