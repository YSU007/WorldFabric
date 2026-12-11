import { expect, test } from '@playwright/test'
import { connectionSchema } from '../src/protocol'

const squareSize = Number(process.env.WF_STUDIO_EXAMPLE_MAP_SIZE ?? 0)

test('explores a real sparse Space at large signed coordinates', async ({ page }) => {
  test.skip(squareSize !== 0, 'Uses the independent large-offset fixture')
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
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible({ timeout: 15_000 })
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  await expect(canvas).toBeVisible()
  await expect(explorer.getByRole('button', { name: 'Auto LOD' })).toHaveAttribute('aria-pressed', 'true')
  await expect(explorer.getByRole('status')).toContainText('256 tiles · 2 entities')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  const centerReadout = page.getByTestId('map-camera-center')
  const cursorReadout = page.getByTestId('map-cursor-coordinate')
  const zoomReadout = page.getByTestId('map-camera-zoom')
  await expect(centerReadout).toHaveText('1000000500000, -1999999875000')
  await expect(zoomReadout).toHaveText('1.00×')
  const clickAtCameraCenter = async () => {
    await expect(centerReadout).toHaveText('1000000500000, -1999999874999')
    await expect(page.getByRole('button', { name: /landmark/ })).toBeVisible()
    await canvas.evaluate(() => new Promise<void>((resolve) =>
      requestAnimationFrame(() => requestAnimationFrame(() => resolve()))))
    const box = (await canvas.boundingBox())!
    await page.mouse.click(box.x + box.width / 2, box.y + box.height / 2)
  }
  await canvas.focus()
  // Keyboard zoom uses the exact viewport center in CSS pixels.
  for (let i = 0; i < 55; i++) await page.keyboard.press('=')
  await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
  await expect.poll(() => (viewports.at(-1)?.[2] ?? Infinity) - (viewports.at(-1)?.[0] ?? 0)).toBeLessThan(100)
  const [minX, minY, maxX, maxY] = viewports.at(-1)!
  expect(minX).toBeLessThan(1e12 + 500_000)
  expect(maxX).toBeGreaterThan(1e12 + 500_000)
  expect(minY).toBeLessThan(-2e12 + 125_001)
  expect(maxY).toBeGreaterThan(-2e12 + 125_001)
  await page.getByRole('button', { name: /landmark/ }).click()
  await expect(page.getByTestId('authority-cell')).toHaveText('origin')
  await canvas.press('f')
  await expect.poll(() => {
    const [, bottom, , top] = viewports.at(-1)!
    return bottom + (top - bottom) / 2
  }).toBeCloseTo(-2e12 + 125_001, 2)
  await canvas.press('Escape')
  await clickAtCameraCenter()
  await expect(page.getByTestId('authority-cell')).toHaveText('origin')
  await expect(centerReadout).toHaveText('1000000500000, -1999999874999')
  await expect.poll(async () => Number((await cursorReadout.innerText()).split(',')[0])).toBeCloseTo(1e12 + 500_000, 0)
  await expect(zoomReadout).not.toHaveText('1.00×')
  await page.mouse.move(5, 5)
  await expect(cursorReadout).toHaveText('—')
  const bookmark = viewports.at(-1)
  const openBookmarks = () => explorer.getByRole('button', { name: 'Bookmarks', exact: true }).click()
  const savedViews = page.getByRole('dialog', { name: 'Camera bookmarks' })
  await openBookmarks()
  await savedViews.getByLabel('Bookmark name').fill('Large offset landmark')
  await savedViews.getByRole('button', { name: 'Save current view' }).click()
  await expect(savedViews.getByRole('button', { name: 'Open view Large offset landmark' })).toBeVisible()
  await savedViews.getByRole('button', { name: 'Close' }).click()
  await canvas.press('Home')
  await expect(canvas).toHaveAttribute('data-render-mode', 'aggregate')
  await expect(explorer.getByRole('status')).toContainText('2 entities')
  await openBookmarks()
  await savedViews.getByRole('button', { name: 'Open view Large offset landmark' }).click()
  await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
  await expect.poll(() => viewports.at(-1)).toEqual(bookmark)
  await canvas.press('Escape')
  await clickAtCameraCenter()
  await expect(page.getByTestId('authority-cell')).toHaveText('origin')

  const actualWheel = await canvas.evaluateHandle((element) => ({
    measurement: new Promise<{ trusted: boolean; deltaY: number; deltaMode: number }>((resolve) => {
      const map = element as HTMLCanvasElement
      map.addEventListener('wheel', (event) =>
        resolve({ trusted: event.isTrusted, deltaY: event.deltaY, deltaMode: event.deltaMode }), { once: true, passive: true })
    }),
  }))
  const box = (await canvas.boundingBox())!
  await page.mouse.move(box.x + box.width * .72, box.y + box.height * .57)
  const coordinates = async () => (await cursorReadout.innerText()).split(',').map(Number)
  await expect(cursorReadout).toHaveText(/^-?\d+(?:\.\d+)?, -?\d+(?:\.\d+)?$/)
  const before = await coordinates()
  expect(before).toHaveLength(2)
  expect(before.every(Number.isFinite)).toBe(true)
  const cameraX = async () => Number((await centerReadout.innerText()).split(',')[0])
  const initialX = await cameraX()
  // The preceding close inspection reaches the zoom-in ceiling.
  await page.mouse.wheel(0, .75)
  const wheel = await actualWheel.evaluate((probe) => probe.measurement)
  await actualWheel.dispose()
  expect(wheel).toEqual({ trusted: true, deltaY: .75, deltaMode: 0 })
  await expect.poll(cameraX).toBeLessThan(initialX - .001)
  const after = await coordinates()
  expect(Math.abs(after[0] - before[0])).toBeLessThan(.002)
  expect(Math.abs(after[1] - before[1])).toBeLessThan(.002)
})


test('fits, pans and inspects the full coordinate range of a real square Space', async ({ page, request }) => {
  test.skip(!squareSize, 'Requires a bounded managed square example')
  const response = await request.get('/studio/v1/capabilities')
  await expect(response).toBeOK()
  const capabilities = connectionSchema.parse(await response.json())
  if (capabilities.apiVersion !== 'v1') throw new Error('The square Runtime did not provide a connected Space')
  const space = capabilities.spaces[0]
  expect(space.bounds).toEqual({ Min: { X: -squareSize / 2, Y: -squareSize / 2 }, Max: { X: squareSize / 2, Y: squareSize / 2 } })

  await page.goto('/#/world')
  const explorer = page.getByRole('region', { name: 'World Explorer' })
  const canvas = explorer.getByLabel('Live world map')
  await expect(canvas).toBeVisible()
  const autoLOD = explorer.getByRole('button', { name: 'Auto LOD' })
  if ((await autoLOD.getAttribute('aria-pressed')) !== 'true') await autoLOD.click()
  await canvas.press('Home')
  const center = page.getByTestId('map-camera-center')
  const zoom = page.getByTestId('map-camera-zoom')
  await expect(center).toHaveText('0, 0')
  await expect(zoom).toHaveText('1.00×')
  await expect(explorer.locator('.map-note')).toContainText('2 entities')
  for (let i = 0; i < 9; i++) await canvas.press('-')
  await expect(zoom).toHaveText('0.350×')

  const box = (await canvas.boundingBox())!
  const x = box.x + box.width / 2
  const y = box.y + box.height / 2
  await page.mouse.move(x, y)
  await page.mouse.down({ button: 'middle' })
  await page.mouse.move(x + 27, y + 20, { steps: 6 })
  await page.mouse.up({ button: 'middle' })
  await expect(center).not.toHaveText('0, 0')
  await canvas.press('Home')
  await expect(center).toHaveText('0, 0')

  await explorer.getByRole('button', { name: 'Go to', exact: true }).click()
  const dialog = page.getByRole('dialog', { name: 'Go to coordinate' })
  const horizontal = dialog.getByRole('spinbutton', { name: 'X (world units)' })
  await horizontal.fill('1e308')
  expect(await horizontal.evaluate((input) => (input as HTMLInputElement).validity.rangeOverflow)).toBe(true)
  await dialog.getByRole('button', { name: 'Center map' }).click()
  await expect(dialog).toBeVisible()
  await expect(center).toHaveText('0, 0')
  await horizontal.fill('0')
  await dialog.getByRole('spinbutton', { name: 'Y (world units)' }).fill('1')
  await dialog.getByRole('button', { name: 'Center map' }).click()
  await expect(center).toHaveText('0, 1')

  for (let i = 0; i < 55; i++) await canvas.press('=')
  await expect(canvas).toHaveAttribute('data-render-mode', 'detail')
  await expect(page.getByRole('button', { name: /landmark/ })).toBeVisible()
  await canvas.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))))
  const bounds = (await canvas.boundingBox())!
  await page.mouse.click(bounds.x + bounds.width / 2, bounds.y + bounds.height / 2)
  await expect(page.getByTestId('authority-cell')).toHaveText('origin')
  await canvas.press('Home')
  await expect(zoom).toHaveText('1.00×')
  await expect(explorer.locator('.map-note')).toContainText('2 entities')
})
