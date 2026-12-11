import { writeFile } from 'node:fs/promises'
import { expect, test } from '@playwright/test'

test('moves and zooms the live map with a physical trackpad', async ({ page }, info) => {
  test.skip(process.env.WF_STUDIO_NATIVE_TRACKPAD_E2E !== '1', 'Requires a physical trackpad operator and headed Chromium.')
  test.setTimeout(180_000)
  await page.goto('/#/world')
  await page.getByRole('button', { name: 'Load scenario' }).click()
  await expect(page.locator('.connection-status')).toHaveText('Live connection')
  const canvas = page.getByLabel('Live world map')
  await canvas.press('Home')
  const position = page.getByTestId('map-camera-center')
  const zoom = page.getByTestId('map-camera-zoom')
  const initial = { center: await position.innerText(), zoom: await zoom.innerText() }
  await canvas.evaluate((map) => {
    document.title = 'WorldFabric Studio — Physical trackpad check'
    const hint = document.createElement('aside')
    hint.id = 'physical-trackpad-task'
    hint.setAttribute('role', 'status')
    Object.assign(hint.style, {
      position: 'fixed', top: '70px', left: '50%', transform: 'translateX(-50%)', zIndex: '10000',
      background: '#12202c', border: '1px solid #66cabd', borderRadius: '6px', color: '#eff9fa',
      padding: '12px 18px', font: '16px system-ui', pointerEvents: 'none',
    })
    hint.textContent = '第 1 步 · 将光标放在地图中央，用触控板双指横向滑动。'
    document.body.append(hint)
    const record = { pan: 0, pinch: 0, rejected: 0 }
    Object.assign(window, { physicalTrackpadRecord: record })
    map.addEventListener('wheel', (event) => {
      if (!(event instanceof WheelEvent)) return
      if (!event.isTrusted || !document.hasFocus() || event.deltaMode !== WheelEvent.DOM_DELTA_PIXEL) {
        record.rejected++
        return
      }
      if (event.ctrlKey && event.deltaY !== 0) record.pinch++
      if (!event.ctrlKey && !event.shiftKey && event.deltaX !== 0) record.pan++
    }, { passive: true })
  })
  const read = () => page.evaluate(() => (window as unknown as {
    physicalTrackpadRecord: { pan: number; pinch: number; rejected: number }
  }).physicalTrackpadRecord)
  await page.bringToFront()
  console.log('PHYSICAL_TRACKPAD_READY')
  await expect.poll(async () => (await read()).pan, { timeout: 75_000 }).toBeGreaterThan(0)
  await expect(position).not.toHaveText(initial.center)
  await expect(zoom).toHaveText(initial.zoom)
  const afterPan = { center: await position.innerText(), zoom: await zoom.innerText() }
  const pinchBefore = (await read()).pinch
  await page.locator('#physical-trackpad-task').evaluate((hint) => {
    hint.textContent = '第 2 步 · 在地图中央用触控板两指捏合或张开。'
  })
  await expect.poll(async () => (await read()).pinch, { timeout: 75_000 }).toBeGreaterThan(pinchBefore)
  await expect(zoom).not.toHaveText(afterPan.zoom)
  const afterPinch = { center: await position.innerText(), zoom: await zoom.innerText() }
  await writeFile(info.outputPath('physical-trackpad.json'), JSON.stringify({
    initial, afterPan, afterPinch, trustedGestures: await read(),
    platform: await page.evaluate(() => navigator.platform), browser: page.context().browser()?.version(),
  }, null, 2))
  await page.locator('#physical-trackpad-task').evaluate((hint) => { hint.remove() })
  await page.screenshot({ path: info.outputPath('physical-trackpad-live-map.png') })
})
