import { execFileSync } from 'node:child_process'
import { writeFile } from 'node:fs/promises'
import { expect, test } from '@playwright/test'

type KeyboardSample = { phase: string; key: string; code: string; released: boolean; trusted: boolean }
type TestPage = Window & { studioNativeKeyboardSamples: KeyboardSample[] }

async function holdKey(symbol: 'q' | 'a', check: () => Promise<void>) {
  execFileSync('xdotool', ['keydown', symbol])
  try {
    await check()
  } finally {
    execFileSync('xdotool', ['keyup', symbol])
  }
}

test('uses the operating system layout for physical and character bindings', async ({ page }, info) => {
  test.skip(process.env.WF_STUDIO_NATIVE_KEYBOARD_LAYOUT_E2E !== '1',
    'Requires an isolated X11 display using the French AZERTY layout.')
  await page.goto('/#/world')
  await expect(page.locator('.connection-status')).toHaveText('Live connection')
  const map = page.getByLabel('Live world map')
  await map.press('Home')
  const cameraCenter = page.getByTestId('map-camera-center')
  const cameraZoom = page.getByTestId('map-camera-zoom')
  const camera = async () => ({ center: await cameraCenter.innerText(), zoom: await cameraZoom.innerText() })
  const initial = await camera()
  await map.evaluate((canvas) => {
    const result: KeyboardSample[] = []
    const testPage = window as unknown as TestPage
    testPage.studioNativeKeyboardSamples = result
    canvas.setAttribute('data-keyboard-test-phase', 'physical')

    function capture(event: KeyboardEvent, released: boolean) {
      if (!event.isTrusted || event.isComposing || event.repeat || !document.hasFocus() || !canvas.contains(document.activeElement) ||
          event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return
      const phase = canvas.getAttribute('data-keyboard-test-phase')
      const { key, code } = event
      // Capture only the two expected map controls while the canvas has focus.
      const expected = phase === 'character' ? key === 'a' && code === 'KeyQ' : key === 'q' && code === 'KeyA'
      if (!phase || !expected || result.some((prior) => prior.phase === phase && prior.released === released)) return
      result.push({ phase, key, code, released, trusted: event.isTrusted })
    }

    document.addEventListener('keydown', (event) => capture(event, false), { capture: true })
    document.addEventListener('keyup', (event) => capture(event, true), { capture: true })
  })
  const samples = () => page.evaluate(() => (window as unknown as TestPage).studioNativeKeyboardSamples)
  const xCoordinate = (center: string) => Number(center.split(',')[0].trim().replaceAll('−', '-'))
  const expectLeftOf = (center: string) => expect.poll(async () => xCoordinate(await cameraCenter.innerText())).toBeLessThan(xCoordinate(center))
  const expectRelease = (phase: string) => expect.poll(async () => (await samples()).some((event) => event.phase === phase && event.released)).toBe(true)

  await page.bringToFront()
  await map.focus()
  await expect(map).toBeFocused()
  await holdKey('q', () => expectLeftOf(initial.center))
  await expectRelease('physical')
  await expect(cameraZoom).toHaveText(initial.zoom)
  const afterPhysical = await camera()

  await page.getByRole('button', { name: 'Commands', exact: true }).click()
  const palette = page.getByRole('dialog', { name: 'Command Palette' })
  await palette.getByRole('combobox', { name: 'Search commands' }).fill('keymap')
  await palette.getByRole('option', { name: /Open Keymap settings/ }).click()
  const keymap = page.getByRole('dialog', { name: 'Keymap Settings' })
  await keymap.getByLabel('Import Keymap').setInputFiles({
    name: 'layout-verification.json', mimeType: 'application/json',
    buffer: Buffer.from(JSON.stringify({ version: 1, preset: 'studio', overrides: { 'camera.pan.left': [{ key: 'a' }] } })),
  })
  await expect(keymap.getByRole('status')).toHaveText('Keymap saved.')
  await keymap.getByRole('button', { name: 'Close', exact: true }).click()

  await map.focus()
  await map.evaluate((canvas) => canvas.setAttribute('data-keyboard-test-phase', 'character'))
  await holdKey('a', () => expectLeftOf(afterPhysical.center))
  await expectRelease('character')
  await expect(cameraZoom).toHaveText(initial.zoom)
  const afterCharacter = await camera()
  await map.evaluate((canvas) => canvas.setAttribute('data-keyboard-test-phase', 'unbound'))
  execFileSync('xdotool', ['keydown', 'q', 'sleep', '0.35', 'keyup', 'q'])
  await expectRelease('unbound')
  await expect(cameraCenter).toHaveText(afterCharacter.center)
  await expect(cameraZoom).toHaveText(initial.zoom)

  await writeFile(info.outputPath('native-keyboard-layout.json'), JSON.stringify({
    initial, afterPhysical, afterCharacter, afterUnbound: await camera(), events: await samples(),
    driver: 'X11 XTEST', browser: page.context().browser()?.version(),
  }, null, 2) + '\n')
  await page.screenshot({ path: info.outputPath('native-keyboard-layout.png') })
})
