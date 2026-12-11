import { expect, test, type APIRequestContext, type APIResponse } from '@playwright/test'
import { createHash } from 'node:crypto'
import { readFile, writeFile } from 'node:fs/promises'

const origin = process.env.WF_STUDIO_MESH_DEBUG_ORIGIN
test.skip(!origin, 'requires a real mTLS Studio and Debug Observer Gateway')

async function afterRateWindow(send: () => Promise<APIResponse>) {
  let response: APIResponse | undefined
  await expect.poll(async () => {
    response = await send()
    return response.status()
  }, { timeout: 3500 }).not.toBe(429)
  return response!
}

function readWithoutThrottling(client: APIRequestContext, url: string) {
  return afterRateWindow(() => client.get(url))
}

test('inspects and compares actual Mesh Debug Observers over scoped mTLS', async ({ browser }, testInfo) => {
  const browserFor = (role: '' | 'VIEWER_') => browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin: origin!, certPath: process.env[`WF_STUDIO_MESH_DEBUG_${role}CERT`]!,
      keyPath: process.env[`WF_STUDIO_MESH_DEBUG_${role}KEY`]! }],
  })
  const developer = await browserFor('')
  const viewer = await browserFor('VIEWER_')
  try {
    const page = await developer.newPage()
    const viewportBounds: string[] = []
    page.on('websocket', (socket) => {
      const url = new URL(socket.url())
      const bounds = url.searchParams.get('bounds')
      if (url.pathname === '/studio/v1/stream' && bounds) viewportBounds.push(bounds)
    })
    await page.goto(origin! + '/#/world')
    const capabilityURL = new URL('/studio/v1/capabilities', origin!)
    const available = await (await developer.request.get(capabilityURL.href)).json()
    const cap = available.capabilities ?? available
    expect(cap.spaces[0].debugObserverSources, JSON.stringify(cap)).toContainEqual(expect.objectContaining({ id: process.env.WF_STUDIO_MESH_DEBUG_SOURCE, instanceId: process.env.WF_STUDIO_MESH_DEBUG_SOURCE_INSTANCE, history: true }))
    const densityScope = new URLSearchParams({
      connection: 'observers', instance: cap.instanceId, world: cap.worldId, space: cap.spaces[0].id,
      source: process.env.WF_STUDIO_MESH_DEBUG_SOURCE!, sourceInstance: process.env.WF_STUDIO_MESH_DEBUG_SOURCE_INSTANCE!, density: 'true',
    })
    const densityURL = new URL('/studio/v1/observers/debug?' + densityScope, origin!)
    const densityResponse = await developer.request.get(densityURL.href)
    await expect(densityResponse).toBeOK()
    const densityReport = await densityResponse.json()
    expect(densityReport.instanceId).toBe(process.env.WF_STUDIO_MESH_DEBUG_SOURCE_INSTANCE)
    expect(densityReport.density.topologyVersion).toBe(cap.spaces[0].topologyVersion)
    expect(densityReport.density.cells).toEqual([{ cellId: 'east', count: '2' }, { cellId: 'west', count: '0' }])
    expect((await viewer.request.get(densityURL.href)).status()).toBe(403)
    const explorer = page.getByRole('region', { name: 'World Explorer' })
    const canvas = explorer.getByLabel('Live world map')
    await canvas.press('Home')
    const densityToggle = explorer.getByRole('button', { name: 'Debug Observer density', exact: true })
    await densityToggle.click()
    const densityPanel = explorer.getByRole('complementary', { name: 'Debug Observer density' })
    const firstGateway = process.env.WF_STUDIO_MESH_DEBUG_SOURCE!
    const otherGateway = process.env.WF_STUDIO_MESH_DEBUG_OTHER_SOURCE!
    const otherGatewayInstance = process.env.WF_STUDIO_MESH_DEBUG_OTHER_INSTANCE!
    const debugSource = densityPanel.getByLabel('Debug density source')
    await expect(debugSource).toHaveValue(firstGateway)
    await expect(densityPanel.getByRole('status')).toHaveText('2 enabled Debug Observers')
    await expect(canvas).toHaveAttribute('data-debug-observer-density-cells', 'east')
    await page.screenshot({ path: testInfo.outputPath('mesh-debug-observer-density.png') })
    await debugSource.selectOption(otherGateway)
    await expect(densityPanel.getByRole('status')).toHaveText('1 enabled Debug Observers')
    await expect(canvas).toHaveAttribute('data-debug-observer-density-cells', 'west')
    await debugSource.selectOption(firstGateway)
    await expect(canvas).toHaveAttribute('data-debug-observer-density-cells', 'east')
    const viewportLimit = explorer.getByRole('button', { name: 'Limit Observer density to the viewport', exact: true })
    await viewportLimit.click()
    await expect(densityPanel.getByText('0 sampled outside the viewport')).toBeVisible()
    await viewportLimit.click()
    await densityToggle.click()
    await expect(canvas).not.toHaveAttribute('data-debug-observer-density-cells', /.+/)

    densityScope.delete('density')
    const playerDensityURL = new URL('/studio/v1/observers/player/density?' + densityScope, origin!)
    const playerDensityResponse = await developer.request.get(playerDensityURL.href)
    await expect(playerDensityResponse).toBeOK()
    const retainedPlayerReport = await playerDensityResponse.json()
    expect(retainedPlayerReport.instanceId).toBe(process.env.WF_STUDIO_MESH_DEBUG_SOURCE_INSTANCE)
    expect(retainedPlayerReport.centers.topologyVersion).toBe(cap.spaces[0].topologyVersion)
    expect(retainedPlayerReport.centers.cells).toEqual([{ cellId: 'east', count: '0' }, { cellId: 'west', count: '1' }])
    expect((await viewer.request.get(playerDensityURL.href)).status()).toBe(403)
    const previousGateway = new URL(playerDensityURL)
    previousGateway.searchParams.set('sourceInstance', 'former-gateway')
    expect((await developer.request.get(previousGateway.href)).status()).toBe(404)
    const playerDensityToggle = explorer.getByRole('button', { name: 'Player Observer density', exact: true })
    await playerDensityToggle.click()
    const playerDensityPanel = explorer.getByRole('complementary', { name: 'Player Observer density' })
    const playerSource = playerDensityPanel.getByLabel('Player density source')
    await expect(playerSource).toHaveValue(firstGateway)
    await expect(playerDensityPanel.getByRole('status')).toHaveText('1 sampled of 1 open Player Observer sessions')
    await expect(playerDensityPanel.getByText('west', { exact: true })).toBeVisible()
    await expect(canvas).toHaveAttribute('data-player-observer-density-cells', 'west')
    await page.screenshot({ path: testInfo.outputPath('mesh-player-observer-density.png') })
    await playerSource.selectOption(otherGateway)
    await expect(playerDensityPanel.getByText('east', { exact: true })).toBeVisible()
    await expect(canvas).toHaveAttribute('data-player-observer-density-cells', 'east')
    const mismatchedGateway = new URL(playerDensityURL)
    mismatchedGateway.searchParams.set('sourceInstance', otherGatewayInstance)
    expect((await developer.request.get(mismatchedGateway.href)).status()).toBe(404)
    await playerSource.selectOption(firstGateway)
    await expect(canvas).toHaveAttribute('data-player-observer-density-cells', 'west')

    const playerSampleURL = new URL(playerDensityURL)
    playerSampleURL.pathname = '/studio/v1/observers/player'
    playerSampleURL.searchParams.set('entity', process.env.WF_STUDIO_MESH_DEBUG_PLAYER!)
    const loadSample = async () => {
      const response = await readWithoutThrottling(developer.request, playerSampleURL.href)
      await expect(response).toBeOK()
      return response.json()
    }
    const originalPlayerAOI = await loadSample()
    const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
    const entity = process.env.WF_STUDIO_MESH_DEBUG_PLAYER!
    await inspector.getByRole('textbox', { name: 'Entity ID' }).fill(entity)
    await inspector.getByRole('button', { name: 'Find', exact: true }).click()
    const player = inspector.locator('.player-observer')
    await expect(player.getByText('Observer host', { exact: true }).locator('xpath=following-sibling::dd[1]')).toHaveText('Gateway ' + firstGateway)
    await expect(player.getByText('Anchor authority Worker', { exact: true }).locator('xpath=following-sibling::dd[1]')).toHaveText('west')
    await canvas.press('Escape')
    await viewportLimit.click()
    await expect(playerDensityPanel.getByText('0 sampled outside the viewport')).toBeVisible()
    const beforeCameraMove = viewportBounds.at(-1)
    await explorer.getByRole('button', { name: 'Go to', exact: true }).click()
    const coordinateDialog = page.getByRole('dialog', { name: 'Go to coordinate' })
    await coordinateDialog.getByLabel('X (world units)', { exact: true }).fill('6')
    await coordinateDialog.getByLabel('Y (world units)', { exact: true }).fill('0')
    await coordinateDialog.getByRole('button', { name: 'Center map', exact: true }).click()
    await expect.poll(() => viewportBounds.at(-1)).not.toBe(beforeCameraMove)
    for (let amount = 0; amount < 12; amount++) await canvas.press('=')
    await expect.poll(() => Number(viewportBounds.at(-1)?.split(',')[0])).toBeGreaterThan(originalPlayerAOI.membership.geometry.center.X)
    await expect(playerDensityPanel.getByText('1 sampled outside the viewport')).toBeVisible()
    await expect(playerDensityPanel.getByRole('status')).toHaveText('0 sampled of 1 open Player Observer sessions')
    await expect(canvas).not.toHaveAttribute('data-player-observer-density-cells', /.+/)
    expect(await loadSample()).toEqual(originalPlayerAOI)
    await canvas.press('Home')
    await expect(playerDensityPanel.getByText('0 sampled outside the viewport')).toBeVisible()
    await viewportLimit.click()
    await playerDensityToggle.click()
    await expect(canvas).not.toHaveAttribute('data-player-observer-density-cells', /.+/)

    const debug = page.locator('.debug-observers')
    await debug.getByText('Debug Observers', { exact: true }).click({ timeout: 7000 })
    const [first, second] = process.env.WF_STUDIO_MESH_DEBUG_IDS!.split(',')
    await expect(debug.getByText(`Source ${process.env.WF_STUDIO_MESH_DEBUG_SOURCE} · retained Mesh samples`)).toBeVisible()
    await expect(debug.getByText('Read-only diagnostic access.')).toBeVisible()
    await expect(debug.getByRole('button', { name: 'Edit AOI' })).toHaveCount(0)
    await debug.getByLabel('Debug Observer', { exact: true }).selectOption(first)
    await debug.getByRole('button', { name: 'Inspect', exact: true }).click()
    await expect(debug.getByTestId('observer-revision')).toHaveText('2')
    await expect(debug.getByText('Observer host', { exact: true }).locator('xpath=following-sibling::dd[1]')).toHaveText('Gateway ' + firstGateway)
    await expect(debug.getByTestId('observer-reconciliation-ns')).toHaveText(/^[1-9]\d* ns$/)
    const shared = process.env.WF_STUDIO_MESH_DEBUG_MEMBER!
    await expect(debug.getByTestId('observer-members')).toContainText(shared)
    const comparison = debug.locator('.observer-comparison')
    await comparison.locator('summary').click()
    await comparison.getByLabel(`Observer #${first}`, { exact: true }).check()
    await comparison.getByLabel(`Observer #${second}`, { exact: true }).check()
    await comparison.getByRole('button', { name: 'Compare samples', exact: true }).click()
    await comparison.getByText('Shared entity IDs', { exact: true }).click()
    await expect(comparison.getByTestId('observer-comparison-shared-ids')).toContainText(shared)
    await page.screenshot({ path: testInfo.outputPath('mesh-debug-observers.png') })

    await debug.getByRole('button', { name: 'Find Observer events', exact: true }).click()
    const accepted = page.locator('.event').filter({ hasText: 'observer.configuration.changed' }).first()
    await accepted.locator('summary').click({ timeout: 7000 })
    await expect(page.getByText('Previous AOI', { exact: true })).toBeVisible()
    await expect(page.getByText('Effective AOI', { exact: true })).toBeVisible()
    await page.screenshot({ path: testInfo.outputPath('mesh-debug-observer-events.png') })
    await accepted.getByRole('button', { name: 'Inspect trace', exact: true }).click()
    await expect(page.getByLabel('Trace Explorer')).toBeVisible()
    await expect(page.getByText('gateway.debug_observer.control', { exact: true })).toBeVisible()
    await page.screenshot({ path: testInfo.outputPath('mesh-debug-observer-trace.png') })

    await page.getByRole('button', { name: 'Replay', exact: true }).click()
    const replay = page.getByLabel('Observation Replay')
    await replay.getByLabel(`Include Debug Observer #${first} events`).check()
    await replay.getByRole('button', { name: 'Record viewport', exact: true }).click()
    await expect(replay.getByText(/recorded Observer events/)).toBeVisible()
    await replay.getByRole('button', { name: 'Stop recording', exact: true }).click()
    await expect(replay.getByText(`Recorded Debug AOI #${first} · Revision 2`, { exact: false })).toContainText(process.env.WF_STUDIO_MESH_DEBUG_SOURCE!)
    const [downloaded] = await Promise.all([
      page.waitForEvent('download'), replay.getByRole('button', { name: 'Export recording' }).click(),
    ])
    const filename = testInfo.outputPath('mesh-debug.observation.json')
    await downloaded.saveAs(filename)
    const envelope = JSON.parse(await readFile(filename, 'utf8'))
    const archive = JSON.parse(envelope.data)
    expect(archive.entries[0].observer.source).toEqual({
      id: process.env.WF_STUDIO_MESH_DEBUG_SOURCE, instanceId: process.env.WF_STUDIO_MESH_DEBUG_SOURCE_INSTANCE,
    })
    const recorded = archive.telemetry.filter((entry: { kind: string }) => entry.kind === 'events')
      .flatMap((entry: { page: { events: object[] } }) => entry.page.events)
    expect(recorded).toContainEqual(expect.objectContaining({
      type: 'observer.configuration.changed', instanceId: process.env.WF_STUDIO_MESH_DEBUG_SOURCE_INSTANCE,
      payload: expect.objectContaining({ observerId: first, effectiveConfiguration: expect.objectContaining({ shape: 'rectangle' }) }),
    }))
    await replay.locator('input[type="file"]').setInputFiles(filename)
    await expect(replay.getByText('Integrity verified', { exact: false })).toBeVisible()
    await page.screenshot({ path: testInfo.outputPath('mesh-debug-observer-replay.png') })

    const otherInstance = 'previous-gateway'
    const altered = recorded.find((event: { type: string; instanceId: string }) => event.type === 'observer.configuration.changed' &&
      event.instanceId === process.env.WF_STUDIO_MESH_DEBUG_SOURCE_INSTANCE)
    expect(altered).toBeDefined()
    altered.instanceId = otherInstance
    envelope.data = JSON.stringify(archive)
    envelope.digest = createHash('sha256').update(envelope.data).digest('hex')
    const mismatched = testInfo.outputPath('mesh-debug-mismatched-instance.json')
    await writeFile(mismatched, JSON.stringify(envelope))
    await replay.locator('input[type="file"]').setInputFiles(mismatched)
    await expect(replay.getByText('Recording mixes Debug Observer source instances or IDs.')).toBeVisible()

    await page.getByRole('button', { name: 'Diagnostics', exact: true }).click({ timeout: 5000 })
    const metrics = page.getByRole('table', { name: 'Runtime metric samples' })
    for (const [name, value, kind, unit] of [
      ['observers.debug.open', '2', 'gauge', 'observer'],
      ['observers.debug.configuration.updates', '1', 'counter', 'operation'],
      ['observers.debug.configuration.rejections', '2', 'counter', 'operation'],
    ]) {
      const sample = metrics.getByRole('row').filter({ has: page.getByRole('cell', { name, exact: true }) })
        .filter({ has: page.getByRole('cell', { name: firstGateway, exact: true }) })
      await expect(sample.getByRole('cell')).toHaveText([
        name, process.env.WF_STUDIO_MESH_DEBUG_SOURCE!, value, unit, kind, 'gateway.debug_observer', /./,
      ])
    }
    await page.screenshot({ path: testInfo.outputPath('mesh-debug-observer-profiler.png') })

    const scope = new URLSearchParams({
      connection: 'observers', instance: cap.instanceId, world: cap.worldId, space: cap.spaces[0].id,
      source: process.env.WF_STUDIO_MESH_DEBUG_SOURCE!, sourceInstance: process.env.WF_STUDIO_MESH_DEBUG_SOURCE_INSTANCE!,
    })
    const debugURL = new URL(`/studio/v1/observers/debug?${scope}`, origin!)
    expect((await developer.request.get(debugURL.href)).ok()).toBe(true)
    expect((await viewer.request.get(debugURL.href)).status()).toBe(403)
    const stale = new URL(debugURL)
    stale.searchParams.set('sourceInstance', 'former-gateway')
    expect((await developer.request.get(stale.href)).status()).toBe(404)
    const outside = new URL(debugURL)
    outside.searchParams.set('space', 'another-space')
    expect((await developer.request.get(outside.href)).status()).toBe(403)
    const write = new URL(`/studio/v1/observers/debug/control?${scope}`, origin!)
    const denied = await developer.request.post(write.href, { headers: { origin: origin! },
      data: { action: 'remove', id: first, expectedRevision: '2' } })
    expect(denied.status()).toBe(403)
    expect((await developer.request.get(debugURL.href)).ok()).toBe(true)
    const limitedPage = await viewer.newPage()
    await limitedPage.goto(origin! + '/#/world')
    await expect(limitedPage.getByRole('button', { name: 'World Explorer' })).toBeVisible()
    await expect(limitedPage.locator('.debug-observers')).toHaveCount(0)
    await expect(limitedPage.getByRole('button', { name: 'Debug Observer density', exact: true })).toHaveCount(0)
    await expect(limitedPage.getByRole('button', { name: 'Player Observer density', exact: true })).toHaveCount(0)
  } finally {
    await developer.close()
    await viewer.close()
  }
})

test('applies an authorized scoped Debug AOI through Production Studio and audits the result', async ({ browser }, testInfo) => {
  const contextFor = (role: 'OPERATOR' | 'UNGRANTED') => browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin: origin!, certPath: process.env[`WF_STUDIO_MESH_DEBUG_${role}_CERT`]!,
      keyPath: process.env[`WF_STUDIO_MESH_DEBUG_${role}_KEY`]! }],
  })
  const granted = await contextFor('OPERATOR')
  const ungranted = await contextFor('UNGRANTED')
  try {
    const capabilityURL = new URL('/studio/v1/capabilities', origin!)
    const caps = await (await granted.request.get(capabilityURL.href)).json()
    const limited = await (await ungranted.request.get(capabilityURL.href)).json()
    const source = caps.spaces[0].debugObserverSources[0]
    expect(source.canConfigure).toBe(true)
    expect(limited.spaces[0].debugObserverSources[0].canConfigure).toBeUndefined()
    const scope = new URLSearchParams({ connection: 'observers', instance: caps.instanceId,
      world: caps.worldId, space: caps.spaces[0].id })
    const auditURL = new URL('/studio/v1/admin/audit?' + scope, origin!)
    scope.set('source', source.id)
    scope.set('sourceInstance', source.instanceId)
    const debugURL = new URL('/studio/v1/observers/debug?' + scope, origin!)
    const writeURL = new URL('/studio/v1/observers/debug/control?' + scope, origin!)
    const attempted = { action: 'remove', id: process.env.WF_STUDIO_MESH_DEBUG_IDS!.split(',')[0], expectedRevision: '2' }
    const headers = { origin: origin! }
    expect((await ungranted.request.post(writeURL.href, { headers, data: attempted })).status()).toBe(403)
    expect((await ungranted.request.get(auditURL.href)).status()).toBe(403)
    const stale = new URL(writeURL)
    stale.searchParams.set('sourceInstance', 'previous-gateway')
    expect((await granted.request.post(stale.href, { headers, data: attempted })).status()).toBe(404)
    expect((await granted.request.post(writeURL.href, { headers: { origin: 'https://outside.invalid' }, data: attempted })).status()).toBe(403)

    const readOnlyPage = await ungranted.newPage()
    await readOnlyPage.addInitScript(() => window.localStorage.setItem('worldfabric.studio.keymap', JSON.stringify({
      version: 1, preset: 'studio', overrides: { 'aoi.debug.remove': [{ key: 'x' }] },
    })))
    await readOnlyPage.goto(origin! + '/#/world')
    const readOnlyInspector = readOnlyPage.locator('.debug-observers')
    await readOnlyInspector.getByText('Debug Observers', { exact: true }).click()
    const existing = process.env.WF_STUDIO_MESH_DEBUG_IDS!.split(',')[0]
    await readOnlyInspector.getByLabel('Debug Observer', { exact: true }).selectOption(existing)
    await readOnlyInspector.getByRole('button', { name: 'Inspect', exact: true }).click()
    await expect(readOnlyInspector.getByTestId('observer-revision')).toBeVisible()
    const writes: string[] = []
    readOnlyPage.on('request', (request) => {
      if (request.method() === 'POST' && new URL(request.url()).pathname === '/studio/v1/observers/debug/control') writes.push(request.url())
    })
    const readOnlyCanvas = readOnlyPage.getByLabel('Live world map')
    await readOnlyCanvas.press('e')
    await readOnlyCanvas.press('x')
    await expect(readOnlyPage.getByTestId('interaction-mode')).toHaveText('Explore')
    await readOnlyPage.getByRole('button', { name: 'Commands', exact: true }).click()
    const readOnlyPalette = readOnlyPage.getByRole('dialog', { name: 'Command Palette' })
    const searchReadOnly = readOnlyPalette.getByRole('combobox', { name: 'Search commands' })
    await searchReadOnly.fill('close debug observer')
    await expect(readOnlyPalette.getByRole('option', { name: /Close Debug Observer/ })).toHaveAttribute('aria-disabled', 'true')
    await searchReadOnly.press('Enter')
    await expect(readOnlyPalette).toBeVisible()
    await searchReadOnly.press('Escape')
    expect(writes).toEqual([])
    const existingURL = new URL(debugURL)
    existingURL.searchParams.set('observer', existing)
    expect((await ungranted.request.get(existingURL.href)).status()).toBe(200)
    await readOnlyPage.close()

    const page = await granted.newPage()
    await page.goto(origin! + '/#/world')
    const debug = page.locator('.debug-observers')
    await debug.getByText('Debug Observers', { exact: true }).click()
    await expect(debug.getByText(`Changes apply to temporary Debug Observers on ${source.id}.`)).toBeVisible()
    await expect(debug.getByRole('button', { name: 'Create at Space center' })).toBeEnabled()
    const commands = page.getByRole('button', { name: 'Commands', exact: true })
    const palette = page.getByRole('dialog', { name: 'Command Palette' })
    const search = palette.getByRole('combobox', { name: 'Search commands' })
    await commands.click()
    await search.fill('create debug observer')
    await search.press('Enter')
    await expect(debug.getByTestId('observer-revision')).toHaveText('1')
    const id = await debug.getByLabel('Debug Observer', { exact: true }).inputValue()
    debugURL.searchParams.set('observer', id)
    await debug.getByRole('button', { name: 'Edit AOI', exact: true }).click()
    await debug.getByLabel('Radius', { exact: true }).fill('8')
    const pending = await (await granted.request.get(debugURL.href)).json()
    expect(pending.observer).toMatchObject({ revision: '1', effective: { radius: 12 } })
    await debug.getByRole('button', { name: 'Apply AOI', exact: true }).click()
    await expect(debug.getByTestId('observer-revision')).toHaveText('2')
    const after = await (await granted.request.get(debugURL.href)).json()
    expect(after.instanceId).toBe(source.instanceId)
    expect(after.observer).toMatchObject({ revision: '2', effective: { radius: 8 } })
    expect((await granted.request.post(writeURL.href, { headers, data: { action: 'remove', id, expectedRevision: '1' } })).status()).toBe(409)
    await page.screenshot({ path: testInfo.outputPath('authorized-production-debug-observer.png') })
    await commands.click()
    await search.fill('close debug observer')
    const closeConfirmation = page.waitForEvent('dialog')
    page.once('dialog', (dialog) => dialog.dismiss())
    await search.press('Enter')
    expect((await closeConfirmation).message()).toContain('Remove temporary Debug Observer #' + id)
    expect((await granted.request.get(debugURL.href)).status()).toBe(200)
    page.once('dialog', (dialog) => dialog.accept())
    await debug.getByRole('button', { name: 'Close Observer' }).click()
    await expect(debug.getByText('Observer closed.')).toBeVisible()
    expect((await granted.request.get(debugURL.href)).status()).toBe(404)
    const audit = await (await granted.request.get(auditURL.href)).json()
    expect(audit.map((row: { status: number }) => row.status)).toEqual([200, 409, 200, 200])
    expect(audit.at(-1)).toMatchObject({ action: 'debug-observer', principal: 'observer-operator',
      debugObserver: { source: source.id, sourceInstance: source.instanceId, action: 'create', appliedObserverId: id, appliedRevision: '1' } })
    expect(audit[2]).toMatchObject({ debugObserver: { action: 'configure', observerId: id, expectedRevision: '1', appliedRevision: '2' } })
    await page.getByRole('button', { name: /World Administration$/ }).click()
    const history = page.getByRole('region', { name: 'Operation history' })
    await expect(history.getByRole('row').filter({ hasText: 'Debug Observer · configure' })).toContainText(`${source.id} · #${id} · revision 2`)
  } finally {
    await granted.close()
    await ungranted.close()
  }
})

test('applies and audits a separately authorized production Player AOI', async ({ browser }, testInfo) => {
  const connect = (role: '' | 'PLAYER_' | 'OPERATOR_' | 'VIEWER_') => browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin: origin!, certPath: process.env['WF_STUDIO_MESH_DEBUG_' + role + 'CERT']!,
      keyPath: process.env['WF_STUDIO_MESH_DEBUG_' + role + 'KEY']! }],
  })
  const operator = await connect('PLAYER_')
  const developer = await connect('')
  const debugOperator = await connect('OPERATOR_')
  const viewer = await connect('VIEWER_')
  try {
    const page = await operator.newPage()
    await page.goto(origin! + '/#/world')
    const current = await (await operator.request.get(origin + '/studio/v1/capabilities')).json()
    const caps = current.capabilities ?? current
    const source = process.env.WF_STUDIO_MESH_DEBUG_SOURCE!
    const instance = process.env.WF_STUDIO_MESH_DEBUG_SOURCE_INSTANCE!
    const entity = process.env.WF_STUDIO_MESH_DEBUG_PLAYER!
    const selectedSpace = caps.spaces[0]
    expect(selectedSpace.playerObserverSources).toContainEqual(expect.objectContaining({ id: source, instanceId: instance, canConfigure: true }))
    expect(selectedSpace.playerObserverSources.find((value: { id: string }) => value.id === process.env.WF_STUDIO_MESH_DEBUG_OTHER_SOURCE)?.canConfigure).toBeUndefined()

    const scope = new URLSearchParams({ connection: 'observers', instance: caps.instanceId,
      source, sourceInstance: instance, world: caps.worldId, space: selectedSpace.id })
    const path = origin + '/studio/v1/observers/player'
    const control = path + '/control?' + scope
    const auditScope = new URLSearchParams(scope)
    auditScope.delete('source')
    auditScope.delete('sourceInstance')
    const auditURL = origin + '/studio/v1/admin/audit?' + auditScope
    const own = async () => {
      const response = await readWithoutThrottling(operator.request, path + '?' + scope + '&entity=' + entity)
      await expect(response).toBeOK()
      return response.json()
    }
    const baseline = await own()
    const history = new URL(origin + '/studio/v1/events?' + scope)
    history.searchParams.set('worker', source)
    history.searchParams.set('playerObserver', entity)
    const eventPage = await readWithoutThrottling(operator.request, history.href)
    expect(eventPage.ok()).toBe(true)
    expect((await viewer.request.get(history.href)).status()).toBe(403)
    history.searchParams.set('sourceInstance', 'former-player-gateway')
    expect((await readWithoutThrottling(operator.request, history.href)).status()).toBe(404)
    const revision = baseline.configuration.revision
    const body = { action: 'configure', entityId: entity, expectedRevision: revision, override: { radius: 4 } }
    const requestHeaders = { Origin: origin!, 'X-WorldFabric-Confirm-Player-Observer': [instance, 'configure', entity, revision].join('/') }

    const postRejected = (context: typeof operator, url = control, headers = requestHeaders) =>
      afterRateWindow(() => context.request.post(url, { data: body, headers }))
    expect((await postRejected(developer)).status()).toBe(403)
    expect((await postRejected(debugOperator)).status()).toBe(403)
    expect((await postRejected(operator, control, { ...requestHeaders, 'X-WorldFabric-Confirm-Player-Observer': '' })).status()).toBe(400)
    expect((await postRejected(operator, control, { ...requestHeaders, 'X-WorldFabric-Confirm-Player-Observer': [instance, 'reset', entity, revision].join('/') })).status()).toBe(400)

    const stale = new URL(control)
    const previous = 'former-player-gateway'
    stale.searchParams.set('sourceInstance', previous)
    expect((await postRejected(operator, stale.href, { ...requestHeaders,
      'X-WorldFabric-Confirm-Player-Observer': [previous, 'configure', entity, revision].join('/') })).status()).toBe(404)
    expect(await own()).toEqual(baseline)

    const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
    await inspector.getByRole('textbox', { name: 'Entity ID' }).fill(entity)
    await inspector.getByRole('button', { name: 'Find', exact: true }).click()
    const player = inspector.locator('.player-observer')
    await expect(player.getByTestId('player-observer-revision')).toHaveText(revision)
    await player.getByRole('button', { name: 'Edit player AOI' }).click()
    await player.getByLabel('Player entry radius').fill('4')
    let writes = 0
    page.on('request', (req) => {
      if (req.method() === 'POST' && new URL(req.url()).pathname === '/studio/v1/observers/player/control') writes++
    })
    page.once('dialog', (dialog) => dialog.dismiss())
    await player.getByRole('button', { name: 'Apply player AOI', exact: true }).click()
    expect(writes).toBe(0)
    expect(await own()).toEqual(baseline)

    page.once('dialog', (dialog) => dialog.accept())
    await page.getByLabel('Live world map').press('Enter')
    const configuredRevision = String(BigInt(revision) + 1n)
    await expect(player.getByTestId('player-observer-revision')).toHaveText(configuredRevision)
    expect(writes).toBe(1)
    const after = await own()
    expect(after.configuration.effective.radius).toBe(4)
    expect(after.membership).toEqual(baseline.membership)
    const gameplayObservation = process.env.WF_STUDIO_MESH_DEBUG_PLAYER_OBSERVATION!
    const distant = process.env.WF_STUDIO_MESH_DEBUG_MEMBER!
    expect(baseline.membership.visible).toContain(distant)
    await expect(player.getByTestId('player-observer-member-count')).toHaveText('Awaiting sample for this revision')
    await writeFile(gameplayObservation + '-shrink', '')
    await expect(player.getByTestId('player-observer-enter-left')).toHaveText(/^0 \/ [1-9]\d*$/, { timeout: 7000 })
    await player.getByText('Visible entity IDs').click()
    await expect(player.locator('.player-observer-members p')).not.toContainText('#' + distant)
    const shrunk = (await own()).membership
    expect(shrunk.configurationRevision).toBe(configuredRevision)
    expect(BigInt(shrunk.payloadBytes)).toBeGreaterThan(0n)
    await expect(player.getByTestId('player-observer-payload')).toHaveText(shrunk.payloadBytes + ' bytes')
    await expect(player.getByTestId('player-observer-worker-bytes')).toHaveText(shrunk.workerRead
      ? shrunk.workerRead.candidatePayloadBytes + ' bytes' : 'Unavailable')
    expect((await postRejected(operator)).status()).toBe(409)
    await page.screenshot({ path: testInfo.outputPath('production-player-aoi-accepted.png') })

    const scopedHistory = new URLSearchParams(scope)
    scopedHistory.set('worker', source)
    scopedHistory.set('playerObserver', entity)
    const acceptedEvents = await readWithoutThrottling(developer.request, origin + '/studio/v1/events?' + scopedHistory)
    await expect(acceptedEvents).toBeOK()
    const nativeConfiguration = (await acceptedEvents.json()).events.find((event: {
      type: string; payload: { configurationRevision?: string }
    }) => event.type === 'observer.configuration.changed' && event.payload.configurationRevision === configuredRevision)
    expect(nativeConfiguration).toMatchObject({ instanceId: instance, traceId: expect.stringMatching(/^[a-f0-9]{32}$/),
      operationId: expect.stringMatching(/^observer-[a-f0-9]{32}$/) })
    const scopedTrace = origin + '/studio/v1/traces/' + nativeConfiguration.traceId + '?' + scope
    expect((await operator.request.get(scopedTrace)).status()).toBe(403)

    const tracePage = await developer.newPage()
    await tracePage.goto(origin! + '/#/world')
    const traceInspector = tracePage.getByRole('complementary', { name: 'Entity Inspector' })
    await traceInspector.getByRole('textbox', { name: 'Entity ID' }).fill(entity)
    await traceInspector.getByRole('button', { name: 'Find', exact: true }).click()
    await expect(traceInspector.getByTestId('player-observer-revision')).toHaveText(configuredRevision)
    await expect(traceInspector.getByRole('button', { name: 'Edit player AOI' })).toHaveCount(0)
    await traceInspector.getByRole('button', { name: 'Player Observer history' }).click()
    const timeline = tracePage.getByRole('region', { name: 'Event Timeline' })
    const event = timeline.locator('details.event').filter({
      has: tracePage.getByText('observer.configuration.changed', { exact: true }),
    }).first()
    await event.locator('summary').click()
    expect(JSON.parse((await event.locator('pre').textContent())!)).toMatchObject({ traceId: nativeConfiguration.traceId, operationId: nativeConfiguration.operationId })
    const receivedTrace = tracePage.waitForResponse((response) => {
      const url = new URL(response.url())
      return url.pathname.endsWith('/traces/' + nativeConfiguration.traceId) && response.ok()
    })
    await event.getByRole('button', { name: 'Inspect trace' }).click()
    const traceHTTP = new URL((await receivedTrace).url())
    expect(traceHTTP.searchParams.get('source')).toBe(source)
    expect(traceHTTP.searchParams.get('sourceInstance')).toBe(instance)
    const explorer = tracePage.getByRole('region', { name: 'Trace Explorer' })
    await expect(explorer.getByText('mmo.observer.configure', { exact: true })).toBeVisible()
    await expect(explorer.getByRole('button', { name: 'Inspect entity #' + entity }).first()).toBeVisible()
    await tracePage.screenshot({ path: testInfo.outputPath('production-player-aoi-trace.png') })
    await explorer.getByRole('button', { name: 'Find related events' }).click()
    await expect(timeline.getByText('Player Observer #' + entity + ' history')).toBeVisible()
    await tracePage.close()

    // Keep the scoped control check outside the probe's shared one-second request window.
    await new Promise((resolve) => setTimeout(resolve, 1050))
    const resetResult = page.waitForResponse((response) => response.request().method() === 'POST' &&
      new URL(response.url()).pathname === '/studio/v1/observers/player/control')
    page.once('dialog', (dialog) => dialog.accept())
    await player.getByRole('button', { name: 'Reset player AOI', exact: true }).click()
    expect((await resetResult).status()).toBe(200)
    const resetRevision = String(BigInt(configuredRevision) + 1n)
    await expect(player.getByTestId('player-observer-revision')).toHaveText(resetRevision)
    expect((await own()).configuration.effective).toEqual(baseline.configuration.defaults)
    await writeFile(gameplayObservation + '-restore', '')
    await expect(player.getByTestId('player-observer-enter-left')).toHaveText(/^[1-9]\d* \/ 0$/, { timeout: 7000 })
    await expect(player.locator('.player-observer-members p')).toContainText('#' + distant)
    await page.screenshot({ path: testInfo.outputPath('production-player-aoi-restored-membership.png') })

    await page.getByRole('button', { name: 'Replay', exact: true }).click()
    const replay = page.getByLabel('Observation Replay')
    await expect(player.getByRole('button', { name: 'Edit player AOI' })).toHaveCount(0)
    await replay.getByLabel(`Include Player Observer #${entity} events`).check({ timeout: 5000 })
    await replay.getByRole('button', { name: 'Record viewport', exact: true }).click()
    await expect(replay.getByText(/recorded Observer events/)).toBeVisible()
    await replay.getByRole('button', { name: 'Stop recording', exact: true }).click()
    await expect(replay.getByTestId('recorded-observer-area')).toContainText(`Recorded Player AOI #${entity} · Revision ${resetRevision}`)
    await expect(replay.getByTestId('recorded-observer-area')).toContainText(source)
    await expect(replay.getByTestId('recorded-observer-members')).toBeVisible()
    const [playerDownload] = await Promise.all([
      page.waitForEvent('download'), replay.getByRole('button', { name: 'Export recording' }).click(),
    ])
    const playerArchive = testInfo.outputPath('mesh-player.observation.json')
    await playerDownload.saveAs(playerArchive)
    const playerEnvelope = JSON.parse(await readFile(playerArchive, 'utf8'))
    const archived = JSON.parse(playerEnvelope.data)
    const accepted = (await own()).membership
    expect(archived.entries[0].observer).toEqual(expect.objectContaining({
      id: entity, kind: 'player', revision: resetRevision, source: { id: source, instanceId: instance },
      members: accepted.visible, center: accepted.geometry.center,
    }))
    const native = archived.telemetry.filter((point: { kind: string }) => point.kind === 'events')
      .flatMap((point: { page: { events: object[] } }) => point.page.events)
    expect(native).toContainEqual(expect.objectContaining({
      type: 'aoi.enter', instanceId: instance,
      payload: expect.objectContaining({ scope: 'player_projection', observerEntity: entity }),
    }))
    await replay.locator('input[type="file"]').setInputFiles(playerArchive)
    await expect(replay.getByText('Integrity verified', { exact: false })).toBeVisible()
    await page.screenshot({ path: testInfo.outputPath('mesh-player-observer-replay.png') })

    const mixed = native.find((event: { type: string; instanceId: string; payload?: { scope: string } }) =>
      event.type === 'aoi.enter' && event.instanceId === instance && event.payload?.scope === 'player_projection')
    expect(mixed).toBeDefined()
    mixed.instanceId = 'former-player-gateway'
    playerEnvelope.data = JSON.stringify(archived)
    playerEnvelope.digest = createHash('sha256').update(playerEnvelope.data).digest('hex')
    const mismatchedPlayerArchive = testInfo.outputPath('mesh-player-mismatched-instance.json')
    await writeFile(mismatchedPlayerArchive, JSON.stringify(playerEnvelope))
    await replay.locator('input[type="file"]').setInputFiles(mismatchedPlayerArchive)
    await expect(replay.getByText('Recording mixes Player Observer source instances or IDs.')).toBeVisible()
    await page.getByRole('button', { name: 'Event Timeline', exact: true }).click()

    await player.getByRole('button', { name: 'Edit player AOI' }).click()
    await player.getByLabel('Player entry radius').fill('8')
    const concurrent = await connect('PLAYER_')
    try {
      const change = (action: 'configure' | 'reset', expectedRevision: string, override?: { radius: number }) =>
        concurrent.request.post(control, {
          data: { action, entityId: entity, expectedRevision, override },
          headers: { Origin: origin!, 'X-WorldFabric-Confirm-Player-Observer': [instance, action, entity, expectedRevision].join('/') },
        })
      expect((await change('configure', resetRevision, { radius: 9 })).ok()).toBe(true)
      const otherRevision = String(BigInt(resetRevision) + 1n)
      await expect(player.getByRole('alert')).toContainText('Runtime configuration is now revision ' + otherRevision)
      await expect(player.getByRole('button', { name: 'Apply player AOI', exact: true })).toBeDisabled()
      await expect(player.getByLabel('Player entry radius')).toHaveValue('8')
      await page.getByLabel('Live world map').press('Escape')
      await expect(player.getByLabel('Player entry radius')).toHaveCount(0)
      await expect(player.getByTestId('player-observer-radius')).toHaveText('9')
      expect((await change('reset', otherRevision)).ok()).toBe(true)
      await expect(player.getByTestId('player-observer-radius')).toHaveText(String(baseline.configuration.defaults.radius))
    } finally {
      await concurrent.close()
    }

    let backgroundReads = 0
    page.on('request', (req) => {
      if (req.method() === 'GET' && new URL(req.url()).pathname === '/studio/v1/observers/player') backgroundReads++
    })
    await player.getByText('Player Observer configuration', { exact: true }).click()
    await expect(player).not.toHaveAttribute('open', '')
    const closedReads = backgroundReads
    await page.waitForTimeout(2300)
    expect(backgroundReads).toBe(closedReads)

    const audit = await (await operator.request.get(auditURL)).json()
    expect(audit.map((entry: { status: number }) => entry.status).sort()).toEqual([200, 200, 200, 200, 409])
    expect(audit.every((entry: { playerObserver: object; debugObserver?: object }) => entry.playerObserver && !entry.debugObserver)).toBe(true)
    expect(JSON.stringify(audit)).not.toMatch(/membership|override/i)
    const debugAudit = await (await debugOperator.request.get(auditURL)).json()
    expect(debugAudit.some((entry: { playerObserver?: object }) => entry.playerObserver)).toBe(false)
  } finally {
    await operator.close()
    await developer.close()
    await debugOperator.close()
    await viewer.close()
  }
})

test('rejects a late Player Observer read after a real Gateway switch', async ({ browser }) => {
  const context = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin: origin!, certPath: process.env.WF_STUDIO_MESH_DEBUG_CERT!,
      keyPath: process.env.WF_STUDIO_MESH_DEBUG_KEY! }],
  })
  try {
    const page = await context.newPage()
    await page.goto(origin! + '/#/world')
    const entity = process.env.WF_STUDIO_MESH_DEBUG_PLAYER!
    const primary = process.env.WF_STUDIO_MESH_DEBUG_SOURCE!
    const secondary = process.env.WF_STUDIO_MESH_DEBUG_OTHER_SOURCE!
    const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
    await inspector.getByRole('textbox', { name: 'Entity ID' }).fill(entity)
    await inspector.getByRole('button', { name: 'Find', exact: true }).click()
    const player = inspector.locator('.player-observer')
    await expect(player.getByTestId('player-observer-revision')).toBeVisible()
    const sources = inspector.getByRole('combobox', { name: 'Player Observer source' })
    await expect(sources).toHaveValue(primary)

    let release!: () => void
    const gate = new Promise<void>((resolve) => { release = resolve })
    let readCompleted = false
    let deliveryAttempted = false
    let expectedMembership = ''
    const routePattern = (url: URL) => url.pathname === '/studio/v1/observers/player' && url.searchParams.get('source') === primary
    await page.route(routePattern, async (route) => {
      const response = await route.fetch()
      if (!response.ok()) throw new Error('The original Gateway did not return the real retained Player Observer.')
      const old = await response.json()
      expectedMembership = old.membership?.configurationRevision === old.configuration.revision
        ? String(old.membership.visible.length) : 'Awaiting sample for this revision'
      readCompleted = true
      await gate
      // A canceled request can no longer accept a response body.
      await route.fulfill({ response }).catch(() => {})
      deliveryAttempted = true
    }, { times: 1 })
    try {
      await expect.poll(() => readCompleted).toBe(true)
      await sources.selectOption(secondary)
      await expect(player.getByRole('alert')).toContainText(/not found/i)
      await expect(player.getByTestId('player-observer-revision')).toHaveCount(0)
    } finally {
      release()
    }
    await expect.poll(() => deliveryAttempted).toBe(true)
    await expect(player.getByRole('alert')).toContainText(/not found/i)
    await expect(player.getByTestId('player-observer-member-count')).toHaveCount(0)

    await sources.selectOption(primary)
    await expect(player.getByTestId('player-observer-revision')).toBeVisible()
    await expect(player.getByTestId('player-observer-member-count')).toHaveText(expectedMembership)
  } finally {
    await context.close()
  }
})
