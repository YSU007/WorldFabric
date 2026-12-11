import { test, expect } from '@playwright/test'
import type { RuntimeEvent } from '../src/protocol'

test('an authorized Production operator confirms a real durable topology cancellation', async ({ browser }, info) => {
  const origin = process.env.WF_STUDIO_PRODUCTION_ORIGIN!
  const change = process.env.WF_STUDIO_CONTROL_CHANGE!
  const client = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_CONTROL_CERT!, keyPath: process.env.WF_STUDIO_CONTROL_KEY! }],
  })
  const page = await client.newPage()
  await page.goto(origin + '/')
  await page.getByRole('navigation', { name: 'Workspaces' }).getByRole('link', { name: 'Administration', exact: true }).click()
  const connections = page.getByRole('list', { name: 'Connections' })
  await connections.getByRole('button', { name: 'Select connection', exact: true }).first().click()
  const target = page.getByRole('region', { name: 'Current operation target' })
  await expect(target.locator('dd')).toHaveCount(3)
  await target.getByRole('link', { name: 'World Administration', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'World Administration', level: 1 })).toBeVisible()
  const active = page.getByRole('region', { name: 'Active topology change' })
  const topology = '**/studio/v1/admin/topology?**'
  await page.route(topology, (route) => {
    const requested = new URL(route.request().url())
    requested.searchParams.set('world', 'ungranted-administration-world')
    return route.continue({ url: requested.toString() })
  })
  const rejectedTopology = await page.waitForResponse((response) =>
    new URL(response.url()).pathname === '/studio/v1/admin/topology' && response.status() === 403)
  expect(await rejectedTopology.json()).toMatchObject({ code: 'permission_denied' })
  await expect(active.getByRole('alert')).toBeVisible()
  await expect(active.getByText(change, { exact: true })).toHaveCount(0)
  await expect(active.getByRole('button', { name: 'Cancel topology change' })).toHaveCount(0)
  const recoveredTopology = page.waitForResponse((response) =>
    new URL(response.url()).pathname === '/studio/v1/admin/topology' && response.ok())
  await page.unroute(topology)
  const cancellationURL = new URL((await recoveredTopology).url())
  cancellationURL.pathname = '/studio/v1/admin/control'
  const validCancellation = JSON.stringify({ action: 'cancel-topology', changeId: change, confirmChangeId: change })
  const refusedBodies = [
    { data: JSON.stringify({ action: 'cancel-topology', changeId: change, confirmChangeId: change, unknownField: 'fixture' }),
      status: 400, code: 'invalid_query' },
    { data: validCancellation + '{}', status: 400, code: 'invalid_query' },
    { data: validCancellation + ' '.repeat(2048), status: 403, code: 'permission_denied' },
  ]
  for (const { data, status, code } of refusedBodies) {
    const refused = await client.request.post(cancellationURL.href, {
      data, headers: { Origin: origin, 'Content-Type': 'application/json' },
    })
    expect(refused.status()).toBe(status)
    expect(await refused.json()).toMatchObject({ code })
  }
  await expect(active.getByText(change, { exact: true })).toBeVisible()
  await expect(page.getByRole('region', { name: 'Operation history' }).getByRole('row')
    .filter({ hasText: 'browser-operator' })).toHaveCount(0)
  await active.getByRole('button', { name: 'Cancel topology change' }).click()
  const cancel = active.getByRole('button', { name: 'Confirm cancellation' })
  await expect(cancel).toBeDisabled()
  await page.screenshot({ path: info.outputPath('administration-operation-review-en.png') })
  await active.getByLabel('Type ' + change + ' to confirm').fill('different-target')
  await expect(cancel).toBeDisabled()
  await page.getByRole('combobox', { name: 'Language', exact: true }).selectOption('zh-CN')
  const chineseActive = page.getByRole('region', { name: '正在执行的拓扑变更' })
  const confirmation = chineseActive.getByLabel('输入 ' + change + ' 确认')
  await expect(confirmation).toHaveValue('different-target')
  const confirmCancel = chineseActive.getByRole('button', { name: '确认取消' })
  await expect(confirmCancel).toBeDisabled()
  await page.screenshot({ path: info.outputPath('administration-operation-review-zh.png') })
  await confirmation.fill(change)
  const outcome = page.waitForResponse((response) => response.request().method() === 'POST' && response.url().includes('/admin/control?'))
  await confirmCancel.click()
  expect((await outcome).status()).toBe(200)
  await expect(page.getByText(/已取消.*中的变更/)).toContainText(change)
  const chineseHistory = page.getByRole('region', { name: '操作审计' })
  await expect(chineseHistory.getByRole('row').filter({ hasText: 'browser-operator' })).toContainText(change)
  await page.screenshot({ path: info.outputPath('administration-audited-result-zh.png') })
  await page.getByRole('combobox', { name: '语言', exact: true }).selectOption('en-US')
  await expect(page.getByText('Canceled ' + change, { exact: false })).toBeVisible()
  await expect(active.getByText('No active topology change.')).toBeVisible()
  const history = page.getByRole('region', { name: 'Operation history' })
  const row = history.getByRole('row').filter({ hasText: 'browser-operator' })
  await expect(row.getByText(change, { exact: true })).toBeVisible()
  await expect(row.getByText('200', { exact: true })).toBeVisible()
  await page.screenshot({ path: info.outputPath('administration-audited-result-en.png') })

  const audit = '**/studio/v1/admin/audit?**'
  await page.route(audit, (route) => {
    const requested = new URL(route.request().url())
    requested.searchParams.set('world', 'ungranted-administration-world')
    return route.continue({ url: requested.toString() })
  })
  const rejectedAudit = await page.waitForResponse((response) =>
    new URL(response.url()).pathname === '/studio/v1/admin/audit' && response.status() === 403)
  expect(await rejectedAudit.json()).toMatchObject({ code: 'permission_denied' })
  await expect(history.getByRole('alert')).toBeVisible()
  await expect(row).toHaveCount(0)
  await expect(active.getByRole('status')).toHaveText('No active topology change.')
  await page.unroute(audit)
  await expect(row.getByText(change, { exact: true })).toBeVisible()
  await expect(history.getByRole('alert')).toHaveCount(0)

  await client.close()
})

test('an explicitly authorized Production operator confirms and traces a Sticky authority offload', async ({ browser }) => {
  test.skip(!process.env.WF_STUDIO_OFFLOAD_ENTITY, 'Requires a disposable Sticky Mesh and mTLS certificates.')
  const origin = process.env.WF_STUDIO_PRODUCTION_ORIGIN!
  const id = process.env.WF_STUDIO_OFFLOAD_ENTITY!
  const operator = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_CONTROL_CERT!, keyPath: process.env.WF_STUDIO_CONTROL_KEY! }],
  })
  const legacy = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_OFFLOAD_VIEWER_CERT!, keyPath: process.env.WF_STUDIO_OFFLOAD_VIEWER_KEY! }],
  })
  const viewerPage = await legacy.newPage()
  await viewerPage.goto(origin + '/#/world')
  await viewerPage.getByRole('button', { name: 'World Administration' }).click()
  await expect(viewerPage.getByText('Read-only access', { exact: true })).toBeVisible()
  await expect(viewerPage.getByRole('region', { name: 'Sticky authority offload' })).toHaveCount(0)
  const rejected = await viewerPage.evaluate(async (id) => {
    const cap = await (await fetch('/studio/v1/capabilities?connection=sticky')).json()
    const query = new URLSearchParams({ connection: 'sticky', world: cap.worldId, space: cap.spaces[0].id, instance: cap.instanceId })
    const target = { entityId: id, sourceEpoch: '1', targetWorker: 'east', targetCell: 'east' }
    const response = await fetch('/studio/v1/admin/authority-offload?' + query, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ ...target, confirm: target, migrationId: 'unauthorized-studio-offload' }),
    })
    return response.status
  }, id)
  expect(rejected).toBe(403)
  await legacy.close()

  const page = await operator.newPage()
  await page.goto(origin + '/#/world')
  await page.getByRole('button', { name: 'World Administration' }).click()
  const operation = page.getByRole('region', { name: 'Sticky authority offload' })
  await expect(operation).toBeVisible()
  await operation.getByLabel('Entity ID').fill('invalid')
  await expect(operation.getByRole('button', { name: 'Inspect authority' })).toBeDisabled()
  await operation.getByLabel('Entity ID').fill(id)
  await operation.getByRole('button', { name: 'Inspect authority' }).click()
  await expect(operation.getByText('west', { exact: true })).toHaveCount(3)
  await operation.getByLabel('Destination Cell and Worker').selectOption('east')
  await operation.getByRole('button', { name: 'Prepare authority offload' }).click()
  const confirm = operation.getByRole('button', { name: 'Confirm offload' })
  await expect(confirm).toBeDisabled()
  const confirmation = operation.getByLabel('Type ' + id + ' 1 east/east to confirm')
  await confirmation.fill(id + ' 1 west/west')
  await expect(confirm).toBeDisabled()
  await confirmation.fill(id + ' 1 east/east')
  const response = page.waitForResponse((candidate) =>
    candidate.request().method() === 'POST' && candidate.url().includes('/admin/authority-offload?'))
  await confirm.click()
  const accepted = await response
  expect(accepted.status(), await accepted.text()).toBe(200)
  const receipt = await accepted.json()
  expect(receipt).toMatchObject({ outcome: 'committed', entityId: id, targetEpoch: '2', sourceWorker: 'west', targetWorker: 'east' })
  await expect(operation.getByRole('status').getByText('Entity ' + id + ' moved to east at Epoch 2.', { exact: false })).toBeVisible()
  const history = page.getByRole('region', { name: 'Operation history' })
  const row = history.getByRole('row').filter({ hasText: 'authority-operator' })
  await expect(row.getByText('#' + id + ' · east/east', { exact: true })).toBeVisible()
  await expect(row.getByText('committed', { exact: true })).toBeVisible()
  await operation.getByRole('button', { name: 'Inspect migration events' }).click()
  await expect(page.getByLabel('Event scope filter')).toHaveValue(receipt.runtimeMigrationId)
  const prepared = page.locator('details.event > summary').filter({ hasText: 'authority.handoff.stage · PREPARING' })
  await expect(prepared.getByText('Runtime', { exact: true })).toBeVisible()

  // The source and destination can race to commit. Read both journals through the cluster connection.
  await page.getByRole('combobox', { name: 'Management connection' }).selectOption('sticky-observation')
  const timeline = page.getByRole('region', { name: 'Event Timeline' })
  await timeline.getByLabel('Event scope field').selectOption('migrationId')
  await timeline.getByLabel('Event scope filter').fill(receipt.runtimeMigrationId)
  const commit = timeline.locator('details.event').filter({
    has: page.getByText('authority.handoff.stage · COMMITTED', { exact: true }),
  })
  await expect(commit.getByText('Runtime', { exact: true })).toBeVisible()
  await commit.locator('summary').click()
  await expect(commit.locator('pre')).toContainText('"revision": "' + receipt.revision + '"')
  await operator.close()
})

test('drains a Worker in Production with exact confirmation and a native topology receipt', async ({ browser }) => {
  test.skip(!process.env.WF_STUDIO_DRAIN_VERSION, 'Requires a disposable mesh with a staged topology store.')
  const origin = process.env.WF_STUDIO_PRODUCTION_ORIGIN!
  const version = process.env.WF_STUDIO_DRAIN_VERSION!
  const operator = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_CONTROL_CERT!, keyPath: process.env.WF_STUDIO_CONTROL_KEY! }],
  })
  const legacy = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{
      origin, certPath: process.env.WF_STUDIO_DRAIN_LEGACY_CERT!, keyPath: process.env.WF_STUDIO_DRAIN_LEGACY_KEY!,
    }],
  })
  const legacyPage = await legacy.newPage()
  await legacyPage.goto(origin + '/#/world')
  await legacyPage.getByRole('button', { name: 'World Administration' }).click()
  await expect(legacyPage.getByRole('region', { name: 'Worker maintenance' })).toHaveCount(0)
  const denied = await legacyPage.evaluate(async (expectedVersion) => {
    const caps = await (await fetch('/studio/v1/capabilities?connection=drain')).json()
    const query = new URLSearchParams({ connection: 'drain', world: caps.worldId, space: caps.spaces[0].id, instance: caps.instanceId })
    const command = { expectedVersion, sourceWorker: 'west', sourceCell: 'west', targetWorker: 'east', targetCell: 'east' }
    return (await fetch('/studio/v1/admin/node-drain?' + query, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ ...command, requestId: 'unauthorized-drain', confirm: command }),
    })).status
  }, version)
  expect(denied).toBe(403)
  await legacy.close()

  const page = await operator.newPage()
  await page.goto(origin + '/#/world')
  await page.getByRole('button', { name: 'World Administration' }).click()
  const maintenance = page.getByRole('region', { name: 'Worker maintenance' })
  await expect(maintenance).toBeVisible()
  await maintenance.getByLabel('Source Cell').selectOption('west')
  await maintenance.getByLabel('Destination Cell').selectOption('east')
  await maintenance.getByRole('button', { name: 'Review drain' }).click()
  await expect(maintenance.getByText(/affected Cells can be temporarily unavailable/)).toBeVisible()
  const confirm = maintenance.getByRole('button', { name: 'Confirm drain' })
  await maintenance.getByLabel('Drain confirmation').fill(version + '/east/east/west/west')
  await expect(confirm).toBeDisabled()
  await maintenance.getByLabel('Drain confirmation').fill(version + '/west/west/east/east')
  const outcome = page.waitForResponse((response) => response.request().method() === 'POST' && response.url().includes('/admin/node-drain?'))
  await confirm.click()
  const result = await outcome
  expect(result.status(), await result.text()).toBe(200)
  const receipt = await result.json()
  expect(receipt).toMatchObject({ outcome: 'drained', sourceWorker: 'west', targetWorker: 'east', topologyVersion: String(BigInt(version) + 1n) })
  await expect(maintenance.getByRole('status')).toContainText('Drained west/west into east/east')
  const history = page.getByRole('region', { name: 'Operation history' })
  await expect(history.getByRole('row').filter({ hasText: 'drain-operator' })).toContainText('drained')
  await maintenance.getByRole('button', { name: 'View drain event' }).click()
  await expect(page.getByLabel('Event scope filter')).toHaveValue(receipt.changeId)
  // The Worker that reconciles the staged drain can publish before the control issuer.
  const connections = ['drain', 'drain-observer-west']
  const eventSources = await Promise.all(connections.map(async (connection) => {
    const capabilities = await page.request.get(origin + '/studio/v1/capabilities?' + new URLSearchParams({ connection }))
    await expect(capabilities).toBeOK()
    const { instanceId, worldId, spaces } = await capabilities.json()
    const query = new URLSearchParams({
      connection, instance: instanceId, world: worldId, space: spaces[0].id,
      type: 'topology.geometry.published', correlation: receipt.changeId,
    })
    return { connection, url: origin + '/studio/v1/events?' + query }
  }))
  let publisher = ''
  await expect.poll(async () => {
    for (const source of eventSources) {
      const response = await page.request.get(source.url)
      if (!response.ok()) continue
      const { events } = await response.json() as { events?: RuntimeEvent[] }
      if (events?.some((event) => event.type === 'topology.geometry.published' &&
        event.eventOrigin === 'native.runtime' && event.correlationId === receipt.changeId)) {
        publisher = source.connection
        return publisher
      }
    }
    return ''
  }).toBeTruthy()
  if (process.env.WF_STUDIO_DRAIN_RECOVERY_WRITER === '1') {
    expect(publisher).toBe('drain-observer-west')
  }
  if (publisher !== 'drain') {
    await page.getByRole('combobox', { name: 'Management connection' }).selectOption(publisher)
    await page.getByLabel('Event scope field').selectOption('correlationId')
    await page.getByLabel('Event scope filter').fill(receipt.changeId)
  }
  const published = page.locator('details.event').filter({
    has: page.locator('summary').getByText('topology.geometry.published', { exact: true }),
  })
  await expect(published.getByText('Runtime', { exact: true })).toBeVisible()
  await published.locator('summary').click()
  expect(JSON.parse((await published.locator('pre').textContent())!)).toMatchObject({
    eventOrigin: 'native.runtime', correlationId: receipt.changeId, topologyVersion: receipt.topologyVersion,
  })
  await operator.close()
})

test('removes a confirmed entity in Production and keeps its durable receipt', async ({ browser }) => {
  test.skip(!process.env.WF_STUDIO_DESPAWN_CONFIRM, 'Requires a disposable durable Mesh and mTLS certificates.')
  const origin = process.env.WF_STUDIO_PRODUCTION_ORIGIN!
  const confirm = process.env.WF_STUDIO_DESPAWN_CONFIRM!
  const [entityId, workerId, cellId, expectedEpoch, expectedVersion] = confirm.split('/')
  const target = { entityId, workerId, cellId, expectedEpoch, expectedVersion }
  const operator = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_CONTROL_CERT!, keyPath: process.env.WF_STUDIO_CONTROL_KEY! }],
  })
  const other = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_DESPAWN_OTHER_CERT!, keyPath: process.env.WF_STUDIO_DESPAWN_OTHER_KEY! }],
  })
  try {
    const capabilityReply = await operator.request.get(origin + '/studio/v1/capabilities?connection=entities')
    await expect(capabilityReply).toBeOK()
    const capability = await capabilityReply.json()
    expect(capability.control).toEqual(['despawn-entity'])
    const query = new URLSearchParams({ connection: 'entities', world: capability.worldId,
      space: capability.spaces[0].id, instance: capability.instanceId })
    const url = origin + '/studio/v1/admin/entity-despawn?' + query
    const denied = await other.request.post(url, {
      headers: { Origin: origin }, data: { ...target, requestId: 'ungranted-removal', confirm: target },
    })
    expect(denied.status()).toBe(403)

    const page = await operator.newPage()
    await page.goto(origin + '/#/world')
    await page.getByRole('button', { name: 'World Administration' }).click()
    const removal = page.getByRole('region', { name: 'Entity removal' })
    await removal.getByLabel('Entity ID').fill(entityId)
    await removal.getByRole('button', { name: 'Inspect removal target' }).click()
    await removal.getByRole('button', { name: 'Prepare entity removal' }).click()
    const submit = removal.getByRole('button', { name: 'Confirm entity removal' })
    const confirmation = removal.getByLabel('Type ' + confirm + ' to confirm')
    await confirmation.fill(confirm + '/other')
    await expect(submit).toBeDisabled()
    await confirmation.fill(confirm)
    const posted = page.waitForResponse((response) => response.request().method() === 'POST' && response.url().includes('/admin/entity-despawn?'))
    await submit.click()
    const response = await posted
    expect(response.status()).toBe(200)
    const receipt = await response.json()
    expect(receipt).toMatchObject({ ...target, outcome: 'despawned', revision: expect.stringMatching(/^[1-9][0-9]*$/) })
    await expect(removal.getByText('Entity #' + entityId + ' removed at revision ' + receipt.revision, { exact: false })).toBeVisible()
    const history = page.getByRole('region', { name: 'Operation history' })
    await expect(history.getByRole('row').filter({ hasText: '#'+entityId }).getByText('despawned', { exact: true })).toBeVisible()
    expect((await operator.request.get(origin + '/studio/v1/entity/' + entityId + '?' + query)).status()).toBe(404)
  } finally {
    await operator.close()
    await other.close()
  }
})

test('opens an authorized limited trace capture and shows the Worker receipt', async ({ browser }) => {
  test.skip(process.env.WF_STUDIO_TRACE_CAPTURE_BROWSER !== '1', 'Requires a disposable production trace capture Worker.')
  const origin = process.env.WF_STUDIO_PRODUCTION_ORIGIN!
  const operator = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_CONTROL_CERT!, keyPath: process.env.WF_STUDIO_CONTROL_KEY! }],
  })
  const ungranted = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_TRACE_OTHER_CERT!, keyPath: process.env.WF_STUDIO_TRACE_OTHER_KEY! }],
  })
  const restricted = await ungranted.newPage()
  await restricted.goto(origin + '/#/world')
  await restricted.getByRole('button', { name: 'World Administration' }).click()
  await expect(restricted.getByRole('region', { name: 'Worker trace capture' })).toHaveCount(0)
  const denied = await restricted.evaluate(async () => {
    const capability = await (await fetch('/studio/v1/capabilities?connection=tracing')).json()
    const params = new URLSearchParams({ connection: 'tracing', world: capability.worldId, space: capability.spaces[0].id,
      instance: capability.instanceId })
    const target = { workerId: 'east', durationSeconds: 10 }
    const response = await fetch('/studio/v1/admin/trace-capture?' + params, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ ...target, confirm: target, requestId: 'ungranted-trace-window' }),
    })
    return response.status
  })
  expect(denied).toBe(403)
  await ungranted.close()

  const page = await operator.newPage()
  await page.goto(origin + '/#/world')
  await page.getByRole('button', { name: 'World Administration' }).click()
  const capture = page.getByRole('region', { name: 'Worker trace capture' })
  await expect(capture.getByRole('button', { name: 'Start trace capture' })).toBeDisabled()
  await capture.getByLabel('Duration (seconds)').fill('10')
  await capture.getByLabel('Type east/10 to confirm').fill('west/10')
  await expect(capture.getByRole('button', { name: 'Start trace capture' })).toBeDisabled()
  await capture.getByLabel('Type east/10 to confirm').fill('east/10')
  const response = page.waitForResponse((value) => value.request().method() === 'POST' && value.url().includes('/admin/trace-capture?'))
  await capture.getByRole('button', { name: 'Start trace capture' }).click()
  const reply = await response
  expect(reply.status(), await reply.text()).toBe(200)
  const result = await reply.json()
  expect(result).toMatchObject({ workerId: 'east', durationSeconds: 10, outcome: 'started' })
  expect(Date.parse(result.endsAt) - Date.parse(result.startedAt)).toBe(10_000)
  await expect(capture.getByRole('status')).toHaveText(/^Trace capture active until/)
  const history = page.getByRole('region', { name: 'Operation history' })
  const row = history.getByRole('row').filter({ hasText: 'trace-browser' })
  await expect(row.getByText('east · 10 s', { exact: true })).toBeVisible()
  await expect(row.getByText('started', { exact: true })).toBeVisible()
  await operator.close()
})

test('verifies a production observation archive and opens the real Replay', async ({ browser }) => {
  test.skip(process.env.WF_STUDIO_MANAGED_RECORDING_BROWSER !== '1', 'Requires a disposable production recording Worker.')
  const origin = process.env.WF_STUDIO_PRODUCTION_ORIGIN!
  const operator = await browser.newContext({ ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_CONTROL_CERT!, keyPath: process.env.WF_STUDIO_CONTROL_KEY! }],
  })
  const other = await browser.newContext({ ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_RECORDING_OTHER_CERT!, keyPath: process.env.WF_STUDIO_RECORDING_OTHER_KEY! }],
  })
  try {
    const restricted = await other.newPage()
    await restricted.goto(origin + '/#/world')
    await restricted.getByRole('button', { name: 'World Administration' }).click()
    await expect(restricted.getByRole('region', { name: 'Worker observation recording' })).toHaveCount(0)
    const status = await restricted.evaluate(async () => {
      const caps = await (await fetch('/studio/v1/capabilities?connection=recording')).json()
      const query = new URLSearchParams({ connection: 'recording', world: caps.worldId, space: caps.spaces[0].id, instance: caps.instanceId })
      const target = { workerId: 'west', bounds: { Min: { X: -10, Y: -2 }, Max: { X: -6, Y: 2 } }, frames: 4, intervalMillis: 250 }
      return (await fetch('/studio/v1/admin/recording-capture?' + query, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ ...target, confirm: target, requestId: 'unauthorized-browser' }),
      })).status
    })
    expect(status).toBe(403)

    const page = await operator.newPage()
    await page.goto(origin + '/#/world')
    await page.getByRole('button', { name: 'World Administration' }).click()
    const capture = page.getByRole('region', { name: 'Worker observation recording' })
    const submit = capture.getByRole('button', { name: 'Capture observation' })
    await expect(submit).toBeDisabled()
    await capture.getByLabel('Viewport bounds').fill('-10,-2,-6,2')
    const confirm = capture.getByLabel('Type west/-10,-2,-6,2/4 to confirm')
    await confirm.fill('east/-10,-2,-6,2/4')
    await expect(submit).toBeDisabled()
    await confirm.fill('west/-10,-2,-6,2/4')
    await submit.click()
    const replay = page.getByRole('region', { name: 'Observation Replay' })
    await expect(replay.getByText(/Integrity verified/)).toBeVisible()
    await expect(replay.getByText('4 recorded frames', { exact: true })).toBeVisible()
    await replay.getByLabel('Recorded entity').selectOption(process.env.WF_STUDIO_RECORDING_ENTITY!)
    await replay.getByLabel('Replay position').fill('3')
    await expect(replay.getByText(/Authority west · Epoch/)).toBeVisible()
    await page.getByRole('button', { name: 'World Administration' }).click()
    const history = page.getByRole('region', { name: 'Operation history' })
    const row = history.getByRole('row').filter({ hasText: 'browser-recording-operator' })
    await expect(row.getByText('captured', { exact: true })).toBeVisible()
    await expect(row.getByText('west · 4 frames', { exact: true })).toBeVisible()
  } finally {
    await operator.close()
    await other.close()
  }
})

test('replaces a failed topology target in Production with an independently granted action', async ({ browser }) => {
  test.skip(!process.env.WF_STUDIO_RETARGET_RESTRICTED_CERT, 'Requires a disposable staged geometry transition.')
  const origin = process.env.WF_STUDIO_PRODUCTION_ORIGIN!
  const changeId = 'staged-native-retarget-lease'
  const failedWorker = 'middle'
  const replacementWorker = 'middle-spare'
  const target = { changeId, failedWorker, replacementWorker }
  const restricted = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_RETARGET_RESTRICTED_CERT!,
      keyPath: process.env.WF_STUDIO_RETARGET_RESTRICTED_KEY! }],
  })
  const blocked = await restricted.newPage()
  await blocked.goto(origin + '/#/world')
  await blocked.getByRole('button', { name: 'World Administration' }).click()
  await expect(blocked.getByText(changeId, { exact: true })).toBeVisible()
  await expect(blocked.getByRole('region', { name: 'Replace topology target' })).toHaveCount(0)
  expect(await blocked.evaluate(async (target) => {
    const cap = await (await fetch('/studio/v1/capabilities?connection=geometry')).json()
    const query = new URLSearchParams({ connection: 'geometry', world: cap.worldId, space: cap.spaces[0].id, instance: cap.instanceId })
    return (await fetch('/studio/v1/admin/topology-retarget?' + query, {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ ...target, confirm: target }),
    })).status
  }, target)).toBe(403)
  await restricted.close()

  const operator = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_CONTROL_CERT!, keyPath: process.env.WF_STUDIO_CONTROL_KEY! }],
  })
  const page = await operator.newPage()
  await page.goto(origin + '/#/world')
  await page.getByRole('button', { name: 'World Administration' }).click()
  await expect(page.getByText(changeId, { exact: true })).toBeVisible()
  expect(await page.evaluate(async (target) => {
    const cap = await (await fetch('/studio/v1/capabilities?connection=geometry')).json()
    const query = new URLSearchParams({ connection: 'geometry', world: cap.worldId, space: cap.spaces[0].id, instance: cap.instanceId })
    return (await fetch('/studio/v1/admin/topology-retarget?' + query, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ ...target, confirm: { ...target, replacementWorker: 'east' } }),
    })).status
  }, target)).toBe(400)
  const form = page.getByRole('region', { name: 'Replace topology target' })
  await form.getByLabel('Failed destination Worker').fill(failedWorker)
  await form.getByLabel('Replacement Worker').fill(replacementWorker)
  const submit = form.getByRole('button', { name: 'Replace target', exact: true })
  const confirm = form.getByLabel('Confirm topology target replacement')
  await confirm.fill(JSON.stringify([changeId, failedWorker, 'east']))
  await expect(submit).toBeDisabled()
  await confirm.fill(JSON.stringify([changeId, failedWorker, replacementWorker]))
  const response = page.waitForResponse((next) => next.url().includes('/admin/topology-retarget?') && next.request().method() === 'POST')
  await submit.click()
  const reply = await response
  expect(reply.status()).toBe(200)
  expect(await reply.json()).toMatchObject({ ...target, outcome: 'retargeted' })
  await expect(page.getByText('Replacement recorded for ' + changeId, { exact: false })).toBeVisible()
  const entry = page.getByRole('region', { name: 'Operation history' }).getByRole('row').filter({ hasText: 'retarget-operator' })
  await expect(entry.getByText('middle → middle-spare', { exact: true })).toBeVisible()
  await expect(entry.getByText('retargeted', { exact: true })).toBeVisible()
  await page.getByRole('button', { name: 'Inspect nodes' }).click()
  const topology = page.getByRole('region', { name: 'Cluster topology' })
  const east = topology.getByRole('article', { name: 'Worker east', exact: true })
  await expect(east.getByText('Ready', { exact: true })).toBeVisible()
  await expect(east.getByRole('button', { name: 'Metrics', exact: true })).toBeEnabled()
  await operator.close()
})

test('publishes a reviewed topology plan with explicit confirmation and an operation receipt', async ({ browser }) => {
  const filename = process.env.WF_STUDIO_TOPOLOGY_PLAN
  test.skip(!filename, 'Requires a disposable persistent topology and a reviewed plan.')
  const { readFile } = await import('node:fs/promises')
  const source = await readFile(filename!, 'utf8')
  const plan = JSON.parse(source)
  const origin = process.env.WF_STUDIO_PRODUCTION_ORIGIN!
  const restricted = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_RETARGET_RESTRICTED_CERT!,
      keyPath: process.env.WF_STUDIO_RETARGET_RESTRICTED_KEY! }],
  })
  const other = await restricted.newPage()
  await other.goto(origin + '/#/world')
  await other.getByRole('button', { name: 'World Administration' }).click()
  await expect(other.getByRole('region', { name: 'Publish topology' })).toHaveCount(0)
  const denied = await other.evaluate(async (plan) => {
    const caps = await (await fetch('/studio/v1/capabilities?connection=geometry')).json()
    const scope = new URLSearchParams({
      connection: 'geometry', world: caps.worldId, space: caps.spaces[0].id, instance: caps.instanceId,
    })
    const response = await fetch('/studio/v1/admin/topology-apply?' + scope, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ plan, confirm: plan }),
    })
    return response.status
  }, plan)
  expect(denied).toBe(403)
  await restricted.close()

  const operator = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_CONTROL_CERT!, keyPath: process.env.WF_STUDIO_CONTROL_KEY! }],
  })
  const page = await operator.newPage()
  await page.goto(origin + '/#/world')
  await page.getByRole('button', { name: 'World Administration' }).click()
  const form = page.getByRole('region', { name: 'Publish topology' })
  await form.getByLabel('Topology plan JSON').fill(source)
  await expect(form.getByRole('table', { name: 'Proposed assignments' }).getByRole('row')).toHaveCount(plan.assignments.length + 1)
  await expect(form.getByText('Expected version ' + plan.expectedVersion)).toBeVisible()
  const confirm = form.getByLabel('Confirm topology publication')
  const submit = form.getByRole('button', { name: 'Publish topology' })
  await confirm.fill('wrong-change')
  await expect(submit).toBeDisabled()
  await confirm.fill(plan.changeId)
  await expect(submit).toBeEnabled()
  await form.getByLabel('Topology plan JSON').fill(source + '\n')
  await expect(submit).toBeDisabled()
  await confirm.fill(plan.changeId)
  const publication = '**/studio/v1/admin/topology-apply?**'
  const receipts: unknown[] = []
  // The request reaches the real mTLS Studio and durable Runtime.
  await page.route(publication, async (route) => {
    const accepted = await route.fetch({ maxRetries: 0 })
    receipts.push({ status: accepted.status(), receipt: await accepted.json() })
    await route.abort('connectionreset')
  }, { times: 1 })
  await submit.click()
  await expect(form.getByRole('alert')).toHaveText(/Publication outcome is unconfirmed/)
  const expected = (BigInt(plan.expectedVersion) + 1n).toString()
  expect(receipts).toEqual([{ status: 200, receipt: expect.objectContaining({
    changeId: plan.changeId, topologyVersion: expected, outcome: 'published',
  }) }])

  const response = page.waitForResponse((next) => next.url().includes('/admin/topology-apply?') && next.request().method() === 'POST')
  await form.getByRole('button', { name: 'Check publication result' }).click()
  const accepted = await response
  expect(accepted.status(), await accepted.text()).toBe(200)
  expect([{ status: accepted.status(), receipt: await accepted.json() }]).toEqual(receipts)
  await expect(form.getByRole('status')).toContainText('Published ' + plan.changeId + ' at version ' + expected)
  const history = page.getByRole('region', { name: 'Operation history' }).getByRole('row').filter({ hasText: 'apply-operator' })
  await expect(history.getByText('published', { exact: true })).toHaveCount(2)
  await expect(history.getByText(plan.changeId + ' · ' + plan.assignments.length + ' cells')).toHaveCount(2)
  await operator.close()
})

test('reserves an exact Worker placement with durable Runtime admission and audit', async ({ browser }) => {
  const encoded = process.env.WF_STUDIO_ADMISSION_TARGET
  test.skip(!encoded, 'Requires an owned isolated durable Worker cluster.')
  const target = JSON.parse(encoded!)
  const origin = process.env.WF_STUDIO_PRODUCTION_ORIGIN!
  const restricted = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_RETARGET_RESTRICTED_CERT!,
      keyPath: process.env.WF_STUDIO_RETARGET_RESTRICTED_KEY! }],
  })
  try {
    const page = await restricted.newPage()
    await page.goto(origin + '/#/world')
    await page.getByRole('button', { name: 'World Administration' }).click()
    await expect(page.getByRole('region', { name: 'Admit Worker' })).toHaveCount(0)
  } finally {
    await restricted.close()
  }
  const operator = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_CONTROL_CERT!, keyPath: process.env.WF_STUDIO_CONTROL_KEY! }],
  })
  try {
    const page = await operator.newPage()
    await page.goto(origin + '/#/world')
    await page.getByRole('button', { name: 'World Administration' }).click()
    const panel = page.getByRole('region', { name: 'Admit Worker' })
    await panel.getByLabel('New Worker ID').fill(target.workerId)
    await panel.getByLabel('Reserved Cell ID').fill(target.cellId)
    await panel.getByLabel('Failure domain').fill(target.zone)
    await panel.getByRole('button', { name: 'Review admission' }).click()
    await expect(panel.getByText(target.workerId + ' / ' + target.cellId + ' / ' + target.zone)).toBeVisible()
    const confirmation = panel.getByLabel('Confirm Worker admission')
    const submit = panel.getByRole('button', { name: 'Confirm admission' })
    await confirmation.fill('different-worker')
    await expect(submit).toBeDisabled()
    await confirmation.fill(target.workerId)
    const response = page.waitForResponse((next) => next.url().includes('/admin/node-admission?') && next.request().method() === 'POST')
    await submit.click()
    const accepted = await response
    expect(accepted.status()).toBe(200)
    expect(await accepted.json()).toMatchObject({ ...target, outcome: 'admitted' })
    await expect(panel.getByRole('status')).toHaveText('Reserved ' + target.workerId + ' for Cell ' + target.cellId + '.')
    const history = page.getByRole('region', { name: 'Operation history' })
    await expect(history.getByRole('row').filter({ hasText: 'admission-operator' }).getByText('admitted', { exact: true })).toBeVisible()
  } finally {
    await operator.close()
  }
})

test('permanently retires a detached Worker in Production and keeps its audit', async ({ browser }) => {
  const worker = process.env.WF_STUDIO_RETIREMENT_WORKER
  const cell = process.env.WF_STUDIO_RETIREMENT_CELL
  test.skip(!worker || !cell, 'Requires a detached Worker in an owned durable test cluster.')
  const origin = process.env.WF_STUDIO_PRODUCTION_ORIGIN!
  const restricted = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_RETARGET_RESTRICTED_CERT!,
      keyPath: process.env.WF_STUDIO_RETARGET_RESTRICTED_KEY! }],
  })
  try {
    const page = await restricted.newPage()
    await page.goto(origin + '/#/world')
    await page.getByRole('button', { name: 'World Administration' }).click()
    await expect(page.getByRole('region', { name: 'Retire Worker' })).toHaveCount(0)
  } finally {
    await restricted.close()
  }
  const operator = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath: process.env.WF_STUDIO_CONTROL_CERT!, keyPath: process.env.WF_STUDIO_CONTROL_KEY! }],
  })
  try {
    const page = await operator.newPage()
    await page.goto(origin + '/#/world')
    await page.getByRole('button', { name: 'World Administration' }).click()
    const panel = page.getByRole('region', { name: 'Retire Worker' })
    await expect(panel.getByText('Retirement permanently fences the Worker identity.', { exact: false })).toBeVisible()
    await panel.getByLabel('Worker ID to retire').fill(worker!)
    await panel.getByRole('button', { name: 'Review retirement' }).click()
    const confirmation = panel.getByLabel('Confirm Worker retirement')
    const submit = panel.getByRole('button', { name: 'Confirm retirement' })
    await confirmation.fill('different-worker')
    await expect(submit).toBeDisabled()
    await confirmation.fill(worker!)
    const response = page.waitForResponse((next) => next.url().includes('/admin/node-retirement?') && next.request().method() === 'POST')
    await submit.click()
    const retired = await response
    expect(retired.status()).toBe(200)
    expect(await retired.json()).toMatchObject({ workerId: worker, cellId: cell, outcome: 'retired' })
    await expect(panel.getByRole('status')).toHaveText('Retired ' + worker + ' from Cell ' + cell + '.')
    const history = page.getByRole('region', { name: 'Operation history' })
    await expect(history.getByRole('row').filter({ hasText: 'retirement-operator' }).getByText('retired', { exact: true })).toBeVisible()
  } finally {
    await operator.close()
  }
})
