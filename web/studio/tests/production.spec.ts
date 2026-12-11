import { join } from 'node:path'
import { test, expect } from '@playwright/test'
import { nextSnapshot } from './management-stream'

const origin = process.env.WF_STUDIO_PRODUCTION_ORIGIN!
const fixture = process.env.WF_STUDIO_PRODUCTION_FIXTURE!
const identity = (name: string) => ({ origin, certPath: join(fixture, name + '.pem'), keyPath: join(fixture, name + '.key') })

test('Production Studio switches between independent authenticated Runtime instances', async ({ browser }) => {
  const client = await browser.newContext({ ignoreHTTPSErrors: true, clientCertificates: [identity('operator')] })
  const page = await client.newPage()
  const directory = '**/studio/v1/connections'
  await page.route(directory, (route) => route.abort('failed'), { times: 1 })
  const firstSnapshot = nextSnapshot(page, 'alpha')
  const alphaCursor = page.waitForResponse((response) => {
    const url = new URL(response.url())
    return url.pathname === '/studio/v1/events' && url.searchParams.get('connection') === 'alpha' &&
      url.searchParams.has('generation') && response.ok()
  })
  await page.goto(origin + '/#/world')
  const sources = page.getByRole('combobox', { name: 'Management connection' })
  const retry = page.getByRole('button', { name: 'Retry management connections' })
  await expect(retry).toBeVisible()
  await expect(page.getByText('Synchronized', { exact: true })).toBeVisible()
  await expect(sources).toHaveCount(0)
  let releaseDirectory: () => void = () => {}
  const holdDirectory = new Promise<void>((resolve) => { releaseDirectory = resolve })
  await page.route(directory, async (route) => { await holdDirectory; await route.continue() }, { times: 1 })
  try {
    await retry.click()
    await expect(page.getByRole('status').getByText('Loading management connections')).toBeVisible()
  } finally {
    releaseDirectory()
  }
  await expect(sources).toHaveValue('alpha')
  await expect(retry).toHaveCount(0)
  await expect(page.getByText('Synchronized', { exact: true })).toBeVisible()
  const { url: alphaURL, snapshot: alpha } = await firstSnapshot
  expect(alpha.entities.length).toBeGreaterThan(0)
  expect(alpha.instanceId).toBe(alphaURL.searchParams.get('instance'))
  expect(alphaURL.searchParams.get('connection')).toBe('alpha')

  const alphaGeneration = (await (await alphaCursor).json()).next.generation
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  const replay = page.getByRole('region', { name: 'Observation Replay' })
  await replay.getByRole('button', { name: 'Record viewport' }).click()
  await expect(replay.getByText(/[1-9][0-9]* recorded frames/)).toBeVisible()
  await replay.getByRole('button', { name: 'Stop recording' }).click()
  await expect(replay.getByText('Recorded sample', { exact: true })).toBeVisible()
  const secondSnapshot = nextSnapshot(page, 'beta')
  const betaBaseline = page.waitForResponse((response) => {
    const url = new URL(response.url())
    return url.pathname === '/studio/v1/events' && url.searchParams.get('connection') === 'beta' && response.ok()
  })
  await sources.selectOption('beta')
  await expect(page.getByText('Synchronized', { exact: true })).toBeVisible()
  const { url: betaURL, snapshot: beta } = await secondSnapshot
  expect(beta.entities.some(({ id }: { id: string }) => id === alpha.entities[0].id)).toBe(true)
  expect(beta.instanceId).toBe(betaURL.searchParams.get('instance'))
  expect(betaURL.searchParams.get('world')).toBe(alphaURL.searchParams.get('world'))
  expect(betaURL.searchParams.get('instance')).toBeTruthy()
  expect(betaURL.searchParams.get('instance')).not.toBe(alphaURL.searchParams.get('instance'))
  const betaEvents = await betaBaseline
  expect(new URL(betaEvents.url()).searchParams.get('generation')).toBeNull()
  expect((await betaEvents.json()).next.generation).not.toBe(alphaGeneration)
  await expect(page.getByText('Event history gap:', { exact: false })).toHaveCount(0)
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  await expect(replay.getByText('Recorded sample', { exact: true })).toHaveCount(0)
  await expect(replay.getByRole('button', { name: 'Export recording' })).toHaveCount(0)

  const scope = new URLSearchParams(betaURL.searchParams)
  const foreign = await client.request.get(origin + '/studio/v1/stream?' + scope, {
    headers: { Origin: 'https://other.invalid', Upgrade: 'websocket', Connection: 'Upgrade',
      'Sec-WebSocket-Version': '13', 'Sec-WebSocket-Key': 'dGhlIHNhbXBsZSBub25jZQ==' },
  })
  expect(foreign.status()).toBe(403)
  scope.set('instance', alphaURL.searchParams.get('instance')!)
  expect((await client.request.get(origin + '/studio/v1/entity/1?' + scope)).status()).toBe(404)
  scope.set('instance', betaURL.searchParams.get('instance')!)
  const diagnostics = await client.request.get(origin + '/studio/v1/diagnostics?' + scope)
  await expect(diagnostics).toBeOK()
  const report = await client.request.get(origin + '/studio/v1/diagnostics/report?' + scope)
  await expect(report).toBeOK()
  expect(await report.json()).toMatchObject({ missingWorkers: [], metrics: expect.arrayContaining([
    expect.objectContaining({ name: 'simulation.tick' }),
  ]) })
  scope.set('world', 'another-world')
  expect((await client.request.get(origin + '/studio/v1/diagnostics/report?' + scope)).status()).toBe(403)
  expect((await client.request.get(origin + '/studio/v1/entity/1?' + scope)).status()).toBe(403)
  expect((await client.request.get(origin + '/studio/v1/capabilities?connection=alpha&connection=beta')).status()).toBe(403)
  expect((await client.request.get(origin + '/studio/v1/capabilities?connection=https%3A%2F%2Flocalhost')).status()).toBe(403)
  await expect(page.getByRole('button', { name: 'Playground' }).first()).toBeDisabled()
  await expect(page.getByRole('button', { name: 'Chaos Lab' })).toHaveCount(0)
  await expect(page.getByRole('button', { name: 'Load Lab' })).toHaveCount(0)
  await page.getByRole('button', { name: 'Replay', exact: true }).click()
  await expect(page.getByRole('region', { name: 'Observation Replay' })).toBeVisible()
  await expect(page.getByText('Saved recordings', { exact: true })).toHaveCount(0)
  await client.close()
})

test('Production Studio isolates distinct Worlds with overlapping Entity IDs', async ({ browser }) => {
  const client = await browser.newContext({ ignoreHTTPSErrors: true, clientCertificates: [identity('operator')] })
  const page = await client.newPage()
  const opening = nextSnapshot(page, 'alpha')
  await page.goto(origin + '/#/world')
  const { url: alphaURL, snapshot: alpha } = await opening
  const selected = await client.newPage()
  const gammaStream = nextSnapshot(selected, 'gamma')
  await selected.goto(origin + '/#/world')
  await selected.getByRole('combobox', { name: 'Management connection' }).selectOption('gamma')
  const { url: gammaURL, snapshot: gamma } = await gammaStream
  expect(alpha.worldId).toBe('example')
  expect(gamma.worldId).toBe('gamma-world')
  expect(gamma.instanceId).not.toBe(alpha.instanceId)
  expect(gammaURL.searchParams.get('world')).toBe('gamma-world')
  expect(alphaURL.searchParams.get('world')).toBe('example')

  const entityId = alpha.entities[0].id
  expect(gamma.entities.some(({ id }: { id: string }) => id === entityId)).toBe(true)
  const entityURL = (query: URLSearchParams) => origin + '/studio/v1/entity/' + entityId + '?' + query
  const scoped = new URLSearchParams(gammaURL.searchParams)
  scoped.set('world', alpha.worldId)
  expect((await client.request.get(entityURL(scoped))).status()).toBe(403)
  scoped.set('world', gamma.worldId)
  scoped.set('instance', alpha.instanceId)
  expect((await client.request.get(entityURL(scoped))).status()).toBe(404)
  scoped.set('instance', gamma.instanceId)
  const entity = await client.request.get(entityURL(scoped))
  await expect(entity).toBeOK()
  expect((await entity.json()).id).toBe(entityId)

  const alphaScope = new URLSearchParams(alphaURL.searchParams)
  await expect(await client.request.get(entityURL(alphaScope))).toBeOK()
  await expect(page.getByRole('combobox', { name: 'Management connection' })).toHaveValue('alpha')
  await expect(selected.getByRole('combobox', { name: 'Management connection' })).toHaveValue('gamma')
  await client.close()
})

test('Production Studio grants a viewer only their assigned connection and read role', async ({ browser }) => {
  const client = await browser.newContext({ ignoreHTTPSErrors: true, clientCertificates: [identity('viewer')] })
  const page = await client.newPage()
  await page.goto(origin + '/#/world')
  const sources = page.getByRole('combobox', { name: 'Management connection' })
  await expect(sources.locator('option')).toHaveCount(1)
  await expect(sources).toHaveValue('alpha')
  await expect(page.getByRole('button', { name: 'Diagnostics', exact: true })).toBeDisabled()
  await page.getByRole('button', { name: 'World Administration' }).click()
  await expect(page.getByText('Read-only access', { exact: true })).toBeVisible()
  await expect(page.getByRole('region', { name: 'Operation history' })).toHaveCount(0)
  const prefix = origin + '/studio/v1'
  const catalog = await client.request.get(prefix + '/connections')
  await expect(catalog).toBeOK()
  expect(await catalog.json()).toEqual([{ id: 'alpha', label: 'Alpha Runtime' }])
  expect((await client.request.get(prefix + '/capabilities?connection=beta')).status()).toBe(403)
  expect((await client.request.post(prefix + '/admin/control?connection=alpha', {
    data: { action: 'cancel-topology', changeId: 'viewer-attempt', confirmChangeId: 'viewer-attempt' },
    headers: { Origin: origin },
  })).status()).toBe(403)
  expect((await client.request.get(prefix + '/diagnostics?connection=alpha', { headers: { 'X-Management-Role': 'Administrator' } })).status()).toBe(403)
  expect((await client.request.get(prefix + '/diagnostics/report?connection=alpha')).status()).toBe(403)
  expect((await client.request.get(prefix + '/capabilities', { headers: { Origin: 'https://other.invalid' } })).status()).toBe(403)
  const unknown = await browser.newContext({ ignoreHTTPSErrors: true, clientCertificates: [identity('upstream')] })
  expect((await unknown.request.get(prefix + '/connections')).status()).toBe(403)
  await unknown.close()
  await client.close()
})

test('Production rejects direct experiment and ungranted control requests from an Operator', async ({ browser }) => {
  const client = await browser.newContext({ ignoreHTTPSErrors: true, clientCertificates: [identity('maintainer')] })
  const prefix = origin + '/studio/v1/'
  const capabilityURL = prefix + 'capabilities?connection=alpha'
  const headers = { Origin: origin, 'X-Management-Role': 'Administrator' }
  try {
    const before = await client.request.get(capabilityURL)
    await expect(before).toBeOK()
    const scope = await before.json()
    const query = new URLSearchParams({ connection: 'alpha', instance: scope.instanceId, world: scope.worldId, space: scope.spaces[0].id })
    const url = (path: string) => prefix + path + '?' + query
    await expect(await client.request.get(url('diagnostics'))).toBeOK()
    expect(scope.control ?? []).toEqual([])

    const denied = [
      ['scenario', { id: 'mmo-seamless' }],
      ['command', { kind: 'move', entity: '1', position: { x: 10, y: 0 } }],
      ['verify', { id: 'mmo-seamless' }],
      ['verify/watch', { suite: 'distributed-regressions' }],
      ['chaos/run', { id: 'worker-crash-recovery', confirm: true }],
      ['load/run', {}],
      ['load/mesh/run', {}],
      ['replay/simulation/record', { seed: '1' }],
      ['replay/simulation/verify', {}],
      ['admin/control', { action: 'cancel-topology', changeId: 'pending', confirmChangeId: 'pending' }],
      ['admin/trace-capture', { workerId: 'west', durationSeconds: 5, requestId: 'ungranted-trace-capture',
        confirm: { workerId: 'west', durationSeconds: 5 } }],
    ] as const
    for (const [path, data] of denied) {
      const response = await client.request.post(url(path), { data, headers })
      expect(response.status(), path).toBe(403)
      expect(await response.json(), path).toMatchObject({ code: 'permission_denied' })
    }
    expect((await client.request.delete(url('scenario'), { headers })).status()).toBe(403)
    for (const path of ['chaos/status', 'chaos/audit', 'load/status', 'load/history/1', 'load/mesh/status', 'load/mesh/history/1', 'verify/history', 'admin/audit']) {
      expect((await client.request.get(url(path), { headers })).status(), path).toBe(403)
    }

    const after = await client.request.get(capabilityURL)
    await expect(after).toBeOK()
    expect(await after.json()).toMatchObject({ instanceId: scope.instanceId, worldId: scope.worldId })
  } finally {
    await client.close()
  }
})

test('Production applies distinct Tester and ungranted Administrator permissions', async ({ browser }) => {
  for (const [name, traceStatus] of [['tester', 403], ['administrator', 501]] as const) {
    const client = await browser.newContext({ ignoreHTTPSErrors: true, clientCertificates: [identity(name)] })
    try {
      const prefix = origin + '/studio/v1/'
      const capability = await client.request.get(prefix + 'capabilities?connection=alpha')
      await expect(capability).toBeOK()
      const caps = await capability.json()
      expect(caps.control).toEqual([])
      const scope = new URLSearchParams({ connection: 'alpha', instance: caps.instanceId, world: caps.worldId, space: caps.spaces[0].id })
      const url = (path: string) => prefix + path + '?' + scope
      const headers = { Origin: origin, 'X-Management-Role': 'Administrator' }
      await expect(await client.request.get(url('entity/1'))).toBeOK()
      await expect(await client.request.get(url('diagnostics'))).toBeOK()
      const trace = await client.request.get(url('traces/11111111111111111111111111111111'), { headers })
      expect(trace.status(), name).toBe(traceStatus)
      const associations = await client.request.get(url('traces/associations') + '&command=not-an-observed-command', { headers })
      expect(caps.queries.includes('trace-associations')).toBe(name === 'administrator')
      if (name === 'tester') {
        expect(associations.status(), name).toBe(403)
        expect(await associations.json()).toMatchObject({ code: 'permission_denied' })
      } else {
        await expect(associations).toBeOK()
        expect(await associations.json()).toMatchObject({ worldId: caps.worldId, spaceId: caps.spaces[0].id, traceIds: [] })
      }
      expect((await client.request.get(prefix + 'capabilities?connection=beta', { headers })).status()).toBe(403)
      for (const path of ['verify', 'load/run', 'admin/control']) {
        const response = await client.request.post(url(path), {
          headers, data: { id: 'mmo-seamless', action: 'cancel-topology', changeId: 'ungranted', confirmChangeId: 'ungranted' },
        })
        expect(response.status(), name + ' ' + path).toBe(403)
      }
    } finally {
      await client.close()
    }
  }
})

test('Production isolates concurrent stream quotas and releases them on disconnect', async ({ browser }) => {
  const client = await browser.newContext({ ignoreHTTPSErrors: true, clientCertificates: [identity('quota-operator')] })
  const viewer = await browser.newContext({ ignoreHTTPSErrors: true, clientCertificates: [identity('quota-viewer')] })
  const path = origin + '/studio/v1'
  const capabilityURL = path + '/capabilities?connection=quota'
  try {
    const page = await client.newPage()
    const initial = await page.goto(capabilityURL)
    expect(initial?.status()).toBe(200)
    const scope = await initial!.json()
    const space = scope.spaces[0]
    const socketURL = new URL(path + '/stream')
    socketURL.protocol = 'wss:'
    socketURL.search = new URLSearchParams({
      connection: 'quota',
      instance: scope.instanceId,
      world: scope.worldId,
      space: space.id,
      bounds: [space.bounds.Min.X, space.bounds.Min.Y, space.bounds.Max.X, space.bounds.Max.Y].join(','),
      limit: '1',
    }).toString()
    const held = await page.evaluateHandle(async (address) => {
      const streams = Array.from({ length: 6 }, () => new WebSocket(address))
      await Promise.all(streams.map((socket) => new Promise<void>((resolve, reject) => {
        socket.addEventListener('error', () => reject(new Error('Stream did not open')), { once: true })
        socket.addEventListener('message', ({ data }) => {
          const frame = JSON.parse(data)
          if (frame.type === 'snapshot' && frame.snapshot.entities.length === 1) {
            resolve()
          } else {
            reject(new Error('Stream did not provide a bounded Runtime snapshot: ' + (frame.failure?.code ?? frame.type)))
          }
        }, { once: true })
      })))
      return streams
    }, socketURL.toString())

    const excess = await client.request.get(capabilityURL)
    expect(excess.status()).toBe(429)
    expect(await excess.json()).toMatchObject({ code: 'rate_limited' })
    await expect(await viewer.request.get(capabilityURL)).toBeOK()
    await held.evaluate(async (streams) => Promise.all(streams.map((socket) => new Promise<void>((resolve, reject) => {
      let deltas = 0
      socket.addEventListener('close', () => reject(new Error('Admitted stream closed early')), { once: true })
      const read = ({ data }: MessageEvent) => {
        const frame = JSON.parse(data)
        if (frame.type === 'error') {
          reject(new Error(frame.failure.code))
        }
        if (frame.type === 'delta' && ++deltas === 3) {
          socket.removeEventListener('message', read)
          resolve()
        }
      }
      socket.addEventListener('message', read)
    }))))
    await expect(await viewer.request.get(capabilityURL)).toBeOK()

    await held.evaluate((streams) => streams[0].close())
    await expect.poll(async () => (await client.request.get(capabilityURL)).status()).toBe(200)
    const tooWide = new URL(socketURL)
    tooWide.protocol = 'https:'
    tooWide.searchParams.set('limit', '1000000')
    const oversized = await client.request.get(tooWide.toString(), { headers: { Origin: origin } })
    expect(oversized.status()).toBe(400)
    expect(await oversized.json()).toMatchObject({ code: 'invalid_query' })
  } finally {
    await client.close()
    await viewer.close()
  }
})


test('clears a live scope after a capability permission denial and requires a new snapshot', async ({ browser }) => {
  const client = await browser.newContext({ ignoreHTTPSErrors: true, clientCertificates: [identity('viewer')] })
  try {
    const page = await client.newPage()
    const first = nextSnapshot(page, 'alpha')
    await page.goto(origin + '/#/world')
    const { snapshot } = await first
    await expect(page.getByText('Synchronized', { exact: true })).toBeVisible()
    await expect(page.getByRole('button', { name: /rover/ })).toBeVisible()
    const replay = page.getByRole('region', { name: 'Observation Replay' })
    await page.getByRole('button', { name: 'Replay', exact: true }).click()
    await replay.getByRole('button', { name: 'Record viewport' }).click()
    await expect(replay.getByText(/[1-9][0-9]* recorded frames/)).toBeVisible()
    await replay.getByRole('button', { name: 'Stop recording' }).click()
    await expect(replay.getByText('Recorded sample', { exact: true })).toBeVisible()

    const capability = '**/studio/v1/capabilities'
    const denied = page.waitForResponse((response) =>
      new URL(response.url()).pathname === '/studio/v1/capabilities' && response.status() === 403)
    // The authenticated viewer is denied by the real Production server for beta.
    await page.route(capability, (route) => route.continue({ url: origin + '/studio/v1/capabilities?connection=beta' }))
    expect(await (await denied).json()).toMatchObject({ code: 'permission_denied' })
    await expect(page.getByRole('heading', { name: 'Permission denied' })).toBeVisible()
    await expect(page.getByRole('status').getByText('Permission denied')).toBeVisible()
    await expect(page.getByLabel('Live world map')).toHaveCount(0)
    await expect(page.getByRole('button', { name: /rover/ })).toHaveCount(0)

    const recovered = nextSnapshot(page, 'alpha')
    await page.unroute(capability)
    await page.getByRole('button', { name: 'Refresh connection' }).click()
    const baseline = await recovered
    expect(baseline.snapshot.instanceId).toBe(snapshot.instanceId)
    await expect(page.getByText('Synchronized', { exact: true })).toBeVisible()
    await expect(page.getByRole('button', { name: /rover/ })).toBeVisible()
    if (!await replay.isVisible()) await page.getByRole('button', { name: 'Replay', exact: true }).click()
    await expect(replay.getByText('Recorded sample', { exact: true })).toHaveCount(0)
    await expect(replay.getByRole('button', { name: 'Export recording' })).toHaveCount(0)
  } finally {
    await client.close()
  }
})

test('marks interrupted entity detail stale and clears it after real scope denial', async ({ browser }) => {
  const client = await browser.newContext({ ignoreHTTPSErrors: true, clientCertificates: [identity('viewer')] })
  try {
    const page = await client.newPage()
    const initial = nextSnapshot(page, 'alpha')
    await page.goto(origin + '/#/world')
    const { snapshot } = await initial
    const entityId = snapshot.entities.find((entity: { kind: string }) => entity.kind === 'rover').id
    const entity = '**/studio/v1/entity/' + entityId + '?**'
    let release: () => void = () => {}
    const held = new Promise<void>((resolve) => { release = resolve })
    await page.route(entity, async (route) => { await held; await route.continue() })
    const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
    try {
      await page.getByRole('button', { name: /rover/ }).click()
      await expect(inspector.getByRole('status')).toHaveText('Loading entity #' + entityId + '…')
    } finally {
      release()
    }
    const heading = inspector.getByText('Entity #' + entityId, { exact: true })
    await expect(heading).toBeVisible()
    await page.unroute(entity)

    await page.route(entity, (route) => route.abort('connectionreset'))
    await expect(inspector.getByRole('alert')).toContainText('Showing the last successful inspection.')
    await expect(heading).toBeVisible()
    await page.unroute(entity)
    await page.route(entity, (route) => {
      const url = new URL(route.request().url())
      url.searchParams.set('connection', 'beta')
      return route.continue({ url: url.toString() })
    })
    const denied = await page.waitForResponse((response) =>
      new URL(response.url()).pathname === '/studio/v1/entity/' + entityId && response.status() === 403)
    expect(await denied.json()).toMatchObject({ code: 'permission_denied' })
    await expect(inspector.getByRole('alert')).toBeVisible()
    await expect(heading).toHaveCount(0)
    await expect(inspector.getByText('Showing the last successful inspection.')).toHaveCount(0)
    await expect(page.getByText('Synchronized', { exact: true })).toBeVisible()

    await page.unroute(entity)
    await expect(heading).toBeVisible()
    await expect(inspector.getByRole('alert')).toHaveCount(0)
  } finally {
    await client.close()
  }
})

test('clears denied native events even while the Timeline feed is paused', async ({ browser }) => {
  const client = await browser.newContext({ ignoreHTTPSErrors: true, clientCertificates: [identity('viewer')] })
  try {
    const page = await client.newPage()
    const full = page.waitForResponse((response) => {
      const url = new URL(response.url())
      return url.pathname === '/studio/v1/events' && url.searchParams.get('connection') === 'alpha' && response.ok()
    })
    await page.goto(origin + '/#/world')
    const opening = await full
    const baseline = await opening.json()
    expect(baseline.events.some((event: { eventOrigin: string }) => event.eventOrigin === 'native.runtime')).toBe(true)
    const events = page.locator('details.event').filter({ has: page.getByText('Runtime', { exact: true }) })
    await expect(events.first()).toBeVisible()
    await page.getByRole('button', { name: 'Pause feed' }).click()
    const feed = '**/studio/v1/events?**'
    await page.route(feed, (route) => {
      const url = new URL(route.request().url())
      url.searchParams.set('connection', 'beta')
      return route.continue({ url: url.toString() })
    })
    const denied = await page.waitForResponse((response) =>
      new URL(response.url()).pathname === '/studio/v1/events' && response.status() === 403)
    expect(await denied.json()).toMatchObject({ code: 'permission_denied' })
    await expect(page.getByRole('alert').getByText('Event access denied:', { exact: false })).toBeVisible()
    await expect(events).toHaveCount(0)
    await expect(page.getByText('Synchronized', { exact: true })).toBeVisible()

    const restored = page.waitForResponse((response) => {
      const url = new URL(response.url())
      return url.pathname === '/studio/v1/events' && url.searchParams.get('connection') === 'alpha' && response.ok()
    })
    await page.unroute(feed)
    await page.getByRole('button', { name: 'Resume feed' }).click()
    expect(new URL((await restored).url()).searchParams.has('generation')).toBe(false)
    await expect(events.first()).toBeVisible()
    await expect(page.getByRole('alert').getByText('Event access denied:', { exact: false })).toHaveCount(0)
  } finally {
    await client.close()
  }
})

test('discards cached Profiler samples after real diagnostics scope denial', async ({ browser }) => {
  const client = await browser.newContext({ ignoreHTTPSErrors: true, clientCertificates: [identity('operator')] })
  try {
    const page = await client.newPage()
    await page.goto(origin + '/#/world')
    await expect(page.getByText('Synchronized', { exact: true })).toBeVisible()
    await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
    await page.getByLabel('Metric', { exact: true }).selectOption('simulation.tick')
    const samples = page.getByRole('table', { name: 'Runtime metric samples' })
    await expect(samples.getByRole('cell', { name: 'simulation.tick', exact: true })).toBeVisible()

    const diagnostics = '**/studio/v1/diagnostics/report?**'
    await page.route(diagnostics, (route) => {
      const url = new URL(route.request().url())
      url.searchParams.set('world', 'ungranted-diagnostics-world')
      return route.continue({ url: url.toString() })
    })
    const denied = await page.waitForResponse((response) =>
      new URL(response.url()).pathname === '/studio/v1/diagnostics/report' && response.status() === 403)
    expect(await denied.json()).toMatchObject({ code: 'permission_denied' })
    await expect(page.getByRole('alert')).toBeVisible()
    await expect(samples.getByRole('cell', { name: 'simulation.tick', exact: true })).toHaveCount(0)
    await expect(page.getByText('Synchronized', { exact: true })).toBeVisible()

    await page.unroute(diagnostics)
    await expect(samples.getByRole('cell', { name: 'simulation.tick', exact: true })).toBeVisible()
    await expect(page.getByRole('alert')).toHaveCount(0)
  } finally {
    await client.close()
  }
})
