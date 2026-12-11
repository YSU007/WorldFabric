import { readFile } from 'node:fs/promises'
import { expect, test } from '@playwright/test'

test('shows committed batch or timer handoff without inventing intermediate stages', async ({ page }) => {
  const migration = process.env.WF_STUDIO_HANDOFF_MIGRATION!
  const entity = process.env.WF_STUDIO_HANDOFF_ENTITY!
  const revision = process.env.WF_STUDIO_HANDOFF_REVISION!
  const delegated = process.env.WF_STUDIO_HANDOFF_DELEGATED === 'true'
  const timer = process.env.WF_STUDIO_HANDOFF_TIMER
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByLabel('Event scope field').selectOption('migrationId')
  await page.getByLabel('Event scope filter').fill(migration)
  await expect(page.getByText('authority.handoff.stage · TRANSFERRING', { exact: true })).toBeVisible()
  await expect(page.getByText('authority.handoff.stage · COMMITTED', { exact: true })).toBeVisible()
  const targetReady = page.getByText('authority.handoff.stage · TARGET_READY', { exact: true })
  if (delegated) await expect(targetReady).toHaveCount(0)
  else await expect(targetReady).toBeVisible()
  const method = timer ? 'target_timer_finalize' : delegated ? 'target_batch_finalize' : 'batch_activation_notice'
  const activation = page.locator('details.event').filter({
    has: page.getByText('authority.activation.confirmed', { exact: true }),
    hasText: method,
  })
  await activation.locator('summary').click()
  await expect(activation.getByText('Lifecycle', { exact: true })).toBeVisible()
  const activated = JSON.parse((await activation.locator('pre').textContent())!)
  expect(activated).toMatchObject({ sourceId: 'east', migrationId: migration, entityId: entity,
    payload: { method },
  })
  expect(BigInt(activated.payload.publicationRevision)).toBeGreaterThanOrEqual(BigInt(revision))

  const spatial = page.locator('details.event').filter({
    has: page.getByText('spatial.cell.changed', { exact: true }),
  })
  await spatial.locator('summary').click()
  await expect(spatial.locator('pre')).toContainText('"revision": "' + revision + '"')
  await expect(spatial.locator('pre')).toContainText('"migrationId": "' + migration + '"')
  await spatial.getByRole('button', { name: 'Inspect entity' }).click()
  await expect(page.getByRole('complementary', { name: 'Entity Inspector' }).getByText('Entity #' + entity, { exact: true })).toBeVisible()
  await expect(page.getByTestId('authority-epoch')).toHaveText(process.env.WF_STUDIO_HANDOFF_EPOCH!)

  const exported = page.waitForEvent('download')
  await page.getByRole('button', { name: 'Export events' }).click()
  const path = await (await exported).path()
  expect(path).toBeTruthy()
  const events = JSON.parse(await readFile(path!, 'utf8'))
  for (const type of ['spatial.cell.changed', 'entity.state.changed', ...(timer ? ['timer.fired'] : [])]) {
    expect(events.find((event: { type: string }) => event.type === type)).toMatchObject({
      migrationId: migration, entityId: entity, eventOrigin: 'native.runtime', payload: { revision },
    })
  }
  if (timer) {
    expect(events.find((event: { type: string }) => event.type === 'timer.fired').payload.timerId).toBe(timer)
  }
  expect(events.some((event: { payload?: { stage?: string } }) => event.payload?.stage === 'TARGET_READY')).toBe(!delegated)
})

test('shows native Sticky page motion without changing the authority', async ({ page }) => {
  const entity = process.env.WF_STUDIO_HANDOFF_ENTITY!
  const revision = process.env.WF_STUDIO_HANDOFF_REVISION!
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByLabel('Event scope field').selectOption('entityId')
  await page.getByLabel('Event scope filter').fill(entity)
  const transition = page.locator('details.event').filter({ has: page.getByText('spatial.cell.changed', { exact: true }) })
  await expect(transition).toHaveCount(1)
  await transition.locator('summary').click()
  const raw = await transition.locator('pre').textContent()
  expect(JSON.parse(raw!)).toMatchObject({
    entityId: entity, sourceId: 'west', eventOrigin: 'native.runtime', cellId: 'east',
    payload: { revision, previousCell: 'west', targetCell: 'east', authorityCell: 'west' },
  })
  expect(JSON.parse(raw!).migrationId).toBeUndefined()
  await transition.getByRole('button', { name: 'Inspect entity' }).click()
  await expect(page.getByTestId('spatial-cell')).toHaveText('east')
  await expect(page.getByTestId('authority-cell')).toHaveText('west')
  await expect(page.getByTestId('authority-epoch')).toHaveText(process.env.WF_STUDIO_HANDOFF_EPOCH!)
})

test('opens the Trace for a fenced command without attributing the claimed Epoch to current authority', async ({ page }) => {
  const commandId = process.env.WF_STUDIO_FENCED_COMMAND!
  const previousEpoch = process.env.WF_STUDIO_FENCED_EPOCH!
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByLabel('Event scope field').selectOption('commandId')
  await page.getByLabel('Event scope filter').fill(commandId)
  const rejection = page.locator('details.event').filter({ has: page.getByText('authority.rejected', { exact: true }) })
  await expect(rejection).toHaveCount(1)
  await rejection.locator('summary').click()
  const event = JSON.parse((await rejection.locator('pre').textContent())!)
  expect(event).toMatchObject({ commandId, sourceId: 'west', eventOrigin: 'native.runtime',
    payload: { previousEpoch, previousCell: 'west', reason: 'authority_fenced' },
  })
  expect(event.epoch).toBeUndefined()
  await rejection.getByRole('button', { name: 'Inspect trace' }).click()
  const trace = page.getByRole('region', { name: 'Trace Explorer' })
  await expect(trace.getByText('authority_fenced', { exact: true })).toBeVisible()
  await expect(trace.getByText(/HTTP 409/).first()).toBeVisible()
})

test('opens the Trace for a fenced timer from its native Timeline event', async ({ page, request }) => {
  const timerId = process.env.WF_STUDIO_FENCED_TIMER!
  const previousEpoch = process.env.WF_STUDIO_FENCED_EPOCH!
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByLabel('Event scope field').selectOption('timerId')
  await page.getByLabel('Event scope filter').fill(timerId)
  const rejection = page.locator('details.event').filter({ has: page.getByText('authority.rejected', { exact: true }) })
  await expect(rejection).toHaveCount(1)
  await rejection.locator('summary').click()
  const timer = rejection.locator('dt:text-is("Timer") + dd')
  await expect(timer).toBeVisible()
  await expect(timer).toHaveText(timerId)
  const event = JSON.parse((await rejection.locator('pre').textContent())!)
  expect(event).toMatchObject({ timerId, sourceId: 'west', eventOrigin: 'native.runtime',
    payload: { timerId, previousEpoch, previousCell: 'west', reason: 'authority_fenced' },
  })
  const capabilities = await request.get('/studio/v1/capabilities')
  expect(capabilities.ok()).toBe(true)
  const caps = await capabilities.json()
  expect(caps.queries).toContain('event-filter-timer')
  const scope = new URLSearchParams({
    instance: caps.instanceId, world: caps.worldId, space: caps.spaces[0].id, worker: 'west', timer: timerId,
  })
  const filtered = await request.get('/studio/v1/events?' + scope)
  expect(filtered.ok(), await filtered.text()).toBe(true)
  expect((await filtered.json()).events.map((row: { eventId: string }) => row.eventId)).toEqual([event.eventId])
  expect(event.commandId).toBeUndefined()
  expect(event.epoch).toBeUndefined()
  await rejection.getByRole('button', { name: 'Inspect trace' }).click()
  const trace = page.getByRole('region', { name: 'Trace Explorer' })
  await expect(trace.getByText('authority_fenced', { exact: true })).toBeVisible()
  await expect(trace.getByText(/HTTP 409/).first()).toBeVisible()
})

test('links a failed Ready attempt to the durable command retry', async ({ page }) => {
  const commandId = process.env.WF_STUDIO_HANDOFF_COMMAND!
  const aborted = process.env.WF_STUDIO_HANDOFF_PREVIOUS!
  const retry = process.env.WF_STUDIO_HANDOFF_MIGRATION!
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByLabel('Event scope field').selectOption('commandId')
  await page.getByLabel('Event scope filter').fill(commandId)
  await expect(page.getByText('authority.handoff.stage · ABORTED', { exact: true })).toBeVisible()
  await expect(page.getByText('authority.handoff.stage · COMMITTED', { exact: true })).toBeVisible()
  const failure = page.locator('details.event').filter({ has: page.getByText('authority.handoff.ready.failed', { exact: true }) })
  await expect(failure.getByText('Warning', { exact: true })).toBeVisible()
  await failure.locator('summary').click()
  await expect(failure.getByText('ready_http_error', { exact: true })).toBeVisible()
  await expect(failure.getByText('Diagnostic', { exact: true })).toBeVisible()
  await page.getByLabel('Event class').selectOption('diagnostic')
  await expect(failure).toHaveCount(1)
  await expect(page.getByText('authority.handoff.stage · COMMITTED', { exact: true })).toHaveCount(0)
  await page.getByLabel('Event class').selectOption('')
  expect(JSON.parse((await failure.locator('pre').textContent())!)).toMatchObject({
    migrationId: aborted, eventOrigin: 'native.runtime', eventClass: 'diagnostic', sourceId: 'west', cellId: 'west', relatedCells: ['east'],
    payload: { peerStatus: 503, target: 'east' },
  })
  await page.getByLabel('Event scope field').selectOption('cellId')
  await page.getByLabel('Event scope filter').fill('east')
  await expect(failure).toHaveCount(1)
  await page.getByLabel('Event scope filter').fill('unrelated-cell')
  await expect(failure).toHaveCount(0)
  await page.getByLabel('Event scope field').selectOption('migrationId')
  await page.getByLabel('Event scope filter').fill(retry)
  const activated = page.locator('details.event').filter({
    has: page.getByText('authority.activation.confirmed', { exact: true }),
    hasText: '"method": "activation_notice"',
  })
  await activated.locator('summary').click()
  expect(JSON.parse((await activated.locator('pre').textContent())!)).toMatchObject({
    commandId, migrationId: retry, sourceId: 'east', payload: { method: 'activation_notice' },
  })
  const prepared = page.locator('details.event').filter({ has: page.getByText('authority.handoff.stage · PREPARING', { exact: true }) })
  await prepared.locator('summary').click()
  expect(JSON.parse((await prepared.locator('pre').textContent())!)).toMatchObject({
    commandId, migrationId: retry, eventClass: 'lifecycle', payload: { previousMigrationId: aborted },
  })
  await prepared.getByRole('button', { name: 'Inspect entity' }).click()
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await inspector.getByText('Command receipt', { exact: true }).click()
  await inspector.getByLabel('Command ID').fill(commandId)
  await inspector.getByRole('button', { name: 'Inspect', exact: true }).click()
  await expect(inspector.getByText('Persistent business record', { exact: true })).toBeVisible()
  await expect(inspector.getByTestId('receipt-event-id')).toHaveText(process.env.WF_STUDIO_HANDOFF_RECEIPT!)
  await page.getByRole('button', { name: 'Diagnostics', exact: true }).click()
  const metrics = page.getByRole('table', { name: 'Runtime metric samples' })
  for (const [worker, value] of [['west', '1'], ['east', '0']]) {
    for (const outcome of ['aborted', 'committed']) {
      const name = 'handoff.outcome.' + outcome
      const row = metrics.getByRole('row').filter({ has: page.getByRole('cell', { name, exact: true }) })
        .filter({ has: page.getByRole('cell', { name: worker, exact: true }) })
      await expect(row.getByRole('cell', { name: value, exact: true })).toBeVisible()
      await expect(row.getByRole('cell', { name: 'counter', exact: true })).toBeVisible()
    }
  }
})

test('shows an interrupted activation and the recovered target', async ({ page }) => {
  const migrationId = process.env.WF_STUDIO_HANDOFF_MIGRATION!
  const commandId = process.env.WF_STUDIO_HANDOFF_COMMAND!
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByLabel('Event scope field').selectOption('migrationId')
  await page.getByLabel('Event scope filter').fill(migrationId)
  await expect(page.getByText('authority.handoff.stage · COMMITTED', { exact: true })).toBeVisible()
  const failure = page.locator('details.event').filter({ has: page.getByText('authority.activation.notice.failed', { exact: true }) })
  await expect(failure.getByText('Warning', { exact: true })).toBeVisible()
  await failure.locator('summary').click()
  await expect(failure.getByText('activation_http_error', { exact: true })).toBeVisible()
  expect(JSON.parse((await failure.locator('pre').textContent())!)).toMatchObject({
    sourceId: 'west', eventClass: 'diagnostic', commandId, migrationId, payload: { stage: 'COMMITTED', peerStatus: 503 },
  })
  const confirmations = page.locator('details.event').filter({
    has: page.getByText('authority.activation.confirmed', { exact: true }),
  })
  for (const confirmation of await confirmations.all()) {
    await confirmation.locator('summary').click()
    const confirmed = JSON.parse((await confirmation.locator('pre').textContent())!)
    expect(confirmed).toMatchObject({ sourceId: 'east', migrationId })
    expect(['local_commit', 'work_reconciliation']).toContain(confirmed.payload.method)
  }
  await failure.getByRole('button', { name: 'Inspect entity' }).click()
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await expect(inspector.getByText('Entity #' + process.env.WF_STUDIO_HANDOFF_ENTITY, { exact: true })).toBeVisible()
  await expect(inspector.getByTestId('authority-cell')).toHaveText('east')
  await expect(inspector.getByTestId('authority-epoch')).toHaveText(process.env.WF_STUDIO_HANDOFF_EPOCH!)
  await failure.getByRole('button', { name: 'Inspect trace' }).click()
  const waterfall = page.getByRole('region', { name: 'Trace Explorer' })
  await expect(waterfall.getByText('activation_http_error', { exact: true })).toBeVisible()
  await expect(waterfall.getByText(/HTTP 503/).first()).toBeVisible()
  const storageTransport = process.env.WF_STUDIO_HANDOFF_STORAGE_TRANSPORT!
  for (const operation of ['read_txn', 'write_txn']) {
    const storage = waterfall.locator('details.trace-span').filter({
      has: page.getByText('storage.etcd.' + storageTransport + '.' + operation, { exact: true }),
    }).first()
    await expect(storage.getByTitle('Storage request duration')).toBeVisible()
  }
  const failedRPC = waterfall.locator('details.trace-span').filter({
    has: page.getByRole('img', { name: 'Failed span' }),
    hasText: 'HTTP 503',
  }).first()
  await failedRPC.locator('summary').click()
  expect(JSON.parse((await failedRPC.locator('pre').textContent())!)).toMatchObject({
    entityId: process.env.WF_STUDIO_HANDOFF_ENTITY,
  })
  await failedRPC.getByRole('button', { name: 'Inspect span entity #' + process.env.WF_STUDIO_HANDOFF_ENTITY }).click()
  await expect(inspector.getByText('Entity #' + process.env.WF_STUDIO_HANDOFF_ENTITY, { exact: true })).toBeVisible()
})

test('shows target publication after a batch activation was refused', async ({ page }) => {
  const migrationId = process.env.WF_STUDIO_HANDOFF_MIGRATION!
  const entityId = process.env.WF_STUDIO_HANDOFF_ENTITY!
  const method = process.env.WF_STUDIO_HANDOFF_ACTIVATION_METHOD!
  expect(['work_reconciliation', 'local_commit']).toContain(method)
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByLabel('Event scope field').selectOption('migrationId')
  await page.getByLabel('Event scope filter').fill(migrationId)

  const failure = page.locator('details.event').filter({ has: page.getByText('authority.activation.notice.failed', { exact: true }) })
  await failure.locator('summary').click()
  await expect(failure.getByText('batch_activation_http_error', { exact: true })).toBeVisible()
  const confirmation = page.locator('details.event').filter({
    has: page.getByText('authority.activation.confirmed', { exact: true }),
    hasText: method,
  })
  await confirmation.locator('summary').click()
  const captured = JSON.parse((await confirmation.locator('pre').textContent())!)
  expect(captured).toMatchObject({ sourceId: 'east', entityId, migrationId, eventOrigin: 'native.runtime',
    payload: { method, stage: 'COMMITTED' },
  })
  expect(captured.traceId).toBeUndefined()
  await confirmation.getByRole('button', { name: 'Inspect entity' }).click()
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await expect(inspector.getByText('Entity #' + entityId, { exact: true })).toBeVisible()
  await expect(inspector.getByTestId('authority-cell')).toHaveText('east')
})

test('shows recovery after the actual source lease expires', async ({ page }) => {
  const migrationId = process.env.WF_STUDIO_HANDOFF_MIGRATION!
  const entityId = process.env.WF_STUDIO_HANDOFF_ENTITY!
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByLabel('Event scope field').selectOption('migrationId')
  await page.getByLabel('Event scope filter').fill(migrationId)
  const stages = page.locator('details.event').filter({ hasText: 'authority.handoff.stage ·' })
  await expect(stages).toHaveCount(3)
  await expect(stages.nth(0).getByText('authority.handoff.stage · COMMITTED', { exact: true })).toBeVisible()
  const recovered = stages.nth(1)
  await expect(recovered.getByText('authority.handoff.stage · RECOVERING', { exact: true })).toBeVisible()
  await expect(stages.nth(2).getByText('authority.handoff.stage · TARGET_READY', { exact: true })).toBeVisible()
  await recovered.locator('summary').click()
  const event = JSON.parse((await recovered.locator('pre').textContent())!)
  expect(event).toMatchObject({ migrationId, entityId, sourceId: 'east', commandId: 'lease-lost-after-ready',
    eventOrigin: 'native.runtime', payload: { stage: 'RECOVERING', source: 'west', target: 'east' },
  })
  await recovered.getByRole('button', { name: 'Inspect entity' }).click()
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await expect(inspector.getByText('Entity #' + entityId, { exact: true })).toBeVisible()
  await expect(inspector.getByTestId('authority-cell')).toHaveText('east')
  await expect(inspector.getByTestId('authority-epoch')).toHaveText(process.env.WF_STUDIO_HANDOFF_EPOCH!)
  await inspector.getByText('Command receipt', { exact: true }).click()
  await inspector.getByLabel('Command ID').fill('lease-lost-after-ready')
  await inspector.getByRole('button', { name: 'Inspect', exact: true }).click()
  await expect(inspector.getByText('Persistent business record', { exact: true })).toBeVisible()
})

test('shows acknowledged geometry publication in the native Timeline', async ({ page }) => {
  const split = process.env.WF_STUDIO_GEOMETRY_SPLIT!
  const merge = process.env.WF_STUDIO_GEOMETRY_MERGE!
  await page.goto('/#/world')
  await expect(page.getByLabel('Event type').getByRole('option', { name: 'topology.geometry.published' })).toBeAttached()
  await expect(page.getByText('Event history gap:', { exact: false })).toContainText('capture incomplete')
  await page.getByLabel('Event type').selectOption('topology.geometry.published')
  await page.getByLabel('Event scope field').selectOption('correlationId')
  await page.getByLabel('Event scope filter').fill(split)
  const published = page.locator('details.event')
  await expect(published).toHaveCount(1)
  await expect(published.getByText('Runtime', { exact: true })).toBeVisible()
  await published.locator('summary').click()
  expect(JSON.parse((await published.locator('pre').textContent())!)).toMatchObject({
    eventOrigin: 'native.runtime', correlationId: split, topologyVersion: '2',
    payload: {
      previousTopologyVersion: '1', revision: process.env.WF_STUDIO_GEOMETRY_REVISION,
      rewrittenRecords: process.env.WF_STUDIO_GEOMETRY_REWRITES,
    },
  })
  await page.getByLabel('Event scope filter').fill(merge)
  await expect(page.getByText('No matching events in this subscription.')).toBeVisible()
  const entity = process.env.WF_STUDIO_GEOMETRY_ENTITY!
  const newSocket = page.waitForEvent('websocket', { predicate: (socket) => socket.url().includes('/studio/v1/stream?') })
  const nextSnapshot = newSocket.then(async (socket) => {
    const first = await socket.waitForEvent('framereceived')
    return JSON.parse(first.payload.toString())
  })
  await page.getByRole('button', { name: 'Resync viewport' }).click()
  expect(await nextSnapshot).toMatchObject({
    type: 'snapshot', sequence: '1', snapshot: { topologyVersion: '3',
      entities: expect.arrayContaining([expect.objectContaining({ id: entity, authorityCell: 'west', authorityWorker: 'west' })]),
    },
  })
  await expect(page.getByText('Viewport resynchronized from a fresh snapshot')).toBeVisible()
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await inspector.getByLabel('Entity ID').fill(entity)
  await inspector.getByRole('button', { name: 'Find' }).click()
  await expect(inspector.getByTestId('authority-cell')).toHaveText('west')
})


test('shows an authority-only handoff and follows its real Trace', async ({ page }) => {
  const migrationId = process.env.WF_STUDIO_HANDOFF_MIGRATION!
  const entityId = process.env.WF_STUDIO_HANDOFF_ENTITY!
  const traceId = process.env.WF_STUDIO_HANDOFF_TRACE!
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByLabel('Event type').selectOption('authority.handoff.stage')
  await page.getByLabel('Event scope field').selectOption('migrationId')
  await page.getByLabel('Event scope filter').fill(migrationId)
  const terminal = page.locator('details.event').filter({ has: page.getByText('authority.handoff.stage · COMMITTED', { exact: true }) })
  await expect(terminal).toHaveCount(1)
  await terminal.locator('summary').click()
  await expect(terminal.getByText('Authority-only offload', { exact: true })).toBeVisible()
  expect(JSON.parse((await terminal.locator('pre').textContent())!)).toMatchObject({
    entityId, migrationId, traceId, eventOrigin: 'native.runtime',
    payload: { authorityOnly: true, stage: 'COMMITTED', revision: process.env.WF_STUDIO_HANDOFF_REVISION, source: 'west', target: 'east' },
  })
  await terminal.getByRole('button', { name: 'Inspect entity' }).click()
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await expect(inspector.getByText('Entity #' + entityId, { exact: true })).toBeVisible()
  await expect(inspector.getByTestId('spatial-cell')).toHaveText('west')
  await expect(inspector.getByTestId('authority-cell')).toHaveText('east')
  await terminal.getByRole('button', { name: 'Inspect trace' }).click()
  const explorer = page.getByRole('region', { name: 'Trace Explorer' })
  await expect(explorer.locator('details.trace-span').first()).toBeVisible()
})


test('joins ten thousand published entities across two Workers', async ({ page }) => {
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const baseline = page.waitForEvent('websocket', { predicate: (socket) => {
    const url = new URL(socket.url())
    return url.pathname === '/studio/v1/stream' && url.searchParams.get('wide') === '1'
  } }).then(async (socket) => {
    const frame = await socket.waitForEvent('framereceived')
    return JSON.parse(frame.payload.toString())
  })
  await page.getByLabel('Viewport entity limit').selectOption('wide')
  const { type, sequence, snapshot } = await baseline
  expect(type).toBe('snapshot')
  expect(sequence).toBe('1')
  expect(snapshot.entities).toHaveLength(10_000)
  expect(snapshot.next).toBe('10000')
  expect(snapshot.tick).toBeUndefined()
  expect(snapshot.projectionSequence).toBeUndefined()
  const unique = new Set<string>()
  for (const [index, entity] of snapshot.entities.entries()) {
    const node = index % 2 === 0 ? 'west' : 'east'
    unique.add(entity.id)
    expect(entity.authorityWorker).toBe(node)
  }
  expect(unique.size).toBe(10_000)
  await expect(page.getByRole('heading', { name: 'VIEWPORT ENTITIES 10000' })).toBeVisible()
  await expect(page.locator('canvas[aria-label="Live world map"]')).toBeVisible()
  const inspector = page.getByRole('complementary', { name: 'Entity Inspector' })
  await inspector.getByLabel('Entity ID').fill('10000')
  await inspector.getByRole('button', { name: 'Find' }).click()
  await expect(inspector.getByTestId('authority-cell')).toHaveText('east')
})

test('shows a selected native durable motion commit and opens its Tick trace', async ({ page, request }) => {
  const entityId = process.env.WF_STUDIO_MOTION_ENTITY
  const eventId = process.env.WF_STUDIO_MOTION_EVENT
  test.skip(!entityId || !eventId, 'Requires the live durable-motion fixture.')
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  const caps = await (await request.get('/studio/v1/capabilities')).json()
  expect(caps.queries).toContain('native-motion-entity-events')
  await page.getByRole('button', { name: 'Event Timeline' }).click()
  await page.getByLabel('Event type', { exact: true }).selectOption('entity.state.changed')
  await page.getByLabel('Event scope field').selectOption('entityId')
  await page.getByLabel('Event scope filter').fill(entityId!)
  const event = page.locator('details.event').filter({ hasText: '\"eventId\": \"' + eventId + '\"' })
  await expect(event.getByText('Runtime', { exact: true })).toBeVisible()
  await event.locator('summary').click()
  expect(JSON.parse(await event.locator('pre').textContent() ?? '')).toMatchObject({
    entityId, eventId, stateVersion: process.env.WF_STUDIO_MOTION_VERSION, workerId: 'west', cellId: 'west',
    eventOrigin: 'native.runtime', traceId: process.env.WF_STUDIO_MOTION_TRACE, payload: { reason: 'durable_motion' },
  })
  await event.getByRole('button', { name: 'Inspect trace' }).click()
  await expect(page.getByText('world.tick', { exact: true }).first()).toBeVisible()
})

test('explains a rejected durable timer effect', async ({ page }) => {
  const timer = process.env.WF_STUDIO_HANDOFF_TIMER!
  await page.goto('/#/world')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByLabel('Event scope field').selectOption('timerId')
  await page.getByLabel('Event scope filter').fill(timer)
  const failed = page.locator('details.event').filter({ has: page.getByText('timer.failed', { exact: true }) })
  await expect(failed.getByText('Error', { exact: true })).toBeVisible()
  await failed.locator('summary').click()
  await expect(failed.getByText('version_conflict', { exact: true })).toBeVisible()
  await expect(failed.getByText('Diagnostic', { exact: true })).toBeVisible()
  expect(JSON.parse((await failed.locator('pre').textContent())!)).toMatchObject({
    timerId: timer, eventOrigin: 'native.runtime', sourceId: 'west',
    traceId: process.env.WF_STUDIO_HANDOFF_TRACE,
    payload: { outcome: 'skipped', revision: process.env.WF_STUDIO_HANDOFF_REVISION },
  })
  await expect(page.locator('details.event').getByText('timer.fired', { exact: true })).toBeVisible()
  await failed.getByRole('button', { name: 'Inspect trace' }).click()
  await expect(page.getByRole('region', { name: 'Trace Explorer' })).toBeVisible()
})
