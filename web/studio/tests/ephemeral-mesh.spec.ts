import { expect, test } from '@playwright/test'

test('shows the owning ephemeral Worker’s native entity events', async ({ page, request }) => {
  const entity = process.env.WF_STUDIO_EPHEMERAL_ENTITY!
  const version = process.env.WF_STUDIO_EPHEMERAL_VERSION!
  await page.goto('/')
  await expect(page.getByRole('status').getByText('Live connection')).toBeVisible()
  await page.getByLabel('Event scope field').selectOption('entityId')
  await page.getByLabel('Event scope filter').fill(entity)
  const runtimeEvent = (type: string) => page.locator('details.event > summary').filter({
    has: page.getByText(type, { exact: true }),
  }).filter({ has: page.getByText('Runtime', { exact: true }) })
  await expect(runtimeEvent('entity.created')).toBeVisible()
  await expect(runtimeEvent('entity.state.changed')).toBeVisible()
  await expect(runtimeEvent('authority.rejected')).toBeVisible()
  await page.getByRole('button', { name: /east-real/ }).click()
  await expect(page.getByTestId('authority-epoch')).toHaveText('1')

  const response = await request.get('/studio/v1/capabilities')
  expect(response.ok()).toBe(true)
  const caps = await response.json()
  expect(caps.eventTypes).toContain('entity.state.changed')
  expect(caps.eventTypes).not.toContain('authority.handoff.stage')
  const scope = new URLSearchParams({
    instance: caps.instanceId, world: caps.worldId, space: caps.spaces[0].id, worker: 'east', entity,
  })
  const report = await request.get('/studio/v1/events?' + scope)
  expect(report.ok(), await report.text()).toBe(true)
  expect((await report.json()).events).toContainEqual(expect.objectContaining({
    eventOrigin: 'native.runtime', type: 'entity.state.changed', entityId: entity, sourceId: 'east', workerId: 'east',
    stateVersion: version, epoch: '1', payload: expect.objectContaining({ authority: 'east', authorityCell: 'east' }),
  }))
})
