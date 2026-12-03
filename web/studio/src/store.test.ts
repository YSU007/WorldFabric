import { beforeEach, describe, expect, it } from 'vitest'
import { connectionSchema, frameSchema } from './protocol'
import type { Entity, Frame } from './protocol'
import { applyFrame, resetWorld, selectEntity, useWorld } from './store'

const id = '9007199254740993'
const sampledAt = '2026-12-03T00:00:00Z'
const entity: Entity = {
  id, kind: 'player', version: '1', viewVersion: '1', epoch: '1', authorityCell: 'west', spatialCell: 'west',
  position: { X: -1, Y: 0 }, velocity: { X: 0, Y: 0 },
}
const initial: Extract<Frame, { type: 'snapshot' }> = {
  type: 'snapshot', streamId: 'source:1', sequence: '1',
  snapshot: { instanceId: 'test', worldId: 'w', spaceId: 's', sampledAt, topologyVersion: '1',
    tick: '0', simTimeNs: '0', entities: [entity], totalEntities: 1 },
}
const delta: Extract<Frame, { type: 'delta' }> = {
  type: 'delta', streamId: 'source:1', sequence: '2', base: '1',
  delta: { upsert: [{ ...entity, authorityCell: 'east', epoch: '2', version: '2' }], remove: [],
    sampledAt, tick: '1', simTimeNs: '100', totalEntities: 1, partial: false },
}

beforeEach(() => resetWorld('test'))
describe('live management protocol', () => {
  it('accepts a Sandbox waiting for an active world', () => {
    expect(connectionSchema.parse({ studioMode: 'sandbox' })).toEqual({ studioMode: 'sandbox' })
  })
  it('keeps 64-bit identities intact and rejects JSON numbers', () => {
    expect(frameSchema.safeParse(initial).success).toBe(true)
    const bad = { ...initial, snapshot: { ...initial.snapshot, entities: [{ ...entity, id: Number(id) }] } }
    expect(frameSchema.safeParse(bad).success).toBe(false)
    expect(applyFrame(initial)).toBe(true)
    expect(useWorld.getState().entities.has(id)).toBe(true)
  })
  it('merges deltas, discards repeats and requires resync on gaps', () => {
    applyFrame(initial)
    expect(applyFrame({ ...delta, sequence: '3' })).toBe(false)
    expect(applyFrame(delta)).toBe(true)
    expect(applyFrame(delta)).toBe(true)
    expect(useWorld.getState().entities.get(id)?.authorityCell).toBe('east')
    expect(applyFrame({ ...initial, streamId: 'source:2' })).toBe(true)
    expect(applyFrame(delta)).toBe(false)
    expect(useWorld.getState().entities.get(id)?.authorityCell).toBe('west')
  })
  it('clears a previous instance and its selection', () => {
    applyFrame(initial)
    selectEntity(id)
    expect(useWorld.getState().selected).toBe(id)
    resetWorld('other')
    expect(useWorld.getState().entities.size).toBe(0)
    expect(useWorld.getState().selected).toBeNull()
    expect(applyFrame(initial)).toBe(false)
  })
})
