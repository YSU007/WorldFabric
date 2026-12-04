import { beforeAll, describe, expect, it } from 'vitest'
import { webcrypto } from 'node:crypto'
import { readRecording, sampleAt, writeRecording } from './recordingArchive'
import type { Recording } from './recordingArchive'
import type { Entity, Snapshot } from './protocol'

beforeAll(() => {
  if (!globalThis.crypto?.subtle) Object.defineProperty(globalThis, 'crypto', { value: webcrypto, configurable: true })
})

const observedAt = '2026-12-04T00:00:00.000Z'
const actor: Entity = {
  id: '9007199254740993', kind: 'actor', position: { X: 1, Y: 2 },
  viewVersion: '1', version: '1', spatialCell: 'west', authorityCell: 'west', epoch: '1',
}
function snapshot(): Snapshot {
  return {
    worldId: 'test-world', spaceId: 'world-space', instanceId: 'test-instance', topologyVersion: '1', sampledAt: observedAt,
    entities: [actor], tick: '10', simTimeNs: '500000000',
  }
}
function recording(): Recording {
  return {
    version: 'v2', type: 'observation-recording', worldId: 'test-world', instanceId: 'test-instance', startedAt: observedAt,
    space: {
      id: 'world-space', bounds: { Min: { X: 0, Y: 0 }, Max: { X: 12, Y: 12 } },
      topologyVersion: '1', chunkSize: 8, cadence: 'fixed', cells: [], layers: [],
    },
    entries: [
      { elapsedMs: 0, receivedAt: observedAt, frame: { type: 'snapshot', streamId: 'first', sequence: '42', snapshot: snapshot() } },
      { elapsedMs: 250, receivedAt: observedAt, frame: {
        type: 'delta', streamId: 'first', base: '42', sequence: '43', delta: {
          sampledAt: observedAt, upsert: [{ ...actor, authorityCell: 'east', epoch: '2' }],
          remove: [], tick: '15', simTimeNs: '750000000', partial: false,
        },
      } },
      { elapsedMs: 500, receivedAt: observedAt, frame: {
        type: 'snapshot', streamId: 'reconnected', sequence: '1',
        snapshot: { ...snapshot(), entities: [], tick: '20', simTimeNs: '1000000000' },
      } },
    ],
  }
}

describe('observation archive', () => {
  it('reconstructs seek state and resets viewport state on a new stream', async () => {
    const { archive, integrity } = await readRecording(await writeRecording(recording()))
    expect(integrity).toBe('verified')
    expect(sampleAt(archive, 0)?.snapshot.entities).toEqual([actor])
    const after = sampleAt(archive, 1)
    expect(after?.snapshot.entities[0]).toMatchObject({ id: actor.id, authorityCell: 'east', epoch: '2' })
    expect(after?.snapshot.simTimeNs).toBe('750000000')
    expect(sampleAt(archive, 2)?.snapshot.entities).toEqual([])
    expect(sampleAt(archive, 0)?.snapshot.entities).toEqual([actor])
  })

  it('rejects tampered data and invalid delta sequences', async () => {
    const wire = JSON.parse(await writeRecording(recording()))
    wire.data = wire.data.replace('test-world', 'other-world')
    await expect(readRecording(JSON.stringify(wire))).rejects.toThrow(/integrity/)
    const broken = recording()
    const frame = broken.entries[1].frame
    if (frame.type !== 'delta') throw new Error('test needs an actual delta')
    frame.base = '41'
    await expect(writeRecording(broken)).rejects.toThrow(/delta/)
  })

  it('imports the previous snapshot-only format with clear provenance', async () => {
    const source = recording()
    const { archive, integrity } = await readRecording(JSON.stringify({
      type: 'observation-recording', version: 'v1', space: source.space, frames: [{ snapshot: snapshot(), events: [] }],
    }))
    expect(integrity).toBe('legacy')
    expect(sampleAt(archive, 0)?.snapshot.entities[0].id).toBe(actor.id)
    expect((await readRecording(await writeRecording(archive))).integrity).toBe('legacy')
  })
})
