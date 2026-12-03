import { z } from 'zod'
import { create } from 'zustand'
import { snapshotSchema, spaceSchema, runtimeEventSchema } from './protocol'
import type { Space } from './protocol'
import { useWorld } from './store'

const byteLimit = 4 * 1024 * 1024
const frameLimit = 120
const frame = z.object({ snapshot: snapshotSchema, events: z.array(runtimeEventSchema).max(256) })
const archiveSchema = z.object({
  version: z.literal('v1'), type: z.literal('observation-recording'), space: spaceSchema,
  frames: z.array(frame).max(frameLimit),
}).refine((archive) => archive.frames.every(({ snapshot }) => snapshot.spaceId === archive.space.id &&
  snapshot.worldId === archive.frames[0]?.snapshot.worldId && snapshot.instanceId === archive.frames[0]?.snapshot.instanceId))
type Archive = z.infer<typeof archiveSchema>

type RecordingState = { archive: Archive | null; running: boolean; reason: string }
export const useRecording = create<RecordingState>(() => ({ archive: null, running: false, reason: '' }))

let unsubscribe: (() => void) | undefined
export function finishRecording(reason = '') {
  unsubscribe?.()
  unsubscribe = undefined
  useRecording.setState({ running: false, reason })
}

export function startRecording(instanceId: string, worldId: string, space: Space) {
  finishRecording()
  const archive: Archive = { version: 'v1', type: 'observation-recording', space, frames: [] }
  useRecording.setState({ archive, running: true })
  const encoder = new TextEncoder()
  let bytes = encoder.encode(JSON.stringify(archive)).length
  let lastSequence = ''
  let stream = ''
  let previousEvent = ''
  const capture = () => {
    const state = useWorld.getState()
    if (state.instanceId !== instanceId || state.spaceId && state.spaceId !== space.id) {
      finishRecording('World or Space changed.')
      return
    }
    const { sampledAt, topologyVersion } = state
    if (!sampledAt || state.status !== 'live') return
    if (topologyVersion !== space.topologyVersion) { finishRecording('Topology changed.'); return }
    if (stream === state.streamId && (lastSequence === state.sequence || archive.frames.length > 0 &&
      Date.parse(sampledAt) - Date.parse(archive.frames.at(-1)!.snapshot.sampledAt) < 400)) return
    stream = state.streamId
    lastSequence = state.sequence
    const eventIndex = state.events.findIndex((e) => e.eventId === previousEvent)
    const events = archive.frames.length ? state.events.slice(eventIndex + 1) : []
    previousEvent = state.events.at(-1)?.eventId ?? ''
    const next: Archive['frames'][number] = {
      snapshot: {
        instanceId, worldId, spaceId: space.id, topologyVersion, sampledAt, tick: state.tick || undefined,
        totalEntities: state.total ?? undefined, countScope: state.countScope || undefined,
        entities: [...state.entities.values()],
      },
      events,
    }
    const size = encoder.encode(JSON.stringify(next)).length + 1
    if (bytes + size > byteLimit || archive.frames.length === frameLimit) {
      finishRecording('Recording reached its storage limit.')
      return
    }
    bytes += size
    archive.frames.push(next)
    useRecording.setState({ archive: { ...archive, frames: [...archive.frames] } })
  }
  unsubscribe = useWorld.subscribe((state, before) => {
    if (state.sequence !== before.sequence || state.streamId !== before.streamId ||
      state.instanceId !== before.instanceId || state.spaceId !== before.spaceId) capture()
  })
  capture()
}

export async function importRecording(file: File) {
  if (file.size > byteLimit) throw new Error('Recording exceeds 4 MiB.')
  const parsed = archiveSchema.safeParse(JSON.parse(await file.text()))
  if (!parsed.success) throw new Error('Unsupported observation recording.')
  finishRecording()
  useRecording.setState({ archive: parsed.data })
}

export function exportRecording(archive: Archive) {
  const link = document.createElement('a')
  link.href = URL.createObjectURL(new Blob([JSON.stringify(archive)], { type: 'application/json' }))
  link.download = 'worldfabric-observation.json'
  link.click()
  setTimeout(() => URL.revokeObjectURL(link.href), 1000)
}
