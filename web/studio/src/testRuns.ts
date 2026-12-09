import { z } from 'zod'
import { APIError, reportSchema, sandboxAuditID, scenarioStatus, scenarioStep } from './protocol'

export const suitesSchema = z.array(z.object({
  schemaVersion: z.literal('v1'), id: z.string(), name: z.string(), cases: z.array(z.string()).max(32),
}))

const suiteReport = z.object({
  version: z.literal('v1'), suite: z.string(), startedAt: z.string(), finishedAt: z.string(),
  status: scenarioStatus, passed: z.boolean(), reports: z.array(reportSchema).max(32), details: z.string().optional(),
})

export const testRun = z.union([
  z.object({ id: z.string(), scenario: reportSchema, suite: z.undefined().optional(),
    auditId: sandboxAuditID.optional(), auditRecorded: z.boolean().optional() }),
  z.object({ id: z.string(), suite: suiteReport, scenario: z.undefined().optional(),
    auditId: z.undefined().optional(), auditRecorded: z.undefined().optional() }),
])

export const historySchema = z.array(testRun).max(12)
const updateSchema = z.discriminatedUnion('type', [
  z.object({ type: z.literal('started') }),
  z.object({ type: z.literal('step'), scenario: z.string(), step: scenarioStep }),
  z.object({ type: z.literal('finished'), run: testRun }),
])

export type TestRun = z.infer<typeof testRun>
export type StepUpdate = Extract<z.infer<typeof updateSchema>, { type: 'step' }>

type TestSelection = { scenario: string } | { suite: string } | { experiment: string; confirm: true }

export async function runTests(selection: TestSelection, signal: AbortSignal, update: (step: StepUpdate) => void) {
  const response = await fetch('/studio/v1/verify/watch', {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(selection), signal, cache: 'no-store',
  })
  if (!response.ok) {
    const failure = await response.json().catch(() => undefined)
    throw new APIError(failure?.code ?? 'unavailable', failure?.message ?? response.statusText)
  }
  if (!response.body || response.headers.get('Content-Type') !== 'application/x-ndjson') {
    throw new APIError('invalid_response', 'The server did not return a test result stream.')
  }
  const decoder = new TextDecoder()
  const reader = response.body.getReader()
  const maxFrame = 1_048_576
  let buffer = ''
  let steps = 0
  try {
    for (;;) {
      const chunk = await reader.read()
      if (chunk.done) throw new APIError('stream_closed', 'The connection closed before the test report arrived.')
      buffer += decoder.decode(chunk.value, { stream: true })
      let newline: number
      while ((newline = buffer.indexOf('\n')) !== -1) {
        if (newline > maxFrame) throw new APIError('invalid_response', 'Test report exceeds the stream limit.')
        const decoded = updateSchema.safeParse(JSON.parse(buffer.slice(0, newline)))
        if (!decoded.success) throw new APIError('invalid_response', 'The server returned an incompatible test result.')
        const message = decoded.data
        buffer = buffer.slice(newline + 1)
        if (message.type === 'finished') return message.run
        if (message.type === 'step') {
          if (++steps > 32 * 129) throw new APIError('invalid_response', 'Too many steps in the test stream.')
          update(message)
        }
      }
      if (buffer.length > maxFrame) throw new APIError('invalid_response', 'Test report exceeds the stream limit.')
    }
  } finally {
    await reader.cancel().catch(() => undefined)
    reader.releaseLock()
  }
}
