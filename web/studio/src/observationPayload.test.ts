import { describe, expect, it } from 'vitest'
import { observationPayloadBytes, maxObservationPayloadBytes, maxWideObservationPayloadBytes } from './observationPayload'

describe('WebSocket observation payload limits', () => {
  const encoder = new TextEncoder()

  it.each(['ascii', '界', 'ñ', '🧭', '😀é,a', '\uD800', '\uDC00'])('matches the encoded byte length of %s', (text) => {
    const bytes = encoder.encode(text).byteLength
    expect(observationPayloadBytes(text, bytes)).toBe(bytes)
    expect(observationPayloadBytes(text, bytes - 1)).toBeUndefined()
  })

  it('counts decoded string payloads against the standard and wide byte budgets', () => {
    const message = '界'.repeat(Math.floor(maxObservationPayloadBytes / 3))
    expect(observationPayloadBytes(message + '  ', maxObservationPayloadBytes)).toBe(maxObservationPayloadBytes)
    expect(observationPayloadBytes(message + '界', maxObservationPayloadBytes)).toBeUndefined()
    expect(observationPayloadBytes(message + '界', maxWideObservationPayloadBytes)).toBe(maxObservationPayloadBytes + 1)
  })
})
