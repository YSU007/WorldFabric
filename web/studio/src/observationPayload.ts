export const maxObservationPayloadBytes = 2 * 1024 * 1024
export const maxWideObservationPayloadBytes = 8 * 1024 * 1024

// WebSocket text is already decoded into UTF-16. Count its UTF-8 payload
// without making a second message-sized allocation.
export function observationPayloadBytes(message: string, maxBytes: number): number | undefined {
  if (message.length > maxBytes) return undefined
  if (!/[^\x00-\x7f]/.test(message)) return message.length
  let bytes = message.length
  for (let index = 0; index < message.length; index++) {
    const unit = message.charCodeAt(index)
    if (unit < 0x80) continue
    if (unit < 0x800) bytes++
    else {
      bytes += 2
      if (unit >= 0xd800 && unit <= 0xdbff) {
        const following = message.charCodeAt(index + 1)
        if (following >= 0xdc00 && following <= 0xdfff) index++
      }
    }
    if (bytes > maxBytes) return undefined
  }
  return bytes
}
