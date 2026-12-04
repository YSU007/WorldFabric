import { useEffect, useRef, useState } from 'react'
import type { Integrity, Recording } from './recordingArchive'
import { listSavedRecordings, openSavedRecording, removeSavedRecording, saveRecording, type SavedRecording } from './recordingStorage'

export function SavedRecordings({ archive, disabled, onOpen }: {
  archive?: Recording; disabled: boolean; onOpen: (result: { archive: Recording; integrity: Integrity }) => void
}) {
  const mounted = useRef(false)
  const [items, setItems] = useState<SavedRecording[]>()
  const [pending, setPending] = useState(false)
  const [error, setError] = useState('')
  const [message, setMessage] = useState('')

  function failure(err: unknown) {
    setError(err instanceof Error ? err.message : 'Local recording storage is unavailable.')
  }

  useEffect(() => {
    mounted.current = true
    void listSavedRecordings().then((rows) => {
      if (mounted.current) setItems(rows)
    }, (err) => {
      if (mounted.current) failure(err)
    })
    return () => { mounted.current = false }
  }, [])

  async function perform(action: () => Promise<void>) {
    setPending(true)
    setError('')
    setMessage('')
    try { await action() } catch (err) { failure(err) }
    finally { setPending(false) }
  }

  const busy = disabled || pending || !items
  return <details className="saved-recordings">
    <summary>Saved recordings</summary>
    <div className="play-controls">
      <button disabled={busy || !archive} onClick={() => archive && void perform(async () => {
        setItems(await saveRecording(archive))
        setMessage('Recording saved on this device.')
      })}>Save on this device</button>
      <span>Up to four recordings for seven days.</span>
    </div>
    {message && <p role="status">{message}</p>}
    {error && <p className="warning" role="alert">{error}</p>}
    {items?.length ? <ul aria-label="Saved observation recordings">{items.map((item) => <li key={item.id}>
      <span>{item.worldId} · {item.spaceId} · <time dateTime={item.startedAt}>{new Date(item.startedAt).toLocaleString()}</time></span>
      <button disabled={busy} onClick={() => void perform(async () => {
        const next = await openSavedRecording(item.id)
        if (mounted.current) {
          onOpen(next)
          setMessage('Saved recording opened.')
        }
      })}>Open saved recording</button>
      <button disabled={busy} onClick={() => void perform(async () => {
        setItems(await removeSavedRecording(item.id))
        setMessage('Saved recording deleted.')
      })}>Delete saved recording</button>
    </li>)}</ul> : items && <p>No saved recordings.</p>}
  </details>
}
