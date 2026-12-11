import { useI18n, type MessageKey } from './i18n'
import { StudioError } from './i18n/StudioError'
import { useEffect, useRef, useState } from 'react'
import type { Integrity, Recording } from './recordingArchive'
import { listSavedRecordings, openSavedRecording, removeSavedRecording, saveRecording, type SavedRecording } from './recordingStorage'

export function SavedRecordings({ archive, disabled, visible, defaultOpen, onOpen }: {
  archive?: Recording; disabled: boolean; visible: boolean; defaultOpen: boolean;
  onOpen: (result: { archive: Recording; integrity: Integrity }) => void
}) {
  const { t, locale } = useI18n()
  const [search, setSearch] = useState('')
  const mounted = useRef(false)
  const [items, setItems] = useState<SavedRecording[]>()
  const [pending, setPending] = useState(false)
  const [error, setError] = useState<unknown>()
  const [message, setMessage] = useState<MessageKey>()

  function failure(err: unknown) {
    setError(err)
  }

  useEffect(() => {
    mounted.current = true
    return () => { mounted.current = false }
  }, [])
  useEffect(() => {
    if (!visible) return
    let current = true
    void listSavedRecordings().then((rows) => {
      if (current) setItems(rows)
    }, (err) => {
      if (current) failure(err)
    })
    return () => { current = false }
  }, [visible])

  async function perform(action: () => Promise<void>) {
    setPending(true)
    setError(undefined)
    setMessage(undefined)
    try { await action() } catch (err) { failure(err) }
    finally { setPending(false) }
  }

  const query = search.trim().toLocaleLowerCase(locale)
  const matches = items?.filter((item) => [item.worldId, item.spaceId].some((value) => value.toLocaleLowerCase(locale).includes(query)))
  const busy = disabled || pending || !items
  return <details className="saved-recordings" open={defaultOpen}>
    <summary>{t('recordings.saved')}</summary>
    <div className="play-controls">
      <button disabled={busy || !archive} onClick={() => archive && void perform(async () => {
        setItems(await saveRecording(archive))
        setMessage('recordings.savedNotice')
      })}>{t('recordings.saveDevice')}</button>
      <span>{t('recordings.retention')}</span>
      {!!items?.length && <input type="search" aria-label={t('recordings.search')}
        placeholder={t('recordings.search')} value={search} onChange={(event) => setSearch(event.currentTarget.value)} />}
    </div>
    {message && <p role="status">{t(message)}</p>}
    {Boolean(error) && <StudioError reason={error} />}
    {matches?.length ? <ul aria-label={t('recordings.list')}>{matches.map((item) => <li key={item.id}>
      <span>{item.worldId} · {item.spaceId} · <time dateTime={item.startedAt}>{new Date(item.startedAt).toLocaleString(locale)}</time></span>
      <button disabled={busy} onClick={() => void perform(async () => {
        const next = await openSavedRecording(item.id)
        if (mounted.current) {
          onOpen(next)
          setMessage('recordings.openedNotice')
        }
      })}>{t('recordings.openSaved')}</button>
      <button disabled={busy} onClick={() => void perform(async () => {
        setItems(await removeSavedRecording(item.id))
        setMessage('recordings.deletedNotice')
      })}>{t('recordings.deleteSaved')}</button>
    </li>)}</ul> : items && <p>{t(items.length ? 'recordings.noMatches' : 'recordings.noneSaved')}</p>}
  </details>
}
