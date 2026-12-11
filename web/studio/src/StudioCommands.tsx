import { JSONFileInput } from './JSONFileInput'
import { StudioError } from './i18n/StudioError'
import { useI18n, type MessageKey } from './i18n'
import { actionCategory, actionContext, actionDescription, actionLabel, matchingActions } from './i18n/actions'
import { useLayoutEffect, useRef, useState, type ReactNode } from 'react'
import { actions, type ActionID } from './actions'
import { actionHint, focusAction, invokeAction, keymapLoadingError, saveKeymap, unavailableAction, useActionGroup, useKeymap } from './interaction'
import { KeymapError, captureKeyBinding, bindingLabel, bindingsFor, defaultKeymap, isMacPlatform, maxKeymapBytes, parseKeymap, presets, type KeymapIssue, type Keymap, type Preset } from './keymap'
import { aggregateBudgetsKiB, defaultNavigationPreferences, getNavigationPreferences, saveNavigationPreferences } from './navigationPreferences'

const keymapIssueMessages = {
  binding: 'keymapIssue.binding',
  fields: 'keymapIssue.fields',
  unsupportedKey: 'keymapIssue.unsupportedKey',
  reserved: 'keymapIssue.reserved',
  object: 'keymapIssue.object',
  format: 'keymapIssue.format',
  invalidAction: 'keymapIssue.invalidAction',
  duplicate: 'keymapIssue.duplicate',
  conflict: 'keymapIssue.conflict',
  captureConflict: 'keymapIssue.captureConflict',
  unusable: 'keymapIssue.unusable',
  tooLarge: 'keymapIssue.tooLarge',
} as const satisfies Record<KeymapIssue, MessageKey>

type DialogMode = 'palette' | 'shortcuts' | 'keymap' | 'navigation'

export function StudioDialog({ title, close, children, wide = false }: {
  title: string; close: () => void; children: ReactNode; wide?: boolean
}) {
  const { t } = useI18n()
  const ref = useRef<HTMLDialogElement>(null)
  useLayoutEffect(() => {
    const dialog = ref.current
    if (!dialog) return
    dialog.showModal()
    dialog.querySelector<HTMLElement>('[data-dialog-focus]')?.focus()
    return () => { if (dialog.open) dialog.close() }
  }, [])
  return <dialog ref={ref} className={wide ? 'studio-dialog wide' : 'studio-dialog'} aria-label={title}
    onCancel={(event) => { event.preventDefault(); close() }}>
    <header><h2>{title}</h2><button type="button" onClick={close}>{t('common.close')}</button></header>
    {children}
  </dialog>
}

export function StudioCommands() {
  const { t } = useI18n()
  const [mode, setMode] = useState<DialogMode | null>(null)
  const [recent, setRecent] = useState<ActionID[]>([])
  const previous = useRef<HTMLElement>(undefined)
  const restoreFocus = useRef(false)
  const keymap = useKeymap()

  useLayoutEffect(() => {
    if (mode || !restoreFocus.current) return
    restoreFocus.current = false
    previous.current?.focus()
  }, [mode])

  function open(next: DialogMode) {
    if (!mode && document.activeElement instanceof HTMLElement) previous.current = document.activeElement
    setMode(next)
  }
  function close() {
    restoreFocus.current = true
    setMode(null)
  }
  useActionGroup({ handlers: {
    'studio.palette.open': { run: () => open('palette') },
    'studio.shortcuts.open': { run: () => open('shortcuts') },
    'studio.keymap.open': { run: () => open('keymap') },
    'studio.navigation.open': { run: () => open('navigation') },
  } })

  function run(id: ActionID) {
    if (unavailableAction(id)) return
    if (id === 'studio.shortcuts.open' || id === 'studio.keymap.open' || id === 'studio.navigation.open') {
      invokeAction(id)
      return
    }
    setRecent((previous) => [id, ...previous.filter((item) => id !== item)].slice(0, 8))
    setMode(null)
    const target = previous.current
    requestAnimationFrame(() => {
      target?.focus()
      focusAction(id)
      invokeAction(id)
    })
  }

  return <div className="studio-command-tools">
    <button type="button" onClick={() => invokeAction('studio.palette.open')} title={actionHint('studio.palette.open', keymap)}>{t('commands.open')}</button>
    <button type="button" onClick={() => invokeAction('studio.shortcuts.open')} title={actionHint('studio.shortcuts.open', keymap)}>{t('commands.shortcuts')}</button>
    {mode === 'palette' && <Palette close={close} recent={recent} run={run} />}
    {mode === 'shortcuts' && <KeymapDialog key="shortcuts" close={close} onSettings={() => invokeAction('studio.keymap.open')} />}
    {mode === 'keymap' && <KeymapDialog key="keymap" close={close} editable />}
    {mode === 'navigation' && <NavigationSettings close={close} />}
  </div>
}

function Palette({ close, recent, run }: { close: () => void; recent: ActionID[]; run: (id: ActionID) => void }) {
  const keymap = useKeymap()
  const [query, setQuery] = useState('')
  const { t, locale } = useI18n()
  const [choice, setChoice] = useState(0)
  const visible = matchingActions(query, locale).filter(([, action]) => action.palette !== false)
    .sort(([a], [b]) => priority(a) - priority(b) || actionLabel(locale, a).localeCompare(actionLabel(locale, b), locale))
  function priority(id: ActionID) {
    const position = query.trim() ? -1 : recent.indexOf(id)
    return (unavailableAction(id) ? 20 : 0) + (position < 0 ? 9 : position)
  }
  const selected = Math.max(0, Math.min(visible.length - 1, choice))
  const select = (next: number) => {
    setChoice(next)
    document.getElementById('studio-command-' + visible[next]?.[0])?.scrollIntoView({ block: 'nearest' })
  }
  return <StudioDialog title={t('commands.palette')} close={close}>
    <input data-dialog-focus aria-label={t('commands.search')} role="combobox" aria-expanded={true} autoComplete="off"
      aria-controls="studio-command-list" aria-activedescendant={visible[selected] && 'studio-command-' + visible[selected][0]}
      value={query} placeholder={t('commands.searchAll')} onChange={(event) => { setQuery(event.currentTarget.value); setChoice(0) }}
      onKeyDown={(event) => {
        if (event.nativeEvent.isComposing || event.key === 'Process') return
        if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
          event.preventDefault()
          select(Math.max(0, Math.min(visible.length - 1, selected + (event.key === 'ArrowDown' ? 1 : -1))))
        } else if (event.key === 'Enter' && visible[selected]) {
          event.preventDefault()
          run(visible[selected][0])
        }
      }} />
    <div className="command-list" id="studio-command-list" role="listbox" aria-label={t('commands.open')}>
      {visible.map(([id, action], index) => {
        const reason = unavailableAction(id)
        return <button key={id} id={'studio-command-' + id} role="option" aria-selected={selected === index}
          aria-disabled={Boolean(reason)} type="button" tabIndex={-1} title={reason ?? actionDescription(locale, id)} onClick={() => run(id)}>
          <span>{actionLabel(locale, id)}<small>{reason ?? actionCategory(locale, action.category)}</small></span>
          <kbd>{bindingsFor(keymap, id).map((binding) => bindingLabel(binding, isMacPlatform())).join(' / ')}</kbd>
        </button>
      })}
      {!visible.length && <p>{t('commands.empty')}</p>}
    </div>
  </StudioDialog>
}

function NavigationSettings({ close }: { close: () => void }) {
  const { t, number } = useI18n()
  const [value, setValue] = useState(getNavigationPreferences)
  const [storageUnavailable, setStorageUnavailable] = useState(false)
  function apply(next: typeof value) {
    setValue(next)
    setStorageUnavailable(!saveNavigationPreferences(next))
  }
  return <StudioDialog title={t('commands.navSettings')} close={close}>
    <div className="navigation-settings">
      <label>{t('commands.wheel')}
        <select data-dialog-focus value={value.wheel} onChange={(event) =>
          apply({ ...value, wheel: event.currentTarget.value === 'pan' ? 'pan' : 'zoom' })}>
          <option value="zoom">{t('commands.zoom')}</option>
          <option value="pan">{t('commands.pan')}</option>
        </select>
      </label>
      <p className="muted">{t('commands.wheelHint')}</p>
      {([
        ['cameraSpeed', 'commands.speed'],
        ['zoomSensitivity', 'commands.zoomSensitivity'],
        ['panSensitivity', 'commands.panSensitivity'],
      ] as const).map(([key, label]) => <label key={key}>{t(label)}
        <input type="range" min=".25" max="3" step=".25" value={value[key]} aria-valuetext={value[key] + '×'}
          onChange={(event) => apply({ ...value, [key]: Number(event.currentTarget.value) })} />
        <output>{value[key]}×</output>
      </label>)}
      <label><input type="checkbox" checked={value.invertPan}
        onChange={(event) => apply({ ...value, invertPan: event.currentTarget.checked })} /> {t('commands.invertPan')}</label>
      <label><input type="checkbox" checked={value.smoothZoom}
        onChange={(event) => apply({ ...value, smoothZoom: event.currentTarget.checked })} /> {t('commands.smoothZoom')}</label>
      <label>{t('commands.aggregateTarget')}
        <select value={value.aggregateBudgetKiB} onChange={(event) =>
          apply({ ...value, aggregateBudgetKiB: Number(event.currentTarget.value) })}>
          {aggregateBudgetsKiB.map((budget) => <option key={budget} value={budget}>{number(budget)} KiB</option>)}
        </select>
      </label>
      <button type="button" onClick={() => apply(defaultNavigationPreferences)}>{t('commands.resetNavigation')}</button>
      {storageUnavailable && <p role="status">{t('commands.storage')}</p>}
    </div>
  </StudioDialog>
}

function KeymapDialog({ close, editable, onSettings }: { close: () => void; editable?: boolean; onSettings?: () => void }) {
  const keymap = useKeymap()
  const [query, setQuery] = useState('')
  const { t, locale } = useI18n()
  const [category, setCategory] = useState('')
  const [capture, setCapture] = useState<ActionID | null>(null)
  const [physical, setPhysical] = useState(false)
  const [error, setError] = useState<unknown>(keymapLoadingError)
  const [notice, setNotice] = useState<MessageKey>()
  const mac = isMacPlatform()
  const categories = [...new Set(actions.map(([, action]) => action.category))].sort()
  const term = query.trim().toLocaleLowerCase(locale)
  const byText = new Set(matchingActions(query, locale).map(([id]) => id))
  const visible = actions.filter(([id, action]) => (!category || category === action.category) &&
    (byText.has(id) || bindingsFor(keymap, id).some((binding) => bindingLabel(binding, mac).toLocaleLowerCase(locale).includes(term))))

  function update(next: () => Keymap) {
    setError(undefined)
    setNotice(undefined)
    try {
      setNotice(saveKeymap(next()) ? 'commands.storage' : 'commands.saved')
      setCapture(null)
    } catch (failure) {
      setError(failure)
    }
  }

  function exportKeymap() {
    const url = URL.createObjectURL(new Blob([JSON.stringify(keymap, null, 2) + '\n'], { type: 'application/json' }))
    const download = document.createElement('a')
    download.href = url
    download.download = 'worldfabric-keymap.json'
    download.click()
    setTimeout(() => URL.revokeObjectURL(url), 0)
  }

  return <StudioDialog title={editable ? t('commands.keymap') : t('commands.reference')} close={close} wide>
    <div className="keymap-tools">
      <input data-dialog-focus aria-label={t('commands.searchShortcuts')} placeholder={t('commands.searchShortcutPlaceholder')} value={query} onChange={(event) => setQuery(event.currentTarget.value)} />
      <select aria-label={t('commands.category')} value={category} onChange={(event) => setCategory(event.currentTarget.value)}>
        <option value="">{t('commands.categories')}</option>
        {categories.map((label) => <option key={label} value={label}>{actionCategory(locale, label)}</option>)}
      </select>
      {editable ? <>
        <select aria-label={t('commands.keymapPreset')} value={keymap.preset}
          onChange={(event) => { const preset = event.currentTarget.value as Preset; update(() => ({ ...keymap, preset })) }}>
          {presets.map(([preset, label]) => <option key={preset} value={preset}>{label}</option>)}
        </select>
        <button type="button" onClick={() => update(() => defaultKeymap)}>{t('commands.reset')}</button>
        <button type="button" onClick={exportKeymap}>{t('commands.export')}</button>
        <JSONFileInput label={t('commands.import')} onFile={async (file) => {
          try {
            if (file.size > maxKeymapBytes) throw new KeymapError('tooLarge', 'Keymap file exceeds 32 KiB.')
            const payload = await file.text()
            update(() => parseKeymap(payload))
          } catch (failure) {
            setError(failure)
          }
        }} />
      </> : <>
        <button type="button" onClick={onSettings} title={actionHint('studio.keymap.open', keymap)}>{t('commands.keymap')}</button>
        <button type="button" onClick={() => invokeAction('studio.navigation.open')}
          title={actionHint('studio.navigation.open', keymap)}>{t('commands.navSettings')}</button>
      </>}
    </div>
    {editable && <label className="physical-binding"><input type="checkbox" checked={physical} onChange={(event) => setPhysical(event.currentTarget.checked)} /> {t('commands.physical')}</label>}
    {error instanceof KeymapError ? <p role="alert" className="warning">{t(keymapIssueMessages[error.issue], {
      id: error.context.id ?? '',
      first: error.context.first ? actionLabel(locale, error.context.first) : '',
      second: error.context.second ? actionLabel(locale, error.context.second) : '',
    })}</p> : Boolean(error) && <StudioError reason={error}
      fallback={typeof error === 'string' ? 'commands.keymapStartup' : 'commands.keymapFailure'} />}
    {notice && <p role="status">{t(notice)}</p>}
    <div className="keymap-list">
      {visible.map(([id, action]) => {
        const bindings = bindingsFor(keymap, id)
        return <div className="keymap-row" key={id}>
          <div><b>{actionLabel(locale, id)}</b> <small>{actionCategory(locale, action.category)} · {actionContext(locale, action.context)}</small>
            {action.capability && <small>{t('commands.capability', { value: action.capability })}</small>}
            {action.permission && <small>{t('commands.permission', { value: action.permission })}</small>}
            {action.confirmation && <small>{t('commands.confirmation', { value: action.confirmation })}</small>}
          </div>
          <div className="keymap-bindings">
            {bindings.map((binding, index) => <span key={index}><kbd>{bindingLabel(binding, mac)}</kbd>
              {editable && <button type="button" aria-label={t('commands.remove', { binding: bindingLabel(binding, mac), action: actionLabel(locale, id) })}
                onClick={() => update(() => ({ ...keymap, overrides: { ...keymap.overrides, [id]: bindings.filter((_, i) => i !== index) } }))}>×</button>}</span>)}
            {!bindings.length && <small>{t('commands.unbound')}</small>}
            {editable && (capture === id ? <input ref={(element) => { element?.focus() }} readOnly aria-label={t('commands.new', { action: actionLabel(locale, id) })}
              placeholder={t('commands.press')} onKeyDown={(event) => {
                if (event.nativeEvent.isComposing || ['Control', 'Meta', 'Shift', 'Alt'].includes(event.key)) return
                if (event.key === 'Tab') return
                event.preventDefault()
                if (event.key === 'Escape' && !event.shiftKey && !event.ctrlKey && !event.metaKey && !event.altKey) {
                  setCapture(null)
                  return
                }
                if (!event.repeat) update(() => ({
                  ...keymap, overrides: { ...keymap.overrides, [id]: [...bindings, captureKeyBinding(keymap, id, event.nativeEvent, mac, physical)] },
                }))
              }} /> : <button type="button" disabled={bindings.length >= 4} aria-label={t('commands.addFor', { action: actionLabel(locale, id) })} onClick={() => setCapture(id)}>{t('commands.add')}</button>)}
            {editable && keymap.overrides[id] && <button type="button" aria-label={t('commands.restoreFor', { action: actionLabel(locale, id) })} onClick={() => update(() => {
              const overrides = { ...keymap.overrides }
              delete overrides[id]
              return { ...keymap, overrides }
            })}>{t('commands.restore')}</button>}
          </div>
        </div>
      })}
      {!visible.length && <p>{t('commands.emptyShortcuts')}</p>}
    </div>
  </StudioDialog>
}
