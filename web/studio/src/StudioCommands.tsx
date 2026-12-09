import { useLayoutEffect, useRef, useState, type ReactNode } from 'react'
import { actions, type ActionID } from './actions'
import { actionHint, focusAction, invokeAction, keymapLoadingError, saveKeymap, unavailableAction, useActionGroup, useKeymap } from './interaction'
import { captureKeyBinding, bindingLabel, bindingsFor, defaultKeymap, isMacPlatform, maxKeymapBytes, parseKeymap, presets, type Keymap, type Preset } from './keymap'
import { aggregateBudgetsKiB, defaultNavigationPreferences, getNavigationPreferences, saveNavigationPreferences } from './navigationPreferences'

type DialogMode = 'palette' | 'shortcuts' | 'keymap' | 'navigation'

export function StudioDialog({ title, close, children, wide = false }: {
  title: string; close: () => void; children: ReactNode; wide?: boolean
}) {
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
    <header><h2>{title}</h2><button type="button" onClick={close}>Close</button></header>
    {children}
  </dialog>
}

export function StudioCommands() {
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
    <button type="button" onClick={() => invokeAction('studio.palette.open')} title={actionHint('studio.palette.open', keymap)}>Commands</button>
    <button type="button" onClick={() => invokeAction('studio.shortcuts.open')} title={actionHint('studio.shortcuts.open', keymap)}>Shortcuts</button>
    {mode === 'palette' && <Palette close={close} recent={recent} run={run} />}
    {mode === 'shortcuts' && <KeymapDialog key="shortcuts" close={close} onSettings={() => invokeAction('studio.keymap.open')} />}
    {mode === 'keymap' && <KeymapDialog key="keymap" close={close} editable />}
    {mode === 'navigation' && <NavigationSettings close={close} />}
  </div>
}

function Palette({ close, recent, run }: { close: () => void; recent: ActionID[]; run: (id: ActionID) => void }) {
  const keymap = useKeymap()
  const [query, setQuery] = useState('')
  const [choice, setChoice] = useState(0)
  const needles = query.trim().toLowerCase().split(/\s+/).filter(Boolean)
  const visible = actions.filter(([id, action]) => action.palette !== false &&
    needles.every((word) => [action.label, action.category, action.aliases, action.description, id].some((field) => field?.toLowerCase().includes(word))))
    .sort(([a, x], [b, y]) => priority(a) - priority(b) || x.label.localeCompare(y.label))
  function priority(id: ActionID) {
    const position = needles.length ? -1 : recent.indexOf(id)
    return (unavailableAction(id) ? 20 : 0) + (position < 0 ? 9 : position)
  }
  const selected = Math.max(0, Math.min(visible.length - 1, choice))
  const select = (next: number) => {
    setChoice(next)
    document.getElementById('studio-command-' + visible[next]?.[0])?.scrollIntoView({ block: 'nearest' })
  }
  return <StudioDialog title="Command Palette" close={close}>
    <input data-dialog-focus aria-label="Search commands" role="combobox" aria-expanded={true} autoComplete="off"
      aria-controls="studio-command-list" aria-activedescendant={visible[selected] && 'studio-command-' + visible[selected][0]}
      value={query} placeholder="Search all commands" onChange={(event) => { setQuery(event.currentTarget.value); setChoice(0) }}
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
    <div className="command-list" id="studio-command-list" role="listbox" aria-label="Commands">
      {visible.map(([id, action], index) => {
        const reason = unavailableAction(id)
        return <button key={id} id={'studio-command-' + id} role="option" aria-selected={selected === index}
          aria-disabled={Boolean(reason)} type="button" tabIndex={-1} title={reason ?? action.description} onClick={() => run(id)}>
          <span>{action.label}<small>{reason ?? action.category}</small></span>
          <kbd>{bindingsFor(keymap, id).map((binding) => bindingLabel(binding, isMacPlatform())).join(' / ')}</kbd>
        </button>
      })}
      {!visible.length && <p>No matching commands.</p>}
    </div>
  </StudioDialog>
}

function NavigationSettings({ close }: { close: () => void }) {
  const [value, setValue] = useState(getNavigationPreferences)
  const [notice, setNotice] = useState('')
  function apply(next: typeof value) {
    setValue(next)
    setNotice(saveNavigationPreferences(next) ? '' : 'Settings apply for this tab. Browser storage is unavailable.')
  }
  return <StudioDialog title="Navigation Settings" close={close}>
    <div className="navigation-settings">
      <label>Vertical wheel and scroll
        <select data-dialog-focus value={value.wheel} onChange={(event) =>
          apply({ ...value, wheel: event.currentTarget.value === 'pan' ? 'pan' : 'zoom' })}>
          <option value="zoom">Zoom</option>
          <option value="pan">Pan</option>
        </select>
      </label>
      <p className="muted">Pinch zooms around the pointer. Horizontal scrolling and Shift + wheel pan.</p>
      {([
        ['cameraSpeed', 'Keyboard camera speed'],
        ['zoomSensitivity', 'Zoom sensitivity'],
        ['panSensitivity', 'Pointer pan sensitivity'],
      ] as const).map(([key, label]) => <label key={key}>{label}
        <input type="range" min=".25" max="3" step=".25" value={value[key]} aria-valuetext={value[key] + '×'}
          onChange={(event) => apply({ ...value, [key]: Number(event.currentTarget.value) })} />
        <output>{value[key]}×</output>
      </label>)}
      <label><input type="checkbox" checked={value.invertPan}
        onChange={(event) => apply({ ...value, invertPan: event.currentTarget.checked })} /> Invert pointer pan</label>
      <label><input type="checkbox" checked={value.smoothZoom}
        onChange={(event) => apply({ ...value, smoothZoom: event.currentTarget.checked })} /> Smooth zoom</label>
      <label>Aggregate frame target
        <select value={value.aggregateBudgetKiB} onChange={(event) =>
          apply({ ...value, aggregateBudgetKiB: Number(event.currentTarget.value) })}>
          {aggregateBudgetsKiB.map((budget) => <option key={budget} value={budget}>{budget.toLocaleString()} KiB</option>)}
        </select>
      </label>
      <button type="button" onClick={() => apply(defaultNavigationPreferences)}>Reset navigation settings</button>
      {notice && <p role="status">{notice}</p>}
    </div>
  </StudioDialog>
}

function KeymapDialog({ close, editable, onSettings }: { close: () => void; editable?: boolean; onSettings?: () => void }) {
  const keymap = useKeymap()
  const [query, setQuery] = useState('')
  const [category, setCategory] = useState('')
  const [capture, setCapture] = useState<ActionID | null>(null)
  const [physical, setPhysical] = useState(false)
  const [error, setError] = useState(keymapLoadingError)
  const [notice, setNotice] = useState('')
  const mac = isMacPlatform()
  const categories = [...new Set(actions.map(([, action]) => action.category))].sort()
  const text = query.trim().toLowerCase()
  const visible = actions.filter(([id, action]) => (!category || category === action.category) &&
    [id, action.label, action.category, action.aliases, action.description, ...bindingsFor(keymap, id).map((binding) => bindingLabel(binding, mac))]
      .some((value) => value?.toLowerCase().includes(text)))

  function update(next: () => Keymap) {
    setError('')
    setNotice('')
    try {
      setNotice(saveKeymap(next()) || 'Keymap saved.')
      setCapture(null)
    } catch (failure) {
      setError(failure instanceof Error ? failure.message : 'Keymap update failed.')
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

  return <StudioDialog title={editable ? 'Keymap Settings' : 'Keyboard Shortcuts'} close={close} wide>
    <div className="keymap-tools">
      <input data-dialog-focus aria-label="Search shortcuts" placeholder="Action or shortcut" value={query} onChange={(event) => setQuery(event.currentTarget.value)} />
      <select aria-label="Action category" value={category} onChange={(event) => setCategory(event.currentTarget.value)}>
        <option value="">All categories</option>
        {categories.map((label) => <option key={label}>{label}</option>)}
      </select>
      {editable ? <>
        <select aria-label="Keymap preset" value={keymap.preset}
          onChange={(event) => { const preset = event.currentTarget.value as Preset; update(() => ({ ...keymap, preset })) }}>
          {presets.map(([preset, label]) => <option key={preset} value={preset}>{label}</option>)}
        </select>
        <button type="button" onClick={() => update(() => defaultKeymap)}>Reset all</button>
        <button type="button" onClick={exportKeymap}>Export Keymap</button>
        <label className="import-recording">Import Keymap<input type="file" accept=".json,application/json" onChange={async (event) => {
          const file = event.currentTarget.files?.[0]
          event.currentTarget.value = ''
          if (!file) return
          try {
            if (file.size > maxKeymapBytes) throw new Error('Keymap file exceeds 32 KiB.')
            const payload = await file.text()
            update(() => parseKeymap(payload))
          } catch (failure) {
            setError(failure instanceof Error ? failure.message : 'Keymap import failed.')
          }
        }} /></label>
      </> : <>
        <button type="button" onClick={onSettings} title={actionHint('studio.keymap.open', keymap)}>Keymap Settings</button>
        <button type="button" onClick={() => invokeAction('studio.navigation.open')}
          title={actionHint('studio.navigation.open', keymap)}>Navigation Settings</button>
      </>}
    </div>
    {editable && <label className="physical-binding"><input type="checkbox" checked={physical} onChange={(event) => setPhysical(event.currentTarget.checked)} /> Bind by physical key position</label>}
    {error && <p role="alert" className="warning">{error}</p>}
    {notice && <p role="status">{notice}</p>}
    <div className="keymap-list">
      {visible.map(([id, action]) => {
        const bindings = bindingsFor(keymap, id)
        return <div className="keymap-row" key={id}>
          <div><b>{action.label}</b> <small>{action.category} · {action.context}</small>
            {action.capability && <small>Capability · {action.capability}</small>}
            {action.permission && <small>Permission · {action.permission}</small>}
            {action.confirmation && <small>Confirmation · {action.confirmation}</small>}
          </div>
          <div className="keymap-bindings">
            {bindings.map((binding, index) => <span key={index}><kbd>{bindingLabel(binding, mac)}</kbd>
              {editable && <button type="button" aria-label={`Remove ${bindingLabel(binding, mac)} from ${action.label}`}
                onClick={() => update(() => ({ ...keymap, overrides: { ...keymap.overrides, [id]: bindings.filter((_, i) => i !== index) } }))}>×</button>}</span>)}
            {!bindings.length && <small>Unbound</small>}
            {editable && (capture === id ? <input ref={(element) => { element?.focus() }} readOnly aria-label={`New shortcut for ${action.label}`}
              placeholder="Press a shortcut" onKeyDown={(event) => {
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
              }} /> : <button type="button" disabled={bindings.length >= 4} aria-label={`Add shortcut for ${action.label}`} onClick={() => setCapture(id)}>Add</button>)}
            {editable && keymap.overrides[id] && <button type="button" aria-label={`Restore shortcut defaults for ${action.label}`} onClick={() => update(() => {
              const overrides = { ...keymap.overrides }
              delete overrides[id]
              return { ...keymap, overrides }
            })}>Restore</button>}
          </div>
        </div>
      })}
      {!visible.length && <p>No matching shortcuts.</p>}
    </div>
  </StudioDialog>
}
