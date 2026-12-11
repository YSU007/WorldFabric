import { getLocale, translate, useLocale } from './i18n'
import { actionLabel } from './i18n/actions'
import { useWorld } from './store'
import { useLayoutEffect, useRef, useSyncExternalStore } from 'react'
import { actionRegistry, directions, worldActions, type ActionID, type InputContext, type WorldAction } from './actions'
import { bindingLabel, bindingsFor, defaultKeymap, isMacPlatform, keymapStorageKey, parseKeymap, resolveInContext, validateKeymap, type Keymap, type KeyStroke } from './keymap'

export { worldActions, type WorldAction } from './actions'

type ActionInput = Readonly<{ shiftKey: boolean; altKey: boolean; pointer?: { clientX: number; clientY: number } }>
type ActionHandler = {
  run: (modifiers: ActionInput) => void
  unavailable?: () => string | undefined
  pan?: (x: number, y: number, sourceTime?: number) => void
  hold?: (active: boolean) => void
}
type ActionGroup = {
  handlers: Partial<Record<ActionID, ActionHandler>>
  focused?: (element: Element | null) => boolean
  ownsNumericEditor?: (element: Element) => boolean
  focus?: () => void
}
const unmodified = { shiftKey: false, altKey: false }
const contextOrder: InputContext[] = ['aoi', 'replay', 'timeline', 'inspector', 'world', 'global']
const gameContextOrder: InputContext[] = ['game', 'global']
const groups = new Set<() => ActionGroup>()
const subscriptions = new Set<() => void>()
let keymap = defaultKeymap
let loaded = false
let loadingError = ''
type StudioInputScope = 'world' | 'workspace' | 'replay' | 'world-replay'
let studioInputScope: StudioInputScope = 'world'

export function setStudioInputScope(scope: StudioInputScope) {
  if (scope !== 'world' && useWorld.getState().playerControl) invokeAction('game.control.exit')
  studioInputScope = scope
}

function getKeymap(): Keymap {
  if (!loaded && typeof window !== 'undefined') {
    loaded = true
    try {
      const saved = window.localStorage.getItem(keymapStorageKey)
      if (saved) keymap = parseKeymap(saved)
    } catch {
      loadingError = 'Saved Keymap is unavailable. Studio defaults are active.'
    }
  }
  return keymap
}

function subscribe(fn: () => void) {
  subscriptions.add(fn)
  return () => { subscriptions.delete(fn) }
}

export function useKeymap() {
  useLocale()
  return useSyncExternalStore(subscribe, getKeymap, () => defaultKeymap)
}

export function keymapLoadingError() {
  return loadingError
}

export function saveKeymap(next: Keymap) {
  keymap = validateKeymap(next)
  loadingError = ''
  let message = ''
  try {
    window.localStorage.setItem(keymapStorageKey, JSON.stringify(keymap))
  } catch {
    message = 'Keymap applied for this tab. Browser storage is unavailable.'
  }
  for (const update of subscriptions) update()
  return message
}

function lookup(id: ActionID) {
  const context = actionRegistry[id].context
  const replaying = studioInputScope === 'replay' || studioInputScope === 'world-replay'
  if (id !== 'game.control.exit') {
    if (replaying && (id.startsWith('session.live-world.') || id.startsWith('aoi.') || id.startsWith('game.'))) return
    if ((studioInputScope === 'workspace' || studioInputScope === 'replay') &&
        (['world', 'aoi', 'inspector', 'game'].includes(context) || id === 'game.control.enter')) return
  }
  for (const provide of groups) {
    const group = provide()
    const handler = group.handlers[id]
    if (handler) return { group, handler }
  }
}

export function unavailableAction(id: ActionID) {
  const found = lookup(id)
  return found ? found.handler.unavailable?.() : translate(getLocale(), 'commands.unavailable')
}

export function invokeAction(id: ActionID, modifiers: ActionInput = unmodified): boolean {
  const found = lookup(id)
  if (!found || found.handler.unavailable?.()) return false
  found.handler.run(modifiers)
  return true
}

export function focusAction(id: ActionID) {
  lookup(id)?.group.focus?.()
}

export function actionShortcutLabel(id: ActionID, map: Keymap = getKeymap()): string {
  return bindingsFor(map, id).map((binding) => bindingLabel(binding, isMacPlatform())).join(' / ')
}

export function actionHint(id: ActionID, map: Keymap = getKeymap()): string {
  const label = actionLabel(getLocale(), id)
  const keys = actionShortcutLabel(id, map)
  return keys ? `${label} (${keys})` : label
}

export function resolveWorldAction(event: KeyStroke) {
  const id = resolveInContext(event, 'world', defaultKeymap, isMacPlatform())
  return id && Object.hasOwn(worldActions, id) ? id as WorldAction : undefined
}

export const worldActionHint = actionHint

function registerActions(provider: () => ActionGroup): () => void {
  groups.add(provider)
  return () => { groups.delete(provider) }
}

export function useActionGroup(group: ActionGroup) {
  const ref = useRef(group)
  useLayoutEffect(() => { ref.current = group })
  useLayoutEffect(() => registerActions(() => ref.current), [])
}

export function isStudioModalOpen(document: Document): boolean {
  return Boolean(document.querySelector('dialog[open], [aria-modal="true"]:not([hidden])'))
}

function editing(target: Element | null) {
  return Boolean(target?.closest('input:not([type="range"]), textarea, select, [contenteditable]:not([contenteditable="false"]), [role="textbox"]'))
}

export function attachStudioInput(document: Document, signal: AbortSignal): void {
  const window = document.defaultView
  if (!window || signal.aborted) return

  const options = { signal }
  const held = new Map<string, ActionID>()
  const actionHolds = new Map<string, { id: ActionID; hold: (active: boolean) => void }>()
  let stepFrame = 0
  let previous: number | undefined
  let panSourceTime: number | undefined
  let speed = 1

  const clear = () => {
    for (const hold of new Set([...actionHolds.values()].map((action) => action.hold))) hold(false)
    actionHolds.clear()
    held.clear()
    if (stepFrame) window.cancelAnimationFrame(stepFrame)
    stepFrame = 0
    previous = undefined
    panSourceTime = undefined
    speed = 1
  }
  const advance = (now: number) => {
    let x = 0, y = 0
    let pan: ActionHandler['pan']
    if (document.hidden || useWorld.getState().playerControl || isStudioModalOpen(document)) return clear()
    for (const id of new Set(held.values())) {
      const action = lookup(id)
      const vector = directions[id]
      if (!vector || !action || !action.group.focused?.(document.activeElement) || action.handler.unavailable?.()) return clear()
      pan = action.handler.pan
      x += vector[0]
      y += vector[1]
    }
    const seconds = previous === undefined ? 0 : Math.min(32, now - previous) / 1000
    if (seconds > 0 && (x || y)) {
      const pixels = 540 * speed * seconds / Math.hypot(x, y)
      pan?.(x * pixels, y * pixels, panSourceTime)
      panSourceTime = undefined
    }
    previous = now
    stepFrame = window.requestAnimationFrame(advance)
  }
  const updateSpeed = (event: KeyboardEvent) => {
    speed = event.altKey ? .25 : event.shiftKey ? 2 : 1
  }
  window.addEventListener('keydown', (event) => {
    const target = document.activeElement
    if (event.defaultPrevented || document.hidden || isStudioModalOpen(document)) return
    const textInput = editing(target)
    const numericEscape = textInput && event.key === 'Escape' && target?.matches('input[type="number"]')
    if (textInput && !numericEscape) return
    updateSpeed(event)
    for (const context of useWorld.getState().playerControl ? gameContextOrder : contextOrder) {
      const id = resolveInContext(event, context, getKeymap(), isMacPlatform())
      if (!id) continue
      const registered = lookup(id)
      if (!registered) continue
      if (textInput) {
        if (id !== 'aoi.edit.cancel' || !target || !registered.group.ownsNumericEditor?.(target)) continue
      } else if (context !== 'global' && !registered.group.focused?.(target)) continue
      if (registered.handler.unavailable?.()) continue
      event.preventDefault()
      const action = actionRegistry[id]
      const repeat = 'repeat' in action ? action.repeat : undefined
      if (repeat === 'held') {
        const hold = registered.handler.hold
        const key = event.code || event.key
        if (hold && !event.repeat && !actionHolds.has(key)) {
          const alreadyHeld = [...actionHolds.values()].some((binding) => binding.id === id)
          actionHolds.set(key, { id, hold })
          if (!alreadyHeld) hold(true)
        }
      } else if (repeat === 'continuous' && !event.ctrlKey && !event.metaKey) {
        if (!event.repeat) {
          held.set(event.code || event.key, id)
          if (event.isTrusted) panSourceTime ??= event.timeStamp
        }
        if (!stepFrame && held.size) stepFrame = window.requestAnimationFrame(advance)
      } else if (!event.repeat) {
        invokeAction(id, event)
        if (numericEscape) document.querySelector<HTMLCanvasElement>('canvas[data-studio-map]')?.focus()
      }
      return
    }
  }, options)
  window.addEventListener('keyup', (event) => {
    updateSpeed(event)
    const key = event.code || event.key
    held.delete(key)
    const action = actionHolds.get(key)
    if (action) {
      actionHolds.delete(key)
      if (![...actionHolds.values()].some((binding) => binding.id === action.id)) action.hold(false)
    }
    if (!held.size && !actionHolds.size) clear()
  }, options)
  const deactivate = () => {
    clear()
    if (useWorld.getState().playerControl) invokeAction('game.control.exit')
  }
  window.addEventListener('blur', deactivate, options)
  window.addEventListener('offline', deactivate, options)
  document.addEventListener('focusout', clear, options)
  document.addEventListener('visibilitychange', () => { if (document.hidden) deactivate() }, options)
  document.addEventListener('compositionstart', clear, options)
  const unsubscribeMode = useWorld.subscribe((state, previous) => {
    if (state.playerControl !== previous.playerControl) clear()
  })
  signal.addEventListener('abort', () => { unsubscribeMode(); clear() }, { once: true })
  subscribeUntilAbort(clear, signal)
}

function subscribeUntilAbort(run: () => void, signal: AbortSignal) {
  const remove = subscribe(run)
  signal.addEventListener('abort', remove, { once: true })
}

type MapPointerHandlers = {
  down: (event: PointerEvent) => void
  move: (event: PointerEvent) => void
  leave: () => void
  up: (event: PointerEvent) => void
  cancel: (pointer?: number) => void
  deactivate: () => void
  doubleClick: (event: MouseEvent) => void
  wheel: (event: WheelEvent) => void
}

export function attachMapPointers(canvas: HTMLCanvasElement, handlers: MapPointerHandlers, signal: AbortSignal) {
  if (signal.aborted) return
  const document = canvas.ownerDocument
  const options = { signal }
  const captured = new Set<number>()
  const blocked = () => document.hidden || isStudioModalOpen(document) || Boolean(useWorld.getState().playerControl)
  canvas.dataset.studioMap = 'true'
  canvas.addEventListener('pointerdown', (event) => {
    if (blocked()) return
    handlers.down(event)
    if (canvas.hasPointerCapture(event.pointerId)) captured.add(event.pointerId)
  }, options)
  canvas.addEventListener('pointermove', (event) => {
    if (blocked()) handlers.cancel(event.pointerId)
    else handlers.move(event)
  }, options)
  canvas.addEventListener('pointerup', (event) => {
    if (blocked()) handlers.cancel(event.pointerId)
    else handlers.up(event)
  }, options)
  canvas.addEventListener('pointerleave', handlers.leave, options)
  canvas.addEventListener('pointercancel', (event) => { handlers.leave(); handlers.cancel(event.pointerId) }, options)
  canvas.addEventListener('lostpointercapture', (event) => {
    captured.delete(event.pointerId)
    handlers.cancel(event.pointerId)
  }, options)
  canvas.addEventListener('dblclick', (event) => {
    if (!blocked()) handlers.doubleClick(event)
  }, options)
  canvas.addEventListener('wheel', (event) => {
    if (!blocked()) handlers.wheel(event)
  }, { ...options, passive: false })
  canvas.addEventListener('contextmenu', (event) => {
    if (blocked()) return
    const pointer = event.clientX || event.clientY ? { clientX: event.clientX, clientY: event.clientY } : undefined
    if (invokeAction('camera.menu.open', { shiftKey: event.shiftKey, altKey: event.altKey, pointer })) event.preventDefault()
  }, options)
  const deactivate = () => {
    handlers.deactivate()
    for (const pointer of captured) {
      if (canvas.hasPointerCapture(pointer)) canvas.releasePointerCapture(pointer)
    }
    captured.clear()
  }
  document.addEventListener('focusin', () => { if (isStudioModalOpen(document)) deactivate() }, options)
  document.defaultView?.addEventListener('blur', deactivate, options)
  document.addEventListener('visibilitychange', () => { if (document.hidden) deactivate() }, options)
  const unsubscribe = useWorld.subscribe((state, previous) => {
    if (state.playerControl !== previous.playerControl && state.playerControl) deactivate()
  })
  signal.addEventListener('abort', unsubscribe, { once: true })
}

export type WorldCommands = {
  enabled: (id: WorldAction) => boolean
  invoke: (id: WorldAction) => void
  pan: (x: number, y: number, sourceTime?: number) => void
  holdPan: (active: boolean) => void
  keysActive: () => boolean
}

export function registerWorldActions(canvas: HTMLCanvasElement, commands: WorldCommands, signal: AbortSignal): void {
  if (signal.aborted) return
  const group: ActionGroup = {
    focused: (element) => element === canvas && commands.keysActive(),
    focus: () => canvas.focus(),
    handlers: {},
  }
  for (const id of Object.keys(worldActions) as WorldAction[]) {
    const vector = directions[id]
    group.handlers[id] = {
      unavailable: () => commands.enabled(id) ? undefined : id === 'selection.select.visible'
        ? translate(getLocale(), 'availability.detailViewport') : id === 'camera.view.previous' || id === 'camera.view.next'
          ? translate(getLocale(), 'availability.noViewInDirection') : translate(getLocale(), 'availability.locatedEntity'),
      run: () => vector ? commands.pan(vector[0] * 80, vector[1] * 80) : commands.invoke(id),
      pan: vector ? commands.pan : undefined,
      hold: id === 'camera.pan.temporary' ? commands.holdPan : undefined,
    }
  }
  const remove = registerActions(() => group)
  signal.addEventListener('abort', remove, { once: true })
}
