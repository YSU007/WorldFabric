import { actionRegistry, actions, directions, type ActionID, type Binding, type InputContext } from './actions'

export type KeyStroke = Pick<KeyboardEvent, 'code' | 'key' | 'altKey' | 'metaKey' | 'ctrlKey' | 'shiftKey' | 'isComposing'> & Pick<Partial<KeyboardEvent>, 'getModifierState'>
export type Preset = 'studio' | 'strategy' | 'developer'
export type Keymap = { version: 1; preset: Preset; overrides: Partial<Record<ActionID, Binding[]>> }
export const defaultKeymap: Keymap = { version: 1, preset: 'studio', overrides: {} }
export const keymapStorageKey = 'worldfabric.studio.keymap'
export const maxKeymapBytes = 32768
const placements: Record<string, string> = { Space: ' ', BracketLeft: '[', BracketRight: ']', Minus: '-', Equal: '=', Comma: ',', Period: '.', Slash: '/', Backslash: '\\', Semicolon: ';', Quote: "'", Backquote: '`' }
const supportedCode = /^(Key[A-Z]|Digit[0-9]|Arrow(?:Up|Down|Left|Right)|Home|End|Page(?:Up|Down)|Insert|Delete|Backspace|Enter|Escape|Space|Bracket(?:Left|Right)|Minus|Equal|Comma|Period|Slash|Backslash|Semicolon|Quote|Backquote|F[1-9]|F1[0-2])$/
const supportedKey = /^(Arrow(?:Up|Down|Left|Right)|Home|End|Page(?:Up|Down)|Insert|Delete|Backspace|Enter|Escape|F[1-9]|F1[0-2])$/
const presetLabels = { strategy: 'Strategy Navigation', developer: 'Developer / IDE', studio: 'Studio Default' }
export const presets = Object.entries(presetLabels) as [Preset, string][]
const byContext = new Map<InputContext, ActionID[]>()
for (const [id, action] of actions) {
  const group = byContext.get(action.context) ?? []
  group.push(id)
  byContext.set(action.context, group)
}

const compatibleDefaults = new Set<ActionID>([
  'aoi.player.edit.begin', 'camera.menu.open', 'camera.fit.selection', 'selection.inspect', 'inspector.search.focus',
  'inspector.events.open', 'timeline.previous', 'timeline.next', 'timeline.filter.focus', 'studio.palette.open',
])

function contextsOverlap(first: InputContext, second: InputContext) {
  return first === second || first === 'global' || second === 'global'
}

export function bindingsFor(map: Keymap, id: ActionID): readonly Binding[] {
  if (map.overrides[id]) return map.overrides[id]
  // Apply new defaults only where they do not conflict with saved bindings.
  if (compatibleDefaults.has(id)) {
    const defaults: readonly Binding[] = actionRegistry[id].bindings
    return defaults.filter((candidate) => {
      if (id === 'studio.palette.open' && candidate.key !== 'F2') return true
      return !actions.some(([other, action]) => contextsOverlap(action.context, actionRegistry[id].context) &&
        map.overrides[other]?.some((binding) => overlap(id, candidate, other, binding)))
    })
  }
  if (map.preset === 'strategy' && directions[id]) return actionRegistry[id].bindings.filter((binding) => 'key' in binding)
  if (map.preset === 'developer') {
    if (id === 'workspace.events.open') return [{ code: 'Digit1', primary: true, shift: true }]
    if (id === 'workspace.trace.open') return [{ code: 'Digit2', primary: true, shift: true }]
    if (id === 'workspace.diagnostics.open') return [{ code: 'Digit3', primary: true, shift: true }]
  }
  return actionRegistry[id].bindings
}

function canonicalKey(code: string) {
  if (/^Key[A-Z]$/.test(code) || /^Digit[0-9]$/.test(code)) return code.at(-1)!
  return placements[code] ?? code
}

export function platformsPrimary(mac: boolean) {
  return mac ? 'Cmd' : 'Ctrl'
}

export function bindingLabel(binding: Binding, mac: boolean): string {
  const key = binding.key ?? canonicalKey(binding.code!)
  const label = key === ' ' ? 'Space' : key.replace(/^Arrow/, '')
  return [binding.primary && platformsPrimary(mac), binding.shift && 'Shift', binding.alt && 'Alt',
    (label.length === 1 ? label.toUpperCase() : label) + (binding.code ? ' · physical' : '')].filter(Boolean).join('+')
}

export function isMacPlatform(): boolean {
  return typeof navigator !== 'undefined' && /Mac|iPhone|iPad/.test(navigator.platform)
}

function allowedModifierVariants(id: ActionID, binding: Binding) {
  const flexible = !binding.primary && !binding.alt && !binding.shift
  const flexibleShift = Boolean(directions[id]) || id.startsWith('aoi.size.') ||
    Boolean(binding.key && /^[^\p{L}\p{N} ]$/u.test(binding.key))
  return { shift: flexible && flexibleShift, alt: flexible && (Boolean(directions[id] && binding.code) || id.startsWith('aoi.size.')) }
}

function matches(id: ActionID, binding: Binding, event: KeyStroke, mac: boolean) {
  const primary = mac ? event.metaKey : event.ctrlKey
  if ((mac ? event.ctrlKey : event.metaKey) || primary !== Boolean(binding.primary)) return false
  const flex = allowedModifierVariants(id, binding)
  if (!flex.alt && event.altKey !== Boolean(binding.alt) || !flex.shift && event.shiftKey !== Boolean(binding.shift)) return false
  return binding.code ? event.code === binding.code : event.key.toLowerCase() === binding.key?.toLowerCase()
}

export function compositional(event: KeyStroke) {
  return event.isComposing || event.getModifierState?.('AltGraph') || event.key === 'Dead' || event.key === 'Process' || event.key === 'Unidentified'
}

export function resolveInContext(event: KeyStroke, context: InputContext, map: Keymap, mac: boolean): ActionID | undefined {
  if (compositional(event) || isReservedEvent(event, mac)) return
  const candidates = byContext.get(context)?.filter((id) =>
    bindingsFor(map, id).some((binding) => matches(id, binding, event, mac)))
  return candidates?.length === 1 ? candidates[0] : undefined
}

function reserved(key: string, primary: boolean, shift: boolean, alt: boolean) {
  // Keep browser history, tab management, page reload, and accessibility shortcuts.
  return key === 'tab' || /^f(?:1|3|5|6|7|10|11|12)$/.test(key) ||
    alt && (key.startsWith('arrow') || key === 'home' || key === 'd' || key === 'f4') ||
    primary && (!shift && /^[0-9]$/.test(key) ||
      ['l', 'r', 't', 'w', 'n', 'f', 'j', 'h', 'o', 's', 'u', 'p', 'd', '=', '-', '+', ',', '.', '[', ']'].includes(key) || ['arrowleft', 'arrowright', 'pageup', 'pagedown'].includes(key))
}

function isReservedEvent(event: KeyStroke, mac: boolean) {
  return reserved(event.key.toLowerCase(), mac ? event.metaKey : event.ctrlKey, event.shiftKey, event.altKey)
}

export type KeymapIssue = 'binding' | 'fields' | 'unsupportedKey' | 'reserved' | 'object' | 'format' | 'invalidAction' | 'duplicate' | 'conflict' | 'captureConflict' | 'unusable' | 'tooLarge'

export class KeymapError extends Error {
  constructor(readonly issue: KeymapIssue, message: string,
    readonly context: { first?: ActionID; second?: ActionID; id?: string } = {}) {
    super(message)
  }
}

function validateBinding(binding: unknown): Binding {
  if (!binding || typeof binding !== 'object' || Array.isArray(binding)) throw new KeymapError('binding', 'Expected a key binding.')
  const row = binding as Record<string, unknown>
  if (Object.keys(row).some((field) => !['key', 'code', 'primary', 'shift', 'alt'].includes(field)) ||
    (row.key === undefined) === (row.code === undefined) ||
    ['primary', 'shift', 'alt'].some((field) => row[field] !== undefined && typeof row[field] !== 'boolean')) {
    throw new KeymapError('fields', 'Invalid key binding fields.')
  }
  const result: Binding = { ...(row.primary ? { primary: true } : {}), ...(row.shift ? { shift: true } : {}), ...(row.alt ? { alt: true } : {}),
    ...(typeof row.code === 'string' ? { code: row.code } : { key: String(row.key) }) }
  if (result.code ? !supportedCode.test(result.code) :
    typeof row.key !== 'string' || !(supportedKey.test(row.key) || /^\P{C}$/u.test(row.key))) {
    throw new KeymapError('unsupportedKey', 'Unsupported key. Try a printable key or a navigation key.')
  }
  const key = (result.key ?? canonicalKey(result.code!)).toLowerCase()
  if (reserved(key, Boolean(result.primary), Boolean(result.shift), Boolean(result.alt))) throw new KeymapError('reserved', 'This shortcut is reserved by the browser.')
  return result.key && result.key.length === 1 ? { ...result, key } : result
}

function overlap(a: ActionID, left: Binding, b: ActionID, right: Binding) {
  if (left.code && right.code && left.code !== right.code) return false
  const knownKey = (binding: Binding) => (binding.key ?? canonicalKey(binding.code!)).toLowerCase()
  const lm = allowedModifierVariants(a, left), rm = allowedModifierVariants(b, right)
  return knownKey(left) === knownKey(right) && Boolean(left.primary) === Boolean(right.primary) &&
    (lm.shift || rm.shift || Boolean(left.shift) === Boolean(right.shift)) &&
    (lm.alt || rm.alt || Boolean(left.alt) === Boolean(right.alt))
}

export function validateKeymap(input: unknown): Keymap {
  if (!input || typeof input !== 'object' || Array.isArray(input)) throw new KeymapError('object', 'Expected a Keymap object.')
  const row = input as Record<string, unknown>
  // Version 0 used the Studio defaults and named the override map bindings.
  const version = row.version
  const preset = version === 0 ? 'studio' : row.preset
  const overrides = version === 0 ? row.bindings : row.overrides
  if ((version !== 1 && version !== 0) || !presets.some(([id]) => id === preset) ||
    !overrides || typeof overrides !== 'object' || Array.isArray(overrides)) throw new KeymapError('format', 'Unsupported Keymap format or version.')
  const map: Keymap = { version: 1, preset: preset as Preset, overrides: {} }
  for (const [id, values] of Object.entries(overrides)) {
    if (!Object.hasOwn(actionRegistry, id) || !Array.isArray(values) || values.length > 4) throw new KeymapError('invalidAction', `Invalid bindings for ${id}.`, { id })
    map.overrides[id as ActionID] = values.map(validateBinding)
  }
  for (const [index, [a, first]] of actions.entries()) {
    const bs = bindingsFor(map, a)
    for (const [bindingIndex, binding] of bs.entries()) {
      if (bs.slice(0, bindingIndex).some((earlier) => overlap(a, binding, a, earlier))) throw new KeymapError('duplicate', `Duplicate shortcut for ${first.label}.`, { first: a })
      for (const [b, second] of actions.slice(index + 1)) {
        if (!contextsOverlap(first.context, second.context)) continue
        if (bindingsFor(map, b).some((other) => overlap(a, binding, b, other))) throw new KeymapError('conflict', `${first.label} conflicts with ${second.label}.`, { first: a, second: b })
      }
    }
  }
  return map
}

export function bindingFromEvent(event: KeyStroke, mac: boolean, physical: boolean): Binding {
  if (compositional(event) || (mac ? event.ctrlKey : event.metaKey) || isReservedEvent(event, mac)) {
    throw new KeymapError('unusable', 'This key cannot be used as a Studio shortcut.')
  }
  const primary = mac ? event.metaKey : event.ctrlKey
  const keyIncludesShift = !physical && !primary && !event.altKey && /^\P{L}$/u.test(event.key) && !/^[0-9 ]$/.test(event.key)
  return validateBinding({
    ...(physical ? { code: event.code } : { key: event.key }),
    primary, shift: event.shiftKey && !keyIncludesShift, alt: event.altKey,
  })
}

export function captureKeyBinding(map: Keymap, action: ActionID, event: KeyStroke, mac: boolean, physical: boolean): Binding {
  const binding = bindingFromEvent(event, mac, physical)
  const target = actionRegistry[action]
  for (const [other, definition] of actions) {
    if (!contextsOverlap(target.context, definition.context) ||
      !bindingsFor(map, other).some((existing) => matches(other, existing, event, mac))) continue
    if (other === action) throw new KeymapError('duplicate', `Duplicate shortcut for ${target.label}.`, { first: action })
    throw new KeymapError('captureConflict', `${target.label} conflicts with ${definition.label} for this key.`, { first: action, second: other })
  }
  return binding
}

export function parseKeymap(input: string): Keymap {
  if (input.length > maxKeymapBytes) throw new KeymapError('tooLarge', 'Keymap file exceeds 32 KiB.')
  return validateKeymap(JSON.parse(input))
}
