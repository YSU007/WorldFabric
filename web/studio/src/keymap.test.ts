import { describe, expect, it } from 'vitest'
import { bindingFromEvent, bindingsFor, captureKeyBinding, defaultKeymap, parseKeymap, resolveInContext, validateKeymap, type KeyStroke } from './keymap'

const stroke = (key: string, fields: Partial<KeyStroke> = {}): KeyStroke => ({
  key, code: '', ctrlKey: false, metaKey: false, shiftKey: false, altKey: false, isComposing: false, ...fields,
})

describe('versioned Studio keymap', () => {
  it('preserves existing semantic and physical defaults in all three presets', () => {
    for (const preset of ['studio', 'strategy', 'developer']) {
      expect(validateKeymap({ ...defaultKeymap, preset }).preset).toBe(preset)
    }
    expect(resolveInContext(stroke('z', { code: 'KeyW' }), 'world', defaultKeymap, false)).toBe('camera.pan.up')
    expect(resolveInContext(stroke('F'), 'world', defaultKeymap, false)).toBe('camera.focus.selection')
    expect(resolveInContext(stroke('?', { shiftKey: true }), 'global', defaultKeymap, false)).toBe('studio.shortcuts.open')
    expect(resolveInContext(stroke('Enter'), 'world', defaultKeymap, false)).toBe('selection.inspect')
    expect(resolveInContext(stroke('Enter'), 'aoi', defaultKeymap, false)).toBe('aoi.edit.apply')
    expect(resolveInContext(stroke('ArrowDown'), 'timeline', defaultKeymap, false)).toBe('timeline.next')
    expect(resolveInContext(stroke('F'), 'inspector', defaultKeymap, false)).toBe('inspector.search.focus')
  })

  it('selects the platform modifier and handles IME and browser shortcuts', () => {
    expect(resolveInContext(stroke('k', { ctrlKey: true }), 'global', defaultKeymap, false)).toBe('studio.palette.open')
    expect(resolveInContext(stroke('k', { metaKey: true }), 'global', defaultKeymap, true)).toBe('studio.palette.open')
    expect(resolveInContext(stroke('k', { ctrlKey: true }), 'global', defaultKeymap, true)).toBeUndefined()
    expect(resolveInContext(stroke('t', { isComposing: true }), 'world', defaultKeymap, false)).toBeUndefined()
    expect(resolveInContext(stroke('a', { code: 'KeyA', altKey: true, getModifierState: (key) => key === 'AltGraph' }),
      'world', defaultKeymap, false)).toBeUndefined()
    expect(resolveInContext(stroke('ArrowLeft', { altKey: true }), 'world', defaultKeymap, false)).toBeUndefined()
    expect(bindingFromEvent(stroke('é', { code: 'KeyE' }), false, false)).toEqual({ key: 'é' })
    expect(bindingFromEvent(stroke('é', { code: 'KeyE' }), false, true)).toEqual({ code: 'KeyE' })
    expect(() => bindingFromEvent(stroke('l', { ctrlKey: true }), false, false)).toThrow(/cannot be used/)
    expect(() => bindingFromEvent(stroke('3', { ctrlKey: true }), false, false)).toThrow(/cannot be used/)
    expect(bindingFromEvent(stroke('!', { ctrlKey: true, shiftKey: true }), false, false)).toEqual({ key: '!', primary: true, shift: true })
  })

  it('rejects same-context duplicates, overlaps with global actions and reserved keys', () => {
    expect(() => validateKeymap({ ...defaultKeymap, overrides: { 'camera.fit.world': [{ key: 'h' }] } })).toThrow(/conflicts/)
    expect(() => validateKeymap({ ...defaultKeymap, overrides: { 'camera.fit.world': [{ key: 'a' }] } })).toThrow(/conflicts/)
    expect(() => validateKeymap({ ...defaultKeymap, overrides: { 'camera.fit.world': [{ key: 'k', primary: true }] } })).toThrow(/conflicts/)
    expect(() => validateKeymap({ ...defaultKeymap, overrides: { 'camera.fit.world': [{ key: 'l', primary: true }] } })).toThrow(/reserved/)
    expect(() => validateKeymap({ ...defaultKeymap, overrides: { 'camera.fit.world': [{ key: 'b' }, { key: 'B' }] } })).toThrow(/Duplicate/)
    expect(validateKeymap({ ...defaultKeymap, overrides: { 'replay.toggle': [{ key: 'h' }] } }).version).toBe(1)
  })

  it('keeps saved World shortcuts when the Player AOI default overlaps', () => {
    const existing = parseKeymap('{"version":1,"preset":"studio","overrides":{"camera.fit.world":[{"code":"KeyP"}]}}')
    expect(bindingsFor(existing, 'aoi.player.edit.begin')).toEqual([])
    expect(resolveInContext(stroke('p', { code: 'KeyP' }), 'world', existing, false)).toBe('camera.fit.world')
    expect(resolveInContext(stroke('p'), 'world', defaultKeymap, false)).toBe('aoi.player.edit.begin')
    expect(() => validateKeymap({ ...existing, overrides: { ...existing.overrides, 'aoi.player.edit.begin': [{ key: 'p' }] } }))
      .toThrow(/conflicts/)
  })

  it('keeps a saved action assigned to Shift+F when the group fit default is added', () => {
    const existing = parseKeymap('{"version":1,"preset":"studio","overrides":{"camera.fit.world":[{"key":"f","shift":true}]}}')
    expect(bindingsFor(existing, 'camera.fit.selection')).toEqual([])
    expect(resolveInContext(stroke('f'), 'world', existing, false)).toBe('camera.focus.selection')
    expect(resolveInContext(stroke('F', { shiftKey: true }), 'world', existing, false)).toBe('camera.fit.world')
  })

  it('resolves the alternate palette shortcut and preserves an existing workspace assignment', () => {
    const existing = parseKeymap('{"version":1,"preset":"studio","overrides":{"camera.fit.world":[{"key":"F2"}]}}')
    expect(resolveInContext(stroke('F2'), 'global', defaultKeymap, false)).toBe('studio.palette.open')
    expect(resolveInContext(stroke('F2'), 'global', existing, false)).toBeUndefined()
    expect(resolveInContext(stroke('F2'), 'world', existing, false)).toBe('camera.fit.world')
    expect(resolveInContext(stroke('k', { ctrlKey: true }), 'global', existing, false)).toBe('studio.palette.open')
    expect(() => bindingFromEvent(stroke('P', { ctrlKey: true, shiftKey: true }), false, false)).toThrow(/cannot be used/)
  })

  it('preserves a saved action when new panel defaults share a binding', () => {
    const existing = parseKeymap('{"version":1,"preset":"studio","overrides":{"camera.fit.world":[{"key":"Enter"}],"camera.focus.selection":[],"studio.shortcuts.open":[{"key":"f"}]}}')
    expect(bindingsFor(existing, 'selection.inspect')).toEqual([])
    expect(bindingsFor(existing, 'inspector.search.focus')).toEqual([])
    expect(bindingsFor(existing, 'timeline.filter.focus')).toEqual([])
    expect(resolveInContext(stroke('Enter'), 'world', existing, false)).toBe('camera.fit.world')
    expect(resolveInContext(stroke('f'), 'global', existing, false)).toBe('studio.shortcuts.open')
  })

  it('round-trips explicit unbinds and migrates the previous plain binding map', () => {
    const map = parseKeymap('{"version":0,"bindings":{"camera.follow.entity":[{"key":"y"},{"code":"KeyJ"}],"camera.fit.world":[]}}')
    expect(map.version).toBe(1)
    expect(bindingsFor(map, 'camera.fit.world')).toEqual([])
    expect(resolveInContext(stroke('Home'), 'world', map, false)).toBeUndefined()
    expect(resolveInContext(stroke('y'), 'world', map, false)).toBe('camera.follow.entity')
    expect(parseKeymap(JSON.stringify(map))).toEqual(map)
    expect(() => parseKeymap('{"version":999,"overrides":{}}')).toThrow(/format or version/)
    expect(() => parseKeymap('{"version":1,"preset":"studio","overrides":{"__proto__":[]}}')).toThrow(/Invalid bindings/)
  })
})

it('rejects a mixed physical and semantic collision from an actual layout stroke', () => {
  expect(resolveInContext(stroke('q', { code: 'KeyA' }), 'world', defaultKeymap, false)).toBe('camera.pan.left')
  expect(() => captureKeyBinding(defaultKeymap, 'camera.fit.world', stroke('q', { code: 'KeyA' }), false, false))
    .toThrow(/conflicts with Pan left/)
  expect(captureKeyBinding(defaultKeymap, 'camera.fit.world', stroke('é', { code: 'KeyE' }), false, false))
    .toEqual({ key: 'é' })
})
