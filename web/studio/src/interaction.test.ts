import { actionRegistry, directions, gameDirections } from './actions'
import { describe, expect, it } from 'vitest'
import { resolveWorldAction, worldActionHint } from './interaction'

const input = (key: string, fields: Partial<Parameters<typeof resolveWorldAction>[0]> = {}) => ({
  code: '', key, altKey: false, ctrlKey: false, metaKey: false, shiftKey: false, isComposing: false, ...fields,
})

describe('World Explorer action resolution', () => {
  it('uses physical movement bindings and semantic navigation shortcuts', () => {
    expect(resolveWorldAction(input('z', { code: 'KeyW' }))).toBe('camera.pan.up')
    expect(resolveWorldAction(input('w', { code: 'KeyZ' }))).toBeUndefined()
    expect(resolveWorldAction(input('f', { code: 'KeyQ' }))).toBe('camera.focus.selection')
    expect(resolveWorldAction(input('F', { code: 'KeyQ', shiftKey: true }))).toBe('camera.fit.selection')
    expect(resolveWorldAction(input('Home'))).toBe('camera.fit.world')
    expect(worldActionHint('camera.follow.entity')).toBe('Follow selected entity (T)')
  })

  it('preserves browser modifiers and IME composition', () => {
    expect(resolveWorldAction(input('f', { metaKey: true }))).toBeUndefined()
    expect(resolveWorldAction(input('f', { ctrlKey: true }))).toBeUndefined()
    expect(resolveWorldAction(input('Process', { code: 'KeyW' }))).toBeUndefined()
    expect(resolveWorldAction(input('w', { code: 'KeyW', isComposing: true }))).toBeUndefined()
    expect(resolveWorldAction(input('ArrowLeft', { altKey: true }))).toBeUndefined()
    expect(resolveWorldAction(input('a', { code: 'KeyA', altKey: true }))).toBe('camera.pan.left')
    expect(resolveWorldAction(input('t', { altKey: true }))).toBeUndefined()
  })
})

describe('Action registry contracts', () => {
  it('declares held movement and revisioned write metadata without making writes repeatable', () => {
    for (const id of Object.keys(directions) as Array<keyof typeof actionRegistry>) {
      expect(actionRegistry[id]).toMatchObject({ context: 'world', repeat: 'continuous' })
    }
    for (const id of Object.keys(gameDirections) as Array<keyof typeof gameDirections>) {
      expect(actionRegistry[id]).toMatchObject({ context: 'game', repeat: 'held' })
    }
    expect(actionRegistry['aoi.edit.apply']).toMatchObject({
      context: 'aoi', permission: 'Control of the current Observer', confirmation: 'Production Player Observer changes',
    })
    expect(actionRegistry['aoi.edit.apply']).not.toHaveProperty('repeat')
    expect(actionRegistry['aoi.debug.remove']).not.toHaveProperty('repeat')
  })
})
