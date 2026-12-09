import { describe, expect, it } from 'vitest'
import { wheelMotion } from './navigationPreferences'

const screen = { width: 800, height: 600 }
const scroll = { deltaMode: 0, deltaX: 0, deltaY: 100, ctrlKey: false, shiftKey: false }

describe('Camera wheel and trackpad input', () => {
  it('keeps default vertical zoom and lets diagonal scroll pan', () => {
    expect(wheelMotion(scroll, screen, 'zoom')).toEqual({ kind: 'zoom', delta: 100 })
    expect(wheelMotion({ ...scroll, deltaX: 50 }, screen, 'zoom')).toEqual({ kind: 'pan', x: -50, y: -100 })
    expect(wheelMotion({ ...scroll, shiftKey: true }, screen, 'zoom')).toEqual({ kind: 'pan', x: -100, y: 0 })
  })

  it('normalizes line and page units while preserving pinch in Pan mode', () => {
    expect(wheelMotion({ ...scroll, deltaMode: 1, deltaY: 3 }, screen, 'pan')).toEqual({ kind: 'pan', x: -0, y: -48 })
    expect(wheelMotion({ ...scroll, deltaMode: 2, deltaY: -1, ctrlKey: true }, screen, 'pan'))
      .toEqual({ kind: 'zoom', delta: -600 })
  })

  it('ignores invalid deltas and bounds large pans', () => {
    expect(wheelMotion({ ...scroll, deltaY: Infinity }, screen, 'pan')).toBeUndefined()
    expect(wheelMotion({ ...scroll, deltaX: Number.MAX_VALUE, deltaY: 0 }, screen, 'pan'))
      .toEqual({ kind: 'pan', x: -3200, y: -0 })
  })
})
