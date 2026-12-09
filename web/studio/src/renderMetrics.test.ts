import { describe, expect, it } from 'vitest'
import { TileRenderPressure } from './renderMetrics'

describe('map tile submission pressure', () => {
  it('requires consecutive slow submissions and recovers only after a sustained cooldown', () => {
    const pressure = new TileRenderPressure()
    for (let i = 1; i <= 5; i++) expect(pressure.observe(24, i * 30)).toBe(false)
    // Rendering stopped, so the next isolated slow frame cannot trip the budget.
    expect(pressure.observe(24, 501)).toBe(false)
    for (let i = 1; i <= 4; i++) expect(pressure.observe(24, 501 + i * 30)).toBe(false)
    expect(pressure.observe(24, 651)).toBe(true)
    expect(pressure.limited).toBe(true)
    for (let i = 1; i <= 12; i++) expect(pressure.observe(4, 1000 + i * 20)).toBe(false)
    for (let i = 1; i <= 11; i++) expect(pressure.observe(7, 11_000 + i * 22)).toBe(false)
    expect(pressure.observe(8, 11_264)).toBe(true)
    expect(pressure.limited).toBe(false)
  })
})
