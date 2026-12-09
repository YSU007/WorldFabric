type NavigationPreferences = {
  version: 1
  wheel: 'zoom' | 'pan'
  cameraSpeed: number
  zoomSensitivity: number
  panSensitivity: number
  invertPan: boolean
  smoothZoom: boolean
  aggregateBudgetKiB: number
}

export const aggregateBudgetsKiB = [8, 16, 32, 64, 256, 2048] as const

const key = 'worldfabric.studio.navigation.v1'
export const defaultNavigationPreferences: NavigationPreferences = {
  version: 1, wheel: 'zoom', cameraSpeed: 1, zoomSensitivity: 1, panSensitivity: 1, invertPan: false, smoothZoom: false, aggregateBudgetKiB: 256,
}
let preferences: NavigationPreferences | undefined
const listeners = new Set<() => void>()

export function subscribeNavigationPreferences(listener: () => void) {
  listeners.add(listener)
  return () => { listeners.delete(listener) }
}

export function aggregateBudgetBytes() {
  return getNavigationPreferences().aggregateBudgetKiB * 1024
}

function multiplier(value: unknown) {
  return typeof value === 'number' && Number.isFinite(value) && value >= .25 && value <= 3 ? value : 1
}

export function getNavigationPreferences(): NavigationPreferences {
  if (preferences) return preferences
  preferences = defaultNavigationPreferences
  try {
    const stored = window.localStorage.getItem(key)
    if (!stored) return preferences
    const parsed = JSON.parse(stored) as Partial<NavigationPreferences> | null
    if (parsed?.version === 1) {
      preferences = {
        version: 1, wheel: parsed.wheel === 'pan' ? 'pan' : 'zoom',
        cameraSpeed: multiplier(parsed.cameraSpeed), zoomSensitivity: multiplier(parsed.zoomSensitivity),
        panSensitivity: multiplier(parsed.panSensitivity), invertPan: parsed.invertPan === true,
        smoothZoom: parsed.smoothZoom === true,
        aggregateBudgetKiB: aggregateBudgetsKiB.find((option) => option === parsed.aggregateBudgetKiB) ??
          defaultNavigationPreferences.aggregateBudgetKiB,
      }
    }
  } catch { /* Defaults remain available when storage is disabled or invalid. */ }
  return preferences
}

export function saveNavigationPreferences(next: NavigationPreferences): boolean {
  preferences = next
  for (const listener of listeners) listener()
  try {
    window.localStorage.setItem(key, JSON.stringify(next))
    return true
  } catch {
    return false
  }
}

export function wheelMotion(event: Pick<WheelEvent, 'deltaMode' | 'deltaX' | 'deltaY' | 'ctrlKey' | 'shiftKey'>,
  screen: { width: number; height: number }, wheel: NavigationPreferences['wheel'],
) {
  const x = event.deltaX * (event.deltaMode === 2 ? screen.width : event.deltaMode === 1 ? 16 : 1)
  const y = event.deltaY * (event.deltaMode === 2 ? screen.height : event.deltaMode === 1 ? 16 : 1)
  if (!Number.isFinite(x) || !Number.isFinite(y) || x === 0 && y === 0) return
  if (!event.ctrlKey && (wheel === 'pan' || event.shiftKey || x !== 0)) {
    const horizontal = event.shiftKey && x === 0
    const bound = (delta: number, extent: number) => Math.max(-extent * 4, Math.min(extent * 4, delta))
    return { kind: 'pan' as const, x: bound(horizontal ? -y : -x, screen.width), y: horizontal ? 0 : bound(-y, screen.height) }
  }
  return { kind: 'zoom' as const, delta: y }
}
