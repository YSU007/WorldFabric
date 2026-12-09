import type { DebugObserver, DebugObserverConfiguration, Scenario, Vec } from './protocol'

const builtInScenarios = new Set([
  'mmo-seamless', 'mmo-aoi-ghost', 'mmo-large-coordinate', 'mmo-idempotent-command', 'slg-march', 'slg-sticky',
])

export function debugObserverScenario(scenario: Scenario | undefined, observer: DebugObserver) {
  if (!scenario || !builtInScenarios.has(scenario.definition.id)) return
  const target = observer.target === scenario.actor ? 'actor' : observer.target && observer.target === scenario.target ? 'target' : undefined
  if (observer.target && !target) return

  const alias = 'survey'
  const anchor = target ? { target } : { position: observer.anchorPosition }
  const steps: { id: string; kind: string; debugObserver: {
    alias: string; configuration?: DebugObserverConfiguration; target?: string; position?: Vec
  } }[] = [
    { id: 'create-observer', kind: 'create-debug-observer', debugObserver: { alias, ...anchor, configuration: observer.defaults } },
  ]
  if (observer.overridden) {
    steps.push({ id: 'apply-observer-override', kind: 'configure-debug-observer', debugObserver: { alias, configuration: observer.effective } })
  }
  steps.push(
    { id: 'verify-effective-aoi', kind: 'assert-debug-observer', debugObserver: { alias, configuration: observer.effective } },
    { id: 'close-observer', kind: 'remove-debug-observer', debugObserver: { alias } },
  )

  return {
    schemaVersion: 'v1',
    cases: [{
      id: 'debug-aoi-' + observer.id,
      name: 'Debug Observer ' + observer.id + ' configuration',
      base: scenario.definition.id,
      description: 'Recreate the accepted AOI configuration in an isolated copy of the Studio scenario.',
      tags: ['aoi', 'debug-observer'],
      steps,
    }],
  }
}

export function downloadDebugObserverScenario(catalog: NonNullable<ReturnType<typeof debugObserverScenario>>) {
  const link = document.createElement('a')
  const file = new Blob([JSON.stringify(catalog, null, 2)], { type: 'application/json' })
  link.href = URL.createObjectURL(file)
  link.download = catalog.cases[0].id + '.json'
  link.click()
  setTimeout(() => URL.revokeObjectURL(link.href), 1000)
}
