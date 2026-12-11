import type { Locale, MessageKey } from './i18n'
import { translate } from './i18n'

const builtInScenarios = {
  'mmo-seamless': {
    name: 'playground.preset.mmo-seamless.name',
    description: 'playground.preset.mmo-seamless.description',
    instructions: 'playground.preset.mmo-seamless.instructions',
    expected: 'playground.preset.mmo-seamless.expected',
  },
  'mmo-aoi-ghost': {
    name: 'playground.preset.mmo-aoi-ghost.name',
    description: 'playground.preset.mmo-aoi-ghost.description',
    instructions: 'playground.preset.mmo-aoi-ghost.instructions',
    expected: 'playground.preset.mmo-aoi-ghost.expected',
  },
  'mmo-large-coordinate': {
    name: 'playground.preset.mmo-large-coordinate.name',
    description: 'playground.preset.mmo-large-coordinate.description',
    instructions: 'playground.preset.mmo-large-coordinate.instructions',
    expected: 'playground.preset.mmo-large-coordinate.expected',
  },
  'slg-march': {
    name: 'playground.preset.slg-march.name',
    description: 'playground.preset.slg-march.description',
    instructions: 'playground.preset.slg-march.instructions',
    expected: 'playground.preset.slg-march.expected',
  },
  'mmo-idempotent-command': {
    name: 'playground.preset.mmo-idempotent-command.name',
    description: 'playground.preset.mmo-idempotent-command.description',
    instructions: 'playground.preset.mmo-idempotent-command.instructions',
    expected: 'playground.preset.mmo-idempotent-command.expected',
  },
  'slg-sticky': {
    name: 'playground.preset.slg-sticky.name',
    description: 'playground.preset.slg-sticky.description',
    instructions: 'playground.preset.slg-sticky.instructions',
    expected: 'playground.preset.slg-sticky.expected',
  },
} as const satisfies Record<string, Record<string, MessageKey>>
type BuiltInScenario = keyof typeof builtInScenarios
type ScenarioField = keyof typeof builtInScenarios[BuiltInScenario]

export function scenarioText(locale: Locale, id: string, field: ScenarioField, original: string) {
  return locale === 'zh-CN' && Object.hasOwn(builtInScenarios, id)
    ? translate(locale, builtInScenarios[id as BuiltInScenario][field])
    : original
}

const builtInSteps = [
  ["initialize", 'tests.stepInitialize'],
  ["capabilities", 'tests.stepCapabilities'],
  ["initial-actor", 'tests.stepActor'],
  ["observation-baseline", 'tests.stepBaseline'],
  ["crossing-command", 'tests.stepCrossing'],
  ["await-east", 'tests.stepEast'],
  ["entity-identity", 'tests.stepIdentity'],
  ["authority", 'tests.stepRetainAuthority'],
  ["authority", 'tests.stepAdvanceAuthority'],
  ["native-events", 'tests.stepEvents'],
  ["runtime-metrics", 'tests.stepMetrics'],
  ["boundary-ghost", 'tests.stepGhost'],
  ["player-aoi", 'tests.stepAOI'],
  ["cleanup", 'tests.stepCleanup'],
] as const satisfies ReadonlyArray<readonly [string, MessageKey]>

export function scenarioStepText(locale: Locale, step: { id: string; name: string }) {
  if (locale === 'en-US') return step.name
  const known = builtInSteps.find(([id, message]) => id === step.id && translate('en-US', message) === step.name)
  return known ? translate(locale, known[1]) : step.name
}
