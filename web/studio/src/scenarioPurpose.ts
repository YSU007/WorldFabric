import type { MessageKey } from './i18n'

export const purposeMessages = {
  all: 'scenarioPurpose.all',
  learning: 'scenarioPurpose.learning',
  aoi: 'scenarioPurpose.aoi',
  authority: 'scenarioPurpose.authority',
  persistence: 'scenarioPurpose.persistence',
  performance: 'scenarioPurpose.performance',
  chaos: 'scenarioPurpose.chaos',
  regression: 'scenarioPurpose.regression',
} as const satisfies Record<string, MessageKey>

export type ScenarioPurpose = keyof typeof purposeMessages
type Category = Exclude<ScenarioPurpose, 'all'>

const categories = new Map<string, readonly Category[]>([
  ['random-walk', ['learning', 'performance']],
  ['cross-cell', ['learning', 'authority']],
  ['dynamic-hotspots', ['performance']],
  ['city-migration', ['authority', 'performance']],
  ['aoi-stress', ['aoi', 'performance']],
  ['living-mmo', ['learning', 'aoi', 'performance']],
  ['mmo-seamless', ['learning', 'authority', 'regression']],
  ['mmo-aoi-ghost', ['aoi', 'authority', 'regression']],
  ['mmo-large-coordinate', ['performance', 'regression']],
  ['mmo-idempotent-command', ['persistence', 'regression']],
  ['slg-march', ['learning', 'regression']],
  ['slg-sticky', ['learning', 'authority', 'regression']],
])

export function matchesScenarioPurpose(id: string, purpose: ScenarioPurpose) {
  return purpose === 'all' || categories.get(id)?.includes(purpose) === true
}
