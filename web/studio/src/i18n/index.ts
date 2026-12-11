import { recordingDetailMessages } from './recordingDetails'
import { observationPanelMessages } from './observationPanels'
import { inspectorDetailMessages } from './inspectorDetails'
import { aggregateMessages } from './aggregates'
import { cameraMessages } from './camera'
import { adminControlMessages } from './adminControls'
import { meshMessages } from './mesh'
import { observerComparisonMessages } from './observerComparison'
import { debugObserverMessages } from './debugObserver'
import { chaosMessages } from './chaos'
import { loadMessages } from './load'
import { telemetryMessages } from './telemetry'
import { playgroundMessages } from './playground'
import { operationMessages } from './operations'
import { recordingMessages } from './recordings'
import { worldStatusMessages } from './worldStatus'
import { diagnosticControlMessages } from './diagnosticControls'
import { experimentMessages } from './experiments'
import { playerObserverMessages } from './playerObserver'
import { diagnosticMessages } from './diagnostics'
import { commandMessages } from './commands'
import { useSyncExternalStore } from 'react'
import { homeMessages } from './home'
import { observationMessages } from './observation'
import { navigationMessages } from './navigation'
import { launchMessages, worldMessages } from './world'

export const locales = ['en-US', 'zh-CN'] as const
export type Locale = typeof locales[number]
export const localePreferenceKey = 'worldfabric.studio.locale.v1'

export const messages = { ...navigationMessages, ...homeMessages, ...worldMessages, ...launchMessages, ...observationMessages, ...commandMessages, ...diagnosticMessages, ...playerObserverMessages, ...experimentMessages, ...diagnosticControlMessages, ...worldStatusMessages, ...recordingMessages, ...operationMessages, ...playgroundMessages, ...telemetryMessages, ...loadMessages, ...chaosMessages, ...debugObserverMessages, ...observerComparisonMessages, ...meshMessages, ...adminControlMessages, ...cameraMessages, ...aggregateMessages, ...inspectorDetailMessages, ...observationPanelMessages, ...recordingDetailMessages }
export type MessageKey = keyof typeof messages
type Values = Record<string, string | number | bigint>

function isLocale(value: string | null): value is Locale {
  return value === 'en-US' || value === 'zh-CN'
}

export function defaultLocale(languages: readonly string[]): Locale {
  for (const language of languages) {
    switch (language.toLowerCase().split('-')[0]) {
      case 'zh': return 'zh-CN'
      case 'en': return 'en-US'
    }
  }
  return 'en-US'
}

function browserLocale() {
  return defaultLocale(typeof navigator === 'undefined' ? [] : navigator.languages)
}

function loadLocale(): Locale {
  if (typeof window === 'undefined') return browserLocale()
  try {
    const saved = localStorage.getItem(localePreferenceKey)
    if (isLocale(saved)) return saved
  } catch { /* Browsers may disallow local storage. */ }
  return browserLocale()
}

let currentLocale = loadLocale()
const observers = new Set<() => void>()
export const getLocale = () => currentLocale

function subscribe(listener: () => void) {
  observers.add(listener)
  return () => { observers.delete(listener) }
}

export function setLocale(preference: Locale | 'browser') {
  try {
    if (preference === 'browser') localStorage.removeItem(localePreferenceKey)
    else localStorage.setItem(localePreferenceKey, preference)
  } catch { /* Apply the language to this tab even when persistence is unavailable. */ }
  const next = preference === 'browser' ? browserLocale() : preference
  if (typeof document !== 'undefined') document.documentElement.lang = next
  if (next === currentLocale) return
  currentLocale = next
  observers.forEach((listener) => listener())
}

export function initializeLanguage() {
  document.documentElement.lang = currentLocale
}

export function translate(locale: Locale, key: MessageKey, values: Values = {}) {
  const index = locale === 'zh-CN' ? 1 : 0
  return messages[key][index].replace(/\{([a-zA-Z][a-zA-Z\d]*)\}/g, (token, parameter: string) =>
    Object.hasOwn(values, parameter) ? String(values[parameter]) : token)
}

const pluralRules = {
  'en-US': new Intl.PluralRules('en-US'),
  'zh-CN': new Intl.PluralRules('zh-CN'),
}
const numbers = {
  'en-US': new Intl.NumberFormat('en-US'),
  'zh-CN': new Intl.NumberFormat('zh-CN'),
}

export type CountKey = 'home.players' | 'home.workers'

export function countMessage(locale: Locale, key: CountKey, value: number) {
  const variant = pluralRules[locale].select(value) === 'one' ? key : `${key}.other` as const
  return translate(locale, variant, { count: numbers[locale].format(value) })
}

export function useLocale() {
  return useSyncExternalStore(subscribe, getLocale, () => 'en-US' as const)
}

export function useI18n() {
  const locale = useLocale()
  return {
    locale,
    t: (key: MessageKey, values?: Values) => translate(locale, key, values),
    number: (value: number | bigint) => numbers[locale].format(value),
    count: (key: CountKey, value: number) => countMessage(locale, key, value),
  }
}

export function elapsedTime(locale: Locale, millis: number) {
  const seconds = Math.max(0, Math.floor(millis / 1000))
  const formatter = new Intl.NumberFormat(locale, {
    style: 'unit', unit: seconds >= 3600 ? 'hour' : seconds >= 60 ? 'minute' : 'second',
  })
  return formatter.format(seconds >= 3600 ? Math.floor(seconds / 3600) : seconds >= 60 ? Math.floor(seconds / 60) : seconds)
}
