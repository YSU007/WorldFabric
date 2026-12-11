import { useI18n } from './i18n'
import { purposeMessages, type ScenarioPurpose } from './scenarioPurpose'

export function ScenarioPurposeSelect({ purposes, value, onChange }: {
  purposes: ScenarioPurpose[]
  value: ScenarioPurpose
  onChange: (purpose: ScenarioPurpose) => void
}) {
  const { t } = useI18n()
  return <label>{t('scenarioPurpose.label')} <select
    aria-label={t('scenarioPurpose.label')} value={value}
    onChange={(event) => {
      const next = purposes.find((purpose) => purpose === event.currentTarget.value)
      if (next) onChange(next)
    }}>
    {purposes.map((purpose) => <option key={purpose} value={purpose}>{t(purposeMessages[purpose])}</option>)}
  </select></label>
}
