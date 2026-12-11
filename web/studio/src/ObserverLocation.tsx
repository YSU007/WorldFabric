import { useI18n } from './i18n'
import type { Connected, ObserverSource, Space } from './protocol'
import { useWorld } from './store'

export function ObserverLocation({ connection, space, source, target }: {
  connection: Connected; space: Space; source?: ObserverSource; target?: string
}) {
  const { t } = useI18n()
  const detail = useWorld((state) => state.detailLive && state.instanceId === connection.instanceId &&
    state.spaceId === space.id && state.detail?.id === target ? state.detail : null)
  const inProcess = connection.mode === 'in-process'
  const host = source ? t('playerObserver.gateway', { id: source.id })
    : inProcess ? t('playerObserver.local')
    : connection.workerId ? t('playerObserver.worker', { id: connection.workerId })
    : t('common.unavailable')
  const anchorWorker = detail?.authorityWorker || (detail && inProcess ? t('playerObserver.local') : t('common.unavailable'))
  return <>
    <dt>{t('playerObserver.host')}</dt><dd>{host}</dd>
    {target && <><dt>{t('playerObserver.anchorWorker')}</dt><dd>{anchorWorker}</dd></>}
  </>
}
