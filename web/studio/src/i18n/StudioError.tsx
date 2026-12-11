import { useState } from 'react'
import { APIError } from '../protocol'
import { useI18n, type MessageKey } from './index'

const errorKeys: Partial<Record<string, MessageKey>> = {
  permission_denied: 'errors.permission',
  unauthenticated: 'errors.permission',
  unsupported: 'errors.unsupported',
  unavailable: 'errors.unavailable',
  conflict: 'errors.conflict',
  revision_conflict: 'errors.conflict',
  budget_exceeded: 'errors.budget',
  invalid: 'errors.invalid',
  invalid_query: 'errors.invalid',
  invalid_argument: 'errors.invalid',
  request_too_large: 'errors.budget',
  rate_limited: 'errors.rateLimited',
  timeout: 'errors.timeout',
  not_found: 'errors.missing',
}

export function errorMessageKey(reason: unknown, fallback: MessageKey = 'common.unknownError') {
  return reason instanceof APIError && Object.hasOwn(errorKeys, reason.code) ? errorKeys[reason.code] ?? fallback : fallback
}

export function StudioError({ reason, fallback, notice }: { reason: unknown; fallback?: MessageKey; notice?: MessageKey }) {
  const { t } = useI18n()
  const [copyStatus, setCopyStatus] = useState('')
  const details = reason instanceof APIError
    ? [reason.code, reason.message,
      reason.context.correlationId && t('errors.correlation', { id: reason.context.correlationId }),
      reason.context.traceId && t('errors.trace', { id: reason.context.traceId })].filter(Boolean).join('\n')
    : reason instanceof Error ? reason.message : typeof reason === 'string' ? reason : ''
  return <div className="studio-error">
    <p role="alert" className="warning">{t(errorMessageKey(reason, fallback))}{notice && <> {t(notice)}</>}</p>
    {details && <details>
      <summary>{t('common.errorDetails')}</summary>
      <pre tabIndex={0}>{details}</pre>
      <button type="button" onClick={() => {
        void navigator.clipboard?.writeText(details).then(() => setCopyStatus(details), () => setCopyStatus(''))
      }}>{t('common.copyDetails')}</button>
      {copyStatus === details && <span role="status"> {t('common.copied')}</span>}
    </details>}
  </div>
}
