import { useI18n } from './i18n'
import { useEffect, useState } from 'react'
import { isPermissionDenied, request, scope, storageReportSchema } from './protocol'
import type { Connected, Space, StorageReport } from './protocol'

export function StorageStatus({ connection, space }: { connection: Connected; space: Space }) {
  const { t, locale, number } = useI18n()
  const [report, setReport] = useState<StorageReport>()
  const [error, setError] = useState('')
  const query = scope(connection, space).toString()

  useEffect(() => {
    const abort = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    async function poll() {
      try {
        const next = await request('/storage?' + query, storageReportSchema, { signal: abort.signal })
        if (abort.signal.aborted) return
        const expected = new URLSearchParams(query)
        if (next.worldId !== expected.get('world') || next.spaceId !== expected.get('space')) {
          throw new Error('Storage response has a different scope.')
        }
        setReport(next)
        setError('')
      } catch (err) {
        if (!abort.signal.aborted) {
          if (isPermissionDenied(err)) setReport(undefined)
          setError(err instanceof Error ? err.message : 'Storage samples unavailable.')
        }
      }
      if (!abort.signal.aborted) timer = setTimeout(poll, 3000)
    }
    void poll()
    return () => { abort.abort(); clearTimeout(timer) }
  }, [query])

  return <section aria-label={t('storage.title')}>
    {!report && !error && <p role="status">{t('storage.loading')}</p>}
    {error && <p className="warning" role="alert">{error}{report && ' ' + t('infra.staleSamples')}</p>}
    {report && <>
      <p>{t('storage.sample', { worker: report.workerId, time: new Date(report.sampledAt).toLocaleTimeString(locale) })}</p>
      {report.divergent && <p className="warning">{t('storage.divergent')}</p>}
      {report.partial && <p className="warning" role="status">{t('storage.partial')}</p>}
      <table aria-label={t('storage.endpoints')}>
        <thead><tr><th>{t('storage.endpoint')}</th><th>{t('storage.status')}</th><th>{t('storage.member')}</th><th>{t('storage.cluster')}</th><th>{t('storage.leader')}</th><th>{t('storage.version')}</th><th>{t('storage.dbFile')}</th><th>{t('storage.dbInUse')}</th><th>{t('storage.duration')}</th></tr></thead>
        <tbody>{report.endpoints.map((endpoint) => <tr key={endpoint.slot}>
          <td>{endpoint.slot}</td>
          <td>{t(endpoint.connection === 'unavailable' ? 'common.unavailable' : endpoint.problems ? 'storage.problems' : 'storage.responding')}
            {endpoint.learner && ' · ' + t('storage.learner')}</td>
          <td>{endpoint.memberId ?? t('common.unavailable')}</td>
          <td>{endpoint.clusterId ?? t('common.unavailable')}</td>
          <td>{endpoint.leaderId ?? t('common.unavailable')}</td>
          <td>{endpoint.version ?? t('common.unavailable')}</td>
          <td>{endpoint.dbSizeBytes ? number(BigInt(endpoint.dbSizeBytes)) + ' B' : t('common.unavailable')}</td>
          <td>{endpoint.dbInUseBytes ? number(BigInt(endpoint.dbInUseBytes)) + ' B' : t('common.unavailable')}</td>
          <td>{endpoint.probeTimeNs ? (Number(endpoint.probeTimeNs) / 1e6).toLocaleString(locale, { minimumFractionDigits: 2, maximumFractionDigits: 2 }) + ' ms' : t('common.unavailable')}</td>
        </tr>)}</tbody>
      </table>
      {report.membership ? <>
        <p>{t('storage.membershipSource', { endpoint: report.membership.sourceSlot })} · <time dateTime={report.membership.sampledAt}>
          {new Date(report.membership.sampledAt).toLocaleTimeString(locale)}</time></p>
        <table aria-label={t('storage.membership')}>
          <thead><tr><th>{t('storage.member')}</th><th>{t('storage.role')}</th><th>{t('storage.registration')}</th><th>{t('storage.observation')}</th></tr></thead>
          <tbody>{report.membership.members.map((member) => {
            const endpoints = report.endpoints.filter((endpoint) => endpoint.memberId === member.id && endpoint.clusterId === report.membership?.clusterId)
            return <tr key={member.id}>
              <th scope="row">{member.id}</th>
              <td>{t(member.learner ? 'storage.learner' : 'storage.voter')}</td>
              <td>{t(member.started ? 'storage.started' : 'storage.registered')}</td>
              <td>{endpoints.length ? t('storage.via', { endpoints: endpoints.map((endpoint) => endpoint.slot).join(', ') }) : t('storage.unobserved')}</td>
            </tr>
          })}</tbody>
        </table>
      </> : <p>{t('storage.missingMembership')}</p>}
    </>}
  </section>
}
