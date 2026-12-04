import { useEffect, useState } from 'react'
import { isPermissionDenied, request, scope, storageReportSchema } from './protocol'
import type { Connected, Space, StorageReport } from './protocol'

export function StorageStatus({ connection, space }: { connection: Connected; space: Space }) {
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

  return <section aria-label="Authority storage">
    {!report && !error && <p role="status">Loading authority storage status.</p>}
    {error && <p className="warning" role="alert">{error}{report && ' Showing stale samples.'}</p>}
    {report && <>
      <p>Viewed from Worker {report.workerId} · sampled {new Date(report.sampledAt).toLocaleTimeString()}</p>
      {report.divergent && <p className="warning">The configured endpoints report different etcd cluster IDs.</p>}
      {report.partial && <p className="warning" role="status">Storage coverage is partial.</p>}
      <table aria-label="Configured etcd endpoints">
        <thead><tr><th>Endpoint</th><th>Status</th><th>Member</th><th>Cluster</th><th>Reported leader</th><th>Version</th><th>Database file</th><th>Database in use</th><th>Probe duration</th></tr></thead>
        <tbody>{report.endpoints.map((endpoint) => <tr key={endpoint.slot}>
          <td>{endpoint.slot}</td>
          <td>{endpoint.connection === 'unavailable' ? 'Unavailable' : endpoint.problems ? 'Responding with reported errors' : 'Responding'}
            {endpoint.learner && ' · Learner'}</td>
          <td>{endpoint.memberId ?? 'Unavailable'}</td>
          <td>{endpoint.clusterId ?? 'Unavailable'}</td>
          <td>{endpoint.leaderId ?? 'Unavailable'}</td>
          <td>{endpoint.version ?? 'Unavailable'}</td>
          <td>{endpoint.dbSizeBytes ? BigInt(endpoint.dbSizeBytes).toLocaleString('en-US') + ' B' : 'Unavailable'}</td>
          <td>{endpoint.dbInUseBytes ? BigInt(endpoint.dbInUseBytes).toLocaleString('en-US') + ' B' : 'Unavailable'}</td>
          <td>{endpoint.probeTimeNs ? (Number(endpoint.probeTimeNs) / 1e6).toFixed(2) + ' ms' : 'Unavailable'}</td>
        </tr>)}</tbody>
      </table>
      {report.membership ? <>
        <p>Membership from endpoint {report.membership.sourceSlot} · <time dateTime={report.membership.sampledAt}>
          {new Date(report.membership.sampledAt).toLocaleTimeString()}</time></p>
        <table aria-label="etcd cluster membership">
          <thead><tr><th>Member</th><th>Raft role</th><th>Registration</th><th>Endpoint observation</th></tr></thead>
          <tbody>{report.membership.members.map((member) => {
            const endpoints = report.endpoints.filter((endpoint) => endpoint.memberId === member.id && endpoint.clusterId === report.membership?.clusterId)
            return <tr key={member.id}>
              <th scope="row">{member.id}</th>
              <td>{member.learner ? 'Learner' : 'Voter'}</td>
              <td>{member.started ? 'Started' : 'Registered'}</td>
              <td>{endpoints.length ? 'Responding via ' + endpoints.map((endpoint) => endpoint.slot).join(', ') : 'Unobserved'}</td>
            </tr>
          })}</tbody>
        </table>
      </> : <p>Storage membership unavailable.</p>}
    </>}
  </section>
}
