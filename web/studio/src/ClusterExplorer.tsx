import { useEffect, useRef } from 'react'
import { scope } from './protocol'
import { nodeConnectionLabel, readinessLabel, useTopologyReport } from './topologyReport'
import { StorageStatus } from './StorageStatus'
import type { Connected, Space } from './protocol'

const routingLabel = { 'entity-authority': 'Entity authority routing', 'mesh-ingress': 'Mesh ingress routing' }

export function ClusterExplorer({ connection, space, cell, worker, focusedNode, onCell, onWorker, onEvents, onProfiler }: {
  connection: Connected; space: Space; cell: string; worker: string; focusedNode: string;
  onCell: (id: string) => void; onWorker: (id: string) => void; onEvents: (id: string) => void; onProfiler: (id: string) => void;
}) {
  const supported = connection.queries.includes('cluster-topology')
  const { report, error } = useTopologyReport(scope(connection, space).toString(), supported)
  const focus = useRef<HTMLElement>(null)
  const focusAvailable = report?.nodes.some((node) => node.id === focusedNode) ?? false
  useEffect(() => {
    if (focusAvailable) {
      focus.current?.focus({ preventScroll: true })
      focus.current?.scrollIntoView({ block: 'nearest' })
    }
  }, [focusAvailable, focusedNode])
  const cells = report?.cells ?? space.cells
  const roleName = { worker: 'Worker', standby: 'Worker', gateway: 'Gateway', coordinator: 'Coordinator', unknown: 'Node' }
  const assignmentLabels = { durable: 'Runtime assignments', configured: 'Configured assignments',
    unavailable: 'Assignments unavailable', conflicting: 'Conflicting assignment samples' }
  return <section className="topology" aria-label="Cluster topology">
    {supported && !report && !error && <p role="status">Loading Worker status.</p>}
    {supported && error && <p className="warning" role="alert">{error}{report && ' Showing stale samples.'}</p>}
    {report?.partial && <p className="warning" role="status">Some topology data is unavailable.</p>}
    {report && focusedNode && !focusAvailable && <p className="warning" role="status">Node {focusedNode} is absent from the topology sample.</p>}
    {report && <div className="topology-nodes">
      {report.nodes.map((node) => <article key={node.id} aria-label={roleName[node.role] + ' ' + node.id}
        aria-current={node.id === focusedNode ? true : undefined} tabIndex={node.id === focusedNode ? -1 : undefined}
        ref={node.id === focusedNode ? focus : undefined}>
        <strong>{node.id}{node.role === 'standby' && ' · Standby'}</strong>
        <span>{nodeConnectionLabel[node.connection]}</span>
        {node.routingMode && <span>{routingLabel[node.routingMode]}</span>}
        {node.ingressHealth && <span>
          Mesh ingress reachable {node.ingressHealth.reachable}/{node.ingressHealth.probed}
          {node.ingressHealth.probed < node.ingressHealth.configured && <> · {node.ingressHealth.configured} configured</>}
        </span>}
        <span>{readinessLabel(node.ready)}</span>
        {node.engineVersion && <small title={node.engineVersion}>{node.engineVersion.slice(0, 12)}</small>}
        {node.sampledAt && <time dateTime={node.sampledAt}>
          {node.connection === 'unavailable' && 'Last seen '}{new Date(node.sampledAt).toLocaleTimeString()}
        </time>}
        {node.recovery && <span>
          {node.recovery.kind === 'authority-reattached' ? 'Durable authority reattached' : 'Management reconnected'}
          {' · '}<time dateTime={node.recovery.at}>{new Date(node.recovery.at).toLocaleTimeString()}</time>
        </span>}
        <div className="topology-actions">
          <button aria-pressed={node.id === worker} disabled={node.role !== 'worker' || node.connection !== 'connected'} onClick={() => onWorker(node.id)}>Filter map</button>
          <button disabled={!connection.eventSources?.includes(node.id)} onClick={() => onEvents(node.id)}>Events</button>
          <button disabled={node.connection !== 'connected' || !connection.diagnostics.length} onClick={() => onProfiler(node.id)}>Metrics</button>
        </div>
      </article>)}
    </div>}
    {report?.assignmentSource === 'durable' && <table className="authority-distribution" aria-label="Authority distribution">
      <thead><tr><th>Worker</th><th>Authority entities</th><th>Runtime sample</th></tr></thead>
      <tbody>{report.nodes.filter((node) => node.role === 'worker' ||
        report.cells.some((cell) => cell.worker === node.id)).map((node) => {
        const sample = node.authority
        const aligned = sample?.topologyVersion === report.topologyVersion
        const age = sample ? Date.parse(report.collectedAt) - Date.parse(sample.sampledAt) : 0
        return <tr key={node.id}>
          <th scope="row">{node.id}</th>
          <td>{sample && aligned ? sample.entities : 'Unavailable'}</td>
          <td>{sample && aligned ? <><time dateTime={sample.sampledAt}>{new Date(sample.sampledAt).toLocaleTimeString()}</time>
            {(error || age > 5000 || age < -2000) && <span className="warning"> · Stale</span>}</> :
            sample ? 'Topology revision changed' : 'Awaiting Worker sample'}</td>
        </tr>
      })}</tbody>
    </table>}
    {!!report?.links?.length && <ul aria-label="Directory registrations">
      {report.links.map((link) => <li key={link.from + '/' + link.to}>{link.from} registered with {link.to}</li>)}
    </ul>}
    {report && connection.queries.includes('worker-rpc-observations') && <div>
      {!!report.observedRpc?.length
        ? <ul aria-label="Acknowledged Worker RPCs">
          {report.observedRpc.map((link) => <li key={link.from + '/' + link.to + '/' + link.targetInstanceId}>
            {link.from} → {link.to} · {link.operation} · <time dateTime={link.acknowledgedAt}>
              {new Date(link.acknowledgedAt).toLocaleTimeString()}</time>{error && ' · Stale'}
          </li>)}
        </ul>
        : <p className="module-empty">No recent acknowledged Worker RPCs.</p>}
    </div>}
    <div className="topology-cells">
      {cells.map((tile) => <button key={tile.id} aria-pressed={cell === tile.id} onClick={() => onCell(tile.id)}>
        <strong>{tile.id}</strong><small>{tile.worker ?? 'Local Cell'}</small>
      </button>)}
    </div>
    <p>
      {report ? assignmentLabels[report.assignmentSource] : supported ? 'Last connected assignments' : 'Connected Space layout'}
      {' · '}Topology revision {report?.topologyVersion === '0' ? 'unavailable' : report?.topologyVersion ?? space.topologyVersion}
    </p>
    {report?.assignmentSampledAt && <p>Sampled {new Date(report.assignmentSampledAt).toLocaleTimeString()}</p>}
    <p>API {connection.apiVersion}</p>
    {connection.queries.includes('storage-status') && <StorageStatus connection={connection} space={space} />}
  </section>
}
