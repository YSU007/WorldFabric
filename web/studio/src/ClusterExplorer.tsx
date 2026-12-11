import { useI18n } from './i18n'
import { useEffect, useRef } from 'react'
import { scope } from './protocol'
import { useTopologyReport } from './topologyReport'
import { StorageStatus } from './StorageStatus'
import type { Bounds, Connected, Space } from './protocol'

const nodeConnectionMessage = {
  connected: 'infra.connected', unavailable: 'infra.unreachable', unsupported: 'infra.unsupported',
  unobserved: 'infra.unobserved', identity_changed: 'infra.generationChanged',
} as const
const routingMessage = { 'entity-authority': 'infra.entityRouting', 'mesh-ingress': 'infra.meshRouting' } as const

export function ClusterExplorer({ connection, space, cell, worker, focusedNode, onCell, onWorker, onEvents, onProfiler, onLocate, onChoose }: {
  connection: Connected; space: Space; cell: string; worker: string; focusedNode: string;
  onChoose?: (id: string) => void
  onLocate?: (target: { cell?: string; worker?: string; bounds?: Bounds }) => void
  onCell: (id: string) => void; onWorker: (id: string) => void; onEvents: (id: string) => void; onProfiler: (id: string) => void;
}) {
  const { t, locale, number } = useI18n()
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
  const selectedWorker = report?.nodes.find((node) => node.id === focusedNode && node.role === 'worker')
  const displayedCells = selectedWorker && onChoose ? cells.filter((cell) => cell.worker === selectedWorker.id) : cells
  const role = { worker: 'infra.worker', standby: 'infra.worker', gateway: 'infra.gateway', coordinator: 'infra.coordinator', unknown: 'infra.node' } as const
  const assignment = { durable: 'infra.durableAssignments', configured: 'infra.configuredAssignments',
    unavailable: 'infra.unavailableAssignments', conflicting: 'infra.conflictingAssignments' } as const
  return <section className="topology" aria-label={t('infra.topology')}>
    {supported && !report && !error && <p role="status">{t('infra.loading')}</p>}
    {supported && error && <p className="warning" role="alert">{error}{report && ' ' + t('infra.staleSamples')}</p>}
    {report?.partial && <p className="warning" role="status">{t('infra.partial')}</p>}
    {report && focusedNode && !focusAvailable && <p className="warning" role="status">{t('infra.missingNode', { node: focusedNode })}</p>}
    {report && <div className="topology-nodes">
      {report.nodes.map((node) => <article key={node.id} aria-label={t(role[node.role]) + ' ' + node.id}
        aria-current={node.id === focusedNode ? true : undefined} tabIndex={node.id === focusedNode ? -1 : undefined}
        ref={node.id === focusedNode ? focus : undefined}>
        <strong>{node.id}{node.role === 'standby' && ' · ' + t('infra.standby')}</strong>
        <span>{t(nodeConnectionMessage[node.connection])}</span>
        {node.routingMode && <span>{t(routingMessage[node.routingMode])}</span>}
        {node.ingressHealth && <span>
          {t('infra.ingress', { reachable: node.ingressHealth.reachable, probed: node.ingressHealth.probed })}
          {node.ingressHealth.probed < node.ingressHealth.configured && <> · {t('infra.configuredCount', { configured: node.ingressHealth.configured })}</>}
        </span>}
        <span>{t(node.ready === true ? 'infra.ready' : node.ready === false ? 'infra.unready' : 'infra.readyUnknown')}</span>
        {node.engineVersion && <small title={node.engineVersion}>{node.engineVersion.slice(0, 12)}</small>}
        {node.sampledAt && <time dateTime={node.sampledAt}>
          {node.connection === 'unavailable' ? t('infra.lastSeen', { time: new Date(node.sampledAt).toLocaleTimeString(locale) }) : new Date(node.sampledAt).toLocaleTimeString(locale)}
        </time>}
        {node.recovery && <span>
          {node.recovery.kind === 'authority-reattached' ? t('infra.reattached') : t('infra.reconnected')}
          {' · '}<time dateTime={node.recovery.at}>{new Date(node.recovery.at).toLocaleTimeString(locale)}</time>
        </span>}
        <div className="topology-actions">
          {onChoose && node.role === 'worker' && <button type="button" aria-pressed={node.id === focusedNode}
            onClick={() => onChoose(node.id)}>{t('infra.inspectWorker')}</button>}
          <button aria-pressed={node.id === worker} disabled={node.role !== 'worker' || node.connection !== 'connected'} onClick={() => onLocate ? onLocate({ worker: node.id }) : onWorker(node.id)}>{t('infrastructure.filterMap')}</button>
          <button disabled={!connection.eventSources?.includes(node.id)} onClick={() => onEvents(node.id)}>{t('infra.events')}</button>
          <button disabled={node.connection !== 'connected' || !connection.diagnostics.length} onClick={() => onProfiler(node.id)}>{t('infra.metrics')}</button>
        </div>
      </article>)}
    </div>}
    {report?.assignmentSource === 'durable' && <table className="authority-distribution" aria-label={t('infra.authority')}>
      <thead><tr><th>{t('infra.worker')}</th><th>{t('infra.authorityEntities')}</th><th>{t('infra.runtimeSample')}</th></tr></thead>
      <tbody>{report.nodes.filter((node) => node.role === 'worker' ||
        report.cells.some((cell) => cell.worker === node.id)).map((node) => {
        const sample = node.authority
        const aligned = sample?.topologyVersion === report.topologyVersion
        const age = sample ? Date.parse(report.collectedAt) - Date.parse(sample.sampledAt) : 0
        return <tr key={node.id}>
          <th scope="row">{node.id}</th>
          <td>{sample && aligned ? number(BigInt(sample.entities)) : t('common.unavailable')}</td>
          <td>{sample && aligned ? <><time dateTime={sample.sampledAt}>{new Date(sample.sampledAt).toLocaleTimeString(locale)}</time>
            {(error || age > 5000 || age < -2000) && <span className="warning"> · {t('profiler.stale')}</span>}</> :
            sample ? t('infra.revisionChanged') : t('infra.awaitWorker')}</td>
        </tr>
      })}</tbody>
    </table>}
    {!!report?.links?.length && <ul aria-label={t('infra.directory')}>
      {report.links.map((link) => <li key={link.from + '/' + link.to}>{t('infra.registered', { source: link.from, target: link.to })}</li>)}
    </ul>}
    {report && connection.queries.includes('worker-rpc-observations') && <div>
      {!!report.observedRpc?.length
        ? <ul aria-label={t('infra.rpc')}>
          {report.observedRpc.map((link) => <li key={link.from + '/' + link.to + '/' + link.targetInstanceId}>
            {link.from} → {link.to} · {link.operation} · <time dateTime={link.acknowledgedAt}>
              {new Date(link.acknowledgedAt).toLocaleTimeString(locale)}</time>{error && ' · ' + t('profiler.stale')}
          </li>)}
        </ul>
        : <p className="module-empty">{t('infra.noRpc')}</p>}
    </div>}
    {selectedWorker && onChoose && <div className="topology-actions">
      <strong>{t('infra.workerCells', { worker: selectedWorker.id })}</strong>
      <button type="button" onClick={() => onChoose('')}>{t('infra.allWorkers')}</button>
    </div>}
    {selectedWorker && !displayedCells.length && <p>{t('infra.noCells')}</p>}
    <div className="topology-cells">
      {displayedCells.map((tile) => <button key={tile.id} aria-pressed={cell === tile.id} onClick={() => onLocate ? onLocate({ cell: tile.id, bounds: tile.bounds }) : onCell(tile.id)}>
        <strong>{tile.id}</strong><small>{tile.worker ?? t('infra.localCell')}</small>
      </button>)}
    </div>
    <p>
      {report ? t(assignment[report.assignmentSource]) : supported ? t('infra.lastAssignments') : t('infra.spaceLayout')}
      {' · '}{t('infra.revision', { version: report?.topologyVersion === '0' ? t('common.unavailable').toLocaleLowerCase(locale) : report?.topologyVersion ?? space.topologyVersion })}
    </p>
    {report?.assignmentSampledAt && <p>{t('infra.sampled', { time: new Date(report.assignmentSampledAt).toLocaleTimeString(locale) })}</p>}
    <p>API {connection.apiVersion}</p>
    {connection.queries.includes('storage-status') && <StorageStatus connection={connection} space={space} />}
  </section>
}
