import type { Connected, ObserverSource, Space } from './protocol'
import { useWorld } from './store'

export function ObserverLocation({ connection, space, source, target }: {
  connection: Connected; space: Space; source?: ObserverSource; target?: string
}) {
  const detail = useWorld((state) => state.detailLive && state.instanceId === connection.instanceId &&
    state.spaceId === space.id && state.detail?.id === target ? state.detail : null)
  const inProcess = connection.mode === 'in-process'
  const host = source ? 'Gateway ' + source.id
    : inProcess ? 'In-process Runtime'
    : connection.workerId ? 'Worker ' + connection.workerId
    : 'Unavailable'
  const anchorWorker = detail?.authorityWorker || (detail && inProcess ? 'In-process Runtime' : 'Unavailable')
  return <>
    <dt>Observer host</dt><dd>{host}</dd>
    {target && <><dt>Anchor authority Worker</dt><dd>{anchorWorker}</dd></>}
  </>
}
