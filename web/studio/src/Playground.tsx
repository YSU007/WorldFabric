import { useEffect, useRef, useState } from 'react'
import {
  definitionsSchema, playerViewSchema, request, resultSchema, scenarioEventsSchema, scenarioSchema, troopSchema,
} from './protocol'
import type { CommandResult, Definition, Scenario, Vec } from './protocol'
import { mergeEvents, selectEntity, useWorld } from './store'
import { actionHint, invokeAction, useKeymap } from './interaction'
import { usePlayerControl } from './playerControl'

export function useScenarioObservation(scenario: Scenario | undefined) {
  const playerOnly = useWorld((state) => state.playerOnly)
  const current = useRef<AbortController>(undefined)
  const [paused, setPaused] = useState(false)
  useEffect(() => {
    if (!scenario || paused) return
    const abort = new AbortController()
    current.current = abort
    const path = '?instance=' + encodeURIComponent(scenario.instanceId)
    const isMMO = scenario.playerPerspective === 'mmo-aoi' || scenario.commands.includes('move')
    const isSLG = scenario.playerPerspective === 'slg-fog'
    async function readPlayerView() {
      try {
        const playerView = await request('/player-view' + path, playerViewSchema, { signal: abort.signal })
        if (!abort.signal.aborted) useWorld.setState({ playerView })
      } catch {
        if (!abort.signal.aborted) useWorld.setState({ playerView: null })
      }
    }
    async function readTroop() {
      try {
        const troop = await request('/troop' + path, troopSchema, { signal: abort.signal })
        if (!abort.signal.aborted) useWorld.setState({ troop })
      } catch {
        if (!abort.signal.aborted) useWorld.setState({ troop: null })
      }
    }
    async function readScenarioEvents() {
      try {
        const timerEvents = await request('/scenario-events' + path, scenarioEventsSchema, { signal: abort.signal })
        if (!abort.signal.aborted) useWorld.setState((s) => ({
          events: mergeEvents(s.events, timerEvents.events, s.instanceId),
          eventDrops: timerEvents.dropped,
        }))
      } catch {
        // The native event stream remains available if scenario history fails.
      }
    }
    function poll(read: () => Promise<void>) {
      let timer: ReturnType<typeof setTimeout>
      async function sample() {
        await read()
        if (!abort.signal.aborted) timer = setTimeout(sample, 450)
      }
      void sample()
      return () => clearTimeout(timer)
    }
    const reads = isMMO || (isSLG && playerOnly) ? [readPlayerView] :
      playerOnly ? [] : [readTroop, readScenarioEvents]
    const stop = reads.map(poll)
    return () => {
      abort.abort()
      stop.forEach((cancel) => cancel())
      if (current.current === abort) current.current = undefined
    }
  }, [scenario, playerOnly, paused])
  return (transition: boolean) => {
    if (transition) current.current?.abort()
    setPaused(transition)
  }
}

export function Playground({ mode, scenario, onChange, onScenarioTransition, onVerify, onWorkerRecovery, onLargeWorld }: {
  mode: string; scenario?: Scenario; onChange: () => void; onScenarioTransition?: (active: boolean) => void; onVerify?: () => void
  onWorkerRecovery?: () => void; onLargeWorld?: () => void
}) {
  const [items, setItems] = useState<Definition[]>([])
  const [choice, setChoice] = useState('')
  const [catalogLoading, setCatalogLoading] = useState(mode === 'sandbox')
  const [catalogError, setCatalogError] = useState('')
  const [catalogAttempt, retryCatalog] = useState(0)
  const [result, setResult] = useState<CommandResult>()
  const [attempt, setAttempt] = useState<Record<string, unknown>>()
  const [error, setError] = useState('')
  const [pending, setPending] = useState(false)
  const [targetX, setX] = useState('18')
  const [targetY, setY] = useState('0')
  const [speed, setSpeed] = useState('10')
  const playerControl = usePlayerControl(mode, scenario, pending)
  const keymap = useKeymap()

  useEffect(() => {
    if (mode !== 'sandbox') return
    const abort = new AbortController()
    request('/scenarios', definitionsSchema, { signal: abort.signal }).then((data) => {
      if (abort.signal.aborted) return
      setItems(data)
      setChoice((old) => data.some((item) => item.id === old) ? old : data[0]?.id ?? '')
    }).catch((error: Error) => {
      if (!abort.signal.aborted) setCatalogError(error.message)
    }).finally(() => {
      if (!abort.signal.aborted) setCatalogLoading(false)
    })
    return () => abort.abort()
  }, [catalogAttempt, mode])

  async function action(callback: () => Promise<void>) {
    setPending(true)
    setError('')
    try { await callback() }
    catch (error) { setError(error instanceof Error ? error.message : 'Scenario operation failed.') }
    finally { setPending(false) }
  }

  const transition = async (run: () => Promise<void>) => {
    onScenarioTransition?.(true)
    try {
      await run()
      onChange()
    } catch (error) {
      onScenarioTransition?.(false)
      throw error
    }
  }

  const load = (id: string) => action(() => transition(async () => {
    await request('/scenario', scenarioSchema, {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ id }),
    })
    setAttempt(undefined)
    setResult(undefined)
  }))

  const stop = () => action(() => transition(async () => {
    const response = await fetch('/studio/v1/scenario', { method: 'DELETE' })
    if (!response.ok) throw new Error('Could not stop the scenario.')
  }))

  const send = (name: string, vector: Vec = { X: Number(targetX), Y: Number(targetY) }) => {
    if (!scenario) return
    const command = { instanceId: scenario.instanceId, id: crypto.randomUUID(), action: name, vector, speed: Number(speed) }
    runCommand(command)
  }

  function runCommand(command: Record<string, unknown>) {
    void action(async () => {
      setAttempt(command)
      setResult(await request('/command', resultSchema, {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(command),
      }))
    })
  }

  if (mode !== 'sandbox') return <div className="module-empty">Playground requires a Sandbox connection.</div>
  const definition = scenario?.definition ?? items.find((item) => item.id === choice)
  return <div className="playground">
    <div className="play-controls">
      <label>Scenario<select aria-label="Scenario" value={choice} disabled={catalogLoading || !items.length} onChange={(e) => setChoice(e.currentTarget.value)}>
        {items.map((item) => <option key={item.id} value={item.id}>{item.name}</option>)}
      </select></label>
      <button className="primary" disabled={!choice || pending || !!catalogError} onClick={() => void load(choice)}>Load scenario</button>
      {scenario && <>
        <button disabled={pending} onClick={() => void load(scenario.definition.id)}>Reset</button>
        <button disabled={pending} onClick={() => void stop()}>Unload</button>
        <button onClick={() => selectEntity(scenario.actor)}>Inspect actor</button>
        {onVerify && <button onClick={onVerify}>Open scenario in Test Lab</button>}
      </>}
    </div>
    {catalogLoading && <p role="status" className="module-empty">Loading available scenarios.</p>}
    {catalogError && <div className="module-empty">
      <p role="alert" className="warning">{catalogError}</p>
      <button onClick={() => {
        setCatalogLoading(true)
        setCatalogError('')
        retryCatalog((count) => count + 1)
      }}>Retry loading scenarios</button>
    </div>}
    {!catalogLoading && !catalogError && !items.length && <p className="module-empty">No scenarios are registered.</p>}
    {(onWorkerRecovery || onLargeWorld) && <div className="play-controls" role="group" aria-label="Isolated experiments">
      {onWorkerRecovery && <button onClick={onWorkerRecovery}>Worker Failure and Recovery</button>}
      {onLargeWorld && <button onClick={onLargeWorld}>Large Scale World</button>}
    </div>}
    {definition && <div className="scenario-note">
      <b>{definition.name}</b><p>{definition.instructions}</p><p>{definition.expected}</p>
    </div>}
    {scenario?.commands.includes('keyboard-enter') && <div className="play-controls" aria-label="Keyboard player control">
      <button disabled={!playerControl.canEnter} title={actionHint('game.control.enter', keymap)}
        onClick={() => invokeAction('game.control.enter')}>Enter Player Control</button>
      <button disabled={!playerControl.active} title={actionHint('game.control.exit', keymap)}
        onClick={() => invokeAction('game.control.exit')}>Exit Player Control</button>
      {playerControl.active && <span>Hold a movement key on the world map to move the scenario actor.</span>}
      {playerControl.error && <span role="alert" className="warning">{playerControl.error}</span>}
    </div>}
    {scenario?.commands.includes('move') && <div className="play-controls" aria-label="MMO inputs">
      <button disabled={pending || playerControl.active} onClick={() => send('move', { X: 0, Y: 8 })}>North</button>
      <button disabled={pending || playerControl.active} onClick={() => send('move', { X: -8, Y: 0 })}>West</button>
      <button disabled={pending || playerControl.active} onClick={() => send('move', { X: 8, Y: 0 })}>East</button>
      <button disabled={pending || playerControl.active} onClick={() => send('move', { X: 0, Y: -8 })}>South</button>
      <button disabled={pending || playerControl.active} onClick={() => send('move', { X: 0, Y: 0 })}>Stop movement</button>
      <button disabled={pending} onClick={() => send('strike', { X: 0, Y: 0 })}>Strike guard</button>
    </div>}
    {scenario?.commands.includes('march') && <div className="play-controls" aria-label="SLG inputs">
      <label>Target X<input type="number" value={targetX} onChange={(e) => setX(e.currentTarget.value)} /></label>
      <label>Target Y<input type="number" value={targetY} onChange={(e) => setY(e.currentTarget.value)} /></label>
      <label>Speed<input type="number" min="0.1" value={speed} onChange={(e) => setSpeed(e.currentTarget.value)} /></label>
      <button disabled={pending} onClick={() => send('march')}>March</button>
      <button disabled={pending} onClick={() => send('redirect')}>Redirect</button>
      <button disabled={pending} onClick={() => send('pause')}>Pause march</button>
      <button disabled={pending} onClick={() => send('resume')}>Resume march</button>
      <button disabled={pending} onClick={() => send('speed')}>Set speed</button>
    </div>}
    {result && scenario?.instanceId === result.instanceId && <div className="command-result" role="status">
      <span className={result.accepted ? 'ok' : 'warning'}>{result.action} · {result.accepted ? 'Accepted' : 'Rejected'}</span>
      <code>{result.commandId}</code>{result.message && <span>{result.message}</span>}
      {attempt && <button disabled={pending} onClick={() => runCommand(attempt)}>Retry same ID</button>}
      <details><summary>Payload</summary><pre>{JSON.stringify({ request: attempt, result }, null, 2)}</pre></details>
    </div>}
    {error && <p className="warning" role="alert">{error}</p>}
  </div>
}
