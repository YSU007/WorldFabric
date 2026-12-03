import { useEffect, useState } from 'react'
import {
  definitionsSchema, playerViewSchema, request, resultSchema, scenarioEventsSchema, scenarioSchema, troopSchema,
} from './protocol'
import type { CommandResult, Definition, Scenario, Vec } from './protocol'
import { mergeEvents, selectEntity, useWorld } from './store'

export function useScenarioObservation(scenario: Scenario | undefined) {
  useEffect(() => {
    if (!scenario) return
    const abort = new AbortController()
    const path = '?instance=' + encodeURIComponent(scenario.instanceId)
    let timer: ReturnType<typeof setTimeout>
    async function poll() {
      try {
        if (scenario!.commands.includes('move')) {
          const view = await request('/player-view' + path, playerViewSchema, { signal: abort.signal })
          if (!abort.signal.aborted) useWorld.setState({ playerView: view })
        } else {
          const [troop, timerEvents] = await Promise.all([
            request('/troop' + path, troopSchema, { signal: abort.signal }),
            request('/scenario-events' + path, scenarioEventsSchema, { signal: abort.signal }),
          ])
          if (!abort.signal.aborted) useWorld.setState((s) => ({
            troop, events: mergeEvents(s.events, timerEvents.events, s.instanceId),
            eventDrops: timerEvents.dropped,
          }))
        }
      } catch {
        if (!abort.signal.aborted) useWorld.setState({ playerView: null, troop: null })
      }
      if (!abort.signal.aborted) timer = setTimeout(poll, 450)
    }
    void poll()
    return () => { abort.abort(); clearTimeout(timer) }
  }, [scenario])
}

export function Playground({ mode, scenario, onChange }: { mode: string; scenario?: Scenario; onChange: () => void }) {
  const [items, setItems] = useState<Definition[]>([])
  const [choice, setChoice] = useState('')
  const [result, setResult] = useState<CommandResult>()
  const [attempt, setAttempt] = useState<Record<string, unknown>>()
  const [error, setError] = useState('')
  const [pending, setPending] = useState(false)
  const [targetX, setX] = useState('18')
  const [targetY, setY] = useState('0')
  const [speed, setSpeed] = useState('10')

  useEffect(() => {
    if (mode !== 'sandbox') return
    const abort = new AbortController()
    request('/scenarios', definitionsSchema, { signal: abort.signal }).then((data) => {
      setItems(data)
      setChoice((old) => old || data[0]?.id || '')
    }).catch((error: Error) => { if (!abort.signal.aborted) setError(error.message) })
    return () => abort.abort()
  }, [mode])

  async function action(callback: () => Promise<void>) {
    setPending(true)
    setError('')
    try { await callback() }
    catch (error) { setError(error instanceof Error ? error.message : 'Scenario operation failed.') }
    finally { setPending(false) }
  }

  const load = (id: string) => action(async () => {
    await request('/scenario', scenarioSchema, {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ id }),
    })
    setAttempt(undefined)
    setResult(undefined)
    onChange()
  })

  const stop = () => action(async () => {
    const response = await fetch('/studio/v1/scenario', { method: 'DELETE' })
    if (!response.ok) throw new Error('Could not stop the scenario.')
    onChange()
  })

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
      <label>Scenario<select aria-label="Scenario" value={choice} onChange={(e) => setChoice(e.currentTarget.value)}>
        {items.map((item) => <option key={item.id} value={item.id}>{item.name}</option>)}
      </select></label>
      <button className="primary" disabled={!choice || pending} onClick={() => void load(choice)}>Load scenario</button>
      {scenario && <>
        <button disabled={pending} onClick={() => void load(scenario.definition.id)}>Reset</button>
        <button disabled={pending} onClick={() => void stop()}>Unload</button>
        <button onClick={() => selectEntity(scenario.actor)}>Inspect actor</button>
      </>}
    </div>
    {definition && <div className="scenario-note">
      <b>{definition.name}</b><p>{definition.instructions}</p><p>{definition.expected}</p>
    </div>}
    {scenario?.commands.includes('move') && <div className="play-controls" aria-label="MMO inputs">
      <button disabled={pending} onClick={() => send('move', { X: 0, Y: 8 })}>North</button>
      <button disabled={pending} onClick={() => send('move', { X: -8, Y: 0 })}>West</button>
      <button disabled={pending} onClick={() => send('move', { X: 8, Y: 0 })}>East</button>
      <button disabled={pending} onClick={() => send('move', { X: 0, Y: -8 })}>South</button>
      <button disabled={pending} onClick={() => send('move', { X: 0, Y: 0 })}>Stop movement</button>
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
