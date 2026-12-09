import { useEffect, useRef, useState, type ChangeEvent, type FormEvent } from 'react'
import { z } from 'zod'
import { request } from './protocol'
import { actionHint, invokeAction, useActionGroup, useKeymap } from './interaction'

const mapSchema = z.object({
  id: z.string(), name: z.string(), width: z.number(), height: z.number(), chunkSize: z.number(),
})
const configSchema = z.object({
  name: z.string().default('Live World'), leaseMinutes: z.number().default(240), map: mapSchema, origin: z.object({ X: z.number(), Y: z.number() }), scenario: z.string(),
  workers: z.union([z.literal(2), z.literal(4), z.literal(8)]), gatewayPlayers: z.number().default(0), cellLayout: z.string(), players: z.number(), movers: z.number(),
  observers: z.number(), aoiRadius: z.number(), aoiHysteresis: z.number(), aoiMaxEntities: z.number(),
  seed: z.number(), minSpeed: z.number(), maxSpeed: z.number(), inputIntervalMs: z.number(), tickMs: z.number().default(50), startMoving: z.boolean().default(false),
})
const sessionSchema = z.object({
  id: z.string(), config: configSchema, state: z.enum(['created', 'provisioning', 'starting', 'spawning', 'running', 'stopping', 'stopped', 'failed']),
  workersReady: z.number(), gatewaySessions: z.number().default(0), observersOpen: z.number(), observersSampled: z.number().default(0), observersFresh: z.number().default(0), playersJoined: z.number(), acceptedInput: z.string(), rejectedInput: z.string().default('0'), inputFailure: z.string().optional(), rounds: z.string(),
  botsPaused: z.boolean(), health: z.string().optional(), error: z.string().optional(), createdAt: z.iso.datetime(), startedAt: z.iso.datetime().optional(), expiresAt: z.iso.datetime(),
})
const directorySchema = z.object({ maps: z.array(mapSchema), presets: z.array(z.object({ id: z.string(), label: z.string() })), session: sessionSchema.nullable() })
type Directory = z.infer<typeof directorySchema>
export type LiveWorldSession = z.infer<typeof sessionSchema>
type Session = LiveWorldSession
type Config = z.infer<typeof configSchema>

const recentConfigKey = 'worldfabric.studio.live-world.recent.v1'
const recentConfigLimit = 5

function readRecentConfigurations(): Config[] {
  try {
    const saved = localStorage.getItem(recentConfigKey)
    if (!saved || saved.length > 32 * 1024) return []
    return z.array(configSchema).max(recentConfigLimit).parse(JSON.parse(saved))
  } catch {
    return []
  }
}

const launchPresets = {
  quick: { label: 'Quick Start · 2 Workers · 100 Players', map: 'small-arena', workers: 2, players: 100, observers: 100, tickMs: 50 },
  small: { label: 'Small World · 4 Workers · 1,000 Players', map: 'open-world', workers: 4, players: 1000, observers: 100, tickMs: 50 },
  large: { label: 'Large World · 4 Workers · 10,000 Players', map: 'open-world', workers: 4, players: 10000, observers: 256, tickMs: 1000 },
} as const

export function useLiveWorld(enabled: boolean) {
  const [directory, setDirectory] = useState<Directory>()
  const [error, setError] = useState('')
  useEffect(() => {
    if (!enabled) return
    const controller = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    async function update() {
      try {
        const result = await request('/live-world', directorySchema, { signal: controller.signal })
        if (!controller.signal.aborted) {
          setDirectory(result)
          setError('')
        }
      } catch (failure) {
        if (!controller.signal.aborted) setError(failure instanceof Error ? failure.message : 'Live World unavailable.')
      }
      if (!controller.signal.aborted) timer = setTimeout(update, 1000)
    }
    void update()
    return () => {
      controller.abort()
      clearTimeout(timer)
    }
  }, [enabled])
  return { directory: enabled ? directory : undefined, error, setDirectory }
}

export function useLiveWorldControls(enabled: boolean, session: Session | null | undefined, onChange: () => void) {
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const active = session && session.state !== 'stopped' && session.state !== 'failed'
  const idle = Boolean(session && !active)
  const ready = session?.state === 'running'
  const unavailable = (allowed: boolean) => () =>
    enabled && allowed && !busy ? undefined : 'Unavailable in the current Live World session state.'
  async function change(tail: string, method: string, body?: object, confirmation?: string) {
    if (!enabled || !session || busy || (confirmation && !window.confirm(confirmation))) return
    setBusy(true)
    setError('')
    try {
      await request('/live-world/' + encodeURIComponent(session.id) + tail, z.undefined(), {
        method,
        ...(body ? { headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) } : {}),
      })
      if (tail !== '/bots') onChange()
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : 'Live World session update failed.')
    } finally {
      setBusy(false)
    }
  }
  const reset = (confirmation: string) => change('/reset', 'POST', { confirm: true }, confirmation)
  useActionGroup({ handlers: {
    'session.live-world.pause': {
      unavailable: unavailable(ready && !session.botsPaused),
      run: () => void change('/bots', 'POST', { paused: true }),
    },
    'session.live-world.resume': {
      unavailable: unavailable(ready && session.botsPaused),
      run: () => void change('/bots', 'POST', { paused: false }),
    },
    'session.live-world.stop': {
      unavailable: unavailable(Boolean(active && session.state !== 'stopping')),
      run: () => void change('', 'DELETE', undefined, 'Stop this isolated world and remove its temporary Runtime data?'),
    },
    'session.live-world.reset': {
      unavailable: unavailable(Boolean(active && session.state !== 'stopping')),
      run: () => void reset('Start a fresh world with this configuration? The old Runtime data will be removed.'),
    },
    'session.live-world.restart': {
      unavailable: unavailable(idle),
      run: () => void reset('Start a fresh world with the stopped session configuration?'),
    },
    'session.live-world.remove': {
      unavailable: unavailable(idle),
      run: () => void change('/record', 'DELETE', undefined, 'Remove this stopped session from the launcher? Its audit remains available.'),
    },
  } })
  return { busy, error }
}

export function LiveWorldLauncher({ directory, error, controlBusy, onStart, onConnectionChange }: {
  directory?: Directory; error: string; controlBusy: boolean; onStart: (session: Session) => void; onConnectionChange: () => void
}) {
  const session = directory?.session
  const active = session && session.state !== 'stopped' && session.state !== 'failed'
  const [recent, setRecent] = useState(readRecentConfigurations)
  const [name, setName] = useState('Live World')
  const [leaseMinutes, setLease] = useState(240)
  const [scenario, setScenario] = useState('random-walk')
  const [mapID, setMap] = useState('small-arena')
  const [players, setPlayers] = useState(100)
  const [workers, setWorkers] = useState<2 | 4 | 8>(2)
  const [moverLimit, setMoverLimit] = useState<number>()
  const [originX, setOriginX] = useState(0)
  const [originY, setOriginY] = useState(0)
  const [minSpeed, setMinSpeed] = useState(2)
  const [maxSpeed, setMaxSpeed] = useState(8)
  const [inputIntervalMs, setInputIntervalMs] = useState(2000)
  const [gatewayPlayers, setGatewayPlayers] = useState(0)
  const [observers, setObservers] = useState(100)
  const [radius, setRadius] = useState(18)
  const [hysteresis, setHysteresis] = useState(3)
  const [maxEntities, setMaxEntities] = useState(128)
  const [layout, setLayout] = useState('striped')
  const [startMoving, setStartMoving] = useState(false)
  const [tickMs, setTickMs] = useState(50)
  const [seed, setSeed] = useState(42)
  const [width, setWidth] = useState(1000)
  const [height, setHeight] = useState(1000)
  const [chunkSize, setChunkSize] = useState(16)
  const [busy, setBusy] = useState(false)
  const [failure, setFailure] = useState('')
  const map = directory?.maps.find((row) => row.id === mapID)
  function configuredWorld(): Config {
    return {
      name, leaseMinutes,
      map: map ?? { id: 'custom', name: 'Custom map', width, height, chunkSize },
      origin: { X: originX, Y: originY }, scenario, workers, cellLayout: layout,
      players, movers: moverLimit ?? players, gatewayPlayers, observers, aoiRadius: radius, aoiHysteresis: hysteresis,
      aoiMaxEntities: maxEntities, seed, minSpeed, maxSpeed, tickMs, startMoving, inputIntervalMs,
    }
  }

  function applyConfiguration(config: Config) {
    const preset = directory?.maps.find((candidate) => candidate.id === config.map.id &&
      candidate.width === config.map.width && candidate.height === config.map.height && candidate.chunkSize === config.map.chunkSize)
    setName(config.name)
    setLease(config.leaseMinutes)
    setScenario(config.scenario)
    setMap(preset?.id ?? 'custom')
    setWidth(config.map.width)
    setHeight(config.map.height)
    setChunkSize(config.map.chunkSize)
    setOriginX(config.origin.X)
    setOriginY(config.origin.Y)
    setWorkers(config.workers)
    setLayout(config.cellLayout)
    setPlayers(config.players)
    setMoverLimit(config.movers === config.players ? undefined : config.movers)
    setGatewayPlayers(config.gatewayPlayers)
    setObservers(config.observers)
    setRadius(config.aoiRadius)
    setHysteresis(config.aoiHysteresis)
    setMaxEntities(config.aoiMaxEntities)
    setSeed(config.seed)
    setStartMoving(config.startMoving)
    setTickMs(config.tickMs)
    setInputIntervalMs(config.inputIntervalMs)
    setMinSpeed(config.minSpeed)
    setMaxSpeed(config.maxSpeed)
  }

  function exportConfiguration(config: Config) {
    const url = URL.createObjectURL(new Blob([JSON.stringify(config, null, 2) + '\n'], { type: 'application/json' }))
    const link = document.createElement('a')
    link.href = url
    link.download = 'worldfabric-live-world.json'
    link.click()
    setTimeout(() => URL.revokeObjectURL(url), 1000)
  }

  function applyLaunchPreset(value: keyof typeof launchPresets) {
    const preset = launchPresets[value]
    const presetMap = directory?.maps.find((row) => row.id === preset.map)
    if (!presetMap) return
    const { workers, players, observers, tickMs } = preset
    applyConfiguration({
      ...configuredWorld(), map: presetMap, workers, players, observers, movers: players, tickMs, gatewayPlayers: 0,
      origin: { X: 0, Y: 0 }, cellLayout: workers === 2 ? 'striped' : 'grid', startMoving: value === 'large',
      inputIntervalMs: 2000,
    })
  }

  async function importConfiguration(event: ChangeEvent<HTMLInputElement>) {
    const file = event.currentTarget.files?.[0]
    event.currentTarget.value = ''
    if (!file) return
    setFailure('')
    try {
      if (file.size > 32 * 1024) throw new Error('Live World configuration is larger than 32 KiB.')
      const config = configSchema.parse(JSON.parse(await file.text()))
      if (![2, 4, 8].includes(config.workers) || !['striped', 'grid'].includes(config.cellLayout) ||
          !directory?.presets.some(({ id }) => id === config.scenario)) {
        throw new Error('This Sandbox does not support the saved Worker topology or scenario.')
      }
      applyConfiguration(config)
    } catch (reason) {
      setFailure(reason instanceof SyntaxError || reason instanceof z.ZodError ?
        'Choose a valid WorldFabric Live World configuration.' : reason instanceof Error ? reason.message : 'Configuration import failed.')
    }
  }

  async function launch(event: FormEvent) {
    event.preventDefault()
    if (active || busy || controlBusy || (!map && mapID !== 'custom')) return
    const highLoad = players >= 1000 || workers > 2 || observers > 256
    if (highLoad && !window.confirm('Start a higher-resource isolated world? This workload uses server-driven MMO Players.')) return
    const config = configuredWorld()
    setBusy(true)
    setFailure('')
    try {
      const next = await request('/live-world', sessionSchema, { method: 'POST',
        headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ config, confirmHighLoad: highLoad }) })
      const encoded = JSON.stringify(next.config)
      const history = [next.config, ...recent.filter((config) => JSON.stringify(config) !== encoded)].slice(0, recentConfigLimit)
      setRecent(history)
      try { localStorage.setItem(recentConfigKey, JSON.stringify(history)) } catch { /* Recent configurations are optional. */ }
      onStart(next)
      onConnectionChange()
    } catch (reason) {
      setFailure(reason instanceof Error ? reason.message : 'Live World launch failed.')
    } finally {
      setBusy(false)
    }
  }

  const form = useRef<HTMLFormElement>(null)
  const keymap = useKeymap()
  useActionGroup({ handlers: {
    'session.live-world.start': {
      unavailable: () => form.current && !active && !busy && !controlBusy ? undefined : 'Open the Live World launcher and configure a world first.',
      run: () => form.current?.requestSubmit(),
    },
  } })

  return <section className="live-world-launcher" aria-label="Live World Sandbox">
    <h1>Create Live World</h1>
    {session && <div role="status" className="live-world-state">
      <strong>{session.config.name} · {session.state}</strong>
      <span>{session.config.map.name} · {directory?.presets.find(({ id }) => id === session.config.scenario)?.label}</span>
      {session.startedAt && <span>Running for {Math.max(0, Math.floor((Date.now() - Date.parse(session.startedAt)) / 1000)).toLocaleString()} s</span>}
      <span>Workers ready {session.workersReady} / {session.config.workers}</span>
      <span>Players joined {session.playersJoined} / {session.config.players} (server-driven)</span>
      <span>Gateway sessions {session.gatewaySessions} / {session.config.gatewayPlayers}</span>
      <span>Player Observers opened {session.observersOpen} · sampled {session.observersSampled} · active in last 5 s {session.observersFresh}</span>
      <span>Completed input rounds {session.rounds}</span>
      <span>Lease ends {new Date(session.expiresAt).toLocaleTimeString()}</span>
      <span>Inputs {BigInt(session.acceptedInput).toLocaleString()} accepted · {BigInt(session.rejectedInput).toLocaleString()} rejected</span>
      {session.health && <span>Workload {session.health}{session.inputFailure && ' · ' + session.inputFailure}</span>}
      <button type="button" onClick={() => exportConfiguration(session.config)}>Export session configuration</button>
      {session.state === 'running' && <button type="button" disabled={busy || controlBusy}
        title={actionHint(session.botsPaused ? 'session.live-world.resume' : 'session.live-world.pause', keymap)}
        onClick={() => invokeAction(session.botsPaused ? 'session.live-world.resume' : 'session.live-world.pause')}>
        {session.botsPaused ? 'Resume bot movement' : 'Pause bot movement'}
      </button>}
      {session.state !== 'stopping' && <button type="button" disabled={busy || controlBusy}
        title={actionHint(active ? 'session.live-world.reset' : 'session.live-world.restart', keymap)}
        onClick={() => invokeAction(active ? 'session.live-world.reset' : 'session.live-world.restart')}>
        {active ? 'Reset world' : 'Restart world'}
      </button>}
      {active && <button type="button" title={actionHint('session.live-world.stop', keymap)}
        onClick={() => invokeAction('session.live-world.stop')} disabled={busy || controlBusy || session.state === 'stopping'}>Stop world</button>}
      {!active && <button type="button" title={actionHint('session.live-world.remove', keymap)}
        onClick={() => invokeAction('session.live-world.remove')} disabled={busy || controlBusy}>Remove stopped session</button>}
    </div>}
    {(failure || error || session?.error) && <p role="alert" className="warning">{failure || error || session?.error}</p>}
    {!active && <form ref={form} onSubmit={(event) => void launch(event)}>
      <div className="live-world-options">
        <label>Launch preset <select aria-label="Launch preset" value="" disabled={!directory}
          onChange={(event) => applyLaunchPreset(event.currentTarget.value as keyof typeof launchPresets)}>
          <option value="" disabled>Choose a scale</option>
          {Object.entries(launchPresets).map(([id, preset]) => <option key={id} value={id}>{preset.label}</option>)}
        </select></label>
        {recent.length > 0 && <label>Recent configurations <select aria-label="Recent configurations" value=""
          disabled={!directory} onChange={(event) => {
            const config = recent[Number(event.currentTarget.value)]
            if (config && directory?.presets.some(({ id }) => id === config.scenario)) applyConfiguration(config)
          }}>
          <option value="" disabled>Choose a configuration</option>
          {recent.map((config, index) => <option key={index} value={index}>
            {config.name} · {config.map.name} · {config.players.toLocaleString()} Players
          </option>)}
        </select></label>}
        <label>Session name <input type="text" maxLength={64} required value={name}
          onChange={(event) => setName(event.currentTarget.value)} /></label>
        <label>Map <select aria-label="Map" value={mapID} onChange={(event) => setMap(event.currentTarget.value)}>
          {directory?.maps.map((row) => <option key={row.id} value={row.id}>{row.name}</option>)}
          <option value="custom">Custom map</option>
        </select></label>
        <label>Scenario <select value={scenario} onChange={(event) => setScenario(event.currentTarget.value)}>
          {directory?.presets.map((preset) => <option key={preset.id} value={preset.id}>{preset.label}</option>)}
        </select></label>
        <label>Workers <select aria-label="Workers" value={workers} onChange={(event) => setWorkers(Number(event.currentTarget.value) as 2 | 4 | 8)}>
          {[2, 4, 8].map((count) => <option key={count}>{count}</option>)}
        </select></label>
        <label>Players <input type="number" min="1" max="10000" required value={players} onChange={(event) => {
          const count = event.currentTarget.valueAsNumber
          setPlayers(count)
          if (count > 0) {
            setObservers((prior) => Math.min(prior, count))
            setMoverLimit((prior) => prior === undefined ? undefined : Math.min(prior, count))
          }
        }} /></label>
      </div>
      {map && <p>{map.width.toLocaleString()} × {map.height.toLocaleString()} world units · {workers} cells</p>}
      {mapID === 'custom' && <div className="live-world-options">
        <label>Width <input type="number" min="64" max="1000000" required value={width} onChange={(event) => setWidth(event.currentTarget.valueAsNumber)} /></label>
        <label>Height <input type="number" min="64" max="1000000" required value={height} onChange={(event) => setHeight(event.currentTarget.valueAsNumber)} /></label>
        <label>Chunk size <input type="number" min="1" max={Math.min(width, height)} required value={chunkSize} onChange={(event) => setChunkSize(event.currentTarget.valueAsNumber)} /></label>
      </div>}
      <details>
        <summary>Advanced configuration</summary>
        <div className="live-world-options">
          <label>World origin X <input type="number" step="any" required value={originX}
            onChange={(event) => setOriginX(event.currentTarget.valueAsNumber)} /></label>
          <label>World origin Y <input type="number" step="any" required value={originY}
            onChange={(event) => setOriginY(event.currentTarget.valueAsNumber)} /></label>
          <label>Active movers <input type="number" min="1" max={players} required value={moverLimit ?? players}
            onChange={(event) => setMoverLimit(event.currentTarget.valueAsNumber)} /></label>
          <label>Minimum speed <input type="number" min="0.01" max={maxSpeed} step="any" required value={minSpeed}
            onChange={(event) => setMinSpeed(event.currentTarget.valueAsNumber)} /></label>
          <label>Maximum speed <input type="number" min={minSpeed} max="12" step="any" required value={maxSpeed}
            onChange={(event) => setMaxSpeed(event.currentTarget.valueAsNumber)} /></label>
          <label>Input interval (ms) <input type="number" min={Math.max(250, tickMs)} max="10000" required value={inputIntervalMs}
            onChange={(event) => setInputIntervalMs(event.currentTarget.valueAsNumber)} /></label>
          <label>Cell layout <select value={layout} onChange={(event) => setLayout(event.currentTarget.value)}>
            <option value="striped">Striped</option><option value="grid">Grid</option>
          </select></label>
          <label>Gateway bot sessions <input type="number" required min="0" max="16" value={gatewayPlayers}
            onChange={(event) => setGatewayPlayers(event.currentTarget.valueAsNumber)} /></label>
          <label>Active server-driven Player Observers <input type="number" min="0" max={Math.min(players, 1024)} required value={observers}
            onChange={(event) => setObservers(event.currentTarget.valueAsNumber)} /></label>
          <label>AOI radius <input type="number" required min="1" max="256" step="any" value={radius}
            onChange={(event) => setRadius(event.currentTarget.valueAsNumber)} /></label>
          <label>AOI hysteresis <input type="number" required min="0" max="64" step="any" value={hysteresis}
            onChange={(event) => setHysteresis(event.currentTarget.valueAsNumber)} /></label>
          <label>AOI entity limit <input type="number" required min="1" max="256" value={maxEntities}
            onChange={(event) => setMaxEntities(event.currentTarget.valueAsNumber)} /></label>
          <label><input type="checkbox" checked={startMoving} onChange={(event) => setStartMoving(event.currentTarget.checked)} />
            Start moving at spawn</label>
          <label>Lease (minutes) <input type="number" required min="5" max="240" value={leaseMinutes}
            onChange={(event) => setLease(event.currentTarget.valueAsNumber)} /></label>
          <label>Runtime tick (ms) <input type="number" required min="50" max="1000" value={tickMs}
            onChange={(event) => setTickMs(event.currentTarget.valueAsNumber)} /></label>
          <label>Random seed <input type="number" required value={seed} onChange={(event) => setSeed(event.currentTarget.valueAsNumber)} /></label>
        </div>
      </details>
      <p>Persistent Worker Mesh · {players} server-driven MMO Players · {gatewayPlayers} protocol-connected bots</p>
      <div className="live-world-config-actions">
        <button disabled={busy || controlBusy || !directory} title={actionHint('session.live-world.start', keymap)}
          type="submit">Launch world</button>
        <button type="button" disabled={busy || !directory} onClick={() => exportConfiguration(configuredWorld())}>Export configuration</button>
        <label>Import configuration <input type="file" accept="application/json,.json" disabled={busy || !directory} onChange={(event) => void importConfiguration(event)} /></label>
      </div>
    </form>}
  </section>
}
