import { JSONFileInput } from './JSONFileInput'
import { useEffect, useRef, useState, type FormEvent } from 'react'
import { z } from 'zod'
import { request } from './protocol'
import { elapsedTime, useI18n, type MessageKey } from './i18n'
import { launchMessages } from './i18n/world'
import { StudioError } from './i18n/StudioError'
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
export type LiveWorldDirectory = z.infer<typeof directorySchema>
export type LiveWorldSession = z.infer<typeof sessionSchema>
type Session = LiveWorldSession
type Config = z.infer<typeof configSchema>

const recentConfigKey = 'worldfabric.studio.live-world.recent.v1'
const recentConfigLimit = 5

export function readRecentConfigurations(): Config[] {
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
  const [directory, setDirectory] = useState<LiveWorldDirectory>()
  const [error, setError] = useState<unknown>()
  useEffect(() => {
    if (!enabled) return
    const controller = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    async function update() {
      try {
        const result = await request('/live-world', directorySchema, { signal: controller.signal })
        if (!controller.signal.aborted) {
          setDirectory(result)
          setError(undefined)
        }
      } catch (failure) {
        if (!controller.signal.aborted) setError(failure)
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
  const { t } = useI18n()
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<unknown>()
  const active = session && session.state !== 'stopped' && session.state !== 'failed'
  const idle = Boolean(session && !active)
  const ready = session?.state === 'running'
  const unavailable = (allowed: boolean) => () =>
    enabled && allowed && !busy ? undefined : t('launch.unavailableAction')
  async function change(tail: string, method: string, body?: object, confirmation?: string) {
    if (!enabled || !session || busy || (confirmation && !window.confirm(confirmation))) return
    setBusy(true)
    setError(undefined)
    try {
      await request('/live-world/' + encodeURIComponent(session.id) + tail, z.undefined(), {
        method,
        ...(body ? { headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) } : {}),
      })
      if (tail !== '/bots') onChange()
    } catch (reason) {
      setError(reason)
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
      run: () => void change('', 'DELETE', undefined, t('launch.confirmStop')),
    },
    'session.live-world.reset': {
      unavailable: unavailable(Boolean(active && session.state !== 'stopping')),
      run: () => void reset(t('launch.confirmReset')),
    },
    'session.live-world.restart': {
      unavailable: unavailable(idle),
      run: () => void reset(t('launch.confirmRestart')),
    },
    'session.live-world.remove': {
      unavailable: unavailable(idle),
      run: () => void change('/record', 'DELETE', undefined, t('launch.confirmRemove')),
    },
  } })
  return { busy, error }
}

const launchSteps = ['launch.mapStep', 'launch.scenarioStep', 'launch.scaleStep', 'launch.reviewStep'] as const
type MapMessage = Extract<keyof typeof launchMessages, `map.${string}`>
type ScenarioMessage = Exclude<Extract<keyof typeof launchMessages, `scenario.${string}`>, `scenario.${string}.description`>

export function liveMapLabel(t: ReturnType<typeof useI18n>['t'], map: { id: string; name: string }) {
  const key = `map.${map.id}` as MapMessage
  return Object.hasOwn(launchMessages, key) ? t(key) : map.name
}

export function liveScenarioLabel(t: ReturnType<typeof useI18n>['t'], preset: { id: string; label: string }) {
  const key = `scenario.${preset.id}` as ScenarioMessage
  return Object.hasOwn(launchMessages, key) ? t(key) : preset.label
}

export function liveScenarioDescription(t: ReturnType<typeof useI18n>['t'], id: string) {
  const key = `scenario.${id}.description` as `${ScenarioMessage}.description`
  return Object.hasOwn(launchMessages, key) ? t(key) : undefined
}

export function LiveWorldLauncher({ directory, error, controlBusy, onStart, onConnectionChange, guided, initialScenario, cancel, openWorld }: {
  directory?: LiveWorldDirectory; error: unknown; controlBusy: boolean; onStart: (session: Session) => void; onConnectionChange: () => void
  guided?: boolean; initialScenario?: string; cancel?: () => void; openWorld?: () => void
}) {
  const { t, locale, number } = useI18n()
  const [step, setStep] = useState(0)
  const session = directory?.session
  const active = session && session.state !== 'stopped' && session.state !== 'failed'
  const [recent, setRecent] = useState(readRecentConfigurations)
  const [name, setName] = useState('Live World')
  const [leaseMinutes, setLease] = useState(240)
  const [chosenScenario, setScenario] = useState<string>()
  const scenario = chosenScenario ?? (directory?.presets.find(({ id }) => id === initialScenario)?.id ?? 'random-walk')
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
  const [failure, setFailure] = useState<{ key: MessageKey; reason?: unknown }>()
  const map = directory?.maps.find((row) => row.id === mapID)
  const selectedScenario = directory?.presets.find(({ id }) => id === scenario)
  const canConfigure = Boolean(directory && selectedScenario && (map || mapID === 'custom'))
  const form = useRef<HTMLFormElement>(null)

  function moveStep(next: number) {
    setStep(next)
    requestAnimationFrame(() => {
      form.current?.querySelector<HTMLElement>(`fieldset[data-step="${next}"]`)?.focus({ preventScroll: true })
    })
  }

  function checkStep(next: number) {
    if (!form.current) return false
    const inputs = form.current.querySelectorAll<HTMLInputElement | HTMLSelectElement>(`fieldset[data-step="${next}"] :is(input, select)`)
    return [...inputs].every((input) => input.reportValidity())
  }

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

  function saveConfiguration(config: Config) {
    const encoded = JSON.stringify(config)
    const history = [config, ...recent.filter((item) => JSON.stringify(item) !== encoded)].slice(0, recentConfigLimit)
    setRecent(history)
    try { localStorage.setItem(recentConfigKey, JSON.stringify(history)) } catch { /* Recent configurations are optional. */ }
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

  async function importConfiguration(file: File) {
    setFailure(undefined)
    if (file.size > 32 * 1024) {
      setFailure({ key: 'launch.errorSize' })
      return
    }
    try {
      const config = configSchema.parse(JSON.parse(await file.text()))
      if (![2, 4, 8].includes(config.workers) || !['striped', 'grid'].includes(config.cellLayout) ||
          !directory?.presets.some(({ id }) => id === config.scenario)) {
        setFailure({ key: 'launch.errorTopology' })
        return
      }
      applyConfiguration(config)
    } catch (reason) {
      setFailure({ key: 'launch.errorConfiguration', reason })
    }
  }

  async function launch(event: FormEvent) {
    event.preventDefault()
    if (active || busy || controlBusy || !canConfigure) return
    if (guided && step < 3) {
      if (checkStep(step)) moveStep(step + 1)
      return
    }
    const highLoad = players >= 1000 || workers > 2 || observers > 256
    if (highLoad && !window.confirm(t('launch.highLoad'))) return
    const config = configuredWorld()
    setBusy(true)
    setFailure(undefined)
    try {
      const next = await request('/live-world', sessionSchema, { method: 'POST',
        headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ config, confirmHighLoad: highLoad }) })
      saveConfiguration(next.config)
      onStart(next)
      onConnectionChange()
    } catch (reason) {
      setFailure({ key: 'launch.errorLaunch', reason })
    } finally {
      setBusy(false)
    }
  }

  const keymap = useKeymap()
  useActionGroup({ handlers: {
    'session.live-world.start': {
      unavailable: () => form.current && !active && !busy && !controlBusy && canConfigure && (!guided || step === 3) ? undefined : t('launch.startUnavailable'),
      run: () => form.current?.requestSubmit(),
    },
  } })

  return <section className="live-world-launcher" aria-label={t('world.launcher')}>
    <h1>{t('nav.launch')}</h1>
    {session && <div role="status" className="live-world-state">
      <strong>{session.config.name} · {t(`world.state.${session.state}`)}</strong>
      <span>{liveMapLabel(t, session.config.map)} · {directory?.presets.find(({ id }) => id === session.config.scenario)?.label}</span>
      {session.startedAt && <span>{t('home.started', { elapsed: elapsedTime(locale, Date.now() - Date.parse(session.startedAt)) })}</span>}
      <span>{t('launch.workersReady', { current: number(session.workersReady), total: number(session.config.workers) })}</span>
      <span>{t('launch.playersJoined', { current: number(session.playersJoined), total: number(session.config.players) })}</span>
      <span>{t('launch.gateways', { current: number(session.gatewaySessions), total: number(session.config.gatewayPlayers) })}</span>
      <span>{t('launch.observersReady', { open: number(session.observersOpen), sampled: number(session.observersSampled), fresh: number(session.observersFresh) })}</span>
      <span>{t('launch.rounds', { rounds: number(BigInt(session.rounds)) })}</span>
      <span>{t('launch.leaseEnds', { time: new Date(session.expiresAt).toLocaleTimeString(locale) })}</span>
      <span>{t('launch.inputs', { accepted: number(BigInt(session.acceptedInput)), rejected: number(BigInt(session.rejectedInput)) })}</span>
      {session.health && <span>{t('launch.health', { state: session.health })}{session.inputFailure && ' · ' + session.inputFailure}</span>}
      {openWorld && session.state === 'running' && <button type="button" onClick={openWorld}>{t('launch.open')}</button>}
      <button type="button" onClick={() => exportConfiguration(session.config)}>{t('launch.exportSession')}</button>
      {session.state === 'running' && <button type="button" disabled={busy || controlBusy}
        title={actionHint(session.botsPaused ? 'session.live-world.resume' : 'session.live-world.pause', keymap)}
        onClick={() => invokeAction(session.botsPaused ? 'session.live-world.resume' : 'session.live-world.pause')}>
        {t(session.botsPaused ? 'launch.resume' : 'launch.pause')}
      </button>}
      {session.state !== 'stopping' && <button type="button" disabled={busy || controlBusy}
        title={actionHint(active ? 'session.live-world.reset' : 'session.live-world.restart', keymap)}
        onClick={() => invokeAction(active ? 'session.live-world.reset' : 'session.live-world.restart')}>
        {t(active ? 'launch.reset' : 'launch.restart')}
      </button>}
      {active && <button type="button" title={actionHint('session.live-world.stop', keymap)}
        onClick={() => invokeAction('session.live-world.stop')} disabled={busy || controlBusy || session.state === 'stopping'}>{t('world.stop')}</button>}
      {!active && <button type="button" title={actionHint('session.live-world.remove', keymap)}
        onClick={() => invokeAction('session.live-world.remove')} disabled={busy || controlBusy}>{t('launch.remove')}</button>}
    </div>}
    {failure ? <StudioError reason={failure.reason} fallback={failure.key} /> : Boolean(error || session?.error) &&
      <StudioError reason={error || session?.error} fallback="launch.errorLaunch" />}
    {!active && <form ref={form} noValidate={guided && step < 3} onSubmit={(event) => void launch(event)}>
      {guided && <ol className="launch-steps">
        {launchSteps.map((key, index) => <li key={key} aria-current={index === step ? 'step' : undefined}>{t(key)}</li>)}
      </ol>}
      <fieldset data-step="0" aria-label={guided ? t('launch.mapStep') : undefined} tabIndex={guided ? -1 : undefined} hidden={guided && step !== 0}><div className="live-world-options">
        <label>{t('launch.presets')} <select aria-label={t('launch.presets')} value="" disabled={!directory}
          onChange={(event) => applyLaunchPreset(event.currentTarget.value as keyof typeof launchPresets)}>
          <option value="" disabled>{t('launch.chooseScale')}</option>
          {(Object.keys(launchPresets) as (keyof typeof launchPresets)[]).map((id) => <option key={id} value={id}>{t(`launch.${id}`)}</option>)}
        </select></label>
        {recent.length > 0 && <label>{t('launch.recent')} <select aria-label={t('launch.recent')} value=""
          disabled={!directory} onChange={(event) => {
            const config = recent[Number(event.currentTarget.value)]
            if (config && directory?.presets.some(({ id }) => id === config.scenario)) applyConfiguration(config)
          }}>
          <option value="" disabled>{t('launch.chooseConfiguration')}</option>
          {recent.map((config, index) => <option key={index} value={index}>
            {t('launch.recentSummary', { name: config.name, map: liveMapLabel(t, config.map), players: number(config.players) })}
          </option>)}
        </select></label>}
        <label>{t('launch.sessionName')} <input type="text" maxLength={64} required value={name}
          onChange={(event) => setName(event.currentTarget.value)} /></label>
        <label>{t('launch.map')} <select aria-label={t('launch.map')} value={mapID} onChange={(event) => setMap(event.currentTarget.value)}>
          {directory?.maps.map((row) => <option key={row.id} value={row.id}>{liveMapLabel(t, row)}</option>)}
          <option value="custom">{t('launch.customMap')}</option>
        </select></label>
      </div>
      {map && <p>{t('launch.dimensions', { width: number(map.width), height: number(map.height), cells: number(workers) })}</p>}
      {mapID === 'custom' && <div className="live-world-options">
        <label>{t('launch.width')} <input type="number" min="64" max="1000000" required value={width} onChange={(event) => setWidth(event.currentTarget.valueAsNumber)} /></label>
        <label>{t('launch.height')} <input type="number" min="64" max="1000000" required value={height} onChange={(event) => setHeight(event.currentTarget.valueAsNumber)} /></label>
        <label>{t('launch.chunk')} <input type="number" min="1" max={Math.min(width, height)} required value={chunkSize} onChange={(event) => setChunkSize(event.currentTarget.valueAsNumber)} /></label>
      </div>}
      </fieldset>
      <fieldset data-step="1" aria-label={guided ? t('launch.scenarioStep') : undefined} tabIndex={guided ? -1 : undefined} hidden={guided && step !== 1}>
        <div className="live-world-options">
        <label>{t('launch.scenario')} <select aria-label={t('launch.scenario')} value={scenario} onChange={(event) => setScenario(event.currentTarget.value)}>
          {directory?.presets.map((preset) => <option key={preset.id} value={preset.id}>{liveScenarioLabel(t, preset)}</option>)}
        </select></label>
        </div>
        {guided && selectedScenario && <p className="launch-help">{liveScenarioDescription(t, selectedScenario.id)}</p>}
      </fieldset>
      <fieldset data-step="2" aria-label={guided ? t('launch.scaleStep') : undefined} tabIndex={guided ? -1 : undefined} hidden={guided && step !== 2}>
        <div className="live-world-options">
        <label>{t('launch.workers')} <select aria-label={t('launch.workers')} value={workers} onChange={(event) => setWorkers(Number(event.currentTarget.value) as 2 | 4 | 8)}>
          {[2, 4, 8].map((count) => <option key={count}>{count}</option>)}
        </select></label>
        <label>{t('launch.players')} <input type="number" min="1" max="10000" required value={players} onChange={(event) => {
          const count = event.currentTarget.valueAsNumber
          setPlayers(count)
          if (count > 0) {
            setObservers((prior) => Math.min(prior, count))
            setMoverLimit((prior) => prior === undefined ? undefined : Math.min(prior, count))
          }
        }} /></label>
      </div>
      <details>
        <summary>{t('launch.advanced')}</summary>
        <div className="live-world-options">
          <label>{t('launch.originX')} <input type="number" step="any" required value={originX}
            onChange={(event) => setOriginX(event.currentTarget.valueAsNumber)} /></label>
          <label>{t('launch.originY')} <input type="number" step="any" required value={originY}
            onChange={(event) => setOriginY(event.currentTarget.valueAsNumber)} /></label>
          <label>{t('launch.movers')} <input type="number" min="1" max={players} required value={moverLimit ?? players}
            onChange={(event) => setMoverLimit(event.currentTarget.valueAsNumber)} /></label>
          <label>{t('launch.minSpeed')} <input type="number" min="0.01" max={maxSpeed} step="any" required value={minSpeed}
            onChange={(event) => setMinSpeed(event.currentTarget.valueAsNumber)} /></label>
          <label>{t('launch.maxSpeed')} <input type="number" min={minSpeed} max="12" step="any" required value={maxSpeed}
            onChange={(event) => setMaxSpeed(event.currentTarget.valueAsNumber)} /></label>
          <label>{t('launch.interval')} <input type="number" min={Math.max(250, tickMs)} max="10000" required value={inputIntervalMs}
            onChange={(event) => setInputIntervalMs(event.currentTarget.valueAsNumber)} /></label>
          <label>{t('launch.layout')} <select value={layout} onChange={(event) => setLayout(event.currentTarget.value)}>
            <option value="striped">{t('launch.striped')}</option><option value="grid">{t('launch.grid')}</option>
          </select></label>
          <label>{t('launch.gateway')} <input type="number" required min="0" max="16" value={gatewayPlayers}
            onChange={(event) => setGatewayPlayers(event.currentTarget.valueAsNumber)} /></label>
          <label>{t('launch.observers')} <input type="number" min="0" max={Math.min(players, 1024)} required value={observers}
            onChange={(event) => setObservers(event.currentTarget.valueAsNumber)} /></label>
          <label>{t('launch.aoiRadius')} <input type="number" required min="1" max="256" step="any" value={radius}
            onChange={(event) => setRadius(event.currentTarget.valueAsNumber)} /></label>
          <label>{t('launch.aoiHysteresis')} <input type="number" required min="0" max="64" step="any" value={hysteresis}
            onChange={(event) => setHysteresis(event.currentTarget.valueAsNumber)} /></label>
          <label>{t('launch.aoiLimit')} <input type="number" required min="1" max="256" value={maxEntities}
            onChange={(event) => setMaxEntities(event.currentTarget.valueAsNumber)} /></label>
          <label><input type="checkbox" checked={startMoving} onChange={(event) => setStartMoving(event.currentTarget.checked)} />
            {t('launch.startMoving')}</label>
          <label>{t('launch.lease')} <input type="number" required min="5" max="240" value={leaseMinutes}
            onChange={(event) => setLease(event.currentTarget.valueAsNumber)} /></label>
          <label>{t('launch.tick')} <input type="number" required min="50" max="1000" value={tickMs}
            onChange={(event) => setTickMs(event.currentTarget.valueAsNumber)} /></label>
          <label>{t('launch.seed')} <input type="number" required value={seed} onChange={(event) => setSeed(event.currentTarget.valueAsNumber)} /></label>
        </div>
      </details>
      </fieldset>
      <fieldset data-step="3" aria-label={guided ? t('launch.reviewStep') : undefined} tabIndex={guided ? -1 : undefined} hidden={guided && step !== 3}>
        {guided && <dl className="launch-review">
          <dt>{t('launch.map')}</dt><dd>{map ? liveMapLabel(t, map) : t('launch.customMap')}</dd>
          <dt>{t('launch.scenario')}</dt><dd>{selectedScenario && liveScenarioLabel(t, selectedScenario)}</dd>
          <dt>{t('launch.players')}</dt><dd>{number(players)}</dd>
        </dl>}
        <p>{t('launch.workload', { players: number(players), gateway: number(gatewayPlayers) })}</p>
        {guided && <p>{t('launch.resourceReview', { workers: number(workers), cells: number(workers), observers: number(observers) })}</p>}
      </fieldset>
      <div className="live-world-config-actions">
        {guided && step > 0 && <button type="button" disabled={busy} onClick={() => moveStep(step - 1)}>{t('common.back')}</button>}
        {guided && step < 3 ? <button className="primary" type="submit" disabled={!canConfigure}>{t('common.next')}</button>
          : <button className="primary" disabled={busy || controlBusy || !canConfigure} title={actionHint('session.live-world.start', keymap)}
            type="submit">{t(busy ? 'launch.launching' : 'launch.launch')}</button>}
        {guided && step === 3 && <button type="button" disabled={busy || !canConfigure}
          onClick={() => { if (form.current?.reportValidity()) saveConfiguration(configuredWorld()) }}>{t('launch.save')}</button>}
        {(!guided || step === 0 || step === 3) && <button type="button" disabled={busy || !canConfigure}
          onClick={() => exportConfiguration(configuredWorld())}>{t('launch.export')}</button>}
        {(!guided || step === 0) && <JSONFileInput label={t('launch.import')} disabled={busy || !directory} onFile={importConfiguration} />}
        {guided && cancel && <button type="button" disabled={busy} onClick={cancel}>{t('common.cancel')}</button>}
      </div>
    </form>}
  </section>
}
