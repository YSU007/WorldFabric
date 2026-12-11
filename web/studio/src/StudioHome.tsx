import { useState } from 'react'
import { ScenarioPurposeSelect } from './ScenarioPurposeSelect'
import { matchesScenarioPurpose, purposeMessages, type ScenarioPurpose } from './scenarioPurpose'
import { StudioError } from './i18n/StudioError'
import { liveMapLabel, liveScenarioDescription, liveScenarioLabel, readRecentConfigurations, type LiveWorldDirectory, type LiveWorldSession } from './LiveWorldLauncher'
import { elapsedTime, useI18n } from './i18n'
import { invokeAction } from './interaction'
import { workspaceHref, type RouteScope } from './workspaceRoutes'

const studioGuides = 'https://github.com/YSU007/WorldFabric/blob/main/docs/studio/'

export function StudioHome({ session, directory, scope, launcher, sandbox, canOpen, controlBusy, controlError }: {
  session?: LiveWorldSession | null; directory?: LiveWorldDirectory; scope: RouteScope; launcher: boolean; sandbox: boolean; canOpen: boolean
  controlBusy: boolean; controlError?: unknown
}) {
  const { t, locale, count } = useI18n()
  const running = session && !['stopped', 'failed'].includes(session.state)
  return <div className="workspace-content studio-home">
    <header className="home-intro"><h1>{t('home.title')}</h1><p>{t('home.subtitle')}</p></header>
    <section aria-labelledby="home-start">
      <h2 id="home-start">{t('home.quickStart')}</h2>
      <div className="home-tasks">
        {launcher && !running
          ? <a className="home-task home-task-primary" href={workspaceHref('world/launch')} aria-labelledby="home-task-launch" aria-describedby="home-task-launch-description"><b id="home-task-launch">{t('nav.launch')}</b><span id="home-task-launch-description">{t('home.launchDescription')}</span></a>
          : running && canOpen
            ? <a className="home-task home-task-primary" href={workspaceHref('world', scope)} aria-labelledby="home-task-open"><b id="home-task-open">{t('home.open')}</b><span>{session.config.name}</span></a>
            : <div className="home-task" aria-disabled="true"><b>{t('nav.launch')}</b><span>{t('home.managedOnly')}</span></div>}
        <a className="home-task" href={workspaceHref('administration', scope)} aria-labelledby="home-task-connect" aria-describedby="home-task-connect-description"><b id="home-task-connect">{t('home.connect')}</b><span id="home-task-connect-description">{t('home.connectDescription')}</span></a>
        {sandbox && <a className="home-task" href={workspaceHref('experiments/tests', scope)} aria-labelledby="home-task-regression" aria-describedby="home-task-regression-description"><b id="home-task-regression">{t('home.regression')}</b><span id="home-task-regression-description">{t('home.regressionDescription')}</span></a>}
      </div>
    </section>
    <section aria-labelledby="home-running">
      <h2 id="home-running">{t('home.running')}</h2>
      {Boolean(controlError) && <StudioError reason={controlError} />}
      {running ? <article className="home-session">
        <div>
          <strong>{session.config.name}</strong> <span className="home-session-state">{t(`world.state.${session.state}`)}</span>
          <p>{liveMapLabel(t, session.config.map)} · {liveScenarioLabel(t, { id: session.config.scenario, label: session.config.scenario })} · {t('home.runtimeMode')}</p>
          <p>{count('home.players', session.playersJoined)} · {count('home.workers', session.workersReady)}
            {session.startedAt && <> · {t('home.started', { elapsed: elapsedTime(locale, Date.now() - Date.parse(session.startedAt)) })}</>}</p>
        </div>
        <div className="home-session-actions">
          {canOpen && <a href={workspaceHref('world', scope)}>{t('home.open')}</a>}
          {launcher && <button type="button" disabled={controlBusy || session.state === 'stopping'}
            onClick={() => invokeAction('session.live-world.stop')}>{t('world.stop')}</button>}
        </div>
      </article> : canOpen && scope.worldId ? <article className="home-session">
        <div><strong>{scope.worldId}</strong><p>{t('home.attachedWorld')}</p></div>
        <a href={workspaceHref('world', scope)}>{t('home.open')}</a>
      </article> : <p className="home-empty">{t('home.none')}</p>}
    </section>
    <section aria-labelledby="home-recent">
      <h2 id="home-recent">{t('home.recent')}</h2>
      {session && !running ? <article className="home-session">
        <div><strong>{session.config.name}</strong> · {t(`world.state.${session.state}`)}<p>{liveMapLabel(t, session.config.map)}</p></div>
        <a href={workspaceHref('world/launch')}>{t('home.recentConfigs')}</a>
      </article> : launcher && !running && readRecentConfigurations().length > 0
        ? <a href={workspaceHref('world/launch')}>{t('home.recentConfigs')}</a>
        : <p className="home-empty">{t('home.noRecent')}</p>}
    </section>
    {directory && directory.presets.length > 0 && <section>
      <h2>{t('home.scenarios')}</h2>
      <ScenarioPresets directory={directory} />
    </section>}
    <section aria-labelledby="home-learning">
      <h2 id="home-learning">{t('home.learning')}</h2>
      <div className="home-links">
        {launcher && !running && <a href={workspaceHref('world/launch')}>{t('home.learnWorld')}</a>}
        {canOpen && <a href={workspaceHref('world', scope)}>{t('home.learnAoi')}</a>}
        {sandbox && <a href={workspaceHref('experiments', scope)}>{t('home.scenarios')}</a>}
        {sandbox && <a href={workspaceHref('experiments/tests', scope)}>{t('home.learnExperiments')}</a>}
        <a href={studioGuides + (locale === 'zh-CN' ? 'README.md' : 'README.en.md')} target="_blank" rel="noreferrer">{t('home.studioGuide')}</a>
        <a href={studioGuides + 'interactive-world-observation/interaction-system.md'} target="_blank" rel="noreferrer">{t('home.observationGuide')}</a>
      </div>
    </section>
  </div>
}

export function ScenarioPresets({ directory, purpose = 'all' }: { directory: LiveWorldDirectory; purpose?: ScenarioPurpose }) {
  const { t } = useI18n()
  return <div className="home-tasks">
    {directory.presets.filter(({ id }) => matchesScenarioPurpose(id, purpose)).map((preset) => <a className="home-task" key={preset.id}
      href={workspaceHref('world/launch') + '?' + new URLSearchParams({ scenario: preset.id })}>
      <b>{liveScenarioLabel(t, preset)}</b>
      <span>{liveScenarioDescription(t, preset.id)}</span>
    </a>)}
  </div>
}

const experimentLinks = {
  tests: ['all', 'regression', 'persistence'],
  load: ['all', 'performance'],
  chaos: ['all', 'chaos', 'persistence', 'authority'],
} as const satisfies Record<string, readonly ScenarioPurpose[]>

export function ManagedExperiments({ directory, scope }: { directory?: LiveWorldDirectory; scope: RouteScope }) {
  const { t } = useI18n()
  const [purpose, setPurpose] = useState<ScenarioPurpose>('all')
  const hasPresets = directory?.presets.some(({ id }) => matchesScenarioPurpose(id, purpose))
  return <section className="workspace-content">
    <h1>{t('nav.experiments')}</h1>
    <p>{t('home.sessionExperiment')}</p>
    <ScenarioPurposeSelect purposes={Object.keys(purposeMessages) as ScenarioPurpose[]} value={purpose} onChange={setPurpose} />
    <div className="home-links">
      {Object.entries(experimentLinks).filter(([, categories]: [string, readonly ScenarioPurpose[]]) => categories.includes(purpose))
        .map(([tool]) => {
          const page = tool as keyof typeof experimentLinks
          return <a key={page} href={workspaceHref(`experiments/${page}`, scope)}>{t(`nav.${page}`)}</a>
        })}
    </div>
    {directory && hasPresets && <section><h2>{t('home.scenarios')}</h2><ScenarioPresets directory={directory} purpose={purpose} /></section>}
  </section>
}
