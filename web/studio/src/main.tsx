import { moverMessages } from './i18n/recordingDetails'
import { useWorldPopulation } from './WorldPopulation'
import { recordReactCommit } from './renderMetrics'
import { localDetailWindow, preferInitialTiles, useSpatialObservation, useSpatialPresentation, viewportPopulationBound, type SpatialPresentation } from './spatialObservation'
import { actionHint, attachStudioInput, invokeAction, setStudioInputScope, useActionGroup, useKeymap } from './interaction'
import { StudioCommands, StudioDialog } from './StudioCommands'
import { LiveWorldLauncher, useLiveWorld, useLiveWorldControls, type LiveWorldSession } from './LiveWorldLauncher'
import { LiveWorldSummary } from './LiveWorldSummary'
import { LivePlayerAOI, useLivePlayerAOI } from './LivePlayerAOI'
import { lazy, Profiler, Suspense, useEffect, useLayoutEffect, useMemo, useRef, useState, type CSSProperties, type RefObject } from 'react'
import { createRoot } from 'react-dom/client'
import { useConnection, useViewportStream, type ConnectionIssue } from './connection'
import { EntityList, Explorer, LayerPanel, supportedLayers } from './Explorer'
import { Inspector } from './Inspector'
import { Playground, useScenarioObservation } from './Playground'
import { APIError, connectionsSchema, detailSchema, standardViewportEntities, isPermissionDenied, request, scope } from './protocol'
import type { Connected, ManagementConnections, Space, ViewportMode } from './protocol'
import { resetWorld, selectEntity, useWorld } from './store'
import { Replay } from './Replay'
import { clearRecordingOutside } from './recording'
import { TestLab } from './TestLab'
import { Timeline, type EventFocus, type EventGenerations } from './Timeline'
import { TraceExplorer, type TraceSearch } from './TraceExplorer'
import { ClusterExplorer } from './ClusterExplorer'
import { ChaosLab, LiveWorldRecovery } from './ChaosLab'
import { LiveWorldLoad, LoadLab } from './LoadLab'
import { MeshLoadLab } from './MeshLoadLab'
import { Administration } from './Administration'
import { ManagedExperiments, StudioHome } from './StudioHome'
import { LocaleSelect, StudioSettings, WorkspaceBreadcrumb, WorkspaceShell } from './WorkspaceShell'
import { aroundSpan, navigateWorkspace, pageInfo, panelPage, useWorkspaceRoute, workspaceHref, type Page, type Panel, type RouteScope, type WorkspaceSelection } from './workspaceRoutes'
import { forgetWorldView, recalledWorldView, rememberWorldView, restoreWorldSelection, validateWorkspaceScope, worldViewScope } from './workspaceContext'
import { initializeLanguage, useI18n } from './i18n'
import './styles.css'

const Diagnostics = lazy(() => import('./Diagnostics'))
const emptyTrace: TraceSearch = { by: 'trace', id: '' }

function Studio() {
  const route = useWorkspaceRoute()
  const { page, scope: requestedScope } = route
  const { t, locale } = useI18n()
  useEffect(() => {
    document.title = `${t(pageInfo[page].label)} · WorldFabric Studio`
  }, [page, locale])
  useEffect(() => {
    const abort = new AbortController()
    attachStudioInput(document, abort.signal)
    return () => abort.abort()
  }, [])
  const target = requestedScope.connectionId ?? ''
  const eventGenerations = useRef<EventGenerations>(undefined)
  const { connection, issue, refresh } = useConnection(target)
  const [liveControls, setLiveControls] = useState(false)
  const live = useLiveWorld(connection?.liveWorld === true)
  const liveSession = live.directory?.session
  const liveCommands = useLiveWorldControls(Boolean(connection?.liveWorld && page !== 'recordings'), liveSession, refresh)
  const [worldDock, setWorldDock] = useState<Panel>('events')
  const pagePanel = pageInfo[page].panel
  const panel = pagePanel ?? worldDock
  const [sources, setSources] = useState<ManagementConnections>([])
  const [sourcesError, setSourcesError] = useState('')
  const [sourcesLoading, setSourcesLoading] = useState(true)
  const [directoryAttempt, setDirectoryAttempt] = useState(0)
  const [visitedStandaloneTests, setVisitedStandaloneTests] = useState(false)
  const production = connection?.studioMode === 'production' || sources.length > 0
  const matched = connection?.apiVersion && (!target || connection.connectionId === target) ? connection : undefined
  const confirmedSpace = matched ? validateWorkspaceScope(matched, requestedScope) : undefined
  const rejectedScope = Boolean(matched && !confirmedSpace)
  const active = rejectedScope ? undefined : matched
  const space = confirmedSpace
  const currentScope: RouteScope = {
    connectionId: active?.connectionId ?? requestedScope.connectionId,
    worldId: active?.worldId ?? requestedScope.worldId,
    spaceId: space?.id ?? requestedScope.spaceId,
    sessionId: active?.liveSession ?? requestedScope.sessionId,
  }
  const key = active && space ? scope(active, space).toString() : ''
  const scopeDenied = issue?.status === 'permission denied' || issue?.status === 'unsupported'
  const logicalLive = active?.liveSession && space ? JSON.stringify([active.liveSession, active.worldId, space.id]) : ''
  const identity = active && space ? worldViewScope(active, space) : ''
  const activeContext = useRef({ active, space, linkedEntity: route.selection.entity })
  activeContext.current = { active, space, linkedEntity: route.selection.entity }
  const earlierLive = useRef('')
  const earlierIdentity = useRef('')
  useLayoutEffect(() => {
    const state = useWorld.getState()
    const keepNavigation = !scopeDenied && Boolean(logicalLive) && earlierLive.current === logicalLive
    if (!scopeDenied && earlierIdentity.current && earlierIdentity.current !== identity) {
      rememberWorldView(earlierIdentity.current)
    }
    const retained = !keepNavigation && identity && !scopeDenied ? recalledWorldView(identity) : undefined
    const { active: connection, space: worldSpace, linkedEntity } = activeContext.current
    const controller = new AbortController()
    resetWorld(connection?.instanceId ?? '', keepNavigation ? {
      selected: state.selected, selection: state.selection, follow: state.follow, playerOnly: state.playerOnly, viewCamera: state.viewCamera,
    } : undefined)
    if (!keepNavigation && retained?.viewCamera?.topologyVersion === worldSpace?.topologyVersion && retained?.viewCamera) {
      useWorld.setState({ viewCamera: retained.viewCamera })
    }
    if (!linkedEntity && retained && connection && worldSpace) void restoreWorldSelection(connection, worldSpace, retained, controller.signal)
    earlierLive.current = scopeDenied ? '' : logicalLive
    earlierIdentity.current = scopeDenied ? '' : identity
    if (scopeDenied || rejectedScope) eventGenerations.current = undefined
    if (scopeDenied) forgetWorldView()
    return () => controller.abort()
  }, [key, active?.instanceId, scopeDenied, logicalLive, identity, rejectedScope])
  useEffect(() => {
    if (!identity) return
    const controller = new AbortController()
    window.addEventListener('pagehide', () => rememberWorldView(identity), { signal: controller.signal })
    return () => controller.abort()
  }, [identity])
  useLayoutEffect(() => {
    setStudioInputScope(page === 'recordings' ? 'replay' :
      page === 'world' ? panel === 'replay' ? 'world-replay' : 'world' : 'workspace')
  }, [page, panel])
  useEffect(() => {
    if (production) clearRecordingOutside(key || undefined)
  }, [key, production])
  useEffect(() => {
    const abort = new AbortController()
    void request('/connections', connectionsSchema, { signal: abort.signal }).then(
      (rows) => { if (!abort.signal.aborted) setSources(rows) },
      (failure: unknown) => {
        if (abort.signal.aborted) return
        if (isPermissionDenied(failure) || failure instanceof APIError && failure.code === 'unsupported') setSources([])
        setSourcesError(failure instanceof Error ? failure.message : 'Connection list unavailable.')
      },
    ).finally(() => { if (!abort.signal.aborted) setSourcesLoading(false) })
    return () => abort.abort()
  }, [directoryAttempt])
  function retryDirectory() {
    setSourcesError('')
    setSourcesLoading(true)
    setDirectoryAttempt((attempt) => attempt + 1)
  }
  function selectConnection(id: string, spaceId?: string, destination = page) {
    eventGenerations.current = undefined
    setWorldDock('events')
    navigateWorkspace(destination, { connectionId: id, spaceId })
  }
  function selectWorldSpace(id: string, source?: string) {
    if (source && source !== active?.connectionId) selectConnection(source, id, 'world')
    else navigateWorkspace(page, { ...currentScope, spaceId: id })
  }
  function setPanel(next: Panel) {
    if (page === 'world') setWorldDock(next)
    else navigateWorkspace(panelPage[next], currentScope)
  }
  function openWorld(entity?: string) {
    navigateWorkspace('world', currentScope, false, entity ? { entity } : undefined)
  }
  const canLaunch = !production && connection?.liveWorld === true
  const sandbox = !production && connection?.studioMode === 'sandbox'
  function enabled(candidate: Page) {
    switch (candidate) {
      case 'world/launch': return canLaunch
      case 'infrastructure': return Boolean(active && (!production || active.queries.includes('cluster-topology')))
      case 'diagnostics/metrics': return Boolean(active?.diagnostics.length)
      case 'diagnostics/trace': return Boolean(active?.queries.includes('trace-query'))
      case 'experiments': case 'experiments/tests': case 'experiments/load': case 'experiments/large-world': return sandbox
      case 'experiments/chaos': return sandbox && Boolean(active?.liveSession || connection?.experiments?.length)
      case 'experiments/recovery': return sandbox && !active?.liveSession && Boolean(connection?.experiments?.includes('worker-crash-recovery'))
      case 'administration/operations': return production && Boolean(active)
      case 'diagnostics/events': return Boolean(active)
      case 'recordings': return sandbox || Boolean(active)
      default: return true
    }
  }
  useActionGroup({ handlers: {
    'session.live-world.open': {
      run: () => active || !canLaunch ? setLiveControls(true) : navigateWorkspace('world/launch'),
      unavailable: () => page !== 'recordings' && !production && connection?.studioMode === 'sandbox'
        ? undefined : t('availability.isolatedSandbox'),
    },
  } })
  const keymap = useKeymap()
  const launcher = <LiveWorldLauncher key={page === 'world/launch' ? route.scenario ?? 'guided' : 'quick'}
    guided={page === 'world/launch'} initialScenario={route.scenario}
    cancel={() => navigateWorkspace('home', currentScope)} openWorld={page === 'world/launch' && active ? openWorld : undefined}
    directory={live.directory} error={liveCommands.error || live.error} controlBusy={liveCommands.busy}
    onStart={(session) => {
      if (live.directory) live.setDirectory({ ...live.directory, session })
      setLiveControls(false)
      setWorldDock('events')
      navigateWorkspace('world', {}, true)
    }}
    onConnectionChange={refresh} />
  const unavailableTitle = issue?.status === 'permission denied' ? t('shell.permissionDenied') :
    issue?.status === 'unsupported' ? t('shell.unsupported') :
    !connection && !issue ? t('shell.connecting') : t('shell.noActiveWorld')
  const managedExperiments = page === 'experiments' && Boolean(active?.liveSession)
  const showWorkspace = page === 'world' || Boolean(pagePanel && enabled(page) && !managedExperiments)
  const standaloneTestsAllowed = !active && !rejectedScope && sandbox
  const showStandaloneTests = standaloneTestsAllowed && page === 'experiments/tests'
  useEffect(() => {
    if (!standaloneTestsAllowed) setVisitedStandaloneTests(false)
    else if (showStandaloneTests) setVisitedStandaloneTests(true)
  }, [showStandaloneTests, standaloneTestsAllowed])
  const unavailable = <section className="workspace-content unavailable-workspace">
    <h1>{pagePanel && !rejectedScope ? t(pageInfo[page].label) : unavailableTitle}</h1>
    {issue && <p className="warning" role="alert">{issue.message}</p>}
    {rejectedScope && <p role="alert">{t('errors.missing')}</p>}
    {pagePanel && <p>{t('shell.noCapability')}</p>}
    {!production && connection?.studioMode !== 'sandbox' && <p>{t('shell.noRuntime')}</p>}
    {rejectedScope
      ? <a href={workspaceHref('world', { connectionId: target })}>{t('home.open')}</a>
      : <button type="button" onClick={refresh}>{t('shell.refresh')}</button>}
  </section>
  const offlineTool = !active && !rejectedScope && sandbox && (() => {
    switch (page) {
      case 'experiments': return <Playground library mode="sandbox" onChange={() => { refresh(); navigateWorkspace('world') }} />
      case 'recordings': return <Replay library />
      case 'experiments/load': return <><LoadLab />{connection?.meshLoad && <MeshLoadLab />}</>
      case 'experiments/large-world': return <><LoadLab largeWorld />{connection?.meshLoad && <MeshLoadLab />}</>
      case 'experiments/chaos': case 'experiments/recovery': return connection?.experiments?.length ?
        <ChaosLab experiments={connection.experiments} initialExperiment={page === 'experiments/recovery' ? 'worker-crash-recovery' : undefined} /> : null
      case 'world': return canLaunch ? null : <>
        {unavailable}<Playground mode="sandbox" onChange={refresh} />
        {Boolean(connection?.experiments?.length) && <ChaosLab experiments={connection!.experiments!} />}
        {connection?.meshLoad && <MeshLoadLab />}
      </>
      default: return null
    }
  })()
  const showLauncher = page === 'world/launch' || page === 'world' && !active && canLaunch && !rejectedScope
  const showUnavailable = !showLauncher && !offlineTool && !managedExperiments && !showStandaloneTests &&
    (page === 'world' && !active || Boolean(pagePanel && (!active || !showWorkspace)))

  return <div className="studio">
    <TopBar active={active} space={space} page={page} mode={production ? 'production' : connection?.studioMode} issue={issue}
      sources={sources} sourcesError={sourcesError} sourcesLoading={production && sourcesLoading}
      retryDirectory={retryDirectory} target={target || active?.connectionId || sources[0]?.id || ''}
      selectConnection={(id) => selectConnection(id)} selectSpace={selectWorldSpace}
      liveWorld={connection?.liveWorld} liveState={liveSession?.state} openLiveTitle={actionHint('session.live-world.open', keymap)} />
    <WorkspaceShell page={page} scope={currentScope} enabled={enabled} />
    <main className="shell-main">
      {active && space && <div className="runtime-workspace" data-visible={showWorkspace} inert={!showWorkspace}>
        <Workspace key={logicalLive || key} connection={active} space={space} onSpace={selectWorldSpace}
          page={page} panel={panel} setPanel={setPanel} openWorld={openWorld} links={route.selection}
          openTool={(tool, selection) => navigateWorkspace(panelPage[tool], currentScope, false, selection)}
          refresh={refresh} eventGenerations={eventGenerations}
          liveSession={liveSession && active.liveSession === liveSession.id ? liveSession : undefined} />
      </div>}
      {page === 'home' && <div className="workspace-surface"><StudioHome session={liveSession} directory={live.directory} scope={currentScope}
        launcher={canLaunch} sandbox={sandbox} canOpen={Boolean(active && space)}
        controlBusy={liveCommands.busy} controlError={liveCommands.error} /></div>}
      {page === 'settings' && <div className="workspace-surface"><StudioSettings /></div>}
      {page === 'administration' && <div className="workspace-surface"><section className="workspace-content">
        <h1>{t('nav.connections')}</h1>
        <p>{t('settings.connectionHint')}</p>
        {sources.length ? <ul className="connection-directory" aria-label={t('nav.connections')}>{sources.map((source) => <li key={source.id}>
          <b>{source.label}</b>
          <button type="button" aria-pressed={source.id === active?.connectionId}
            onClick={() => selectConnection(source.id, undefined, 'administration')}>{t('admin.selectConnection')}</button>
        </li>)}</ul> : <p>{t('home.noConnections')}</p>}
        {active && space && <section className="connection-target" aria-label={t('admin.currentTarget')}>
          <h2>{t('admin.currentTarget')}</h2>
          <dl className="admin-scope">
            <div><dt>{t('shell.instance')}</dt><dd>{active.instanceId}</dd></div>
            <div><dt>{t('shell.world')}</dt><dd>{active.worldId}</dd></div>
            <div><dt>{t('shell.space')}</dt><dd>{space.id}</dd></div>
          </dl>
          <div className="home-links">
            <a href={workspaceHref('world', currentScope)}>{t('home.open')}</a>
            {production && <a href={workspaceHref('administration/operations', currentScope)}>{t('nav.operations')}</a>}
          </div>
        </section>}
      </section></div>}
      {showLauncher && <div className="workspace-surface live-world-entry">{canLaunch ? launcher : unavailable}</div>}
      {standaloneTestsAllowed && (visitedStandaloneTests || showStandaloneTests) &&
        <div className="workspace-surface standalone-experiment" hidden={!showStandaloneTests} inert={!showStandaloneTests}><TestLab /></div>}
      {offlineTool && <div className="workspace-surface standalone-experiment">{offlineTool}</div>}
      {managedExperiments && <div className="workspace-surface"><ManagedExperiments directory={live.directory} scope={currentScope} /></div>}
      {showUnavailable && <div className="workspace-surface">{unavailable}</div>}
      {liveControls && sandbox && (!connection?.liveWorld || active) &&
        <StudioDialog title={t('world.launcher')} close={() => setLiveControls(false)}>
          {canLaunch ? launcher : <div><p>{t('shell.noBinaries')} {t('shell.installBinaries')}</p><pre><code>make studio</code></pre></div>}
        </StudioDialog>}
    </main>
  </div>
}

function TopBar({ active, space, page, mode, issue, sources, sourcesError, sourcesLoading, retryDirectory, target, selectConnection, selectSpace, liveWorld, liveState, openLiveTitle }: {
  active?: Connected; space?: Space; page: Page; mode?: string; issue?: ConnectionIssue; sources: ManagementConnections; sourcesError: string;
  sourcesLoading: boolean; retryDirectory: () => void; target: string; selectConnection: (id: string) => void; selectSpace: (id: string) => void
  liveWorld?: boolean; liveState?: string; openLiveTitle: string
}) {
  const status = useWorld((s) => s.spatialStatus ?? s.status)
  const playerAOI = useWorld((s) => s.playerOnly ? s.playerView ? 'live' : 'waiting' : '')
  const partial = useWorld((s) => s.spatialStatus === 'live' && s.spatialTiles?.coverage === 'partial' &&
    s.spatialTiles.instanceId === active?.instanceId && s.spatialTiles.spaceId === space?.id)
  const { t } = useI18n()
  const label = issue?.status === 'permission denied' ? t('shell.permissionDenied') :
    issue?.status === 'unsupported' ? t('shell.unsupported') : issue?.status === 'error' ? t('shell.connectionError') :
    issue && !partial ? t('shell.disconnected') : !active ? t('shell.waiting') : active.liveSession && playerAOI ?
      t(playerAOI === 'live' ? 'shell.playerAOILive' : 'shell.waitingPlayerAOI') : partial ? t('shell.partial') : status === 'live' ? t('shell.live') :
    status === 'stale' ? t('shell.stale') : status === 'error' ? t('shell.streamError') : status === 'connecting' ? t('shell.connecting') :
    status === 'reconnecting' ? t('shell.reconnecting') : status === 'permission denied' ? t('shell.permissionDenied') :
    status === 'unsupported' ? t('shell.unsupported') : t('shell.disconnected')
  return <header className="topbar">
    <div className="brand"><div className="brand-mark" aria-hidden="true"><i /><i /><i /><i /></div>
      <h1>WorldFabric <span>Studio</span></h1></div>
    <WorkspaceBreadcrumb page={page} />
    <div className="context">
      {!!sources.length && <select aria-label={t('shell.managementConnection')} value={target}
        onChange={(event) => selectConnection(event.currentTarget.value)}>
        {sources.map((source) => <option key={source.id} value={source.id}>{source.label}</option>)}
      </select>}
      {sourcesLoading && <span role="status">{t('shell.loadingConnections')}</span>}
      {sourcesError && <>
        <span className="warning" role="alert">{sourcesError}</span>
        <button onClick={retryDirectory}>{t('shell.retryConnections')}</button>
      </>}
      <span className="context-label">{t('shell.world')}</span><b title={active?.worldId}>{active?.worldId ?? '—'}</b>
      <span className="context-label">{t('shell.space')}</span>
      {active ? <select aria-label={t('shell.activeSpace')} value={space?.id} onChange={(e) => selectSpace(e.currentTarget.value)}>
        {active.spaces.map((candidate) => <option key={candidate.id}>{candidate.id}</option>)}
      </select> : <b>—</b>}
      {active && <span className="context-identity" title={active.instanceId}><span className="context-label">{t('shell.instance')}</span> <b>{active.instanceId}</b></span>}
      {active?.liveSession && <span className="context-identity" title={active.liveSession}><span className="context-label">{t('shell.session')}</span> <b>{active.liveSession}</b></span>}
      <span className="mode">{t(mode === 'production' ? 'shell.production' : mode === 'sandbox' ? 'shell.sandbox' : mode === 'attached' ? 'shell.attached' : 'shell.development')}</span>
    </div>
    {page !== 'recordings' && mode === 'sandbox' && (!liveWorld || active) && <button type="button" title={openLiveTitle} onClick={() => invokeAction('session.live-world.open')}>
      {t(liveWorld ? liveState === 'running' ? 'shell.liveWorldRunning' : 'shell.liveWorld' : 'shell.liveWorldSetup')}
    </button>}
    <LocaleSelect />
    <StudioCommands />
    <div className="connection-status" role="status" title={issue?.message}><i className={partial ? 'dot partial' : (status === 'live' || active?.liveSession && playerAOI === 'live') && !issue ? 'dot live' : 'dot'} />{label}</div>
  </header>
}

function ResizePanel({ name, controlled, orientation, value, min, max, step, onChange, pixelsPerUnit = 1 }: {
  name: string; controlled: string; orientation: 'horizontal' | 'vertical'
  value: number; min: number; max: number; step: number; onChange: (value: number) => void
  pixelsPerUnit?: number | (() => number)
}) {
  const drag = useRef<{ position: number; value: number; scale: number }>(undefined)
  const horizontal = orientation === 'horizontal'
  function setSize(size: number) {
    onChange(Math.max(min, Math.min(max, Math.round(size))))
  }
  return <div className={`resize-handle resize-${orientation}`} role="separator"
    aria-label={name} aria-orientation={orientation} aria-controls={controlled}
    aria-valuemin={min} aria-valuemax={max} aria-valuenow={value} tabIndex={0}
    onKeyDown={(event) => {
      switch (event.key) {
        case horizontal ? 'ArrowUp' : 'ArrowLeft': setSize(value + step); break
        case horizontal ? 'ArrowDown' : 'ArrowRight': setSize(value - step); break
        case 'Home': setSize(min); break
        case 'End': setSize(max); break
        default: return
      }
      event.preventDefault()
    }}
    onPointerDown={(event) => {
      if (event.button !== 0 || !event.isPrimary) return
      const scale = typeof pixelsPerUnit === 'function' ? pixelsPerUnit() : pixelsPerUnit
      if (scale <= 0) return
      drag.current = { position: horizontal ? event.clientY : event.clientX, value, scale }
      event.currentTarget.setPointerCapture(event.pointerId)
    }}
    onPointerMove={(event) => {
      if (!drag.current || !event.currentTarget.hasPointerCapture(event.pointerId)) return
      const position = horizontal ? event.clientY : event.clientX
      setSize(drag.current.value + (drag.current.position - position) / drag.current.scale)
    }}
    onLostPointerCapture={() => { drag.current = undefined }} />
}

function Workspace({ connection, space, onSpace, page, panel, setPanel, openWorld, openTool, links, refresh, eventGenerations, liveSession }: {
  connection: Connected; space: Space; onSpace: (id: string, source?: string) => void; page: Page
  panel: Panel; setPanel: (value: Panel) => void; openWorld: (entity?: string) => void; openTool: (panel: Panel, selection?: WorkspaceSelection) => void; links: WorkspaceSelection; refresh: () => void
  eventGenerations: RefObject<EventGenerations | undefined>; liveSession?: LiveWorldSession
}) {
  const { t } = useI18n()
  const worldVisible = page === 'world'
  const standalone = Boolean(pageInfo[page].panel)
  const [layersVisible, showLayers] = useState(true)
  const [inspectorVisible, showInspector] = useState(true)
  const [kind, setKind] = useState('')
  const [cell, setCell] = useState('')
  const [worker, setWorker] = useState('')
  const [requestedAuthority, setAuthority] = useState('')
  const [requestedMovers, setMovers] = useState(false)
  const [viewportMode, setViewportMode] = useState<ViewportMode>('standard')
  const [lodPreference, setAutoLOD] = useState<boolean>()
  const autoLOD = lodPreference ?? (Boolean(connection.liveSession) || preferInitialTiles(space))
  const [showLocalDetail, setLocalDetail] = useState(false)
  const workspace = useRef<HTMLDivElement>(null)
  const statusCursor = useRef<HTMLSpanElement>(null)
  const [inspectorWidth, setInspectorWidth] = useState(300)
  const [dockShare, setDockShare] = useState(25)
  const [localTrace, setTrace] = useState<TraceSearch>({ by: 'trace', id: '' })
  const [localEvents, setEventFocus] = useState<EventFocus>({ value: '', field: '' })
  const [localProfilerWorker, setProfilerWorker] = useState('')
  const [localTopologyNode, setTopologyNode] = useState('')
  const [requestedRegion, setRequestedRegion] = useState<{ bounds: Space['bounds'] }>()
  const [entityLinkFailure, setEntityLinkFailure] = useState<unknown>()
  const entityQuery = scope(connection, space).toString()
  const entityId = links.entity
  const instanceId = connection.instanceId
  const entitySpace = space.id
  useEffect(() => {
    setEntityLinkFailure(undefined)
    if (!entityId) return
    const controller = new AbortController()
    const earlierSelection = useWorld.getState().selected
    const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(3000)])
    void request('/entity/' + entityId + '?' + entityQuery, detailSchema, { signal }).then((detail) => {
      const current = useWorld.getState()
      if (controller.signal.aborted || current.instanceId !== instanceId || (current.spaceId && current.spaceId !== entitySpace) ||
        current.selected !== earlierSelection) return
      if (detail.id !== entityId) throw new APIError('invalid_response', 'Inspection returned a different Entity ID.')
      if (current.selected !== entityId) useWorld.setState({ playerOnly: false, follow: false })
      selectEntity(entityId)
      useWorld.setState({ detail, detailLive: true })
    }).catch((failure: unknown) => {
      if (!controller.signal.aborted) setEntityLinkFailure(failure)
    })
    return () => controller.abort()
  }, [entityId, entityQuery, entitySpace, instanceId])
  const trace = links.trace ? {
    ...links.trace, observer: localTrace.id === links.trace.id && localTrace.by === links.trace.by ? localTrace.observer : undefined,
  } : localTrace
  const eventFocus = useMemo<EventFocus>(() => links.event ?? localEvents,
    [links.event?.field, links.event?.value, localEvents])
  const profilerWorker = page === 'diagnostics/metrics' ? links.worker ?? '' : localProfilerWorker
  const topologyNode = page === 'infrastructure' ? links.worker ?? '' : localTopologyNode
  const canInspectTopology = connection.studioMode !== 'production' || connection.queries.includes('cluster-topology')
  const canTrace = connection.queries.includes('trace-query')
  const traceInitial: TraceSearch = trace ?? emptyTrace
  const canReadTopology = connection.queries.includes('cluster-topology')
  const hasEntities = space.layers.includes('entities')
  const canExpandViewport = hasEntities && connection.queries.includes('expanded-viewport')
  const canUseWideViewport = hasEntities && connection.queries.includes('wide-viewport')
  const availableViewportMode = (viewportMode === 'wide' && canUseWideViewport) ||
    (viewportMode === 'expanded' && canExpandViewport) ? viewportMode : 'standard'
  function inspectTrace(by: TraceSearch['by'], id: string, observer?: TraceSearch['observer']) {
    setTrace({ by, id, observer })
    if (page === 'world' && !playerOnly) setPanel('trace')
    else openTool('trace', { trace: { by, id } })
  }
  function showEvents(value = '', field: EventFocus['field'] = '', source?: EventFocus['source']) {
    setEventFocus({ value, field, source })
    if (page === 'world' && !playerOnly) setPanel('events')
    else openTool('events', { event: { value, field } })
  }
  function showNode(id: string) {
    setTopologyNode(id)
    if (page === 'world' && !playerOnly) setPanel('topology')
    else openTool('topology', { worker: id })
  }
  const playerOnly = useWorld((s) => s.playerOnly)
  const liveAOIObservation = useLivePlayerAOI(connection, space)
  const selectedPlayer = useWorld((state) => state.detail?.kind === 'player' ? state.selected : null)
  const selectedPanel = worldVisible && playerOnly && panel !== 'playground' ? 'playground' : panel
  const [hasOpenedReplay, setOpenedReplay] = useState(selectedPanel === 'replay')
  useEffect(() => { if (selectedPanel === 'replay') setOpenedReplay(true) }, [selectedPanel])
  const [hasOpenedTests, setOpenedTests] = useState(selectedPanel === 'tests')
  useEffect(() => { if (selectedPanel === 'tests') setOpenedTests(true) }, [selectedPanel])
  const [worldPopulationRequested, requestWorldPopulation] = useState(false)
  const worldPopulation = useWorldPopulation(connection, space, (worldPopulationRequested || Boolean(connection.liveSession)) && !playerOnly)
  const worldSpaces = connection.worldSpaceSources?.length ?? connection.spaces.length
  const observationMeter = useMemo(() => {
    let bytes = 0
    let draws = 0
    return {
      add: (receivedBytes: number) => { bytes += receivedBytes },
      draw: () => { draws++ },
      read: () => ({ bytes, draws }),
    }
  }, [connection.connectionId, connection.instanceId, connection.worldId, space.id, playerOnly])
  const committedTiles = !worker && connection.queries.includes('committed-spatial-tiles')
  const tileWorker = committedTiles ? undefined : worker || connection.workerId
  const supportsAutoLOD = !!space.spatialTileDepth && (committedTiles || (tileWorker
    ? connection.queries.includes('worker-spatial-tiles')
    : connection.queries.includes('spatial-tiles')))
  const layers = supportedLayers(connection, space, supportsAutoLOD)
  const tileKinds = committedTiles
    ? connection.queries.includes('committed-spatial-tile-kinds') ? space.committedSpatialTileKinds : undefined
    : !tileWorker && connection.queries.includes('spatial-tile-kinds') ? space.spatialTileKinds : undefined
  const indexedKind = Boolean(kind && tileKinds?.includes(kind))
  const canFilterAuthority = supportsAutoLOD && committedTiles && !playerOnly && !kind && !cell &&
    connection.queries.includes('committed-authority-spatial-tiles')
  const authority = canFilterAuthority && autoLOD ? requestedAuthority : ''
  useEffect(() => {
    if (!canFilterAuthority || !autoLOD) setAuthority('')
  }, [canFilterAuthority, autoLOD])
  const moverPopulation = committedTiles
    ? connection.queries.includes('committed-spatial-tile-plan-movers') ? 'committed-position-movers'
      : connection.queries.includes('committed-spatial-tile-movers') ? 'committed-movers' : undefined
    : space.spatialTileMovers && connection.queries.includes('spatial-tile-movers') ? 'scheduled-movers'
      : space.spatialTilePlanMovers && connection.queries.includes('spatial-tile-plan-movers') ? 'scheduled-position-movers' : undefined
  const canFilterMovers = supportsAutoLOD && autoLOD && Boolean(moverPopulation) && !playerOnly && !kind && !cell && !authority
  const movers = Boolean(canFilterMovers && requestedMovers)
  useEffect(() => {
    if (!canFilterMovers) setMovers(false)
  }, [canFilterMovers])
  const observation = useSpatialObservation(connection, space, supportsAutoLOD && autoLOD && !playerOnly && (!kind || indexedKind) && !cell,
    availableViewportMode, observationMeter.add, tileWorker, committedTiles, kind, authority, movers ? moverPopulation : undefined)
  const mixed = !authority && !movers && showLocalDetail && observation.aggregate
  const localBounds = useMemo(() => localDetailWindow(observation.viewport ?? space.bounds, space.bounds, space.chunkSize),
    [observation.viewport, space.bounds, space.chunkSize])
  const population = mixed && localBounds && observation.page ? viewportPopulationBound(observation.page, localBounds) : undefined
  const admitted = population !== undefined && population <= BigInt(standardViewportEntities)
  const { ready: detailReady, ...viewportStream } = useViewportStream(connection, space, kind, cell, worker,
    !playerOnly && (!observation.aggregate || admitted), availableViewportMode, admitted ? localBounds : undefined, observationMeter.add)
  const detailStatus = useWorld((state) => state.status)
  const localState: SpatialPresentation['localDetail'] = !mixed ? undefined : !observation.page ? 'loading' :
    !admitted ? 'limited' : detailStatus === 'permission denied' ? 'permission denied' :
    detailReady && detailStatus === 'live' ? 'live' : detailStatus === 'reconnecting' || detailStatus === 'error' ? 'disconnected' : 'loading'
  const spatial = useSpatialPresentation(observation, detailReady, detailReady && detailStatus === 'live', localBounds, localState)
  const pauseScenarioObservation = useScenarioObservation(connection.scenario)
  const keymap = useKeymap()
  const restricted = t('shell.leavePlayerView')
  const sandboxOnly = t('availability.sandbox')
  useActionGroup({ handlers: {
    'layer.spatial.movers.toggle': { run: () => setMovers((active) => !active),
      unavailable: () => canFilterMovers ? undefined : t('availability.moverIndex') },
    'layer.spatial.detail.toggle': { run: () => setLocalDetail((enabled) => !enabled),
      unavailable: () => playerOnly ? restricted : authority || movers ? t('availability.clearAggregate') :
        !observation.aggregate ? t('availability.activeAggregate') : undefined },
    'workspace.events.open': { run: () => showEvents(), unavailable: () => playerOnly ? restricted : undefined },
    'workspace.trace.open': { run: () => setPanel('trace'), unavailable: () => playerOnly ? restricted : !canTrace ? t('availability.traceRetention') : undefined },
    'workspace.playground.open': { run: () => setPanel('playground'),
      unavailable: () => connection.studioMode !== 'sandbox' || connection.liveSession ? sandboxOnly : undefined },
    'workspace.diagnostics.open': { run: () => { setProfilerWorker(''); setPanel('diagnostics') },
      unavailable: () => playerOnly ? restricted : !connection.diagnostics.length ? t('availability.diagnostics') : undefined },
    'workspace.topology.open': { run: () => showNode(''), unavailable: () => playerOnly ? restricted : !canInspectTopology ? t('availability.topology') : undefined },
    'workspace.tests.open': { run: () => setPanel('tests'), unavailable: () => playerOnly ? restricted : connection.studioMode !== 'sandbox' ? sandboxOnly : undefined },
    'workspace.load.open': { run: () => { if (selectedPanel !== 'large-world') setPanel('load') },
      unavailable: () => playerOnly ? restricted : connection.studioMode !== 'sandbox' ? sandboxOnly : undefined },
    'workspace.chaos.open': { run: () => { if (selectedPanel !== 'worker-recovery') setPanel('chaos') },
      unavailable: () => playerOnly ? restricted : !connection.liveSession && !connection.experiments?.length ? t('availability.experiments') : undefined },
    'workspace.replay.open': { run: () => setPanel('replay'), unavailable: () => playerOnly ? restricted : undefined },
    'workspace.administration.open': { run: () => setPanel('administration'),
      unavailable: () => playerOnly ? restricted : connection.studioMode !== 'production' ? t('availability.production') : undefined },
  } })
  return <>
    <div className="workspace" ref={workspace} data-standalone={standalone}
      data-layers={layersVisible} data-inspector={inspectorVisible} style={{
      '--inspector-width': `${inspectorWidth}px`, '--dock-share': dockShare / 100,
    } as CSSProperties}>
      <aside className="sidebar" aria-label={t('nav.layers')} inert={standalone || !layersVisible}>
        {!playerOnly && connection.liveSession && <LiveWorldSummary connection={connection} space={space} session={liveSession}
          overview={worldPopulation.overview} stale={Boolean(worldPopulation.failure)} />}
        {!playerOnly && <LayerPanel layers={layers} />}
        {!spatial.aggregate && <EntityList playerOnly={playerOnly} wide={availableViewportMode === 'wide'} />}
      </aside>
      <Explorer visible={worldVisible} requestedRegion={requestedRegion} statusCursor={statusCursor} recordMapDraw={observationMeter.draw} worldPopulation={worldPopulation} requestWorldPopulation={requestWorldPopulation} connection={connection} space={space} onSpace={onSpace} kind={kind} tileKinds={tileKinds} indexedKind={indexedKind} cell={cell} onKind={setKind} onCell={setCell}
        viewportMode={availableViewportMode} onViewportMode={setViewportMode} canExpand={canExpandViewport} canUseWide={canUseWideViewport}
        supportsAutoLOD={supportsAutoLOD} autoLOD={autoLOD} onAutoLOD={setAutoLOD} spatial={spatial} localDetail={showLocalDetail}
        canFilterMovers={Boolean(canFilterMovers)} movers={movers} authority={authority} onAuthority={canFilterAuthority ? setAuthority : undefined} />
      <div className="inspector-wrap" inert={standalone || !inspectorVisible}>
        <ResizePanel name={t('nav.resizeInspector')} controlled="workspace-inspector" orientation="vertical"
          value={inspectorWidth} min={220} max={500} step={20} onChange={setInspectorWidth} />
        <div id="workspace-inspector" className="inspector-content">
          <Inspector connection={connection} space={space} entityLinkFailure={entityLinkFailure} allowObserverEditing={selectedPanel !== 'replay'} onEvents={(id) => showEvents(id, 'entityId')} onObserverEvents={(id, source) => showEvents(id, 'observerId', source)}
            onPlayerObserverEvents={(id, source) => showEvents(id, 'playerObserver', source)}
            onTraces={canTrace ? (id) => inspectTrace('entity', id) : undefined} />
        </div>
      </div>
      <section className="dock">
        {!standalone && <ResizePanel name={t('nav.resizeDock')} controlled="workspace-dock" orientation="horizontal"
          value={dockShare} min={0} max={100} step={5} onChange={setDockShare}
          pixelsPerUnit={() => {
            const grid = workspace.current
            if (!grid) return 0
            const style = getComputedStyle(grid)
            const reserved = parseFloat(style.getPropertyValue('--map-min')) + parseFloat(style.getPropertyValue('--dock-min'))
            return (grid.clientHeight - reserved) / 100
          }} />}
        {standalone ? <div className="workspace-panel-heading">
          <h1>{t(pageInfo[page].label)}</h1>
          <button type="button" onClick={() => openWorld()}>{t('nav.returnToWorld')}</button>
        </div> : <div className="dock-tabs" aria-label={t('nav.observationTools')}>
          <button aria-pressed={selectedPanel === 'events'} disabled={playerOnly} onClick={() => invokeAction('workspace.events.open')} title={actionHint('workspace.events.open', keymap)}>{t('nav.events')}</button>
          <button aria-pressed={selectedPanel === 'trace'} disabled={playerOnly || !canTrace}
            title={canTrace ? actionHint('workspace.trace.open', keymap) : t('trace.unsupported')}
            onClick={() => invokeAction('workspace.trace.open')}>{t('nav.trace')}</button>
          {playerOnly && connection.liveSession ? <button aria-pressed="true" disabled>{t('nav.aoiDiagnostics')}</button> :
            <button aria-pressed={selectedPanel === 'playground'} disabled={connection.studioMode !== 'sandbox' || Boolean(connection.liveSession)}
              onClick={() => invokeAction('workspace.playground.open')} title={actionHint('workspace.playground.open', keymap)}>{t('nav.playground')}</button>}
          <button aria-pressed={selectedPanel === 'diagnostics'} disabled={playerOnly || !connection.diagnostics.length}
            onClick={() => invokeAction('workspace.diagnostics.open')} title={actionHint('workspace.diagnostics.open', keymap)}>{t('nav.diagnostics')}</button>
          <button aria-pressed={selectedPanel === 'topology'} disabled={playerOnly || !canInspectTopology} onClick={() => invokeAction('workspace.topology.open')} title={actionHint('workspace.topology.open', keymap)}>{t('nav.topology')}</button>
          {connection.studioMode === 'sandbox' && <>
            <button aria-pressed={selectedPanel === 'tests'} disabled={playerOnly} onClick={() => invokeAction('workspace.tests.open')} title={actionHint('workspace.tests.open', keymap)}>{t('nav.tests')}</button>
            <button aria-pressed={selectedPanel === 'load' || selectedPanel === 'large-world'} disabled={playerOnly} onClick={() => invokeAction('workspace.load.open')} title={actionHint('workspace.load.open', keymap)}>{t('nav.load')}</button>
          </>}
          {(connection.liveSession || !!connection.experiments?.length) && <button aria-pressed={selectedPanel === 'chaos' || selectedPanel === 'worker-recovery'} disabled={playerOnly}
            onClick={() => invokeAction('workspace.chaos.open')} title={actionHint('workspace.chaos.open', keymap)}>{t('nav.chaos')}</button>}
          <button aria-pressed={selectedPanel === 'replay'} disabled={playerOnly} onClick={() => invokeAction('workspace.replay.open')} title={actionHint('workspace.replay.open', keymap)}>{t('nav.replay')}</button>
          <button type="button" aria-pressed={layersVisible} onClick={() => showLayers((visible) => !visible)}>{t('nav.layers')}</button>
          <button type="button" aria-pressed={inspectorVisible} onClick={() => showInspector((visible) => !visible)}>{t('nav.inspector')}</button>
          {connection.studioMode === 'production' && <button aria-pressed={selectedPanel === 'administration'}
            onClick={() => invokeAction('workspace.administration.open')}>{t('nav.operations')}</button>}
          <span>{connection.mode} <span className="slash">·</span> {connection.profile}</span>
        </div>}
        <div className="dock-body" id="workspace-dock">
          {selectedPanel === 'administration' && <Administration connection={connection} space={space} embedded={!standalone}
            onNodes={canInspectTopology ? () => { setTopologyNode(''); setPanel('topology') } : undefined}
            onEvents={showEvents} onReplay={() => setPanel('replay')} />}
          {selectedPanel === 'events' && <Timeline key={eventFocus.field === 'observerId' || eventFocus.field === 'playerObserver'
            ? JSON.stringify(eventFocus) : 'all'}
            connection={connection} space={space} focus={eventFocus} onClearObserver={() => showEvents()} generations={eventGenerations} {...viewportStream}
            onTrace={canTrace ? (id) => inspectTrace('trace', id,
              (eventFocus.field === 'observerId' || eventFocus.field === 'playerObserver') && eventFocus.source
                ? { id: eventFocus.value, field: eventFocus.field, source: eventFocus.source } : undefined) : undefined}
            onNode={canReadTopology ? showNode : undefined} />}
          {selectedPanel === 'trace' && <TraceExplorer key={JSON.stringify(traceInitial)} connection={connection} space={space} initial={traceInitial}
            onEvents={(id) => traceInitial.observer ? showEvents(traceInitial.observer.id, traceInitial.observer.field, traceInitial.observer.source) : showEvents(id, 'traceId')}
            onEntity={(id) => openWorld(id)}
            onNode={canReadTopology ? showNode : undefined}
            onSearch={page === 'diagnostics/trace' ? inspectTrace : undefined}
            onMetrics={connection.diagnostics.length ? (worker, start, end) => openTool('diagnostics', { worker, time: aroundSpan(start, end) }) : undefined} />}
          {selectedPanel === 'playground' && playerOnly && connection.liveSession && <LivePlayerAOI observation={liveAOIObservation} connection={connection} space={space} session={liveSession}
            onEvents={(id) => openTool('events', { event: { value: id, field: 'entityId' } })} />}
          {selectedPanel === 'playground' && !connection.liveSession && <Playground library={page === 'experiments'} mode={connection.studioMode} scenario={connection.scenario} onChange={refresh} onScenarioTransition={pauseScenarioObservation}
            onVerify={playerOnly ? undefined : () => setPanel('tests')}
            onWorkerRecovery={!playerOnly && connection.experiments?.includes('worker-crash-recovery') ?
              () => setPanel('worker-recovery') : undefined}
            onLargeWorld={!playerOnly && connection.studioMode === 'sandbox' ? () => setPanel('large-world') : undefined} />}
          {(selectedPanel === 'replay' || hasOpenedReplay) && <div hidden={selectedPanel !== 'replay'} inert={selectedPanel !== 'replay'}>
            <Replay connection={connection} space={space}
              visible={selectedPanel === 'replay' && (page === 'world' || page === 'recordings')} library={page === 'recordings'}
              canRecord={spatial.aggregate ? Boolean(spatial.page) && !spatial.stale : availableViewportMode !== 'wide'} aggregate={spatial.aggregate} />
          </div>}
          {(selectedPanel === 'tests' || hasOpenedTests) && connection.studioMode === 'sandbox' &&
            <div hidden={selectedPanel !== 'tests'} inert={selectedPanel !== 'tests'}>
              <TestLab current={connection.scenario?.definition.id} liveSession={connection.liveSession}
                selectedPlayer={selectedPlayer} onReplay={() => setPanel('replay')} />
            </div>}
          {(selectedPanel === 'load' || selectedPanel === 'large-world') && connection.studioMode === 'sandbox' && <>
            {selectedPanel === 'load' && connection.liveSession && liveSession ?
              <LiveWorldLoad key={connection.instanceId} connection={connection} space={space} session={liveSession} /> :
              <><LoadLab key={selectedPanel} largeWorld={selectedPanel === 'large-world'} />
                {connection.meshLoad && <MeshLoadLab />}
              </>}
          </>}
          {selectedPanel === 'chaos' && liveSession?.state === 'running' && connection.liveSession &&
            <LiveWorldRecovery key={liveSession.id} sessionID={liveSession.id}
              workers={[...new Set(space.cells.flatMap((cell) => cell.worker ? [cell.worker] : []))]} />}
          {(selectedPanel === 'chaos' || selectedPanel === 'worker-recovery') && !connection.liveSession && !!connection.experiments?.length &&
            <ChaosLab key={selectedPanel} experiments={connection.experiments}
              initialExperiment={selectedPanel === 'worker-recovery' ? 'worker-crash-recovery' : undefined} />}
          {selectedPanel === 'diagnostics' && <Suspense fallback={<p className="module-empty">{t('shell.loadingDiagnostics')}</p>}>
            <Diagnostics key={JSON.stringify([connection.connectionId, connection.instanceId, space.id, profilerWorker])}
              connection={connection} space={space} worker={profilerWorker} timeRange={page === 'diagnostics/metrics' ? links.time : undefined}
              onCell={(id) => { setCell(id); setWorker(''); openWorld() }}
              onNode={canReadTopology ? showNode : undefined}
              onVerify={connection.studioMode === 'sandbox' && connection.scenario ? () => setPanel('tests') : undefined}
              onTrace={canTrace ? (id) => inspectTrace('trace', id) : undefined} />
          </Suspense>}
          {selectedPanel === 'topology' && <ClusterExplorer connection={connection} space={space}
            cell={cell} worker={worker} focusedNode={topologyNode}
            onCell={(id) => { setCell(cell === id ? '' : id); setWorker('') }}
            onWorker={(id) => { setWorker(worker === id ? '' : id); setCell('') }}
            onEvents={(id) => showEvents(id, 'sourceId')}
            onProfiler={(id) => {
              if (standalone) openTool('diagnostics', { worker: id })
              else { setProfilerWorker(id); setPanel('diagnostics') }
            }}
            onChoose={standalone ? showNode : undefined}
            onLocate={standalone ? ({ cell: region, worker: node, bounds }) => {
              if (bounds) setRequestedRegion({ bounds })
              useWorld.setState({ playerOnly: false })
              setWorker(node ?? '')
              setCell(region ?? '')
              openWorld()
            } : undefined} />}
        </div>
      </section>
    </div>
    <StatusBar cursor={statusCursor} worldPopulation={worldPopulation} worldSpaces={worldSpaces} authorizedWorld={connection.studioMode === 'production'} observationMeter={observationMeter} replay={selectedPanel === 'replay'} spatial={spatial} workerCount={new Set(space.cells.flatMap((row) => row.worker ? [row.worker] : [])).size} />
  </>
}

function StatusBar({ workerCount, replay, spatial, observationMeter, worldPopulation, worldSpaces, authorizedWorld, cursor }: {
  workerCount: number; replay: boolean; spatial: SpatialPresentation; observationMeter: { read: () => { bytes: number; draws: number } }
  worldPopulation: ReturnType<typeof useWorldPopulation>; worldSpaces: number; authorizedWorld: boolean
  cursor: RefObject<HTMLSpanElement | null>
}) {
  const { t, locale, number } = useI18n()
  const count = useWorld((s) => s.entities.size)
  const tick = useWorld((s) => s.tick)
  const total = useWorld((s) => s.total)
  const countScope = useWorld((s) => s.countScope)
  const sampledAt = useWorld((s) => s.sampledAt)
  const status = useWorld((s) => s.status)
  const player = useWorld((s) => s.playerView)
  const playerOnly = useWorld((s) => s.playerOnly)
  const aoi = useWorld((s) => s.observerDraft !== null || s.playerAOIDraft !== null)
  const playerControl = useWorld((s) => s.playerControl)
  const tool = useWorld((s) => s.tool)
  const { aggregate: overview, page: tiles, error, stale } = spatial
  const partial = tiles?.coverage === 'partial'
  const mapPaused = useWorld((s) => s.mapPaused)
  const viewStatus = mapPaused ? t('observation.mapPaused') : playerOnly ? t('status.playerView') : overview
    ? stale ? t('status.staleAggregate') : error ? t('status.aggregateUnavailable') : partial ? t('shell.partial') : tiles ? tiles.consistency === 'committed-authority' ? t('status.committedSample') : t('status.aggregateSample') : t('status.waitAggregate')
    : status === 'live' ? t('status.synced') : sampledAt ? t('status.stale') : status
  const visibleSampledAt = overview ? tiles?.sampledAt : sampledAt
  const population = worldPopulation.overview
  const completeSpace = worldSpaces === 1 && (overview
    ? tiles?.coverage === 'complete' && !stale && !tiles.entityKind && !tiles.authorityNode && !tiles.population &&
      (tiles.consistency === 'atomic-space' || tiles.consistency === 'committed-authority')
    : status === 'live' && countScope === 'space')
  const worldCount = population?.spaces.length ? population.knownLogicalCount :
    completeSpace ? overview ? tiles?.logicalCount : total ?? undefined : undefined
  const countLabel = population?.spaces.length && worldPopulation.failure
    ? authorizedWorld ? t('status.lastAuthorized') : t('status.lastWorld')
    : population?.coverage === 'partial' ? authorizedWorld ? t('status.knownAuthorized') : t('status.knownWorld')
    : authorizedWorld ? t('status.authorized') : t('status.worldTotal')
  return <footer className="statusbar" role="group" aria-label={t('status.observation')}>
    <span data-testid="interaction-mode">{playerControl ? t('status.playerControl') : aoi ? t('status.aoiEdit') : playerOnly ? t('status.playerObservation') : replay ? t('status.replay') : tool === 'select' ? t('status.select') : t('status.explore')}</span>
    <span><i className={partial ? 'dot partial' : (overview ? Boolean(tiles) && !stale : status === 'live') ? 'dot live' : 'dot'} /> {viewStatus}</span>
    {playerOnly ? <span>{t('status.visible')} <b>{player?.visible.length ?? '—'}</b></span> : overview ? tiles && <>
      <span>LOD <b>{tiles.level}</b> · {t('status.tiles')} <b>{number(tiles.tiles.length)}</b></span>
      <span>{tiles.authorityNode ? t('status.authority', { worker: tiles.authorityNode }) : tiles.population ? t(moverMessages[tiles.population]) : tiles.entityKind ? t('status.kind', { kind: tiles.entityKind }) : tiles.coverage === 'worker' ? t('status.published') : tiles.consistency === 'committed-authority' ? t('status.committed') : t('status.observed')} <b>{number(BigInt(tiles.projectedCount ?? tiles.logicalCount))}</b></span>
    </> : <>
      <span>{t('status.loaded')} <b>{number(count)}</b></span>{total !== null && <span>{countScope === "worker-projection" ? t('status.workerPublished') : t('status.spaceTotal')} <b>{number(total)}</b></span>}
      <span>{t('launch.workers')} <b>{workerCount || t('status.local')}</b></span>{tick && <span>{t('status.tick')} <b>{sampledAt ? tick : '—'}</b></span>}
    </>}
    {!playerOnly && worldCount !== undefined && <span data-testid="status-world-population">{countLabel} <b>{number(BigInt(worldCount))}</b></span>}
    {!playerOnly && <ObservationRates read={observationMeter.read} />}
    <span className="coords" ref={cursor} data-testid="status-map-cursor" hidden>XY <b /></span>
    {!playerOnly && visibleSampledAt && <time>{new Date(visibleSampledAt).toLocaleTimeString(locale)}</time>}
  </footer>
}

function ObservationRates({ read }: { read: () => { bytes: number; draws: number } }) {
  const { t, number } = useI18n()
  const [sample, setSample] = useState<{ source: typeof read; bytes?: number; draws?: number }>()
  useEffect(() => {
    let previous = { bytes: 0, draws: 0 }
    let started = performance.now()
    const interval = setInterval(() => {
      const total = read()
      const sampled = performance.now()
      if ((total.bytes > 0 || total.draws > 0) && sampled > started) {
        const rate = 1000 / (sampled - started)
        setSample({ source: read,
          bytes: total.bytes > 0 ? Math.round((total.bytes - previous.bytes) * rate) : undefined,
          draws: total.draws > 0 ? Math.round((total.draws - previous.draws) * rate) : undefined,
        })
      }
      previous = total
      started = sampled
    }, 2000)
    return () => clearInterval(interval)
  }, [read])
  const current = sample?.source === read ? sample : undefined
  return <>
    <span data-testid="observation-payload-rate" title={t('status.payloadHint')}>
      {t('status.receive')} <b>{current?.bytes === undefined ? '—' : t('status.bytesRate', { value: number(current.bytes) })}</b>
    </span>
    <span data-testid="map-draw-rate" title={t('status.drawHint')}>
      {t('status.draws')} <b>{current?.draws === undefined ? '—' : t('status.rate', { value: number(current.draws) })}</b>
    </span>
  </>
}

initializeLanguage()
const studio = <Studio />
createRoot(document.getElementById('root')!).render(import.meta.env.MODE === 'studio-profile'
  ? <Profiler id="Studio" onRender={recordReactCommit}>{studio}</Profiler>
  : studio)
