import type { Layer } from './store'

export type InputContext = 'global' | 'world' | 'aoi' | 'replay' | 'timeline' | 'inspector' | 'game'
export type Binding = { key: string; code?: never; primary?: boolean; shift?: boolean; alt?: boolean } |
  { code: string; key?: never; primary?: boolean; shift?: boolean; alt?: boolean }

type Action = {
  label: string
  description?: string
  category: string
  context: InputContext
  bindings: readonly Binding[]
  aliases?: string
  palette?: boolean
  repeat?: 'held' | 'continuous'
  capability?: string
  permission?: string
  confirmation?: string
}

export const worldActions = {
  'camera.fit.world': { label: 'Fit world', category: 'Camera', context: 'world', bindings: [{ key: 'Home' }], aliases: 'reset camera' },
  'camera.fit.selection': { label: 'Fit selected entities', category: 'Camera', context: 'world', bindings: [{ key: 'F', shift: true }] },
  'camera.view.previous': { label: 'Previous view', category: 'Camera', context: 'world', bindings: [] },
  'camera.view.next': { label: 'Next view', category: 'Camera', context: 'world', bindings: [] },
  'camera.focus.selection': { label: 'Focus selection', category: 'Camera', context: 'world', bindings: [{ key: 'F' }], aliases: 'locate center entity' },
  'camera.follow.entity': { label: 'Follow selected entity', category: 'Camera', context: 'world', bindings: [{ key: 'T' }], aliases: 'track' },
  'camera.zoom.in': { label: 'Zoom in', category: 'Camera', context: 'world', bindings: [{ key: '+' }, { key: '=' }] },
  'camera.zoom.out': { label: 'Zoom out', category: 'Camera', context: 'world', bindings: [{ key: '-' }] },
  'camera.pan.temporary': { label: 'Hold to pan with left drag', category: 'Camera', context: 'world',
    bindings: [{ code: 'Space' }], palette: false, repeat: 'held' },
  'camera.pan.up': { repeat: 'continuous', label: 'Pan up', category: 'Camera', context: 'world', bindings: [{ key: 'ArrowUp' }, { code: 'KeyW' }] },
  'camera.pan.down': { repeat: 'continuous', label: 'Pan down', category: 'Camera', context: 'world', bindings: [{ key: 'ArrowDown' }, { code: 'KeyS' }] },
  'camera.pan.left': { repeat: 'continuous', label: 'Pan left', category: 'Camera', context: 'world', bindings: [{ key: 'ArrowLeft' }, { code: 'KeyA' }] },
  'camera.pan.right': { repeat: 'continuous', label: 'Pan right', category: 'Camera', context: 'world', bindings: [{ key: 'ArrowRight' }, { code: 'KeyD' }] },
  'selection.clear': { label: 'Clear selection', category: 'Selection', context: 'world', bindings: [{ key: 'Escape' }] },
  'selection.select.visible': { label: 'Select loaded viewport entities', category: 'Selection', context: 'world', bindings: [{ key: 'a', primary: true }] },
  'tool.pan': { label: 'Pan tool', category: 'Camera', context: 'world', bindings: [{ key: 'H' }] },
  'tool.select': { label: 'Box select', category: 'Selection', context: 'world', bindings: [{ key: 'V' }] },
} as const satisfies Record<string, Action>

export const layerNames: Record<Layer, string> = {
  cells: 'Cell boundaries', chunks: 'Chunk grid', entities: 'Entities', workers: 'Worker regions',
  authority: 'Authority rings', aoi: 'Player AOI', ghosts: 'Ghost replicas', routes: 'March route', timers: 'Timers', density: 'Chunk density',
  labels: 'Entity labels', tileBoundaries: 'Tile boundaries',
}
function toggleLayer(layer: Layer): Action {
  return { label: `Toggle ${layerNames[layer]}`, category: 'Layers', context: 'world', bindings: [] }
}
const layerActions = {
  'layer.cells.toggle': toggleLayer('cells'),
  'layer.chunks.toggle': toggleLayer('chunks'),
  'layer.entities.toggle': toggleLayer('entities'),
  'layer.workers.toggle': toggleLayer('workers'),
  'layer.authority.toggle': toggleLayer('authority'),
  'layer.aoi.toggle': toggleLayer('aoi'),
  'layer.ghosts.toggle': toggleLayer('ghosts'),
  'layer.routes.toggle': toggleLayer('routes'),
  'layer.timers.toggle': toggleLayer('timers'),
  'layer.density.toggle': toggleLayer('density'),
  'layer.labels.toggle': toggleLayer('labels'),
  'layer.tileBoundaries.toggle': toggleLayer('tileBoundaries'),
}

export const workspaceActions = {
  'workspace.events.open': { label: 'Open Event Timeline', aliases: 'world explorer', category: 'Workspace', context: 'global', bindings: [] },
  'workspace.trace.open': { label: 'Open Trace Explorer', description: 'Search retained distributed traces.',
    capability: 'Trace retention', permission: 'Trace diagnostics', category: 'Workspace', context: 'global', bindings: [] },
  'workspace.playground.open': { label: 'Open Playground', category: 'Workspace', context: 'global', bindings: [] },
  'workspace.diagnostics.open': { label: 'Open Profiler', aliases: 'diagnostics', category: 'Workspace', context: 'global', bindings: [] },
  'workspace.topology.open': { label: 'Open Cluster Explorer', aliases: 'topology', category: 'Workspace', context: 'global', bindings: [] },
  'workspace.tests.open': { label: 'Open Test Lab', category: 'Workspace', context: 'global', bindings: [] },
  'workspace.load.open': { label: 'Open Load Lab', category: 'Workspace', context: 'global', bindings: [] },
  'workspace.chaos.open': { label: 'Open Chaos Lab', category: 'Workspace', context: 'global', bindings: [] },
  'workspace.replay.open': { label: 'Open Replay', category: 'Workspace', context: 'global', bindings: [] },
  'workspace.administration.open': { label: 'Open World Administration', category: 'Workspace', context: 'global', bindings: [] },
} as const satisfies Record<string, Action>

export const gameDirections = {
  'game.move.north': [0, 1], 'game.move.south': [0, -1], 'game.move.west': [-1, 0], 'game.move.east': [1, 0],
} as const
export type GameDirection = keyof typeof gameDirections

export const actionRegistry = {
  'layer.livePlayerTrail.toggle': { label: 'Toggle selected Player movement trail', category: 'Layers', context: 'world', bindings: [] },
  'player.viewport.browse': { label: 'Browse viewport Players', category: 'Selection', context: 'world', bindings: [] },
  'player.selectRandom': { label: 'Select random Player', category: 'Selection', context: 'world', bindings: [] },
  'observation.pauseMap': { label: 'Pause or resume map display', category: 'Observation', context: 'world', bindings: [] },
  'observation.global': { label: 'Global observation', category: 'Observation', context: 'world', bindings: [] },
  'observation.playerAOI': { label: 'Actual Player AOI', category: 'Observation', context: 'world', bindings: [] },
  'session.live-world.open': { label: 'Open Live World Sandbox', category: 'Session', context: 'global', bindings: [], aliases: 'launch map session' },
  'session.live-world.start': { label: 'Launch configured Live World', category: 'Session', context: 'global', bindings: [] },
  'session.live-world.pause': { label: 'Pause Live World bot movement', category: 'Session', context: 'global', bindings: [] },
  'session.live-world.resume': { label: 'Resume Live World bot movement', category: 'Session', context: 'global', bindings: [] },
  'session.live-world.stop': { label: 'Stop Live World', category: 'Session', context: 'global', bindings: [] },
  'session.live-world.reset': { label: 'Reset Live World', category: 'Session', context: 'global', bindings: [] },
  'session.live-world.restart': { label: 'Restart stopped Live World', category: 'Session', context: 'global', bindings: [] },
  'session.live-world.remove': { label: 'Remove stopped Live World record', category: 'Session', context: 'global', bindings: [] },
  'game.control.enter': { label: 'Enter Player Control', description: 'Acquire a temporary lease to send movement commands.',
    capability: 'Compatible Sandbox scenario', permission: 'Sandbox game input', category: 'Playground', context: 'global', bindings: [] },
  'game.control.exit': { label: 'Exit Player Control', category: 'Playground', context: 'game', bindings: [{ key: 'Escape' }, { key: 'Escape', shift: true }] },
  'game.move.north': { repeat: 'held', label: 'Move player north', category: 'Playground', context: 'game', bindings: [{ key: 'ArrowUp' }, { code: 'KeyW' }], palette: false },
  'game.move.south': { repeat: 'held', label: 'Move player south', category: 'Playground', context: 'game', bindings: [{ key: 'ArrowDown' }, { code: 'KeyS' }], palette: false },
  'game.move.west': { repeat: 'held', label: 'Move player west', category: 'Playground', context: 'game', bindings: [{ key: 'ArrowLeft' }, { code: 'KeyA' }], palette: false },
  'game.move.east': { repeat: 'held', label: 'Move player east', category: 'Playground', context: 'game', bindings: [{ key: 'ArrowRight' }, { code: 'KeyD' }], palette: false },
  ...worldActions, ...layerActions, ...workspaceActions,
  'layer.ghostDensity.toggle': { label: 'Toggle boundary Ghost density', category: 'Layers', context: 'world', bindings: [] },
  'layer.workerTickLag.toggle': { label: 'Toggle Worker tick lag', category: 'Layers', context: 'world', bindings: [] },
  'layer.timerHotspots.toggle': { label: 'Toggle Runtime timer hotspots', category: 'Layers', context: 'world', bindings: [] },
  'layer.playerObserverDensity.toggle': { label: 'Toggle Player Observer density', category: 'Layers', context: 'world', bindings: [] },
  'layer.observerDensity.viewport.toggle': { label: 'Limit Observer density to the viewport', category: 'Layers', context: 'world', bindings: [] },
  'layer.observerDensity.toggle': { label: 'Toggle Debug Observer density', category: 'Layers', context: 'world', bindings: [] },
  'layer.spatial.movers.toggle': { label: 'Toggle scheduled mover density', category: 'Layers', context: 'world', bindings: [] },
  'layer.spatial.detail.toggle': { label: 'Toggle local detail on aggregates', category: 'Layers', context: 'world', bindings: [] },
  'camera.menu.open': { label: 'Open map actions', category: 'Camera', context: 'world',
    bindings: [{ key: 'M', shift: true }, { key: 'ContextMenu' }] },
  'camera.menu.center': { label: 'Center map here', category: 'Camera', context: 'world', bindings: [], palette: false },
  'camera.bookmarks.open': { label: 'Camera bookmarks', category: 'Camera', context: 'world', bindings: [], aliases: 'saved views' },
  'camera.fit.area': { label: 'Zoom to area', category: 'Camera', context: 'world', bindings: [], aliases: 'region cell chunk' },
  'camera.goto.coordinate': { label: 'Go to coordinate', category: 'Camera', context: 'world', bindings: [{ key: 'g' }], aliases: 'position xy' },
  'aoi.debug.create': { label: 'Create Debug Observer', description: 'Open a temporary observer at the inspected entity or the Space center.',
    capability: 'Debug Observer control', permission: 'Debug Observer control',
    category: 'AOI', context: 'world', bindings: [] },
  'aoi.debug.remove': { label: 'Close Debug Observer', description: 'Close the inspected lease.',
    capability: 'Debug Observer control', permission: 'Debug Observer control', confirmation: 'Required in Production',
    category: 'AOI', context: 'world', bindings: [] },
  'aoi.edit.begin': { label: 'Edit Debug Observer AOI', description: 'Open a local preview for the current Debug Observer.',
    capability: 'Debug Observer configuration', permission: 'Debug Observer control', category: 'AOI', context: 'world', bindings: [{ key: 'e' }] },
  'aoi.player.undo': { label: 'Undo player AOI', category: 'AOI', context: 'world', bindings: [] },
  'aoi.player.redo': { label: 'Redo player AOI', category: 'AOI', context: 'world', bindings: [] },
  'aoi.player.export': { label: 'Export Player AOI scenario', category: 'AOI', context: 'world', bindings: [] },
  'aoi.debug.undo': { label: 'Undo Debug AOI', category: 'AOI', context: 'world', bindings: [] },
  'aoi.debug.redo': { label: 'Redo Debug AOI', category: 'AOI', context: 'world', bindings: [] },
  'aoi.debug.export': { label: 'Export Debug AOI scenario', category: 'AOI', context: 'world', bindings: [] },
  'aoi.player.edit.begin': { label: 'Edit Player Observer AOI', description: 'Preview an override for the selected player.',
    capability: 'Profile Player Observer overrides', permission: 'Player Observer control', category: 'AOI', context: 'world', bindings: [{ key: 'p' }] },
  'aoi.edit.apply': { label: 'Apply AOI', description: 'Submit the draft against its original Runtime revision.',
    capability: 'Observer configuration', permission: 'Control of the current Observer', confirmation: 'Production Player Observer changes', category: 'AOI', context: 'aoi', bindings: [{ key: 'Enter' }], palette: false },
  'aoi.edit.cancel': { label: 'Cancel AOI edit', category: 'AOI', context: 'aoi', bindings: [{ key: 'Escape' }, { key: 'Escape', shift: true }] },
  'aoi.size.decrease': { label: 'Decrease AOI size', category: 'AOI', context: 'aoi', bindings: [{ code: 'BracketLeft' }], palette: false },
  'aoi.size.increase': { label: 'Increase AOI size', category: 'AOI', context: 'aoi', bindings: [{ code: 'BracketRight' }], palette: false },
  'selection.inspect': { label: 'Inspect selected entity', category: 'Inspector', context: 'world', bindings: [{ key: 'Enter' }] },
  'inspector.search.focus': { label: 'Find entity by ID', category: 'Inspector', context: 'inspector', bindings: [{ key: 'f' }] },
  'inspector.events.open': { label: 'Find selected entity events', category: 'Inspector', context: 'inspector', bindings: [{ key: 'e' }] },
  'timeline.previous': { label: 'Previous event', category: 'Timeline', context: 'timeline', bindings: [{ key: 'ArrowUp' }] },
  'timeline.next': { label: 'Next event', category: 'Timeline', context: 'timeline', bindings: [{ key: 'ArrowDown' }] },
  'timeline.filter.focus': { label: 'Focus event filter', category: 'Timeline', context: 'timeline', bindings: [{ key: 'f' }] },
  'replay.toggle': { label: 'Play or pause recording', category: 'Replay', context: 'replay', bindings: [{ key: ' ' }] },
  'replay.seek.previous': { label: 'Seek recording backward', category: 'Replay', context: 'replay', bindings: [{ key: 'ArrowLeft' }, { key: 'ArrowLeft', shift: true }] },
  'replay.seek.next': { label: 'Seek recording forward', category: 'Replay', context: 'replay', bindings: [{ key: 'ArrowRight' }, { key: 'ArrowRight', shift: true }] },
  'studio.palette.open': { label: 'Open Command Palette', category: 'Studio', context: 'global', bindings: [{ key: 'k', primary: true }, { key: 'F2' }], palette: false },
  'studio.shortcuts.open': { label: 'Show keyboard shortcuts', category: 'Studio', context: 'global', bindings: [{ key: '?' }] },
  'studio.keymap.open': { label: 'Open Keymap settings', category: 'Studio', context: 'global', bindings: [] },
  'studio.navigation.open': { label: 'Navigation settings', category: 'Studio', context: 'global', bindings: [] },
} satisfies Record<string, Action>

export type WorldAction = keyof typeof worldActions
export type ActionID = keyof typeof actionRegistry
export const actions = Object.entries(actionRegistry) as [ActionID, Action][]

export const directions: Partial<Record<ActionID, readonly [number, number]>> = {
  'camera.pan.up': [0, 1], 'camera.pan.down': [0, -1], 'camera.pan.left': [-1, 0], 'camera.pan.right': [1, 0],
}
