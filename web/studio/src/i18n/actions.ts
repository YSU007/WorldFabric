import { actionRegistry, actions, type ActionID, type InputContext } from '../actions'
import type { Locale } from './index'

const chineseActions = {
  'camera.fit.world': '适应整个世界',
  'camera.fit.selection': '适应选中实体',
  'camera.view.previous': '上一视野',
  'camera.view.next': '下一视野',
  'camera.focus.selection': '聚焦选中对象',
  'camera.follow.entity': '跟随选中实体',
  'camera.zoom.in': '放大',
  'camera.zoom.out': '缩小',
  'camera.pan.temporary': '按住并左键拖动以平移',
  'camera.pan.up': '向上平移',
  'camera.pan.down': '向下平移',
  'camera.pan.left': '向左平移',
  'camera.pan.right': '向右平移',
  'selection.clear': '清除选择',
  'selection.select.visible': '选择已加载的视口实体',
  'tool.pan': '平移工具',
  'tool.select': '框选',
  'layer.cells.toggle': '切换空间分区边界',
  'layer.chunks.toggle': '切换区块网格',
  'layer.entities.toggle': '切换实体图层',
  'layer.workers.toggle': '切换工作节点区域',
  'layer.authority.toggle': '切换权威归属环',
  'layer.aoi.toggle': '切换玩家兴趣区域（AOI）',
  'layer.ghosts.toggle': '切换幽灵副本',
  'layer.routes.toggle': '切换行军路线',
  'layer.timers.toggle': '切换定时器',
  'layer.density.toggle': '切换区块密度',
  'layer.labels.toggle': '切换实体标签',
  'layer.tileBoundaries.toggle': '切换空间瓦片边界',
  'workspace.events.open': '打开事件时间线',
  'workspace.trace.open': '打开调用追踪浏览器',
  'workspace.playground.open': '打开场景沙盘',
  'workspace.diagnostics.open': '打开性能分析器',
  'workspace.topology.open': '打开集群浏览器',
  'workspace.tests.open': '打开测试实验室',
  'workspace.load.open': '打开负载实验室',
  'workspace.chaos.open': '打开故障实验室',
  'workspace.replay.open': '打开回放',
  'workspace.administration.open': '打开世界管理',
  'layer.livePlayerTrail.toggle': '切换选中玩家的移动轨迹',
  'player.viewport.browse': '浏览视口内的玩家',
  'player.selectRandom': '选择随机玩家',
  'observation.pauseMap': '暂停或恢复地图显示',
  'observation.global': '全局观测',
  'observation.playerAOI': '实际玩家兴趣区域（AOI）',
  'session.live-world.open': '打开实时世界沙盘',
  'session.live-world.start': '启动已配置的实时世界',
  'session.live-world.pause': '暂停实时世界机器人移动',
  'session.live-world.resume': '恢复实时世界机器人移动',
  'session.live-world.stop': '停止实时世界',
  'session.live-world.reset': '重置实时世界',
  'session.live-world.restart': '重新启动已停止的实时世界',
  'session.live-world.remove': '移除已停止的实时世界记录',
  'game.control.enter': '进入玩家控制',
  'game.control.exit': '退出玩家控制',
  'game.move.north': '向北移动玩家',
  'game.move.south': '向南移动玩家',
  'game.move.west': '向西移动玩家',
  'game.move.east': '向东移动玩家',
  'layer.ghostDensity.toggle': '切换边界幽灵副本密度',
  'layer.workerTickLag.toggle': '切换工作节点逻辑帧延迟',
  'layer.timerHotspots.toggle': '切换运行时定时器热点',
  'layer.playerObserverDensity.toggle': '切换玩家观察者密度',
  'layer.observerDensity.viewport.toggle': '将观察者密度限制在视口内',
  'layer.observerDensity.toggle': '切换调试观察者密度',
  'layer.spatial.movers.toggle': '切换计划移动实体密度',
  'layer.spatial.detail.toggle': '切换聚合视图的局部详情',
  'camera.menu.open': '打开地图操作',
  'camera.menu.center': '移动地图中心至此',
  'camera.bookmarks.open': '相机书签',
  'camera.fit.area': '缩放至区域',
  'camera.goto.coordinate': '转到坐标',
  'aoi.debug.create': '创建调试观察者',
  'aoi.debug.remove': '关闭调试观察者',
  'aoi.edit.begin': '编辑调试观察者兴趣区域',
  'aoi.player.undo': '撤销玩家兴趣区域调整',
  'aoi.player.redo': '重做玩家兴趣区域调整',
  'aoi.player.export': '导出玩家兴趣区域场景',
  'aoi.debug.undo': '撤销调试兴趣区域调整',
  'aoi.debug.redo': '重做调试兴趣区域调整',
  'aoi.debug.export': '导出调试兴趣区域场景',
  'aoi.player.edit.begin': '编辑玩家观察者兴趣区域',
  'aoi.edit.apply': '应用兴趣区域调整',
  'aoi.edit.cancel': '取消兴趣区域编辑',
  'aoi.size.decrease': '缩小兴趣区域',
  'aoi.size.increase': '扩大兴趣区域',
  'selection.inspect': '检查选中实体',
  'inspector.search.focus': '按 ID 查找实体',
  'inspector.events.open': '查找选中实体的事件',
  'timeline.previous': '上一事件',
  'timeline.next': '下一事件',
  'timeline.filter.focus': '聚焦事件筛选器',
  'replay.toggle': '播放或暂停录制',
  'replay.seek.previous': '回放后退',
  'replay.seek.next': '回放前进',
  'studio.palette.open': '打开命令面板',
  'studio.shortcuts.open': '显示键盘快捷键',
  'studio.keymap.open': '打开键位映射设置',
  'studio.navigation.open': '导航设置',
} satisfies Record<ActionID, string>

const chineseDescriptions: Partial<Record<ActionID, string>> = {
  'workspace.trace.open': '搜索仍在保留期内的分布式追踪。',
  'game.control.enter': '获取临时租约以发送移动命令。',
  'aoi.debug.create': '在检查中的实体位置或空间中心创建临时观察者。',
  'aoi.debug.remove': '关闭正在检查的观察者租约。',
  'aoi.edit.begin': '打开当前调试观察者的本地预览。',
  'aoi.player.edit.begin': '预览选中玩家的配置覆盖项。',
  'aoi.edit.apply': '按原运行时修订版本提交草稿。',
}

const categories: Record<string, string> = {
  Camera: '相机', Selection: '选择', Layers: '图层', Workspace: '工作空间', Session: '会话',
  Observation: '观测', Playground: '场景沙盘', AOI: '兴趣区域（AOI）', Inspector: '检查器',
  Timeline: '时间线', Replay: '回放', Studio: 'Studio',
}

const contexts: Record<InputContext, string> = {
  global: '全局', world: '世界', aoi: '兴趣区域', replay: '回放',
  timeline: '时间线', inspector: '检查器', game: '游戏输入',
}

export const actionLabel = (locale: Locale, id: ActionID) => locale === 'zh-CN' ? chineseActions[id] : actionRegistry[id].label
export const actionCategory = (locale: Locale, category: string) => locale === 'zh-CN' ? categories[category] ?? category : category
export const actionContext = (locale: Locale, context: InputContext) => locale === 'zh-CN' ? contexts[context] : context

export function actionDescription(locale: Locale, id: ActionID) {
  const definition = actionRegistry[id]
  return locale === 'zh-CN' ? chineseDescriptions[id] : 'description' in definition ? definition.description : undefined
}

export function matchingActions(query: string, locale: Locale) {
  const terms = query.trim().toLocaleLowerCase(locale).split(/\s+/).filter(Boolean)
  return actions.filter(([id, action]) => {
    const observation = action.category === 'AOI' || id === 'observation.playerAOI'
      ? 'AOI Observer 观察者 兴趣区域' : undefined
    const fields = [id, action.label, action.category, action.aliases, action.description, chineseActions[id],
      chineseDescriptions[id], actionCategory('zh-CN', action.category), observation]
    return terms.every((term) => fields.some((field) => field?.toLocaleLowerCase(locale).includes(term)))
  })
}
