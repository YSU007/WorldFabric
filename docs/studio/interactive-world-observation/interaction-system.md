# Studio 输入与键位

顶栏 **Commands** 打开命令面板，**Shortcuts** 打开键位参考与 Keymap Settings。键位设置可以按动作、类别和当前绑定筛选，为每个动作保存最多四个绑定，也可以恢复单项或全局默认值。图层和工作区动作包含在同一注册表内，可以从面板执行或分配键位。面板隐藏直接提交 AOI 的动作，配置提交继续通过 Inspector 校验和 Runtime 权限控制。

| 上下文 | 默认键位 | 操作 |
|---|---|---|
| Studio | Ctrl+K / Cmd+K，F2 备用 | 打开命令面板 |
| Studio | ? | 快捷键参考 |
| 地图 | 方向键或物理位置 WASD | 根据帧间隔持续平移 |
| 地图 | Shift 与移动键 | 加速 |
| 地图 | Alt 与物理位置 WASD | 精细平移，保留浏览器快捷键 |
| 地图 | +、=、- | 缩放 |
| 地图 | Home / F / Shift+F / T | 全图 / 定位主选实体 / 框住所选集合 / 切换跟随 |
| 地图 | G | 当前 Space 的坐标定位对话框 |
| 地图 | 可在 Keymap 中绑定 | 适配选区、前后视图和书签 |
| 地图 | Ctrl+A / Cmd+A | 从当前详细视口选中至多 512 个已渲染实体 |
| 地图 | H / V / Escape | 平移工具 / 框选工具 / 取消拖动或清除选择 |
| 地图 | E | 编辑当前具备权限的 Debug Observer |
| 地图 | P | 编辑当前具备权限的 MMO Player Observer |
| Player Control | 方向键或物理位置 WASD | 按住时控制 Sandbox MMO 场景玩家，松键停止 |
| Player Control | Escape / Shift+Escape | 停止移动并退出玩家控制 |
| AOI 编辑 | [ / ] | 调整圆半径或矩形所选轴，按 Inspector 步长 |
| AOI 编辑 | Shift+[ / ]、Alt+[ / ] | 十倍步长 / 十分之一步长 |
| AOI 编辑 | Enter / Escape | 校验并提交配置 / 取消草稿 |
| 观察回放 | Space | 播放或暂停 |
| 观察回放 | 左、右方向键 | 跳转一帧 |
| 观察回放 | Shift+左、右方向键 | 跳转十帧 |

地图快捷键要求画布具有焦点，AOI 编辑优先处理画布按键。AOI 数值框有焦点时，当前取消绑定中的 Escape 仅丢弃这个草稿并将焦点还给地图。观察回放快捷键在 **Observation Replay** 区域本身或位置滑块获得焦点时生效。滑块保留 Home 和 End 的原生导航。文本、原生表单控件、IME、AltGr 和模态窗口保留自己的输入。分隔条的局部无障碍按键仍由控件处理。切焦点、窗口失焦、文档可见性变化和卸载会清除持续平移，修改键位也会清除按住的键。

预设包括 Studio Default、Strategy Navigation 和 Developer / IDE。Strategy 使用方向键导航。Developer 保留默认导航，并为 Event Timeline、Trace Explorer 和 Profiler 增加 Ctrl/Cmd+Shift 与物理数字 1–3。图层默认可用命令面板搜索，或在键位设置中绑定。地图指针、滚轮、捕获和取消由交互路由处理，PixiJS 执行坐标转换与绘制。Playground 的 **Enter Player Control** 通过真实 Sandbox 场景取得控制权，焦点转到地图，状态栏显示 **Player Control**。相同键位此时路由到玩家，地图键盘导航停用。离开画布焦点停止按键移动，窗口失焦、页面不可见、离线和退出会释放控制。SLG 继续使用显式行军控件。

Studio 在同一个 Sandbox 场景命令入口申请控制、发送方向和释放控制。每个实例只允许一个控制租约。服务端检查租约、单调输入序号及方向，并通过 MMO 的正式输入入口应用归一化速度。浏览器最多一个在途请求，持续按键只续期当前方向。租约 750 毫秒没有续期时，场景通过 MMO 输入将速度归零。未获得控制的连接不能续期。此能力不适用于 Development、Production 或回放。

每个浏览器来源独立保存在 `worldfabric.studio.keymap`。导出 JSON 含 `version`、`preset` 和 `overrides`，空绑定列表表示取消绑定。已分配给其他动作的 P 保留原绑定，可以在 Keymap Settings 为玩家 AOI 选择其他键。导入上限为 32 KiB，版本 0 的 `bindings` 可迁移为版本 1。已识别的浏览器保留键和上下文冲突会拒绝保存。物理键与语义字符因非美式布局发生实际重复时，路由不执行歧义动作。

工具栏、地图菜单、图层及回放控件从当前 Keymap 读取提示。修改绑定后，提示随保存结果更新。回放滑块会同时列出向前和向后定位的绑定。

## English quick reference

Use **Commands** or Ctrl/Cmd+K to search actions by name, category, or alias. **Shortcuts** opens the reference and Keymap Settings. Capture a character from your layout or choose a physical key position. Use the map canvas for navigation and AOI editing, and focus **Observation Replay** or its position slider for playback and seeking. Home and End retain native slider behavior. Escape in a focused AOI numeric field cancels the active draft and returns focus to the map when Escape is bound to cancel. In a compatible Sandbox MMO scenario, Enter Player Control grants an exclusive keyboard lease and focuses the map. Hold a direction on the map to move the actor and use Escape to exit. Losing the connection stops motion when the lease expires. Go to Coordinate validates the selected Space bounds before changing the management viewport. Keymaps are versioned browser preferences. Tooltips use the current bindings, including both seek directions on the replay slider.

| Context | Default binding | Action |
|---|---|---|
| Studio | Ctrl/Cmd+K, F2 | Open Command Palette |
| Studio | ? | Open shortcut reference |
| Map | Arrow keys, physical WASD | Pan. Hold Shift to go faster or hold Alt with physical WASD for finer motion |
| Map | +, =, - | Zoom |
| Map | Home, F, Shift+F, T | Fit Space, focus primary selection, fit selected entities, toggle follow |
| Map | G, Shift+M | Go to Coordinate, open Map actions |
| Map | Ctrl/Cmd+A, Escape | Select up to 512 loaded entities, clear selection or cancel a drag |
| Map | H, V, Enter | Pan tool, Box Select, focus selected entity in Inspector |
| Map | E, P | Edit the current authorized Debug Observer or Player Observer |
| Player Control | Arrows or physical WASD, Escape | Hold to move the Sandbox MMO player, release keys to stop, exit with Escape |
| AOI editing | Physical brackets | Adjust the active dimension. Shift multiplies the step by ten. Alt uses one tenth of the step |
| AOI editing | Enter, Escape | Submit or cancel the draft |
| Replay | Space, Left/Right | Play or pause, seek by one frame. Shift+Left/Right seeks by ten frames |
| Inspector, Timeline | F | Focus entity search or the event filter |
| Inspector | E | Open events for the selected entity |
| Timeline | Up/Down | Select the preceding or following event |

Middle drag pans. Space+left drag temporarily pans with either map tool. Select mode supports box selection. Shift+click extends selection. Ctrl/Cmd+click toggles selection. The wheel zooms around the pointer by default. Horizontal trackpad motion pans and pinch zooms. Use Navigation Settings to change pan direction, camera speed, zoom sensitivity, and smooth zoom. Layer actions are searchable and can be bound in Keymap Settings.

See [verification evidence](verification-evidence.md#e14-studio-键位与输入上下文) and the [acceptance matrix](acceptance-matrix.md) for verified browsers and Runtime modes.

## 地图鼠标操作

左键选择实体。Shift 加左键扩展选区，Ctrl/Cmd 加左键切换实体的选中状态。**Select** 工具允许框选，**Pan** 保留左键拖动平移。中键拖动或在画布获得焦点后按住 Space 再用左键拖动，可以临时平移。放开后继续使用原工具。Space 临时平移可在 Keymap Settings 修改。按键在回放区域仍可用于播放。

### 地图上下文菜单

探索模式下，右键或 Shift+M 打开地图操作。指针打开时使用实际点中的实体或地图坐标。方向键选择操作，Enter 执行，Esc 关闭并返回地图焦点。双击实际实体标记可选中并聚焦。菜单沿用导航操作的能力限制。Shift+M 保留浏览器对 F10 的处理，遇到已有自定义快捷键时优先保留用户设置。

In Explore mode, right-click or press Shift+M to open Map actions. Use the arrow keys to move through the menu, Enter to choose, and Escape to return focus to the map. Double-click a rendered entity to select and focus it.

### 地图导航偏好

通过 **Commands → Navigation Settings** 或 **Shortcuts → Navigation Settings** 打开设置。默认垂直滚动缩放，横向滚动、双轴滚动和 Shift 加滚轮平移。切换 **Vertical wheel and scroll** 为 Pan 可用垂直滚动平移。支持浏览器捏合的 Ctrl 修饰滚动继续以光标为锚点缩放。操作受 AOI 编辑、游戏控制和弹窗上下文隔离。

在同一设置中调整键盘相机速度、缩放灵敏度和指针平移灵敏度，也可启用反向平移和 **Smooth zoom**。只将配置保存在当前浏览器。系统减少动态效果启用时直接缩放。复验使用真实 Chromium 滚动、修饰键和 Runtime 视口结果。

### 地图菜单 / Map actions

地图工具栏的 **Map actions**、右键及对应快捷键共用一个菜单。可以缩放、适配世界、定位、选择已加载实体或清空。菜单项使用当前键盘映射显示操作提示。已加载实体最多一次选择 512 个。混合聚合视图中的批量选择仅覆盖局部实时详细视口。

The toolbar menu, canvas context menu, and map shortcut share the same actions. Zooming, selecting loaded entities, and clearing the selection are available without a keyboard. Batch selection is bounded to 512 loaded entities and respects the local detail window in mixed mode.

### Panel focus and pointer capture / 面板焦点与指针捕获

在地图按 Enter，焦点进入选中实体的 Inspector。Inspector 内 F 聚焦实体搜索，E 显示选中实体的事件。Timeline 内方向键选择上一条或下一条事件，F 聚焦筛选。模态优先于文本输入与活跃面板，AOI 编辑早于普通地图导航。右键和键盘地图菜单调用同一个动作。模态接管焦点时释放浏览器的指针捕获及地图拖动。

Map Enter focuses the selected entity in the Inspector. Within the Inspector, F focuses entity search and E opens selected-entity events. Within the Timeline, Up/Down selects events and F focuses its filter. Right-click and the map-menu shortcut dispatch the same action. Opening a modal releases the captured pointer and cancels the map gesture.

### Debug Observer commands / Debug Observer 命令

In the Command Palette, **Create Debug Observer** and **Close Debug Observer** use the selected Inspector and its current World, Space, and source. The scoped Observer list must be ready. Use Keymap Settings to bind either action. Production prompts to confirm the target before it closes an authorized lease.

命令面板、Inspector 按钮和自定义键位共用权限、目录、上下文和修订检查。关闭 Production 临时租约需要在原确认框确认目标。实际隔离部署的验收详见 E162。


## 操作元数据

快捷键设置显示动作所需的运行时能力、权限和适用的确认条件。菜单、键盘和命令面板使用同一个可用性判断及执行入口。连续摄像机平移由帧时钟驱动。临时平移和 Player Control 维护按住状态。应用 AOI、关闭调试观察者及切换图层每次按下只执行一次。Production 的 Player AOI 写入沿用会话、修订与确认检查，关闭 Debug Observer 仍经过确认。


地图图层加入 Entity labels 和 Tile boundaries。实体标签显示真实 ID，较密集的详情视口只标当前焦点。瓦片边界适用于支持分层空间查询的连接，边界与密度各自独立。两者可以从图层面板或 Command Palette 切换，也能在 Keymap 中单独绑定。


Windows 原生快捷键验收由 Go CI 的 `studio-windows-input` 在 Windows 实际 Chromium 与 WorldFabric 进程中运行。覆盖 Ctrl 修饰键、浏览器保留组合、改绑、地图速度、坐标跳转及有限全选。已通过独立 Windows 原生 Chromium 验收，见 E280。

The `studio-windows-input` job starts the real Studio and Runtime on Windows and runs the native Chromium input checks. Native Chromium checks also passed on the dedicated Windows test host. See E280.

F 定位主选实体并保留缩放。Shift+F 框住当前选择集合，与 Fit selection 使用同一操作。已占用 Shift+F 的用户绑定优先。

F centers the primary selection at the current zoom. Shift+F fits the selected entities using the same action as Fit selection. Saved Shift+F assignments take precedence.

F2 为命令面板备用键，已经占用 F2 的用户绑定优先。保留 Ctrl/Cmd+Shift+P 的浏览器行为。图层可通过命令面板搜索，或在 Keymap 中绑定。

F2 opens the Command Palette when it is available in the current keymap. Saved F2 assignments take precedence. The browser retains Ctrl/Cmd+Shift+P. Layer actions are searchable and rebindable.

### 实机触控板验收

构建 Studio 后，执行 `WF_STUDIO_NATIVE_TRACKPAD_E2E=1 npm --prefix web/studio run e2e -- tests/native-trackpad.spec.ts --headed --workers=1`。根据窗口提示在地图中央双指横移，再做捏合或张开。测试本身只监听真实浏览器收到的手势并核对摄像机。Mac 实机结果及截图见 E281。

### 系统键盘布局验收 / System keyboard layout

Studio 默认地图方向键识别物理位置。在法语 AZERTY 下，美式 `A` 的位置报告 `KeyA`，输入字符是 `q`。如果将向左平移自定义为字符 `A`，AZERTY 上应按实际输入 `a` 的键。专项验收覆盖实际 X11 系统布局、按下、释放和重绑，见 [E341](verification-evidence.md#e341-linux-原生-azerty-物理与字符键位)。

Native layout verification uses Chromium, XTEST, and XKB on an isolated X11 desktop. The test loads the actual MMO Sandbox and observes browser input and camera coordinates.

在含 Xvfb、Openbox、xdotool 和 XKB 法语布局的 Linux 下，从仓库根目录执行。使用独立显示器，避免更改正在使用的桌面键位。可选的 `WF_STUDIO_TEST_CHROMIUM` 指定系统 Chromium 路径，缺省时使用 Playwright 已安装的浏览器。

```sh
make studio-build
export DISPLAY=:99
Xvfb "$DISPLAY" -screen 0 1440x950x24 -nolisten tcp -noreset &
display_pid=$!
trap 'kill "$display_pid" 2>/dev/null || true' EXIT
for attempt in 1 2 3 4 5; do
  if xdotool getdisplaygeometry >/dev/null 2>&1; then break; fi
  sleep 1
done
xdotool getdisplaygeometry
openbox &
setxkbmap -layout fr -model pc105
setxkbmap -query
cd web/studio
WF_STUDIO_NATIVE_KEYBOARD_LAYOUT_E2E=1 npx playwright test \
  --config playwright.native-keyboard.config.ts --repeat-each=3
```

地图和状态栏的游标坐标共用渲染器的帧回调。状态栏保留简明精度，地图显示较高精度的世界坐标。指针离开地图或当前画布卸载后清除坐标。状态栏的业务状态继续由 React 订阅。 [真实浏览器提交对照](verification-evidence.md#e351-指针坐标的-react-提交对照)

The map and status bar update their cursor coordinates in the same rendering callback. Leaving the canvas clears the coordinate, and keyboard navigation keeps the same map focus and selection behavior.

### 编辑器交互取舍 / Editor interaction choices

面向 2D 世界，导航采用编辑器常见的聚焦、缩放、拖动和画布捕获。鼠标指针操作结合地图工具的视口与书签。动作和快捷键允许用户选择视图、选择和导航策略。Playground 的游戏行为由已明确进入的控制上下文或正式行军按钮触发。常用开发操作可通过命令面板搜索，并复用其他入口的权限和确认。契约列出的已有编辑器、地图与 IDE 属于交互参考。

In the same test session the browser can switch between pointer drag, horizontal wheel navigation and keyboard zoom. The SLG map menu and the explicit March action have separate inputs. [Actual input verification](verification-evidence.md#e355-同一真实地图的输入切换及命令隔离)
