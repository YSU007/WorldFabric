# Camera and coordinate system

World Explorer retains Runtime coordinates as double-precision values. The renderer subtracts the camera center before producing local canvas coordinates. Pixi receives these relative positions for drawing and hit testing. The Home action fits both axes against the actual viewport and retains a border. The lower zoom limit scales with the world fit. The upper limit preserves local inspection of large spaces, with an additional bound based on the precision available at the world's coordinate offsets.

地图使用世界坐标单位。已验证一个宽 1,000,000、高 250,000 世界单位的真实稀疏地图，位于 X=1e12、Y=−2e12 附近。Chromium 通过真实瓦片查看全图，在近景通过原有详细订阅读取实体，按 F 定位并通过地图命中，按 Home 返回全图。亚像素光标误差在初始大比例尺时可对应较大的世界距离，键盘缩放以画布中心精确定位。

专项复现见 [验证证据](verification-evidence.md#e09-大坐标真实浏览器验收)。

## 地图导航与书签

**Area** 适配 Runtime 拓扑报告的 Cell、使用 Space ChunkSize 的有符号网格坐标，或 Space 内输入的矩形区域。**Fit selection** 按已选实体的真实位置适配边界。**Go to** 和缩略图把主视图居中到目标坐标，保留缩放。缩略图的 Enter 打开坐标导航。按 Home 恢复全图。前后视图和区域命令都从工具栏及 Command Palette 调用同一摄像机。

在 **Area → Chunk** 输入坐标，可在具备能力及诊断权限的 Space 点击 **Read Chunk population**。结果是 Runtime 在该 Chunk 中实际采样的逻辑实体数。选择 **Fit area** 继续定位地图。输入变化后清除此前的结果。

Use **Area → Chunk** to look up a signed grid coordinate. **Read Chunk population** requests the current Runtime sample when the source and your grants permit it. The result includes its sample time. **Fit area** uses the same Chunk coordinates for camera navigation.

连续平移和滚轮缩放在操作结束后写入历史。上一步与下一步只在当前地图的摄像机历史内移动。上一步后进行新的导航会形成新分支。跟随实体的位置更新不会写入历史。每张地图最多保留 64 次视图。保存的是双精度中心和相对于视口适配比例的缩放，面板或浏览器窗口改变大小时仍使用同一比例。

**Bookmarks** 在当前浏览器来源内保存版本化偏好。书签按 Studio 连接、Runtime 实例、World 和 Space 隔离。在同一实例刷新页面后可以恢复。换到另一实例后，其书签列表独立。每个范围最多 16 项，浏览器内最多 96 项。达到浏览器上限时，加入新书签前会腾出其他范围最早创建的一项。保存的中心必须在当前 Space 内。用户可删除当前范围的书签。

地图导航更新现有观测订阅。书签、视图历史和缩略图都在 Studio 浏览器内运行。指针路由统一处理地图平移、框选和编辑手柄。可在 Preferences 设置平滑缩放、滚轮、平移速度和方向，尊重浏览器的 Reduced Motion。

验证范围见 [E19](verification-evidence.md#e19-摄像机导航与书签)。

## 录制摄像机

在 Observation Replay 开始录制前，可勾选 **Include map camera**。同一连接、实例、World 和 Space 的实际相机范围随视口帧或聚合帧保存。默认关闭，切换连接需重新选择，文本和按键不进入相机元数据。数据采用双精度世界坐标。回放以录制帧保存的范围构建只读地图，不依赖实时摄像机。旧档案和未开启此选项的录制仍展示 Space 概览。

Observation Replay can preserve the published camera bounds with each recorded observation frame. Enable **Include map camera** before starting. Playback uses these bounds for each frame and keeps live navigation separate.

### Large-coordinate durable Mesh / 持久 Mesh 大坐标

Two real Workers shared a sparse 1,000,000 × 250,000 Space offset near X = 10¹² and Y = −2 × 10¹². A real authority handoff preserved (1,000,000,500,001.125, −1,999,999,874,998.75) in the new Worker and moved one count between the adjacent committed tiles. A Management window 0.25 world units wide selected only that entity. Chromium fitted the entire Space, then requested a detailed view 14.78125 world units wide. It independently recovered the selected position at the map center and clicked the actual authoritative entity. See E142.

世界坐标仍为 Runtime 的双精度权威数据。浏览器定位和命中使用局部屏幕坐标，图层未收到全部详细实体。坐标以世界单位表示。


### 读数

地图底部以 World 单位显示摄像机中心和地图范围内的指针坐标。缩放倍数相对于当前画布的 Fit World 比例。鼠标离开、被取消或窗口失焦后清除指针坐标。坐标读数经浏览器动画帧合并，在现有地图坐标变换上计算，鼠标移动不会触发 React 工作台更新或发起 Runtime 请求。

The map footer displays the camera center and the pointer position in world units. Zoom is relative to Fit World for the current canvas. The pointer value clears outside the map, on cancellation, or on focus loss. Updates use the real camera transform and a coalesced animation frame.


### 方形世界和坐标边界 / Square Spaces and coordinate limits

独立 worldd 的观察示例支持 `-example-map-size`，可建立 64 到 1,000,000 世界单位边长的方形稀疏世界。四档真实浏览器验证了全图适配、平移、最小与近景缩放、越界坐标拒绝和实际实体命中。

```bash
go run ./cmd/worldd -management-listen 127.0.0.1:8091 -example-map-size 100000
WF_STUDIO_LARGE_COORDINATE_E2E=1 WF_STUDIO_EXAMPLE_MAP_SIZE=100000 npm --prefix web/studio run e2e -- --grep 'full coordinate range'
```

The managed example accepts an optional square side length in world units. The browser verification checks the authoritative bounds, fits the map, pans with a trusted browser pointer event, rejects a coordinate outside the Space, and selects a live entity at close zoom. See [E264](verification-evidence.md#e264-四档真实方形世界坐标和稀疏成本).
