# WorldFabric Studio

Studio 对接 WorldFabric Management API，用于观察运行中的世界、检查实体权威和执行隔离场景。支持进程内 Runtime、同机独立连接和多个同机 Worker。

## 启动

依赖 Go 1.23 或更高版本及 Node 22.12+、24 或 26。使用发行版本对应的 npm。

```sh
make studio
```

浏览器访问 `http://127.0.0.1:8090`。默认加载 MMO 场景。进入 Playground，点 East 后观察实体跨越 X = 0。检查器中的 Spatial Cell、Authority Cell 和 Epoch 分别反映空间归属和权威。用 Stop movement 停止移动。Player AOI 显示 Profile 实际返回的玩家可见集合。重置或卸载会结束场景运行。

在 Playground 中可加载 Living Strategy World 或 Spatial vs Authority。以 March 向东发起服务端规划的行军。检查器分别展示运行时存储锚点和 SLG Profile 的实时位置投影。Sticky 场景中的部队跨越边界时仍由原 Cell 持有权威。可暂停、恢复、改道和变速。

## 连接已运行实例

在独立终端启动启用了管理监听器的 Runtime。

```sh
go run ./cmd/worldd -management-listen 127.0.0.1:8092
```

另开终端。

```sh
make studio-build
web/studio/.build/studiod -runtime http://127.0.0.1:8092
```

此模式提供独立连接和只读观测。其他嵌入 World 的 Go 程序可用 `management/local.New` 和 `management/v1.Handler` 在单独监听器上公开同一接口。管理协议可由 CLI 和测试直接使用。 [Management API](../management-api/README.md)

## 多 Worker

依赖本机 `etcd`、`curl` 和 `nc`。该命令创建临时持久化目录，启动 Coordinator、两个 Worker、Gateway 和 Studio。退出时清理本次启动的进程与临时目录。

```sh
make studio-mesh
```

Studio 使用 `http://127.0.0.1:8090`，玩家 Gateway 使用 `http://127.0.0.1:8270`。可设置 `STUDIO_MESH_PORT` 更改 Studio 端口。独立连接时，为每个 Worker 启用自己的 `-management-listen` 并向 studiod 重复传入 `-runtime`。拓扑图列出实际 Cell 和 Worker 分配，Profiler 按已连接的 Worker 比较指标。跨节点整体验证见 [Studio 持久 Worker 测试](../../tests/distributed/studio_management_test.go)。

## 场景断言与回放

Sandbox 的 Test Lab 启动独立场景并生成断言结果，可导出 JSON。CLI 与工作台共用验证器，适合脱离浏览器运行。

```sh
web/studio/.build/studiod -verify-scenario mmo-seamless
web/studio/.build/studiod -verify-scenario slg-sticky
```

Replay 可录制当前视口及事件，打开同一轮录制或导入和导出 JSON。回放读取采样数据，不推进游戏模拟。录制到达大小或帧数上限时停止。

## 开发和验证

```sh
make studio-dev
make studio-test
make studio-build
(cd web/studio && ./node_modules/.bin/playwright install chromium)
make studio-e2e
```

`make studio-dev` 为浏览器提供热更新入口 `http://127.0.0.1:5173`。独立二进制在 `web/studio/.build/studiod`，部署时通过 `-assets` 指定 `web/studio/dist`。单独保留 Web 产物以共用生产和开发入口。

地图支持拖动、滚轮缩放和点击实体。按住 Shift 拖动框选。地图获得焦点后，H 切换平移，V 切换框选，F 适配世界，Esc 清除选择。检查器可拖动调整宽度，或在分隔线聚焦时用方向键调整。图层根据连接能力启用。

## 当前边界

- 进程内权威主体是逻辑 Cell。事件面板显示相邻采样中观察到的变化，采样间状态可能合并。
- 管理数据限公开组件，并按视口和工作预算裁剪。过密视口可缩小范围或用 Cell 过滤。地图上的 Chunk 密度基于当前载入实体。
- 远程生产身份、持续的持久迁移阶段订阅、浏览器故障注入和确定性模拟重放按后续阶段推进。

[架构](architecture.md) · [能力审计](capabilities.md) · [安全](security.md) · [实施状态](implementation-status.md)
