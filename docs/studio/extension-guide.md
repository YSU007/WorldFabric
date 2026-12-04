# WorldFabric Studio 扩展指南

## 项目场景目录

Sandbox Test Lab、wfctl 和无浏览器 studiod 验证支持同一份本地 JSON 目录。目录由启动参数指定并在启动时读取，执行器为每次测试创建独立 Runtime，并以 Management API 检查实际实体状态、原生事件和指标。内置场景和项目场景使用同一个报告结构。

以下命令使用随仓库提供的 [东向移交场景](../../scenario/standard/testdata/project-catalog.json)。

```sh
catalog=scenario/standard/testdata/project-catalog.json
go run ./cmd/wfctl scenarios list -catalog "$catalog"
go run ./cmd/wfctl scenarios run -catalog "$catalog" -id project-east-crossing
go run ./cmd/studiod -verify-scenario project-east-crossing -scenario-catalog "$catalog"
make studio-build
go run ./cmd/studiod -sandbox -scenario mmo-seamless -scenario-catalog "$catalog"
```

启动后在 Test Lab 选择 **Project eastward crossing**。结果包含真实实例、执行步骤、清理状态、原生权威事件和 Runtime 指标。

目录采用 `schemaVersion: "v1"`，顶层为 `cases` 数组。每项定义包括 `id`、`name`、`base` 和有序的 `steps`。`base` 选取 `mmo-seamless`、`slg-march` 或 `slg-sticky`，并继承其 Profile 和所需能力。可通过 `requires` 声明最多 16 个额外能力。执行器在实际 Runtime 完成能力发现后执行检查，缺少所需能力时报告 Blocked，并保留清理结果。当前支持以下步骤。

| 步骤 | 参数 | 执行 |
|---|---|---|
| `input` | `vector` 包含 `X`、`Y` | MMO 设置运动向量，SLG 向世界坐标行军 |
| `await-spatial` | `cell` 为 `east` 或 `west`，可选 `timeoutMs` | 通过 Management 查询等待实际空间 Cell，默认四秒 |
| `assert-authority` | `cell`、`epoch` 为 `same` 或 `advanced` | 校验同一实体的权威 Cell 和 Epoch |
| `assert-native` | `event` 为支持的原生类型 | 在测试游标之后检查该实体的 Runtime 事件 |
| `assert-progress` | 无额外参数 | 核对 Runtime 实体数和逻辑模拟时间 |

项目用例还可声明以下启动参数。

| 字段 | 约束与作用 |
|---|---|
| `description`、`tags` | 说明最多 300 字节，最多 8 个唯一短标签。Test Lab 和工具目录显示元数据 |
| `timeoutMs` | 整个用例运行预算，100 至 30,000 ms，省略使用 10,000 ms |
| `requiredResources` | 可选 `minSpaces`、`minCells`、`minEntities`。从真实 Management 检查最小资源前置条件，未达到时在游戏命令前报告 Blocked |
| `seed` | 十进制 uint64 字符串。对初始 Y 坐标应用固定 PRNG 采样，偏移绝对值小于 1 |
| `initialState.actorPosition` | 初始角色坐标。X 为 -28 至 -3，Y 为 -15 至 15，位于西侧可用区 |
| `configuration.mmoAOIRadius` | MMO 玩家实际 AOI 半径，2 至 32 |
| `configuration.slgMarchSpeed` | SLG 路线输入速度，1 至 32。后续 `assert-march-speed` 可检查一条尚在运行的权威路线 |

报告从实际实体检查中保留出生位置，从玩家视角读取 AOI 实际可见数。相同种子约束初始化。调度确定性的适用范围见 [Replay](decisions/ADR-004-deterministic-local-replay.md)。

原生类型包括 `spatial.cell.changed`、`authority.local.changed`、`entity.state.changed`、`timer.fired`。目录大小上限为 64 KiB，每份最多 32 项，每项最多 16 步。每个项目用例 ID 唯一，步骤 ID 在用例内唯一。浏览器选择服务端已登记的用例 ID。项目目录权限由启动 Sandbox 或无浏览器验证的本地调用方管理。

顶层 `suites` 可登记最多 16 个项目测试套件。每项使用 `schemaVersion: "v1"`、唯一的 `id`、可读 `name` 和最多 32 个有序 `cases` ID。套件共用执行预算，默认至少 25 秒，按用例预算累加且上限两分钟。用例可引用当前目录或内置场景，每次执行均创建独立 Runtime。可在 Test Lab 的 **Suites** 选择，或通过以下命令在 CI 执行。

```sh
go run ./cmd/wfctl tests list -catalog "$catalog"
go run ./cmd/wfctl tests run -catalog "$catalog" -suite project-authority-regressions -junit /tmp/project-suite.xml
go run ./cmd/studiod -scenario-catalog "$catalog" -verify-suite project-authority-regressions
```

项目目录使用已实现的进程内 MMO 和 SLG 模板。自定义 Go 场景可直接通过 `scenario.NewRegistry` 注册 `scenario.Entry`。真实运行数据通过公开的 [Management API](../management-api/README.md) 读取，使用版本化的 `v1` 客户端和能力发现判断受支持的操作。

## 独立外部工具

[Python 客户端](../../examples/management_client/query.py) 通过 Runtime 的独立 v1 Management 监听读取能力、受权视口和受支持的原生事件。客户端使用能力响应确定实例、World、Space 和来源，验证返回范围及代际。输出 JSON 可供其他工具直接解析，实体等 64 位标识保持十进制字符串。需要访问生产监听时，按 [安全配置](security.md#生产-management-监听) 使用 Runtime 的独立访问凭据。示例运行如下。

```sh
python3 examples/management_client/query.py https://127.0.0.1:8443 \
  --ca server-ca.pem --cert client.pem --key client-key.pem --bearer-file viewer.token
```

本地字面值 loopback 开发监听可直接使用 HTTP。远程连接与凭据必须使用 TLS。示例拒绝自动重定向。真实双 Runtime 的 mTLS、实例隔离和 Chromium 回归见 [V84](verification-evidence.md)。

## 自定义 Profile

[Beacon Profile](../../examples/beacon_profile/main.go) 在独立进程中使用公开的 `engine/world` 和 `engine/profile`。它创建具有 `signal` 公共组件的 `survey-beacon` 实体，并通过 Runtime 定时器将信号从 `standby` 改为 `transmitting`。`management/local` 以 Profile 名称 `beacon` 发布规范实体、组件、权威和原生定时事件。Studio 根据能力显示工具视图。 独立 Profile 使用 `local.NewWithProfileVersion` 发布当前规则与公开字段契约的版本；不绑定时仍可使用 `local.New`。记录中分别保留实际 Runtime 构建版本和已声明的 Profile 版本。

```sh
go run ./examples/beacon_profile -listen 127.0.0.1:8123
# 在第二个终端运行
go run ./cmd/wfctl worlds list -runtime http://127.0.0.1:8123
go run ./cmd/wfctl entities inspect -runtime http://127.0.0.1:8123 -entity 1
go run ./cmd/wfctl events watch -runtime http://127.0.0.1:8123 -type timer.fired -entity 1 -pages 1
make studio-build
go run ./cmd/studiod -listen 127.0.0.1:8124 -runtime http://127.0.0.1:8123
```

Profile 可将与实体关联的公开观察扩展发布为自身负责版本的组件。Beacon 的 `signal` 通过实体详情和通用检查器读取，值来自实际 Runtime 的定时器。Studio 使用通用组件展示。组件数据格式由 Profile 文档定义，专有字段仍由 Runtime 执行公开选择。

宿主通过 `local.NewWithProfile` 注册有界自定义诊断。`ProfileOptions.Metrics` 每个宿主最多 16 项，名称采用小写字母、数字和下划线，并由适配器发布为 `profile.<profile>.<name>`。每项声明 Counter 或 Gauge、单位和读取器。读取器按实际 Space 读取 Runtime，在采样时提供十进制字符串和值的发生时间，支持并发与取消。无法读取时该样本缺省。名称由能力发现公开，指标、来源、作用域和样本时间在 Management v1、wfctl 和 Profiler 使用同一语义。

```sh
go run ./cmd/wfctl diagnostics -runtime http://127.0.0.1:8123
make studio-custom-profile-e2e
```

Beacon 的 `profile.beacon.transmitting` 根据同一实体的真实 `signal` 组件在待机和发送时返回 `0` 和 `1`。示例监听范围为本地 loopback。真实运行证据见 [V85 与 V105](verification-evidence.md#v105-profile-观察与诊断扩展)。

## 自动化客户端

自动化可通过 Management v1 和 wfctl 访问同一 Runtime。先读取能力和当前 InstanceID，再使用该实例及其 World、Space 发起后续查询。为脚本传入 `-instance` 可拒绝意外切换到其他实例。默认事件续读允许来源换代，重新建立游标并报告缺口。需要固定来源时显式传入实例。

| 任务 | 接口与结果 |
| --- | --- |
| 发现世界和权限 | `wfctl capabilities` 或 `wfctl worlds list`，输出当前端点的能力 JSON |
| 检查实体与权威 | `wfctl entities inspect -entity ID`，读取 `authorityWorker`、`authorityCell` 和 `epoch` |
| 读取命令回执 | `wfctl entities receipt -entity ID -command ID`，读取持久回执及 revision |
| 查询原生事件 | `wfctl events watch -type TYPE -pages N`，输出 NDJSON，沿用 `next` 和 `gap` 字段续读或重同步 |
| 分析真实调用 | 按事件的 `traceId` 执行 `wfctl traces inspect -trace ID`，读取 Span、持续时间及状态 |
| 检查节点和指标 | `wfctl diagnostics report -max-age 30s`，输出有版本的节点拓扑、指标样本新鲜度和可用存储报告 |
| 执行并读取场景结果 | `wfctl scenarios run -id ID` 或 `wfctl tests run -suite local-regressions -junit results.xml`，以 JSON 读取执行结果，可从同一次运行获得 JUnit |
| 分析负载实验 | `wfctl benchmark run -format json` 或 `-format csv`。`-studio-stream` 加入独立 Studio 和 WebSocket 采样 |
| 执行生产管理 | 按已授权能力使用 `wfctl admin cancel-topology` 或 `wfctl admin offload-authority`。显式指定实例、World、Space 和匹配确认。迁移的确认同时包含实体、源 Epoch 与目的 Worker/Cell。服务端按身份和动作校验并审计 |

单次命令向标准输出写 JSON；事件命令输出每行一页的 NDJSON。测试断言失败时仍读取标准输出中的步骤结果。CLI 退出状态为 `0` 成功、`1` 执行失败、`2` 命令用法错误、`130` 取消。未固定 `-instance` 的事件订阅会跨 Worker 进程重启续读并在 NDJSON 报告代际缺口。达到 `-timeout` 时输出已经消费的完整页并退出 `1`，收到 SIGINT 时退出 `130`。标准错误提供诊断文字。需要判断具体服务端失败类型时，从 Management v1 的 HTTP 错误 JSON 中读取 `code`。远程连接使用受信 CA，按配置提供凭据文件和 mTLS 客户端证书。 [Management v1](../management-api/README.md) · [独立 Python 读客户端](../../examples/management_client/query.py) · [安全及生产管理](security.md)

`wfctl diagnostics report` 首先固定同一个实例、World 和 Space。JSON 包含 `schemaVersion`、`instanceId`、`collectedAt` 及各数据段的 `status`。调用方可处理 `reported`、`partial`、`unsupported` 和 `unavailable`。指标保留数据源、实际采样时间和值，另列缺失指标、超过 `-max-age` 的过期样本、领先于报告机时钟的样本和缺少可验证来源的样本数。空值不代表零。读取失败的数据段带结构化原因。完成报告构建时退出 0；自动化应检查需要的数据段状态。`wfctl diagnostics` 继续输出原始指标数组。 [真实多节点验收](verification-evidence.md#v149-独立诊断报告和来源完整性)
