# Studio 部署

在仓库根目录运行命令。Go 版本按 `go.mod`，Node 版本按 `web/studio/package.json`，Web 依赖以锁文件为准。多进程夹具通过 PATH 查找 etcd，并需要 `curl` 和 `nc`。浏览器验收使用项目 Playwright 的 Chromium。

```sh
make studio-build
npm --prefix web/studio exec -- playwright install chromium
```

构建产物为 `web/studio/.build/studiod` 和 `web/studio/dist/`。从同一源码以及同版本工具链构建，可按文件内容复核。部署到其他目录时用 `-assets` 指向复制后的 `dist`。

使用同一源码快照，在两个独立目录重复运行 `make studio-build`。在两次构建的 OS、CPU 架构、Go、Node 和 npm 一致时，用以下命令核对产物，其中 `first` 和 `second` 是两份工作树的绝对路径。

```sh
cmp "$first/web/studio/.build/studiod" "$second/web/studio/.build/studiod"
diff -r "$first/web/studio/dist" "$second/web/studio/dist"
```

## 本地和独立连接

| 目标 | 命令 | 访问 |
| --- | --- | --- |
| 前端开发 | `make studio-dev` | Vite `http://127.0.0.1:5173`，管理请求代理至 8090 |
| 内嵌 Runtime | `make studio` | `http://127.0.0.1:8090`，Sandbox 加载 MMO |
| 真实持久多 Worker | `make studio-mesh` | Studio 8090，玩家 Gateway 8270 |
| 隔离 Chaos 实验 | `make studio-chaos` | Studio 8090，按实验创建临时 etcd 和受管 Worker |

连接已运行的本机 Runtime 时，在独立终端启动其管理监听并将 Studio 连接到相同 Origin。

```sh
go run ./cmd/worldd -management-listen 127.0.0.1:8092
```

```sh
web/studio/.build/studiod -listen 127.0.0.1:8090 -assets web/studio/dist \
  -runtime http://127.0.0.1:8092
curl --fail --silent http://127.0.0.1:8090/studio/v1/capabilities
```

确认能力响应的 World、Space 与目标 Runtime 相符。启动多个本机 Worker 的手工接入可重复传入 `-runtime`。本机持久启动脚本带独立 Coordinator、Gateway 和临时存储，退出会清理受管进程与临时目录。 `make studio-ephemeral-mesh-e2e` 用固定非持久双 Worker 核对启动、观测与节点换代。

## 受保护的生产连接

使用独立 Management HTTPS 监听、浏览器 mTLS、受信服务端证书及受保护的凭据文件。按每个浏览器主体和上游连接授权。部署配置、监听、凭据和操作权限见 [生产安全配置](security.md#production-studio)。独立 Studio 进程使用以下启动形式。

```sh
web/studio/.build/studiod -listen 127.0.0.1:8444 -assets web/studio/dist \
  -production-config studio.json
```

远程连接显式选择可达的监听 IP，并为浏览器使用覆盖该地址的证书。生产系统默认只读。需要写入时，在受支持的独立 Worker 和 Studio 两层授予同一明确操作。保持审计目录的持久性和独占写入。验证接入及授权时，在隔离测试环境运行对应入口。

```sh
make studio-production-e2e
make studio-remote-e2e
make studio-production-clusters-e2e
make studio-production-control-e2e
```

生产测试使用隔离进程和临时证书。远程验收需要 Docker 及本地镜像 `python:3.13-alpine`，会在无宿主端口映射的内部网桥中启动独立 Runtime、Studio 与 Viewer。真实部署须提供自己的证书、网络与存储配置。受支持的控制范围和动作失败语义参见 [Management API](../management-api/README.md#受保护的生产监听)。

## 运行验证

```sh
make studio-test
make studio-e2e
make studio-mesh-e2e
make studio-worker-recovery-e2e
make studio-chaos-test
make studio-benchmark
```

性能、长时及高资源运行的参数见 [性能预算](performance-budget.md)。实际部署验收及已知覆盖见 [验收证据](verification-evidence.md)。

## 资源专项持续集成

常规 Go CI 使用 `make verify GO_TEST_TIMEOUT=30m`。长时实验和可选百万实体由 Studio extended verification 工作流的手工入口提供。选择 `stability` 会在独立运行器并行运行半小时 Go 与 Chromium 观察实验，上传各自的原始采样报告和持续时间、资源释放的独立校验结果。选择 `million-entities` 会运行固定可见范围下的真实 Runtime、Management 和 Studio WebSocket 容量对照。其本地复现和硬件条件见 [性能预算](performance-budget.md)。当前冻结源码仍需托管运行器可读取后，才能验证托管执行和产物上传。

## Deployment in English

Run the commands from the repository root. Use the Go version from `go.mod` and a Node version supported by `web/studio/package.json`. `make studio-build` installs locked Web dependencies and produces `web/studio/.build/studiod` and `web/studio/dist/`. Pass the deployed Web directory with `-assets`.

Use `make studio-dev` for the Vite development server, `make studio` for an embedded Sandbox Runtime, `make studio-mesh` for a disposable persistent cluster, or `make studio-chaos` for managed experiments. The last two use an etcd executable on PATH. For an existing Runtime, start its separate Management listener and pass its origin to `studiod -runtime`. Check `/studio/v1/capabilities` for the expected World and Space.

For Production, follow the separate HTTPS Management and browser mTLS configuration. Start `studiod` with `-production-config`. Grant each browser principal only its designated connections and assign a separate upstream credential for explicit control actions. Run the Production targets above with disposable processes to verify observation, isolation and authorized Runtime operations. [Security configuration](security.md#production-studio) · [Verification evidence](verification-evidence.md)

The **Studio extended verification** workflow provides manual stability and one-million-entity runs. The stability option runs the Go and Chromium lifecycle experiments on separate runners. The capacity option runs the bounded viewport workload. The stability jobs upload each raw report and its validated duration and resource summary. The capacity job uploads its benchmark output. [Performance budgets and reproduction commands](performance-budget.md)
