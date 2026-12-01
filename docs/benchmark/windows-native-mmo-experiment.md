# Windows 原生 NTFS MMO 容量实验

此工具使用同一引擎和工作量，独立记录 Windows amd64、NTFS、原生 Worker 与 etcd 进程的容量结果。Linux ext4 和 Btrfs 的既有验收仍由各自的验证器处理。

## 准备

用 Go 1.27.1 从干净的引擎提交 `3075f41c2a55ff8ecba3bd097628f90b18744fa8` 分别交叉构建可执行文件。工作树保持干净，在树外输出，保留构建标记。

```sh
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 GOTOOLCHAIN=local go build -trimpath -o /path/to/bundle/worldd.exe ./cmd/worldd
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 GOTOOLCHAIN=local go build -trimpath -o /path/to/bundle/bot.exe ./cmd/bot
go version -m /path/to/bundle/worldd.exe /path/to/bundle/bot.exe
```

在测试目录准备官方 Windows amd64 嵌入式 CPython 3.12 或更高版本、官方 etcd 3.7.1 Windows amd64 ZIP、两份预构建引擎可执行文件和本实验分支的 `tools/`。保留 Python 发布包的来源和 SHA-256。工具核验 etcd 原始 ZIP 的 SHA-256、二进制平台、版本和同步写默认值。运行无需安装 Go、Docker 或 Python，也无需修改配置环境。

## 先执行冒烟

在既有固定主机密钥的 Windows SSH 会话中，使用当前测试账户可写的目录。每次选择一个新的 `%TEMP%` 下的直接子目录。工具在进程启动前限制其 ACL，并将临时 backend 和 WAL 目录绑定到该测试目录，所有服务均监听 `127.0.0.1`。

```powershell
$bundle = (Resolve-Path .).Path
& "$bundle\python\python.exe" -X utf8 -B "$bundle\tools\capacity_windows_native.py" run --mode smoke --output "$env:TEMP\dwe-native-mmo-smoke" --worldd "$bundle\worldd.exe" --bot "$bundle\bot.exe" --etcd-zip "$bundle\etcd-v3.7.1-windows-amd64.zip"
```

冒烟使用三个投票成员、两个 Worker、128 个实体、16 个移动者和 16 个观察者，正式段为 15 秒。Windows 启动、三投票成员证据、有效观察和输入、Tick、WAL 同步采样、NTFS 元数据以及本次进程和临时存储退出都通过后，再跑正式场景。Windows Python 的进程超时路径可能硬停 Bot，因此中断时可能缺少 Bot 部分报告，仍视为失败。

## 执行正式组

用同一命令更换为 `--mode formal --output "$env:TEMP\dwe-native-mmo-formal"`。正式组使用 100,000 实体、5,000 个移动者、5,000 个观察者、八个 Worker、三个投票成员、原 600 秒与 5 秒时隙、每 Worker 最低 18 Hz。工具复用原等供给组的配置，包括 30 秒保留、6 GiB etcd backend 配额和 1,500 条 compaction batch。运行前用 `plan` 输出完整供给检查。正式库的 backend 与 WAL 都在宿主 NTFS，原 100k/600s 工况的供给、计数及同步持久化门槛一致。

```powershell
& "$bundle\python\python.exe" -X utf8 -B "$bundle\tools\capacity_windows_native.py" verify --mode formal --output "$env:TEMP\dwe-native-mmo-formal"
```

验收器可使用同一分支的 Python 工具对复制出的完整证据目录离线执行。核对三组 WAL 和 backend 的文件身份、实际 etcd 参数、投票成员、Bot 原始轮次与操作、每 Worker 的原始 Tick 采样、进程 CPU 与工作集和同步写观测。首次运行与复核分别保留 `verified-*.json` 与 `verified-*-recomputed.json`。此实验归属单宿主范围，当前只完成本机 Python 定向回归和正式计划交叉核对，实际 Windows 冒烟与容量结果待实测。

## 可选 backend 分盘对照

在支持 `--backend-root` 的独立实验构建中，可以将三个投票成员的 etcd `--data-dir` 放到 I 盘。原生数据库、Raft backend 元数据和快照随该目录移动。C 盘承载 WAL、证据、Worker 配置与 Bot 窗口标记。运行时构建、正式参数和同步持久化门槛沿用上面的方案。

对冒烟或正式运行增加 `--backend-root 'I:\dwe-native-mmo-backend-<token>'`。用本次独立标识替换 `<token>`。工具只创建 I 盘根上尚未存在的该命名目录，并限制读写 ACL。启动前确认 C 与 I 属于不同 Windows DiskNumber，均为本地可写 NVMe 上的 NTFS。两个测试根目录分别只授权当前账户，同时检查重解析点与实际文件归属。完成后工具核对原投票成员的数据库及 WAL，并在证据中记录清理的临时目录。

离线 `verify` 增加 `--separate-backend`。结果标记为独立 I 盘 backend 实验，同时保留三投票的实际同步写和原验收检查。没有 `--backend-root` 时沿用原有单盘运行路径。分盘代码只完成本机工具回归，Windows 冒烟与正式数据待实测。

## 10,000 玩家正式档

使用 `--mode formal-10k` 执行和核验同一档。总实体数为 100,000，移动玩家和观察者各 10,000。八个 Worker 仍以 20 Hz 运行，经过 600 秒、120 个五秒时隙，应各完成 1,200,000 次输入和观察。每 Worker 的最低 Tick 成功率为 18 Hz，启动偏差最多 250 ms，并要求所有轮次完成、无应用或 Tick 错误。三个 etcd 投票成员、同步 WAL、30 秒保留和 1,500 条 compaction batch 沿用原正式组。

`run` 可选 `--backend-root`。在 I 盘对照中，`verify` 同时指定 `--separate-backend`。每档使用新的测试目录。旧 `formal` 继续验证各 5,000 个移动者和观察者，`smoke` 保留原小负载。计划已通过离线对照与测试，10,000 玩家容量结果待实测。
