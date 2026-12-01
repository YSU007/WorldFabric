# 双机原生 MMO 容量夹具

Mac 原生 arm64 进程运行 `node-0` 至 `node-3`。Windows 原生 amd64 进程运行 `node-4` 至 `node-7`、Bot 和三个同步记录的 etcd 投票成员。Windows 的 Bot 和八个 Worker 的节拍采集共用该宿主时钟。该布局用于双机吞吐测试，Windows 整机退出时会失去存储多数派。

夹具使用三个独立 SSH 会话。控制会话交换共享配置和启动确认。存储会话只转发 Windows 的三个本地客户端端口，Raft 通信留在 Windows。Mesh 会话对 Windows 的四个业务端口做本地转发，并对 Mac 的四个业务端口和四个诊断端口做远程回环转发。所有实际监听地址和转发入口均为 IPv4 回环。运行要求现有 SSH 服务允许这两种转发。夹具启动及回收其创建的进程和转发。

最后一次采样完成后，Mac 向本机 Worker 发送 SIGTERM，并在 Windows 停止 etcd 前等待本机 Worker 退出。所有 Worker 共享 12 秒退出期限。仍在运行的 Worker 强制停止，夹具再用最多 3 秒回收并记录实际退出状态。Windows 进程沿用原夹具的回收方式。

## 准备

使用干净引擎源码提交 `bdd4b3bf372a90ae5637b3e575fbf9ffc9b64e15` 和 Go 1.27.1。Mac 和 Windows 分别使用 `darwin/arm64` 与 `windows/amd64`。构建加 `CGO_ENABLED=0`、`-trimpath` 和 `-buildvcs=true`。Windows 投票使用原夹具固定的官方 etcd 3.7.1 AMD64 ZIP。

复用已有 Windows SSH 固定主机密钥、专用登录密钥、合法的私有便携 CPython 目录和 Windows 构建产物。将此夹具的同一份 `tools/` 文件部署至 Mac 与 Windows。Windows 路径必须为绝对路径，运行输出目录必须是原生 Windows 用户临时目录下一个新的直接子目录。保留分盘基线时为 `--windows-backend-root` 输入独立的新 `I:\dwe-native-mmo-backend-…`，后端位置由原验证器检查。

```sh
python3 -B tools/capacity_native_split.py run --mode smoke \
  --output "$dwe_mac_run" --worldd "$dwe_mac_worldd" \
  --identity "$dwe_private_key" --known-hosts "$dwe_known_hosts" \
  --windows-host "$dwe_windows_ssh" --windows-python "$dwe_windows_python" \
  --windows-tool "$dwe_windows_split_tool" --windows-output "$dwe_windows_run" \
  --windows-worldd "$dwe_windows_worldd" --windows-bot "$dwe_windows_bot" \
  --windows-etcd-zip "$dwe_windows_etcd_zip" --windows-backend-root "$dwe_windows_backend"
```

冒烟使用 128 个实体、16 个移动者与 16 个观察者，且启动八个 Worker。正式试验改用新目录和 `--mode formal-10k`。正式发压与单 Windows `formal-10k` 的参数逐项一致，仍使用 100,000 实体、10,000 移动者、10,000 观察者、600 秒固定窗口和 20 Hz 目标。负载由原容量驱动生成。该试验新增了 SSH 转发开销。

固定放置对照可为 `run` 和 `verify` 同时添加 `--worker-placement mac-interior`。Mac 承载 `node-2` 至 `node-5`，Windows 承载 `node-0`、`node-1`、`node-6`、`node-7`。各 Worker 对应的 Cell 编号与空间边界沿用原计划，三个 etcd 投票成员继续运行在 Windows。默认 `contiguous` 使用本文开头的放置。验证器按所选放置核对启动握手、转发、监听者、进程资源与清理证据。

使用现有固定密钥 SFTP 下载完整 Windows 输出目录。通过原 Windows 验收器与额外的双机证据验证器离线复验。

```sh
python3 -B tools/capacity_native_split.py verify \
  --mac-evidence "$dwe_mac_run" --windows-evidence "$dwe_downloaded_windows_run" \
  --output "$dwe_verdict"
```

双机证据包含共享配置摘要、二进制架构与构建修订、各宿主直接观察到的监听者 PID、Worker Incarnation、转发后的 Worker 指标身份、两侧面对的 etcd ClusterID 与 MemberID 和进程回收状态。Windows 资源采样只记录本机进程。Mac 资源记录是窗口边界的进程快照。原 Windows 容量验收继续验证完整窗口、所有 Worker 节拍、错误和同步存储证据。

目前只有离线工具回归证据。双机原生冒烟、正式容量与实际传输成本待实测。
