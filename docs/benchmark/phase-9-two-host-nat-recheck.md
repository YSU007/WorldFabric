# 双物理主机接管与十分钟容量复测

Mac 与 Windows 为独立物理宿主。Windows 的 Linux 容器运行在专用 Hyper-V 虚机。外部交换机上的这台虚机发出了 DHCP 请求，测试期间未取得可用 IPv4。虚机接回 Default Switch 后，Mac 在独立 Docker 网络上通过 SSH 转发访问 Windows 的 etcd 和 Worker。转发保留端到端 TLS。Windows 虚机通过 Mac 的私有发布地址连接 Mac。Mac 的 Raft 流量、Worker 的存储访问及 Gateway 到西区 Worker 的引导流量使用 Compose 内部 DNS。 [NAT 部署配置](../../deployments/ha/two-host/README.md#windows-linux-虚机只能使用-nat-时)

## 双机功能和故障

在普通布局上，已完成跨机观察和按位置移交。Bot 完成 15/15 轮及 120 次输入，应用错误为零。独立存储读取证明权威从 `west` 移交到 `east`，Epoch 从 1 增至 2，移交命令的持久回执与新权威一致。该轮开启 18 Hz 门槛，最慢 Worker 为 7.449106 Hz，整体节拍验收未通过。

按位置移交组启用范围工作索引、带修订证明的读取、移交批次、目标提交及速度确认复用后，复测通过同一门槛。15/15 轮均在时隙内完成，120 次输入无应用错误，最慢 Worker 为 19.121988 Hz。两轮均使用同一引擎二进制构建，测试世界和网络部署各自独立。调优复测实体的持久回执再次确认 Epoch 从 1 增至 2。轮次、节拍和回执已用两种方式验证。

使用另一个紧凑布局测试世界，先将 etcd 领导权转到 Windows，再对 Windows 上的 `east` 和 `etcd-c` 容器发送 SIGKILL。原集群的 Mac 投票成员选出新 Leader。两名存活成员各向原集群写入一条新值，并从另一名成员读回。Mac 上的 `spare-east` 接管原 Cell，Epoch 从 1 增至 2。原 Gateway 会话恢复观察和输入，两条已确认回执均保留，新回执由备用权威提交。恢复观测上界为 13.974941821 秒，计时起点为故障许可。恢复窗口和回执已用验收器与独立原始样本复算两种方式验证。隔离测试使用 9 秒成员租约。

故障对象为 Windows 侧测试容器组，Windows 物理宿主保持运行。两个 Mac 投票成员构成 Windows 侧退出后的多数派。支持任意一台物理主机退出后继续写入，需要第三个独立故障域参与投票。

## 持久化容量

10,000 实体，1,000 个运动者和 1,000 个观察者，8 个 Worker 和 3 个 etcd 3.7.1 投票成员。每次正式窗口为 600 秒，按 5 秒固定时隙发压，设置 20 Hz Tick。正式门槛要求完成 120 轮、时隙内执行、最大启动延迟 250 毫秒、输入与观察计数完整、应用错误为零且最慢 Worker 不低于 18 Hz。下表含每轮实际行为。不同介质、构建和主机间的样本用于诊断。同一测试期间的快照、冷数据和环境仍会影响结果。

| 环境及配置 | 完成轮次 | 输入请求 | 应用错误 | 最慢成功 Tick |
|---|---:|---:|---:|---:|
| Mac Linux 普通 Btrfs，紧凑页，保留 30 秒 | 108/120 | 108,016 | 17 | 12.886486 Hz |
| Mac Linux 普通 Btrfs，规范行预读，保留 60 秒 | 81/120 | 81,205 | 28 | 8.801410 Hz |
| Mac Linux 普通 Btrfs，紧凑页与确认复用，保留 30 秒 | 99/120 | 99,051 | 16 | 10.808573 Hz |
| Mac Linux Btrfs NOCOW，紧凑页与确认复用，保留 30 秒 | 119/120 | 119,918 | 16 | 13.706145 Hz |
| Mac Linux Btrfs NOCOW，另启用基行修订提示，保留 30 秒 | 119/120 | 120,000 | 1 | 15.623882 Hz |
| Windows Hyper-V Linux ext4，紧凑页与确认复用，保留 30 秒 | 94/120 | 94,726 | 34 | 10.108831 Hz |

已完成的六个十分钟窗口均未通过。紧凑页确认复用的原生 etcd 回归验证命中时一次比较提交，旧物理页、基行或成员租约均无法产生新回执。现有样本没有证明该优化足以支撑十分钟容量。NOCOW 在新建的独立测试卷上启用，etcd 仍执行同步写入，文件系统该选项的代价见复测方法。轮次和请求通过报告与调度文件交叉验证，Worker 节拍通过原始样本的相邻增量与计数首末比对，已用两种方式验证。 [复测方法](methodology.md) · [采样摘要和摘要校验值](phase-9-two-host-nat-recheck.json)

Windows 宿主的 Hyper-V 来宾使用 8 vCPU 和 10 GiB 配置，在 ext4 上运行原生 Linux amd64 容器。首轮进程总时限为 720 秒。已记录正式负载开始标记，进程在输出完整正式报告前达到总时限。该轮保留部分采样，容量判定为未完成。第二轮复用同一组二进制，仅用 `--mmo-setup-budget-seconds 240` 延长建档和收尾预算，正式 600 秒窗口完整。两次启动使用独立 ext4 数据与 WAL 卷。第二轮低于 18 Hz 且固定供给不足。

基行修订提示启用后，120 秒样本完成 24/24 轮和 24,000 次输入，应用错误为零。最慢 Worker 为 17.349685 Hz，有一轮超出时隙。十分钟样本中，同一慢节点的平均采样为 37.289 ms，平均运动提交为 22.762 ms。采样已包含 Tick 的锁等待。独立十分钟对照的两项分别为 43.733 ms 和 26.797 ms。两轮各一份样本，宿主负载存在时间变化。基行提示保存在 `research/compact-motion-base-hints`，继续使用原有写入围栏。

全库短测、短竞态、`go vet` 和 Python 工具及部署测试通过。全量 `go test ./...` 在分布式包的 10 分钟总时限结束，计时结束时运行的 `TestSupplierReplicaLeasesFollowNativeGatewayObservers` 单独复跑通过。

普通卷复现时在干净源码检出使用经过校验的 Linux arm64 etcd 3.7.1，生成新的输出目录。NOCOW 组在两条命令同时增加 `--btrfs-nocow`。省略驱动的 `--durable-motion-ack-velocity` 可关闭确认复用。

```sh
python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$dwe_etcd" \
  --output "$dwe_output" --mode durable-cross-10k --mmo-duration-seconds 600 \
  --etcd-retention-seconds 30 --etcd-quota-backend-bytes 6442450944 \
  --etcd-leader-read-preference --durable-motion-ack-velocity \
  --durable-sticky-ownership --compare-motion-pages --sticky-motion-pages --sticky-motion-marker-delta
python3 -B tools/verify_wal_media.py "$dwe_output" "$dwe_output/verified.json" A1 \
  --mode durable-cross-10k --mmo-duration-seconds 600 --durable-sticky-ownership \
  --compare-motion-pages --sticky-motion-pages --sticky-motion-marker-delta
```
