# 双机 MMO 的 I 盘存储对照

备用夹具在已有 Mac Bot 的 6+2 T-edge 工况增加 `--storage-on-i`。移动与观察仍各 10,000，正式窗口为 600 秒，八个 Worker 保持 20 Hz 配置和 18 Hz 成功节拍门槛。三票 etcd 的同步配置、压缩参数、运行时构建和业务门槛沿用同一基线。

Windows 运行目录仍为当前账户 C 盘 TEMP 的新子目录。基线的数据库留在 I 盘，试验把 WAL 移到 I 盘同一物理 NVMe 的独立目录。夹具从原运行号生成 `I:\dwe-native-mmo-backend-<32 位十六进制运行号>` 和 `I:\dwe-native-mmo-wal-<同一运行号>`。两个路径分别创建、验证私有 ACL 与无重解析点，并留存三个成员各自数据库和 WAL 文件的前后证据。运行结束后按此次成功创建的目录清理。

- 启动沿用 Mac Bot 夹具的 `run` 参数，移除 `--windows-backend-root`，加 `--storage-on-i`。先以 `--mode smoke-t-edges` 验证存储证据，再用 `--mode formal-10k-t-edges` 复测正式供给。
- 离线核验沿用 `verify --worker-placement mac-six --persistent-samplers --mac-bot` 加 `--storage-on-i`。在存储门槛报告检查 `storage_on_i`、`mounts.placement.roots`、`mounts.placement.acls` 和 `mounts.after`。数据库和 WAL 的记录应指向同一个 I 盘设备，各成员文件标识应独立。

该夹具的双机冒烟和容量结果待实测。

## H 盘 WAL 对照

在同一基础工况，`--wal-on-h` 记录 H 盘物理磁盘 2 的 WAL、I 盘物理磁盘 0 的后端和 C 盘物理磁盘 3 的运行目录。H 盘需经分区、NTFS 卷、RAID 控制器上的磁盘记录，以及唯一匹配的健康 SSD 物理记录交叉确认。后端路径沿用 I 盘命名，WAL 目录从同一运行号构造在 H 盘。三个私有目录、三个投票成员的文件以及物理设备身份均有独立前后证据。

启动和离线核验均改用 `--wal-on-h`，保留 `--mac-bot --worker-placement mac-six --persistent-samplers`，省略 `--storage-on-i` 和单独的后端参数。Windows 核验报告输出 `wal_on_h` 和 `mounts.placement`。H 盘工况的实机结果待测。

## 原生 etcd KV 备选

`--etcd-native-kv` 只与 H 盘 WAL 的原 Mac Bot 工况搭配。Worker 使用提交 `47f928e1e4845b405d415ee58e686bb082edf8bf` 的两个架构构建，Bot 继续使用原 `bdd4b3b` 构建。Go 供给器、容量门槛和三个同步投票成员的设置保持原值。

以 Go 1.27.1 在干净的 Worker 源码检出中，分别为 `darwin/arm64` 和 `windows/amd64` 构建 `./cmd/worldd`，设置 `CGO_ENABLED=0`，使用 `-trimpath -mod=readonly -modfile=etcdgrpc.mod -tags=etcdgrpc`。在两个架构的 Worker 可执行文件旁放同一份 `native-kv-build.json`。其中 `commit` 为完整 Worker 提交，`worldd_build_flags` 按顺序保存后三个构建参数，`worldd_sha256` 按两个架构名称记录实际生成的二进制哈希。

启动和离线核验在原 H-WAL 命令上增加 `--etcd-native-kv`。核验比较两个架构的构建收据并检查实际二进制。每个 Worker 的前后原始指标都须显示原生 KV 已启用，并且精确读取与写入的请求计数均为正增量。计数记录的是派发到原生接口的请求。性能和错误门槛仍由正式容量报告独立验证。

原 Bot 严格拒绝新的 Worker 专用字段。启用此选项时，Mac 控制器从原共享配置生成私有 Bot 视图，唯一移除项是 `etcd_native_kv`。Worker 原配置和摘要保留。Windows 控制器从同一配置独立计算 Bot 视图摘要，离线验收要求两份摘要一致。证据只保留原配置摘要、Bot 视图摘要和移除的字段名。Bot 视图和原配置随私有运行目录清理。

## 5 ms 压缩批间隔对照

在同一个 H-WAL Mac Bot 工况的启动和离线验收中均可显式加 `--compaction-sleep-5ms`。容量命令仅增加 `--etcd-compaction-sleep-ms 5`，三个投票成员分别以 `--compaction-sleep-interval 5ms` 启动。冒烟保留默认批大小，正式窗口保留 1,500 项批大小。两类窗口均保留 30 秒 MVCC 历史、同步 WAL、原供给及节拍门槛。JSON 网关和原生 KV 各自可独立验证该对照。
