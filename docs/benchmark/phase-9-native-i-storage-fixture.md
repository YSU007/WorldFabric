# 双机 MMO 的 I 盘存储对照

备用夹具在已有 Mac Bot 的 6+2 T-edge 工况增加 `--storage-on-i`。移动与观察仍各 10,000，正式窗口为 600 秒，八个 Worker 保持 20 Hz 配置和 18 Hz 成功节拍门槛。三票 etcd 的同步配置、压缩参数、运行时构建和业务门槛沿用同一基线。

Windows 运行目录仍为当前账户 C 盘 TEMP 的新子目录。基线的数据库留在 I 盘，试验把 WAL 移到 I 盘同一物理 NVMe 的独立目录。夹具从原运行号生成 `I:\dwe-native-mmo-backend-<32 位十六进制运行号>` 和 `I:\dwe-native-mmo-wal-<同一运行号>`。两个路径分别创建、验证私有 ACL 与无重解析点，并留存三个成员各自数据库和 WAL 文件的前后证据。运行结束后按此次成功创建的目录清理。

- 启动沿用 Mac Bot 夹具的 `run` 参数，移除 `--windows-backend-root`，加 `--storage-on-i`。先以 `--mode smoke-t-edges` 验证存储证据，再用 `--mode formal-10k-t-edges` 复测正式供给。
- 离线核验沿用 `verify --worker-placement mac-six --persistent-samplers --mac-bot` 加 `--storage-on-i`。在存储门槛报告检查 `storage_on_i`、`mounts.placement.roots`、`mounts.placement.acls` 和 `mounts.after`。数据库和 WAL 的记录应指向同一个 I 盘设备，各成员文件标识应独立。

该夹具的双机冒烟和容量结果待实测。

## H 盘 WAL 对照

在同一基础工况，`--wal-on-h` 记录 H 盘物理磁盘 2 的 WAL、I 盘物理磁盘 0 的后端和 C 盘物理磁盘 3 的运行目录。H 盘需经分区、NTFS 卷、RAID 控制器上的磁盘记录，以及唯一匹配的健康 SSD 物理记录交叉确认。后端路径沿用 I 盘命名，WAL 目录从同一运行号构造在 H 盘。三个私有目录、三个投票成员的文件以及物理设备身份均有独立前后证据。

启动和离线核验均改用 `--wal-on-h`，保留 `--mac-bot --worker-placement mac-six --persistent-samplers`，省略 `--storage-on-i` 和单独的后端参数。Windows 核验报告输出 `wal_on_h` 和 `mounts.placement`。H 盘工况的实机结果待测。
