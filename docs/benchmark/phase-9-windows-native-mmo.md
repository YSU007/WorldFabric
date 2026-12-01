# Windows 原生 NTFS 持久 MMO 验证

固定密钥 SSH 只读预检确认宿主为 Windows AMD64，临时目录位于 NTFS。Hyper-V 中专用 Ubuntu 来宾处于 Running，宿主未观察到该来宾的 IPv4。原生运行使用宿主回环、限定 ACL 的临时目录和预构建二进制。

官方 etcd 3.7.1 和便携 CPython 3.14.10 发布包分别校验 SHA-256。Python 包额外验证了官方发布者的 Sigstore 签名。源自干净提交 `3075f41` 的 `worldd` 与 `bot` 使用 Go 1.27.1 交叉构建为 Windows amd64。官方 Windows etcd 的版本输出使用七位 Git SHA，工具提交 `6c753a9` 按实际输出校验，且继续固定发布包摘要。 [etcd 发布资产](https://github.com/etcd-io/etcd/releases/expanded_assets/v3.7.1) · [CPython 发布](https://www.python.org/downloads/release/python-31410/)

## 重启与小规模冒烟

三个 etcd 投票成员分别将 WAL 和后端写入独立路径。先确认一笔新写入，然后强制停止全部三个进程，使用原目录重启。重启前后均从三个端点线性读取到同一修订。成员和集群标识与六份 etcd 原生启动日志一致。原始命令包含 `--unsafe-no-fsync=false`，并只绑定回环地址。验证结束后隔离范围内没有存活测试进程。

MMO 冒烟使用两个 Worker、128 个实体和 15 秒正式窗口。三轮均在时隙内完成，输入和观察各 48 次，应用和 Tick 错误均为零。最慢 Worker 全窗为 20.001260 Hz，最大轮次起始延迟 0.860200 ms。远端核验、复制证据的离线复验、原始 Tick 样本的首末比与相邻差结果一致。数据已用两种方式验证。 [构建、计数、存储和原始记录摘要](phase-9-windows-native-mmo-smoke.json)

复现使用 `research/durable-mmo-windows-native` 的 `tools/capacity_windows_native.py`。该分支文档记录便携运行方式、冒烟和原 100,000 实体正式工况的独立验收方法。Windows NTFS 原生组的结果按该平台单独记录。
