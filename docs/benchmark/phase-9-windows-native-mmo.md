# Windows 原生 NTFS 持久 MMO 验证

固定密钥 SSH 只读预检确认宿主为 Windows AMD64，临时目录位于 NTFS。Hyper-V 中专用 Ubuntu 来宾处于 Running，宿主未观察到该来宾的 IPv4。原生运行使用宿主回环、限定 ACL 的临时目录和预构建二进制。

官方 etcd 3.7.1 和便携 CPython 3.14.10 发布包分别校验 SHA-256。Python 包额外验证了官方发布者的 Sigstore 签名。源自干净提交 `3075f41` 的 `worldd` 与 `bot` 使用 Go 1.27.1 交叉构建为 Windows amd64。官方 Windows etcd 的版本输出使用七位 Git SHA，工具提交 `6c753a9` 按实际输出校验，且继续固定发布包摘要。 [etcd 发布资产](https://github.com/etcd-io/etcd/releases/expanded_assets/v3.7.1) · [CPython 发布](https://www.python.org/downloads/release/python-31410/)

## 重启与小规模冒烟

三个 etcd 投票成员分别将 WAL 和后端写入独立路径。先确认一笔新写入，然后强制停止全部三个进程，使用原目录重启。重启前后均从三个端点线性读取到同一修订。成员和集群标识与六份 etcd 原生启动日志一致。原始命令包含 `--unsafe-no-fsync=false`，并只绑定回环地址。验证结束后隔离范围内没有存活测试进程。

MMO 冒烟使用两个 Worker、128 个实体和 15 秒正式窗口。三轮均在时隙内完成，输入和观察各 48 次，应用和 Tick 错误均为零。最慢 Worker 全窗为 20.001260 Hz，最大轮次起始延迟 0.860200 ms。远端核验、复制证据的离线复验、原始 Tick 样本的首末比与相邻差结果一致。数据已用两种方式验证。 [构建、计数、存储和原始记录摘要](phase-9-windows-native-mmo-smoke.json)

复现使用 `research/durable-mmo-windows-native` 的 `tools/capacity_windows_native.py`。该分支文档记录便携运行方式、冒烟和原 100,000 实体正式工况的独立验收方法。Windows NTFS 原生组的结果按该平台单独记录。

## 十万实体正式窗口

Windows NTFS 原生运行沿用候选 `3075f41` 的固定发压。对照 Linux 实际命令，发压参数逐项一致，输出与 WAL 使用对应平台的路径。三个投票成员的数据和 WAL 均位于同一个 NVMe 上的 NTFS 卷。建档和发现耗时 848.892041 s，错误为零。 [构建、原始样本校验值和正式结果](phase-9-windows-native-mmo-formal-first.json)

| 项目 | Windows NTFS 首轮正式窗口 |
|---|---:|
| 窗口 | 600 s |
| 完成轮次 | 120/120 |
| 输入次数及错误 | 600,000 / 28 |
| 观察次数及错误 | 595,000 / 0 |
| 共享观察帧次数及错误 | 120 / 1 |
| 最慢成功 Tick | 18.269236 Hz |
| Tick 失败 | 7 |
| 超时隙 | 17 |
| 最大轮次起始延迟 | 40.044041800 s |
| 严格验收 | 未通过 |

三个投票成员在异常时段同时进行同一修订的物理压缩，分别耗时约 51.9 s。第八分钟三票的后端提交 P99 均进入 512–1024 ms 桶，WAL 同步 P99 均进入 64–128 ms 桶。同一秒七个 Worker 记录了事务响应超时。Leader 和进程身份保持，Windows 对应时段的系统日志未检出所查询的磁盘、NTFS 或供电告警。这个样本记录了压缩与存储长尾的重叠。保留原配置执行独立复跑。轮次、节拍和诊断数据已用两种方式验证。 [实际存储时间线与日志摘要](phase-9-windows-native-mmo-formal-first.json)
