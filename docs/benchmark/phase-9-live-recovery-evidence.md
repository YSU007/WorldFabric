# 工作范围恢复与 Worker 取证

2026-11-28，在同一主机运行真实 etcd 进程和独立 Worker。此处记录固定故障路径的验收结果，容量数据见[持续发压](phase-9-retention-soak-results.md)。

## 快照恢复

在默认配置及启用 V2 工作索引、融合读取和热行证明的配置中，将快照恢复到使用新数据目录、新端口和新集群 ID 的三个 etcd 成员。两种配置各通过三轮，测试进程和 Worker 均开启竞态检测。

热行场景在保存快照前先观察到真实的运动行复用。快照返回后，以另一个命令 ID 停止运动。恢复后在 Worker 注册之前读取规范实体，确认恢复值落在备份调用前后的修订、状态版本和位置区间内，且保留快照中的速度。新 Worker 启动后，在新的 Epoch、Incarnation 与 Fence 下继续运动，再次观察到热行复用。原实例写入被拒绝。速度回执只出现一次，快照之后的停止命令未进入恢复日志。

共用回归还验证了迁移回执重放、逾期待处理计时器恰好执行一次、恢复切点对应的 Chunk，以及恢复后从已发放 ID 高水位继续分配。首次热行夹具从业务端口读取指标，超时后改为绑定独立运维端口，并重新执行了竞态回归。 [竞态原始输出](phase-9-snapshot-work-rows-race.jsonl)

```sh
GOFLAGS=-race GORACE=halt_on_error=1 go test -race -p 1 ./tests/distributed \
  -run '^TestAuthorityEtcdSnapshotRestore(WithVerifiedWorkRows)?$' -count=3
```

### 精确回执对账

以 `f96b8fa` 在本机三个源 etcd 成员和三个新成员上运行 `tools/checkpoint.sh save` 与 `restore`。在隔离原集群之前记录已确认命令的回执，恢复后在 Worker 启动前读取同一组键。测试进程、Worker 和 `worldctl` 使用 Go 竞态检测。etcd 版本为 3.7.1。

| 恢复方式 | 原快照切点 | 源端采样修订 | 恢复侧采样修订 | 保留回执 | 切点后缺失回执 |
|---|---:|---:|---:|---:|---:|
| 普通恢复 | 15 | 19 | 15 | 2 | 2 |
| 工作索引热行与 revision bump | 22 | 32 | 1,000,022 | 3 | 3 |

两组都包含快照后创建的新实体及其已确认命令。实体和命令回执均未进入恢复集群。切点内的回执摘要、提交修订及结算元数据逐条匹配。Go 审核从原始快照和存储记录计算保留量，Python 离线工具独立复核得到同样结果。数据已用两种方式验证。观测量覆盖选定的已确认回执。 [快照状态、原始回执和对账输出](phase-9-checkpoint-receipt-reconciliation.json) · [操作步骤](../../deployments/ha/README.md#快照回执对账)

## 工作范围分页压缩

原生 etcd 用例在首次分页完成后改变集合成员，并压缩旧修订。运行时废弃旧分页，按新修订重扫前缀，仅返回新快照成员。Worker 用例经生产工作索引和 Tick 路径施加相同故障，检查投影和水位一同推进。续页再次被压缩时，本次 Tick 保留原投影和水位，下一 Tick 恢复。显式指定修订的历史分页会收到原来的压缩错误。两项关键用例各通过三轮竞态回归。 [原生及 Worker 竞态输出](phase-9-compacted-scope-verify.txt)

## 远端验收的指标身份

`tools/remote_acceptance.py` 的本机回环烟测使用真实 etcd 和两个独立 Worker。正确运维地址通过首尾指标及窗口采样核验，并取得跨 Cell 移交见证。两 Worker 共享测试主机地址。交换其运维端口后，预检拒绝继续，运行目录只写入失败报告。脚本测试还覆盖了负载期间的 Incarnation 不匹配，以及关闭节拍采样时缺少身份行的旧版本。

节拍采样绑定预检中的 World、Space、Node、Cell、Incarnation。回环运行验证该绑定适用于真实 HTTP 指标；独立物理主机由部署验收证明。运行次数及关键结果已用两种方式验证。 [匹配和错配记录](phase-9-worker-metrics-binding-loopback.json) · [远端运行方式](../../deployments/ha/README.md#已部署多主机验收)

## 全库回归

合并测试源码 `2780ae3`。全库普通及竞态测试、vet、运行示例、Go 1.23 短测、Linux amd64/arm64 构建、移交历史模糊测试和 Python 工具回归通过。 [执行记录](phase-9-live-recovery-full-verify.txt)
