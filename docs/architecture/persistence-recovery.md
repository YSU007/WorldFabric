# 持久化与恢复

Durable Worker 使用由 World 和 Space 决定的事务命名空间。已提交权威记录包括实体快照、定时器、当前权威、Epoch、Fencing 和迁移阶段。独立记录保存拓扑及版本、节点代数和实体 ID 高水位。Chunk 地图与模拟状态各自版本化，共用固定网格。恢复后的模拟写入使用当前活动 Cell 与成员的绑定。Ghost、空间索引、观察游标与区域缓存从运行状态重建。 [Chunk 模拟状态协议](../protocols/chunk-simulation.md)

## 同步提交与应用日志

有幂等 ID 的数据面命令在同一 CAS 写入实体或计时器状态与操作回执。跨区操作在切换权威的同一提交中写回执。命令接收端校验实体和成员代数，后台到期任务也经过同一边界。到期前置条件已失效的操作记录为 `skipped`。成功写入且响应丢失时，调用者可凭相同 ID 和参数查询回执。

新版回执是不可变应用日志，含实体、操作 ID、意图摘要、提交后的权威与版本以及适用时的命令。旧摘要回执依然用于去重，回放中标记 `legacy`。基础运动 Tick、控制平面和 Chunk 原始状态仍由事务存储及其 WAL 保证。本日志向消费者提供有操作 ID 的提交事件。

```sh
go run ./cmd/worldctl journal -world example -space overworld -store http://127.0.0.1:2379
go run ./cmd/worldctl journal -world example -space overworld -store http://127.0.0.1:2379 -after 123
```

日志按一致快照中的存储提交 revision 顺序输出 JSON Lines。默认的整数游标模式在一个 revision 出现多条回执时停在该 revision 之前。使用同事务回执的世界可选择 `-cursor-mode`。该模式以 `(revision, entity, id)` 记录逐条消费进度，同 revision 内按规范化回执键排序。

```sh
go run ./cmd/worldctl journal -world example -space overworld -store http://127.0.0.1:2379 \
  -cursor-mode -after 123 -after-entity 7 -after-id command:sample
```

`-after-entity` 和 `-after-id` 一起设置，从该回执后续读。仅传 `-after` 时，从整个 revision 之后开始。消费者在应用一行成功后保存该行的 `revision`、`entity` 和 `id`，重复投递按实体和操作 ID 去重。命令行写出失败时，错误输出包含最后写出的游标。下游消费者仍以自身确认的进度续读。

etcd 回放固定首次范围读取的 revision，逐页按键扫描，再归并出提交顺序。读取页上限为 64 行及客户端响应字节上限，归并最多打开 8 个输入文件。超过一页时，符合游标条件的回执可能写入系统临时目录下的私有文件。正常返回、读取出错与受控取消时清理临时目录。进程被强制终止后可能残留临时文件。回执含私有组件时，部署应把 `TMPDIR` 指向可信磁盘且有足够临时空间的目录。只读管理容器需要为该目录提供可写挂载。已启动的 Worker 不需要为回放增加挂载。

存储压缩、分页异常或临时磁盘错误发生在扫描阶段时，回放返回初始 cursor。消费阶段失败时，返回最后被回调确认的游标。客户端可从保存的 cursor 重新读取一致快照。回执当前保留至命名空间生命周期结束。HTTP 范围读取仍扫描整个回执键前缀，etcd 可能为计算每页范围键数重复遍历索引。接近尾部的 cursor 可以降低本地归并成本，键扫描仍需按存储负载评估。

## 未领取实体的到期回收

可恢复 Join 的首次事务同时保存权威实体、ID 高水位、预留回执、工作索引以及原始期限的 Despawn 定时器。重试沿用已有回执和期限。在 Worker 调度、同 Cell 换代和跨 Cell 交接中保留该定时器。首次领取绑定接入进程的独立 claimant 摘要，并在实体、拓扑、成员与回执比较下撤销定时器。已提交的到期删除与领取通过权威记录修订仲裁。同一 claimant 重试只读取原结果。 [客户端会话协议](mmo-profile.md#持久预留与领取)

## 恢复与故障窗口

Worker 重启先登记新 incarnation，再对自己负责的实体执行权威恢复 CAS。已提交记录保留最新状态及未到期事件。过期事件会继续结算。未提交移交根据持久迁移阶段继续或中止。重新启用权威之前验证来源、版本、节点与 token。Ghost 只从确认的权威状态重建。

租约失联后的同 Cell 替换保存独立的接管计划、分页游标、源注册围栏和发布回执。备用节点可用新实例继续计划。已在配置中的同 Cell 候选在前一候选失联后可原子接续；计划重扫各候选的现有归属，持久快照及任务期限保持原值。新的权威在最终布局发布后才处理任务。 [原生 etcd 验证](../benchmark/phase-8-staged-failover-results.md)

原网关进程存活时，真实 HTTP 会话通过存活的远端 Worker 转发到接管者。故障探测分别记录输入恢复和位置帧恢复，并用原回执对账。 [本机故障验收](../benchmark/phase-9-gateway-failover-results.md)

存储使用 etcd Raft WAL 和定期快照。多数派存活时，存活端点继续协调写入。多数派不可达时，权威写入等待失败或超时，已冻结迁移依持久状态恢复。确认写入的普通故障 RPO 以多数派存储仍可恢复为前提。全量灾难恢复以最近可验证外部快照为边界。期间丢失的业务提交、会话和外部效果需要对账。恢复前隔离旧集群和旧 Worker，启动新的成员身份和客户端会话，避免原集群与恢复副本同时服务同一世界。在开放恢复后的分配器之前，使用旧时间线已发放 EntityID 的已知上界预留号段。该操作不会降低已有高水位。无法建立上界时，应采用新的世界标识以免复用仍被外部持有的 ID。消费者的回放游标按实际快照切点处理。

```sh
go run ./cmd/worldctl reserve-entity-ids -world example -space overworld \
  -store http://127.0.0.1:2379 -floor 10000
```

`/healthz` 表示 HTTP 进程存活。`/readyz` 在 Worker 完成首次加载后，检查存储多数派与当前 Worker 代数。丢失多数派或被新 Worker 替换时返回 503。

[etcd 持久文件与 WAL](https://etcd.io/docs/v3.7/learning/persistent-storage-files/) · [etcd 快照恢复和 revision bump](https://etcd.io/docs/v3.7/op-guide/recovery/)

启用 V2 工作索引、融合读取和热行证明的配置已通过恢复到新三成员 etcd 集群的本机测试。备份前与恢复后分别观察到热行复用，恢复值符合备份切点。新实例取得新的 Epoch 和 Fence 后继续运动。 [快照回归](../benchmark/phase-9-live-recovery-evidence.md#快照恢复)

固定独立权威的紧凑页通过本机新三成员集群的离线恢复。验证包含仅存在于运动页的最新状态、修订抬升、精确回执对账、启动前 ID 预留及 Worker 换代。紧凑命名空间的 ID 预留使用 `worldctl reserve-entity-ids -sticky-motion-pages`。重复预留同时核对序列和模式标记。 [紧凑页快照回归](../benchmark/phase-9-compact-motion-checkpoint.md)

### 查询历史迁移结果

在可访问权威后端的运维节点运行以下命令，将示例实体和迁移 ID 换成事故记录中的值。

```sh
go run ./cmd/worldctl inspect-migration -world production -space overworld \
  -store https://etcd-a.example:2379,https://etcd-b.example:2379 \
  -entity 123 -migration MIGRATION_ID
```

迁移标记与权威行同事务保存，在快照恢复时一起恢复。运行较早版本遗留的历史数据时，报告可以只确认 ID 用过。新终态继续沿用原标记的保留周期，目前该周期由命名空间数据保留策略决定，未自动清理。容量估算应考虑迁移历史与命令回执持续积累。 [终态证据](../protocols/authority-handoff.md#历史结果)

Event-driven 的到期行军可由定时任务直接触发跨 Cell 权威切换。真实 etcd 在同一提交中持久化目标状态、移除已消费定时器并记录回执。进程重启通过权威目录和该回执判定已执行的效果。 [丢失提交响应后的恢复](../benchmark/phase-9-typed-motion-and-timer-handoff.md#到期定时器触发权威移交)


操作员可用 `worldctl inspect-operations` 在一份线性一致快照内读取实体权威、可见版本、位置、速度和指定回执的元数据。命令接受一个实体和最多 16 个唯一回执键，缺失回执显式返回 `found=false`。该输出用于故障验收和复盘，包含活动布局校验，私有组件和 Fence 保留在持久记录中。 [部署演练](../../deployments/ha/README.md#gateway-原会话故障恢复验收)

灾难恢复可用 `worldctl inspect-receipts` 在一个带集群身份的线性一致读取里采集多个实体的精确回执。采集只访问回执键，实体未恢复、布局暂时冻结或 Worker 尚未启动时均可执行。输出包含存在状态、原提交修订、命令摘要和已保存的结算元数据。etcd 在同次事务响应中提供服务成员身份时，输出还包含十进制字符串 `member_id`。旧归档可省略该字段。使用原始快照修订对比切点内的不可变回执与切点外的缺失键。这样可把实体的恢复状态、回执丢失样本和外部业务效果按各自的证据核对。 [快照回执对账](../../deployments/ha/README.md#快照回执对账)

受损投票成员可从仍在服务的多数派重新同步。原生试验在停掉一个 fixture 成员后修改其临时 WAL，证实 etcd 拒绝该目录，再通过 learner 追平并晋升恢复原集群的投票人数。运行中的 Worker、已确认的命令和到期计时器均参与验证。 [故障证据](../benchmark/phase-8-damaged-voter-results.md)
