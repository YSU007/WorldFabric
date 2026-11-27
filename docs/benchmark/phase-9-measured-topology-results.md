# 真实负载驱动的拆分恢复及合并

2026-11-27 在 macOS arm64 上运行独立 Worker 和原生 etcd。拆分使用三个本机投票成员，合并使用单投票成员。两项使用已有 HTTP 控制面、持久权威和真实 Worker 负载样本。

## 拆分发布前的选举

负载策略依据待处理事件选择分批拆分。拦截最终发布请求时，受影响 Cell 冻结，已分批写入 72 条实体权威记录，公开拓扑保持原版本。取消原管理调用并停止测试中当选的 etcd Leader。两个存活成员各自通过线性一致读取返回原冻结布局。受影响实体的命令和查询暂停，未受影响 Cell 继续提交命令。

放通发布后，存活多数派发布同一 ChangeID。两轮各停掉不同的 Leader。用例断言拓扑和几何版本各推进一次，已预写的行未再次提交，Chunk 和未到期任务保持原值。旧围栏拒写，跨 Cell 查询保留同一批实体。原冻结命令在提交后使用同一 ID 结算一次。已用两种方式验证两轮日志中的预写范围和提交修订。 [竞态验收原始日志](phase-9-measured-topology-quorum-native.txt)

## 运行负载允许的合并

两个 Cell 的实体数保持固定。东 Cell 的待执行持久任务使合并请求保留原布局。该任务结算且下一轮采样确认待执行数归零，原策略选择把东 Cell 实体迁往西 Cell。验收核对改派实体的状态、Epoch、围栏、任务与先前幂等回执，保留实体位置及状态，后续同策略检查仍返回合并后的布局。

首轮夹具用只包含部分字段的结构接收完整报表，严格 HTTP 解码拒绝未知字段。改为接收原始 JSON 后提取需要的字段，沿用全量扫描完成重复竞态验证。 [完成日志](phase-9-measured-merge-native.txt) · [修复前夹具日志](phase-9-measured-merge-fixture-initial.txt)

```sh
go test -race -p 1 ./tests/distributed -run '^TestMeasured(RebalanceStagesOverAtomicLimit|StagedRebalanceSurvivesEtcdLeaderLoss)$' -count=2 -v
go test -race -p 1 ./tests/distributed -run '^TestMeasuredRebalanceMergesAfterPendingWorkSettles$' -count=3 -v
```

这些独立进程共享主机和物理故障域。测试记录用于验证多数派、围栏和状态连续性。用于部署验收的客户端暂停时间和物理故障域恢复目标需在授权环境中测量。
