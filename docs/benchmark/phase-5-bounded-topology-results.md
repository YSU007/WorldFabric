# 拓扑分批执行 · 原生 etcd 验收

| 环境 | 配置 |
|---|---|
| 执行代码 | `f995240e0415ee411e97856a5d1d9f37f5ae0950` |
| 系统 | Apple M4，macOS 26.5 arm64 |
| 工具 | Go 1.27.1，单成员原生 etcd 3.7.1（`5e7fd0de9`） |
| Worker | 同一主机的三个独立 `worldd` 进程，持久修订工作索引 V2 |
| 负载 | 受影响范围 128 个实体，64 个改派，64 个保留。另有一个独立 Cell 实体。 |

```sh
GOMAXPROCS=4 go test -race -v ./tests/distributed -run '^TestStagedGeometry' -count=2
```

| 用例 | 两轮结果 | 完整用例耗时 |
|---|---|---:|
| 超单事务预算的 Split→Merge | 通过 | 4.04–5.73 秒 |
| Split 最终发布前终止目标，以同 NodeID 重新启动 | 通过 | 2.84–2.92 秒 |
| Split 目标租约过期后改派其他 NodeID | 通过 | 6.88–7.02 秒 |

Split 在最终发布事务之前断开原管理请求。Worker 按同一 ChangeID 继续发布。Merge 将最终事务发送给真实 etcd，随后丢弃成功响应。重放返回持久回执。在两个发布点之前，公开版本保持原值，已预备记录在冻结范围内不能写入或被 AOI 观察。独立 Cell 可持续提交命令并更新 AOI。

目标重启用例保留原 ChangeID，并核对首次批量改派的 64 个实体均重新绑定新实例。 改派用例先验证在线前任无法被替换，再杀掉进程并等待真正的 etcd 成员租约过期。另一配置候选完成发布；原计划和已执行的改派请求均可重放。两次改派使用各自 Epoch 和 Fence，旧源及旧目标写入被拒绝。原保留记录的修订、组件、计时器保持原样，Chunk 在发布前后仍使用相同格网和数据。定向单元测试另覆盖读取工作快照后切换冻结代数、进度提交响应丢失、不可能排空的计划撤销及确定性预检失败。 [原生用例](../../tests/distributed/geometry_transition_test.go) · [两轮 Go 输出](phase-5-bounded-topology-native.txt)

耗时包含整个用例和故障注入，包含进程及测试连接的准备。样本数与区间用 Python 和 Shell 原始行提取两次核对。客户端可见暂停、持久计时器实际到期及跨物理故障域恢复需针对部署测量。

较早源码 `45d3bd7` 的单记录容量样本在原生 etcd 上验证预检探测与实际提交。目标实体原始权威记录为 1,049,310 字节，实体、工作索引及进度仍共享一次事务。 [单记录原生输出](phase-5-bounded-topology-large-record.txt)

## 实际负载驱动的拆分

源码与验收提交 `7968dc5b2c32c03ce294f998fa481f8210d505f7`。保持 West 的 144 个实体及其分布，先运行一次 `POST /v3/rebalance`，策略保留原布局。增加 4 个待执行定时器，等待实际 Tick 读取并报告这些事件，再发同样的均衡请求。此次策略根据事件成本选出 Split。最终事务被拦截时，72 条权威记录已分批写入，公开拓扑仍为旧版本。释放最终事务后，三个入口均查到包括独立 Cell 实体在内的全部 145 个实体。 [验收源码](../../tests/distributed/measured_staged_rebalance_test.go)

```sh
GOMAXPROCS=3 go test -race -v ./tests/distributed \
  -run '^Test(MeasuredRebalanceStagesOverAtomicLimit|StagedGeometrySplitMergeSurvivesLostPublicationACK|AutomaticStandbyResumesLargeCellAfterRestart)$' -count=1
```

策略用例、几何发布故障和同 Cell 备用重启回归均通过。数值由测试记录、前后查询和工作索引断言核对。 [原始输出](phase-5-measured-staged-rebalance-native.txt)
