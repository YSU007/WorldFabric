# 同 Cell 分批接管 · 原生进程故障注入

| 环境 | 配置 |
|---|---|
| 源码提交 | `f7f18480e971ec6ea575600a79e3f012e17d5377` |
| 系统与工具 | macOS 26.5 arm64，Go 1.27.1，etcd 3.7.1（`5e7fd0de9`） |
| 进程 | 同一主机上的原生独立 `worldd` 进程，单成员原生 etcd |
| 世界 | 两个 Cell，失败 Cell 有 128 个静止实体，包含公开与私有组件、绝对期限计时器 |
| 配置 | 50 ms Tick，3 秒成员租约，修订工作索引 V2，`GOMAXPROCS=4` |

```sh
GOMAXPROCS=4 go test -race ./tests/distributed \
  -run '^TestAutomaticStandby(PromotesLargeCell|ResumesLargeCellAfterRestart)$' \
  -count=2 -v
```

| 故障路径 | 样本 | 进程停止到布局发布 |
|---|---:|---:|
| 终止旧主并由备用接管 | 2 | 3.172–3.175 秒 |
| 在最终发布前终止候选，已预备 128 条记录 | 2 | 1.201–1.209 秒 |
| 在分批扫描中终止候选，已预备 16 条记录 | 2 | 1.201–1.206 秒 |

旧主样本包含等待 3 秒租约失效的时间。候选样本从终止候选进程计时，包含同 NodeID 新实例启动、接管恢复和发布。后两组将成功事务转发到原生 etcd，再向新候选丢弃该响应。验证候选按原 ChangeID 确认发布。各组首末和样本总数由 Python 十进制解析及独立的 awk/sort 按组提取核对。表格四舍五入至毫秒。 [完整原生输出](phase-8-staged-failover-native.txt)

两个重启场景都在候选不可写阶段拒绝旧主注册和竞争拓扑。发布后逐条确认状态和定时器与旧快照一致，所有实体指向当前候选且使用新 Fence。已预备部分在候选换代后再次递增 Epoch。通过实际 HTTP 路径验证新节点可写、旧围栏拒绝、跨区查询可用。定向计时器测试另外验证到期任务在发布前保持待执行，之后保留一次结算回执。 [原生故障用例](../../tests/distributed/standby_large_cell_test.go) · [计时器与投影用例](../../internal/meshnode/standby_projection_test.go)

这些样本测量布局发布。客户端可见暂停、真实多主机 RPO/RTO、长期吞吐和故障期间的分位延迟仍需在部署环境测量。旧版单事务 21/22 对照及本次分批实现的边界保留在技术决策中。 [旧版上限复现](phase-8-failover-ceiling.txt) · [接管决策](../adr/0012-staged-standby-failover.md)

## 不同 NodeID 接续

源码 `3eec1054d48ec43656e0af87af2ed07995cebee9`。使用相同的双 Cell、128 实体、Go 和 etcd 环境，并配置两台同 Cell 备用进程。定向竞态测试重复两轮。真实 etcd 确认第一候选成员键消失后，第二候选接续。两轮均在第 16 条预备记录写完后终止第一候选。第一候选重入成功注册为待机，已预备记录、计时器和回执由第二候选发布并保持可用。

```sh
GOMAXPROCS=4 go test -race ./tests/distributed \
  -run '^TestAutomaticStandbyRetargetsLargeCellAfterCandidateKill$' -count=2 -v
```

| 观测范围 | 两轮区间 |
|---|---:|
| 终止第一候选到观测到租约失效 | 3.328–3.335 秒 |
| 观测到租约失效到第二候选尝试发布 | 785.944–792.618 毫秒 |
| 测试释放最终事务到读到发布 | 48.370–51.397 毫秒 |

在最后两个区间之间，测试挂起最终事务以重启第一候选并核对它没有接管。该挂起时间独立于两个观测区间。先后顺序、预备记录数和时间区间已用 Python 及独立文本提取核对。 [两轮原始输出](phase-8-standby-retarget-native.txt)

单条大记录原生测试以默认 etcd 请求限制确认 1,049,312 字节的原始权威记录可和工作索引及游标一起提交。记录含 12 个各 64 KiB 的组件。原始字节数包括记录的 JSON 封装。超出后端实际请求能力时会保留计划和原进度。 **本测试使用独立原生 etcd，复现命令和写入结果均保存在原始记录。** [单记录原生输出](phase-8-standby-large-record-native.txt)
