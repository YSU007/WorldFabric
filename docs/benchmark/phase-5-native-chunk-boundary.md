# Chunk 对齐边界移动验收

在本机运行真实 etcd 及两个 Worker。保留两个活动 CellID 和 NodeID，先将边界从 0 改为 8，再改为 -8。每个完整 Chunk 用其内部点和边界点复核计算归属。固定 Chunk ID 和数据保持可读，独立的地图写入按原版本 CAS，旧版本被拒绝。

两个合法计划从同一拓扑版本并发提交。代理在其中一个计划的最终 etcd CAS 前停住请求。另一个计划先提交，旧版本计划随后返回 HTTP 409。原始冲突计划没有发布拓扑或改写实体，也没有留下成功回执。刷新基线版本后使用同一 ChangeID 可以提交，后续重放返回同一持久结果。

逐实体核对目标、Epoch、Fence 以及 etcd 修订。未移动实体完整保留原记录，移动实体的权威写入与拓扑发布处于同一修订。回到原 Worker 后，即使请求使用当前 Authority，旧 Fence 仍被拒绝。

```sh
GOFLAGS=-race go test ./tests/distributed \
  -run '^TestNativeChunkAlignedBoundaryMovesFenceCompetingPlans$' -count=2 -v
```

本机延迟和拓扑 CAS 修订取决于夹具。原生日志见[执行输出](phase-9-operator-acceptance-verify.txt)，四象限分批路径另见[分批证据](phase-5-native-quad-results.md)。
