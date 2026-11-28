# 独立权威 Cell 拆合验收

验证源码 `ebadd4d7b8ee73a1526309b6d51c1530d116a4a8`。在 macOS arm64 使用 Go 1.27.1、原生 etcd 3.7.1 和独立 Worker 进程。 [操作与存储协议](../architecture/sticky-cell-resize.md) · [进程与故障注入日志](phase-9-sticky-cell-resize-verify.txt)

- 拆分、排空合并和重启用例两次通过竞态运行。拆分后，位于新 Cell 的已有实体保持原规范记录、权威和 Fence。来自多个 Worker 的查询命中同一实体。新建实体进入子 Cell 的权威。子 Worker 重启后旧实例被拒写。实体移出子 Cell 的地理范围后，合并仍被拒绝。显式移交其权威后，原 ChangeID 成功合并，Chunk 标识、版本和数据可以继续读取，退役后原回执仍可重放。
- 拆分后的备用接管及重启通过。西区备用实例接替失败的主实例，保留新增 Cell 和当前几何。重启后再次编辑边界，旧 incarnation 的写入不生效，跨区查询继续使用当前布局。
- 定向故障注入复现了空槽与移交版本分开读取时的竞争。移交可在第一次读取后开始，在合并提交前完成并清空移交槽。固定从同一快照读取后，重跑用例确认 CAS 拒绝合并。空检查后的实体创建、完整移交及索引代变更均有回归。
- 原有耦合拆合、丢发布响应、Chunk 对齐边界、显式独立权威移交和持久计时器接管通过原生竞态回归。全库短竞态、`go vet` 和 Go 1.23.0 构建通过。

~~~sh
go test -race ./internal/authority -count=2 -run '^TestStickyResize'
go test -race -count=2 -v -run '^TestNativeSticky(Resize|Geometry)' ./tests/distributed
go test -short -race ./...
go vet ./...
~~~

本项验收覆盖功能及一致性。合并耗时、频繁创建时的冲突率以及跨物理故障域的动态布局仍需负载实测。
