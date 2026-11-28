# 独立权威自动均衡的本机验收

验证提交 `92842c18c7e0104689869ddf19d1cc9717d54ce6`。在 macOS 26.5 arm64 使用 Go 1.27.1 和原生 etcd 3.7.1。 [运行契约](../architecture/sticky-automatic-balance.md) · [原始结果](phase-9-sticky-measured-balance.txt)

- Worker 以待处理计时器产生空间压力。静态调度器发布拆分，既有实体权威迁入空闲子 Worker。位置、业务状态和原命令回执保持一致，旧 Fence 被拒绝。
- 调度器在拆分后更换进程实例。真实命令移除压力实体，调度器识别低负载，先将子 Worker 的存量权威迁回，再发布合并。读取持久迁移回执及拓扑修订，确认排空提交先于合并。两轮原生竞态中，几何版本和迁移实体的 Epoch 均为 `1 → 2 → 3`，已用两种方式验证。
- 注入故障验证了合并准入和旧快照的创建、迁入之间的竞争，拆分前后丢响应时的回执重放，调度租约换代及备用接管使旧任务失效。取消请求等待在途移交终止，然后释放待移除 Worker 的入站限制。
- 原生回归覆盖手动拆合与备用接管。全库常规与短竞态测试、`go vet` 和 Go 1.23.0 构建通过。

```sh
GOFLAGS=-race GORACE=halt_on_error=1 go test -v -count=2 -run '^TestNativeSticky(Balance|Resize|Geometry)' ./tests/distributed
go test -race -count=2 -v ./engine/balance ./internal/authority ./internal/meshnode -run 'StickyBalance|MeasuredSplit|MeasuredPlacement'
go test -short -race ./...
go test -p 3 ./...
go vet ./...
GOTOOLCHAIN=go1.23.0 go build ./...
```

本次验收记录功能和一致性。带载完成时间、应用尾延迟及跨物理故障域的可用性需要独立测量。
