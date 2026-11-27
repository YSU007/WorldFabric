# 固定 Tick 与跨 Worker 交接追踪

代码提交 `1790bbe`。测试工作树 `72ffe77` 的 Worker、遥测与分布式用例源码一致。

本机独立 etcd 和两个 Worker 执行单实体及批量移交。西侧设置实体速度，固定 Tick 使实体跨过 Cell 边界。目标侧 Ready 请求和源侧 Tick 可沿 span 的父节点还原为同一条链。

```mermaid
flowchart LR
    Tick["源 Worker Tick"] --> Sample["工作集取样"]
    Tick --> Motion["同 Cell 运动"]
    Tick --> Jobs["实体任务"]
    Tick --> Publish["投影发布"]
    Jobs --> Handoff["单实体或批量移交"]
    Handoff --> Client["源 Worker HTTP 客户端"]
    Client --> Ready["目标 Worker Ready"]
```

回归逐项验证父节点、span 类型和远程父节点标记。etcd 独立确认实际位置越界、目标权威、Epoch 递增、新 Fence 和持久私有数据。导出的 payload 通过测试凭据和私有组件的泄露检查。Collector 使用 `service.instance.id` 区分两个进程，实例 ID 在后续批次保持稳定。

```sh
GOFLAGS=-race go test ./tests/distributed \
  -run '^TestWorkerTickTraceAcrossNativeHandoff$' -count=2 -v
go test -short -race ./...
go vet ./...
```

本机 OpenTelemetry Collector 0.166.0 使用 OTLP HTTP 接收器和 debug exporter，也接收了单实体移交的完整链。原始 Collector 筛选记录、全库短测试和 Linux amd64、arm64 构建见[验证输出](phase-9-worker-handoff-trace-verify.txt)。前一组供应端租约的普通和竞态全库测试另见[全库日志](phase-9-supplier-lease-full-verify.txt)。

OTLP 追踪保持显式启用。后台拓扑和接管轮询沿用 HTTP 观测。采集开销及丢弃率仍需在实际部署的负载与采集策略下测量。
