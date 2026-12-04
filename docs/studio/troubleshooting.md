# Studio 排障与 Troubleshooting

## 连接后没有世界

先核对 Runtime 的 Management 地址，并确认读取的是目标 World、Space 和实例。`make studio` 默认使用 8090。连接独立实例时，以下端口来自部署示例。

```sh
go run ./cmd/wfctl capabilities -runtime http://127.0.0.1:8092
```

In attach mode, use the separate Management origin for `-runtime`. Verify the World, Space and instance in the capability response. For protected deployments, supply the configured trust roots, client certificate and token file. [Deployment](deployment.md)

## 地图出现陈旧数据或视口被裁剪

先在 Cluster Explorer 看实际 Worker 可达性，再对照 Profiler 中的独立采样时间。状态变化过密时收窄地图范围，或者使用 Cell 或 Worker 筛选。来源可提供宽视口时，可在地图工具栏选择对应预算。缩放至密度概览后，点击地图可恢复单实体绘制。

For a partial viewport, reduce its size or narrow the filter. Check source reachability in Cluster Explorer and the sampling time in Profiler. When a source reconnects, continue from the fresh Snapshot before interpreting incremental updates. [Inspection limits](../management-api/README.md)

## Timeline 提示覆盖缺口或 Trace 缺失

源环覆盖或进程换代后，可通过 **Resync viewport** 取得新的权威 Snapshot。保持事件来源及实例一致。对于刚开启 Trace 的 Worker，核对事件发生时间是否落在采集窗口、连接是否授权 Trace 读取、相关 Span 是否仍在保留期。

After an overwrite or generation change, **Resync viewport** gives a new state baseline. The history gap remains visible. A trace can be incomplete when a Worker is unreachable, a span has expired, or the operation crossed the configured capture boundary. [Event envelopes and Trace retention](../management-api/README.md)

## Production 操作被拒绝

核对浏览器证书的连接级授权、Worker 专属的动作授权及请求目标。World、Space、实例和确认字段应匹配实时目标。上游只读连接与执行变更的连接各使用自己的凭据。已提交请求的结果保留在审计历史。相同请求重试按其动作回执规则处理。

Use the configured browser origin and verify both authorization layers. Match the scope to the current Worker instance. Read the operation audit when the result is uncertain. Allow the existing backoff window after an upstream 429 or reduce concurrent inspection requests. [Production security](security.md)

## 隔离实验启动失败

在 PATH 中确认 etcd，运行 `make studio-chaos-binaries`，再重试同一受信 Sandbox。检查当前执行槽是否已被另一个 Load、Test 或 Chaos 实验占用。持续失败时从对应工作空间读取实际终态和进程记录。

Check the trusted Sandbox binary bundle, the current experiment slot and the bounded execution report. Reproduce the supported path using the disposable fixtures before changing a production configuration. [Scenario and experiment evidence](verification-evidence.md)
