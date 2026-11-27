# Gateway 共享的远端区域订阅

`gatewayd -retain-remote-regions` 让 MMO 会话通过可信入口 Worker 保留远端精确查询区域。入口按源 Cell、源实例、拓扑版本、存储修订和查询形状合并引用。共享游标继续从远端 Worker 拉取快照和差量。不同入口 Worker 各自维护局部状态。MMO Profile 在将公开投影视图发给玩家之前继续执行距离、迟滞和可见性检查。

移动导致查询不再覆盖旧区域时，新查询成功后替换此前的引用。会话离开或空闲回收时释放其引用。未收到释放的记录按 TTL 清理。Worker 检测到拓扑或源实例换代后回收旧范围。在途查询先保留临时引用，只有完整查询和最终代数校验通过后才发布。迟到查询和释放受同一会话序列约束。

入口为保留区域设置单独预算。缺少该入口协议、超过明确的保留预算或响应尺寸时，可使用原有查询。当前显式生命周期作用于请求端 Worker 的区域游标，发布端通过既有按需复制接口服务。

## 回环验收

使用同一台机器上的独立 Gateway、两个原生 Worker 和一个 etcd。两个西区玩家同时观察东区实体。西区入口的区域数及引用数依次为 `1/2`、`1/1`、`0/0`。分别对应两人共享、首人移出边界和最后一人离开。使用公开客户端命令与 Worker 指标核对可见性和引用释放。

```sh
GOFLAGS=-race go test ./tests/distributed \
  -run '^TestGatewaySharesRetainedReplicaAcrossRealWorkers$' -v -count=1
```

区域数和引用数由实际 HTTP 指标断言和原始日志解析分别核对，已用两种方式验证。定向竞态覆盖请求取消和并发释放、旧序列迟到、TTL、当前成员换代、同版本拓扑冻结以及旧入口兼容。 [验证日志](phase-9-gateway-retained-regions-verify.txt)
