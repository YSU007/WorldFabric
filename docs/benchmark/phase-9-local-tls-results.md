# 本机持久世界 TLS 验收

2026-11-27，Apple M4、macOS 26.5 arm64、Go 1.27.1、真实 etcd 3.7.1。测试源码 `1279d253cf696f73ca7f1929a3994eadeb790796`。竞态测试连续两次通过，已用测试完成行及每轮验证见证两种方式核对。相关包同时通过 vet 与 Go 1.23 短测。

```sh
GOMAXPROCS=2 go test -race -p 1 ./tests/distributed \
  -run '^TestDurableWorldTLSDeployment$' -count=2 -v
```

- 一个原生 etcd 通过 mTLS 暴露客户端和 Peer 侦听器。两个侦听器均在没有客户端证书时拒绝握手。持证回环代理可完成 etcd JSON 事务。
- 两个原生 Worker 各经 HTTPS 代理加入同一世界。测试确认跨 Worker 迁移、权威 Epoch 递增、旧 Fence 拒写及原入口的跨 Cell 查询。
- 将目标替换为另一 CA 签发的证书后，新的 TLS 握手无法通过信任检查。旧入口转发失败，持久版本及权威保持原值。恢复证书后，客户端按同一命令 ID 重试，验证一次业务状态变化及一条持久回执。
- 证书由测试生成。Worker 的临时测试二进制通过 Go overlay 注入进程专用信任。日志中的握手拒绝来自预期负例。

本轮覆盖回环、单成员 etcd 和双 Worker 入口。多成员 Peer 复制、物理故障域、Gateway TLS 和生产证书策略使用独立验收。

[实际输出](phase-9-local-tls-verification.txt) · [部署方式](../../deployments/ha/README.md#本机-tls-验收)
