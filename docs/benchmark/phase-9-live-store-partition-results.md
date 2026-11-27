# 活 Worker 的存储断链与接管

2026-11-27，Apple M4、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1。候选 `5f90523` 的定向竞态测试连续两轮通过。按测试通过行和每轮进程健康见证分别核对。

测试让原 Worker 单独通过回环存储代理连接 etcd，备用 Worker 与其他活动 Worker 直接访问原存储。关闭代理的现有连接并在断链期间中止新的连接。原 Worker 的同一 PID 仍返回健康。代理观察到真实事务和续租连接被中止。断链前已确认的实体位置保持原值，断链尝试没有生成回执。

旧租约消失后，备用 Worker 发布新的拓扑权威并提升 Epoch。重新接通存储，原入口的旧 Epoch、Fence 请求返回 409，持久修订不变。客户端以原命令 ID 重试成功。插入不同位移后再次重复原命令 ID，由回执返回并保留新位置。

```sh
GOMAXPROCS=2 go test -race -p 1 ./tests/distributed \
  -run '^TestAutomaticStandbyFencesLiveWorkerAfterStoreLinkPartition$' -count=2 -v
```

[实际测试输出](phase-9-live-store-partition-verification.txt)
