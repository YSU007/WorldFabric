# 守卫速度输入与同 Cell 运动的共享事务

在隔离分支 `research/guarded-motion-native` 验证权威层原型，源码 `2df4f44552001e4f390073c6377a3575de15927e`。原型限定已有运动样本，并要求守卫速度输入前后的运动均留在同一 Cell。遇到到期计时器、未完成迁移、越界或边缘停步时拒绝组合路径。一次提交核对成员、拓扑、每条权威记录修订和各命令回执缺失。它先用守卫命令的逻辑状态生成独立回执，再在同一提交中推进一次原有运动。

事务返回未知时，原调用结束前只发送一次写入，恢复按原命令 ID 查询回执。回执匹配的重试不再推进运动。确认前变更了成员、拓扑、规范行或回执时，组合事务不会部分提交。

## 竞态与 native 故障

定向测试覆盖守卫判定、结果重放、重复目标、独立运动、并发成员或拓扑变化、定时器、请求上限以及矛盾确认。全仓短竞态测试、Go 1.23.0 的权威相关包和 `go vet` 通过。 [定向竞态](phase-9-guarded-motion-targeted-race.txt) · [构建检查](phase-9-guarded-motion-verification.txt)

2026-11-28，Apple M4、macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1。三个本机投票成员组成独立测试集群。测试等实际 etcd 确认成功后丢弃 HTTP 回包，核对两条实体状态和一条独立回执处于同一修订，重复原命令不再产生权威写入。连续三轮通过，轮数、修订及成员已用两种方式验证。 [本机故障日志](phase-9-guarded-motion-native.txt) · [成员](phase-9-guarded-motion-members.json)

```sh
DWE_BENCH_ETCD_CLUSTER=http://127.0.0.1:2379,http://127.0.0.1:3379,http://127.0.0.1:4379 \
  GOMAXPROCS=2 go test -race -p 1 ./internal/authority -run '^TestNativeGuardedMotionLostCommitReply$' \
    -count=3 -v -timeout 2m
```

上述命令在研究提交及独立测试集群中运行。原型仍单独获取精确证明。后续 Worker 集成需要让活动行、围栏和回执键来自同一融合快照，再验证队列、取消、未知确认、投影后回包和热点容量。当前运行路径维持发布版。
