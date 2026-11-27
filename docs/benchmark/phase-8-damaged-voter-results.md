# 投票成员 WAL 损坏与恢复

原生 etcd 三投票成员、两个 Worker，共用一台主机。测试使用独立临时数据目录。停掉一个 follower，再把该成员 WAL 的首条记录改为无效载荷。以原目录重启后，etcd 进程退出并报告 protobuf 无效编码。另两个成员仍组成多数派，在线 Worker 继续写入。

从原集群移除受损成员，在同一端点用新目录添加 learner，追平后晋升。成员变更保留 etcd 的严格重配置检查。测试分别从成员列表和逐端点健康、状态查询核对原 ClusterID、原健康成员 ID、替代成员身份和投票人数。三个健康投票成员已用两种方式验证。

替代端点独立读回多数派期间提交的业务记录。实体权威和当前 Fence 保持原值，过期 Fence 被拒绝。命令重放保持已有行修订，到期计时器只提交一次。受损文件实验覆盖 WAL 无法解码及在线多数派补员。独立硬件上的 I/O 和文件系统故障需要部署内测量。

```sh
GOFLAGS=-race go test ./tests/distributed \
  -run '^TestAuthorityEtcdReplacesVoterWithDamagedWAL$' -count=1 -v
```

[普通与竞态执行输出](phase-8-damaged-voter-verify.txt)
