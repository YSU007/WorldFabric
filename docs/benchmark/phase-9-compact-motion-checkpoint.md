# 紧凑运动页的离线快照恢复

本机原生测试为固定独立权威开启紧凑运动页、V2 工作索引和标记增量，分别启动源和恢复侧的三成员 etcd。源 Worker 将见证实体从西侧 Tick 到相邻 Cell，故障前物理基行仍停在 X=-0.04，最新位置与版本仅存在于运动页。源 Worker 硬停后，[快照工具](../../tools/checkpoint.sh) 保存包含最新页的切点。另一 Worker 在切点后发放更高实体 ID 并确认新命令。随后关闭源集群，隔离端点，将快照恢复到新的数据目录、地址和集群身份。恢复启用 revision bump。 [原生测试](../../tests/distributed/sticky_motion_page_checkpoint_test.go)

最终普通和子进程竞态回归均通过。两轮样本的物理基行修订为 10，运动页与备份切点修订为 12。恢复后的集群头部修订为 1,000,012，基行与运动页的字节和各自修订均保持快照值。纯诊断命令在 Worker 启动前检查合成位置与版本。精确回执对账保留切点内选定的两条回执，排除一条切点后的回执。 [普通测试](phase-9-compact-motion-checkpoint-native.txt) · [竞态测试](phase-9-compact-motion-checkpoint-race.txt)

在启动 Worker 前预留旧时间线已发放的 ID 2。重复预留后的序列数据及修订相同。恢复服务后分配 ID 3。新 Worker 使用不同 incarnation、新 Fence 和 Epoch 2，继续在运动页写入位置，并按原期限结算计时器一次。旧权威写入被拒绝，保留的回执可重放。关键修订、ID 和回执已由 Go 测试与独立 Python 对账或原始日志复核，数据已用两种方式验证。

本轮使用普通固定紧凑拓扑。已发布过备用接管的紧凑拓扑、跨物理机及真实异地存储取回仍需独立演练。 [同集群紧凑备用接管](phase-9-compact-motion-standby.md)

```sh
GOFLAGS=-race GORACE=halt_on_error=1 go test -v ./tests/distributed \
  -run '^TestNativeCompactMotionCheckpointRestore$' -count=1
```
