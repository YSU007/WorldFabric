# 周期负载均衡调度者接管

2026-11-28，Apple M4、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1。测试源码 `edcae78`。本机三个投票进程、协调器、两个活跃 Worker、一个同 Cell 备用 Worker 和一个预备拆分目标。测试使用 3 秒成员租约和 150 毫秒均衡间隔。测试进程、协调器和 Worker 均启用竞态检测。

先核对优先 Worker 的调度角色与其成员键共用实际租约。强制结束该 Worker，等待原成员消失、同 Cell 备用节点接管以及另一持有者注册。接管保留原空间几何。之后通过普通定时器入口只增添四个待处理事件，以实际采样触发一笔新的自动拆分。验收检查新 ChangeID、第三个 Cell 激活、迁移实体 Epoch 更新和全部待处理定时器保留。

三轮均通过。观测到 `west` 的调度角色由 `spare-west` 接管，拓扑从初始版本 1 进入接管版本 2，再进入拆分版本 3。通过次数和角色变更已用两种方式验证。首次集成断言误要求几何版本逐一增加，修正后的断言要求几何变更严格递增、同 Cell 改派保留有效几何。权威层的定向竞态覆盖旧角色围栏、优先成员竞态、确认丢失和已经保留计划的恢复。 [真实进程竞态输出](phase-9-balancer-failover-race.json) · [测试源码](../../tests/distributed/balancer_failover_test.go)

```sh
GOFLAGS=-race GORACE=halt_on_error=1 go test -race -p 1 ./tests/distributed \
  -run '^TestAutomaticBalancerResumesAfterWorkerKill$' -count=3
```

`make verify`、三个运行示例、Go 1.23 短测、Linux amd64/arm64 构建、移交模糊测试和 Python 工具测试通过。 [全库回归](phase-9-balancer-failover-verify.txt)
