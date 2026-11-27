# 固定 Tick 纯运动直交

## 原生存储

2026-11-27，Apple M4、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1。实测源码 `eba45b4cb48c2010659f31238a677fbd78c84e9e`。两个对照路径复用同一组三投票成员，客户端固定通过当前 leader 请求。每组为三个八批次样本的中位数。投票成员、事务次数和样本中位数已用两种方式验证，分别使用 Python Decimal 与 JavaScript。

计量从已采样状态开始，包含目标和源的两次独立确认。固定 64 B 私有组件、短公共组件和每实体一个未来计时器。V4 首先读取、准备，再由目标读和合并写。V5 由目标读和直接提交。V4 与 V5 后续各读两次。总 HTTP 事务数由每批六次降为四次，复制写由两次降为一次。计时区间包含后端 JSON 格式的真实网络往返。存储请求和响应正文不含 Raft 节点间流量与磁盘写入。

| 实体/批 | 路径 | ms/批 | 请求正文 B/批 | 响应正文 B/批 | 堆分配 B/批 |
|---:|---|---:|---:|---:|---:|
| 1 | V4 | 21.151219 | 9,976 | 15,513 | 143,184 |
| 1 | V5 | 9.554990 | 5,970 | 11,071 | 93,064 |
| 4 | V4 | 22.321229 | 30,792 | 41,408 | 446,775 |
| 4 | V5 | 13.489234 | 17,726 | 28,786 | 279,750 |
| 12 | V4 | 30.873588 | 86,336 | 110,619 | 1,277,113 |
| 12 | V5 | 15.797870 | 49,093 | 76,234 | 702,486 |

[原始基准](phase-9-direct-handoff-native.txt) · [指标与成员证据](phase-9-direct-handoff-native.json)

```sh
DWE_BENCH_ETCD=http://127.0.0.1:12379 GOMAXPROCS=2 go test -p 1 \
  ./internal/authority -run '^$' -bench '^BenchmarkNativeDirectTickHandoff$' \
  -benchmem -benchtime=8x -count=3 -v
```

## MMO 跨多边界负载

以同一代码 `a5e74b7931f694215d23829af30df4a96aab2adb` 各运行一次。两组各启动四个 Worker 和三个独立 etcd 投票进程，固定 5,000 实体、256 个移动玩家、256 个观察者、4,096 × 4,096 地图和 60 秒申请负载。两组使用修订工作索引、批量观察和 V4，候选组同时启用 V5。两次选举出的本机 leader 不同。正式窗口使用 Worker 运维计数及实际起止时间。节点频率、阶段均值、HTTP 计数及应用错误已用两种方式验证。

| 指标 | V4 | V4 + V5 |
|---|---:|---:|
| 完成应用回合 / 请求回合 | 22 / 1,200 | 23 / 1,200 |
| 应用操作 / 错误 | 11,308 / 0 | 11,822 / 0 |
| 最慢 Worker 成功 Tick | 3.647 Hz，node-2 | 2.964 Hz，node-1 |
| 输入 P95 ms | 298.549 | 287.131 |
| 共享观察采集 P95 ms | 184.960 | 207.095 |
| V5 端点成功 / 4xx | 0 / 0 | 401 / 35 |

node-1 的实体任务均值由 92.065 ms 增至 141.670 ms，采样均值由 102.720 ms 增至 113.919 ms，锁内运动阶段由 41.579 ms 增至 64.936 ms。两个窗口均低于 18 Hz 工程门槛。一对窗口不足以把差异归因到单一阶段。直交保留于研究分支，主分支继续使用现有移交。 [正式窗口和成员记录](phase-9-direct-handoff-windows.json)

从 `research/direct-tick-handoff` 可复测 V5。V4 对照移除命令最后一个选项。

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-direct-handoff \
  --scenarios mmo --workers 4 --etcd-members 3 --entities 5000 \
  --observers 256 --movers 256 --duration 60s --batch-aoi \
  --revisioned-work-index --durable-tick-parallelism 8 --world-size 4096 \
  --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 --min-worker-tick-hz 18 \
  --seed 42 --timeout 480 --mmo-distribution cross-all --parallelism 16 \
  --aoi-limit 512 --durable-handoff-batch --durable-target-commit --durable-direct-handoff
```

## 故障和滚动兼容

三投票成员故障夹具从目标 Worker 到 etcd 的请求中核对两个成员修订、拓扑、原始记录修订、未使用的 MigrationID 和迁移屏障。修订索引的移出、移入和同批终态由独立的内存事务用例核对。提交前停掉两个成员时，将实际 CAS 送到存活成员。少数派拒绝事务，恢复后实体、终态标记和屏障保持原值。提交后停掉多数派并丢应答时，恢复后核对同一提交修订、单次位移和计时器。旧 Fence 拒写，命令重新提交只产生一次业务回执。

混合回环使用研究提交 `3aeb8ff24d9609df81c520d1da369e670af95226` 与主分支前任 `5dbabd08852e401cd0c4658288847abf549369c8`。旧 Worker 使用移除 V5 字段的原配置。两 Worker、1,000 实体、128 个移动玩家、128 个观察者的 15 秒申请窗口中，新节点向旧节点尝试 V5 93 次，旧节点记录 93 次未知路由 4xx，并完成 71 次 V4 目标提交。共完成 56 个应用回合、14,448 次应用操作，错误为零。计数已用两种方式验证。 [混合运行证据](phase-9-direct-handoff-mixed.json)

主分支回归在旧代码上复现了实体以新 Epoch 回到原节点后，旧采样仍执行位移的问题。修复后，同节点早期 Epoch 的慢 Tick 只读取当前权威，不推进位移。三轮定向竞态通过。主分支通过常规与竞态测试、Go vet、可运行示例、Go 1.23 快速测试、Linux 双架构构建、迁移历史 fuzz 和 Python 工具测试。

[三投票成员故障及 Epoch 回归日志](phase-9-direct-handoff-verification.txt)
