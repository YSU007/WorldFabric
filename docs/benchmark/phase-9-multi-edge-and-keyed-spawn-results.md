# Phase 9 · 多边界负载、V2 分页与键控创建

## V2 工作索引

使用 Apple M4、macOS 26.5 arm64、Go 1.27.1 和原生单成员 etcd 3.7.1。控制和候选使用相同的运行时与观测配置，只改变 V2 紧凑 marker 的起始页大小。每轮读取 128 条活跃记录和 4,096 条冷记录，同时核对最新移动位置和完整工作集。每组测三次、每次固定五轮，中位数由 Python 十进制统计和数值排序两种方式验证。 [原始基准记录](phase-9-multi-edge-and-keyed-spawn-native.txt)

| 每次采样 | 1,024 行页 | 2,048 行页 |
|---|---:|---:|
| 线性读取返回的实体 | 4,224 | 4,224 |
| 范围 HTTP 请求 | 5 | 3 |
| 精确事务 HTTP 请求 | 2 | 2 |
| 耗时中位数 | 18.268 ms | 15.931 ms |
| 分配字节中位数 | 15,217,768 | 15,435,937 |

```sh
GOMAXPROCS=4 DWE_BENCH_ETCD=http://127.0.0.1:2379 go test ./internal/authority \
  -run '^$' -bench '^BenchmarkWorkerScopeChurn$/^revisioned$' -benchtime=5x -count=3 -benchmem
```

定向测试模拟续页触发响应上限。Worker 保留首次快照修订和末端键，缩至 1,024 行同修订重试。响应头报告更晚存储修订时，工作集仍绑定到起始快照。

## 多边界 MMO

`cross-all` 把玩家轮流分配到多个相邻 Cell 边。四 Worker 小规模回环使用 48 实体、12 个运动实体、12 个观察者和 12 回合。四个源 Worker 分别提交 12、22、24、14 次外移。所有 312 次应用操作成功。此用例验证分布覆盖。

四、八 Worker 的 5,000 实体持续样本均有 256 个运动实体和 256 个观察者。名义时长 60 秒，配置节拍 20 Hz。下表按正式时间窗复核计数器，门槛为每 Worker 成功 Tick 至少 18 Hz。成功频率和操作次数已用 Python 及 JavaScript 分别核对。 [原始报告与采样](phase-9-multi-edge-and-keyed-spawn-load.json)

| Worker 数 | 完成 / 计划回合 | 应用操作 / 错误 | Worker 成功 Tick Hz | 门槛 |
|---:|---:|---:|---|---|
| 4 | 91 / 1,200 | 46,774 / 0 | 18.099 / 12.897 / 15.457 / 17.534 | 未过 |
| 8 | 81 / 1,200 | 41,634 / 0 | 17.261 / 14.040 / 12.455 / 11.563 / 11.992 / 12.190 / 14.172 / 17.476 | 未过 |

四 Worker 持续样本四个源节点分别提交 520、938、779、302 次外移。八 Worker 样本的每个节点都出现外移，八个节点均未达到门槛。原单边场景中只有两个 Worker 有外移。两种分布具有不同的交接负载。新增锁等待直方图与阶段计量的计数覆盖从进程准备至负载收尾。正式节拍使用单独的负载窗采样。

| Worker 数 | 各 Worker 的 Tick 锁等待均值范围 ms | 各 Worker 的命令锁等待均值范围 ms |
|---:|---:|---:|
| 4 | 3.237–5.314 | 10.433–16.227 |
| 8 | 2.497–4.850 | 6.560–12.918 |

锁等待用前后累计计数和耗时按 Worker 求均值。八 Worker 样本的锁等待范围较低，成功 Tick 仍低于门槛。单次回环结果可缩小排查范围。存储、实体移交和模拟阶段仍需在正式负载窗内一起复测。本轮又用四 Worker 短测确认两个运动锁路径都能按正式窗口计算计数和均值。由 Python 与 JavaScript 分别复核首尾指标。旧 Worker 只提供 Tick 指标时，原门槛仍适用。 [原始输出](phase-9-multi-edge-and-keyed-spawn-native.txt)


```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-cross-all --workers 4 8   --scenarios mmo --entities 5000 --observers 256 --movers 256 --duration 60s   --batch-aoi --revisioned-work-index --durable-tick-parallelism 8 --durable-handoff-batch   --world-size 4096 --chunk-size 16 --tick-hz 20 --tick-sample-ms 250 --min-worker-tick-hz 18   --seed 42 --timeout 300 --mmo-distribution cross-all --parallelism 16 --aoi-limit 512
```

## 键控创建故障验证

真实 etcd 和两个 Worker 执行两次竞态验收。代理收到目标 Worker 的成功响应后断开连接。非创建者 Worker 用原键查询已提交回执，核对同一 EntityID。移交 Cell 和重启原进程后只重放，改参数返回冲突。对照高水位、回执和权威的修订与额外实体数。另验证 `profilemesh.Runtime.SpawnKeyed` 在首次 HTTP 回包丢失时自动换入口确认。外部客户端凭据无法调用受信端点。 [协议](../protocols/entity-rpc.md#已实现的受信节点键控创建)

```sh
go test -race -v -count=2 ./tests/distributed -run '^TestKeyedSpawnSurvivesLostWorkerHTTPResponse$'
```


## 构建与回归

Go 候选 `ca29bac` 通过全量测试、竞态、vet、示例、Go 1.23 短测和迁移模糊测试。工具采样提交 `af4fb50` 通过 Python 工具测试和四 Worker 真实指标抓取。 [验证原始输出](phase-9-multi-edge-and-keyed-spawn-verification.txt)
