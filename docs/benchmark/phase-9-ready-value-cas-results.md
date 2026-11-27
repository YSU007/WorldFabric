# Phase 9 · 按规范 Ready 值提交跨区移交

## 权威提交及故障

源在已知 Prepare 成功后保留内部封存记录及控制修订。当目标持久化 `TargetReady`，源可在同一事务比较 Ready 规范值、迁移使用标记、两端成员和拓扑，并原子写入新权威和终态。事务仍以目标实际持久化状态为准。比较失败、旧后端或预算超出时走原读取和修订 CAS。未知响应按原迁移 ID 对账。发布候选 `91e26f6` 在原事务预算内进一步把精确比较值的总量限制为 64 KiB。 [决策与围栏](../adr/0011-batched-motion-handoff.md#2026-11-27--直接比较持久-ready)

初版候选 `919fde3` 连续两轮通过真实进程的 Ready 回包丢失、目标旧端点和 Activate 回包丢失。两轮三成员 etcd 试验均先确认带逐实体 Value 比较的源 Commit 成功，然后丢弃确认并停掉多数成员。多数派恢复后，断言原迁移终态、旧 Fence 拒写、单次位移、计时器和幂等回执。预算候选连续三轮通过定向竞态，覆盖错误 Ready、编码差异、旧后端、大小回退和已提交的未知响应。 [三成员故障日志](phase-9-ready-value-cas-faults.txt) · [预算及原生请求次数](phase-9-ready-value-cas-budget.txt)

预算候选另通过全库竞态、vet、三个演示、Go 1.23.0 短测、Python 工具测试和迁移历史模糊测试。 [最终候选验证](phase-9-ready-value-cas-verification.txt)

## 原生受控 Commit

Apple M4、macOS arm64、Go 1.27.1、单成员 etcd 3.7.1。初版 `919fde3` 在每批真实目标 Ready 之后计量源 Commit。每个测试臂三轮，每轮 20 次。报告时间和 HTTP 请求体字节中位数。Python Decimal 与 AWK 独立复核。经典读取路径执行两个顺序事务，直接比较路径执行一个事务。 [原始基准](phase-9-ready-value-cas-native.txt)

| 每批实体 | 每实体私有组件 | 经典耗时 ms | 直接比较耗时 ms | 经典请求字节 | 直接比较请求字节 |
|---:|---:|---:|---:|---:|---:|
| 1 | 32 字节 | 6.872 | 6.185 | 3,908 | 5,225 |
| 1 | 4 KiB | 8.052 | 6.574 | 18,361 | 34,130 |
| 12 | 32 字节 | 10.402 | 8.363 | 35,876 | 56,578 |
| 12 | 4 KiB | 14.241 | 15.448 | 209,315 | 403,447 |

直接比较将 Ready 值加入后续写请求。上表最大夹具耗时与请求体均增加。发布候选的原生回归确认此夹具走经典分支，恰好使用两个事务。其他三个夹具仍使用一个事务。回归采集与较早候选的常规套件共用主机，此处使用它验证请求次数。 [预算回归](phase-9-ready-value-cas-budget.txt)

## 同配置回环

初版候选 `919fde3`，四或八本机 Worker，5,000 实体、256 个运动实体、256 个观察者。多边界场景 60 秒，20 Hz 配置。门槛要求每个 Worker 至少 18 Hz。应用错误计数为零。两组整链路节拍均未达到门槛。两组分别有一次持续样本，移交次数、最慢节点及 bot 回合进度可随运行变化。时间和计数由 Python 与 JavaScript 核对。 [基线](phase-9-handoff-prepare-window-results.md) · [窗口数据](phase-9-ready-value-cas-windows.json)

| Worker 数 | 初版最低成功 Hz | 完成 / 计划回合 | 最慢 Worker 的 Commit 均值及次数 |
|---:|---:|---:|---:|
| 4 | 13.350 | 84 / 1,200 | 9.067 ms，361 次 |
| 8 | 12.463 | 74 / 1,200 | 10.474 ms，445 次 |

一次已发布的四 Worker 本机对照将所有进程的 `GOMAXPROCS` 调为 2。配置保持同样负载，最低节拍 11.968 Hz，完成 87 / 1,200 回合，应用错误为零。这一次敏感性采样也低于门槛。存储请求、节拍和超时需要在独立物理故障域另行测量。


## 发布版本复测

在运行代码提交 `6ea5318` 上复测带 64 KiB 预算的版本。配置与上节的四、八 Worker 相同，工作树干净，两个正式窗口各采样一次。计数和均值由 Python 与 JavaScript 复核。两组应用错误和 Worker Tick 失败均为零。最慢 Worker 仍低于 18 Hz 门槛。 [窗口原始记录](phase-9-ready-value-cas-windows.json)

| Worker 数 | 最低成功 Tick Hz | 完成 / 计划回合 | 应用操作 | 最慢 Worker 的 Commit 均值及次数 |
|---:|---:|---:|---:|---:|
| 4 | 15.133 | 86 / 1,200 | 44,204 | 8.649 ms，330 次 |
| 8 | 16.032 | 82 / 1,200 | 42,148 | 9.032 ms，350 次 |

同一提交的 `worldd`、`gatewayd` 与 `worldctl` 通过 Linux arm64、amd64 交叉构建。用 `file` 和 Go 构建信息独立核对产物架构，Go 构建信息还确认了来源提交。 [发布验证](phase-9-ready-value-cas-published.txt)

```sh
DWE_BENCH_ETCD=http://127.0.0.1:2379 GOMAXPROCS=2 go test -p 1 ./internal/authority \
  -run '^$' -bench '^BenchmarkNativeTickHandoffCommit$' -benchmem -benchtime=20x -count=3
```

原生基准使用专用的本机 etcd，三个直接比较夹具及大型回退均硬断言事务次数。 [回环复现参数](phase-9-handoff-prepare-window-results.md#prepare-持锁分解)
