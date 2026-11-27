# Phase 9 · 一次读取准备跨区移交

Apple M4、32 GB、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1，GOMAXPROCS=4。Worker 大世界、权威节点和负载工具在回环运行。

准备阶段从一次线性一致读取取得拓扑、成员、实体和迁移标记。权威层按实际实体速度和 Tick 截止时间重算候选。CAS 验证每条参与记录及源、目标、布局。本轮同时核对成员换代和目标边界，目标配置仅用来选择要读的键。

在隔离的原生 etcd 上，故障测试在准备事务成功后向 Worker 返回未知结果。Worker 按原迁移 ID 对账并完成交接。测试验证每个实体只推进一次状态版本和 Epoch，且 Fence 已更新。定向竞态测试还覆盖到期计时器、候选重分类和读写间成员、拓扑、标记变化。

[原生故障验证](phase-9-fused-preparation-fault.txt)

## 固定移交流量

同一实验固定每 Tick 跨区 12 个实体，Worker 并行度 8，V2 工作索引。每个模式三轮，每轮十次，表中取各轮均值中位数。两个构建之间的速度命令差异在计时区间内没有调用者。

| 构建与模式 | ms/Tick | etcd HTTP/Tick | 节点间 HTTP/Tick | B/Tick | allocs/Tick |
|---|---:|---:|---:|---:|---:|
| 0242434 逐实体 | 238.406 | 255 | 24 | 4,712,792 | 40,870 |
| ec9b4fd 逐实体 | 239.306 | 255 | 24 | 4,713,052 | 40,886 |
| 0242434 合批 | 47.151 | 17 | 2 | 2,200,916 | 8,167 |
| ec9b4fd 合批 | 49.619 | 14 | 2 | 2,056,725 | 7,559 |

合批减少三次 etcd 请求并降低分配量，本次合批的完整 Tick 中位数上升。单元测试在权威和 Worker 两处均核对准备恰好一次批读和一次 CAS。耗时、调用、分配已分别用 Python 和 Shell 核算。 [本轮原始基准](phase-9-fused-preparation-native.txt) · [基线原始基准](phase-9-readonly-activation-native.txt)

## 持续负载

沿用 1,000 实体、128 移动者、128 观察者、20 Hz、Worker 并行度 8、客户端并行度 16、V2 索引、合批与批量 AOI。表内 Tick 失败和频率限定在正式负载窗口。移交数与准备均值使用包含准备的前后 Prometheus 抓取区间。

| 构建 | Worker / 时长 | 完成 / 计划回合 | 应用操作 / 错误 | 窗口内 Tick 失败 | 各 Worker 成功 Hz | 移交数 | 准备 ms/次 |
|---|---:|---:|---:|---:|---|---:|---:|
| 66c561b | 2 / 60 s | 157 / 1,200 | 40,506 / 0 | 0 | 17.822 / 15.836 | 703 | 26.580 |
| ec9b4fd | 2 / 60 s | 155 / 1,200 | 39,990 / 0 | 0 | 14.545 / 14.763 | 1,563 | 18.189 |
| 66c561b | 4 / 15 s | 35 / 300 | 9,030 / 0 | 0 | 17.616 / 10.541 / 20.063 / 19.995 | 639 | 28.995 |
| ec9b4fd | 4 / 15 s | 38 / 300 | 9,804 / 0 | 0 | 18.726 / 12.953 / 20.000 / 20.068 | 644 | 13.280 |

实际跨区次数会随模拟节拍变化。两组节拍仍有 Worker 未达 18 Hz。负载数据已用 Python 与 JavaScript 两种方式核算。批处理保持显式开启。 [本轮原始采样](phase-9-fused-preparation-data.json) · [速度输入基线](phase-9-velocity-input-data.json)

## 复现

在 `ec9b4fd` 上使用隔离 etcd 执行。固定流量基线检出 `0242434`。持续负载使用[只读激活报告中的相同参数](phase-9-readonly-activation-results.md#复现)，使用独立输出目录。

```sh
DWE_BENCH_ETCD=http://127.0.0.1:2379 GOMAXPROCS=4   go test ./internal/meshnode -run '^$'   -bench '^BenchmarkDurableHandoffTick$/^parallelism=8$'   -benchtime=10x -count=3 -benchmem

DWE_TEST_ETCD=http://127.0.0.1:2379   go test -race ./internal/meshnode   -run '^TestTickHandoffPreparationLostACKReconcilesOriginalIDs$/^native$' -count=1
```
