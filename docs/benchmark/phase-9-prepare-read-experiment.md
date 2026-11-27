# Phase 9 · 批量移交 Prepare 读取实验

评估两种源权威状态读取方案。快照方案复用同一 Store 保留的规范 Tick 记录。混合读取在同一次线性一致事务中读取控制值，并只返回采样后更新的实体值。两种方案都在冻结及保存迁移包时比较实体、成员、拓扑和迁移标记。出现已确认的比较失败时以原迁移 ID 重读，提交结果未知时走原对账。两种方案的容量样本均低于既定节拍门槛。现有 Prepare 路径继续作为默认，实验源码保留在本机分支 `research/prepare-read-experiment`。

## 原生控制基准

Apple M4、macOS arm64、Go 1.27.1、etcd 3.7.1。每批 12 个实体，每条记录有一个私有组件和一条未来计时器。陈旧工况在计时前改写 3 个实体。每个测试臂运行三轮，每轮 20 批，表格为中位数。所有测试臂每批执行 2 个原生事务。时间及字节已用 Python 和 AWK 两种方式验证。 [快照基准](phase-9-prepare-read-snapshot-only-native.txt) · [混合基准](phase-9-prepare-read-filtered-native.txt)

| 私有组件 | 三条记录已变化 | 完整读取 ms / 批 | 混合读取 ms / 批 | 完整读取响应字节 / 批 | 混合读取响应字节 / 批 |
|---|---|---:|---:|---:|---:|
| 4 KiB | 否 | 12.842 | 11.514 | 102,401 | 4,303 |
| 4 KiB | 是 | 15.542 | 16.125 | 102,401 | 28,891 |
| 8 字节 | 否 | 6.742 | 9.614 | 15,221 | 4,363 |
| 8 字节 | 是 | 11.565 | 10.950 | 15,221 | 7,075 |

快照方案的独立 4 KiB 受控样本中，完整读取及快照路径的响应体中位数分别为 102,399 和 3,569 字节，耗时为 11.472 和 9.140 ms。混合方案减少所有夹具的读响应。原生写入与较高的读取请求开销仍在。紧凑记录的无改写样本中，混合方案耗时较高。

定向竞态覆盖混合样本、键缺失、较旧后端、Join 定时器变化及提交回包丢失。真实 etcd 压缩后，当前修订的混合精确读仍返回需要刷新的记录。快照方案另通过全量常规与竞态、vet、示例、Go 1.23 短测和迁移模糊测试。

## 持续回环

5,000 实体、256 个观察者、256 个运动实体、20 Hz、60 秒，多边界分布，独立 Worker 进程和单成员本机 etcd。每个组合运行一次。每个 Worker 的成功 Tick 门槛为 18 Hz。表中的完成回合属于客户端负载驱动。两种候选累计应用错误均为零。 [基线](phase-9-handoff-prepare-window-results.md) · [两种候选的窗口原始计数](phase-9-prepare-read-experiment-windows.json)

| Worker 数 | 版本 | 最低 Worker Hz | 完成 / 计划回合 | 节拍门槛 |
|---:|---|---:|---:|---|
| 4 | 原路径 `fef7941` | 13.090 | 89 / 1,200 | 未通过 |
| 4 | 快照 `dbd968f` | 10.914 | 91 / 1,200 | 未通过 |
| 4 | 混合 `14eacc6` | 12.204 | 82 / 1,200 | 未通过 |
| 8 | 原路径 `fef7941` | 12.070 | 82 / 1,200 | 未通过 |
| 8 | 快照 `dbd968f` | 11.360 | 82 / 1,200 | 未通过 |
| 8 | 混合 `14eacc6` | 11.578 | 80 / 1,200 | 未通过 |

窗口频率与阶段计数使用 Python 和 JavaScript 复核。八 Worker 的快照方案工作区有两份未提交文档，源代码来自记录的提交。具备输入和观察的整链路样本有不同的移交次数。当前样本用于选择接下来的试验方向，评估耗时因果需要固定移交数量的受控测试或重复时间窗。

```sh
git worktree add --detach /tmp/dwe-prepare-filtered research/prepare-read-experiment
cd /tmp/dwe-prepare-filtered
DWE_BENCH_ETCD=http://127.0.0.1:2379 GOMAXPROCS=2 go test -p 1 ./internal/authority \
  -run '^$' -bench '^BenchmarkNativeTickHandoffPrepare(HotStale|Small|SmallHotStale)?$' \
  -benchmem -benchtime=20x -count=3
```

用已记录的同配置命令分别在固定提交运行四、八 Worker 回环。原生基准使用独立的 etcd 测试实例。 [回环复现命令](phase-9-handoff-prepare-window-results.md#prepare-持锁分解)
