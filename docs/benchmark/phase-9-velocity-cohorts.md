# Phase 9 · 按物理运动页接纳输入

百万实体 4+4 双主机试验的 13 个完整轮次均在观察开始前超过了 5 秒。完整轮的输入和观察阶段中位数分别为 6.1502103 秒和 2.8466291 秒。最慢 Worker 的完整输入阶段样本累计使用了每 Tick 28 条预算的 99.447279%。这一比例来自完全落入输入阶段的采样区间。容量结果仍由固定轮次、输入和 Worker 节拍判据共同验收。

可选的 `sticky_motion_tick_velocity_cohorts` 让 Worker 每 Tick 最多接纳 48 条。同一物理页最多接纳 28 条，其余输入留在原队列，每个实体仍维持先到先处理。热运动按完整物理页和实际事务预算分批。冷启动在热运动之后取得当前证明，并按物理页顺序处理，逐批推进共享的 roster stamp。每个事务继续限制为 28 条输入、96 项比较和 96 项写入及 768 KiB 编码预算。物理页、成员、拓扑及幂等回执仍在事务内核验。调用方在投影发布后收到成功确认。回执结果未知时可用原命令 ID 对账。

容量夹具可启用 `--sticky-motion-tick-velocity-cohorts`。矩阵选项为 `--mmo-tick-velocity-cohorts`。两者均要求原 28 条宽页配置、守卫停止和冷启动批处理。Worker 的入队上限指标为 48，正式采样保留 `dwe_world_motion_tick_velocity_cohort_ticks_total`，只计入实际发布且成功确认超过 28 条输入的 Tick。

## 定向验证

三投票者本机 etcd 3.7.1 验证了分散在 48 个页上的冷启动。一个 Tick 内三笔独立物理事务各自完成围栏及确认，所有 48 条输入都能按原命令 ID 读出回执。内存夹具另验证同页延期、队列溢出、热冷提交、连续 stamp 和第二笔确认丢失。

在 Apple M4、macOS arm64、Go 1.27.1、`GOMAXPROCS=2` 下测量固定 64 条请求、四个页的进程内入队筛选。三次采样的中位耗时为原 28 条 2,674 ns、48 条 4,004 ns，分别分配 504 B 和 1,016 B。该测试只覆盖队列筛选。事务耗时、Worker 节拍和完整轮次仍需容量对照。

```sh
GOMAXPROCS=2 go test -p 1 -run '^$' -bench '^BenchmarkVelocityCohortAdmission$' -benchtime=200ms -count=3 -benchmem ./internal/meshnode
```
