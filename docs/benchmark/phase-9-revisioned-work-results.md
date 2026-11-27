# Phase 9 · 工作索引修订证明与短程行军

Apple M4、32 GB、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1，GOMAXPROCS=4。Worker 与 etcd 在同一物理主机独立启动，连接使用回环。

## 存储扫描

同一构建 e4f8219、同一个 etcd 进程。每次读取前先修改 4,224 条同 owner 记录中的 128 条活跃记录，写入时间排除在扫描计时之外。其余记录含 128 字节公开组件和 1,024 字节私有组件。各模式独立执行三轮，每轮五次扫描。耗时、请求和响应字节采用各轮每次均值的中位数。

| 模式 | ms/次 | 范围请求 | 精确请求 | 响应字节 |
|---|---:|---:|---:|---:|
| V1 精确读取 | 109.088 | 33 | 44 | 12,843,195 |
| V1 冷缓存并逐键确认 | 64.570 | 33 | 45 | 1,518,515 |
| V2 同事务修订证明 | 17.132 | 5 | 2 | 1,254,020 |

V2 使用更大的标记分页，并从同一一致快照直接复用有效冷行。局部基准隔离了读取路径，没有计入跨 Worker RPC 或新增标记产生的写入成本。 [原始输出](phase-9-revisioned-work-native.txt) · [事务不变量和离线升级](../architecture/durable-worker-index.md) · [ADR](../adr/0010-revisioned-work-index.md)

## MMO 回环热点

每组 1,000 实体、128 移动者、128 观察者、固定种子 42，固定 Tick 配置 20 Hz。移动者集中在首个共享边界，客户端分阶段并行度 16，批量 AOI。每 250 ms 采集 Worker 计数，门槛为负载窗口内每 Worker 成功 Tick 频率至少 18 Hz。下表中慢任务并行度为每 Worker 实际上限，与客户端并行度独立。

| 构建 / 负载时长 | Worker 数 | 慢任务并行度 | 回合完成 / 计划 | 应用操作 / 错误 | 窗口内 Tick 失败 | 各 Worker 成功 Hz |
|---|---:|---:|---:|---:|---:|---|
| 101f894 V1 / 15 s | 4 | 4 | 31 / 300 | 7,998 / 0 | 1 | 6.960 / 13.443 / 19.995 / 19.995 |
| e4f8219 V2 / 15 s | 4 | 4 | 32 / 300 | 8,256 / 0 | 0 | 7.036 / 15.548 / 20.038 / 19.971 |
| e4f8219 V2 / 15 s 复测 | 4 | 4 | 30 / 300 | 7,740 / 0 | 1 | 8.172 / 14.506 / 20.022 / 20.023 |
| e4f8219 V2 / 15 s | 4 | 8 | 30 / 300 | 7,740 / 0 | 0 | 11.060 / 16.786 / 20.011 / 20.010 |
| e4f8219 V2 / 15 s | 4 | 16 | 27 / 300 | 6,966 / 0 | 1 | 7.630 / 9.674 / 19.960 / 19.961 |
| e4f8219 V2 / 60 s | 2 | 8 | 131 / 1,200 | 33,798 / 0 | 0 | 10.660 / 16.616 |

各次 MMO 负载均未达到门槛。短样本最慢 Worker 频率用于选择持续样本的并行度 8，默认值仍为 4。并行度 16 的单次样本表现更差。三个单次 Tick 失败都来自实体慢任务的权威修订冲突，进一步的实体任务归因待验证。60 秒近似对照见同一主机此前的双 Worker 样本，实际频率为 7.634 / 12.348 Hz、116 个回合。多个路径同时变化，数据只记录这一组合配置的观察结果。含准备阶段的前后 Prometheus 样本中，node-0 的平均采样、运动批次和实体任务时间分别为 24.503、24.486、23.864 ms。此前持续样本的相同三项为 40.711、21.688、36.701 ms。运动批次、移交及采样仍共同占用热点 Worker 的预算。 [此前持续样本](phase-9-motion-cadence.md) · [本轮原始负载](phase-9-revisioned-work-data.json)

## SLG 行军与到达

两 Worker、1,000 实体、64 移动部队、64 观察者、15 秒回环施压，启用 V2 与批量摄像机 AOI。使用 arrivals 场景反复发起短程计划。旧实现的 Worker 成功节拍达标，但接受计划时拒绝已过截止时间的事件，Bot 记录 223 次行军错误。修复保留原始绝对截止时间，让成功提交的计划在权威边界补执行。进程内事件驱动及混合模式的逻辑时钟可以停在当前时刻消费已到期事件，待执行队列保留原始截止时间顺序。 [旧版定向复现](phase-9-elapsed-plan-baseline.txt) · [模拟计划协议](../protocols/simulation-plan.md)

| 构建 | 应用操作 / 错误 | 到达数 | Tick 失败 | 各 Worker 成功 Hz | 工具退出码 |
|---|---:|---:|---:|---|---:|
| e4f8219 | 3,818 / 223 | 1,109 | 0 | 19.968 / 19.968 | 1 |
| 81e56ed | 3,471 / 0 | 1,149 | 0 | 20.004 / 19.935 | 0 |

结果证实了短程计划的功能回归，应用侧完成回合仍低于配置目标。成功行军都在报表截点前完成到达。计数和频率已用 Python 分数运算和 jq 两种方式验证，微基准用 Python 中位数和数值排序独立核算。 [原始负载样本](phase-9-revisioned-work-data.json)

## 工具验收

在两 Worker 回环环境使用远端验收入口。设定 5 Hz 的短样本通过，设定 1,000 Hz 的短样本如期失败，两者均留下跨 Cell 移交见证、原始抓取和节拍报告。这些样本标为 loopback_smoke。远端实际部署需要授权并提供独立物理设备清单。 [回环证据](phase-9-remote-cadence-loopback.json) · [远端验收运行方式](../../deployments/ha/README.md#已部署多主机验收)

## 复现

每个样本使用新的输出目录。示例中 Worker 的成功频率门槛为 18 Hz，失败退出时依然保存应用和 Worker 报表。仅在隔离的 etcd 实例进行存储微基准。

```sh
DWE_BENCH_ETCD=http://127.0.0.1:2379 GOMAXPROCS=4 \
  go test ./internal/authority -run '^$' -bench '^BenchmarkWorkerScopeChurn$' \
  -benchtime=5x -count=3 -benchmem

GOMAXPROCS=4 tools/capacity.py --output /tmp/dwe-v2-mmo --workers 2 \
  --scenarios mmo --entities 1000 --observers 128 --movers 128 --duration 60s \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --mmo-distribution cross \
  --seed 42 --batch-aoi --aoi-limit 512 --parallelism 16 \
  --tick-sample-ms 250 --min-worker-tick-hz 18 \
  --revisioned-work-index --durable-tick-parallelism 8

GOMAXPROCS=4 tools/capacity.py --output /tmp/dwe-v2-slg --workers 2 \
  --scenarios slg --entities 1000 --observers 64 --movers 64 --duration 15s \
  --world-size 4096 --chunk-size 16 --tick-hz 20 --slg-distribution arrivals \
  --seed 42 --batch-aoi --tick-sample-ms 250 --min-worker-tick-hz 18 \
  --revisioned-work-index
```

四 Worker MMO 短方案改用 15 秒与相应慢任务并行度。V1 对照检出 101f894，使用 scoped-work-index 并去掉新版专有开关。SLG 实际结果基于同一配置分别检出 e4f8219 和 81e56ed。
