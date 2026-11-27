# 同 Cell 运动批的有界并行提交

2026-11-28，Apple M4、macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1。隔离提交 `54fd8f3e2a26efd2d53444f4a1b2984a62f6e51d`。两组使用同一源码，分别验证串行与两批并行。

## 调度与一致性

每波候选的 EntityID 唯一，批组互不相交。共用从成员和拓扑读取得到的只读 MotionWriter，每个事务继续比较成员、拓扑和每个实体的规范行修订。每组独立合并错误与拆批结果。所有组返回后才释放 Worker 的运动锁，随后按原来的顺序处理标量回退和计时器等慢任务。明确未生效的比较冲突和操作超限仍使用原分批逻辑。未知提交保持终止，同 Tick 不重放。取消后等待在途组退出，后续组不开始。 [定向竞态](phase-9-parallel-motion-race.txt)

正式窗口读取已返回成功的批次与实体运动步数，且独立记录未知结果、明确未生效的拆批和实际派发多个批的波次。运动步数可包含触及世界边界时的停止。跨区移交使用其他指标。 [指标语义](../architecture/observability.md)

## 等量发压

每次在同一台主机启动 4 个独立 Worker、3 个原生 etcd 投票成员，创建 5,000 实体，含 256 个运动实体和 256 个观察者。负载包含多条 Cell 边界。配置 20 Hz，验收要求每个 Worker 的实际成功 Tick 达到 18 Hz。正式发压 60 秒，每 5 秒一轮。两组均完成全部 12 轮。

| 指标 | 串行 | 两批并行 |
|---|---:|---:|
| 输入操作 | 3,072 | 3,072 |
| 应用操作 | 6,168 | 6,168 |
| 应用错误 | 0 | 0 |
| node-0 成功 Tick Hz | 16.711 | 15.616 |
| node-1 成功 Tick Hz | 7.660 | 9.007 |
| node-2 成功 Tick Hz | 7.861 | 9.678 |
| node-3 成功 Tick Hz | 8.347 | 10.215 |
| 输入 P95 ms | 280.384 | 254.122 |
| 输入 P99 ms | 334.814 | 310.007 |
| 已确认运动批 | 2,862 | 3,575 |
| 已确认实体运动步数 | 119,919 | 145,308 |
| 并行波次 | 0 | 1,697 |
| 拆批 | 0 | 0 |
| 未知提交 | 0 | 0 |

首轮 node-1 至 node-3 的正式窗口中，串行的平均运动阶段耗时为 54.662 至 55.904 ms，两批并行为 39.420 至 41.544 ms。node-0 没有达到实际并发所需的移动实体数，节拍下降。每组 3,072 次输入和 6,168 次应用操作，两组错误均为零。复测按相反顺序运行。

计数与阶段均值取每个 Worker 的完整负载窗口首尾样本，避开启动和建图。阶段均值是每个 Worker 自身的观测。分位数来自负载生成器。输入数、毫秒换算、计数、节拍和三投票成员身份已用两种方式验证。


反序复测先并行，再串行。两次配对中，最慢 Worker 的节拍分别从 7.660 到 9.007 Hz、从 8.498 到 8.798 Hz。第二轮的输入 P99 增加，node-0 两轮节拍均下降。三台实际执行并行波次的 Worker，第二轮运动阶段平均耗时由 51.105 至 51.784 ms 变为 44.182 至 45.264 ms。所有样本均低于全 Worker 18 Hz 验收门槛。

### 反序复测

| 指标 | 串行 | 两批并行 |
|---|---:|---:|
| 输入操作 | 3,072 | 3,072 |
| 应用操作 | 6,168 | 6,168 |
| 应用错误 | 0 | 0 |
| node-0 成功 Tick Hz | 17.767 | 16.426 |
| node-1 成功 Tick Hz | 8.498 | 8.815 |
| node-2 成功 Tick Hz | 8.850 | 8.798 |
| node-3 成功 Tick Hz | 8.900 | 9.233 |
| 输入 P95 ms | 265.796 | 267.807 |
| 输入 P99 ms | 305.328 | 315.915 |
| 已确认运动批 | 3,117 | 3,239 |
| 已确认实体运动步数 | 132,023 | 135,183 |
| 并行波次 | 0 | 1,579 |
| 拆批 | 0 | 0 |
| 未知提交 | 0 | 0 |


并行提交的配置、代码和回归保存在 `research/parallel-durable-motion`。取舍包括低运动节点的节拍下降和输入尾延迟随负载变化。本轮优先验证配置更少、首轮节拍更高的单批容量方案。独立物理故障域的容量、恢复和业务暂停时间仍待验收。 [正式窗口](phase-9-parallel-motion-windows.json) · [发压证据](phase-9-parallel-motion-schedules.json) · [原生投票成员](phase-9-parallel-motion-members.json)

## 复现

```sh
git worktree add --detach /tmp/dwe-parallel-motion 54fd8f3e2a26efd2d53444f4a1b2984a62f6e51d
cd /tmp/dwe-parallel-motion
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-motion-serial \
  --scenarios mmo --workers 4 --etcd-members 3 --entities 5000 \
  --observers 256 --movers 256 --duration 60s --round-interval 5s \
  --max-bot-start-lag-ms 250 --batch-aoi --revisioned-work-index \
  --durable-tick-parallelism 8 --world-size 4096 --chunk-size 16 \
  --tick-hz 20 --tick-sample-ms 250 --min-worker-tick-hz 18 --seed 42 \
  --timeout 480 --mmo-distribution cross-all --parallelism 16 \
  --aoi-limit 512 --durable-handoff-batch --durable-target-commit
```

并行组使用独立输出目录和 `--durable-motion-parallelism 2`。定向故障测试需切至包含原生用例的提交 `ed611ca6a2e0fe05d2c1d5f1da9cac6b55820ca3`。启动独立 etcd，设置 `DWE_TEST_ETCD` 为其客户端地址，再执行 `go test -race ./internal/meshnode -run '^TestDurableMotionGroups' -count=3 -v`。其中一个用例在原生事务返回成功后丢弃确认，验证同波的另一批有独立回执、错误保持可区分、两个实体集合的位置和版本各推进一步且未知投影不提前发布。
