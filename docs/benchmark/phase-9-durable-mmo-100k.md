# Phase 9 十万实体持久化 MMO

在一台 Mac 的 Linux arm64 容器内运行八个 Worker 和三个 native etcd 3.7.1 投票成员，WAL 和后端使用普通 Btrfs 持久卷。两组均使用种子 42、随机游走、100,000 实体、5,000 个运动者和 5,000 个观察者。正式窗口为 120 秒，每 5 秒一轮，目标 Tick 为 20 Hz，每个 Worker 至少达到 18 Hz。每轮提供 5,000 次输入与 5,000 次观察，单观察响应上限为 512 项。

| 配置 | 建档结果 | 正式轮次 | 输入及错误 | 观察及错误 | 最慢 Worker | 验收 |
|---|---|---:|---:|---:|---:|---|
| 规范记录，`47574f5` | Bot 进程在 1320 秒预算结束。建档阶段的独立样本至少确认 45,194 个实体。 | 无有效报告 | 无有效报告 | 无有效报告 | 无有效报告 | 未通过 |
| V2 守卫页，`402f568` | 1012.395341274 秒建档 100,000 实体，建档和发现均无错误。 | 8/24 | 43,322 次，64 次错误 | 40,000 次，零错误 | 5.924046 Hz | 未通过 |

V2 组有 9 轮启动，全部超过各自时隙，其中 1 轮被窗口结束中断，其余 15 轮未启动。8 次完整共享帧均成功，整段观察 P95 为 1.717180881 秒。输入阶段 P50 为 12.179050594 秒，P95 为 15.802150604 秒。最慢 Worker 低于 18 Hz，8 个 Worker 均无硬 Tick 错误。

建档期接近四万五千实体时，规范记录组的最慢 Worker 为 11.924792 Hz，V2 组在 46,919 实体附近为 19.972449 Hz。V2 组在 89,937 实体附近为 19.953199 Hz。这些是阶段采样，两组同时改变了多项配置，基线没有可比正式窗口。

V2 组正式期每 Worker 的单 Tick 库存采样均值约 74–92 ms，运动提交约 55–62 ms，发布约 14–15 ms。运动提交平均约四个事务每 Worker 每 Tick。容量候选继续用当前围栏证明复用基记录，并在事务的比较次数、写条数和字节边界内尝试减少提交次数。

输入、观察和 Tick 按 Bot 明细和离线 Gate 汇总核对；吞吐用实际覆盖时段与每 Worker 的原始计数复算。已用两种方式验证。 [构建、参数、窗口和原始数据摘要](phase-9-durable-mmo-100k.json)

## 复现

用独立目录保存证据。使用 Linux arm64 etcd 3.7.1，并在对应提交的干净 Git 工作树中运行。

```sh
python3 -B tools/capacity_scaling.py run --source . --etcd /path/to/linux-arm64/etcd \
  --output /tmp/dwe-mmo-100k-v2 --profiles mmo --workers 8 --tick-hz 20 \
  --mmo-distribution walk --mmo-entities 100000 --mmo-movers 5000 --mmo-observers 5000 \
  --mmo-motion-storage guarded-v2 --mmo-marker-watch --mmo-parallelism 64 \
  --mmo-work-cache-rows 16384 --mmo-setup-budget-seconds 2400
python3 -B tools/capacity_scaling.py verify /tmp/dwe-mmo-100k-v2
```

规范记录组使用提交 `47574f5`，去掉 V2、Watch、工作缓存参数和并行度覆盖，并将建档预算设为 1200 秒。十万测试是持久容量中档。原 10,000 实体的十分钟正式门槛仍以已通过的发布复测为准。 [原十分钟门槛](phase-9-ordinary-volume-io.md#合并-aoi-优化后的最终复测)
