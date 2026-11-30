# 10 Hz 与 30 Hz 的本机持久容量对照

采用 [20 Hz 矩阵](phase-9-durable-scaling-matrix.md) 的同一构建、同一二进制摘要和同一负载形状。每个 Profile 分别以 1 和 8 Worker 运行 10 Hz 与 30 Hz。最低成功 Tick 门槛分别为 9 Hz 与 27 Hz，继续核验固定轮次、零应用及 Tick 失败、时隙和原生三成员存储。本次每组顺序运行一次，使用同一物理宿主和普通 Btrfs 持久卷。

| Profile | 目标 Tick | Worker | 完成轮次 | 超时隙 | 应用错误 | 最慢成功 Tick | 验收 |
|---|---:|---:|---:|---:|---:|---:|---|
| MMO | 10 Hz | 1 | 24/24 | 0 | 0 | 10.002476 Hz | 通过 |
| MMO | 10 Hz | 8 | 24/24 | 0 | 0 | 10.001186 Hz | 通过 |
| MMO | 30 Hz | 1 | 24/24 | 0 | 0 | 27.261179 Hz | 通过 |
| MMO | 30 Hz | 8 | 24/24 | 0 | 0 | 28.104559 Hz | 通过 |
| SLG | 10 Hz | 1 | 3/3 | 0 | 0 | 9.986786 Hz | 通过 |
| SLG | 10 Hz | 8 | 3/3 | 0 | 0 | 9.994872 Hz | 通过 |
| SLG | 30 Hz | 1 | 3/3 | 0 | 0 | 29.997194 Hz | 通过 |
| SLG | 30 Hz | 8 | 3/3 | 0 | 0 | 29.999982 Hz | 通过 |

各组总供给按场景计划与 Bot 明细对账，成功 Tick 按首尾差及逐样本差之和独立重算。已用两种方式验证。逐组原始文件摘要、分位数、采样及判定原因见附档。 [机器可读证据](phase-9-durable-scaling-rates.json)

复现时沿用 20 Hz 的工具和 Linux etcd，使用全新输出路径。

```sh
python3 -B tools/capacity_scaling.py run --source "$PWD" --etcd "$dwe_etcd" \
  --output "$dwe_out" --workers 1 8 --tick-hz 10 30 --mmo-distribution walk
python3 -B tools/capacity_scaling.py verify "$dwe_out"
```

10 Hz 与 30 Hz 的 2 和 4 Worker 组未测。百万实体和物理多机扩展保持独立验收。
