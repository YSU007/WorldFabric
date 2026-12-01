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

## 主线中间规模补测

主线构建 `020c0b8` 在同一 Mac、普通 Btrfs 卷和三个同步投票成员上顺序补测 2 与 4 Worker。新组按原 10 Hz 与 30 Hz 试验的对应 Profile 启动命令，仅替换 Worker 数量。首尾规模见上表，各次试验按其构建记录归属。

| Profile | 目标 Tick | Worker | 完成轮次 | 最慢 Worker 成功 Tick |
|---|---:|---:|---:|---:|
| MMO | 10 Hz | 2 | 24/24 | 9.999104 Hz |
| MMO | 10 Hz | 4 | 24/24 | 9.996678 Hz |
| MMO | 30 Hz | 2 | 24/24 | 29.533204 Hz |
| MMO | 30 Hz | 4 | 24/24 | 29.439253 Hz |
| SLG | 10 Hz | 2 | 3/3 | 10.003628 Hz |
| SLG | 10 Hz | 4 | 3/3 | 10.002510 Hz |
| SLG | 30 Hz | 2 | 3/3 | 29.994245 Hz |
| SLG | 30 Hz | 4 | 3/3 | 29.998087 Hz |

各组通过固定供给、时隙和成功 Tick 门槛。应用错误、Tick 失败、漏轮和中断均为零。八组的最大轮次启动延迟为 35.192210 ms。实验卷均已回收。按正式验证器和原始时刻及计数独立复算，已用两种方式验证。 [主线机器可读证据](phase-9-durable-scaling-rates-middle-main.json)

复用上面的命令并将 `--workers 1 8` 替换为 `--workers 2 4`，使用记录的构建与新输出目录。矩阵描述单物理宿主中不同 Worker 数量的固定供给。百万实体、多机容量和物理故障各自验收。
