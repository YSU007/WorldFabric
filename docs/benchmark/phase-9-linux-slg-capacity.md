# Linux 三投票成员 SLG 容量

普通 Btrfs WAL 和后端卷位于同一台 Apple M4 的 OrbStack Linux arm64 容器。八个独立 Worker 通过三个 etcd 投票成员运行同一个持久世界。地图边长 4,096，Chunk 边长 16。Worker 目标为 20 Hz，工程门槛为实际成功 Tick 至少 18 Hz。固定供给窗为 180 秒，每 60 秒发起一轮。每轮处理行军、抵达查询和 5,000 个摄像机的平移与 LOD 轮换。

## 11,000 实体档

本组使用构建 `3d04b643825622b165695b93e7912a2b1cc7f2ef`。当前夹具验证精确回合、每级可见性投影次数、异步抵达和 Bot 所维护的在途数。摄像机投影由一次批量候选采集供应各个摄像机。

| 指标 | 观测 |
|---|---:|
| 城池、资源点、部队 | 5,000 / 5,000 / 1,000 |
| 设置耗时 s | 70.618 |
| 完整轮次 / 计划 | 3 / 3 |
| 摄像机批量采集 | 3 |
| 摄像机 LOD0、LOD1、LOD2 投影 | 5,000 / 5,000 / 5,000 |
| 抵达查询 | 3,000 |
| Bot 开始行军 / 观测抵达 / 结束时本地在途 | 1,397 / 962 / 435 |
| 应用操作 / 错误 | 19,400 / 0 |
| 最慢成功 Tick Hz | 19.980 |
| Worker Tick 执行错误 | 0 |

节拍通过 18 Hz 门槛。批量采集 P50 为 80.691 ms，P99 为 128.340 ms。本组有三个采集样本，P99 等于最大值。投影、结算和节拍已用两种方式验证。投票成员的角色与磁盘样本完整。容器内 `ps` 失败，CPU 和 RSS 无样本。Bot 的在途数反映其最近一次查询结果。 [已核验摘要](phase-9-linux-slg-capacity-intermediate.json) · [并行复核输出](phase-9-linux-slg-capacity-intermediate-verify.txt)

## 复现

按照 [普通卷实验](phase-9-wal-media-results.md#复现) 准备固定镜像和 etcd。

~~~sh
python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
    --output "$test_dir/slg-intermediate" --mode durable-slg --slg-size intermediate
python3 -B tools/verify_slg_capacity.py "$test_dir/slg-intermediate" \
    "$test_dir/slg-intermediate-verified.json" --slg-size intermediate
~~~

`--slg-size standard` 使用 100,000 个静态对象和 10,000 支部队，摄像机数和固定供给保持一致。初始化在固定供给窗之前执行。独立物理故障域验收另行记录。
