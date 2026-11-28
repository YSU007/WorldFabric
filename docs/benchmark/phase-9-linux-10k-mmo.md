# Linux 普通卷 10,000 实体 MMO 容量

Apple M4 上的 OrbStack Linux arm64。八个 Worker、三个 etcd 3.7.1 投票进程，WAL 和后端各使用一个普通 Btrfs 卷。Worker 与 Bot 使用 Go 1.27.1。试验使用固定 Cell 布局、20 Hz 名义 Tick、融合读、修订证明、94 行运动批和批量移交。所有组的 Go 源码一致。

每组初始化 10,000 个实体，包含 1,000 个运动玩家和 1,000 个观察者，沿多条 Cell 边界分布。发压窗口 120 秒。每 5 秒针对每个玩家提交一个输入并执行一次观察。门槛为发完 24 轮、无超时隙、最大起始滞后 250 ms、应用操作成功，以及每个 Worker 至少 18 个成功 Tick 每秒。

## 结果

| 历史保留 | 单成员配额 | 首次配额告警 s | 完成轮次 | 超时隙轮次 | 输入错误 / 实发 | 最慢成功 Tick Hz |
|---|---:|---:|---:|---:|---:|---:|
| 默认 | 2 GiB | 83.483 | 24 / 24 | 4 | 7,110 / 24,000 | 8.446 |
| 60 秒 | 2 GiB | 81.732 | 24 / 24 | 8 | 8,154 / 24,000 | 8.495 |
| 60 秒 | 4 GiB | 无 | 23 / 24 | 7 | 16 / 23,776 | 12.616 |

默认和 60 秒保留组都在三个投票成员的日志中观测到配额拒写。60 秒组执行了周期压缩，采样的最大后端文件大小为 2,147,995,648 B。两个组最后 30 秒的最慢成功节拍均为 0 Hz。

4 GiB 组的最大后端文件采样为 3,157,028,864 B，没有配额告警或 Worker Tick 执行错误。四个 30 秒段中最低的 Worker 节拍分别为 13.470、13.173、12.313 和 11.207 Hz。最后一轮中断，剩余 224 个输入未发。七个活跃节点仍低于 18 Hz。各组输入、告警时间和成功节拍已用两种方式验证，包括计划次数与容器实发统计、投票日志的时间戳与工作负载起点、指标首末差与逐次增量，以及有理数与十进制速率计算。 [证据和构建摘要](phase-9-linux-10k-mmo.json)

三组均未通过固定供给验收。活跃 Worker 的预测热记录数超过单次融合读取的 93 行范围，绝大多数工作采样回到独立标记读与分批精确读。配额只在本机临时集群配置。独立故障域与实际部署的配额依据待现场测量。

## 复现

复用 [普通卷实验的容器和 etcd 准备步骤](phase-9-wal-media-results.md#复现)。在包含该容量预设的仓库中创建干净工作树，再运行下列命令。参数 `source_dir` 指向干净工作树，`test_dir` 指向证据根目录，其中包含从固定镜像提取的 `etcd`。

~~~sh
python3 -B "$source_dir/tools/wal_media_experiment.py" --source "$source_dir" \
  --etcd "$test_dir/etcd" --output "$test_dir/default" --mode durable-cross-10k
python3 -B "$source_dir/tools/wal_media_experiment.py" --source "$source_dir" \
  --etcd "$test_dir/etcd" --output "$test_dir/retained" --mode durable-cross-10k --etcd-retention-seconds 60
python3 -B "$source_dir/tools/wal_media_experiment.py" --source "$source_dir" \
  --etcd "$test_dir/etcd" --output "$test_dir/room" --mode durable-cross-10k \
  --etcd-retention-seconds 60 --etcd-quota-backend-bytes 4294967296
~~~

每轮的 `capacity.exit`、`bot-schedule.json` 与 `worker-cadence.json` 分别保存退出结果、发压检查和 Tick 检查。固定供给校验器会拒绝有超时隙或应用错误的窗口。独立核对逐 Worker 计数、发压量、存储指标和日志，并归档失败记录。
