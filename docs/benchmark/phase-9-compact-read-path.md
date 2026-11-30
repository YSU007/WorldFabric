# 紧凑运动采样对照

实验实现保存于 `research/compact-motion-read-path`，测试构建为 `45599bad839ed7d832486897aecc5daf05026027`。

## 实现

- `sticky_motion_compact_read_fusion` 将工作标记证明、成员和拓扑读取、首批物理基行及运动页合到同一线性一致的 etcd 事务。保留 96 项单事务读预算。原生 etcd 在 2 和 100 个运动实体的固定样本中均少一次后端请求。
- `sticky_motion_prelock_read` 将一次只读采样移到运动锁前。采样期间有受保护的本地写入、采样无效或仅需发布投影时，持锁重新读取。定时器截止在锁内计算。提交继续比较成员、拓扑、存储模式、基行和页。

两项默认关闭。两项都经过原生 etcd 定向竞态测试。测试覆盖标记截断、事务比较失败、集群身份更换、旧运动提交拒绝、受保护写入、未知提交结果、拓扑变化和定时器到期。 [存储与权威契约](../architecture/compact-motion-storage.md)

## 容量数据

同一 Mac 的 Linux arm64 容器，8 个 Worker，3 个 etcd 3.7.1 投票成员。WAL 和后端用独立 Btrfs NOCOW 卷，保留 30 秒历史，开启速度确认复用。每组使用新测试世界和测试卷，按顺序运行。各组基行修订提示启用。表中各组均为同一构建，三个可执行文件的 SHA-256 相同。较早构建另列于 JSON。

正式供给为 10,000 实体、1,000 个运动者和 1,000 个观察者，每 5 秒一轮。以 20 Hz 配置运行。验收要求全部轮次在时隙内完成，最大启动延迟 250 ms，输入及观察计数完整，应用错误为零且最慢 Worker 不低于 18 Hz。

| 配置 | 窗口 | 完成轮次 | 输入请求 | 应用错误 | 超时隙 | 最慢成功 Tick |
|---|---:|---:|---:|---:|---:|---:|
| 基行修订提示 | 120 s | 23/24 | 23,413 | 16 | 18 | 12.853659 Hz |
| 增加读取合并 | 120 s | 17/24 | 17,016 | 16 | 15 | 10.171788 Hz |
| 增加锁前预读 | 120 s | 17/24 | 17,264 | 15 | 15 | 5.801268 Hz |
| 两项同时启用 | 120 s | 24/24 | 24,000 | 0 | 16 | 10.050152 Hz |
| 增加读取合并 | 600 s | 120/120 | 120,000 | 0 | 43 | 15.192055 Hz |

- 读取合并组采用 8,589 次，回退 0 次。七个有运动的 Worker 的平均采样耗时从 49.482 ms 增至 57.788 ms，运动批次从 25.910 ms 增至 36.378 ms。
- 锁前预读组的七个有运动的 Worker 共试读 4,880 次，其中 4,171 次进入锁内重读（85.471311%）。平均采样耗时为 125.376 ms。
- 组合组完成 24,000 次观察。按优化组中最慢 Worker 的节拍选出长窗配置，短窗为 10.171788 Hz。十分钟完成全部输入与观察，最大启动延迟为 2,959.441003 ms，独立核验未通过。

长窗约 508 秒时采样捕获短暂无 Leader，随后原 Leader 重新当选。前 500 秒的最慢 Worker 同样低于门槛，为 15.121452 Hz。长窗的存储耗时汇总缺少稳定 Leader 条件，未用于对照。

测试共用同一主机及 Raft 组配置，各种配置在每个时长各运行一次正式窗口。存储等待和负载进度会随运行变化，不能由单次对照估计读取合并的独立影响。锁前样本的回退比例直接来自 Worker 计数。轮次、请求和错误对照报告与调度文件。节拍和阶段统计分别使用计数首末差与相邻增量计算，速率另用有理数计算交叉确认。数据已用两种方式验证。 [证据摘要与文件校验值](phase-9-compact-read-path.json)

## 复现

在实验提交的干净检出中执行，`dwe_out` 使用新目录，`dwe_etcd` 指向为 Docker 架构构建的 Linux etcd 3.7.1。对照组将 `"$@"` 置为空，处理组按示例给两条命令传入相同选项。用 `--mmo-duration-seconds 120` 运行短窗。

```sh
# 对照组使用 set --，十分钟处理组按下方设置。
set -- --sticky-motion-compact-read-fusion
python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$dwe_etcd" \
  --output "$dwe_out" --mode durable-cross-10k --mmo-duration-seconds 600 \
  --mmo-setup-budget-seconds 240 --etcd-retention-seconds 30 \
  --etcd-quota-backend-bytes 6442450944 --btrfs-nocow --etcd-leader-read-preference \
  --durable-motion-ack-velocity --durable-sticky-ownership --compare-motion-pages \
  --sticky-motion-pages --sticky-motion-marker-delta --sticky-motion-base-hints "$@"
python3 -B tools/verify_wal_media.py "$dwe_out" "$dwe_out/verified.json" A1 \
  --mode durable-cross-10k --mmo-duration-seconds 600 --mmo-setup-budget-seconds 240 \
  --btrfs-nocow --durable-sticky-ownership --compare-motion-pages \
  --sticky-motion-pages --sticky-motion-marker-delta --sticky-motion-base-hints "$@"
```
