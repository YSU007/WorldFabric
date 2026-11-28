# 紧凑运动页十分钟对照

同一构建 `45d68d30fb8c8088dfdcce85ca36f9b816094d44` 在本机 OrbStack Linux arm64 上串行运行两组。每组使用独立存储卷、八个 Worker、三个 etcd 3.7.1 投票成员和 60 秒周期 MVCC 保留。工作负载为 10,000 实体，含 1,000 个观察者和 1,000 个运动者，配置 20 Hz、600 秒和 5 秒固定发压时隙。两个进程命令仅在紧凑页开关上不同。 [构建、输入、分位数及原始证据摘要](phase-9-compact-motion-soak.json)

| 指标 | 完整基行 | 紧凑运动页 |
|---|---:|---:|
| 完成轮次 | 95/120 | 100/120 |
| 实际输入 | 95,290 | 100,775 |
| 应用错误 | 16 | 16 |
| 最慢 Worker 成功 Tick | 9.943304 Hz | 9.525297 Hz |
| Worker Tick 失败 | 0 | 0 |
| 输入 P50 | 72.941 ms | 89.504 ms |
| 输入 P95 | 164.691 ms | 136.851 ms |
| 输入 P99 | 555.844 ms | 191.374 ms |
| 输入 P99.9 | 1,751.348 ms | 1,072.414 ms |
| capacity-0 的实际 PUT | 6,013,804 | 597,917 |
| capacity-0 的实际 PUT/s | 10,178.960 | 1,012.322 |
| 采样到的后端文件峰值 | 1,244,798,976 B | 266,485,760 B |

两组均未通过固定供给及 18 Hz 门槛，严格离线验证均以轮次不足退出。两组实际完成量不同，表中的延迟和写入量属于各自的实际供给。原生单页测试另确认，两个同页运动实体在同一事务中只产生一次物理 PUT，两个完整基行均保留原修订。 [原生测试](../../internal/authority/motion_page_native_test.go)

capacity-0 的观测 PUT 速率下降 90.054763%。该值使用各自窗口内完整探针的首末计数和实际采样时间计算。每个投票成员独立记录和核算，各副本同一份写入只在本副本计数中出现。计数由相邻增量和首末差核对。Tick 用逐采样增量和首末计数核对，轮次用 Bot 发压事件和报告核对。速率差比例分别用有理数和十进制计算。上述计数、节拍和速率差均已用两种方式验证。

早期窗口因共享页导致的同 Tick 跨批自冲突而主动停止。此表使用已修复批次继承围栏的构建。该页组随后发现工作标记沿用 etcd 的默认 128 条分页。恢复修订版索引的 2,048 条预算及可选标记增量使用新的独立样本验证。紧凑页组运行期间有短时本机定向测试；两组无法提供专用物理主机隔离。 [分页与写入契约](../architecture/compact-motion-storage.md)

## 复现

在上述构建运行两次。使用新输出目录，紧凑页组额外提供 `--sticky-motion-pages`。

```sh
python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$etcd_linux_arm64" \
  --output "$trial_dir" --mode durable-cross-10k --mmo-duration-seconds 600 \
  --etcd-retention-seconds 60 --etcd-quota-backend-bytes 6442450944 \
  --etcd-leader-read-preference --durable-sticky-ownership --compare-motion-pages

python3 -B tools/verify_wal_media.py "$trial_dir" "$trial_dir/verified.json" A1 \
  --mode durable-cross-10k --mmo-duration-seconds 600 \
  --durable-sticky-ownership --compare-motion-pages
```

该构建额外以同频探针采集各投票成员的实际 `etcd_mvcc_put_total`。后续构建将该计数直接纳入资源采样。依据已保存的工作负载起止时间筛选完整探针，按副本计算 PUT 计数与持续时间。 [采样实现](../../tools/capacity_resources.py)
