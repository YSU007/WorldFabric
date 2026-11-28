# 标准 MMO 十分钟持续压测

两个串行样本使用同一构建 `52128f91b34475b771ea9e4b291b155cc42c4fa9` 和独立普通卷。在本机 Apple M4、OrbStack Linux arm64 上运行八个 Worker、三个 etcd 3.7.1 投票成员。场景建档 10,000 实体，含 1,000 个运动者和 1,000 个观察者。两次均配置 20 Hz Tick、600 秒窗口和 5 秒绝对发压时隙。命令和二进制摘要一致，试验参数差异为周期 MVCC 保留时间。 [构建、资源和逐 Worker 结果](phase-9-mmo-soak.json)

| 指标 | 保留 60 秒 | 保留 30 秒 |
|---|---:|---:|
| 完成轮次 | 111/120 | 118/120 |
| 超出时隙的轮次 | 80 | 83 |
| 已发出输入 | 111,458 | 119,000 |
| 应用错误 | 19 | 5 |
| 全窗最慢 Worker 成功 Tick | 12.988680 Hz | 13.123781 Hz |
| 首分钟最慢 Worker 成功 Tick | 19.603074 Hz | 19.065368 Hz |
| 最慢分钟的最低成功 Tick | 9.059013 Hz | 11.544399 Hz |

两组均未达到固定供给及 18 Hz 门槛。60 秒组从第三分钟降到门槛以下，30 秒组从第二分钟降到门槛以下。工作索引采样和持久运动提交同时变慢。两组降速与各自首个压缩至少 500,000 个历史版本的批次出现在同一分钟。缩短保留期使观测到的后端文件峰值下降，长窗节拍仍低于门槛。该对照是两个单机串行样本，压缩、写入负载和共享资源的成本仍需进一步隔离。

两个窗口的 Worker Tick 失败计数为零。成功 Tick 频率通过完整区间首末计数和逐采样增量两种算法核对。正式验收拒绝两次实际供给不足的记录，独立复算保留各段覆盖率、计划轮次、实际输入和错误。输入和观察帧的 P50、P95、P99、P99.9 均保留在结果文件中。 [校验输出](phase-9-mmo-soak.txt)

短窗的通过记录保留在原复验报告。该证据适用于其测量时长。十分钟结果进入容量风险，后续用持久写入量和历史版本数评估优化，再按同一固定供给复测。 [发布短窗复验](phase-9-mmo-release-recheck.md)

两次使用不同的新目录，分别提供保留期参数。离线核验必须显式选用相同的窗口长度。

```sh
python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$etcd_linux_arm64" \
  --output "$test_dir/ret60" --mode durable-cross-10k --mmo-duration-seconds 600 \
  --etcd-retention-seconds 60 --etcd-quota-backend-bytes 6442450944 \
  --etcd-leader-read-preference --durable-motion-ack-velocity --durable-sticky-ownership \
  --sticky-motion-marker-delta --sticky-motion-marker-prefetch
python3 -B tools/verify_wal_media.py "$test_dir/ret60" "$test_dir/ret60-verified.json" A1 \
  --mode durable-cross-10k --mmo-duration-seconds 600 --durable-sticky-ownership \
  --sticky-motion-marker-delta --sticky-motion-marker-prefetch
python3 -B tools/worker_cadence.py "$test_dir/ret60/A1/capacity/mmo-8" --segment-seconds 60
```
