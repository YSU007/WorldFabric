# 发布构建的标准 MMO 复验

固定源码 `2fbba308b9a5763a713531f7348afb8670126e73`。两轮在同一台 Apple M4 的 OrbStack Linux arm64 运行，依次使用独立的普通 Btrfs 卷。每轮有八个 Worker 和三个 etcd 3.7.1 投票成员，建档 10,000 实体，配置 1,000 个运动者和 1,000 个观察者。每轮按 20 Hz 配置运行 120 秒。两轮比对了相同的二进制、固定独立权威和规范行预读参数。 [二进制摘要、参数及逐 Worker 采样](phase-9-mmo-release-recheck.json)

| 指标 | 第一轮 | 第二轮 |
|---|---:|---:|
| 已完成轮次 | 24/24 | 24/24 |
| 超出时隙的轮次 | 0 | 0 |
| 输入请求 | 24,000 | 24,000 |
| 应用错误 | 0 | 0 |
| 最慢 Worker 成功 Tick | 18.951186 Hz | 18.840695 Hz |

两轮均通过固定供给及 18 Hz 节拍门槛。正式校验器复核二进制、工作窗口、每个 Worker 的指标覆盖和 etcd 法定人数。独立复算对原始采样按 Worker 分组，逐间隔累计增量，并比对窗口首末计数和单调时钟。计数及节拍已用两种方式验证。输入和观察帧的 P50、P95、P99、P99.9 保留在报告中。 [校验输出和独立摘要](phase-9-mmo-release-recheck.txt)

固定独立权威以同一组参数执行两次。自动拆合与排空使用相同代码基线的原生进程回归另行验收。跨物理故障域、站点恢复指标和更长持续窗口仍需实际部署验证。 [自动拆合验收](phase-9-sticky-measured-balance.md)

在干净检出内为每轮使用新的空目录。环境和运行参数沿用前次预读对照。 [前次复现实验](phase-9-mmo-sticky-marker-prefetch.md)

```sh
python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$etcd_linux_arm64" \
  --output "$test_dir/prefetch-release-a" --mode durable-cross-10k \
  --etcd-retention-seconds 60 --etcd-quota-backend-bytes 6442450944 \
  --etcd-leader-read-preference --durable-motion-ack-velocity \
  --durable-sticky-ownership --sticky-motion-marker-delta --sticky-motion-marker-prefetch
python3 -B tools/verify_wal_media.py "$test_dir/prefetch-release-a" "$test_dir/prefetch-release-a-verified.json" A1 \
  --mode durable-cross-10k --durable-sticky-ownership --sticky-motion-marker-delta \
  --sticky-motion-marker-prefetch
```
