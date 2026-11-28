# 标准 MMO 的空间跟随与固定独立权威对照

源码 `9683856d5b4e76875f76fdaa6c61ffd1c0d4d483`。本机 Apple M4、OrbStack Linux arm64、八个 Worker、三个 etcd 3.7.1 投票成员，普通 Btrfs WAL 与后端卷。两组二进制哈希相同，依次使用隔离卷各跑一次。均配置 20 Hz、120 秒、24 个 5 秒时隙、10,000 实体、1,000 个移动者及 1,000 个观察者。输入位置使用相同种子和多边界分布，唯一区别为启用固定独立权威。 [构建、配置、原始计数摘要及分位数](phase-9-mmo-sticky-pair.json)

| 正式窗指标 | 空间跟随权威 | 固定独立权威 |
|---|---:|---:|
| 实体建档 | 10,000/10,000 | 10,000/10,000 |
| 轮次 | 24/24 | 24/24 |
| 输入请求 / 错误 | 24,000 / 0 | 24,000 / 0 |
| 观察请求 / 错误 | 24,000 / 0 | 24,000 / 0 |
| Worker Tick 失败 | 0 | 0 |
| 最慢 Worker 成功 Tick | 13.020910 Hz | 17.494647 Hz |
| 已确认写入的运动行 | 1,581,844 | 2,079,240 |
| 正式窗采样区间内自动移交尝试 | 2,421 | 0 |
| 前后采样包围区间内自动移交尝试 | 2,453 | 0 |
| 输入 P50 / P95 | 58.148515 / 102.554514 ms | 48.661665 / 80.752320 ms |
| 输入 P99 / P99.9 | 150.058424 / 345.069763 ms | 106.974788 / 438.695197 ms |
| 批量观察帧 P99 / P99.9 | 322.363888 / 322.363888 ms | 288.883970 / 288.883970 ms |

两组通过固定供给和持久运动校验，两组均未达到每 Worker 18 Hz。固定独立组的最慢成功 Tick 在这次观测中高 34.358097%，输入 P99 下降，P99.9 上升。运动行计数允许同一实体跨 Tick 重复出现。前后采样包围区间包含正式窗口的边缘，正式窗采样区间依据首末成功的窗内采样。轮次、发压、节拍和移交计数已用两种方式验证。 [两套核验记录](phase-9-mmo-sticky-pair-verify.txt)

固定独立组最慢 Worker 的平均采样为 31.295 ms，其中标记范围读取为 9.447 ms，规范行读取为 13.560 ms，运动提交阶段为 23.026 ms。这里的运动提交耗时来自独立阶段。两组的 etcd Leader 由不同投票成员担任。单对串行样本保留了此次运行的因子差异，容量结论依赖更多同构建重复窗口和独立物理节点实测。

在干净的源码检出目录运行压测。 `etcd_linux_arm64` 指向与构建摘要一致的可执行文件。两次使用不同的空输出目录。

```sh
python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$etcd_linux_arm64" \
  --output "$test_dir/coupled" --mode durable-cross-10k --etcd-retention-seconds 60 \
  --etcd-quota-backend-bytes 6442450944 --etcd-leader-read-preference --durable-motion-ack-velocity
python3 -B tools/verify_wal_media.py "$test_dir/coupled" "$test_dir/coupled-verified.json" A1 \
  --mode durable-cross-10k
```

固定独立组将路径中的 `coupled` 改为 `sticky`，并给两个命令都增加 `--durable-sticky-ownership`。校验命令在节拍门槛未达标时返回 1，仍输出可审查的采样摘要。
