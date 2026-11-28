# 紧凑运动页与固定 Cell 备用接管

## 原生进程

原生回归使用三个真实 etcd 投票成员、独立主备 Worker、相邻 Worker 和两个 Gateway 会话。源 Worker 持续写入紧凑页，测试强制终止该进程，在备用基行写入后暂停路由发布，再丢弃已经持久提交的发布确认。暂停期间目标尚不可用，目标运动页尚未建立。

最终竞态回归依次观测源运动页修订 15、备用持久基行修订 19、发布回执修订 20、备用运动页修订 21、原 Gateway 新输入回执修订 23。Epoch 从 1 增至 2，原玩家与跨区观察者的帧序号均从 1 增至 2。公开位置、待执行计时器和私有组件与源最终状态一致。过期提交返回实际围栏错误。重启旧主后，其旧内部入口和新建实体请求仍被拒绝。普通回归及带子进程竞态检测的回归通过。由上一发布提交 `5451573` 构建的紧凑 Worker 在注册及写入前拒绝进入新格式。修订顺序、Epoch 及客户端帧序号已用两种方式验证。 [测试](../../tests/distributed/sticky_motion_page_standby_test.go) · [测试输出](phase-9-compact-motion-standby-native.txt)

```sh
DWE_TEST_PRE_STANDBY_COMPACT_WORLDD="$test_dir/previous-worldd" \
  GOFLAGS=-race go test -race -count=1 -v ./tests/distributed \
  -run '^TestNativeStickyMotionPageStandbyRecoversLatestPageAndGatewaySessions$'
```

## Linux 普通卷带载演练

构建 `ba434579f6b18a13538dbcd1ac37437e7498702d` 在本机 OrbStack Linux arm64 运行。三成员 etcd 3.7.1 使用独立的 Btrfs WAL 与后端卷。八个活动 Worker 与一个同 Cell 备用 Worker 使用 3 秒租约，开启紧凑运动和修订版工作标记增量。正式工作窗口持续 120 秒，创建 5,000 个实体，每轮有 256 个运动者和 256 个观察者，交替跨多个边界。 [离线复核与原始证据哈希](phase-9-compact-motion-standby-loaded.json)

| 项 | 观测 |
|---|---:|
| 计划及完成轮次 | 24/24 |
| 实发输入 | 6,144 |
| 输入错误／观察帧错误 | 11／1 |
| 原 Gateway 会话恢复上界 | 4.061545537 秒 |
| 原计时器到期至首次确认 | 174.913039 毫秒 |
| 源 Worker 故障许可时成功／尝试的标记增量证明 | 1,386／1,386 |

源 Worker 实际以 SIGKILL 退出。备用 Worker 在 Epoch 2 确认原会话的新输入，GeometryVersion 保持 1。见证实体的权威 Cell 为 `cell-4`，空间 Cell 为 `cell-5`。故障前已确认的输入和原始登记回执保留。原计时器在原截止时间后由备用 Worker 结算一次，重放登记请求后持久状态及回执不变。旧写在存储事务中被拒绝，旧内部命令返回 409 且无回执。故障窗内七个存活 Worker 有成功 Tick，六个确认了运动。负载错误按全窗口汇总。恢复上界、计时器偏移、供给、Epoch 和围栏已用两种方式验证。 [独立复算](phase-9-compact-motion-standby-independent.txt)

本轮使用一台主机，记录单次故障演练及整窗工作负载错误。恢复上界用于此样本，独立物理故障域与部署 RPO/RTO 待验收。 [独立权威的完整行对照](phase-9-linux-loaded-sticky-standby.md) · [无故障标准容量](phase-9-compact-velocity-capacity.md)

```sh
python3 -B tools/loaded_recovery_experiment.py --source "$PWD" \
  --etcd "$test_dir/etcd" --output "$test_dir/raw" \
  --mode sticky-cross-all --sticky-motion-pages
python3 -B tools/verify_loaded_recovery.py "$test_dir/raw" \
  "$test_dir/verified.json" sticky-cross-all --sticky-motion-pages
```
