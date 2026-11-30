# V2 运动页的同 Cell 接管与快照恢复

实现随主线以显式配置提供，`research/guarded-motion-standby` 保留独立实验记录。V2 在新命名空间固定备用名单。接管重写基行时，源和目标的页级围栏随权威记录同事务提交。原 Gateway 收到结果未知的传输错误时只清除本次使用的路由提示，后续命令可重新查找当前权威。 [运行契约](../adr/0042-guarded-motion-standby.md)

## 带载接管

构建 `95374f50d2d9a2083a978fb054627321eb3afad1` 在单台 Mac 的原生 Linux arm64 容器运行。八个活动 Worker 和一个同 Cell 备用使用三秒租约。三个 etcd 3.7.1 投票成员使用普通 Btrfs 持久卷和 30 秒历史保留。120 秒窗口建档 5,000 个实体，每 5 秒向 256 个运动者发出输入，尝试观察同一批玩家。工具验证了两端实例身份及 V2、页级提交和基行复用的实际活动。

| 项目 | 实测 |
|---|---:|
| 完成轮次 | 24/24 |
| 超时隙 | 0 |
| 输入实发 | 6,144 |
| 全窗应用错误 | 37 |
| 原 Gateway 会话恢复上界 | 4.630111866 s |
| 故障前确认回执保留 | 2/2 |
| 停顿期间继续成功 Tick 的其余 Worker | 7 |

主 Worker 以 SIGKILL 退出。源先前持有 612 个实体，见证玩家的 Epoch 从 1 增至 2，GeometryVersion 保持 1。备用保留玩家位置和定时器，使用原会话确认新输入。旧权威的存储写入及内部请求被拒绝，原定时器结算一次。全窗错误包含 36 次输入和 1 次观察帧失败，最终实发 5,888 次观察。此夹具核验故障后的恢复与持久性，同时保留整窗应用错误。 [验收摘要及原始证据校验值](phase-9-guarded-motion-standby.json)

从客户端探测帧直接重算故障许可到恢复的间隔，再与工具时间线和独立验收输出比对。供给使用计划乘积与 Bot 原始计数复核，错误使用各操作计数求和。已用两种方式验证。

## 原生竞态与离线恢复

V1 与 V2 进程组均通过备用接管。V2 在单个事务修订中保存新速度回执、推进位置和分组围栏。测试暂停路由发布，确认旧写入拒绝，发布后原 Gateway 会话在任何刷新观察前提交新命令。采用 V1 备用配置的 Worker 被 V2 命名空间拒绝注册。 [进程测试](../../tests/distributed/sticky_motion_page_standby_test.go)

V1 与 V2 快照在独立三成员 etcd 集群中还原。V2 核对物理基行、页头与分组围栏，切点前两条确认回执保留，切点后的对照回执缺席。新实例续写 V2 页并拒绝旧 Fence。持久定时器结算与基行、页级围栏在同一修订写入。 [快照测试](../../tests/distributed/sticky_motion_page_checkpoint_test.go)

## 合并构建复测

按原固定供给在同一台 Mac 顺序运行构建 `1902fd3dadb7495918031f1b4ed1525b5789aed7`。两组的 World Worker、Bot 和 etcd 二进制摘要完全一致。采用上一轮严格的 600 秒模式，运行八个 Worker 和三个真实投票成员。两组分别使用新建的普通 Btrfs 和 Btrfs NOCOW 持久卷，WAL 同步保持开启。此场景没有注入故障，固定权威配置未启用备用 Worker。

| 项目 | 普通 Btrfs | Btrfs NOCOW |
|---|---:|---:|
| 完成轮次 | 120/120 | 120/120 |
| 输入及观察实发 | 各 120,000 | 各 120,000 |
| 应用错误 | 16 | 0 |
| 超时隙 | 8 | 0 |
| 最慢 Worker | 19.427859 Hz | 19.892820 Hz |
| 最大启动延迟 | 5,061.237870 ms | 10.180658 ms |
| 严格验收 | 未通过 | 通过 |

普通卷组有两个投票成员记录 4.898062115 秒和 6.181603999 秒的 WAL 同步。该组有两个 Worker 记录权威事务结果未知。NOCOW 组的 Tick 失败为零。轮次、供给和 Tick 节拍已用两种方式验证。每组运行一次，卷配置与宿主负载均进入结果解释。 [复现命令](phase-9-guard-proved-motion-capacity.md#复现)

复现 NOCOW 组时，在两条容量命令中均加 `--btrfs-nocow` 并使用本节的构建。全库普通测试通过，分布式包通过 98 个顶层用例。依赖额外旧二进制的 5 个可选子用例跳过。全库短竞态、`go vet`、Go 1.23.0 构建和 228 个 Python 工具测试通过。原生故障与快照用例另行使用竞态运行。

## 复现

将 `dwe_etcd` 指向 Linux arm64 的 etcd 3.7.1，将 `dwe_out` 指向新目录。带载夹具使用同一新测试世界，故障动作只结束夹具内的主 Worker。

```sh
python3 -B tools/loaded_recovery_experiment.py --source "$PWD" --output "$dwe_out" \
  --etcd "$dwe_etcd" --mode sticky-cross-all --sticky-motion-pages --guarded-motion-v2
python3 -B tools/verify_loaded_recovery.py "$dwe_out" "$dwe_out/verified.json" \
  sticky-cross-all --sticky-motion-pages --guarded-motion-v2
go test -race -timeout=12m ./tests/distributed \
  -run '^(TestNativeStickyMotionPageStandbyRecoversLatestPageAndGatewaySessions|TestNativeCompactMotionCheckpointRestore)$' -count=1 -v
```

本次接管与快照用例在单物理主机运行。独立故障域之间的真实整机退出和目标部署的业务 RPO/RTO 仍需现场证据。
