# 到期计时器移交的只读激活

持久 EventDriven Worker 可在跨区计时器事务提交后，用一次线性一致读取验证目标权威和拓扑，并发布本地投影。旧路径的额外 Forwarding 写入由该证明替换。源对明确缺失新路由的旧 Worker 使用原激活。其他错误保留已提交状态及目标工作索引，目标可根据其中的规范权威恢复。 [ADR 0028](../adr/0028-read-only-timer-activation.md)

标准 SLG 的旧激活请求在正式负载前后指标截面累计 9,313 次，服务处理累计 840.624417 秒，均值 90.263547 ms。Ready 请求累计 9,326 次，均值 68.173226 ms。两个计数截面覆盖各 Worker 的 HTTP 处理，和源 Tick 逐实体交接窗口略有差异。 [标准档基线](phase-9-linux-slg-standard-v4-watch.md)

## 原生定向对照

Apple M4，darwin arm64，Go 1.27.1，本机独立 etcd 3.7.1 存储进程。相同构建 `0690737b9e186e9a2656eae988f451721c6cc70e` 下，每轮四个实体执行真实到期与跨区移交。每组五次，每次十二轮。计时段包含 Worker 的一轮采样、到期执行、移交和发布。

| 指标 | 旧激活 | 只读激活 |
|---|---:|---:|
| 每轮耗时中位数 | 79.642309 ms | 66.590774 ms |
| 每轮存储 HTTP | 71 | 63 |
| 每轮节点间 HTTP | 8 | 8 |

每轮减少八次存储 HTTP，相当于每条移交省一次读取和一次共识事务。定向耗时中位数下降 16.387690%。计数、比率与中位数已用两种方式验证。原生竞态回归同时验证丢确认后唯一回执，原生多进程回归核对一条成功通知和未变化的 Committed 记录修订。 [原始日志](phase-9-event-read-only-activation-native.txt)

## Linux 中档同构建对照

构建 `efa391ab826544a8926df2af4d5fe5d9829d36df`。Apple M4 上的 OrbStack Linux arm64，八个 Worker、三个 etcd 3.7.1 投票成员和普通 Btrfs 卷。两组采用 11,000 个实体、5,000 个摄像机、1,000 个行军实体和 180 秒正式窗口。V4、Watch、锚点计划和快速准备均启用，显式激活开关为唯一配置差异。

| 指标 | 旧激活 | 只读激活 |
|---|---:|---:|
| 完成轮次 | 3/3 | 3/3 |
| 最慢 Worker 成功 Tick | 19.974824 Hz | 19.984173 Hz |
| 正式窗口逐实体移交 / 错误 | 1,048 / 0 | 1,048 / 0 |
| 正式窗口移交平均耗时 | 27.948743 ms | 25.164082 ms |
| 激活 HTTP 成功 / 总数 | 1,049 / 1,049 | 1,048 / 1,048 |
| 激活 HTTP 处理均值 | 5.384424 ms | 1.452956 ms |
| 行军提交 / 错误 | 1,427 / 0 | 1,426 / 0 |
| Bot 观测抵达 | 956 | 957 |

两组通过固定供给和 18 Hz 门槛。逐实体移交平均耗时下降 9.963459%。激活 HTTP 计数来自工作负载前后截面，旧组较正式窗口多包含一次请求。计数、时间和构建摘要已用两种方式验证。标准 110,000 实体规模仍待测量。 [归档摘要](phase-9-event-read-only-activation.json) · [独立核验](phase-9-event-read-only-activation-verify.txt)

```sh
git switch --detach efa391ab826544a8926df2af4d5fe5d9829d36df
for arm in off on; do
    set --
    if [ "$arm" = on ]; then set -- --durable-event-timer-activation; fi
    python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
        --output "$test_dir/activation-$arm" --mode durable-slg --slg-size intermediate \
        --work-cache-rows 16384 --event-work-marker-delta --event-work-marker-departures \
        --slg-troop-parallelism 8 --event-timer-work-cache --durable-event-timer-transfer \
        --event-settled-work-cache --event-work-marker-watch --event-anchored-plans "$@" || break
    python3 -B tools/verify_slg_capacity.py "$test_dir/activation-$arm" "$test_dir/activation-$arm-verified.json" \
        --slg-size intermediate --slg-troop-parallelism 8 --event-timer-work-cache \
        --durable-event-timer-transfer --event-settled-work-cache --event-work-marker-watch \
        --event-anchored-plans "$@" || break
done
```

全库普通复测中，目标只读激活和原回执已通过检查，源 Watch 在测试窗口未记录增量删除。组合夹具改为要求移交后出现新的完整 Watch 证明并确认源投影已清空。独立 Watch 夹具继续要求增量删除。三个真实 Worker 用例各通过三轮子进程竞态复测。 [失败与复测日志](phase-9-read-only-watch-regression.txt)
