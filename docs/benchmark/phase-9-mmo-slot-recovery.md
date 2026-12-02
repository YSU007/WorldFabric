# Phase 9 · MMO 固定时隙内恢复

带载连续故障基线在硬停主 Worker 时记录过 guarded velocity 连接重置。Bot 对整轮输入先执行一次原始供给，然后仅重放暂时不可用的输入，保留原操作 ID、速度和权威校验条件。非暂时性错误保留。重放仍需真实业务确认，由 Worker 的持久回执处理已提交但响应丢失的输入。

共享 AOI 帧暂时不可用时，Bot 重试完整帧。每轮保留原计划开始时间和绝对结束时间，等待或请求触及边界时保留未完成状态。输入重放给同一时隙的观察阶段预留最多 250 ms。报告逐项保留逻辑供给、最终结果和延迟，并另记应用层重放次数及恢复计数。通过 Bot 参数 `-mmo-round-recovery` 启用。

## 同构建对照

两轮使用 `15abba7beb6291e24fbe1572424b11fa01d9f35d` 构建，程序摘要、Docker 镜像、供给参数和故障计划一致。每轮启动独立的本机 Linux arm64 集群。本机规模为 5,000 实体、256 移动者和 256 观察者。先硬停 etcd Leader，再硬停主 Worker。

| 指标 | 关闭时隙恢复 | 启用时隙恢复 |
|---|---:|---:|
| 完成轮次 | 24/24 | 24/24 |
| 输入尝试 | 6,144 | 6,144 |
| 观察尝试 | 5,888 | 6,144 |
| 输入错误 | 39 | 0 |
| 观察帧失败 | 1 | 0 |
| 轮次超时 | 0 | 0 |
| 原 Gateway 会话恢复上界 | 3.587469888 秒 | 3.896583403 秒 |
| 输入阶段最大耗时 | 2.280115750 秒 | 4.320898617 秒 |
| HTTP 请求数 | 6,705 | 7,787 |

启用轮的 Bot 报告记录 381 次应用层输入重放和 43 个恢复成功的逻辑输入。该轮完整观察帧在首次请求即成功。定向测试另行验证了帧重试、输入原意图重放、永久错误保留和取消后的停止。实际发压计数和 Gateway 恢复时间已用原工具与独立 Ruby 复算两种方式验证。两轮均核对原多数派回执、旧围栏拒写和定时器单次结算。 [构建摘要及原始证据校验值](phase-9-mmo-slot-recovery.json)

本次证据范围为单宿主连续进程故障。站点的整机故障及客户端时隙仍需在目标部署实测。

## 复现

使用相同的 Linux arm64 `etcd` 和 `etcdctl`，保持原 120 秒发压、5 秒时隙及两个故障切点。`dwe_out` 指向新私有目录。

~~~sh
python3 -B tools/loaded_recovery_experiment.py --source "$PWD" --output "$dwe_out" \
    --etcd "$dwe_etcd" --etcdctl "$dwe_etcdctl" --mode sticky-cross-all \
    --sticky-motion-pages --guarded-motion-v2 --leader-first --mmo-round-recovery
python3 -B tools/verify_loaded_recovery.py "$dwe_out" "$dwe_out/verified.json" sticky-cross-all \
    --sticky-motion-pages --guarded-motion-v2 --leader-first --mmo-round-recovery
~~~
