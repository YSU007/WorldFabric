# Phase 9 · V2 带载存储与 Worker 连续故障

使用独立的 Linux arm64 Docker 回环网络。固定同一个 MMO World，八个活动 Worker、一个同 Cell 备用、一个 Gateway 和三个 etcd 3.7.1 投票成员，WAL 与后端均使用普通持久卷。5,000 个实体、256 个移动者及 256 个观察者，固定供给窗为 120 秒，每 5 秒一轮。测试先在固定供给下预热活动 Worker，再建立原 Gateway 会话和持久定时器。故障分别安排在发压开始后第 20 秒及第 40 秒，实际切点取进程证据。

第一步终止实际观察到的 etcd Leader。新写入前确认两个原存活成员重新选主。旧标记与新标记从两个原投票端独立线性读取，并核对完整键值、修订以及响应中的投票成员 ID。第二步硬停持有见证实体的活动 Worker。保留原 Gateway 会话和已确认业务回执，核对旧围栏拒写、备用 Worker 接管及同一定时器只结算一次。复核工具从两次故障之间的原始计数确认未受影响 Worker 有成功 Tick 和持久运动确认。

## 结果

复跑构建为 `29333ddb2c3f9c8afd016ec4c31397f98bf18800`。带载恢复验收通过。以下恢复时间均为验收机的观测上界。

| 指标 | 实测 |
|---|---:|
| Leader 故障至原多数派新写入及读取确认 | 1.677978106 秒 |
| Worker 故障许可至原会话恢复输入及视图 | 4.385659775 秒 |
| 两次故障之间确认 Tick 和持久运动的 Worker | 6 |
| 发压完成轮次 | 24/24 |
| 输入尝试 | 6,144 |
| 观察尝试 | 5,888 |
| 全窗口应用错误 | 37 |

全窗口错误包括 36 次输入错误和 1 次观察帧失败。完整发压轮次均在时隙内。程序化验收和独立 Ruby 复算核对了时间、业务计数、持久运动与两个投票成员的实际读取，已用两种方式验证。 [构建、故障原始回执与摘要](phase-9-v2-loaded-quorum-loss.json)

首次演练的存储写入和原会话恢复证据成立，原有 V2 门槛因源和备用的整批复用计数均为零而拒绝完整验收。复跑保留同一供给、故障切点和定时器，先预热，再建立见证会话。定时器结算后在原负载窗口内等待后续样本。源及备用分别观测到 150 和 1 次整批复用。此次范围为本机连续进程故障，实际物理故障域的业务恢复和出错窗口需现场测量。

## 复现

在 Mac arm64 与其 Linux Docker 后端使用同版本的 Linux arm64 `etcd` 和 `etcdctl`。令 `dwe_out` 指向新的私有输出目录。该工具只终止自己在回环容器内启动的进程。

~~~sh
python3 -B tools/loaded_recovery_experiment.py --source "$PWD" --output "$dwe_out" \
    --etcd "$dwe_etcd" --etcdctl "$dwe_etcdctl" --mode sticky-cross-all \
    --sticky-motion-pages --guarded-motion-v2 --leader-first
python3 -B tools/verify_loaded_recovery.py "$dwe_out" "$dwe_out/verified.json" sticky-cross-all \
    --sticky-motion-pages --guarded-motion-v2 --leader-first
~~~
