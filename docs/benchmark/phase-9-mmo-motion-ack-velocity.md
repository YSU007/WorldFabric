# MMO 复用运动写入确认的速度守卫

显式启用 `durable_motion_ack_velocity` 后，持久 Worker 可在既有守卫速度命令中使用最近确认的完整规范行。事务重新比较实体、成员、拓扑和回执缺席。缓存按运动轮次轮换，最多 512 行、2 MiB，第一条确认起最多 250 ms。缺少证明、缓存不适用与明确未写入的比较失败进入原守卫路径。未知写入按原 ID 和回执查证。默认关闭。 [守卫速度契约](../protocols/entity-rpc.md#mmo-运动确认守卫)

## Linux 10,000 实体发压

实际构建 `b54301edcca215b94050cdf22d057bf54616e9c0`。Apple M4 上的 OrbStack Linux arm64，八个 Worker、三个 etcd 3.7.1 投票成员，普通 Btrfs WAL 和后端卷。两组使用 Leader 线性读优先、60 秒保留及每成员 6 GiB 配额。固定 120 秒计划 24 轮，每轮 1,000 个运动玩家和 1,000 个观察者。两组构建及计划供给相同。实发和应用错误分别记录。

| 指标 | 原守卫路径 | 运动确认守卫 |
|---|---:|---:|
| 最慢 Worker 成功 Tick | 11.936058 Hz | 12.548508 Hz |
| 输入实发 / 计划 | 23,336 / 24,000 | 24,000 / 24,000 |
| 输入错误 | 16 | 0 |
| 观察帧错误 | 0 | 1 |
| 完整轮次 / 计划 | 23 / 24 | 23 / 24 |
| 超时隙轮次 | 15 | 5 |
| 输入 P99 | 185.113 ms | 158.587 ms |
| Worker 命令持锁均值的中位数 | 19.248 ms | 12.852 ms |
| Worker Tick 等待运动锁均值的中位数 | 18.175 ms | 11.512 ms |
| Worker Tick 失败 | 0 | 0 |
| 正式计数窗口的证明命中 / 缺证明 | — | 22,938 / 920 |

两组均未通过固定供给与每 Worker 18 Hz。启用组最慢成功节拍增加 5.131091%，输入 P99 下降 14.329788%。正式样本的工作量与应用错误存在差异。比率、计数和节拍已用两种方式验证。定向普通和竞态测试验证完整规范写入、旧证明、成员和拓扑变更、未知响应与持久回执。实际 etcd 与 Worker 原生进程验证命中并只生成一条可重放回执。 [诊断摘要](phase-9-mmo-motion-ack-velocity.json) · [原生与正式核验](phase-9-mmo-motion-ack-velocity-verify.txt)

## 复现

~~~sh
git switch --detach b54301edcca215b94050cdf22d057bf54616e9c0
for arm in off on; do
    if [ "$arm" = on ]; then
        set -- --durable-motion-ack-velocity
    else
        set --
    fi
    python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
        --output "$test_dir/mmo-ack-$arm" --mode durable-cross-10k \
        --etcd-leader-read-preference --etcd-retention-seconds 60 \
        --etcd-quota-backend-bytes 6442450944 "$@" || break
done
~~~
