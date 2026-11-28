# etcd Leader 线性读优先

可通过 `etcd_leader_read_preference` 或 Worker 的 `-etcd-leader-read-preference` 显式启用。三个配置端点必须属于同一投票集群。Worker 每两秒并行探测节点身份、任期和 Leader。近期有效的同任期多数派见证可改变线性读的端点尝试顺序。所有写入和未知结果处理仍沿用原路径。任期变化、探测失败和失去多数派时可回到默认端点轮询，线性读继续由存储验证。 [原生故障验证](phase-9-etcd-leader-read-preference-native.txt)

## Linux 10,000 实体 MMO 对照

固定构建 `dc973d8e90aea795261dd048163de10e12905c59`。Apple M4 的 OrbStack Linux arm64，八个 Worker 和三个真实 etcd 3.7.1 投票成员。两组使用普通 Btrfs WAL 和后端卷，60 秒历史保留、每成员 6 GiB 配额，以及相同的实体数、1,000 个运动玩家、1,000 个观察者和 5 秒发压间隔。120 秒计划 24 轮。二进制哈希和有效参数匹配，实验组开启读优先。实验组每个 Worker 的全部正式样本均观测到有效提示。

| 指标 | 轮询 | Leader 优先 |
|---|---:|---:|
| 最慢 Worker 成功 Tick | 11.249 Hz | 12.040 Hz |
| 输入实发 / 计划 | 22,827 / 24,000 | 24,000 / 24,000 |
| 输入错误 | 16 | 0 |
| 观察帧错误 | 0 | 1 |
| 完整轮次 / 计划 | 22 / 24 | 23 / 24 |
| 超时隙轮次 | 17 | 16 |
| Bot 输入 P99 | 187.840 ms | 168.587 ms |
| 七个活跃 Worker 的采样阶段均值范围 | 56.067–57.939 ms | 50.243–51.470 ms |
| 七个活跃 Worker 的规范读取均值范围 | 19.887–20.741 ms | 16.791–17.885 ms |
| 七个活跃 Worker 的运动批均值范围 | 28.446–29.658 ms | 29.642–30.399 ms |
| Worker Tick 失败 | 0 | 0 |

两组均低于每 Worker 18 Hz，且均未完成全部轮次。计数和节拍已用两种方式验证。原生三成员测试覆盖 Leader 强制终止后的新任期和失去多数派时拒绝读取。此处的容量证据限于一对本机样本。 [两组测量摘要](phase-9-etcd-leader-read-preference.json) · [独立核验输出](phase-9-etcd-leader-read-preference-verify.txt)

## 复现

~~~sh
git switch --detach dc973d8e90aea795261dd048163de10e12905c59
for arm in rotation leader; do
    if [ "$arm" = leader ]; then
        set -- --etcd-leader-read-preference
    else
        set --
    fi
    python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
        --output "$test_dir/mmo-leader-$arm" --mode durable-cross-10k \
        --etcd-retention-seconds 60 --etcd-quota-backend-bytes 6442450944 "$@" || break
done
~~~
