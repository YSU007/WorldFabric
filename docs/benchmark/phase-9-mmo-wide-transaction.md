# 10,000 实体 MMO 宽事务试验

构建 `18892d0156b5921e6fe2f2b981cccd41f048b83e`。Apple M4 上的 OrbStack Linux arm64，八个 Worker、三个 etcd 3.7.1 投票成员、普通 Btrfs 卷。两组保持持久运动确认守卫、Leader 读优先、60 秒保留间隔、相同后端配额及 256 个操作的 etcd 事务限制。仅改变 Worker 的融合读取操作上限及同 Cell 运动行数上限。正式窗口 120 秒，计划 24 轮。

| 指标 | 96 读操作 / 94 行 | 192 读操作 / 190 行 |
|---|---:|---:|
| 最慢 Worker 成功 Tick | 13.984568 Hz | 14.192613 Hz |
| 完成发压轮次 | 24/24 | 21/24 |
| 输入实发 / 应用错误 | 24,000 / 0 | 21,936 / 16 |
| 时隙超时轮次 | 0 | 4 |
| 输入请求 P99 | 135.168 ms | 251.333 ms |
| Worker 运动批确认 / 行确认 | 23,878 / 1,690,533 | 12,814 / 1,758,882 |
| 每百条运动确认中的批次数 | 1.412454 | 0.728531 |
| 轮次平均独立规范请求数 | 1.668046 | 0.163087 |
| 运动批拆分 / 未知回执 | 0 / 0 | 0 / 0 |

控制组完成固定供给，受成功节拍限制。宽事务组输入实发减少且尾延迟上升，首个应用错误为守卫速度请求超时。两组均未达到 18 Hz。本次宽事务每百行确认的批次数下降 48.420905%，轮次平均独立规范请求数下降 90.222895%。数据已用两种方式验证。调高两个上限的结果保留在研究分支，独立改变每个上限需另行归因。 [摘要](phase-9-mmo-wide-transaction.json) · [原生与容量核验](phase-9-mmo-wide-transaction-verify.txt)

真实 etcd 定向竞态测试证明 143 条同 Cell 运动状态由 94 与 49 两批变为单批。默认服务端拒绝宽事务后按有界两批回退。未知应答保留待对账状态，原逻辑不重交或提前发布。研究实现保留逐实体比较、成员和拓扑检查与原字节预算。

```sh
git switch --detach 18892d0156b5921e6fe2f2b981cccd41f048b83e
for arm in control wide; do
    if [ "$arm" = wide ]; then
        set -- --fused-work-read-budget 192 --durable-motion-batch-size 190
    else
        set -- --fused-work-read-budget 96 --durable-motion-batch-size 94
    fi
    python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
        --output "$test_dir/width-$arm" --mode durable-cross-10k \
        --etcd-leader-read-preference --durable-motion-ack-velocity --etcd-retention-seconds 60 \
        --etcd-quota-backend-bytes 6442450944 --etcd-max-txn-ops 256 "$@" || break
done
```
