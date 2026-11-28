# 扩大单次融合读取预算

试验分支 `research/wide-fused-work-linux`，构建 `f653a145e8ac011e81a98d435ab0ab5af1e85910`。融合事务为工作标记范围、成员和拓扑保留三个操作。把总预算从 96 提高到 192 后，可在一个存储修订读取最多 189 个热行。必要行未齐、服务端操作超限或响应过大时使用原分批读取路径。当前权威提交仍比较成员、拓扑和实体修订。

原生 etcd 测试覆盖默认的 128 操作上限、超限返回和扩大服务端预算后的 192 操作普通及带修订证明读取。运行时回归核对较宽读取取得了完整行和围栏，以及较低服务端上限时分批读取仍可用。 [测试输出](phase-9-linux-wide-fused-work-verify.txt)

## 10,000 实体对照

同一构建依次在 Apple M4 的 OrbStack Linux arm64 上运行。两组使用八个 Worker、三个投票进程、普通 Btrfs WAL 和后端卷、60 秒历史保留、单成员 4 GiB 配额、etcd 256 操作上限与双批运动提交。120 秒内计划每 5 秒发起一轮，包含 10,000 实体、1,000 个运动玩家和 1,000 个观察者。

| 指标 | 96 操作 | 192 操作 |
|---|---:|---:|
| 最慢成功 Tick Hz | 13.684 | 14.555 |
| 七个活跃 Worker 的采样均值范围 ms | 51.459–52.269 | 38.128–40.168 |
| 七个活跃 Worker 的运动批均值范围 ms | 18.252–18.841 | 22.803–23.637 |
| 七个活跃 Worker 采用融合结果次数 | 13 | 11,931 |
| 七个活跃 Worker 复用的热行修订证明 | 609 | 913,152 |
| 输入实发 / 计划 | 23,813 / 24,000 | 23,773 / 24,000 |
| 输入错误 | 16 | 16 |
| 输入 P99 ms | 180.472 | 195.801 |
| 超时隙轮次 | 5 | 6 |

两组均完成 23 轮并中断末轮。Worker 没有 Tick 执行错误，存储没有配额告警。192 操作组缩短了采样阶段，同时记录到更长的运动批阶段和输入尾延迟。两组均低于 18 Hz，实发量也有差异。关键计数和节拍已用两种方式验证。候选保留在研究分支。 [证据和构建摘要](phase-9-linux-wide-fused-work.json)

## 复现

按照 [普通卷实验](phase-9-wal-media-results.md#复现) 准备固定镜像和 etcd。在包含该研究版本的干净工作树中执行两组。

~~~sh
for width in 96 192; do
    python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
        --output "$test_dir/wide-$width" --mode durable-cross-10k \
        --etcd-retention-seconds 60 --etcd-quota-backend-bytes 4294967296 \
        --durable-motion-parallelism 2 --etcd-max-txn-ops 256 \
        --fused-work-read-budget "$width" || break
done
~~~
