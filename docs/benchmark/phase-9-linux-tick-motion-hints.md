# 跨运动批次复用热行修订

试验分支 `research/tick-motion-hints-linux`，构建 `d952eb6009fcf139e6fcc043d9f5218b7ce8937a`。默认缓存保留最近一次明确确认的运动批。试验配置让 Worker 在 Tick 开始时取得收集令牌，汇集该 Tick 内各批次明确确认的行，等待并行批次结束后发布。保留每行实际提交修订，并用最高确认修订限定下一次读取的时间。旧 Tick 和旧 Worker 实例持有的令牌不能替换新采样结果。收集超过热行或字节预算时放弃当轮复用。提交确认丢失及读回结果不作为复用证明。下一 Tick 仍以当前工作标记、成员、拓扑和键修订完成线性一致确认。持久格式和运动写入条件保持一致。

本机原生三投票成员竞态测试重复两轮。夹具延迟先提交的 94 行确认，使 4 行批的确认先返回。下一次融合读取核验全部 98 行，无需补读规范记录。随后独立修改一行，融合读取复用 97 行并返回新版本。逐行等值和读路径计数结果一致。首次试跑将成员注册放在索引初始化之前，触发升级守卫。调整测试顺序后通过。 [测试与独立核验输出](phase-9-linux-tick-motion-hints-verify.txt)

## 10,000 实体固定供给对照

同一构建依次在 Apple M4 的 OrbStack Linux arm64 上运行。两组各用八个 Worker、三个投票成员、普通 Btrfs WAL 和后端卷、60 秒历史、每个成员临时 6 GiB 配额。etcd 允许每事务 256 操作，Worker 融合预算为 192，运动使用两个并行批次。120 秒计划每 5 秒发一轮，含 10,000 实体、1,000 个运动玩家和 1,000 个观察者。两组唯一的运行设置差异是是否收集同一 Tick 的全部确认。

| 指标 | 最近批次 | 整个 Tick |
|---|---:|---:|
| 最慢成功 Tick Hz | 14.837 | 13.833 |
| 七个活跃 Worker 的采样均值范围 ms | 36.471–39.370 | 39.793–41.335 |
| 七个活跃 Worker 的运动批均值范围 ms | 21.459–22.010 | 21.691–22.879 |
| 七个活跃 Worker 采用融合结果次数 | 12,075 | 11,269 |
| 七个活跃 Worker 复用的热行修订证明 | 921,510 | 1,585,507 |
| 完整轮次 / 计划轮次 | 23 / 24 | 23 / 24 |
| 输入实发 / 计划 | 23,783 / 24,000 | 23,540 / 24,000 |
| 输入错误 | 16 | 16 |
| 输入 P99 ms | 193.098 | 184.503 |
| 超时隙轮次 | 4 | 7 |
| 存储峰值文件大小 B | 3,735,908,352 | 3,561,926,656 |

两组末轮均中断，实发量不同。整 Tick 组复用的热行更多，采样均值和超时隙轮次上升，成功节拍下降。两组都低于 18 Hz，Worker 的 Tick 执行错误和存储配额告警均为零。输入 P99 取 Bot 原始统计。工况仅执行一对对照，无法把节拍差异归因到某一条内部路径。节拍、阶段均值和热行计数已用两种方式验证。候选保留在研究分支。 [原始报告摘要和证据摘要](phase-9-linux-tick-motion-hints.json)

## 复现

按照 [普通卷实验](phase-9-wal-media-results.md#复现) 准备固定镜像和 etcd。在涉及该研究版本的干净工作树依次执行。

~~~sh
for mode in recent-batch whole-tick; do
    if [ "$mode" = whole-tick ]; then
        set -- --durable-collect-motion-hints
    else
        set --
    fi
    python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
        --output "$test_dir/$mode" --mode durable-cross-10k \
        --etcd-retention-seconds 60 --etcd-quota-backend-bytes 6442450944 \
        --durable-motion-parallelism 2 --etcd-max-txn-ops 256 \
        --fused-work-read-budget 192 "$@" || break
done
~~~
