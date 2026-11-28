# Linux 普通卷的并行运动批复测

试验分支 `research/parallel-durable-motion-linux`，构建 `869ab9f096dc6ff0c8a584f4bcb12f2d3aae77ba`。复用仓库已有的同 Cell 批并行实现和回归。每个并行组处理不相交的实体集合，复用本轮的权威读取。持久写入仍校验当前成员、拓扑和每实体修订。所有组返回后才释放运动锁。标量回退与到期计时器沿用原顺序，未知提交结果按原规则保留。

原生 etcd 竞态测试在已应用的真实事务之后让一个组收到未知提交结果，同时核对另一组的独立确认。回归还覆盖取消后的有界汇合、94 行配置与计时器顺序。 [定向测试输出](phase-9-linux-parallel-motion-verify.txt)

两组使用同一 Go 构建，在同一台机器上依次运行。两组均配置 10,000 实体、1,000 模拟玩家与观察者、八 Worker、三个投票成员、Btrfs WAL 与后端卷、60 秒历史保留和单成员 4 GiB 后端配额。120 秒发压，每 5 秒一轮。区别为每个 Worker 的同 Cell 运动提交并行度。采样计数记录已派发多组的波次。运动步数使用另一个成功回执计数。

## 结果

| 指标 | 串行 | 双批并行 |
|---|---:|---:|
| 最慢成功 Tick Hz | 12.695 | 13.828 |
| 七个活跃 Worker 的采样均值范围 ms | 49.649–50.779 | 50.863–51.858 |
| 七个活跃 Worker 的运动批均值范围 ms | 26.074–27.469 | 18.179–19.046 |
| 并行波次 | 0 | 11,546 |
| 确认运动行步数 | 1,520,185 | 1,653,245 |
| 输入实发 / 计划 | 23,712 / 24,000 | 23,579 / 24,000 |
| 输入错误 | 16 | 16 |
| 输入 P99 ms | 187.296 | 173.219 |
| 超时隙轮次 | 5 | 4 |

两组完成 23 轮并中断末轮。Worker 没有 Tick 执行错误，etcd 没有配额告警。双批并行组最后 30 秒的最低节拍为 11.484 Hz。两组均低于 18 Hz 工程门槛，且实发量有差异。成功节拍、并行波次、运动确认和输入已用两种方式验证。 [证据和构建摘要](phase-9-linux-parallel-motion.json)

双批并行缩短了运动提交阶段，采样阶段仍占较大份额。发布路径继续使用串行提交。候选保留在研究分支。

## 复现

按 [普通卷实验](phase-9-wal-media-results.md#复现) 获取固定的镜像和 etcd。将工作树切到 `869ab9f096dc6ff0c8a584f4bcb12f2d3aae77ba`。下列命令在该工作树中运行。

~~~sh
for lanes in 1 2; do
    python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
        --output "$test_dir/motion-$lanes" --mode durable-cross-10k \
        --etcd-retention-seconds 60 --etcd-quota-backend-bytes 4294967296 \
        --durable-motion-parallelism "$lanes" || break
done
~~~
