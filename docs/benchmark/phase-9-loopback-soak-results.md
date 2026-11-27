# 八 Worker 的十分钟回环发压

2026-11-28，Apple M4、macOS 26.5 arm64、Go 1.27.1、etcd 3.7.1，源码 `108cdd3`。八 Worker 连接同主机的三个原生投票进程。运行 1,000 实体、128 运动实体和 128 观察者的多边界 MMO。采用热行修订复用、目标侧移交和 94 行运动批。

持续 600 秒，间隔 5 秒。完成全部 120 轮，15,360 次输入，30,960 次应用操作。最大发压开始滞后为 3.030 ms，应用错误为零。正式窗口观测 58,098 次 Tick 尝试和零次 Tick 失败，确认 881,298 个同 Cell 运动步，无未知运动批结果。输入 P99 为 358.102 ms。最慢 Worker 的全窗口频率为 10.954 Hz，低于每 Worker 18 Hz 的工程目标。候选的证明计数和复用计数分别为 881,258 和 840,751，窗口未触发事务回退。 [正式窗口](phase-9-loopback-soak-window.json) · [发压计划](phase-9-loopback-soak-schedule.json)

每分钟按完整落在区间内的首末采样计算。每个区间覆盖八个 Worker。

| 分钟 | 最慢 Worker Hz |
|---:|---:|
| 1 | 11.596 |
| 2 | 11.746 |
| 3 | 11.783 |
| 4 | 10.927 |
| 5 | 10.612 |
| 6 | 10.602 |
| 7 | 10.205 |
| 8 | 9.937 |
| 9 | 10.002 |
| 10 | 11.536 |

应用窗口内的 20 次 etcd 探测均看到同一组三个投票成员、同一 Leader 和任期。第一次和最后一次窗口内探测时，三个投票成员中最大的存储文件分别为 37,502,976 B 和 1,424,146,432 B。报告中的每成员后端配额为 2,147,483,648 B。该夹具使用默认存储保留设置。运行时会更新运动行并留下持久迁移结果和命令回执。部署时需用实际压缩、后端配额、回执保留及快照配置重复长压。 [存储探测](phase-9-loopback-soak-quorum.json) · [每分钟数据](phase-9-loopback-soak-minutes.tsv)

节拍、请求量、计数及存储探测已用两种方式验证。物理故障域和生产配置的容量仍需实测。

```sh
python3 tools/capacity.py --output /tmp/dwe-loopback-soak \
  --scenarios mmo --workers 8 --etcd-members 3 --entities 1000 --observers 128 \
  --movers 128 --duration 600s --round-interval 5s --max-bot-start-lag-ms 250 \
  --batch-aoi --revisioned-work-index --fused-work-tick-read --revision-hinted-work-tick-read \
  --durable-tick-parallelism 8 --world-size 4096 --chunk-size 16 --tick-hz 20 \
  --tick-sample-ms 500 --min-worker-tick-hz 18 --seed 42 --timeout 900 \
  --mmo-distribution cross-all --parallelism 16 --aoi-limit 512 --durable-handoff-batch \
  --durable-target-commit --durable-motion-batch-size 94
```
