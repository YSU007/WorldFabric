# 页级围栏采样复用的 MMO 容量复测

**无损编码与提交后缓存更新组合通过 600 秒严格容量验收。** 本轮实现提交保存在 `research/guard-proved-motion-capacity`。 [验收结果与原始证据校验值](phase-9-guard-proved-motion-capacity.json)

工作采样在一次线性一致读取中取得工作标记、运动页、页级围栏、成员和拓扑。只有当前围栏版本与缓存的物理基行证明相符时，才复用该组基行。围栏变化、缺失或超出有界读取预算的分组继续经过精确读取。页级运动事务继续比较当前成员、拓扑、存储模式及各组的运动页和围栏。 [ADR](../adr/0040-guard-proved-motion-tick.md)

## 验收环境

Mac 上的 OrbStack Linux arm64 使用 8 个 World Worker、3 个 etcd 3.7.1 投票成员和独立的持久卷。优化组使用普通 Btrfs、30 秒 etcd 历史保留和 Leader 优先读取。WAL 保持同步写入，权威读写继续使用原有一致性语义。

每组从新世界开始。负载为 10,000 个实体、1,000 个运动者和 1,000 个观察者，跨全图移动，每 5 秒固定启动一轮，配置 20 Hz Tick。600 秒需完成 120 轮，每个 Worker 的成功 Tick 频率至少 18 Hz，最大轮次启动延迟为 250 ms，不能有超时隙、缺轮、中断或应用错误。完整窗口应发出 120,000 次输入和 120,000 次观察。

## 对照

| 配置 | 窗口 | 完成轮次 | 输入实发 | 应用错误 | 超时隙 | 最慢 Worker | 每轮输入 P95 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 逐实体围栏 | 600 s | 94/120 | 94,913 | 16 | 83 | 10.814252 Hz | 9.471421 s |
| 页级围栏 | 600 s | 58/120 | 58,328 | 16 | 59 | 6.718547 Hz | 20.549291 s |
| 页级围栏与基行复用 | 120 s | 24/24 | 24,000 | 0 | 0 | 18.457303 Hz | 4.587017 s |
| 基行复用与同 Tick 输入 | 120 s | 24/24 | 24,000 | 0 | 3 | 18.880097 Hz | 4.998139 s |
| 基行复用、同 Tick 输入与路由提示 | 120 s | 24/24 | 24,000 | 0 | 1 | 19.088346 Hz | 4.303146 s |
| 页级围栏与基行复用 | 600 s | 119/120 | 119,682 | 16 | 54 | 17.115111 Hz | 5.913115 s |
| 基行复用、同 Tick 输入与路由提示 | 600 s | 120/120 | 120,000 | 0 | 2 | 19.329227 Hz | 3.560119 s |
| 增加无损页编码与提交后缓存更新 | 600 s | 120/120 | 120,000 | 0 | 0 | 19.919610 Hz | 2.574338 s |

前两组使用 47a7447 的相同二进制及 Btrfs NOCOW 卷。基行复用短测和首个优化长窗使用 266a83c，组合路由提示使用 62ee026。新旧组之间同时存在源码及卷配置差异，表中的跨构建差值只用于诊断。 [上轮页级围栏样本](phase-9-compact-motion-page-guards.md)

复用组的 600 秒窗口复用了 9,398,192 行，有 880,574 行走精确读取。活跃 Worker 在成功 Tick 中平均确认 1 个运动批。该组最大轮次启动延迟为 15.226947995 秒，实际观察 119,000 次。30 秒历史保留的同批试验依次运行，每项仅采集一个样本。

路由提示组长窗中，119,000 次速度输入与运动步共享事务，未知结果为零。全部轮次完成且观察实发 120,000 次。第 26 和第 78 轮超时隙，输入阶段的 P99 和最大值分别为 5.071001629 秒和 5.614904812 秒，最大轮次启动延迟为 1.161287247 秒。两个区间均出现 Worker 权威采样与运动提交同时变慢。前一区间的 Leader 采样未观测到压缩批次，后一区间观测到 103 个压缩批次。

最终组合的八个 Worker 均达到门槛，Tick 失败为零。全部轮次在各自的 5 秒时隙完成，实际观察 120,000 次，最大启动延迟为 8.956085 ms。单次输入往返 P99 为 70.111161 ms，输入阶段整轮的最大值为 3.250871873 秒。Leader 的 WAL 同步和后端提交均值分别为 2.278619 ms 和 6.254897 ms。

最终组合对同一分组事务确认后的基行缓存更新累计提供 11,835,334 次复用。长窗需精确读取的基行从路由提示组的 839,102 行降到 4,565 行。两项新优化在同一窗口启用，实测反映组合表现。

轮次、输入和观察次数经 Bot 报告与独立验收器复核。Tick、事务和缓存计数经首末差与逐段增量累计核对，速率另用有理数和十进制复算。数据已用两种方式验证。验证覆盖本机的固定独立权威场景及一个正式窗口。

Go 全库短测、竞态短测、`go vet` 和 224 个 Python 工具测试通过。原生 etcd 的定向竞态测试覆盖两种页格式的迁移与丢失确认，也验证了提交后缓存证据与保存回执的字段版本。V2 的命名空间互斥和持久化读回单测通过。

## 复现

在构建 `d7de6c47d064ac735e058ce587c12c68bbda7931` 的干净检出中运行。将 `dwe_etcd` 指向 Linux arm64 的 etcd 3.7.1 二进制，将 `dwe_out` 指向新的输出目录。V2 在新建测试世界生效，所有 Worker 使用同一构建。 [V2 命名空间约束](../adr/0041-motion-page-wire-v2.md)

```sh
set -- --mode durable-cross-10k --mmo-duration-seconds 600 --mmo-setup-budget-seconds 240 \
  --durable-sticky-ownership --compare-motion-pages --sticky-motion-pages \
  --sticky-motion-marker-delta --sticky-motion-base-hints --sticky-motion-page-guards \
  --sticky-motion-guard-reuse --sticky-motion-guarded-route-hint --sticky-motion-page-wire-v2 \
  --sticky-motion-tick-velocity --sticky-motion-guard-reuse-rebase

python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$dwe_etcd" --output "$dwe_out" \
  --etcd-retention-seconds 30 --etcd-quota-backend-bytes 6442450944 \
  --etcd-leader-read-preference --durable-motion-ack-velocity "$@"

python3 -B tools/verify_wal_media.py "$dwe_out" "$dwe_out/verified.json" A1 "$@"
```
