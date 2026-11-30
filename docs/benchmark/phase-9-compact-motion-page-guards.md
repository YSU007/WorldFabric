# 紧凑运动页级围栏容量复测

实验实现位于 `research/compact-motion-page-guards`，压测构建为 `47a744797502c96c09193593ed398b17e5fa7d0f`。原型在新命名空间启用，逐实体提交和页级提交使用同一组持久化预算。页级路径将基行变更及分组围栏放入同一事务，纯位移比较各组的运动页和围栏，继续比较成员、拓扑与存储模式。显式移交同步推进源、目标围栏。 [ADR 与存储边界](../adr/0039-compact-motion-page-guards.md)

## 验收和结果

同一台 Mac 的 OrbStack Linux arm64 容器，8 个 Worker，3 个 etcd 3.7.1 投票成员。使用独立 Btrfs NOCOW WAL 与后端卷，30 秒历史保留。所有组共用相同的引擎、Bot 和 etcd 二进制，并使用各自的新世界和数据卷。基行提示、同轮速度确认复用均启用。

正式负载为 10,000 个实体，1,000 个运动者和 1,000 个观察者。每 5 秒一轮，配置 20 Hz Tick。门槛要求每个 Worker 不低于 18 Hz，最大轮次启动延迟 250 ms，全部轮次在时隙内完成，输入及观察供给完整，应用错误为零。

| 配置 | 窗口 | 完成轮次 | 输入实发 | 应用错误 | 超时隙 | 每活跃 Tick 确认批数 | 最慢成功 Tick | 每轮输入 P95 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 逐实体围栏 | 120 s | 22/24 | 22,193 | 16 | 15 | 1.987620 | 14.144507 Hz | 6.423428 s |
| 页级围栏 | 120 s | 23/24 | 23,765 | 15 | 5 | 1.000000 | 17.647226 Hz | 5.009654 s |
| 页级围栏 | 600 s | 58/120 | 58,328 | 16 | 59 | 1.000000 | 6.718547 Hz | 20.549291 s |

页级短测共确认 14,863 个运动批及 2,109,708 个移动步，回退 0 次。短测按组各运行一次，页级组先运行，实发量存在差异。按运动批数、最低节拍和输入 P95 选择长窗配置。十分钟独立核验未通过。实际观察 58,000 次，最大轮次启动延迟为 305.621107338 秒。活跃 Worker 的页级路径确认 28,443 批，回退 0 次。

页级组从短窗到长窗，最慢 Worker 的采样均值由 28.682 ms 升至 112.282 ms，运动提交均值由 9.995 ms 升至 33.542 ms。etcd Leader 的 WAL 同步均值由 2.149 ms 升至 6.654 ms，后端提交均值由 7.239 ms 升至 26.444 ms。长窗首分钟和末分钟的最慢 Worker 分别为 12.240 Hz 和 3.185 Hz。该时间分布用于诊断。缺少同构建的十分钟逐实体对照，无法单独量化页级方案对长窗退化的影响。

Go 全库短测、竞态短测、`go vet`、Python 工具测试和原生 etcd 定向竞态测试通过。原生测试确认 143 个实体一次提交，覆盖守卫速度回执、显式移交、计时器、删除、丢失确认和旧布局拒绝。

轮次及应用请求数经报告和调度文件交叉核对。Tick 和运动计数经首末差与相邻累加复核，并与工具独立读取比较。相关速率以十进制与有理数计算确认。数据已用两种方式验证。 [原始证据摘要和校验值](phase-9-compact-motion-page-guards.json)

## 复现

在实验构建的干净检出中执行。两条命令必须使用相同的处理组选项。对照组把 `set -- --sticky-motion-page-guards` 改为 `set --`，短测使用 120 秒。在 `dwe_etcd` 指定与 Docker 架构一致的 Linux etcd 3.7.1，`dwe_out` 指向新目录。

```sh
set -- --sticky-motion-page-guards
python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$dwe_etcd"   --output "$dwe_out" --mode durable-cross-10k --mmo-duration-seconds 600   --mmo-setup-budget-seconds 240 --etcd-retention-seconds 30 --etcd-quota-backend-bytes 6442450944   --btrfs-nocow --etcd-leader-read-preference --durable-motion-ack-velocity --durable-sticky-ownership   --compare-motion-pages --sticky-motion-pages --sticky-motion-marker-delta --sticky-motion-base-hints "$@"
python3 -B tools/verify_wal_media.py "$dwe_out" "$dwe_out/verified.json" A1   --mode durable-cross-10k --mmo-duration-seconds 600 --mmo-setup-budget-seconds 240 --btrfs-nocow   --durable-sticky-ownership --compare-motion-pages --sticky-motion-pages --sticky-motion-marker-delta   --sticky-motion-base-hints "$@"
```
