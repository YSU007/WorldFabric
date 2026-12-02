# Phase 9 · 25,000 实体十分钟连续故障

`sticky-cross-25k-soak` 使用 25,000 实体、1,000 个移动者及 1,000 个观察者，在八个活动 Worker 和一个同 Cell 备用上以 20 Hz 运行。正式窗口为 600 秒，固定五秒时隙。要求输入和观察各 120,000 次，零应用错误、漏轮及超时轮，未停机 Worker 在全窗内的成功 Tick 不低于 18 Hz。

正式窗口第 240 秒所在时隙硬停 etcd Leader，第 360 秒所在时隙硬停源 Worker，第 480 秒触发持久定时器。故障前至少有 2,500 个权威实体由源 Worker 持有。验证器核对原多数派、故障前建立的 Gateway 会话、旧 Fence 拒写、接管前后权威实体计数与定时器单次结算。窗口延长只增加故障前的等待余量，故障后的 Gateway 探针上限仍为 45 秒。

## 复现

使用干净的构建目录，etcd 和 etcdctl 来自同一个固定的 Linux arm64 发行版。运行环境使用本机独立的同步存储卷。

```sh
python3 -B tools/loaded_recovery_experiment.py --source "$PWD" --output "$dwe_out" \
  --etcd "$dwe_etcd" --etcdctl "$dwe_etcdctl" --mode sticky-cross-25k-soak \
  --sticky-motion-pages --guarded-motion-v2 --leader-first --mmo-round-recovery --btrfs-nocow
python3 -B tools/verify_loaded_recovery.py "$dwe_out" "$dwe_out/verified.json" sticky-cross-25k-soak \
  --sticky-motion-pages --guarded-motion-v2 --leader-first --mmo-round-recovery --btrfs-nocow --require-complete-offer
```

验收工具验证实际发压长度和完整供给。120 秒档的门槛、超时与历史证据格式保持兼容。 [120 秒对照与实测](phase-9-standby-phases.md)

## 首轮实测

构建 `d923461` 在 Mac 的 OrbStack Linux arm64 中使用三个同步 etcd 3.7.1 票和独立的 NOCOW Btrfs 数据卷及 WAL 卷。实测 Leader 在第 240.357706543 秒被硬停，剩余多数派恢复确认写入用时 1.157568187 秒。源 Worker 在第 360.582390675 秒被硬停。旧 Gateway 会话在故障许可后 5.912645134 秒确认首笔新写入。接管前后均核对到 3,104 个权威实体，旧 Fence 拒写，定时器在原截止点到期并完成单次结算。 [核验摘要与原始证据哈希](phase-9-recovery-25k-soak.json)

严格容量未通过。120 个计划时隙完成 119 个。输入发出 120,000 次并记录 63 次错误，失败轮另有一次观察帧错误，实际发出 119,000 次观察。唯一超时隙是源 Worker 故障所在轮。未停机 Worker 的全窗最低成功 Tick 为 18.933333 Hz。按完整一分钟独立切窗的最低诊断值为 16.066667 Hz，出现在第六分钟。切窗指标以整分钟作分母，仅计入完整落在该分钟内的采样，作为节拍诊断。

备用接管调用耗时 1.715979 秒。两个存活投票成员在接管附近同时物理压缩修订 70171，各耗时约 3.524 和 3.614 秒，压缩完成时间均晚于拓扑发布。该窗同时记录存储读取及事务耗时增加。后续对照需保持相同故障时隙，分别验证仅备用优先直连 Leader 的写入路径与压缩调度。单轮重合不足以区分两者对尾延迟的影响。时隙、供给、恢复时点、节拍和压缩记录已用 Python 与 Ruby 两种方式验证。

## 仅备用 Worker 优先写入 Leader

构建 `8237b4c` 沿用本机 OrbStack Linux arm64、三个同步 etcd 3.7.1 投票成员、Btrfs NOCOW 双卷、固定供给及原故障时隙。两个复现命令均追加 `--standby-leader-writes`。该夹具只向备用 Worker 传递 `-etcd-leader-write-preference`。末端核验两个抓取时点属于同一备用实例，Leader 写入提示均有效。两个样本之间有 155 笔写事务由提示指定的端点在首次尝试时确认。 [核验摘要与原始证据哈希](phase-9-recovery-25k-soak-standby-writes.json)

| 严格验收项目 | 实测 |
|---|---:|
| 固定轮次 | 119/120 |
| 输入发出 | 120,000 |
| 观察发出 | 119,000 |
| 应用错误 | 32 次输入、1 次观察帧 |
| 超时隙 | 1 轮，超过 0.664097 ms |
| 未停机 Worker 最低全窗成功 Tick | 19.608333 Hz |
| Leader 硬停至原多数派确认写入 | 1.327289761 s |
| 许可至原 Gateway 会话首笔新写入 | 4.410574553 s |
| 备用 Worker 接管调用 | 0.952923642 s |

严格供给未通过。唯一超时隙是源 Worker 停机所在轮。该轮的输入阶段用时 4.752996811 秒，观察阶段用时 0.247411142 秒。完成接管的原 Cell 覆盖 3,104 个权威实体，旧 Fence 拒写，故障前的回执保留，定时器单次结算。切窗、供给、ACK、接管和节拍数据已用 Python 与 Ruby 两种方式验证。

该轮仍有两个存活投票成员的物理压缩重合。重合时间随样本变化。运行证据确认优先路径已使用，单次对照无法独立量化写入路由与压缩对恢复尾延迟的影响。
