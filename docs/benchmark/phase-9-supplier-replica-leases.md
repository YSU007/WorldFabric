# 供应端复制租约验收

## 原生进程故障

同机独立 Gateway、两个 Worker 和真实 etcd 运行同一世界。两个 Gateway 会话在同一个入口观察同一远端区域。远端代理只记录独立 Worker 实际发出的公开 NPC 复制帧，指标同时读出供应端活跃租约和入口引用。

| 操作 | 入口区域 | 入口引用 | 供应端租约 |
|---|---:|---:|---:|
| 两会话共享 | 1 | 2 | 1 |
| 第一会话退出 | 1 | 1 | 1 |
| 最后一会话退出 | 0 | 0 | 0 |

第一位观察者离开后，余下的会话仍在原租约收到同一 NPC 的位置更新。最后一次离开使供应端收到成功的释放请求。随后创建新观察者并强制终止入口 Worker。此时新租约仍存在，供应端没有收到对应释放请求，etcd 中原成员仍可读取。供应端按 TTL 自动回收。普通及启用子进程竞态检测的用例通过。共享和回收已用协议帧及指标两种方式验证。

```sh
GOFLAGS=-race go test ./tests/distributed \
  -run '^TestSupplierReplicaLeasesFollowNativeGatewayObservers$' -count=1 -v
```

定向测试还覆盖先释放后读、丢应答、成员换代、同逻辑版本冻结、旧 Worker、权限及响应预算。 [原生与定向输出](phase-9-supplier-replica-lease-verify.txt)

供应端租约代码提交 `66bbf8c` 的全库 `make verify` 通过，包含普通测试、竞态测试及 `go vet`。随后合入的四象限测试在组合提交 `f47b6ec` 单独执行两轮原生竞态验收。 [全库日志](phase-9-supplier-lease-full-verify.txt) · [四象限证据](phase-5-native-quad-results.md)

## SLG 等量发压

Apple M4、macOS arm64、Go 1.27.1、原生 etcd 3.7.1。四个 Worker 和三个同机投票成员运行 1,000 实体、64 支部队、128 个摄像机的 SLG。基线 `ea1b6bb` 在主分支 `6471b66` 上添加同一测量工具，候选 `7d47b50` 与合入代码 `66bbf8c` 的 Git tree 一致。每组运行一个 30 秒窗口，均启用批量摄像机、Chunk 位图和保留观察。两组均完成 15 次批量快照和 2,961 次应用操作，应用与 Tick 错误为零。

| 运行 | 最慢 Worker Hz | 单 Worker 供应端租约峰值 | Camera Snapshot P50 ms | P95 ms | P99 ms |
|---|---:|---:|---:|---:|---:|
| 基线 | 19.982 | 无该计数 | 5.632 | 16.415 | 16.415 |
| 候选 | 19.946 | 1 | 6.000 | 7.910 | 7.910 |

候选窗口实际读到供应端活跃租约；两组入口单 Worker 的区域峰值同为 3。每组样本量限于 15 次批量快照，延迟用于描述这两个窗口。读帧的物理链路开销、时钟偏差和多故障域行为需在目标部署测量。数据已用两种方式验证。 [原始窗口](phase-9-supplier-lease-capacity.json) · [计算输出](phase-9-supplier-replica-lease-verify.txt)

```sh
tools/capacity.py --output /tmp/dwe-supplier-lease --scenarios slg \
  --workers 4 --etcd-members 3 --world-size 4096 --chunk-size 16 \
  --entities 1000 --movers 64 --observers 128 --duration 30s --round-interval 2s \
  --max-bot-start-lag-ms 250 --batch-aoi --slg-chunk-coverage --slg-retained-observation \
  --revisioned-work-index --tick-sample-ms 500 --tick-hz 20 --seed 42
```
