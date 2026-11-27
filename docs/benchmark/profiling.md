# Go 性能采集与故障注入

在仓库根目录运行，准备一个已存在的父目录。脚本在其中创建新的输出目录。

```sh
profile_parent=$(mktemp -d "${TMPDIR:-/tmp}/dwe-profile.XXXXXX")
./tools/profile.sh "$profile_parent/run"
```

脚本依赖 POSIX shell、Git 和项目支持的 Go 工具链，适用于 macOS 与 Linux。测试二进制、采集产物和解码摘要保存在指定目录。系统的 Go 构建缓存由 Go 工具链管理。采集与解码已在 macOS arm64 和 Linux arm64 容器实测，macOS 同时验证了 Go 1.23.0。

每轮运行 `BenchmarkStableAOI` 和 `BenchmarkTick1024Movers`。CPU、heap、mutex、block 和 runtime trace 各使用独立进程，便于定位采集开销。前四轮默认每项基准运行一秒。Runtime trace 每项基准默认运行 250 毫秒。可通过 `DWE_PROFILE_BENCHTIME` 和 `DWE_TRACE_BENCHTIME` 修改采样时长。

```sh
profile_run="$profile_parent/run"
go tool pprof -top -inuse_space "$profile_run/world.test" "$profile_run/heap.pprof"
go tool trace -http=127.0.0.1:0 "$profile_run/runtime.trace"
```

- `metadata.txt` 记录采样时间、工具链、操作系统、Git 提交和工作区状态。
- `*.bench.txt` 保留各轮输出，`*.top.txt` 是已解码的 pprof 摘要。
- `runtime.trace` 可查看调度与 GC 事件，`scheduler.pprof` 从原始 trace 提取调度延迟。
- Heap 轮采集每次分配，mutex 和 block 轮采集每次可观测的争用或阻塞。性能对比使用独立的 [基准命令](methodology.md)。

```sh
go test -race ./tests/chaos -count=3 -v
go test ./tests/distributed -run '^TestAuthorityEtcd' -count=1 -v
```

回环故障用例向真实 Mesh 复制链路注入丢响应、请求延迟、重复 delta 和旧快照，检查重同步、公开视图唯一性和旧权威写入拒绝。存储故障用例使用独立 etcd 的后端配额产生 NOSPACE，核对失败事务对权威实体、待执行计时器和去重回执的原子性。配置中的配额用于生成真实存储拒写。物理磁盘 EIO 与跨主机网络分区需要单独验证。

存储用例在缺少 `etcd` 或启用 `-short` 时跳过。分布式用例额外使用 `etcdctl` 和 `etcdutl` 验证多数派丢失和快照恢复。

## 持久 Mesh Worker 的负载内 CPU Profile

`tools/capacity.py --profile-worker N` 为每个回环案例中指定的 Worker 启用 CPU 取样。索引从零开始，与 `worker-N-*.prom` 对应。`--profile-seconds` 默认 5 秒。案例的有效负载时长须长于采样，以容纳开始通知、HTTP 往返和 Profile 输出。此选项会引入取样成本，未启用时沿用原测量方式。

```sh
GOMAXPROCS=4 python3 tools/capacity.py --output /tmp/dwe-profile-mmo --workers 2 \
  --scenarios mmo --entities 128 --observers 16 --movers 16 --duration 12s \
  --mmo-distribution cross --parallelism 8 --batch-aoi --profile-worker 0 --profile-seconds 5
go tool pprof -top /tmp/dwe-profile-mmo/mmo-2/worker-0-cpu.pprof
```

仅选中的 Worker 在已配置的回环运维端口启用 pprof。Bot 在完成场景准备及实体生成后，通过私有临时文件发出正式负载开始信号。脚本要求信号与 Bot 报表的开始时间相同，并核对完整 HTTP 请求与响应均发生在该负载窗口内。通过检查后才保存 `worker-N-cpu.pprof`。旁边的 `worker-N-cpu-profile.json` 记录请求时间、窗口和字节数。抓取失败、响应损坏或越窗时记录原因，保留已生成的负载与诊断报告，并以非零退出。

请求时间包住 Worker 的 CPU 采样，包含本地 HTTP 开销。限额为 30 秒请求取样、16 MiB 压缩响应和 64 MiB 解压数据。此流程只采集回环 Worker。部署外部环境使用已授权的私有运维通道。
