# 带线性一致证明的 Chunk 缓存

## 原生功能验收

两 Worker 从共享 etcd 按稳定 ChunkID 访问地图数据。冷读原子获取网格和载荷。再次读取时仅需一个比较两个键修订的事务，存储响应保留键元数据。另一个 Worker 写入后，缓存读取在同一事务内取得新的完整载荷。

隔离读取 Worker 的存储链路，其他 Worker 继续写入。读取 Worker 在恢复连通前返回 503。恢复后读取当前版本。缓存大小和 LRU 回归验证按载荷和条目预算淘汰，过期的并发结果无法覆盖当前提示。KV 测试用实际 etcd 验证同集群、空键和修改后的读取，并用模拟网关验证相同修订的集群切换。 [功能与回归输出](phase-9-proved-chunk-tests.txt)

## 单成员原生存储对照

Apple M4、macOS arm64、Go 1.27.1、etcd 3.7.1。三轮分别启用新的临时 etcd 单成员，逐轮对比同一组 128 KiB 载荷。每个读取方式在每轮固定执行 128 次。以下为三轮中位数，其中分位指标先逐轮计算，再取中位数。

| 指标 | 现有完整读取 | 缓存命中时证明 |
|---|---:|---:|
| HTTP 请求数 | 2 | 1 |
| 存储请求 / 响应正文（B/op） | 300 / 175,530 | 1,151 / 689 |
| 耗时 P50 / P95 / P99（ms） | 0.907667 / 1.400125 / 1.881750 | 0.182500 / 0.278625 / 0.315417 |
| Go 运行时分配（B/op） | 589,806 | 13,011 |

中位数已用两种方式验证。测试在计时后提交一个新版本，验证旧证明触发完整读。数据覆盖单成员、串行的权威存储接口。客户端 HTTP 编码、首次载入、写入竞争和跨机延迟由各自负载决定。 [完整基准输出与配置](phase-9-proved-chunk-benchmark.txt)

```sh
GOMAXPROCS=2 DWE_BENCH_ETCD=http://127.0.0.1:2379 go test -p 1 ./internal/authority \
  -run '^$' -bench '^BenchmarkNativeChunkRead$' -benchtime=128x -benchmem -count=1
```

该命令需要隔离的本机 etcd，基准使用独立 World 名称写入夹具。全库短测试、Go 1.23 声明版本及 Linux 双架构构建另有执行记录。 [功能与回归输出](phase-9-proved-chunk-tests.txt)

引擎及原生测试提交 `d69d5e2` 通过完整 `make verify`。基准与容器脚本分别执行。 [全库普通、竞态与 vet 输出](phase-9-chunk-storage-full-verify.txt)
