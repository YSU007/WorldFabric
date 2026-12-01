# 稳定工作清单的冷行缓存

测试构建为 `37ae1ac` 和 `01fa1d7`。在 Darwin arm64、Apple M4、Go 1.27.1 上，用一个 Go 逻辑处理器按基线、候选、候选、基线顺序执行。内存存储预装 11,875 个带公开组件的静止实体。计时开始前建立相同集群、同一完整库存快照。每次采样都验证版本戳命中且没有逐条规范记录读取。采样时本机有独立容器正在建档。

| 方案 | 中位 ns/op | 中位 B/op | 中位 allocs/op |
|---|---:|---:|---:|
| 重建静止实体缓存 | 4,235,088.5 | 6,889,561.5 | 12,024 |
| 复用不可变缓存 | 1,694,979.5 | 2,962,352.5 | 35 |

候选逐行确认版本，在实际接纳新缓存项时才复制原映射。已有观察继续持有不可变数据，新样本独立发布 revision。耗时中位数下降 59.977708%，分配字节下降 57.002307%。中位数按排序和统计函数复算，比例用 Decimal 与有理数核对。已用两种方式验证。 [基准原始输出](phase-9-mmo-stamped-cold-cache.txt)

测试使用内存后端，覆盖清单稳定时的本地处理和分配开销。真实持久窗口另行测量存储、输入、Tick 和观察。

在两提交中使用同一基准源文件 `internal/authority/roster_inventory_bench_test.go`，依次执行。

```sh
GOMAXPROCS=1 go test ./internal/authority -run '^$' \
  -bench '^BenchmarkStampedStableInventory$' -benchmem -benchtime=25x -count=2
```
