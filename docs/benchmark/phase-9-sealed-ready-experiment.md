# 目标 Ready 的一次事务实验

2026-11-27，Apple M4、32 GB、macOS 26.5 arm64、Go 1.27.1、原生 etcd 3.7.1。实验提交 `4dc6e0a137399fff38fe51551fcb1217e4f41549`。

实验目标在已有的成员、拓扑、实体与迁移修订校验基础上，对照两条持久 Ready 路径。经典路径批量读取权威行，再提交 Ready。实验路径由源发送已确认持久的完整行。目标使用自己读取的拓扑，并在一次事务内比较完整权威行、双方成员值与修订、迁移标记修订，再写入 Ready。权威切换仍有独立 Commit。

候选实验开关默认关闭，载荷预算为 64 KiB，使用 HTTPS 或回环，并拒绝重定向。未知结果进入原 MigrationID 对账。定向竞态测试覆盖旧成员、拓扑冻结、篡改组件、丢失确认、旧端点及重定向。

| 事务内记录 | 组件字节/实体 | 经典目标存储 ms/op | 实验目标存储 ms/op | 经典 → 实验存储请求/op | 经典 → 实验节点消息 JSON B/op |
|---:|---:|---:|---:|---:|---:|
| 1 | 32 | 7.213 | 5.568 | 2 → 1 | 101.3 → 1,922 |
| 1 | 4,096 | 8.056 | 7.255 | 2 → 1 | 101.3 → 16,376 |
| 12 | 32 | 9.348 | 7.860 | 2 → 1 | 526 → 21,151 |

每组为三次 15 操作采样的中位数，已用 Python Decimal 和 Shell 排序两种方式验证。目标存储区间包含 etcd 客户端编码和存储请求。节点请求编码、传输、解码的耗时不在该区间内。三组目标存储阶段均减少一次请求，同时增大节点消息。此样本没有验证跨机器、峰值带宽或真实 Peer Ready 的持续节拍。候选保留在 `research/sealed-ready`。

```sh
DWE_BENCH_ETCD=http://127.0.0.1:2379 GOMAXPROCS=4 \
  go test -p 1 ./internal/authority -run '^$' \
  -bench '^BenchmarkNativeTickHandoffReady$' -benchmem -benchtime=15x -count=3
```

[原生输出](phase-9-sealed-ready-native.txt) · [竞态用例输出](phase-9-sealed-ready-race.txt)
