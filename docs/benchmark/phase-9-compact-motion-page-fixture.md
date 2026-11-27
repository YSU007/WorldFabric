# 紧凑运动页的存储对照夹具

夹具固定同 Cell 的 64 个运动实体。完整行路径使用现有 `MotionWriter`，紧凑页路径在同一次 CAS 内比较基行、成员、拓扑和运动页修订，写入一个固定宽度的绝对位置页。两组每步各执行一次线性一致的精确读和一次事务写。紧凑页的读取额外包含现有页，仍读取全部基行。每步核对由存储重读合成的完整轨迹、状态版本、公开版本、组件、计时器及权威身份。

在隔离的同一 etcd 集群配置三个投票成员。运行前用 `etcdctl member list` 和 `etcdctl endpoint status --cluster` 核对成员、leader 与端点，记录实际提交、etcd 版本和端点顺序。

```sh
DWE_BENCH_MOTION_PAGE_ETCD=http://127.0.0.1:12379,http://127.0.0.1:22379,http://127.0.0.1:32379 \
GOMAXPROCS=2 go test -p 1 ./internal/authority -run '^$' \
  -bench '^BenchmarkNativeCompactMotionPage$' -benchmem -benchtime=10x -count=3

GOMAXPROCS=2 go test -race -p 1 ./internal/authority -run '^TestCompactMotionFixture' -count=3
```

采样分列读写 HTTP 请求、请求与响应体字节、PUT 数及 PUT 值字节。夹具对每步存储请求和 PUT 数设断言。准备、预热、轨迹比对、最终读回和清理在计时之外。夹具清理按最多 64 个键分批删除。两组共有固定的公开组件与未来计时器，私有组件使用 32 B 和 4 KiB 两档。HTTP 字节按客户端观察到的正文读取，排除头部和传输开销，Raft 和落盘字节应另从隔离存储实例测量。

模型及 codec 只在测试文件中使用。确认丢失、过期基行修订、Epoch 和 Fence 用内存适配器作定向校验。Worker、权威业务读取、迁移、定时器执行、主备切换及多数派恢复继续走原有实现。新页进入运行时前仍需验证跨流程原子合成和恢复。当前没有该夹具的原生测量结果。
