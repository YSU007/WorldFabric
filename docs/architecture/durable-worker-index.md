# 持久 Worker 工作索引

Authority 保留单个 canonical record 及全量 List。逻辑工作索引用固定 Node ID 和 EntityID 定位，不包含状态载荷。每个非删除实体为 owner 建一个条目。移交抵达 TARGET_READY、COMMITTING 或 RECOVERING 时，目标 Worker 也可发现该实体。读取到候选后仍按 canonical 当前的 incarnation、权威及迁移阶段决定处理路径。

Create、Despawn、迁移状态切换、Recover 和拓扑换主在原 record CAS 内维护相关索引。普通命令、定时器更新及同 Cell 移动不会更改索引成员。索引故障不能绕过 canonical fencing。拓扑切换中每个换主实体会多用索引删除及写入操作。现有有界事务额度仍然适用。

Worker 先做自身工作前缀的线性一致范围读取，保存空结果也有效的快照修订号，再按批次线性读取候选 canonical rows。各批次读取可见比索引更晚的提交。因并发迁移而在快照后才出现的候选会在后续 Tick 读取到。对于仍在范围中的候选，canonical CAS 保底。选择同 Cell 移动时沿用原始 KV 字节证明。

已经发布的投影若在范围快照中缺席，并且投影修订号不高于该快照，便从 Worker 投影中撤下。较晚的 Activation 或 Spawn 结果保留。快照水位阻止失序的旧通知重新建立已撤下投影。已确认移出的实体不必保留永久 Worker 级墓碑。

## 启用和升级

`worldd` 默认使用全量扫描。对于持久化 Mesh，在各 Worker 共用的 mesh JSON 中设置 `"scoped_work_index": true`。Worker 启动期间回填索引，并在首次 Tick 前加载所属范围。拓扑投影重新加载亦使用所属范围。内存目录模式不能启用此配置。

升级旧库时先停止这个命名空间的全部旧版写者，再启动启用了该配置的新版 Worker。可先启动一个 Worker 完成回填，随后启动其余 Worker。旧版程序不会维护索引，不能与已启用索引的 Worker 混合运行。已启用该功能的命名空间会在成员注册事务中拒绝使用旧扫描配置启动的新版 Worker。旧版二进制不执行此检查。配置回退本身无法撤销 schema。

回填读取 canonical records，以受限 CAS 批次重建，同时比较记录修订号与缺席的 schema marker。遇到并发新写者会隔离冲突并重读记录。批次失去应答后已提交的索引可存在，启动时可继续回填。所有批次结束才持久化 schema marker。新版写路径预维护索引成员，即使当前 Worker 使用默认扫描。全量 List 继续服务拓扑管理和恢复。

## 回环存储读取基准

在 Apple M4、darwin/arm64、Go 1.27.1 和原生 etcd 3.7.1 上测量一个活跃 owner 的读取。固定 128 条活跃和 4096 条冷记录，每条记录含 128 字节公开组件及 1024 字节私有组件。远程 owner 存在时，冷记录由其他 owner 分担。每项执行 5 次读取，独立运行 3 轮。下表为各轮平均耗时的中位数。 [原始基准输出](../benchmark/scoped-worker-scan-native.txt)

| Owner 数 | 全量 ms/次 | 作用域 ms/次 | 全量 → 作用域 HTTP 请求 | 全量 → 作用域记录数 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 65.996 | 100.672 | 33 → 77 | 4224 → 4224 |
| 2 | 66.342 | 3.223 | 33 → 3 | 4224 → 128 |
| 4 | 66.285 | 3.163 | 33 → 3 | 4224 → 128 |
| 8 | 65.994 | 3.531 | 33 → 3 | 4224 → 128 |

多 owner 场景每次存储响应体从 11,661,983 字节降至 388,001 字节。单 owner 场景仍读取全部实体，附加的索引扫描和多键读取增加了耗时。这是单活跃 owner 的扫描基准，覆盖回环 HTTP 和记录解码。多 Worker 并行模拟、跨机器通信和多副本持久化的容量仍需独立测量。内存实现的前缀选择仍遍历进程内键表。

## 验证

```sh
go test -race ./internal/authority ./internal/authoritykv ./internal/meshnode -run '^(TestWork|TestEtcdNativePersistenceAndPagination)' -count=1 -v
go vet ./internal/authority ./internal/authoritykv ./internal/meshnode
go test ./tests/distributed -run '^TestScopedWorldd' -count=1 -v
DWE_BENCH_ETCD=http://127.0.0.1:2379 go test ./internal/authority -run '^$' -bench '^BenchmarkWorkerScope$' -benchtime=5x -count=3
```

`tools/capacity.py --scoped-work-index` 将该配置应用到本次临时集群。比较全量和作用域模式时使用相同工作负载参数，并为每组使用独立输出目录。

Etcd 测试使用原生进程验证精确多 Key 读取顺序、缺失 Key 和空前缀快照的修订号。使用独立的临时 etcd 运行基准。Go 定向测试还验证 61 条 canonical records 中只读所请求 Worker 的 1 条记录、迁移 READY 路径、源重启恢复、旧库回填和丢失回填应答、拓扑并发换主、定时器保留、运动 provenance，以及失序投影撤下。
