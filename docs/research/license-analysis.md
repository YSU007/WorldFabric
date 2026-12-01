# 许可与参考证据

| 项目 | 审阅快照的根许可 | 处理 |
|---|---|---|
| [Atlas](reference-atlas.md) | MIT | 仅研究设计 |
| [MultiPaper](reference-multipaper.md) | GPL v3，Master/协议子项目 MIT | 仅研究设计 |
| [KBEngine / Nex](reference-kbengine.md) | 各自根文件为 Comblock Engine 专用许可 | 仅进行源码证据核对 |
| [GoWorld](reference-goworld.md) | Apache-2.0 | 仅研究设计 |
| [MMOKiT](reference-mmokit.md) | MIT | 仅研究设计 |
| [Mirror](reference-mirror.md) | MIT | 仅研究设计 |

引擎代码独立实现，Phase 1 仅依赖 Go 标准库。参考检出保留于各自临时目录，未作为构建输入。未来引入任何代码需要记录 Path/SHA、许可、修改和构建/运维代价。项目采用 [Apache License 2.0](../../LICENSE)。

| 标记 | 证据要求 |
|---|---|
| C | Conceptual Design，找到设计材料 |
| F | Interface Defined，找到契约或协议但执行路径尚未确认 |
| I | Implementation Exists，找到并阅读执行路径，覆盖声明或接口证据 |
| U | Unit Tested，定位到相关单元测试源码，同时单独记录是否执行 |
| T | Integration Tested，定位到相关集成场景源码，同时单独记录是否执行 |
| B-src / B | Benchmark 源码存在 / 实测且有结果 |
| P | 有可核查的生产证据 |
| UNKNOWN / UNVERIFIED | 无法确认 / 存在候选证据但未完成相应执行验证 |

仓库维护状态以固定快照的提交日期、Tag 和工作流描述。测试存在与实际通过分别记录。未取得支持六个项目生产成熟度的可复核证据。

## 外部运行时

Durable 模式使用 etcd v3.7.1 作为可替换的事务 KV 服务。默认 Go 构建通过标准库调用 JSON Gateway，主模块依赖表无额外 Go 模块。部署使用官方镜像并固定 OCI digest。见 [etcd v3.7.1 LICENSE（Apache-2.0）](https://github.com/etcd-io/etcd/blob/v3.7.1/LICENSE)。

etcd 提供原子 CAS 和线性一致读取。备选为实现相同契约的事务数据库。内存后端支持单进程验证。主要代价为复制集和配额运维、存储 RTT、事务/请求体限制。客户端接口保留后端替换能力。见 [etcd API 保证](https://etcd.io/docs/v3.7/learning/api_guarantees/)。

可选的原生 KV 构建通过 `etcdgrpc.mod` 和 `etcdgrpc.sum` 固定依赖。它使用 etcd API v3.7.1 的官方 protobuf 接口、grpc-go v1.82.1 的连接实现及 protobuf-go v1.36.11 的序列化运行时。前两项采用 Apache-2.0，protobuf-go 采用 BSD-3-Clause。此构建需要 Go 1.26 及以上和 etcd 端点的 HTTP/2 支持，增加了依赖和连接运维成本。默认 JSON Gateway 可继续用于相同持久状态。 [构建、许可和实测边界](../benchmark/phase-9-etcd-native-kv-candidate.md)
