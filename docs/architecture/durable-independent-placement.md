# 持久权威与空间归属

默认持久 Worker 随空间 Cell 切换实体权威。权威记录保存 Node、Cell、incarnation、Epoch 和 Fence，位置随规范实体状态提交。`Store.GetActivePlacement` 在一次线性一致读中取得规范行和布局，并提供单独的空间 Cell、GeometryVersion 与拓扑存储修订。空间归属使用半开边界。暂存布局冻结的实体暂时没有可用的空间归属证明。

`worldctl inspect-placement -world WORLD -space SPACE -store URL -entity ID` 读取权威节点、权威 Cell、Epoch、空间 Cell、几何版本和拓扑修订。输出只含运维元数据。冻结实体返回错误。已删除实体及旧版无布局命名空间的空间归属为空。

## 固定布局的独立权威

在所有 Worker 的 Mesh JSON 中设置 `"durable_sticky_ownership": true`，并为新 World/Space 配置独立的 etcd 键前缀。所有 Worker 使用相同的 Cell 分配、世界边界及运动屏障。布局最多分配 16 个 Cell。创建按空间 Cell 路由。后续 Move、Teleport、固定步进、计划和定时器可跨 Cell 更新位置，并保留原权威 Node、Cell、Epoch 和 Fence。Chunk 寻址继续使用空间几何。

管理员可使用 `POST /v3/authority/offload` 将权威移交给另一已分配 Worker。位置、实体状态版本和定时器随原值保留，成功提交后更新 Epoch 和 Fence。相同迁移 ID 与请求参数可重放原终态。 [显式移交协议](../protocols/authority-offload.md)

每个与世界空间相交的查询访问全部已分配的权威供应者。供应端按实体实际位置筛选公开投影。查询沿用 Snapshot、Delta、代次校验和共享观察租约。供应者缺席时查询返回不可用。固定布局关闭边界预取、几何变更和自动均衡。实体的原 NodeID 重启后按当前成员恢复，递增 Epoch 并更换 Fence，保留位置与未执行定时器。

启用 `standby` 和正数 `member_lease_ttl` 的新世界还可配置同 Cell 备用 Worker。接管按权威归属扫描实体，位置可在其他 Cell。新的路由版本重新绑定供应者，几何版本和模式修订保持稳定。 [备用接管与配置](sticky-standby-storage.md)

模式标记与初始拓扑在一次 CAS 安装。每笔 Store 写事务比较当前模式标记的存储修订。默认写者要求标记缺席。旧 `worldd` 读取新拓扑时会在注册前拒绝启动。启用时使用全新、隔离的 World/Space，撤销旧二进制和通用存储客户端对该前缀的写入权限。已有世界的在线转换仍需单独设计。 [ADR](../adr/0031-durable-sticky-ownership.md) · [权威与故障恢复](ownership.md) · [区域复制](../protocols/ghost-replication.md)

## 保持权威的矩形边界调整

新世界可同时启用 `durable_sticky_ownership` 和 `durable_sticky_geometry`。管理员能修改现有 Cell 的矩形边界，保留 CellID、权威 Worker、实体状态和定时器。成功发布推进几何和路由版本，Chunk 寻址与数据保持稳定。同时配置同 Cell 备用节点与成员租约时，使用支持两种变更的联合模式。 [边界发布协议](sticky-boundary-edit.md) · [联合模式](sticky-geometry-standby.md)

## 空间目录研究

`research/durable-spatial-catalog` 使用按几何版本分页的空间目录。它在独立键前缀中以同一 CAS 更新空间键和反向凭证，并在读取时重新核对规范记录与拓扑。旧规范行可作为输入，候选覆盖率取决于显式刷新。原生 etcd 测试覆盖分页、跨 Cell 迁移后更新、删除和旧记录读取。 [实验验证](../benchmark/phase-9-durable-spatial-catalog-verify.txt)

完整目录需要稳定的空间成员版本，并随规范行、运动批次和回收事务同时更新。目标是在当前拓扑下证明候选集合完整，缩小查询供应者范围。几何变更还需解决空间目录换代和退役权威的处理。

`research/sticky-spatial-membership` 在专用命名空间中维护与规范写事务一致的空间成员键。创建、删除、跨界运动和显式移交可更新索引。同一次有界读能证明当前存储修订的成员范围。Worker 复制还需证明供应者投影达到相应范围和修订，接入前继续查询全部权威供应者。

边界发布的原始 Store 原型保存在 `research/sticky-boundary-publication`。空间目录原型需要独立验证几何换代。 [原型证据](../benchmark/phase-9-sticky-boundary-membership-research.txt)
