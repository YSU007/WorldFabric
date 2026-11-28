# 独立权威的 Cell 拆分与合并

为新 World/Space 在所有 Worker 的共同配置中启用以下选项。保留初始布局，发布后的拓扑由持久目录保存。带备用节点时，同时配置其初始 Cell 和成员租约。 [备用接管配置](sticky-geometry-standby.md)

```json
{
  "durable_sticky_ownership": true,
  "durable_sticky_geometry": true,
  "durable_sticky_resize": true,
  "scoped_work_index": true
}
```

## 拆分与合并

1. 使用独立的管理员凭据请求 `POST /v3/nodes/add`，为新 NodeID 预留新 CellID 和可选 Zone。以同一份初始 mesh 配置启动该 Worker。
2. 读取 `GET /v3/topology` 获取当前版本，向 `POST /v3/topology` 提交包含完整目标布局的独立 `ChangeID`。使用现有 `id`、`expected_version` 和 `assignments` 字段。拆分把原矩形一分为二，原 Cell 保持 NodeID 与 Zone，新矩形由已注册的新 Worker 接管。两个矩形共享一条完整边，覆盖原有范围。
3. 拆分后新建实体按新几何确定初始权威。已有实体保持权威、状态、Epoch 和 Fence，空间 Cell 可独立变化。可通过显式权威移交将模拟负载迁到新 Worker。 [权威移交](../protocols/authority-offload.md)
4. 合并前将待移除 Cell 的全部存活实体权威移到保留节点，其中包括位置已在其他 Cell 的实体。`sticky_merge_not_drained` 表示工作索引仍有记录。排空后，重试同一 ChangeID 和预期拓扑版本。合并把两个相邻矩形恢复为一个矩形，保留节点继续提供空间和模拟服务，随后可停止并退役移除节点。

矩形覆盖无空洞和重叠。单次拆分或合并只调整参与的矩形。无增减 Cell 的边界调整仍可修改多个矩形。持久 Chunk 的标识、数据和数据版本与本次几何操作独立。已有 Cell 的配置备用节点仍按原候选名单接管，保留动态加入的 Cell 和当前几何。动态加入的 NodeID 可用同一配置重启恢复自身权威。

## 事务与恢复

发布 CAS 比较旧拓扑、保留及新增成员修订、空的几何/移交/接管槽和回执缺失。拆分另外比较新节点的准入修订。合并用已发布的工作索引读取待移除权威的首个候选，最终 CAS 比较工作索引版本、实体 ID 序列和移交屏障。空的移交槽与移交屏障必须来自同一线性一致快照。实体创建及完成一轮移交后回到空槽的情况都会使旧排空证明失效。

```mermaid
sequenceDiagram
    participant A as 管理请求
    participant S as 权威存储
    A->>S: 同一快照读拓扑、成员、阶段槽及移交屏障
    A->>S: 读工作索引代和实体创建版本
    A->>S: 查询待移除权威首个工作项
    A->>S: CAS 发布新几何与操作回执
    S-->>A: 同一修订确认发布
```

拓扑与回执在同一事务写入。路由版本、几何版本和拓扑修订推进，实体记录不参与该事务。提交响应不明时以原计划重试。已有回执可跨后续拓扑调整、节点退役和重启查询。并发创建或移交造成冲突时，重新读取当前拓扑并重试；排空持续有写入时，暂停向待移除权威创建或迁入。

手动模式按管理员提交的布局逐次发布，实体迁移使用现有标量移交协议。单次操作受独立权威布局上限约束。新建命名空间可选择测量驱动的拆合与自动权威再分配。 [存储决策](../adr/0035-sticky-cell-resize.md) · [自动调度](sticky-automatic-balance.md)
