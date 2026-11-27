# Phase 3 · 多进程世界

一个部署配置声明 World、Space、固定矩形布局及 Node 到 Cell 的分配。每个 worldd 进程模拟一个 Cell。coordinatord 维护成员和权威路由，分配 EntityID 并将高水位同步写入本地文件。分配记录与服务注册保存在内存，协调器重启后旧 ID 保留为已使用。

```mermaid
flowchart LR
    Client --> West["worldd / west"]
    Client --> East["worldd / east"]
    West --> Directory["coordinatord / grants"]
    East --> Directory
    West <-->|"entity RPC / replica HTTP"| East
```

新建实体提交至坐标所在 Cell，跨区命令可由任一个 worker 路由。路由和成员查询短期缓存，权威请求直接发往节点。路由校验包含节点、Cell、Epoch、进程 incarnation 和目标 ID。重启后新 incarnation 获取自身实体，旧 incarnation 的实体不会被自动接管。

区域请求查找相交 Cell，并读取本地投影或 peer Ghost。副本基线按远端节点、Cell、incarnation 和区域共享。快照后使用有界发布日志传播更新或移除，序列缺失时重取快照。受影响区域在连接失败或节点缺失时返回不可用。已验证的缓存结果可在配置 TTL 内复用。跨节点查询在各节点分别取样。

外部可信调用者和内部 mesh 使用不同 bearer token。样例用于回环绑定或隔离的容器网络。响应体、超时与缓存受限。公开投影由内部结构复制，私有组件不进入 Ghost 数据。最终用户权限和 TLS 接入由后续 Gateway 与部署扩展负责。

Phase 3 验证进程/容器级连通与重启重同步。跨进程迁移、全局一致读、持久世界状态及多物理机实测对应后续验收。部署命令见[多进程示例](../../deployments/mesh/README.md)。
