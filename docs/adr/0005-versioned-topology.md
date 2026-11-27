# ADR 0005 · 有界原子拓扑变更

| 项目 | 记录 |
|---|---|
| Context / Problem | 几何区域会拆分、合并和换主。并发写入可能在规划后改变受影响的实体集合。 |
| Options | 分批发布准备拓扑。或在受影响规模可控时使用单个持久 CAS。 |
| Decision | 本地 Space 先构建索引再以写入锁发布。Durable 模式以单个事务替换布局、受影响权威和 ChangeID 回执。 |
| Rationale | 新旧版本没有半提交状态。创建高水位与迁移 barrier 拦截扫描后的新实体及新交接。 |
| Trade-offs | 扫描当前 World/Space。大批拓扑更改受事务规模和有效负载限制。 |
| Consequences | 部署先启动备用 Worker。管理面可提交拆分、合并、边界调整和 drain 换主。版本变化失效区域复制基线。 |
| Validation | 精确覆盖和拆合 fuzz、并发 CAS、历史回执、真实多进程 split/drain/merge 和实测负载自动拆分。 |
| Revisit | 大拓扑批次采用分批准备和版本化路由，继续保持唯一权威与完整覆盖。 |
