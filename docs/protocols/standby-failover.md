# 租约成员与同 Cell 接管

持久 Mesh 可以为每个 Worker 的成员键使用 etcd 租约。JSON 配置的 `member_lease_ttl` 使用整数纳秒，取整秒。缺省为零，维持普通持久成员注册。启用时，同一个 World 和 Space 的 Worker 使用一致的非零配置。

在现有 Mesh 配置中添加租约和同 Cell 备用节点。此示例的租约为六秒。

```json
{
  "member_lease_ttl": 6000000000,
  "standby": [{"node": "spare-west", "cell": "west"}]
}
```

用该配置启动已配置的权威 Worker 和备用 Worker。各进程使用独立的监听地址，并访问同一个 etcd 集群。

```sh
worldd -mesh mesh.json -node spare-west -listen 127.0.0.1:8083 \
  -advertise http://127.0.0.1:8083 -store http://127.0.0.1:2379
```

## 租约确认失效与进程恢复

Worker 先核对 etcd 对原租约的续期响应，再线性读取自己的成员记录。只有续期明确返回租约失效且成员记录确认已无当前 incarnation，才取消正在执行的 Tick 和后台任务，并关闭 HTTP 服务后以错误退出。续期或成员检查超时期间继续尝试，写入仍由存储围栏校验。

Compose 和 systemd 可监督重启。新进程用新 incarnation 注册。如果当前拓扑仍分配同一 Cell，新实例通过原有权威恢复事务加载记录、推进 Epoch 并更换 Fence。接管已预留时，注册围栏控制重启顺序。备用已发布时，当前拓扑继续决定写权限。 [真实容器和进程回归](../benchmark/phase-9-worker-lease-restart.md)

## 接管与恢复

1. Worker 每次启动产生新 incarnation。注册事务绑定租约并保存永久使用记录。KeepAlive 续期同一个租约。租约过期终结该 incarnation 的注册生命周期。
2. 备用节点每 200 毫秒探测当前拓扑及主节点的精确成员键。失联主节点须有持久租约注册记录。计划仅替换同一 Cell 的 Worker，保留空间边界。Prepare 比较旧成员缺失、历史租约、候选租约和当前布局，并写入计划和持久围栏。旧 NodeID 在发布前无法重新注册。
3. 分批事务更新实体的权威、Epoch、Fence 及索引，保留其快照、定时器和操作回执。工作索引每批最多 20 条候选记录，扫描当前目标、历任候选和失联源的作用域。旧版无索引命名空间按 canonical 前缀分页，每批最多 16 条。事务达到请求预算时缩小本批。紧凑运动页同时比较快照中的实体基行和运动页修订。目标换代后，同一 ChangeID 重新核对已预备记录。单实体超过保守批预算时，在原生数据库实际可提交的范围内单独执行。计划期间尚未发布的目标不能写入、处理计时器或发布实体投影。
4. 原拓扑继续阻止预备目标获得权威。完成扫描后，最终 CAS 发布新路由版本、写入不可变 ChangeID 回执，并删除计划与注册围栏。这个 CAS 是权威生效的线性化点。提交结果未知时按 ChangeID 对账。GeometryVersion 不变，旧记录缺省按原布局版本解释。
5. 新权威开始按工作索引恢复和投影。旧租约实例保持被围栏。原 NodeID 可注册新 incarnation，但当前布局继续按 Cell 归属限制其数据面操作。

紧凑运动页与直接 etcd 后端的失联源作用域支持有界并行。每窗最多六个不重叠子批，各子批最多 36 行，同时检查进度修订、旧成员缺失、源租约历史、注册围栏、目标成员、当前拓扑、工作索引模式和物理状态。每个检查点最多扫描 1,152 个源标记。每次比较和写入列表各最多 120 项，按字节预算核算。后端确定拒绝超限的事务后可缩批继续。

持久游标在该检查点的子批全部确认后推进。失联源不能新增工作索引标记。已接管行与删除源标记同事务落盘，使重读能跳过前次已经提交的行。子批结果未知时保留持久游标，后续调用从存储恢复。前任候选和现任候选的作用域仍顺序扫描。最终路由发布继续单独提交。 [带载故障验收](../benchmark/phase-9-standby-phases.md)

```mermaid
stateDiagram-v2
    [*] --> Reserved: 旧租约失效，持久围栏
    Reserved --> Scanning
    Scanning --> Scanning: 确认后持久化游标
    Scanning --> Scanning: 原目标 NodeID 新代，从目标索引重扫
    Scanning --> Publishable: 源作用域耗尽
    Scanning --> Scanning: 前候选租约失效，同 Cell 另一个候选接续
    Publishable --> Scanning: 目标换代或改派
    Publishable --> Published: 原子发布、写回执、释放围栏
    Published --> [*]
```

多数派丢失时，存活探针继续反映进程状态，就绪探针和权威提交要求有效协调。接管时间包括租约失效、备用轮询、批写入和发布。客户端还受到投影、路由刷新、重试和区域缓存有效期影响。处于 Ready 的跨区迁移如果仍有合法目标，由该目标按迁移协议完成，接管等待这项仲裁。

配置 `standby_cold_read_parallelism` 可为备用 Worker 启用 2–4 路并行精确读取，默认关闭。该路径用于 guarded V2 rebase 接管后的首次大清单。各批检查同一个集群身份和源标记读取修订下界。所有并行批结束后，末批继续取得精确成员及拓扑证明。按原键序合并实体、物理基底提示和缓存证明。失败或取消时停止同批读取，等待退出后丢弃尚未发布的结果。权威提交仍进行原事务比较。

持久独立权威的接入方可用 `guarded_input_endpoints` 配置可信的备用端点。当认证的实体读返回该端点时，后续守卫输入可直接路由。常规入口和查询仍使用原地址。守卫请求保留操作 ID 和校验条件，并拒绝重定向。备用端点明确缺少守卫接口时，可由认证入口尝试原有转发。未知写入结果按原回执规则处理。

一个 World/Space 同时保留一个计划。当前候选租约存在时阻止其他配置候选抢占。候选失联后，同一 Cell 的已租赁候选可以比较前一候选成员键缺失并原子接续。若前一 NodeID 在该比较前重新注册，接续事务失败。若它在接续后注册，则保持备用，除非后续接管再次指派到它。发布回执记录最终布局。同一 ChangeID 配合最终指派可重放，旧指派返回冲突。若没有在线备用或原生存储拒绝单条记录写入，计划保持待决。普通永久成员或需要修改边界的变更需走相应运维流程。使用该协议前，先停机升级同一命名空间内的全部写入者。旧二进制不识别注册围栏和独立几何版本。

```sh
go test ./tests/distributed -run '^TestAutomaticStandby' -count=1 -v
go test ./internal/authoritykv -run '^TestEtcdNativeKeepAlive' -count=1 -v
```

[分批接管决策](../adr/0012-staged-standby-failover.md) · [原生 etcd 验证](../benchmark/phase-8-staged-failover-results.md) · [etcd v3 Lease API](https://etcd.io/docs/v3.7/dev-guide/api_reference_v3/#service-lease-apietcdserverpbrpcproto)
