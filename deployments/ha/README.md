# 权威存储高可用与恢复

## 单机部署验收

在仓库根目录运行命令。使用支持 `!override` 的 Docker Compose。独立的 Compose project 名称为三位 etcd 成员创建新卷，也让基础示例的数据卷保持独立。需要同时运行其他示例时，设置 `MESH_WEST_PORT` 和 `MESH_EAST_PORT`。 [Docker Compose 合并规则](https://docs.docker.com/reference/compose-file/merge/)

```sh
ha() {
    docker compose --project-name dwe-ha \
        --file deployments/mesh/compose.yaml \
        --file deployments/authority/compose.yaml \
        --file deployments/ha/compose.yaml "$@"
}

ha up --build --wait
ha exec -T store etcdctl --endpoints=http://127.0.0.1:2379 member list -w table
ha exec -T store etcdctl \
  --endpoints=http://store:2379,http://store-b:2379,http://store-c:2379 endpoint health
```

etcd 使用内部容器网络和各自的数据卷。Worker 配置全部客户端端点，在至少一个端点通过包括线性读的 `/readyz` 检查后启动。三个投票成员需要两个形成多数派，可容忍一个成员故障。Worker 启动并完成权威状态加载后，其自身的 `/readyz` 才返回成功。通过端点健康检查确认已重启成员能够参与事务。 [etcd 就绪检查](https://etcd.io/docs/v3.7/op-guide/monitoring/#health-check) · [etcd 故障模式](https://etcd.io/docs/v3.7/op-guide/failures/)

应用层验收使用基础持久权威部署的创建、跨 Cell 命令和查询示例。停止示例使用 `ha down`，保留三个成员卷。将现有单成员权威世界迁入新集群时，需要先离线备份并恢复到各新成员目录。 [持久权威部署](../authority/README.md) · [etcd 快照恢复](https://etcd.io/docs/v3.7/op-guide/recovery/)

同 Cell Worker 的自动接管可通过 `member_lease_ttl` 配置启用。备用进程访问同一个 etcd 集群，在多数派确认原成员键缺失后分批准备存量实体，并原子发布同 Cell 替换。启用前需升级该 World/Space 的全部 Worker。候选进程故障时可用相同 NodeID 继续，也可由预先配置的同 Cell 候选在前任租约失效后接续。默认 Compose 使用普通持久成员。 [备用配置与协议](../../docs/protocols/standby-failover.md)

启用租约后，Worker 确认租约失效且线性读证实当前 incarnation 已失去成员资格时会退出。Compose 的 Worker 服务配置 `restart: on-failure`，多机部署的 systemd Worker 使用失败重启。新进程用新 incarnation 注册，并依据已发布拓扑恢复写入。存储不可用时，仍可通过健康与就绪检查区分进程状态和权威可用性。 [自动重启验收](../../docs/benchmark/phase-9-worker-lease-restart.md)

显式配置 `balance_failover` 可让周期负载均衡在指定 Worker 失联后由其他成员继续。配合 `balance_leader`、`balance_interval`、`member_lease_ttl` 和独立的管理员令牌，先在该 World/Space 的相关 Worker 使用支持此配置的版本。备用 Cell 的激活仍通过各自的接管协议。 [调度者和拓扑围栏](../../docs/architecture/load-balancing.md#调度者接管)

## MVCC 历史与后端文件

持久部署把 `dbSize`、`dbSizeInUse` 和 `dbSizeQuota` 纳入告警与负载验收。在各 etcd 成员的启动配置中设定统一的历史保留策略，再用容量工具的 `--etcd-retention-seconds` 复现周期模式。历史修订压缩会使早于压缩点的固定修订读取失效，保留窗口需覆盖支持的分页读取时长。当前命令回执和迁移终态的生命周期由业务保留策略管理，使用独立快照验证恢复。etcd 已分配的文件空间与可继续使用的内部空闲空间分别监控。 [etcd 维护文档](https://etcd.io/docs/v3.7/op-guide/maintenance/) · [默认保留下的本机实测](../../docs/benchmark/phase-9-loopback-soak-results.md)

## 在线备份

在单机 Compose 中使用备份容器通过内部网络读取快照。先将 `CHECKPOINT_DIR` 设置为主机上专用、当前用户可写的绝对路径。容器以当前用户运行，并在此目录暂存快照及校验数据。

```sh
export CHECKPOINT_DIR="$PWD/authority-checkpoints"
install -d -m 700 "$CHECKPOINT_DIR"
ha --profile backup build checkpoint
name=$(date -u +%Y%m%dT%H%M%SZ)
ha run --rm --no-deps --user "$(id -u):$(id -g)" \
  -v "$CHECKPOINT_DIR:/checkpoints" checkpoint \
  save http://store:2379 "/checkpoints/$name"
ha run --rm --no-deps --user "$(id -u):$(id -g)" \
  -v "$CHECKPOINT_DIR:/checkpoints" checkpoint \
  verify "/checkpoints/$name/snapshot.db"
```

在能够访问私有 etcd 客户端地址的主机使用与部署一致的 `etcdctl` 和 `etcdutl`。环境变量 `ETCDCTL` 与 `ETCDUTL` 可指定二进制路径。TLS 与认证配置由 `etcdctl` 的标准环境选项提供。快照只从一个成员端点读取。读取端点不可用时，选择另一健康成员和新的输出目录重试。

```sh
tools/checkpoint.sh save "$ETCD_CLIENT_ENDPOINT" "$CHECKPOINT_DIR/$name"
tools/checkpoint.sh verify "$CHECKPOINT_DIR/$name/snapshot.db"
```

`save` 在私有暂存目录下载快照，再用 `etcdutl snapshot restore` 离线验证原生校验和。验证通过后发布新的目标目录，其中包含 `snapshot.db` 和 `status.json`。现有路径会被拒绝。若发布阶段进程被终止，以验证通过的 `snapshot.db` 识别完成的快照。未发布快照的目录保留现场，此时可用新目录重试。备份过程需要同时容纳下载文件和验证所需的临时数据。 [etcd 快照完整性检查](https://etcd.io/docs/v3.7/op-guide/recovery/#integrity-checks)

可用独立的系统账户周期执行。下面的 crontab 每 15 分钟备份一次。先设置私有目录和工具路径，监控退出状态与最近成功快照的时间。单独安排经校验的备份移交至独立故障域和保留策略。

```cron
PATH=/usr/local/bin:/usr/bin:/bin
*/15 * * * * /srv/dwe/tools/checkpoint.sh save https://etcd-a.world.example:2379 "/srv/dwe-checkpoints/$(date -u +\%Y\%m\%dT\%H\%M\%SZ)"
```

## SLG 到期索引离线切换

持久 EventDriven 世界可在 V4 之上显式启用 `event_deadline_work_index`。停下全部 Worker、兼容写入工具和自动重启任务，保留已验证的存储快照，处理现有拓扑与备用接管计划。让一个新 Worker 以新设置开始清理与回填。发布 V5 后，以相同设置启动其余 Worker。若切换被打断，维持停写并用同一配置继续。V5 已发布后的降级使用离线快照恢复。 [期限索引契约](../../docs/architecture/event-deadline-work-index.md#v5-离线切换)

当前到期队列、完整库存刷新、Bot 确认量和实际成功节拍分别观测。 [指标与本机对照](../../docs/benchmark/phase-9-event-deadline-linux.md)

## 离线恢复

暂停旧集群所有 Worker、Gateway 和其他写入者，隔离旧 etcd 客户端与 Peer 地址。选择一次已验证备份，为新集群分配新的初始集群 token 和明确的 Peer 地址。在每个成员主机使用同一份快照，恢复到各自新目录。以下示例使用外部已配置的 TLS 和三个虚构 DNS 地址。每个节点替换 `name` 与 `peers`。

```sh
cluster='authority-a=https://etcd-a.world.example:2380,authority-b=https://etcd-b.world.example:2380,authority-c=https://etcd-c.world.example:2380'
name=authority-a
peers=https://etcd-a.world.example:2380

tools/checkpoint.sh restore "$verified_snapshot" "$new_data_dir" \
  "$name" "$peers" "$cluster" "$new_cluster_token"
```

如果客户端根据旧 revision 维护 watch 或缓存，在所有成员恢复命令尾部追加 `--bump-revision N`。选取正整数使恢复后的 revision 超过客户端可能见过的最高 revision。脚本同时加上 `--mark-compacted` 让旧 watch 重建。使用各成员恢复目录启动 etcd，先验证成员、端点健康和关键记录，使用 `worldctl reserve-entity-ids` 将新集群的实体 ID 高水位提高至旧集群已经发放 ID 的已知上界，再将 Worker 指向新端点并重启，建立新 incarnation 并重建投影。恢复业务前检查由快照时间界定的缺口，以及缺失命令回执对客户端重试的影响。 [实体 ID 预留与恢复边界](../../docs/architecture/persistence-recovery.md#恢复与故障窗口) · [etcd 恢复与 revision bump](https://etcd.io/docs/v3.7/op-guide/recovery/#restoring-with-revision-bump)

紧凑运动页命名空间需为 `worldctl reserve-entity-ids` 和实体状态检查命令追加 `-sticky-motion-pages`。恢复后的目录须保留快照中的格式标记、初始布局和适用的备用名单。可在 Worker 启动前检查实体的逻辑位置与版本，紧凑模式会合成已提交的基行和运动页。精确回执检查继续使用原命令。 [紧凑存储](../../docs/architecture/compact-motion-storage.md)

### 快照回执对账

计划演练时，在源集群可用时保存已确认操作的样本回执。将文件与同次演练的备份 `status.json` 一起保存在独立故障域。每批最多选 16 个精确键，允许跨实体。同一操作的键使用其完整回执 ID，例如 `command:before-backup`。

```sh
umask 077
worldctl inspect-receipts -world isolated-validation -space overworld -store "$source_endpoints" \
  -receipt 42:command:before-backup -receipt 43:command:after-backup > source-receipts.json
```

隔离原集群后，从该备份建立恢复集群。在新 Worker、业务写入和回放开始前，以同一组键读取恢复侧。

```sh
worldctl inspect-receipts -world isolated-validation -space overworld -store "$restored_endpoints" \
  -receipt 42:command:before-backup -receipt 43:command:after-backup > restored-receipts.json
python3 -B tools/reconcile_checkpoint_receipts.py \
  "$verified_checkpoint_dir/status.json" source-receipts.json restored-receipts.json
```

离线对账要求两个报告属于同一 World、Space 及不同集群。以原备份的 revision 为切点，切点内的回执须完整保留，切点外的回执须缺失。报告列出这一组已确认操作的保留量和缺口。恢复时的 revision bump 不影响判定。由业务根据操作 ID 处置外部效果，并使用生产现场观测记录时间和全量影响。 [本机三成员示例](../../docs/benchmark/phase-9-live-recovery-evidence.md#精确回执对账)

## 多主机与恢复目标

Mac 与 Windows 可以各自运行一份 Linux 容器编排，以独立测试世界验证真实跨机路径和一侧物理机的接管。生成文件包含每台主机的 etcd、Worker 与 Gateway 配置及各自的持久目录。 [双主机容器部署](two-host/README.md)

同一 Docker 主机上的三个容器共享主机、磁盘和网络故障域。跨主机部署应将各 etcd 成员放在独立持久磁盘和网络故障域，配置可互达的 Peer DNS 及独立的客户端地址。为 World 节点配置可互访的 `-advertise` 地址，以及指向多个私有 etcd HTTP 网关地址的 `-store`。隔离内网服务，并为 etcd 启用 Peer 和客户端 TLS。Peer 配置使用 `--peer-cert-file`、`--peer-key-file`、`--peer-trusted-ca-file` 和 `--peer-client-cert-auth`，客户端端点配置使用 `--cert-file`、`--key-file`、`--trusted-ca-file` 和 `--client-cert-auth`。 [etcd 传输安全配置](https://etcd.io/docs/v3.7/op-guide/security/)

跨主机可使用按角色分发的 Linux systemd 配置。`worldd` 和 `worldctl` 支持通过 `-store-ca-file`、`-store-cert-file`、`-store-key-file` 直连 etcd mTLS。Worker 和 Gateway 可直接在 API 与运维监听器启用 HTTPS，Mesh 连接通过独立的 `-peer-ca-file` 设置信任。持久模式由 etcd 保存权威拓扑和实体状态。Gateway 会话由 Gateway 进程持有。 [分主机部署步骤](multi-host/README.md) · [信任与凭据边界](../../docs/adr/0034-native-deployment-tls.md)

正常多数派故障转移依赖 etcd 成员盘上的 `member/wal` 和 `member/snap`，保留副本存活的已提交事务。失去多数派时，端点无法形成新的线性化写入。离线快照恢复的 RPO 由最后成功且异地保存的快照 revision 与故障前的提交差决定。revision bump 仅用于客户端缓存一致性。RTO 依赖多数派选举，或重新备妥磁盘、恢复数据、启动成员、重启 Worker 和重建投影所需时间。通过本地实验可以验证恢复路径，实际多故障域的时间目标需使用目标环境演练和测量。 [etcd WAL 和持久文件](https://etcd.io/docs/v3.7/learning/persistent-storage-files/) · [持久化与恢复](../../docs/architecture/persistence-recovery.md)

### 本机 TLS 验收

在安装 `etcd` 的开发机执行 `go test -race ./tests/distributed -run '^TestDurableWorldTLSDeployment$' -count=1 -v`。测试使用临时 CA、单成员持久 etcd 和两个原生 Worker。它验证 etcd 客户端与 Peer 侦听器拒绝缺少客户端证书的连接、回环代理持证访问 etcd、Worker 经独立 HTTPS 代理完成迁移及跨 Cell 查询，以及目标证书不可信时写入失败、恢复后按相同命令 ID 结算一次。

Worker 临时二进制通过 Go 构建 overlay 将私有 CA 安装在进程信任池。测试只使用回环地址和临时目录。多成员 Peer 复制、生产证书分发与轮换、Gateway TLS 入口及物理主机隔离使用各自的部署验收。

### 大规模 Cell 拓扑运维

在同一个 World/Space 停机升级所有可以写入权威存储的 Worker 和控制工具，再提交几何计划。常规 Splits 和 Merges 可通过管理 API 自动进入持久分批。受影响区域在预备期间暂时不可用，Worker 继续服务其他 Cell。

查看 `GET /v3/topology/progress` 获取当前 ChangeID 和阶段。管理请求断开后，Worker 会继续处理计划。目标成员键消失后，可通过 `POST /v3/topology/retarget` 选择已配置、已注册的同 Cell 备用。原 ChangeID 重放返回发布结果。 [请求字段与取消条件](../../docs/protocols/topology-update.md)

### 动态 Worker 注册与退役

在持久 Mesh 的管理入口配置 `admin_token`。选取命名空间内未使用的 NodeID，为它注册固定 CellID 和可选 Zone。相同注册请求可以重放。已持有成员记录、已出现在布局或已永久退役的 NodeID 无法成为新注册。Cell 和 Zone 随注册持久化。

~~~sh
curl -fsS -X POST "$DWE_ADMIN_WORKER/v3/nodes/add" \
  -H "Authorization: Bearer $DWE_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"node":"extra-worker","cell":"middle","zone":"zone-c"}'

go run ./cmd/worldd -mesh "$DWE_MESH_CONFIG" -store "$DWE_STORE_ENDPOINTS" \
  -node extra-worker -listen "$DWE_EXTRA_LISTEN" -advertise "$DWE_EXTRA_ENDPOINT"
~~~

额外进程使用原来的公共配置文件。注册后 `/healthz` 可用，`/readyz` 待实际分配并加载该 Cell 后可用。读取当前布局，再准备 `split.json`，其中包含唯一 `id`、当前 `expected_version` 和覆盖完整世界的新 `assignments`。给 `extra-worker` 的 assignment 必须使用注册时的 `middle` 和 `zone-c`。拓扑提交仍比较目标的实时成员与布局修订。

~~~sh
curl -fsS "$DWE_ADMIN_WORKER/v3/topology" -H "Authorization: Bearer $DWE_ADMIN_TOKEN"
curl -fsS -X POST "$DWE_ADMIN_WORKER/v3/topology" \
  -H "Authorization: Bearer $DWE_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  --data-binary @split.json
curl -fsS "$DWE_EXTRA_ENDPOINT/readyz"
~~~

清退时用新的 ChangeID 和当前拓扑版本提交 `drain.json`，将动态节点及其计算区域交给其他活跃 Worker。完成布局发布后以 SIGTERM 停止已清退进程，让 Worker 注销成员。配置了成员租约的进程意外退出后，可以等待租约到期。发生正在执行的几何变更或备用接管时，先等待其发布或按原协议处理，再调用退役入口。

~~~sh
curl -fsS -X POST "$DWE_ADMIN_WORKER/v3/topology" \
  -H "Authorization: Bearer $DWE_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  --data-binary @drain.json
kill -TERM "$DWE_EXTRA_PID"
curl -fsS -X POST "$DWE_ADMIN_WORKER/v3/nodes/retire" \
  -H "Authorization: Bearer $DWE_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"node":"extra-worker"}'
~~~

退役入口适用于动态注册与预配置 NodeID。预配置节点的 Cell 和 Zone 取自受信管理 Worker 的配置。退役要求 NodeID 不在现有布局中、无成员记录、无在途几何计划或备用接管。成功响应携带 `"retired":true`。同一退役可重放，节点以新 incarnation 重启也会被持久围栏拒绝。历史拓扑计划仍可重放查询原发布结果。退役状态由权威存储快照保留。位置跟随模式的自动拆分和配置备用接管从原配置选择候选。启用独立权威自动均衡的世界从已准入且在线的空闲 Worker 选择拆分目标。 [拓扑协议](../../docs/protocols/topology-update.md)

新建独立权威 World/Space 可启用 `durable_sticky_resize`，先注册子 Cell 的 Worker 再发布矩形拆分。合并需要显式移交待移除 Cell 拥有的全部实体。 新命名空间可以选择自动移交与排空，使用现有均衡周期或管理接口推进。 [独立权威拆合操作](../../docs/architecture/sticky-cell-resize.md) · [自动均衡配置](../../docs/architecture/sticky-automatic-balance.md)

## 已部署多主机验收

为验收创建独立测试 World 和 Space，使用专用 mesh 凭据和新的存储命名空间。验收会创建负载实体、提交命令并保留测试状态。现有负载工具会使用目录返回的 Worker 地址创建实体，因此各直连地址需要同时可供 Worker 和验收机访问。测试期间保持配置、活动拓扑及节点代数稳定，测试网只开放 manifest 列出的 Worker 和各自的受控运维入口。

将资产系统或现场采集的物理主机 System UUID 与其直连 Worker 地址写入 manifest。保留可核对的资产记录引用。每台物理主机使用一个标识，容器 ID、进程 ID 和虚拟机的来宾 UUID 不能作为物理主机证据。工具核对 UUID 唯一性、端点解析地址及运行中的 Mesh 成员证据，独立硬件身份的证明来自运维记录。此路径要求每台主机有自己的直连地址，避免代理、负载均衡或转发把同一地址误当成多个 Worker。

```json
{
  "inventory_reference": "internal-physical-inventory-record",
  "workers": [
    {
      "node": "west",
      "endpoint": "https://west.test.example",
      "ops": "https://west.test.example:9443",
      "physical_host_id": "9a607e08-82c4-48ca-962f-5c0add75e256"
    },
    {
      "node": "east",
      "endpoint": "https://east.test.example",
      "ops": "https://east.test.example:9443",
      "physical_host_id": "6801f0b4-6380-410f-8713-e8750838108c"
    }
  ]
}
```

使用私有权限保存 mesh JSON，例如模式 `0600`。先离线检查输入。外部执行需要显式的 `--execute-remote` 及匹配配置的 `--test-world`。地址默认使用可信 CA 校验的 HTTPS。经过运维授权的私有网络可显式使用 `--allow-plaintext`。

```sh
tools/remote_acceptance.py --mesh /secure/mesh-test.json --manifest /secure/inventory.json

go build -trimpath -o /tmp/dwe-acceptance-bot ./cmd/bot
tools/remote_acceptance.py --mesh /secure/mesh-test.json --manifest /secure/inventory.json \
  --execute-remote --test-world isolated-validation --bot /tmp/dwe-acceptance-bot \
  --output /secure/mmo-run --scenario mmo --distribution cross --batch-aoi --parallelism 8 --duration 30s \
  --tick-sample-ms 250 --min-worker-tick-hz 18
```

MMO 默认串行发压，`--parallelism` 调整每个输入或观察阶段的并发度，实际配置写入报告。SLG 可使用 `--scenario slg --distribution zoom` 和新的输出目录与测试命名空间。结果目录包含每个 Worker 的 Prometheus 前后采样、bot 的操作报告、跨 Cell 移交见证和验收摘要。验收先核对每个入口的 Cell、拓扑、注册端点及 incarnation，再运行指定负载。见证记录同一实体的源节点、目标节点及 Epoch 递增，并从原入口查询迁移后的位置。结果目录不复制 mesh 配置。验收期间发生 Worker 更替或布局变更时，摘要标记失败。

需要同一边界两侧同时产生输入时，使用 `--scenario mmo --distribution cross-all --balanced-crossing`。同一共享边界的移动实体交替从两侧进入，报告须确认已启用该选项。

本流程使用空间跟随权威的固定布局。固定独立权威走显式移交流程。可同时传入 `--worldctl /tmp/dwe-worldctl` 和 `--store https://etcd1.test.example:2379,https://etcd2.test.example:2379,https://etcd3.test.example:2379`，在相同 World、Space 只读核验见证。核验使用精确的 `command:<id>`，保存提交前的源记录、提交后的目标记录及已应用回执。使用原生存储 mTLS 时，传入 `--store-ca-file`、`--store-cert-file` 和 `--store-key-file`。这些参数传给 `worldctl`。验收机的系统信任需包含被测 Worker 和运维入口的签发 CA。 [固定独立权威的显式移交](../../docs/protocols/authority-offload.md)

需要比较固定供给量时，同时设置 `--duration 30s --round-interval 500ms --max-bot-start-lag-ms 100`。Bot 轮次与 Worker Tick 独立。工具比较配置和实际报告的场景、随机种子、分布、规模、请求时长和操作计数。显式排期的缺发、中断、超时隙或超过启动滞后门槛都会失败。`bot-schedule.json` 保留预期和实发，原始 Bot 报告及已取得的迁移见证也保留。未配置排期时，报告用于记录当次实发量。

`--tick-sample-ms` 按指定间隔采集各 Worker 的运维端点，默认关闭。验收机上的 bot 记录正式负载的起止时间，只用整个采样请求落在该时段内的记录计算各 Worker 成功 Tick 频率。准备阶段和移交见证不计入频率。`--min-worker-tick-hz` 可设置验收门槛，每个 Worker 都需达到最低成功频率，并满足至少 80% 的窗口覆盖与窗口内采集无错误。门槛未通过时验收退出非零，保留 `worker-ticks.jsonl`、`worker-cadence.json`、前后 Prometheus 样本与已取得的迁移见证。运维采样沿用上述直连 HTTPS 及地址策略。

启用节拍采样时，各 Worker 的运维端点需提供 `dwe_world_worker_info`。验收将首尾指标和每次采样的 World、Space、Node、Cell、Incarnation 与预检成员逐项比较。不同进程的运维端口即使位于同一地址也会被拒绝。关闭节拍采样时可接受缺少身份行的旧版 Worker，报告记录实际核验到的成员。 [负载窗口与采集方法](../../docs/benchmark/methodology.md#测量-worker-tick-节拍)

单机可用 `--local-smoke` 代替 `--execute-remote` 验证部署与工具，所有入口必须为字面回环地址。输出标记为 `loopback_smoke`。该记录仅支持回环功能验收。目标规模性能、独立物理故障域及生产 RPO、RTO 仍需在实际部署中采集。

在仓库中核对离线与地址校验可以运行以下命令。

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tools -p 'remote_acceptance_test.py' -v
```


## Gateway 原会话故障恢复验收

使用独立测试 World、Space 和网关凭据。该场景需要一个当前活动 Worker、同 Cell 的已配置 standby、仍可用的 Gateway 和持久存储多数派。Gateway 需要通过其他入口到达接管后的 Cell。演练创建一个测试玩家及其输入回执，状态随测试命名空间保留。

先构建同一版本的 `gatewayd` 和 `worldctl`。将网关 JoinToken 写入权限为 `0600` 的文件。CLI 先认证检查 Gateway 的 World、Space，确认源和备用 Worker 在同一拓扑上注册为两个实例，再创建测试玩家。

```sh
go build -trimpath -o /tmp/dwe-worldctl ./cmd/worldctl
tools/gateway_recovery_acceptance.py --execute-remote \
  --test-world isolated-validation --mesh /secure/mesh-test.json \
  --join-token-file /secure/join-token --worldctl /tmp/dwe-worldctl \
  --gateway https://gateway.test.example \
  --source west --source-endpoint https://west.test.example \
  --successor spare-west --successor-endpoint https://spare.test.example \
  --store https://etcd1.test.example:2379,https://etcd2.test.example:2379,https://etcd3.test.example:2379 \
  --store-ca-file /secure/store-ca.pem \
  --store-cert-file /secure/receipt-reader.pem --store-key-file /secure/receipt-reader.key \
  --output /secure/gateway-fault-run --probe-ms 100 --recovery-timeout 30
```

验收机的系统信任需包含 Gateway 和 Worker API 证书的签发 CA。使用仅服务端认证的存储配置时，可省略存储客户端证书和私钥参数。

操作者等待输出目录出现 `armed.json`。将该文件的 `nonce` 值单行写入临时文件，再原子重命名为 `fault-request`。工具重新核对两个 Worker 实例、原权威、回执与 Gateway 会话，并写入 `fault-permit.json`。等待同一 nonce 的许可后，在获准的测试环境执行源 Worker 硬停。确认已执行后按相同方式写入 `fault-applied`。保持备用 Worker、Gateway 和存储多数派在线，等待工具结束后再启动源进程。所有故障动作由操作者执行。

`recovery.json` 记录接管前后权威及备用实例、已确认测试输入的回执保留量、旧输入重放，以及从许可到首个成功输入和有效位置帧的客户端恢复上界。该上界包含操作者延迟和探测间隔。`client-probes.jsonl` 保留单调时钟和测试玩家的帧序号、可靠流确认及位置。可加 `--max-recovery-ms` 设置验收上界，可用 `--local-smoke` 运行本机回环演练。 [恢复验收和日志](../../docs/benchmark/phase-9-operator-acceptance.md)

保留完整输出目录。版本 1 起，可在没有网络和部署凭据的机器上独立核对故障许可、原会话帧连续性、回执、旧输入重放与恢复时间。工具保留演练模式。物理故障域和实际硬停动作由现场记录举证。

```sh
python3 -B tools/verify_gateway_recovery.py /secure/gateway-fault-run
```

## 本机容器存储分区验收

以下命令在本地 Docker Unix daemon 创建一次性项目。提供新的输出目录。脚本逐端点检查 West 的存储连通性、两侧 Worker 的应用链路、健康多数派的写入，以及 West 失败请求和原 ID 重放的权威记录。

```sh
PYTHONDONTWRITEBYTECODE=1 python3 tools/compose_partition_smoke.py \
  --output /tmp/dwe-compose-partition-run
```

若拆桥后部分 etcd 地址仍可达，脚本在测试 West 容器内按精确地址阻断网络并重新探测。重连前移除这些临时路由。输出目录保留探测及结果，项目资源随验收清理。 [原生容器证据](../../docs/benchmark/phase-9-compose-partition-results.md)
