# 容器整组下线验收

使用三组容器模拟主机故障域。每组由一个 etcd 投票成员、一个活动 Worker 和其他 Cell 的备用 Worker 组成。Gateway 和验收进程位于故障组之外。每组使用独立容器网络命名空间，各投票成员使用独立临时数据目录。测试网络为同一个宿主内的私有 Docker 网桥。

| 组 | 投票成员 | 活动 Worker | 另一 Cell 的备用 Worker |
|---|---|---|---|
| A | etcd-a | west | spare-east |
| B | etcd-b | middle | spare-west |
| C | etcd-c | east | spare-middle |

每次使用新的集群、世界和证书。将待故障组的投票成员置为 Leader，在该组活动 Cell 内建立 Gateway 会话和持久命令回执。用一次 Docker 操作向整组发送 `SIGKILL`，核对容器身份和退出状态。存活的 Gateway 会话继续提交新命令并接收位置帧。持久回执确认备用 Worker 取得新权威，重放故障前输入保持原状态不变。

在原集群中通过每个存活投票成员单独提交新值，再通过两个成员逐一线性一致读取两个值。证据保存实际端点身份、返回值和修订。本流程覆盖有存活入口的应用层主机故障。真实宿主机断电、物理链路及入口故障需在目标部署分别验收。

准备与 Docker 内部 Linux 架构对应的项目固定版 etcd 和 etcdctl。使用新的私有证据目录执行。

```sh
python3 -B tools/container_host_loss.py \
  --etcd-bin-dir "$etcd_bin_dir" --output "$evidence"

for group in a b c; do
  python3 -B tools/verify_gateway_recovery.py "$evidence/$group/gateway-fault"
done
```

入口在验收中保持运行。复核报告中的恢复上界从故障许可开始计量，包含故障动作及探测间隔。 [部署及取件说明](../../deployments/ha/multi-host/README.md) · [验收入口](../../tools/container_host_loss.py)

## Gateway 与故障组一起下线

启用每组一个 Gateway 的模式时，各入口具有独立容器、侦听地址和 DNS 证书身份，沿用测试世界的加入凭据。每轮先分别在待下线入口和选定的存活入口建立会话。待下线入口确认输入后，从三个投票端点核对持久回执。故障动作同时停止该组 Gateway、etcd Leader、活动 Worker 和错位备用 Worker。选定的存活入口继续原会话，故障组入口的 HTTPS 连接无法建立。

接管完成后，通过两个存活 Gateway 分别建立新会话并向接管 Cell 提交输入。验收经每个存活投票端点独立核对精确回执键、集群身份、权威节点和修订，并复查失效入口故障前的输入回执。报告分别记录两个入口的原会话和故障后的新会话。该试验的故障域由单宿主的私有 Docker 网桥模拟，停机 Gateway 上的会话没有参与接续。物理整机下线和客户端入口切换需在目标环境验证。

```sh
python3 -B tools/container_host_loss.py --gateway-per-group \
  --etcd-bin-dir "$etcd_bin_dir" --output "$evidence"

for group in a b c; do
  python3 -B tools/verify_gateway_recovery.py "$evidence/$group/gateway-fault"
done
```

## 本机实测

本机 OrbStack 的 Docker Linux arm64 环境在干净的 `de45d37` 上完成三组验收。每组故障前均确认待停投票成员是原集群 Leader，故障后从原集群的存活成员观察到新 Leader。三组分别使用不同集群身份。

| 故障组 | Cell 权威接管 | 原 Gateway 会话恢复上界 | 已确认回执保留 | 存活投票端点写入 |
|---|---|---:|---:|---:|
| A | west → spare-west | 8.414783431 s | 2/2 | 2/2 |
| B | middle → spare-middle | 9.366747170 s | 2/2 | 2/2 |
| C | east → spare-east | 7.113609704 s | 2/2 | 2/2 |

每例均确认故障组角色以 `SIGKILL` 退出，其他角色实例未换代。备用 Worker 在增加一个 Epoch 后确认新输入，旧输入重放未改变状态和回执。原始客户端探测与 Gateway 离线核验结果一致，逐成员读取的键和值修订与写入确认一致。上述计数及恢复时间已用两种方式验证。 [实测证据及原始记录摘要](phase-9-container-host-loss.json)

## 主线组合复测

使用 `cc14c9c` 复测三个逻辑故障组。构建包含观察分页预编码和持久 Chunk 模拟所有权。每轮的 Gateway 保持运行，故障组配置及核验条件沿用上文。

| 故障组 | 接管 | 原会话恢复观测上界 | 回执保留 | 存活投票端点写入 |
|---|---|---:|---:|---:|
| A | west → spare-west | 8.427355209 s | 2/2 | 2/2 |
| B | middle → spare-middle | 7.201753133 s | 2/2 | 2/2 |
| C | east → spare-east | 7.056658691 s | 2/2 | 2/2 |

三轮的原集群均形成新多数派，各存活投票成员独立确认新写入并线性一致读回。备份 Worker 接管后，重放故障前输入保持原回执。独立离线核验与探测原始时间戳复算相符，已用两种方式验证。测试容器和内部网络均完成清理。物理主机、Gateway 入口和机间网络在目标部署分别验收。 [复测结果及原始证据摘要](phase-9-container-host-loss.json)

### 入口随故障组下线实测

`5df9574` 在同一台 Mac 的 Linux 容器中为三个逻辑故障组各启动一个独立 TLS Gateway。各轮使用不同世界和三投票存储集群。通过即将下线的入口取得两条已确认输入，故障操作同时停掉该入口、Leader 和组内两个 Worker。每轮经两个存活入口分别新建会话，并向接管的 Cell 各写入两条输入。

| 故障组 | 存活入口原会话恢复上界 | 失效入口回执保留 | 每个存活投票端独立查证的新会话回执 |
|---|---:|---:|---:|
| A | 6.452373914 s | 2/2 | 4/4 |
| B | 6.893806381 s | 2/2 | 4/4 |
| C | 6.939312040 s | 2/2 | 4/4 |

各轮经两个存活投票端独立提交了两笔新值。存活入口原会话的故障前回执均保留。恢复上界以故障许可为起点，取原存活会话的第一个成功新输入和可见帧中较晚的观测。回执、上下界时刻和停机容器通过在线及离线记录核对，数据已用两种方式验证。全部隔离容器和网桥已清理。 [原始结果摘要与独立核验](phase-9-container-ingress-loss.json)

### 回执读取成员身份复测

干净构建 `a76e87f` 在 Docker Linux arm64 复测三个入口故障组。
`worldctl inspect-receipts` 从同一笔线性一致事务返回 `member_id` 和精确回执。
执行时和离线校验分别将该身份与原集群的投票成员匹配。
独立的原生 etcd 测试逐个指定 Leader 和两个 Follower，并读取真实写入的紧凑运动回执。

| 组 | 存活入口原会话恢复上界 | 故障入口回执保留 | 每个存活成员查到的新会话回执 | 经两个存活成员提交的新值 |
|---|---:|---:|---:|---:|
| A | 6.602287015 s | 2/2 | 4/4 | 2/2 |
| B | 6.839962456 s | 2/2 | 4/4 | 2/2 |
| C | 7.258604425 s | 2/2 | 4/4 | 2/2 |

三组均通过严格离线校验并清理隔离资源。恢复时间由探测记录单独复算，
回执数由原始选择键去重后核对，已用两种方式验证。历史档案可继续使用默认校验。
CI 容器入口将故障组内的 Gateway 与其余角色一并停止，并启用严格校验。
实验使用同一物理宿主的私有网桥，整机停机指标待现场采集。 [复测结果及原始摘要](phase-9-container-receipt-members.json)

```sh
python3 -B tools/container_host_loss.py --gateway-per-group \
  --etcd-bin-dir "$etcd_bin_dir" --output "$evidence"
python3 -B tools/verify_container_host_loss.py "$evidence" --require-receipt-member-id
```
