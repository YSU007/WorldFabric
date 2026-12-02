# 多主机 TLS 部署

在支持 `Type=exec` 的 Linux systemd 主机上，每台主机安装其角色对应的服务。从包含原生 TLS 参数的同一引擎版本取得 `worldd`、`gatewayd` 和 `worldctl`。etcd、etcdctl 和 etcdutl 使用相同版本，示例与本项目的 etcd 3.7.1 版本对应。Worker 直连 etcd JSON Gateway，Gateway 直连 Worker HTTPS。 [systemd 服务](https://www.freedesktop.org/software/systemd/man/latest/systemd.service.html) · [etcd 配置](https://etcd.io/docs/v3.7/op-guide/configuration/)

## 主机与网络

示例使用保留地址，安装前替换各机器的地址和 DNS 名称。保留服务端口或同步修改对应的环境文件、成员列表、入口列表和证书。每个 etcd 投票成员、活动 Worker 和备用 Worker 分别部署在对应的独立主机。存储使用各主机自己的持久磁盘。

| 角色 | 示例主机 | 示例 IPv4 | 环境文件 | systemd 单元 |
|---|---|---|---|---|
| 投票成员 A | `etcd-a.dwe.example` | `192.0.2.11` | [etcd-a.env](examples/etcd-a.env) | `dwe-etcd.service` |
| 投票成员 B | `etcd-b.dwe.example` | `192.0.2.12` | [etcd-b.env](examples/etcd-b.env) | `dwe-etcd.service` |
| 投票成员 C | `etcd-c.dwe.example` | `192.0.2.13` | [etcd-c.env](examples/etcd-c.env) | `dwe-etcd.service` |
| 西区 Worker | `west.dwe.example` | `192.0.2.21` | [west.env](examples/west.env) | `dwe-worldd.service` |
| 东区 Worker | `east.dwe.example` | `192.0.2.22` | [east.env](examples/east.env) | `dwe-worldd.service` |
| 西区备用 Worker | `spare-west.dwe.example` | `192.0.2.23` | [spare-west.env](examples/spare-west.env) | `dwe-worldd.service` |
| MMO Gateway | `gateway.dwe.example` | `192.0.2.31` | [gateway.env](examples/gateway.env) | `dwe-gatewayd.service` |

允许 etcd 主机之间访问 TCP 2380。只允许 Worker 和受信运维机访问 etcd 的 TCP 2379。Worker 的 TCP 8443 仅向其他 Worker、Gateway 和获准的验收机开放。客户端访问 Gateway 的 TCP 8443。Worker 与 Gateway 的 TCP 9443 提供 HTTPS 指标，通过主机防火墙仅允许监控和验收机访问。服务以各自的私有地址监听。

三个 etcd 环境文件使用相同的 `ETCD_INITIAL_CLUSTER` 及独立生成的同一个 `ETCD_INITIAL_CLUSTER_TOKEN`。三条成员地址应与各自公布的 Peer HTTPS 地址一致。首次部署使用全新的每机数据目录，后续重启保留目录及成员身份。新增、替换投票成员时使用 etcd 的成员变更流程。 [etcd 集群配置](https://etcd.io/docs/v3.7/op-guide/clustering/)

## 证书和凭据

| 文件位置 | 安装内容 |
|---|---|
| `/etc/dwe/etcd/tls/client-ca.crt` | etcd 客户端接口 CA |
| `/etc/dwe/etcd/tls/client-listener.{crt,key}` | 单个 etcd 客户端接口的证书和私钥，含 `serverAuth` 与 `clientAuth`，后者供内置 JSON Gateway 自连接 |
| `/etc/dwe/etcd/tls/peer-ca.crt` | etcd Peer 专用 CA |
| `/etc/dwe/etcd/tls/peer.{crt,key}` | 单个投票成员的 Peer 证书和私钥，含 `serverAuth` 与 `clientAuth` |
| `/etc/dwe/worker/tls/server.{crt,key}` | 当前 Worker 的 HTTPS 服务端证书和私钥，含 `serverAuth` |
| `/etc/dwe/worker/tls/mesh-ca.crt` | 签发各 Worker 服务端证书的 CA |
| `/etc/dwe/worker/tls/store-ca.crt` | etcd 客户端接口 CA，供 Worker 校验 etcd |
| `/etc/dwe/worker/tls/store-client.{crt,key}` | 当前 Worker 的 etcd 客户端证书和私钥，含 `clientAuth` |
| `/etc/dwe/gateway/tls/server.{crt,key}` | Gateway 的 HTTPS 服务端证书和私钥，含 `serverAuth` |
| `/etc/dwe/gateway/tls/mesh-ca.crt` | 签发各 Worker 服务端证书的 CA |

各服务端证书的 DNS SAN 对应客户端实际使用的 DNS 名称。若用 IP 访问，则证书需有该 IP SAN。etcd 客户端接口证书还需包含用于 JSON Gateway 自连接的监听 IP SAN。为每个 etcd Peer 加入其直接连接源地址的 IP SAN 和公布地址的 DNS SAN。Worker 和 Gateway 的服务端证书同时供各自的 HTTPS 指标端口使用。Peer CA、etcd 客户端接口 CA、Mesh 服务端 CA 与面向客户端的 Gateway 证书按用途管理，其私钥分别生成。此示例使用专用权威集群。受信的 etcd 客户端证书提供该集群的数据面访问权，签发和分发范围应与存储网络访问权限一致。 [etcd TLS 角色与 SAN](https://etcd.io/docs/v3.7/op-guide/security/)

在受控运维机创建一次私有部署文件，再将同一个 `mesh.json` 分发到该 World 的 Worker 和 Gateway。该配置激活固定的东西两区，启用西区备用配置，使用 3 秒成员租约。按测试计划选择独立的 World/Space。纯 SLG 部署按 [SLG Profile](../../../docs/architecture/slg-profile.md) 选择模拟配置，使用 etcd 和 Worker 单元。

~~~sh
assets=deployments/ha/multi-host
(
    set -eu
    umask 077
    mkdir ./dwe-secrets
    python3 - "$assets/examples/mesh.base.json" <<'PY'
import json
from pathlib import Path
import secrets
import sys

mesh = json.loads(Path(sys.argv[1]).read_text())
mesh["secret"] = secrets.token_urlsafe(32)
mesh["client_token"] = secrets.token_urlsafe(32)
root = Path("dwe-secrets")
with (root / "mesh.json").open("x") as handle:
    json.dump(mesh, handle, indent=2)
with (root / "join-token").open("x") as handle:
    handle.write(secrets.token_urlsafe(32) + "\n")
with (root / "cluster-token").open("x") as handle:
    handle.write(secrets.token_hex(24) + "\n")
PY
)
~~~

将 `cluster-token` 的单行内容填入三台 etcd 主机的 `ETCD_INITIAL_CLUSTER_TOKEN`。仅向 Gateway 分发 `join-token`，通过授权渠道向测试客户端提供同一令牌。示例环境文件仅包含地址、路径及启动参数。

## 每机安装与启动

从同一个引擎提交为目标 Linux 架构构建二进制。以下命令在仓库根目录构建 arm64 产物，amd64 主机使用 `GOARCH=amd64`。

~~~sh
install -d ./dwe-release-linux
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -o ./dwe-release-linux/ \
    ./cmd/worldd ./cmd/gatewayd ./cmd/worldctl ./cmd/bot
~~~

把该角色的二进制安装到 `/usr/local/bin`。在各目标机从本目录安装进程账户配置，再按该机角色安装以下相应的单元和配置。运行这些命令需要已获授权的主机访问。

~~~sh
install -d -m 0755 /etc/sysusers.d
install -m 0644 units/dwe.conf /etc/sysusers.d/dwe.conf
systemd-sysusers /etc/sysusers.d/dwe.conf
~~~

| 本机角色 | 单元与目标目录 | 所用环境文件 |
|---|---|---|
| etcd | `units/dwe-etcd.service` 安装到 `/etc/systemd/system/`，配置在 `/etc/dwe/etcd`，进程用户为 `dwe-etcd` | 对应成员的样本改名为 `etcd.env` |
| Worker 或 standby | `units/dwe-worldd.service` 安装到 `/etc/systemd/system/`，配置在 `/etc/dwe/worker`，进程用户为 `dwe-worker` | 对应 Worker 的样本改名为 `worker.env` |
| Gateway | `units/dwe-gatewayd.service` 安装到 `/etc/systemd/system/`，配置在 `/etc/dwe/gateway`，进程用户为 `dwe-gateway` | 样本 `gateway.env` |

将 `/etc/dwe` 设为 `root:root 0755`，环境文件设为 `root:root 0600`。角色目录和 `tls` 子目录为 `root:角色组 0750`，各自的 `mesh.json`、`join-token`、CA、证书与私钥为 `root:角色组 0640`。运行服务的账户只能读其本机角色配置和证书。systemd 为 etcd 建立 `/var/lib/dwe-etcd`，所有权为 `dwe-etcd:dwe-etcd`，权限为 `0700`。将持久存储挂载到该目录，数据和 WAL 以默认目录结构一起保存。 [systemd 目录与凭据权限](https://www.freedesktop.org/software/systemd/man/latest/systemd.exec.html)

西区 Worker 的安装示例从本目录运行。先把 `./dwe-secrets/mesh.json` 和该主机的证书放入受控安装目录，地址调整后的 `examples/west.env` 用于本机。

~~~sh
install -d -o root -g root -m 0755 /etc/dwe
install -d -o root -g dwe-worker -m 0750 /etc/dwe/worker /etc/dwe/worker/tls
install -o root -g root -m 0644 units/dwe-worldd.service /etc/systemd/system/dwe-worldd.service
install -o root -g root -m 0600 examples/west.env /etc/dwe/worker/worker.env
install -o root -g dwe-worker -m 0640 ./dwe-secrets/mesh.json /etc/dwe/worker/mesh.json
for file in server.crt server.key mesh-ca.crt store-ca.crt store-client.crt store-client.key
do
    install -o root -g dwe-worker -m 0640 "./private-worker-tls/$file" /etc/dwe/worker/tls/
done
~~~

使用 `systemd-analyze verify /etc/systemd/system/<本机单元>` 核对单元，随后执行 `systemctl daemon-reload`，通过 `systemctl enable --now <本机单元>` 启动对应角色。先启动三个 etcd，再在运维机确认成员与多数派健康，随后启动两个活动 Worker，最后启动 Gateway。可在 Gateway 故障恢复演练前启动西区备用 Worker。分别用以下验收验证运行状态。 [systemd 服务核验](https://www.freedesktop.org/software/systemd/man/latest/systemd-analyze.html)

## 运行验收

在授权验收机使用单独颁发的 etcd 客户端证书，以实际域名及受信 CA 访问。示例以已在验收机准备好证书的 `/secure/dwe-audit` 为准。

~~~sh
stores=https://etcd-a.dwe.example:2379,https://etcd-b.dwe.example:2379,https://etcd-c.dwe.example:2379
audit=/secure/dwe-audit
etcdctl --endpoints="$stores" --cacert="$audit/store-ca.crt" \
    --cert="$audit/store-client.crt" --key="$audit/store-client.key" member list -w table
etcdctl --endpoints="$stores" --cacert="$audit/store-ca.crt" \
    --cert="$audit/store-client.crt" --key="$audit/store-client.key" endpoint health
curl --fail --cacert "$audit/mesh-ca.crt" https://west.dwe.example:8443/readyz
curl --fail --cacert "$audit/mesh-ca.crt" https://east.dwe.example:8443/readyz
curl --fail --cacert "$audit/mesh-ca.crt" https://west.dwe.example:9443/metrics
curl --fail --cacert "$audit/gateway-ca.crt" https://gateway.dwe.example:8443/healthz
~~~

稳定多机负载使用所有活动 Worker 的独立物理主机资产清单。该验收阶段只启动活动成员。后续在同一个隔离测试世界启动备用 Worker，使用 Gateway 演练验证原会话与回执连续性。验收机上的 Worker 流量工具使用受信的 Mesh CA。私有读取凭据与原始结果目录按运维权限管理。 [稳定多机验收](../README.md#已部署多主机验收) · [Gateway 故障恢复](../README.md#gateway-原会话故障恢复验收)

运维机可使用 `worldctl` 的存储 TLS 选项复核验收中的已确认命令。将示例实体和操作 ID 替换为当次验收取得的值。

~~~sh
worldctl inspect-operations -world isolated-multihost -space overworld \
    -entity "$entity" -operation "command:$operation" -store "$stores" \
    -store-ca-file "$audit/store-ca.crt" -store-cert-file "$audit/store-client.crt" \
    -store-key-file "$audit/store-client.key"
~~~

灾难恢复使用经校验的快照和新的成员目录，恢复后按实际身份及回执对账。快照读取使用该站点的 etcd 客户端 CA 和备份客户端证书。环境变量里的值是受控文件路径。

~~~sh
ETCDCTL_CACERT="$audit/store-ca.crt" \
ETCDCTL_CERT="$audit/store-client.crt" \
ETCDCTL_KEY="$audit/store-client.key" \
tools/checkpoint.sh save https://etcd-a.dwe.example:2379 "$new_checkpoint_dir"
~~~

保持旧写入者隔离，安装恢复目录时核对 etcd 服务账户的所有权。让恢复后的不同成员使用相同快照和新的初始集群 token，证书须覆盖恢复后的监听与发布身份。Worker 启动前，使用恢复侧的 CA 与客户端凭据核对多数派、业务回执和实体 ID 高水位。 [快照及回执恢复](../README.md#离线恢复)

## 本机 TLS 演练

从仓库根目录在本地 Docker Linux amd64 或 arm64 执行。宿主需安装 Go、Python 3.11 或更高版本，以及支持 `req -addext` 的 OpenSSL。脚本展开本页服务单元的 `ExecStart` 和配置样例，在同一宿主的独立 Linux 网络命名空间运行进程，通过容器 DNS 验证独立地址上的 TLS。容器仅加入自动创建的内部网桥，故障动作仅作用于本次创建的两个容器，证据输出目录保留供离线核验。 [本机实测](../../../docs/benchmark/phase-9-tls-distinct-network-results.md)

~~~sh
scratch=$(mktemp -d)
mkdir "$scratch/bin"
python_image=$(PYTHONPATH=tools python3 -B -c 'from wal_media_experiment import PYTHON; print(PYTHON)')
etcd_image=$(PYTHONPATH=tools python3 -B -c 'from wal_media_experiment import ETCD; print(ETCD)')
docker pull "$python_image"
(
    set -eu
    container=$(docker create "$etcd_image")
    trap 'docker rm "$container" >/dev/null' EXIT
    for tool in etcd etcdctl etcdutl; do
        docker cp "$container:/usr/local/bin/$tool" "$scratch/bin/$tool"
    done
)
python3 -B tools/multihost_tls_smoke.py --etcd-bin-dir "$scratch/bin" --output "$scratch/evidence"
python3 -B tools/verify_gateway_recovery.py "$scratch/evidence/gateway-fault"
python3 -B tools/multihost_tls_checkpoint.py --etcd-bin-dir "$scratch/bin" --output "$scratch/restore-evidence"
~~~

恢复脚本在两个内部网桥上启动隔离的源与恢复环境。它调用实际 `checkpoint.sh`，经 mTLS 备份，停掉旧进程，在禁用网络的容器内为恢复成员准备数据，用恢复侧的证书和地址启动新多数派。恢复侧先审计切点，再启动 Worker，核对保留实体并验证新命令。 [本机恢复实测](../../../docs/benchmark/phase-9-tls-checkpoint-results.md)

从干净的 Git 检出运行带载版本，使 Bot 报告能绑定到构建提交。它扩展测试地图，使用 `-balanced-crossing` 让共享边界的移动实体从两侧同时出发。Bot 按固定时隙经两个 Worker HTTPS 入口施加 MMO 负载，确认源 Worker 仍有活动实体后执行同 Cell 备用接管。

~~~sh
python3 -B tools/multihost_tls_loaded.py --mode pilot --etcd-bin-dir "$scratch/bin" --output "$scratch/loaded-pilot"
python3 -B tools/multihost_tls_loaded.py --mode scale --etcd-bin-dir "$scratch/bin" --output "$scratch/loaded-scale"
python3 -B tools/verify_multihost_tls_loaded.py "$scratch/loaded-scale"
~~~

离线复核将 Gateway 故障时序与 Bot 的正式负载窗口对齐，检查活动 Worker 的原始 HTTPS 指标和前后多数派成员身份。记录每档的实际供给、全窗口应用错误和故障前后成功输入的可证明下界。 [带载实测](../../../docs/benchmark/phase-9-tls-loaded-results.md)

## 任一故障域退出后的入口与权威布局

将表中的三个组部署在彼此独立的物理故障域，每组一个 etcd 投票成员和一个可独立接入的 Gateway。每个 Cell 的活动 Worker 与备用 Worker 放在不同组。所有 Worker 使用同一世界的三成员权威端点及相同初始布局。

| 故障域 | 投票成员 | 活动 Worker | 备用 Worker | 客户端入口 |
|---|---|---|---|---|
| A | etcd-a | west | spare-east | gateway-a |
| B | etcd-b | middle | spare-west | gateway-b |
| C | etcd-c | east | spare-middle | gateway-c |

### 生成并部署三故障域配置

在仓库根目录生成私有配置。替换下列示例地址为三台授权 Linux 主机的实际监听 IPv4，设置可在验收网解析的 DNS 后缀，并使用独立测试 World。生成器检查地址互异。物理故障域和存储独立性由部署方核对。

~~~sh
python3 -B deployments/ha/multi-host/prepare_domains.py \
    --addresses 192.0.2.11 192.0.2.12 192.0.2.13 \
    --dns-suffix dwe.example --world host-loss-acceptance \
    --output ./dwe-three-domain
~~~

在私有 DNS 为表中每个角色设置 `角色名.dwe.example`，同一组的四条记录指向该主机的 IPv4。`topology.json` 记载全部端点、监听地址和 World/Space。每个主机上的 etcd 客户端与 Raft 端口分别为 2379、2380，活动 Worker 的 API 与指标分别为 8443、9443，备用 Worker 为 8444、9444，Gateway 为 8445、9445。按前文限制对应服务的访问范围，客户端连接三个 Gateway 的 8445 入口。

在每台主机安装前文的 Linux 二进制和进程账户。将本机组的 `a/etc/dwe`、`b/etc/dwe` 或 `c/etc/dwe` 中的对应目录安装到本机 `/etc/dwe`。生成器已写入共用 Mesh 配置和私有令牌。TLS 目录由运维填入证书，证书与 CA 按前文签发。两个 Worker 实例分别使用 `/etc/dwe/worker/<NodeID>/tls`。etcd 的监听及 Peer 证书加入对应主机 IPv4 SAN 和 voter DNS SAN，Worker 和 Gateway 证书加入对应服务 DNS SAN。实际安装的目录与文件权限沿用前文的角色组设置。Worker 实例目录同为 `dwe-worker` 组，`/etc/dwe/worker` 设为 `root:dwe-worker 0750`。

在各主机安装 `units/dwe-etcd.service`、`units/dwe-gatewayd.service` 和 `units/dwe-worldd@.service` 到 `/etc/systemd/system/`。Worker 实例名称使用本机的两个 NodeID。下例为 A 组。三个 etcd 均启动后，在验收机确认多数派健康，再启动各组的 Worker 和 Gateway。

~~~sh
systemd-analyze verify dwe-etcd.service dwe-gatewayd.service dwe-worldd@west.service dwe-worldd@spare-east.service
systemctl daemon-reload
systemctl enable --now dwe-etcd.service
# 在三个原投票端均健康后执行。
systemctl enable --now dwe-worldd@west.service dwe-worldd@spare-east.service
systemctl enable --now dwe-gatewayd.service
~~~

生成的 `assignments` 覆盖 west、middle、east 三个 Cell，`standby` 将它们关联到对应备用 Worker。每个 Gateway 配置三个活动 Worker 作为发现端点。客户端持有独立入口地址，失效入口的进程内会话需在存活入口重新建立。服务前的负载均衡或地址选择也需保有可达路径。

逐个故障域在独立运行中验收。故障前经计划下线入口保留已确认回执。故障后通过两个存活入口各建会话，经接管 Cell 提交写入。两个未换主的 Cell 同样提交新写入。所有会话由两个原存活投票端读取精确回执，并核对实际结算的原权威或备用权威。对照失效前已确认的回执，另记存活入口原会话的观测恢复上界。生成配置已在同一宿主的三个 Docker 网络命名空间中通过逐组硬停。物理隔离和链路故障使用实际部署设施复验。 [生成配置演练](../../../docs/benchmark/phase-9-three-domain-deployment.md)

### 执行端到端故障验收

从三个被测故障域之外的验收机，对独立测试 World 执行 `host_loss_acceptance.py`。每轮从完整拓扑和全员就绪状态开始。将该组 etcd 成员设为本轮 Leader。工具在采集基线和发出故障许可时核对其身份。以下以 A 组为例。`http-ca.pem` 包含 Worker 与 Gateway 的信任根，单独的存储 CA 和客户端证书用于 etcd。导出的拓扑、Mesh 和 join token 由验收机保管，权限为 `0600`。准备和验收机操作系统及架构一致的 `worldctl`。

~~~sh
bundle=./dwe-three-domain
audit=/secure/dwe-audit
python3 -B tools/host_loss_acceptance.py \
    --topology "$bundle/topology.json" --mesh "$bundle/a/etc/dwe/gateway/mesh.json" \
    --test-world host-loss-acceptance --join-token-file "$bundle/a/etc/dwe/gateway/join-token" \
    --http-ca-file "$audit/http-ca.pem" --store-ca-file "$audit/store-ca.crt" \
    --store-cert-file "$audit/store-client.crt" --store-key-file "$audit/store-client.key" \
    --worldctl ./worldctl --failed-domain a --output ./host-loss-a
~~~

操作者等待 `host-loss-a/gateway-fault/armed.json`。取其中的 `nonce` 单行写入临时文件，再原子重命名为同目录的 `fault-request`。工具复核原成员与 Leader、原权威和已建立的会话。两个预计存活的 Gateway 分别通过将接管的 Cell 写入，并各验证计划内一个未换主 Cell 的写入。每条路径使用独立会话，从三个原投票成员分别读取两条回执并确认由原权威结算。所有路径通过后才写入同 nonce 的 `fault-permit.json`。

收到许可后，操作者通过授权设施对目标组实施真正的整机隔离，并将同 nonce 单行写入 `fault-applied`，同时留存独立的设施事件记录。保持失效组离线直至工具成功或报错结束。工具只执行探测和隔离世界的测试写入，故障动作由操作者执行。

故障许可前，工具直接检查计划下线主机的两个 Worker。收到 `fault-applied` 后，在采集首个恢复帧和写入前，并行检查该主机的原 IP 上的两个 Worker、Gateway 和 etcd 客户端端口均不可达。只要任一端口仍接受连接，本轮就失败。上界从许可起算，包含连通性验证和客户端采样时间。新写入前后再次检查下线主机的两个 Worker 和 Gateway。

成功结果写入 `host-loss.json`，同目录保留完整的投票基线、许可前和两次故障后观测，以及 `gateway-fault/` 下的客户端时间与回执。工具从每个存活投票成员读回失效入口的原确认回执和三个 Cell 的新回执。新版离线复核从客户端原始探针核对许可前写入的窗口，以及故障前后共同的 Gateway 和 Cell 路径。可使用 `--max-recovery-ms` 检查项目指定的客户端恢复上界。`physical_host_verification` 记录为 `not_observed`。独立设施记录与应用结果一同归档。分别选择 `b`、`c` 并使用新目录复验。

整机演练由现场人员或独立于目标主机的设施通路恢复供电或链路。在启动下一轮前，对三个原投票端重新采集线性一致健康、集群身份及成员表。按故障报告的会话与命令标识逐端运行 `worldctl inspect-receipts`，保存各端读到的停机期间新回执，复核回执与停机时捕获的结果一致。每轮使用独立测试 World 和故障许可。 [投票端核验](#记录故障前后的投票成员)

采集结束后，在离线机器上复核每轮产物。保留生成时的拓扑和 Mesh。复核只读取 Mesh 中的 `world`、`space`、`assignments` 和 `standby`，可提供仅包含这四个字段的副本。输出包含原始产物的 SHA-256、经核对的原投票成员、可写 Cell 和会话恢复上界。

~~~sh
python3 -B tools/verify_host_loss_acceptance.py ./host-loss-a \
    --topology "$bundle/topology.json" --mesh "$bundle/a/etc/dwe/gateway/mesh.json" \
    > ./host-loss-a-verified.json
~~~

将 `host-loss-a-verified.json` 与原始目录、拓扑、Mesh 的最小副本及独立的设施时间记录一起保留。对 B、C 使用各自的采集目录。离线结果同样将 `physical_host_verification` 记录为 `not_observed`，实际整机隔离由设施记录证明。 [原始演练离线复核](../../../docs/benchmark/phase-9-operator-host-loss.md#现场产物离线复核)

使用以下命令汇总三个回合。每轮传入采集当时的拓扑和 Mesh。汇总器重新读取原始证据，要求每域各有一次通过的故障、故障许可互异，并核对各轮的角色端点、IPv4 与 Cell 布局一致。

~~~sh
python3 -B tools/verify_host_loss_matrix.py \
    --round ./host-loss-a ./run-a/topology.json ./run-a/mesh.json \
    --round ./host-loss-b ./run-b/topology.json ./run-b/mesh.json \
    --round ./host-loss-c ./run-c/topology.json ./run-c/mesh.json \
    > ./host-loss-matrix.json
~~~

如需把独立设施证据与应用结果一并复核，可追加 `--facility ./facility ./allowed_signers facility-audit`。由设施方依据电源控制器、管理平面或物理链路隔离记录填写 `facility/facility.json`，用其审计密钥执行 `ssh-keygen -Y sign -f "$facility_key" -n dwe-host-loss-v1 ./facility/facility.json`。在验收机预先信任该设施方的公钥，把 `facility-audit 公钥` 写入 OpenSSH 的 `allowed_signers` 文件。

设施 JSON 的 `version` 为 1。`hosts` 和 `rounds` 都以 `a`、`b`、`c` 为键。每个主机条目包含 `asset_id`、`failure_domain`、`ipv4`，资产和故障域须各自唯一。每轮包含以下字段。

| 字段 | 设施记录 |
|---|---|
| `event_id`、`asset_id` | 原始设施事件标识与失效主机资产标识 |
| `action` | `power_off` 或 `all_external_links_disconnected` |
| `isolated_at`、`restored_at` | UTC ISO 8601 时间，故障持续到应用验收结束 |
| `permit_sha256` | 本轮 `gateway-fault/fault-permit.json` 的 SHA-256 |
| `record_sha256` | 同目录原始设施记录 `a.log`、`b.log` 或 `c.log` 的 SHA-256 |

验收机和设施时间应使用同一 UTC 时间源。各轮隔离时段须互不重叠。故障许可在最后一次健康观察后记录 `permit_recorded_at`，恢复耗时继续使用同份许可中的应用侧单调时钟。汇总器核对许可时间在上线检查之后、首个端口不可达观察之前。设施记录的隔离时间须位于许可时间至首个端口不可达观察之间，恢复时间须晚于或等于本轮写入验收的结束时间。

缺少许可 UTC 时间的历史产物仍可做端点故障汇总。使用设施签名验收需采集带 UTC 时间的新许可。签名通过且清单绑定三轮原始证据时，结果标为 `attested_by_configured_facility_signer`。该状态的物理证据来自受信设施方对资产独立性、动作及时间的核对。

### 记录故障前后的投票成员

从目标故障域之外的验收机执行。将 `a`、`b`、`c` 设置为各投票成员实际公布的 HTTPS 客户端地址。下例选 A 即 `failed=$a`，B 和 C 的轮次使用各自的新证据目录并重新采集故障前基线。见证过程保留三成员配置，等待原存活成员完成选主。

~~~sh
umask 077
evidence=$(mktemp -d)
a=https://etcd-a.dwe.example:2379
b=https://etcd-b.dwe.example:2379
c=https://etcd-c.dwe.example:2379
audit=/secure/dwe-audit
failed=$a

collect_quorum() {
    python3 -B tools/etcd_quorum_audit.py --store "$a" "$b" "$c" \
        --ca "$audit/store-ca.crt" --cert "$audit/store-client.crt" \
        --key "$audit/store-client.key" "$@"
}

collect_quorum > "$evidence/before.json"
# 记录故障时间及现场观测。在授权故障域断开后，执行下一条命令。
collect_quorum --failed "$failed" --before "$evidence/before.json" > "$evidence/after.json"
# 由设施通路恢复目标主机后，重新采集整个原集群。
collect_quorum > "$evidence/restored.json"
~~~

工具逐个使用 mTLS 读取存活端点的线性一致健康、端点状态和完整成员列表。故障阶段核对原集群及完整投票成员表保持一致，核对 Leader 仍在原存活成员中，并在采集前后各测试一次故障端点的原 TCP 地址。成员表要求每个投票成员公布一个客户端地址和一个 Raft 地址。Leader 选举期间若命令失败，记录失败并在收敛后重试，保留故障时间及恢复观测。输出的 `physical_host_verification` 为 `not_observed`。整机验收另存物理隔离的现场证据、Gateway 会话与新写入证据、两个原投票端的精确业务回执。 [本机演练](../../../docs/benchmark/phase-9-etcd-quorum-audit.md)
