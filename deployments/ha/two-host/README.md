# Mac 和 Windows 双主机容器验收

在可相互访问的两台物理机上分别运行 Linux 容器。Mac 部署西区 Worker、东区备用 Worker、Gateway 和两个 etcd 投票成员。Windows 部署东区 Worker 和一个 etcd 投票成员。Windows 可使用 Docker Desktop 的 WSL 2 后端，从 WSL Linux 文件系统运行下面的命令。宿主与容器需要能通过公布的局域网地址访问双方的映射端口。

| 主机 | 端口 | 服务 |
|---|---|---|
| Mac | 12379、12380、12479、12480 | 两个 etcd 客户端和 Peer 入口 |
| Mac | 18443、19443、18444、19444 | 西区和东区备用 Worker 的业务及指标 |
| Mac | 18445 | Gateway |
| Windows | 12379、12380、18443、19443 | etcd 客户端、Peer 和东区 Worker 的业务及指标 |

测试端口绑定各自的私有 IPv4 地址。Peer 端口供对端主机访问，客户端端口供 Worker 和受信验收端访问。etcd 继续校验独立 Peer CA、成员证书身份和服务端地址。独立 Peer 客户端证书用于 Docker 端口转发后的路由。各投票成员在主机上使用独立数据目录，目录同时保存后端数据和 WAL。 [etcd TLS](https://etcd.io/docs/v3.7/op-guide/security/) · [Windows WSL 网络](https://learn.microsoft.com/windows/wsl/networking)

## 生成并分发测试部署

在 Mac 的仓库根目录，使用 Python 3 和支持 `-addext` 的 OpenSSL。将两个示例地址替换为从两机容器可达的实际地址。生成的数据和短期凭据存放在仓库外的私有目录。

```sh
dwe_bundle="$(mktemp -d -t dwe-two-host)/run"
dwe_image="dwe-mesh:$(git rev-parse --short HEAD)"
python3 -B deployments/ha/two-host/prepare.py \
  --mac-ip 192.168.10.10 --windows-ip 192.168.10.20 \
  --image "$dwe_image" --output "$dwe_bundle"

docker build -f deployments/mesh/Dockerfile -t "$dwe_image" .
```

通过受控传输渠道把生成的 `windows/` 目录复制到 Windows 的 WSL Linux 文件系统。在 Windows 上用同一 Git 提交运行相同的 `docker build` 命令。镜像使用本机 Linux 架构。同样可以将独立构建的对应架构镜像通过 `docker save` 和 `docker load` 导入。Mac 的 `mac/` 和验收方的 `audit/` 包含各自的凭据。Windows 部署只使用 `windows/`。保留目录所有者和私有权限。生成的叶证书有效期为一天，过期后为新的验收重新生成部署。

在两台主机各自进入收到的部署目录，从其文件所有者账户运行 Compose。

```sh
export DWE_UID="$(id -u)" DWE_GID="$(id -g)"
docker compose -f compose.json config --quiet
```

先在两端启动各自的 etcd 成员。

```sh
# Mac
docker compose -f compose.json up -d etcd-a etcd-b

# Windows
docker compose -f compose.json up -d etcd-c
```

在验收端，用与部署一致的 `etcdctl` 确认多数派已就绪，再启动 Worker。

```sh
dwe_stores="$(python3 -c 'import json,sys; print(",".join(json.load(open(sys.argv[1]))["stores"]))' "$dwe_bundle/audit/endpoints.json")"
etcdctl --endpoints="$dwe_stores" --cacert="$dwe_bundle/audit/store-ca.pem" \
  --cert="$dwe_bundle/audit/store-client.pem" --key="$dwe_bundle/audit/store-client.key" endpoint health
```

```sh
# Mac
docker compose -f compose.json up -d west gateway

# Windows
docker compose -f compose.json up -d east
```

## 真实跨机与接管验收

使用生成的 `audit/mesh.json` 和 `audit/endpoints.json`。收集 Mac 和 Windows 物理主机的真实 System UUID，并分别把 `west` 与 `east` 的 HTTPS 地址写入物理资产清单。运行[已部署多主机验收](../README.md#已部署多主机验收)，核对跨机观察、实体移交、Epoch 围栏及持久回执。HTTP 信任根是 `audit/http-ca.pem`。验收端的 Linux Bot 和 Python 可通过 `SSL_CERT_FILE` 使用该文件；原生客户端也可使用本机系统信任。向 `worldctl` 传递 `audit/store-ca.pem`、`audit/store-client.pem` 和 `audit/store-client.key`。

跨机验收结束后在 Mac 启动 `spare-east`，按 [Gateway 原会话故障恢复验收](../README.md#gateway-原会话故障恢复验收) 配置 `east` 为源、`spare-east` 为备用。按工具生成的故障许可，在 Windows 的测试部署目录执行 `docker compose -f compose.json kill -s SIGKILL east etcd-c`，核对 Gateway 会话恢复、已确认回执及 Mac 上的多数派。记录实际停止的容器和源进程状态。获得授权关闭 Windows 物理机后，可在相同角色布局下记录真实整机中断及恢复时间。对于紧凑运动页，使用 `--placement compact` 另建一个独立部署，执行同 Cell 接管验收。默认布局提供按位置自动移交的跨主机见证。使用 `--placement coupled --tune-coupled` 复现通过严格双机节拍验证的配置。该选项启用范围工作索引、带修订证明的读取、移交批次、目标提交和速度确认复用。 [实测](../../../docs/benchmark/phase-9-two-host-nat-recheck.md)

Windows 下线后，Mac 的两个投票成员仍有多数派。Mac 下线时，Windows 上的单个成员无法继续提交。任一主机下线后仍可提交的实测需要第三个独立故障域。两台主机上的容器可验证真实跨机路径，以及 Windows 侧 Worker 和投票成员同时停止后的恢复。真实整机断电和目标环境的容量、RPO、RTO 需分别实测。

## Windows Linux 虚机只能使用 NAT 时

本节适用于 Windows 宿主能用 SSH 连接，Linux 虚机能访问 Mac 服务端口，Windows 宿主也能访问虚机的 NAT 地址的测试环境。Mac 容器运行时需支持 `host.docker.internal` 访问 Mac 回环监听。转发容器使用独立 Docker 网络上的固定 IPv4，TLS 和 mTLS 会话均由两端服务处理。

在 Mac 设置示例变量。选择与两台主机、虚机和 Docker 已有路由均不重叠的测试子网。将 Mac IP、Windows 虚机 NAT 地址以及 SSH 登录目标换成实际值。

```sh
dwe_mac_ip=192.168.50.10
dwe_east_ip=172.28.30.10
dwe_guest_ip=172.29.40.7
dwe_relay_net=dwe-two-host-relay
dwe_relay_subnet=172.28.30.0/28
dwe_windows_ssh=lab-user@192.168.50.20
dwe_bundle="$(mktemp -d -t dwe-two-host)/run"
dwe_image="dwe-mesh:$(git rev-parse --short HEAD)"

docker network create --subnet "$dwe_relay_subnet" "$dwe_relay_net"
python3 -B deployments/ha/two-host/prepare.py \
  --mac-ip "$dwe_mac_ip" --windows-ip "$dwe_east_ip" \
  --mac-docker-network "$dwe_relay_net" --windows-bind-ip "$dwe_guest_ip" \
  --image "$dwe_image" --output "$dwe_bundle"
```

将 `windows/` 复制到虚机。在虚机回环接口添加示例公布地址，让 Windows 侧 Worker 也能访问带相同 TLS 身份的本机成员。该地址应与 Mac 的 `dwe_east_ip` 一致。

```sh
sudo ip address add 172.28.30.10/32 dev lo
```

使用已验证宿主密钥的 SSH 连接。在 Mac 的独立终端保留以下前台隧道。

```sh
ssh -NT -o BatchMode=yes -o StrictHostKeyChecking=yes \
  -o ExitOnForwardFailure=yes -o ServerAliveInterval=15 -o ServerAliveCountMax=4 \
  -L "127.0.0.1:39279:$dwe_guest_ip:12379" \
  -L "127.0.0.1:39280:$dwe_guest_ip:12380" \
  -L "127.0.0.1:39243:$dwe_guest_ip:18443" \
  -L "127.0.0.1:39244:$dwe_guest_ip:19443" \
  "$dwe_windows_ssh"
```

在 Mac 启动转发容器，并按前文启动两端 Compose 服务。Mac 侧验收进程可使用加入同一 Docker 网络的 Linux 容器，在只读挂载的验收目录中使用原有 CA 和客户端凭据。先确认三个 etcd 投票端点均可提交提案，再启动 Worker。Gateway 通过 Compose 内部 DNS 连接 west，Mac 上的 Worker 同样通过内部 DNS 连接本机两名投票成员。Mac 投票成员的 Peer 地址使用相同的内部名称，Windows 容器将名称解析到 Mac 的发布地址。Worker 公布地址仍可从另一台主机访问。NAT 测试配置的成员租约为 9 秒。Linux 验收容器可使用同一网络内的 `https://gateway:18445` 访问 Gateway。报告应记录 Windows 在物理宿主的虚机内运行，Mac 到 Windows 的请求经过 SSH 转发。

```sh
dwe_relay_image='python@sha256:9ef1a599f863231c3d91e941389bfdc4a2d6070557243d54df1a4e57015b960e'
docker run -d --name "$dwe_relay_net" --network "$dwe_relay_net" --ip "$dwe_east_ip" \
  --read-only --user 65534:65534 --cap-drop ALL --security-opt no-new-privileges \
  --mount "type=bind,src=$PWD/deployments/ha/two-host/relay.py,dst=/opt/relay.py,readonly" \
  "$dwe_relay_image" python3 -B /opt/relay.py "$dwe_east_ip"
```

一次运行一套部署，紧凑布局需要另行生成凭据和目录。验证结束后在两端运行该测试项目的 Compose `down`，保留各自的数据目录。停止 Mac 转发容器和 SSH 隧道，删除独立测试网络，再用 `sudo ip address del 172.28.30.10/32 dev lo` 删除虚机的临时地址。

## 离线生成检查

```sh
python3 -B -m unittest discover -s deployments/ha/two-host -p '*_test.py'
```
