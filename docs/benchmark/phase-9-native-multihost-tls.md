# 多主机配置的本机 TLS 验收

测试源码 `ec79a8e`。在 macOS arm64 上运行原生 etcd 3.7.1、独立 Worker 和 Gateway。夹具直接加载部署示例的 Hybrid Mesh 配置，替换 World 和凭据，并用临时回环地址及数据目录启动进程。 [多主机配置](../../deployments/ha/multi-host/README.md) · [TLS 决策](../adr/0034-native-deployment-tls.md)

## 原生链路与选主

验收先从每个投票成员执行线性一致读，确认客户端接口与 Raft 接口均要求客户端证书。错误角色证书、缺少客户端证书及证书主机名错误均被拒绝。两个 Worker 和 Gateway 使用原生 HTTPS 提供 API 与指标。测试验证存储客户端证书不会在访问 Mesh 服务时发送。

测试玩家通过 HTTPS Gateway 建立会话，从西区 Epoch 1 移交到东区 Epoch 2。随后强制终止实际的 etcd leader。其余两个投票成员保留同一集群身份并选出新 leader。原 Gateway 会话继续提交输入并观察到位置推进。使用 `worldctl` 通过存储 mTLS 读取原移交回执和新输入回执，同时检查原移交回执、实体 Epoch 和 Fence 未被存储选主改变。

| 本机验证 | 完成轮次 | 结果 |
|---|---:|---|
| Go 1.27.1，测试和 Go 子进程启用竞态检测 | 2 | 通过 |
| Go 1.23.0，测试和 Go 子进程使用相同工具链 | 1 | 通过 |

轮次及回执顺序已用 Go 断言和原始 Go JSON 事件重算两种方式验证。首轮模板测试误用 POST 请求 Worker 就绪端点。修正为 GET 后，两轮原生竞态及最低 Go 版本验证通过。 [事件与回执证据](phase-9-native-multihost-tls.json)

```sh
GOFLAGS=-race GORACE=halt_on_error=1 go test -json -count=2 \
  -run '^TestNativeTLSMeshSurvivesEtcdLeaderLoss$' ./tests/distributed
```

### 存储选主后的同 Cell 接管

测试源码 `403f1a3` 使用同一部署样本启动西区 standby。etcd leader 硬停并完成重新选主后，玩家沿用原 HTTPS Gateway 会话返回西区。原存储 leader 保持停机。西区主 Worker 被硬停后，预先注册的 standby 在剩余存储多数派上接管该 Cell，拓扑几何保持原样，玩家从 Epoch 3 进入 Epoch 4。

原会话继续提交输入和读取有效位置帧。`worldctl` 经 mTLS 核对每轮保留的 5 条已确认回执，新输入由备用实例确认。旧围栏请求被拒绝且没有回执，历史输入重放保持原记录修订。接管前安排的计时器在备用实例结算一次，其精确回执与事件日志一致。

| 本机回归 | 通过次数 | 从 Worker 硬停到原会话输入及有效位置均恢复的观测上界 |
|---|---:|---:|
| Go 1.27.1，测试和 Go 子进程竞态检测 | 3 | 2.545353334–3.780259333 秒，中位数 2.804147083 秒 |
| Go 1.23.0 | 1 | 单独记录于原始证据 |

观测上界包含接管确认、输入重试和位置探测。用两个成功时刻距硬停的最大值及分段耗时之和独立核算。中位数用排序及去除两端后求和复算，数据已用两种方式验证。全库短竞态、`go vet` 和 Python 工具回归通过。 [连续故障原始输出](phase-9-native-tls-standby.json)

```sh
GOMAXPROCS=3 GOFLAGS=-race GORACE=halt_on_error=1 go test -json -count=3 \
  -run '^TestNativeTLSMeshSurvivesEtcdLeaderLoss$' ./tests/distributed
```

## Linux 服务配置

在临时 Debian 12 Linux arm64 容器中，安装 systemd 252、交叉构建的业务二进制及 etcd 3.7.1。实际执行 `systemd-sysusers` 建立角色账户，`systemd-analyze verify` 校验 etcd、Worker 与 Gateway 单元。容器还执行两个业务二进制的命令行帮助。首次安装发现最小镜像没有 `/etc/sysusers.d`，补上目录创建后复跑通过。 [镜像摘要、版本和输出](phase-9-native-multihost-tls.json) · [systemd 校验命令](https://www.freedesktop.org/software/systemd/man/latest/systemd-analyze.html)

## 兼容回归

运行路径 `91ced1c` 通过全库多进程回归，分别加载静态障碍前和固定独立权威前的旧 Worker 验证兼容。部署样本 `ec79a8e` 另通过全库短竞态、Python 工具测试、`go vet`、Go 1.23.0 构建及 Linux amd64 和 arm64 构建。共享内核示例正常运行。 [回归输出](phase-9-native-multihost-tls-verify.txt)

上述结果覆盖本机的独立进程、真实 TLS 和真实存储多数派。独立物理故障域、站点 CA 和生产 RPO/RTO 仍需在部署环境验收。
