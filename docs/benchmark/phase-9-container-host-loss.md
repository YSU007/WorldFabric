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
