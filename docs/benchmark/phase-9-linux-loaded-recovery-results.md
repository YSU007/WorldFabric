# Linux 普通卷下的带压原会话恢复

多边界源码版本 `56ee94cffa3fe015d55337f0e6e29836e5e73c21`。热点版本 `2e53f2716ee3cd0305d238db0587438ce7a97a93` 修正夹具的故障目标和证据解析，两版 Go 源码一致。在 Apple M4 的 OrbStack Linux arm64 上运行。Worker、Gateway 和 Bot 使用 Go 1.27.1，存储使用 etcd 3.7.1。三个投票进程使用独立数据目录与 WAL 目录，分别位于两个普通 Btrfs 卷。在容器私有网络命名空间内运行各进程，监听回环地址。

## 方法

- 两组各有八个活跃 Worker、一个预注册的同 Cell 备用 Worker 和一个 Gateway。同一世界内初始化 5,000 个实体，配置 256 个运动实体、256 个观察者和 20 Hz 名义 Tick。Bot 按 5 秒一轮发压 120 秒。
- Gateway 保持故障前创建的原会话。独立见证玩家停止移动，并取得两笔命令回执。负载约 40 秒时，控制器核对待杀节点和本轮许可，向持有该玩家及背景实体的 Worker 发出 SIGKILL。多边界选择 `node-4`，集中热点选择其初始边界一侧的 `node-1`。
- 客户端以 100 ms 间隔探测，先证实源进程不可达，再记录首个有效位置帧和首个新输入确认。表中的会话恢复上界从发出故障许可到两个探测均成功。位置帧间隔从最后一次正常位置探测到源端不可达后的首个有效位置样本。
- 线性一致读取核对同一实体、位置和视图版本、两笔原回执及新回执。两类旧权威写入探针分别从存储提交和 Peer HTTP 入口验证围栏；新命令无回执且权威记录不变。
- 同一 Linux 单调时钟记录故障、客户端探测和 Worker 指标。仅使用起止时间均落在源端确认不可达到会话恢复之间的样本证明其他 Worker 推进。Bot 的错误按全窗口聚合，保留每项调用类别。

## 实测

| 场景 | 故障源持有实体 | 原会话恢复上界 ms | 位置帧探测间隔 ms | Bot 输入错误 | Bot 观察帧错误 |
|---|---:|---:|---:|---:|---:|
| 多边界跨区 | 609 | 4,501.381 | 4,431.593 | 18 / 6,144 | 1 / 24 |
| 集中热点 | 2,533 | 4,963.502 | 102.130 | 94 / 6,144 | 1 / 24 |

两组均完成 24 轮发压，无缺轮、中断和超时隙。两组各有一轮无法打开批量观察帧，随后完成的单观察者调用均成功。原会话在恢复首条新输入前分别收到 30 次和 43 次 HTTP 503。集中热点的首个有效位置帧先于权威输入恢复。

两组均由预注册的备用 Worker 接管，见证实体 Epoch 从 1 增至 2。各自两笔故障前回执均保留。新输入由备用 Worker 确认，重复请求复用了原回执。旧凭证直接写存储被围栏拒绝，向当前 Peer 提交的旧凭证得到 `409 stale_authority`，存储中没有该尝试的回执。两组采样均覆盖三个 etcd 投票进程，采样时进程身份和 Leader 状态稳定。

| 场景 | 故障区间内成功 Tick | 确认运动行步数 | 同时完成 Tick 和运动的未故障 Worker |
|---|---:|---:|---:|
| 多边界跨区 | 486 | 14,626 | 6 |
| 集中热点 | 548 | 8,990 | 1 |

多边界试验的相邻 `node-3` 在 42 次未完整完成的 Tick 中提交 1,660 行同 Cell 运动更新，跨区移交请求因目标不可用而失败。集中热点的运动确认来自 `node-0`，其余六个未故障 Worker 完成 Tick。运动计数按行步数累计，可以包含同一实体的多次更新。恢复时间、输入计数、回执和 Worker 指标已用两种方式验证，分别重建客户端探测边界并对照验收结果，用指标端点差值和逐样本增量核对计数。 [校验证据](phase-9-linux-loaded-recovery.json)

测试覆盖单机进程故障、在线 Gateway、预注册备用和持续可写的存储多数派。见证玩家静止在 Cell 中心。单次位置探测间隔描述该会话的采样，恢复时间与回执检验范围限于本次样本。独立物理故障域、实际部署的 RPO 和 RTO 仍需现场验收。

## 问题与回归

四 Worker 预跑之前的夹具误用 Gateway `/readyz`，未进入发压。改用现有 `/healthz` 后，预跑完成。首次八 Worker 多边界窗口的 Bot 完成 24 轮，记录 22 个输入错误和 1 个观察帧错误。原会话探测在接管时收到 HTTP 409 并中止，未取得完整回执和旧写入验证。该次探针仅保存 HTTP 状态码，无法复核其公开错误码。

回归测试通过真实 Mesh Profile 查询制造持续的 `409 stale_authority`，复现 Gateway 将耗尽的内部重试映射为 `409 conflict`。修复后 Gateway 返回 `503 unavailable`，恢复时原会话和 ACK 可继续观察，非法 ACK 仍返回 `409 resync_required`。探针将已知公开错误码写入诊断，HTTP 409 仍使验收失败。

首次热点重跑的预检查发现 `node-4` 只有见证玩家，未执行故障注入。相同布局下，热点生成器在等长边界中选取第一条，实际位于 `node-0` 和 `node-1` 之间。夹具调整故障目标后仍保留实体验证。

## 复现

使用支持 Linux arm64 的 Docker、Go 与 Python 3.11 或更高版本。在仓库根目录运行下列命令。预跑可将模式换为 `pilot`。使用各自的源码版本可复现表中构建。

~~~sh
test_dir=$(mktemp -d /tmp/dwe-loaded.XXXXXX)
source_dir="$test_dir/source"
git worktree add --detach "$source_dir" 2e53f2716ee3cd0305d238db0587438ce7a97a93
docker pull --platform linux/arm64 python@sha256:9ef1a599f863231c3d91e941389bfdc4a2d6070557243d54df1a4e57015b960e
etcd_image=quay.io/coreos/etcd:v3.7.1@sha256:3c66a5191d37a11af19f50ad49beed162a988bd1752eabc9fe6b164f7ee443e5
docker pull --platform linux/arm64 "$etcd_image"
extract=$(docker create --platform linux/arm64 --pull never --network none "$etcd_image")
docker cp "$extract":/usr/local/bin/etcd "$test_dir/etcd"
docker rm "$extract"
for mode in cross-all hotspot; do
    python3 -B "$source_dir/tools/loaded_recovery_experiment.py" --source "$source_dir" \
        --etcd "$test_dir/etcd" --output "$test_dir/raw" --mode "$mode" || break
done
python3 -B "$source_dir/tools/verify_loaded_recovery.py" "$test_dir/raw" "$test_dir/verified.json" cross-all hotspot
~~~

全库普通与竞态测试、`go vet`、75 个 Python 工具测试以及 Go 1.23 短测试均通过。首次 Go 1.23 检查继承了 Go 1.27 的工具链目录，重跑使用对应版本的工具目录。三个本机示例和六个模糊测试目标也通过。 [实际输出](phase-9-linux-loaded-recovery-verify.txt)
