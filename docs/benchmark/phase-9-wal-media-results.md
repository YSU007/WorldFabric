# Linux 回环的 etcd WAL 介质对照

实验源码 `cc4c8be63cd7f5cb83575b746fd3ac82e81be616`。Apple M4 上运行 OrbStack Linux arm64，Worker 和 Bot 由 Go 1.27.1 构建，存储为 etcd 3.7.1。各轮复用同一批二进制。在隔离的容器网络命名空间启动独立 Worker 与三个 etcd 投票进程。二进制 SHA-256、镜像摘要、挂载类型与成员启动日志均有记录。

两组使用相同的 Btrfs 后端卷类型和同名挂载点。每位投票成员用单独目录运行。A 的 WAL 挂载 Btrfs 卷，B 的 WAL 挂载 Linux tmpfs。etcd 保持原同步写入路径。临时存储卷随试验清理。tmpfs 样本用于归因，持久容量采用普通卷结果。

## 四 Worker 预检

两个 20 秒样本包含 512 实体、32 运动实体和 32 观察者。各组完成 320 次输入，应用错误为零。普通 WAL 卷与 tmpfs 的最慢 Worker 分别为 19.723 Hz 和 19.980 Hz，均通过 18 Hz 门槛。三位成员的平均 WAL 同步耗时从 3.373–4.298 ms 降至 0.001–0.002 ms。 [预检记录](phase-9-wal-media-pilot.json)

## 八 Worker 等量对照

5,000 实体、256 运动实体、256 观察者沿多条边界运行。每组 60 秒，每 5 秒发起一轮，名义 Tick 20 Hz。按 A1、B1、B2、A2 运行，所有窗口完成 12 轮、3,072 次输入和 6,168 项应用操作，应用与 Tick 错误均为零。三个投票成员在各自采样区间保持身份与 Leader 状态。每组配对的 Leader 进程名称一致。

| 顺序 | WAL | 最慢 Worker 成功 Tick Hz | 输入 P99 ms | 同 Cell 批量运动确认数 | Leader WAL 均值 µs | Leader WAL P99 桶 ms |
|---|---|---:|---:|---:|---:|---|
| A1 | Btrfs | 19.296 | 116.088 | 293,765 | 2,198.632 | (8, 16] |
| B1 | tmpfs | 19.801 | 26.574 | 300,450 | 0.547 | (0, 1] |
| B2 | tmpfs | 19.986 | 28.176 | 303,868 | 0.583 | (0, 1] |
| A2 | Btrfs | 19.727 | 69.799 | 299,419 | 2,089.608 | (4, 8] |

四组均通过 18 Hz 工程门槛。两次正反序中，tmpfs 的 Tick 频率增加，输入 P99 下降。Leader 的后端提交均值按试验顺序为 8.315、8.582、7.651、6.515 ms。后端卷类型相同，实测耗时随窗口变化。P99 桶表示 etcd 直方图分位所在区间。成功节拍、计数、WAL 均值和桶已用两种方式验证，包括窗口报告与原始计数差分、首末差分与相邻差分之和、Decimal 与有理数计算。 [正式窗口](phase-9-wal-media-formal.json)

## 普通卷长窗口

两轮均使用普通 Btrfs WAL 与后端卷、八 Worker、三个投票成员和固定 Cell 布局。实体、输入与观察者数量及发压间隔沿用正式窗口。分别运行多边界跨区和集中热点，场景决定初始分布和速度方向。每轮 120 秒，完成 24 轮、6,144 次输入及 12,336 项应用操作，应用与 Tick 错误为零。

| 场景 | 最慢 Worker 成功 Tick Hz | 输入 P99 ms | 同 Cell 批量运动确认数 | 四个 30 秒段中最低 Hz |
|---|---:|---:|---:|---:|
| 多边界跨区 | 19.271 | 169.044 | 587,626 | 18.904 |
| 集中热点 | 19.646 | 90.622 | 601,280 | 19.381 |

两个全窗口及其四个等长分段均高于 18 Hz。分段按落在区间内的完整采样核算。最慢节拍和分段节拍已用两种方式验证。独立物理故障域的容量与恢复目标仍需现场验收。 [普通卷长窗口](phase-9-wal-media-durable.json)

## 复现

使用支持 Linux arm64 容器的本机 Docker、Go 和 Python 3.11 或更高版本。通过固定镜像提取 etcd 文件，运行容器时脚本复用该文件和同一组 Worker、Bot 二进制。在仓库根目录运行以下命令。

~~~sh
git worktree add --detach /tmp/dwe-wal-source cc4c8be63cd7f5cb83575b746fd3ac82e81be616
docker pull --platform linux/arm64 python@sha256:9ef1a599f863231c3d91e941389bfdc4a2d6070557243d54df1a4e57015b960e
etcd_image=quay.io/coreos/etcd:v3.7.1@sha256:3c66a5191d37a11af19f50ad49beed162a988bd1752eabc9fe6b164f7ee443e5
docker pull --platform linux/arm64 "$etcd_image"
work=$(mktemp -d /tmp/dwe-wal-repro.XXXXXX)
extract=$(docker create --pull never --network none "$etcd_image")
docker cp "$extract":/usr/local/bin/etcd "$work/etcd"
docker rm "$extract"
python3 tools/wal_media_experiment.py --source /tmp/dwe-wal-source --etcd "$work/etcd" \
  --output "$work/formal" --mode formal
python3 tools/verify_wal_media.py "$work/formal" "$work/formal-verified.json"
~~~

使用新输出目录运行 `pilot`、`durable-cross` 或 `durable-hotspot` 可复现其他场景。容量工具的 `--etcd-wal-root` 指向由调用方预先准备的目录，在该目录下为每个场景创建可清理的临时 WAL 根。 [自动化测试与执行日志](phase-9-wal-media-verify.txt)
