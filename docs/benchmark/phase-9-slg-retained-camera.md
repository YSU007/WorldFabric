# SLG 摄像机的远端区域订阅

`Game.CaptureCamerasObserved` 在现有批量摄像机接口上接受一个可信观察者。它为整批摄像机保留远端候选游标，再分别按摄像机的授权范围、轨迹插值、Fog of War 和缩放层级生成视图。选择可携带矩形并集或 Chunk 位图，以及全局行军实体类别。实体的持久坐标仍在视野外时，轨迹计算也可以将它纳入正确的视野。采集和投影各用同一批次的模拟时间。

当客户端改动视口时，入口的引用与成功采集的选择一起替换。调用者关闭观察者时释放引用，失联引用按 TTL 清理。路由或容量需要回退时，摄像机可使用已有分页候选查询，最终沿用原有全量候选路径。发布端使用现有的区域快照和差量复制。

本机原生测试使用两 Worker 和独立 etcd。两路观察者共享同一远端区域。移动视口后保留尚有效的另一条引用，随后验证引用到期归零。还检查在远端权威位置保持不变时，摄像机按新模拟时间插值轨迹，并按联盟 Fog 和 LOD 得出相应视图。

```sh
GOFLAGS=-race go test ./tests/distributed -run '^TestSLGCamerasRetainRemoteTrajectoryCandidates$' -v -count=1
```

批量发压可通过 `cmd/bot -slg-retained-observation` 或 `tools/capacity.py --slg-retained-observation` 显式启用。两者要求 SLG、分布式 Worker 与批量 AOI。

集成仓库用两个本机 Worker 和三名本机投票成员运行容量工具，保留区域与 Chunk 位图同时启用。烟测完成 8 轮和 150 次应用操作，错误为零。统计已用两种方式验证。Go 1.23 短测、全库短模式竞态、vet、演示和 Python 工具测试通过。 [烟测数据](phase-9-slg-retained-camera-smoke.json) · [执行日志](phase-9-slg-retained-camera-verify.txt)

```sh
tools/capacity.py --output /tmp/dwe-slg-retained --scenarios slg \
  --workers 2 --etcd-members 3 --world-size 256 --chunk-size 16 \
  --entities 96 --movers 8 --observers 8 --duration 8s --round-interval 1s \
  --max-bot-start-lag-ms 250 --batch-aoi --slg-chunk-coverage --slg-retained-observation
```

合入版本 `c6ac27a` 通过全库普通测试、完整竞态、vet、Linux amd64 与 arm64 构建及模糊测试。 [完整回归](phase-9-retained-full-verify.txt) · [构建和模糊测试](phase-9-retained-portability-fuzz.txt)
