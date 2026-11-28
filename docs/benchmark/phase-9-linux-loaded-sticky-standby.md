# Linux 带压同 Cell 备用接管的权威模式对照

两个隔离世界使用同一构建 `61367064a37636c2e50c1855e187196368206929`。Linux arm64 在同一次 OrbStack 启动环境内运行，每组使用三名 etcd 3.7.1 投票成员和独立的普通 Btrfs WAL 与后端卷。八个活动 Worker 与一个备用 Worker 配置同 Cell 接管，成员租约为 3 秒。背景 Bot 在同一 120 秒多边界工作负载中建档 5,000 个实体，按 5 秒间隔发轮次，每轮有 256 个移动玩家和 256 个观察者。两组使用相同布局、构建、工作负载参数和故障排期，启用独立权威的验证实体位于相邻 Cell。 [实测摘要及原始证据哈希](phase-9-linux-loaded-sticky-standby.json)

| 实际观测 | 默认权威 | 固定独立权威 |
|---|---:|---:|
| 原会话恢复上界 | 4,464.405644 ms | 4,355.713246 ms |
| 计划及完成轮次 | 24／24 | 24／24 |
| 实发输入 | 6,144 | 6,144 |
| 成功观察者请求 | 5,888 | 5,888 |
| 输入错误／观察帧错误 | 22／1 | 10／1 |
| 到原始截止时间的结算观测延迟 | 174.571076 ms | 159.030177 ms |
| 会话实体空间 Cell | cell-4 | cell-5 |
| 会话实体权威 Cell | cell-4 | cell-4 |

在两组中，原网关会话的实体与可靠流延续，故障前两条确认输入的持久回执保留，首次恢复输入由备用 Worker 在 Epoch 2 确认。旧进程遭 SIGKILL，权威目录在恢复时已无原成员，持久存储和备用 Worker 的内部命令入口均拒绝旧 Fence。相邻和其他健康 Worker 在故障窗内有成功 Tick 和已确认运动步的观测。两个世界都保持几何版本 1，唯一的所有权路由更新是 cell-4 从 node-4 改派到已登记的备用 Worker。

计时器在故障前成功登记，原始截止时间为背景负载起点后 90 秒。接管后同时核对权威路由、空间位置、计时器命令及原登记回执。计时器达到原始截止时间后，备用 Worker 在新 Epoch 生成一次 `fire:` 回执，应用公开组件并从待执行列表中移除计时器。重发原始登记请求后，完整规范行和两条定时器回执保持一致。会话恢复上界从故障许可计时，止于原会话首次有效位置帧和首次成功输入中较晚的时刻。输入及观察帧错误为整个负载窗口的合计，结算延迟按线性读首次观测计量。每种模式仅执行一轮故障演练，观测使用各组表列的固定位置。数值已用两种方式验证。独立物理节点及跨故障域 RTO 待实测。 [既有默认模式带压故障](phase-9-linux-loaded-recovery-results.md)

## 复现

~~~sh
git switch --detach 61367064a37636c2e50c1855e187196368206929
for arm in coupled-cross-all sticky-cross-all; do
    python3 -B tools/loaded_recovery_experiment.py --source "$PWD" \
        --output "$test_dir/raw" --etcd "$test_dir/etcd" --mode "$arm"
done
python3 -B tools/verify_loaded_recovery.py "$test_dir/raw" "$test_dir/verified.json" \
    coupled-cross-all sticky-cross-all
~~~
