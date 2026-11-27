# Phase 2 · 进程内多 Cell

`SpaceConfig.Cells` 指定矩形计算区域。旧配置 `Cell` 仍可创建单 Cell。拓扑创建时以坐标端点和覆盖计数检查空洞、重叠与重复 ID。坐标点走半开归属，区域仍用闭区间裁剪。Chunk 键和数据由 Space 持有。

`Locate` 查几何归属。`Owner` 查当前实体权威。Spawn 的 Epoch 为 1。跨 Cell 移动在 Space 写入锁内移除来源 Real、安装目的 Real、推进 Epoch 并更新 Ghost。异常索引更新回滚到原归属。活跃移动和已排定命令引用同一个实体 ID，保持唯一、共享的逻辑时钟。

`GhostMargin` 的正值启用边界镜像，使用以实体为中心的对齐矩形确定目标 Cell。Move 刷新 Haunt 集合，公开组件变更更新现有目标，Despawn 清理全部副本。Ghost 保存 owner、Epoch 和公开视图。目标组在同一写入锁内更新。

`Query` 读全域相交 Cell 的 Real 索引。`QueryCell` 读指定 Cell 的 Real 及已有 Ghost，覆盖范围取决于配置。全域或 Cell 观察者通过同一投影版本跟踪 Enter、Update 与 Leave。Real 转换为 Ghost 或相反时，只要连续可见并且 ID 稳定，观察者沿用已有身份。

本阶段只有进程内映射和同步写入。跨节点复制、网络交接及持久化由后续阶段交付。
