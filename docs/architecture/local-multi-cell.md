# Phase 2 · 进程内多 Cell

`SpaceConfig.Cells` 指定矩形计算区域。旧配置 `Cell` 仍可创建单 Cell。拓扑创建时以坐标端点和覆盖计数检查空洞、重叠与重复 ID。坐标点走半开归属，区域仍用闭区间裁剪。Chunk 键和数据由 Space 持有。

`Locate` 查几何归属。`Owner` 查当前实体权威。Spawn 的 Epoch 为 1。跨 Cell 移动在 Space 写入锁内移除来源 Real、安装目的 Real、推进 Epoch 并更新 Ghost。异常索引更新回滚到原归属。活跃移动和已排定命令引用同一个实体 ID，保持唯一、共享的逻辑时钟。

`GhostMargin` 的正值启用边界镜像，使用以实体为中心的对齐矩形确定目标 Cell。Move 刷新 Haunt 集合，公开组件变更更新现有目标，Despawn 清理全部副本。Ghost 保存 owner、Epoch 和公开视图。目标组在同一写入锁内更新。

`Query` 读全域相交 Cell 的 Real 索引。`QueryCell` 读指定 Cell 的 Real 及已有 Ghost，覆盖范围取决于配置。全域或 Cell 观察者通过同一投影版本跟踪 Enter、Update 与 Leave。Real 转换为 Ghost 或相反时，只要连续可见并且 ID 稳定，观察者沿用已有身份。

`SpaceConfig.IndexFactory` 可为进程内 Space 选择可变点索引。未设置时继续使用 `IndexSize` 配置的均匀 Grid，按原有规则检查整个 Space 的坐标范围。自定义工厂每次调用返回空且独立的索引实例，构建 Real、Ghost 和拓扑替换索引均走同一个工厂。工厂收到完整 Space 边界，因为 Ghost 位置可以落在接收 Cell 之外。索引按闭区间查找，Cell 归属仍使用原有半开边界。

```go
config.IndexFactory = func(_ foundation.Bounds) (spatial.Index, error) {
    return spatial.NewHexGrid(16)
}
```

`HexGrid` 以点顶六边形分桶，参数为中心到顶点的距离。它按轴坐标缩小候选范围，再以实体的原始 XY 坐标执行闭矩形判断。候选桶数超过已存点数，或查询角点的归一化坐标越过 `±2^48` 时，扫描现有点集。极端但有限的坐标仍可存储和精确查询。此配置适用于 `world.New` 的进程内 Space。Mesh 配置和权威存储查询继续走现有路径。

本阶段只有进程内映射和同步写入。跨节点复制、网络交接及持久化由后续阶段交付。
