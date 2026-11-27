# 核心契约

## Phase 1 API

`spatial.Index` 管理点实体。Insert 拒绝同 ID 重复注册，Move 与 Remove 拒绝未知 ID。Query 将闭区间结果追加到调用者缓冲，允许复用分配。所有索引调用由同一 Space 锁同步，公开查询按 ID 排序并复制组件。

`Space.Apply` 处理有类型的单实体命令，`Step` 推进固定逻辑时间，`Schedule` 有界接纳未来命令。世界内实体状态只由执行边界修改，Chunk 写入由独立版本比较保护。调用者持有自己的组件缓冲，接纳后不共享内存。观察游标绑定单一 Space，按生产顺序应用公开投影和全量恢复帧。

## 后续阶段的接口草案

以下签名是设计契约，落地时按实际数据结构和调用者细化。

```go
type PartitionStrategy interface {
    Locate(TopologyView, Vec2) (CellID, error)
    Intersect(TopologyView, Bounds, []CellID) []CellID
    Plan(context.Context, TopologyView, LoadSnapshot) (TopologyPlan, error)
}

type OwnershipManager interface {
    Resolve(context.Context, AuthorityKey) (Authority, error)
    Transfer(context.Context, TransferRequest) (Authority, error)
}

type AOIPolicy interface {
    Interests(ObserverState, []InterestRegion) []InterestRegion
    Visible(ObserverState, EntityView) bool
}

type MovementModel interface {
    PositionAt(SimTime) Vec2
    NextEvent(SimTime) (MovementEvent, bool)
}

type SimulationPolicy interface {
    Mode() SimulationMode
    Advance(context.Context, SimulationStep) error
}
```

- Partition 的 Query 读取不可变拓扑。Plan 仅规划并返回预期版本，应用单独进行 CAS。Intersect 允许调用者复用切片。三维另设具体索引。
- Ownership 的成功结果来自线性一致事务。超时错误可能对应已提交操作，查询使用原幂等键。快路径通过批量解析或版本缓存降低开销，落地写入必须校验 fence。
- AOI 的 Interests 与 Visible 读取同批次只读观察状态。授权绑定观察者会话，跨节点共享缓存仅缓存服务器投影。逐观察者授权通过后才生成客户端帧。
- Movement 接收不可变轨迹与逻辑时间，无副作用。NextEvent 使用严格晚于输入时间的期限，并携轨迹版本过滤迟到事件。
- Simulation 的 Step 不暴露可在屏障之外写入的记录指针。已接纳步进交给单一提交边界，取消前后的可见效果由该边界定义。高频系统可直接批量调用具体实现。
