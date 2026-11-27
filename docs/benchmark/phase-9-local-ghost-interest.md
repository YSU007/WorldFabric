# 本地多来源 Ghost 回归

进程内多 Cell 场景同时使用边界、显式句柄、区域订阅和路径预测。单个 Cell 对同一实体最多返回一份投影，任一来源释放或到期后仍遵循剩余来源。测试覆盖移动引起的 Real 与 Ghost 切换、并发重复释放、销毁回收、拓扑删除或复用同名 Cell，以及预测在新边界下的重新定位。

预测候选复制权威实体当前的公开字段，并以移动版本单调替换。Fixed Tick 和 Hybrid 的运动积分继续使用已有边界，Event-driven Space 由预测到期唤醒。定时器与预测各自有独立队列。区域订阅启用时，移动检查活动区域，订阅变更查询命中的位置范围。

```sh
go test ./engine/world ./engine/ghost ./tests/integration -count=1
go test -race ./engine/... ./profiles/... ./tests/integration ./internal/meshnode -count=1
```

[运行日志](phase-9-local-ghost-verify.txt)
