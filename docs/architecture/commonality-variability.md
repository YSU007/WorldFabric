# 共性和差异

运行时共享 World、Chunk、Cell、实体生命周期、权威提交、投影、空间查询、幂等命令和调度边界。变化由 Movement、Simulation、Interest Source、Visibility、LOD、Partition、Ownership、Ghost、Replication、Persistence 和 Balance 策略表达。

以同一个实体模型组合不同组件，玩法处理器消耗读视图并提交意图。不同频率由运行时选择调度时机。每个策略在拥有实际使用和第二种需求时提炼接口。完整条目见[功能矩阵](../research/feature-matrix.md)。
