# 拓扑更新（Phase 5 设计）

Plan 记录 ChangeID、ExpectedTopologyVersion、新旧覆盖和受影响的 Cell/Chunk Simulation 权威键。Prepare 启动目标但禁止写入。Validate 校验全域无非法重叠、无空洞、容量与失败域，验证交接包和所有权前置条件。

Commit CAS 发布新拓扑与路由代数。涉及大批实体时，目录内单实体 CAS 与源维护的重定向支持分批切换，路由必须能解析拓扑发布前后每个实体的唯一 owner。Recovery 按 ChangeID 重放，同一更改重复提交返回既有结果；陈旧计划作废。
