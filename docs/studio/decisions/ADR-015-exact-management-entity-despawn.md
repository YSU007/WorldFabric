# ADR-015 作用域受限的持久实体移除

## 背景

管理者需要清理特定持久实体，并在网络失败或进程更换后核对实际结果。游戏路径已有正式 Despawn、条件更新、定时器清理、tombstone 和持久回执。

## 决策

为独立 Production Management 增加显式 `despawn-entity` 动作。客户端提供可读的权威 Worker、Cell、Epoch 和 State Version，并重复确认实体及这些状态。作用域绑定 World、Space 和当前 Management Instance。Runtime 只在目标 Worker 上按现有权威写入口处理，持有实体写锁。存储层原事务继续核对本地进程身份、围栏、版本、拓扑与持久条件。

管理请求在独立的去重命名空间使用请求 ID，并把完整预期目标纳入摘要。tombstone、Timer 清理及回执共用正式持久提交。正常重试与换代后的授权重试可以得到原提交 revision。Studio 在发送前记录授权主体与目标，在确认后记实际提交结果。

## 权衡

使用游戏命令的 ID 会让两个授权入口的重试互相干扰。直接存储写入会绕过围栏、运行时校验和诊断。通过旧权威自动转发可能将确认过的目标替换成后来出现的权威，因此要求连接到当前权威 Worker。

浏览器将所有大整数作为十进制字符串传输。动作使用现有公开实体字段和既有事务。能力按持久 Runtime 和独立授权发布。实测范围和部署说明见 [Management API](../../management-api/README.md#移除持久实体)。
