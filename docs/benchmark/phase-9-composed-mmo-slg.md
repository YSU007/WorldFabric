# 同一构建的 MMO 与 SLG 发布候选

`release/composed-mmo-slg` 分支的 `3075f41` 由 `020c0b8` 和 `d2bcfd8` 两条路径组合。前者包含本机通过的空间跟随权威 SLG，后者包含 Windows ext4 通过的独立权威 MMO 及 V3 无损运动页。两类配置沿用原命名空间契约、存储事务及回执围栏。

组合实现统一了单线 Tick 追赶配置、命令参数和指标。V3 运动页按命名空间独立准入，V5 定时器只在对应的事件配置启用。投影保留 V5 稀疏分页以及 MMO 冷组件按需取值。原生首轮组合检查发现，配置读取早于命令行注入存储端点，V5 Worker 被提前拒绝。修复把存储要求放到 Worker 初始化阶段，使用 CLI 或配置文件传入权威地址的路径均可启动。

修复后原生 etcd 与独立进程验收通过。包括 V1、V2 及 V3 无损运动页的快照恢复，V5 有界追赶与目标移交组合，SLG 丢提交回执后的进程恢复，以及 Chunk 模拟状态按活动 Cell 改派。全库短竞态和静态检查均通过。 [原生及短竞态输出](phase-9-composed-mmo-slg-native.txt)

容量复测沿用各自历史正式发压命令。MMO 固定 100,000 实体、5000 运动者和 5000 观察者、600 秒。SLG 固定 110,000 实体、10,000 支部队、每轮 5,000 个观察者、180 秒。两个用例共用候选源码，分别启动独立普通持久卷和三投票存储。结果按实际的构建、平台及角色布局核验。 [历史 MMO 正式窗口](phase-9-durable-mmo-100k.md#windows-ext4-十分钟验收) · [历史 SLG 正式窗口](phase-9-event-ready-batch.md#主线同供给复测)

## Windows 来宾连接

Windows 宿主的固定密钥 SSH 可用。专用 Ubuntu 虚机启动且报告心跳，原交换机的宿主接口存在，来宾地址列表和匹配网卡的邻居表仍为空。固定密钥的链路本地探测失败。使用已校验的临时 NoCloud 介质显式请求原网卡 DHCP 后，来宾 SSH 仍不可用。Hyper-V 已确认恢复原启动介质、CPU 和内存，Windows 双工况正式复测等待来宾连接恢复。 [NoCloud 本地动态网络配置](https://docs.cloud-init.io/en/latest/reference/datasources/nocloud.html) · [Netplan DHCP 标识配置](https://netplan.readthedocs.io/en/stable/netplan-yaml/#dhcp-identifier)
