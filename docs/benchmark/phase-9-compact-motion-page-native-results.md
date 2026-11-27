# 紧凑运动页的本机原生写入成本

2026-11-27，Apple M4、macOS 26.5 arm64、Go 1.27.1。原生 etcd 3.7.1 启动三个独立本机投票成员。每个样本固定同 Cell 的 64 个实体，使用同一集群配置并保留相同的线性一致读和事务比较。固定两档私有部分体积，四个组合分别重复三次、每次计量十步。以下是三次样本中位数。

| 私有部分 B | 存储写法 | ms/步 | KV HTTP/步 | PUT/步 | PUT 值 B/步 | 写请求体 B/步 | 读响应体 B/步 |
|---:|---|---:|---:|---:|---:|---:|---:|
| 32 | 完整行 | 17.643679 | 2 | 64 | 38,600 | 74,213 | 70,192 |
| 32 | 紧凑页 | 15.057054 | 2 | 1 | 4,624 | 18,986 | 76,461 |
| 4,096 | 完整行 | 28.480846 | 2 | 64 | 385,480 | 536,798 | 532,888 |
| 4,096 | 紧凑页 | 19.796571 | 2 | 1 | 4,624 | 18,986 | 539,057 |

完整行使用当前 `MotionWriter`。紧凑页在事务中比较成员、拓扑、基行和页的修订，提交单个绝对位置页。每步读取基行并核对权威身份、轨迹、状态版本、公开版本、组件和计时器。两组都读取完整基行。计量排除预热、回读核对及清理。正文体积来自客户端，Raft 复制量和磁盘写量仍待实测。成员及中位数已用两种方式验证。

首轮在夹具清理时超过默认事务操作数上限。修复仅将测试清理分成有界批次，带相邻命名空间保留的竞态回归。使用修订 `a2bda031b0299e58121063054113c02534e1b5a7` 重跑四组并通过。该版本保留在 `research/compact-motion-page`。

运行时仍使用完整权威行。紧凑页进入运行时需要在一致读中合成页和基行，所有权威变更、迁移、持久计时器及接管都需要核对相应的页和基行修订。此研究是同 Cell 夹具，尚未测量加入页后的跨区热点节拍与恢复。

```sh
git worktree add --detach /tmp/dwe-motion-page-research a2bda031b0299e58121063054113c02534e1b5a7
cd /tmp/dwe-motion-page-research
DWE_BENCH_MOTION_PAGE_ETCD=http://127.0.0.1:12379,http://127.0.0.1:22379,http://127.0.0.1:32379 \
  go test -p 1 ./internal/authority -run '^$' \
    -bench '^BenchmarkNativeCompactMotionPage$' -benchmem -benchtime=10x -count=3 -v
```

[原始基准](phase-9-compact-motion-page-native.txt) · [原生成员与状态](phase-9-compact-motion-page-members.json) · [夹具竞态测试](phase-9-compact-motion-page-race.txt) · [首次清理失败](phase-9-compact-motion-page-initial.txt)
