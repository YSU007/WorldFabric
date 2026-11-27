# 四象限拓扑发布与恢复

同一主机启动四个原生 Worker 和 etcd 3.7.1。测试先把 128 个实体放在一个 Cell，包含两条分界线和交点上的实体。然后用 `partition.QuadSplit` 生成四象限，向三个新目标移交 96 个实体。在源请求取消前保留原 ChangeID，恢复逻辑完成同一拆分。合并阶段由代理扣留已经成功写入 etcd 的发布响应，重放合并请求后得到原结果。

逐行查权威目录，同时独立读取全图查询和各 Worker 的本地复制帧，核对半开边界、所有权、Epoch 和 Fence、投影可见性及实体完整性。旧权威的真实 HTTP 写入返回拒绝。固定 Chunk `(0,0)` 横跨四象限，合并后仍可读取版本 2 与原始负载。实体私有组件和定时器在持久状态中保留。96 个跨目标记录由阶段进度和逐条实体记载独立核对，128 个实体由全图和各源集合核对。数据已用两种方式验证。

```sh
GOFLAGS=-race go test ./tests/distributed \
  -run '^TestNativeQuadSplitAndMergeRecoverInterruptedPublication$' -count=1 -v
```

[普通、竞态及合入验证](phase-5-native-quad-verify.txt)
