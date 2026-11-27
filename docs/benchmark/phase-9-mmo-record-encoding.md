# MMO 权威行紧凑编码的字节估计

测试提交 `541e3c194eaf9a3adc9f9bc20a98e5bdd59dc0b4` 使用四个符合回环发压端字段规格的 MMO 玩家，公开 name 和 health 组件。内存存储执行现有 Spawn、Prepare、Ready、Commit 与后续同 Cell 运动。探针采集真实读写值并验证候选编码可还原原始字节。旧存储编码实际执行全部操作。

候选为带六字节预留头部的 DEFLATE BestSpeed 表示。三轮定向竞态通过。下表为每组四条规范权威行原始值合计的中位数，其他键保持当前编码。

| 权威阶段 | JSON B | 候选 B |
|---|---:|---:|
| Spawn | 1,826 | 1,279 |
| Prepare | 4,524 | 2,066 |
| Ready | 4,524 | 2,060 |
| Commit | 4,720 | 2,155 |
| 跨区后同 Cell 运动 | 4,720 | 2,206 |

Prepare、Ready、Commit 的 PUT 值与 Commit 的精确比较值合计，其 Base64 值字段从 26,044 B 降至中位数 12,784 B，减少 50.91%。已用两种方式验证。此估计统计值字段，完整 HTTP 请求、客户端 CPU、Raft 复制和磁盘耗时仍待原生测量。该夹具使用传统 Ready 与精确值比较的路径。

若进入运行试验，保持当前事务全部比较，以显式表示版本兼容旧值。精确 Ready 值需使用同一个确定性编码器和实际字节预算。启用前所有权威读取者需具备双格式解码，包括备用和 CLI。结果可从 `research/mmo-record-encoding` 复现。

```sh
go test -p 1 -race ./internal/authority -run '^TestMMOAuthorityRecordEncodingEstimate$' -count=3 -v
```

[原始探针结果](phase-9-mmo-record-encoding.txt)
