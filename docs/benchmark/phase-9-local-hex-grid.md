# 本地 HexGrid 查询

在 Apple M4、darwin/arm64 和 Go 1.27.1 上使用同一组 10,000 个格点。查询闭矩形 [32,48] × [32,48]，复用输出容量，每次返回 289 个 ID。Grid 边长为 8，HexGrid 中心至顶点半径为 8。两种分桶的面积和占用不同。

| 索引 | 中位耗时 ns/op | 额外分配/op |
|---|---:|---:|
| Grid | 18,623 | 0 |
| HexGrid | 95,280 | 0 |

每个索引执行五轮，每轮 1,000 次查询。结果已用两种方式验证。HexGrid 用于需要六边形分桶的本地 Profile，此矩形负载的默认索引仍为 Grid。 [原始输出](phase-9-local-hex-grid-native.txt) · [配置和语义](../architecture/local-multi-cell.md)

模糊测试在桶边界及坐标快速路径上限附近将查询和原始点逐项比较。 [模糊测试输出](phase-9-local-hex-grid-fuzz.txt)

~~~sh
go test ./engine/spatial -run '^$' -bench '^Benchmark(Grid|HexGrid)Query$' -benchtime=1000x -count=5
~~~
