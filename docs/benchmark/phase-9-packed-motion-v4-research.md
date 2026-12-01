# V4 运动页窄列编码研究

基线为 `d2bcfd8`，原型位于本地 `research/packed-motion-v4` 的 `7b3977b`。原型在四个 V3 整数列中选择可节省空间的窄列，将偏移量按 1 到 24 位存放。记录采用原有 EntityID、Epoch、基行修订、版本及视图版本差值。每行仍保存完整 16 B Fence，坐标保留 Float64 位模式。V4 解码器支持 V2、V3 和 V4，拒绝 V1。未获得节省时仍产生与原 V2 或 V3 一致的字节。

## 实测

Apple M4，darwin/arm64，Go 1.27.1，`GOMAXPROCS=2`。每组执行 35,000 次，重复三次。时间为中位数，页面为仓库已有的确定性合成样本。

| 样本 | 原格式 | 字节每页，原 → V4 | 编码 ns/op，原 → V4 | 解码 ns/op，原 → V4 |
|---|---|---:|---:|---:|
| 聚集 56 行 | V3 | 1759 → 1747，−0.68% | 1318 → 1368，+3.79% | 1312 → 1335，+1.75% |
| 聚集 512 行 | V3 | 15895 → 15769，−0.79% | 11426 → 11960，+4.67% | 11398 → 11287，−0.97% |
| 散布 64 行 | V2 回退 | 2646 → 2517，−4.88% | 1655 → 1983，+19.82% | 946.3 → 1736，+83.45% |

所有组均为每操作一次分配。散布组的编码分配从 3072 B/op 降至 2688 B/op。空间节省以独立列宽计算和原型实际输出比对。表内比例另以十进制和有理数核对。 [原始 Go 基准](phase-9-packed-motion-v4-research.txt)

定向竞态测试包含非法宽度、非零填充、截断、溢出、混编码、旧读者拒绝 V4、Float64 极值及负零，并用逐位实现核对 24 种位宽和多个字边界。临时比较工具逐字节核对了基线编码器的 1024 个页面。截断和字节变异 fuzz 完成 6,399 次执行，无失败。

```sh
GOMAXPROCS=2 go test -p 1 -race ./internal/authority -run '^(TestPackedMotionV4.*|TestExperimentalMotionV3.*)$'
GOMAXPROCS=2 go test -p 1 ./internal/authority -run '^$' -fuzz '^FuzzPackedMotionV4$' -fuzztime=3s -parallel=2
GOMAXPROCS=2 go test -p 1 ./internal/authority -run '^$' -bench '^BenchmarkPackedMotionV4$' -benchtime=35000x -count=3 -benchmem
```

## 结论

保留为独立编解码研究。聚集组低于 2% 空间节省，且两组编码耗时均增加。容量归档保留页数与总字节，缺少页值样本，实际容量收益未知。固定和备机布局、实际写入和读取入口尚未接入 V4。V4 的原生 etcd 迁移、快照恢复和容量尚未验证。
