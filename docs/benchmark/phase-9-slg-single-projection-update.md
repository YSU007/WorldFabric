# 单条公开投影更新

Durable Worker 提交现有实体的公开更新时，默认重建已排序的公开投影和 Feed。候选在具备有效前态、同一权威归属和新修订的单条更新上，二分定位实体，只复制当前投影切片并替换一条记录。Feed 根据完整前态、Epoch、公开版本及序列校验提交一条变更，记录此前位置和类型。读者持有的旧快照可继续读。前态与已发布状态不同等情况使用原有完整发布路径。候选为显式配置。

## 微基准

Go 1.27.1，Apple M4，darwin arm64。同一二进制进行开启和关闭对照，每组五次、每次 64 条更新。下表为中位数。定向用例和三个相关包的竞态测试连续通过三轮。测试覆盖旧读者、授权水位、Feed 版本和真实 Store 行军计划及回执重放。

| 每 Worker 预载行 | 关闭 / 启用 ns/op | 关闭 / 启用 B/op | 关闭 / 启用 allocs/op |
|---|---:|---:|---:|
| 1,375 | 345,938 / 15,034 | 312,888 / 116,152 | 18 / 12 |
| 13,750 | 4,031,233 / 134,520 | 2,680,936 / 1,107,384 | 46 / 12 |

结果已用两种方式验证。更新仍复制所属 Worker 的整个投影切片。计时范围为本地公开投影更新。

## 本机八 Worker 对照

研究构建 `41d10b7086d5f2d7bc0cbdf715ab4ac48a38e38c`。Apple M4 上的 OrbStack Linux arm64，三个投票成员使用普通 Btrfs WAL 和后端卷。每组建档 11,000 个实体，包含 1,000 支部队，观测 5,000 个摄像机。固定 180 秒窗口，每 60 秒发一轮。两组使用相同二进制、冷缓存 16,384 行、事件增量标记和 8 个发压槽。先跑关闭组，再跑开启组。运行参数验证只相差一个开关。

| 指标 | 关闭 | 启用 |
|---|---:|---:|
| 首轮行军提交 | 1,000 | 1,000 |
| 首轮提交耗时 s | 2.876 | 2.755 |
| 全窗行军提交 | 1,423 | 1,423 |
| 行军提交 P99 ms | 40.491 | 39.909 |
| 抵达轮询 | 3,000 | 3,000 |
| 摄像机投影 | 15,000 | 15,000 |
| 完成轮次 | 3 | 3 |
| 应用错误 | 0 | 0 |
| 最慢成功 Tick Hz | 19.966 | 19.972 |

两组均通过中档供给和节拍门槛。首轮提交阶段观察到小幅时长差异。按相同供给核对的计数和节拍已用两种方式验证，P99 取 Bot 原始统计。当前容量数据来自单对本机样本，启用路径仍保留在研究分支。 [容量摘要](phase-9-slg-single-projection-update.json) · [核验与原始微基准](phase-9-slg-single-projection-update-verify.txt)

## 复现

~~~sh
for variant in off on; do
    if [ "$variant" = on ]; then
        set -- --single-projection-update
    else
        set --
    fi
    python3 -B tools/wal_media_experiment.py --source "$PWD" --etcd "$test_dir/etcd" \
        --output "$test_dir/projection-$variant" --mode durable-slg --slg-size intermediate \
        --work-cache-rows 16384 --event-work-marker-delta --slg-troop-parallelism 8 "$@" || break
    python3 -B tools/verify_slg_capacity.py "$test_dir/projection-$variant" \
        "$test_dir/projection-$variant-verified.json" --slg-size intermediate --slg-troop-parallelism 8 "$@" || break
done
~~~
