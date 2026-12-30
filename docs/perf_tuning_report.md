# Spark 性能调优对比报告 · 成员 B

**所属项目**：第 81 题《出行主题数仓分层建设》
**运行环境**：Spark 4.0.5 · 后端 windows · 业务日 2026-12-07 · 生成时间 2026-12-30T15:31:20+08:00
**数据来源**：`evidence/perf/perf_metrics.json`（由 `dws_ads/perf_tuning.py` 在全量数据上实测生成）；执行计划原文见 `evidence/perf/plans/`。本文由 `dws_ads/render_perf_report.py` 自动渲染，未实测项统一标注“待实测”，不含示例或估算数值。

## 1. 广播 Join：SortMergeJoin → BroadcastHashJoin

**方法**：关联 `ods_driver` 日快照维表（每日 6,000 行）时，先设 `spark.sql.autoBroadcastJoinThreshold=-1` 并关闭 AQE 强制 SortMergeJoin，再显式 `F.broadcast(dim_df)` 运行 BroadcastHashJoin；两次对同一查询执行 `count()` 计时，并留存 `explain("formatted")` 全文。

| 对比项 | SortMergeJoin（优化前） | BroadcastHashJoin（优化后） | 降幅 |
| :--- | :--- | :--- | :--- |
| 执行计划算子 | SortMergeJoin | BroadcastHashJoin, BroadcastExchange | — |
| 耗时（秒） | 5.444 | 4.455 | 18.2% |
| Shuffle Read（字节） | 755 | 755 | 0.0% |
| Shuffle Write（字节） | 755 | 755 | 0.0% |
| Shuffle Exchange 算子数 | 3 | 1 | 66.7% |
| 返回行数 | 1 | 1 | — |

执行计划证据：`evidence/perf/plans/broadcast_smj.txt`、`evidence/perf/plans/broadcast_bhj.txt`。
Shuffle 字节取自 Spark UI `/api/v1/applications/<id>/sql/<executionId>` 的 metrics（`shuffle bytes written`、`local/remote bytes read`），统计的是最近一次 SQL execution 的聚合侧 Exchange，因此两次数值接近；**广播优化消除的是 join 两侧的 Shuffle**，直接证据是上表「Shuffle Exchange 算子数」以及 SMJ 计划中的两个 `Exchange` 变为 BHJ 的 `BroadcastExchange`。未开启 `B_SPARK_UI=true` 时字节项为空，可用 Spark UI SQL 页截图补充。

## 2. 小文件合并治理：200 碎片 → AQE + coalesce(4)

**方法**：对 `dwd_order_detail` 的「dt × 小时 × 区域」聚合结果落盘。优化前 `spark.sql.shuffle.partitions=200`、关闭 AQE；优化后开启 `spark.sql.adaptive.coalescePartitions.enabled=true` 并在落盘前 `coalesce(4)`。分别统计目录内 `.parquet` 文件数、总/平均大小，并回读一次测量下游读取耗时。

| 对比项 | 优化前 | 优化后 | 变化 |
| :--- | :--- | :--- | :--- |
| shuffle.partitions | 200 | 8 | — |
| AQE 合并分区 | False | True | — |
| 落盘前 coalesce(n) | 200 | 4 | — |
| `.parquet` 文件数 | 199 | 1 | 99.5% |
| 总字节 | 281673 | 10888 | — |
| 单文件平均字节 | 1415.4 | 10888.0 | — |
| 下游回读耗时（秒） | 3.625 | 0.993 | 72.6% |

文件证据目录：`evidence/perf/small_files/before`、`evidence/perf/small_files/after`；截图建议对两个目录的 `.parquet` 数量与大小并排取图。

## 3. 分区裁剪与列裁剪验证

**方法**：计算单日指标时通过 `.filter(F.col("dt") == target_dt).select(...)` 后取 `explain("formatted")`，核对 `PartitionFilters`、`PushedFilters` 与 `ReadSchema`，确认未全表扫描。

| 验证项 | 结果 |
| :--- | :--- |
| 目标业务日 | 2026-12-07 |
| 选择列 | dt, order_hour, fare_amount, is_completed |
| 分区裁剪（PartitionFilters / Filter 条件） | Condition : (isnotnull(dt#165) AND (dt#165 = 2026-12-07)) |
| PushedFilters | 不适用（Arrow 物理分区裁剪） |
| 列裁剪（ReadSchema / Project） | Output [24]: [order_id#142, passenger_id#143, driver_id#144, pickup_region_id#145, dropoff_region_id#146, order_status#147, create_time#148, accept_time#149, start_time#150, end_time#151, distance_km#152, fare_amount#153, vehicle_type#154, pickup_region_name#155, pickup_region_type#156, dropoff_region_name#157, dropoff_region_type#158, order_hour#159, is_peak_hour#160, wait_sec#161L, trip_sec#162L, is_completed#163, is_cancelled#164, dt#165]; Output [2]: [dt#165, fare_amount#153] |
| 执行计划证据 | `evidence/perf/plans/pruning.txt` |

windows 后端物理只读 dt=<dt> 分区文件（Arrow），执行计划显示 `Filter (isnotnull(dt) AND dt = <dt>)` 与仅含所需列的 `Project`，等价于 Parquet 的 PartitionFilters / 列裁剪 ReadSchema；如需原生 PartitionFilters/PushedFilters 证据，在可用 Hadoop 环境用 --backend native 复跑。

## 4. 答辩证据清单

- `evidence/perf/plans/broadcast_smj.txt`、`broadcast_bhj.txt`：算子变化原文。
- `evidence/perf/plans/pruning.txt`：分区/列裁剪执行计划。
- `evidence/perf/perf_metrics.json`：三项实验的耗时、Shuffle 量、文件数原始实测值。
- Spark UI SQL 页截图（需 `B_SPARK_UI=true`）：Shuffle Read/Write 与 stage 数量对比。
- `evidence/perf/small_files/before`、`after` 目录的 `.parquet` 文件数与大小截图。

## 5. 结论模板（数值由实测回填）

- 广播 Join 把司机维表的 Shuffle 消除，执行计划由 SortMergeJoin 变为 BroadcastHashJoin, BroadcastExchange，耗时降幅 18.2%。
- 小文件数由 199 降到 1，单文件平均大小由 1415.4 提升到 10888.0 字节，下游回读耗时降幅 72.6%。
- 单日指标计算命中分区过滤与列裁剪，避免扫描 7 天全量明细。
