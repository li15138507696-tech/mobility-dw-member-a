# 成员 B 答辩稿：维度建模、DWS / ADS 层与 Spark 性能调优

**角色**：核心数仓建模与 Spark 性能优化负责人
**负责目录**：`dws_ads/`、`docs/perf_tuning_report.md`
**分支**：`feat/member-b`
**演示入口**：`docs/member_b_dashboard.html`（成果看板）→ `docs/perf_tuning_report.md`（实测报告）→ `docs/答辩证据.html`（执行计划与文件数证据）

> 本文所有数值来自 2026-12-30 15:31 全量实跑（`7 天 × 8 万行 = 56 万行`）留下的证据文件，不含估算或示例值。
> 原始证据：`evidence/perf/perf_metrics.json`、`evidence/perf/plans/`、`evidence/perf/small_files/`、`evidence/b_crosscheck.json`、`evidence/dirty_data_check.json`。

---

## 一、三分钟讲述稿

### 第 1 分钟｜我这一层解决什么问题

成员 A 交付的是 `dwd_order_detail`（洁净明细）和 `dwd_order_dirty`，我**不改 A 的任何生成与清洗规则**，只消费明细。

直接从 56 万行明细算报表，每次都要全表扫描，且完单率、客单价、高峰时段这些口径散落在各处容易算歪。所以我做了**两层**：

- **DWS 轻度汇总层（2 张表）**：把明细预聚合到两个最常复用的粒度——
  - `dws_region_hour_stats`：`dt × order_hour × pickup_region_id`，含总单/完单/取消单、GMV、里程、平均等待与行程时长；
  - `dws_driver_day_stats`：`dt × driver_id`，只统计已接单记录，广播关联 `ods_driver` 日快照补齐车型与司机等级，含司机当日流水、里程、载客时长与均单价。
  - 两张表都按 `dt` 分区存 Parquet，ADS 层不再反复扫 DWD 大表，这是数仓复用价值的落点。
- **ADS 应用指标层（4 张主题表）**，每张对应一个业务问题：
  | 表 | 业务问题 | 关键算子 |
  |---|---|---|
  | `ads_overview_daily` | 平台经营健康度 | `countDistinct` 精确去重活跃司机/乘客 |
  | `ads_peak_corridor` | 高峰通勤走廊在哪 | 按 `MORNING_PEAK / EVENING_PEAK / OFF_PEAK` 分组，`dense_rank()` 取各时段 Top 10 |
  | `ads_driver_tier` | 谁高效、谁需激励 | `percent_rank()` 按日 GMV 切 `S_HIGH / A_MID / B_LOW`（20% / 60% / 20%） |
  | `ads_cancel_attribution` | 高取消率发生在什么场景 | `order_hour × pickup_region_type × vehicle_type × wait_bucket` 四维下钻 |

  6 张表 × 7 天全部产出 Parquet 分区表，并导出 42 份轻量 CSV 到 `data/export/`，供可视化与成员 C 跨层对账。

### 第 2 分钟｜怎么证明算得对、跑得稳

- **跨层零误差**：`crosscheck.py` 逐日比对 DWS 与 ADS 的 `total_gmv`（保留两位小数）、总单量、完单量、取消量，`diff` 全为空；17 项自检（4 项口径对齐 + 12 项分区/CSV 齐全 + 1 项幂等重跑）**17/17 PASS**。
- **幂等重跑**：`--dt` 按分区动态覆写，只替换实际受影响的 `dt`；同参数重跑前后文件数 113 → 113、内容哈希一致，不会追加重复数据，也不影响其他 6 天。
- **脏数据守恒**（老师 D2 要求）：`check_dirty.py` 纯只读核对 `ODS 560000 = VALID 538720 + DIRTY 21280`，脏数据占 3.8%，5 类规则全部命中，11 项 DWD 洁净度不变量通过。清洗本身是 A 的 `dwd_order_etl.py` 做的，B 只做验证，避免改坏全量数据和 C 的对账口径。
- **Windows 后端选择**：本机无匹配 `hadoop.dll`，原生 IO 会报 `UnsatisfiedLinkError`，因此固定走 PyArrow 后端按 `dt` 分区读写 Parquet，逻辑与原生后端等价。

### 第 3 分钟｜性能调优做了什么（三项可对比实验）

| 实验 | 优化前 | 优化后 | 效果 |
|---|---|---|---|
| 广播 Join | SortMergeJoin，3 个 Shuffle Exchange，5.444 s | `F.broadcast(ods_driver)` → BroadcastHashJoin + BroadcastExchange，1 个 Exchange，4.455 s | 耗时降 **18.2%**，Exchange 数降 66.7% |
| 小文件治理 | `shuffle.partitions=200`，199 个 parquet，均 1415.4 B，回读 3.625 s | AQE + `coalesce(4)`，1 个 parquet，均 10888.0 B，回读 0.993 s | 文件数降 **99.5%**，回读降 **72.6%** |
| 分区/列裁剪 | 全表扫描风险 | 单日 `filter(dt)` + `select(...)`，计划里 `Filter (isnotnull(dt) AND dt=2026-12-07)` 与 `Output [2]: [dt, fare_amount]` | 物理只读目标分区、只取所需列 |

证据链完整：`explain("formatted")` 全文在 `evidence/perf/plans/`（`broadcast_smj.txt` / `broadcast_bhj.txt` / `pruning.txt`），耗时与 Shuffle 指标取自 Spark UI REST 的 SQL metrics，文件数对比可直接看 `evidence/perf/small_files/{before,after}` 两个目录。**关于广播优化的诚实说明**：Shuffle 字节两次数值都是 755，因为 UI 采的是最近一次 execution 的聚合侧 Exchange；广播真正消除的是 join 两侧的 Shuffle，直接证据是执行计划里两个 `Exchange` 变成 `BroadcastExchange`、算子数 3→1。

---

## 二、评委可能追问的问题（备查）

**Q：为什么 DWS 只做两个粒度？**
A：按 ADS 四张表的实际扫描需求反推——区域×小时支撑高峰走廊与取消归因，司机×日支撑分层与活跃司机；再多做粒度只会增加存储和维护成本而不被复用。

**Q：`dense_rank()` 和 `percent_rank()` 为什么这么选？**
A：走廊 Top 10 要允许并列且不丢名次，用 `dense_rank()`；司机分层要按相对位置切 20/60/20 的分位，用 `percent_rank()` 比 `approxQuantile` 更直观且可解释，且都是 Spark 原生窗口算子，没有本地聚合。

**Q：怎么保证 100% 用 Spark 分布式算子？**
A：所有聚合、窗口、去重都在 DataFrame API 内完成；Python 端只做参数解析、路径与证据渲染，不把明细拉回本地算指标。

**Q：GMV 为什么能零误差？**
A：DWS 与 ADS 上游同源于 `dwd_order_detail`，GMV 统一 `SUM(CASE WHEN is_completed=1 THEN fare_amount ELSE 0 END)` 且按两位小数对齐，自检逐日比对 `diff` 为空。

**Q：幂等怎么实现？**
A：`--start-dt/--end-dt` 生成受影响 `dt` 列表，动态分区覆写只替换这些分区；重跑前后文件数、内容指纹一致。

**Q：脏数据为什么 B 不写清洗？**
A：职责边界在 A。B 用 `check_dirty.py` 做只读守恒与洁净度核验，改 A 的规则会破坏 56 万行全量数据和 C 的对账口径。老师 D2 文档 6 类脏规则，本项目覆盖 4 类并多出 `NULL_KEY_FIELD`、`UNKNOWN_REGION`，`duration`/`pax` 两类未覆盖，属 A 的生成器范围，需 A 决定是否补。

**Q：为什么没有原生 `PartitionFilters` 字样？**
A：Windows 走 Arrow 后端按 `dt` 物理分区读文件，等价证据是执行计划中的 `Filter` 条件与 `Output [2]` 列裁剪；有可用 Hadoop 环境时可 `--backend native` 复跑拿原生字样。

**Q：现场为什么没演示 Spark 重跑？**
A：当前演示机系统层拦截了 Spark 的 Python worker 子进程（`Python worker exited unexpectedly`），所有产物是 15:31 全量实跑落盘的，内容完整且自检通过；`Check Dirty`（纯 PyArrow）与成果看板可在现场直接跑，秒级出结果。

---

## 三、边界与待办（如实说明）

- 本项目是确定性合成数据，不是真实城市运营；早晚潮汐与脏数据占比是可控假设。
- 本地文件系统演示不代表生产多写者、跨表原子提交；调度上不应并发写同一 `dt` 分区。
- **待与成员 C 对齐**：`ads_cancel_attribution` 中额外增加的 `NO_ACCEPT` 等待分桶口径，以及 6 张表正式交付 C 做跨层对账的结果。
- Spark UI SQL 页真截图需 `B_SPARK_UI=true` 且 Spark 作业可运行；当前以 `docs/答辩证据.html`（真实执行计划与文件清单渲染）替代，未伪造 UI 截图。

---

## 四、演示动线（现场按顺序点）

1. 双击 `show_dashboard.cmd`（或 PyCharm 选 `Show Dashboard` 点 ▶）→ 浏览器弹出成果看板，展示 6 个 KPI、趋势图、脏数据守恒、调优对比、17 项自检清单。
2. 打开 `docs/perf_tuning_report.md` → 三组实测对比表。
3. 打开 `docs/答辩证据.html` → 执行计划算子变化、小文件 199→1 的真实文件清单，可直接截图投影。
4. 需要验证"跑得起来"时，PyCharm 选 `Check Dirty` 点 ▶，几秒出 `退出代码 0` 与守恒校验输出。
