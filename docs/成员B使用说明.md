# 成员 B 开发交付 · PyCharm 运行说明

对应方案 `b_dws_ads.md`：`dws_ads/` 工程框架、2 张 DWS、4 张 ADS、CSV 导出、3 项性能调优实验、《Spark 性能调优对比报告》与提交前自检。**不改动成员 A 的任何原有文件**，全部为新增目录/文件。

## 1. 环境准备（当前机器尚未满足，需先做）

| 依赖 | 要求 | 本机实际配置 |
| :--- | :--- | :--- |
| Java | 17 或 21 的**完整 JDK** | 系统只有 Java 8；已在 `.member-a-runtime\jdk21` 放 Temurin 21.0.13.1（含 `jdk.incubator.vector`）。运行配置用 `$PROJECT_DIR$\.member-a-runtime\jdk21` 指向它，`run_b.cmd` 也会自动设置。**注意**：PyCharm/Rider 自带的 JBR 是精简运行时，缺 `jdk.incubator.vector`，Spark 4.0 启动会报 `Module jdk.incubator.vector not found`，不能用 |
| Python | 3.12（成员 A 已验证），3.13 可用 | 本机 3.13.14，已建 `.member-a-runtime\venv` |
| pyspark 4.0.5 / pyarrow 18.1.0 / duckdb / tzdata / py4j / setuptools | `requirements-windows.txt` | 已装进上述 venv；离线包留在 `.member-a-runtime\wheels\`（本机 pip 直连镜像会 403，故用本地安装）；`.member-a-runtime\python-path.txt` 已指向该解释器，`run.cmd`/`run_b.cmd` 会自动使用 |
| 数据 | `data/warehouse/...`（被 .gitignore 忽略，clone 里没有） | 已按第 2 节生成 `sample/data` 下 2026-12-01 一天 1 万行样本（ODS 10000 = VALID 9620 + DIRTY 380）；**全量 7 天也已生成**（每天 ODS 80000 = VALID 76960 + DIRTY 3040），B 的流程已在全量口径实跑通过 |

如需重建环境（项目根目录）：

```bat
python -m venv .member-a-runtime\venv
.member-a-runtime\venv\Scripts\python.exe -m pip install --no-index --no-build-isolation --find-links .member-a-runtime\wheels -r requirements-windows.txt
.member-a-runtime\venv\Scripts\python.exe -c "import pyspark,pyarrow;print(pyspark.__version__, pyarrow.__version__)"
```

> `.idea/runConfigurations/` 使用 `$PROJECT_DIR$` 宏，`run_b.cmd` 基于 `%~dp0` 定位资源，不依赖本机绝对路径；`.idea/misc.xml`、`.idea/modules.xml`、`*.iml` 等本机 IDE 状态已加入 `.gitignore`，不会提交到仓库。

PyCharm：`File > Open` 选择本仓库根目录；`Settings > Project > Python Interpreter` 指向 `.member-a-runtime\venv\Scripts\python.exe`。`.idea/runConfigurations/` 下已备好 7 个运行配置，打开项目后直接在选择框里选用即可；它们已设置 `JAVA_HOME=$PROJECT_DIR$\.member-a-runtime\jdk21`、`PYTHONPATH=$PROJECT_DIR$`、`SPARK_LOCAL_IP=127.0.0.1` 与 `--master local[2]`。

## 2. 先造出 A 的数据（否则 B 读取会报 missing source partition）

```bat
:: 小样本（1 天 1 万行，root = sample\data）
run.cmd --dt 2026-12-01 --rows-per-day 10000 --root sample\data
:: 全量 7 天（root = data，B 的默认 root）
run.cmd --start-dt 2026-12-01 --end-dt 2026-12-07 --rows-per-day 80000
```

用样本开发时，B 的每条命令都要加 `--root sample/data`；全量用默认 `--root data`。两者不要混用。

## 3. PyCharm 运行顺序（也可等价用 `run_b.cmd`）

| 顺序 | PyCharm 运行配置 | 等价命令 | 产出 |
| :--- | :--- | :--- | :--- |
| 1 | **Build DWS** | `run_b.cmd dws_ads\build_dws.py --start-dt 2026-12-01 --end-dt 2026-12-07` | 2 张 DWS Parquet + CSV |
| 2 | **Build ADS** | `run_b.cmd dws_ads\build_ads.py --start-dt 2026-12-01 --end-dt 2026-12-07` | 4 张 ADS Parquet + CSV |
| 3 | **Crosscheck** | `run_b.cmd dws_ads\crosscheck.py --start-dt 2026-12-01 --end-dt 2026-12-07 --check-idempotent` | `evidence/b_crosscheck.json` |
| 4 | **Perf Tuning** | `run_b.cmd dws_ads\perf_tuning.py --start-dt 2026-12-01 --end-dt 2026-12-07` | `evidence/perf/perf_metrics.json` + `plans/` |
| 5 | **Render Perf Report** | `run_b.cmd dws_ads\render_perf_report.py` | `docs/perf_tuning_report.md` |
| 6 | **Check Dirty** | `run_b.cmd dws_ads\check_dirty.py --start-dt 2026-12-01 --end-dt 2026-12-07` | `evidence/dirty_data_check.json` |
| 7 | **Show Dashboard** | `run_b.cmd dws_ads\render_dashboard.py` | `docs/member_b_dashboard.html` |

**上述流程已在本机全部实跑通过**：17 项自检（含 GMV 零误差、幂等重跑）全 PASS，`docs/perf_tuning_report.md` 已由实测数据回填。提交的运行配置默认使用全量 7 天口径：先按第 2 节第二条命令生成 `data`（7 天 × 8 万行），再依次执行 1–7；调优实验取所选范围最后一天 `2026-12-07` 对比，CSV 落在 `data/export/`（6 表 × 7 天共 42 份）供成员 C 使用。若改用 1 万行样本开发，把运行配置参数临时改为 `--dt 2026-12-01 --root sample/data` 即可。`Perf Tuning` 配置里已带 `B_SPARK_UI=true`，用于从 Spark UI REST 采 Shuffle 字节；未开启时该项留空，可用 UI 截图替代。

常用参数：`--dt` 单日幂等重跑、`--start-dt/--end-dt` 日期范围、`--root` 数据根、`--backend auto|native|windows`（默认 auto：Windows 走 Arrow 本地后端，Linux/macOS 走 native）、`--parts 4` 落盘前合并的分区数。

## 4. 产出位置

```
data/warehouse/dws/dws_region_hour_stats/dt=.../*.parquet
data/warehouse/dws/dws_driver_day_stats/dt=.../*.parquet
data/warehouse/ads/{ads_overview_daily,ads_peak_corridor,ads_driver_tier,ads_cancel_attribution}/dt=.../*.parquet
data/export/<table>/dt=<dt>/<table>.csv        # 6 张表各按日一份，UTF-8 BOM 便于 Excel
evidence/perf/perf_metrics.json                 # 三项实验实测指标
evidence/perf/plans/*.txt                       # explain("formatted") 原文
evidence/perf/small_files/{before,after}/       # 小文件对比目录（跑 perf_tuning.py 时生成，不提交仓库）
evidence/b_crosscheck.json                      # 自检结果
docs/perf_tuning_report.md                      # 由实测 JSON 渲染（未跑前为「待实测」模板）
```

## 5. 与成员 C 对齐的指标口径

- **完单**：`is_completed=1`（`order_status=COMPLETED`）；**取消**：`is_cancelled=1`（`CANCELLED_*`，`TIMEOUT` 不计取消）。GMV、里程、载客时长均只累加完单记录。
- **完单率 / 取消率 / 客单价 AOV**：分别为 `完单量/总单量`、`取消量/总单量`、`总GMV/完单量`。
- **平均等待时长**：`AVG(wait_sec)`（仅已接单，`wait_sec` 非空），在 ADS 层直接从 DWD 精确计算，不做「区域小时均值的再平均」，避免加权失真。
- **活跃司机/乘客**：`countDistinct(driver_id)` / `countDistinct(passenger_id)`，Spark 精确去重（忽略 NULL）。
- **高峰时段**：`MORNING_PEAK`=7/8/9 点、`EVENING_PEAK`=17/18/19 点，其余 `OFF_PEAK`；与成员 A 冻结的 `is_peak_hour` 一致。走廊为「上车区域 × 下车区域」对，`dense_rank()` 按 `trip_count` 降序取各 `dt × period_type` 前 10（并列会并列入榜，属 dense_rank 语义）。
- **司机分层**：`percent_rank()` over `partitionBy(dt).orderBy(total_gmv desc)`，`<=0.2` 为 `S_HIGH`、`<=0.8` 为 `A_MID`、其余 `B_LOW`；`ads_driver_tier` 输出分层汇总的均单、均收等。
- **等待分桶**：`<60s`、`60-180s`、`180-300s`、`>300s`；**未接单（`wait_sec` 为空）单列 `NO_ACCEPT` 桶**，避免把它错分到 `<60s` 拉偏取消率。这是本层相对方案新增的唯一枚举值，请 C 在对账脚本里放行。
- `dws_region_hour_stats.total_gmv` 求和与 `ads_overview_daily.total_gmv` 保留 2 位小数后必须完全相等，自检脚本按此断言。

## 6. 自检清单对应实现

| 方案自检项 | 实现位置 |
| :--- | :--- |
| 全部 DWS/ADS 计算使用 Spark 分布式算子，无本地聚合 | `build_dws.py`、`build_ads.py`（`groupBy`/窗口函数/`countDistinct`；仅在 driver 侧收集按日聚合结果用于打印与断言） |
| GMV 误差为 0（2 位小数） | `crosscheck.py:gmv_and_rows()` |
| 两个 build 脚本支持 `--dt` 幂等重跑、自动合并小文件 | `common.py:save()` 动态分区覆写 + `coalesce(parts)`；`crosscheck.py:check_idempotency()` 比对重跑前后内容哈希 |
| 报告含耗时、Shuffle 量、文件数三组实测对比 | `perf_tuning.py` 采数 → `render_perf_report.py` 渲染；未实测项标「待实测」，不填示例数值 |

## 7. 常见问题

- **报 `Unsupported class file major version` / Java 相关异常**：JAVA_HOME 仍指向 Java 8。PyCharm 的 Run Configuration 环境变量里可单独加 `JAVA_HOME`。
- **`Py4JJavaError` / `UnsatisfiedLinkError: NativeIO$Windows.access0`**：本机 `HADOOP_HOME=C://winutils` 的 `hadoop.dll` 与 Spark 4.0 自带 Hadoop 版本不匹配，不能走原生 IO。`--backend auto` 在 Windows 上已固定选 `windows`（Arrow 后端）绕开它；该后端要求 `local[*]` master，PyCharm 配置已设 `local[2]`。确有可用原生 Hadoop 时才显式用 `--backend native`。
- **CSV 中文乱码**：导出为 UTF-8 BOM；PyCharm/Excel 直接打开即可。
- **计划里看不到 `PartitionFilters`**：windows 后端是物理只读 `dt=<dt>` 分区文件后由 Arrow 喂给 Spark，执行计划显示 `ExistingRDD`；要拿 Spark 原生 `PartitionFilters`/`PushedFilters` 证据，请在配置好 Hadoop 的 Linux/WSL 上用 `--backend native` 跑 `perf_tuning.py`，报告会自动注明两种情形。
