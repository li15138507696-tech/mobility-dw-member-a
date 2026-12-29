# 出行主题数仓 · 成员 A 交接
提供 2026-12-01 至 12-07 的 7 天合成出行仓库，以及单独的 1 万行团队样本。**无需先安装 Spark 即可读取已生成的 Parquet、报告、数据字典与验收截图。** 项目根在 Windows 使用 `D:\daima\saprk`。

## Windows 实机入口
- 查结果：运行 `verify.cmd`，对 7 天交付 Parquet 做独立核验；结果在 `evidence/windows-verification.json`。
- 重建：`run.cmd` 重建 1 万行样本；`run.cmd --start-dt 2026-12-01 --end-dt 2026-12-07` 重建全量；`run.cmd etl --dt 2026-12-03` 单日重跑 DWD。均仅操作所选 root 下的目标分区。
- 本机为 Java 17、PySpark 4.0.5、PyArrow 18.1.0；不更改系统 HADOOP_HOME。在此设备已配置隔离依赖。将交付包复制到其他 Windows 时，准备 Java 17/21、Python 3.12，运行 `setup_windows.cmd` 再用上述入口。
- `run_windows.py` 重用原来的 Spark DataFrame、窗口去重、两次广播连接和动态覆盖配置。针对 Windows 缺少原生 Hadoop DLL，只替换本地磁盘读写：每个 Spark 分区任务用 Arrow 按最多 2,048 行/批处理、按日换入完成的临时分区，不将订单集中到 driver。标准 Hadoop/Spark 入口仍为 `run.py` 与分步脚本，原样使用 Spark 原生 `mode("overwrite").partitionBy("dt")`。
- `evidence/` 保存 Spark 4.0.1 标准后端验证，`evidence/windows/` 用于 Windows 4.0.5 本机入口实测日志。图中初始/重跑数据按实际金额及文件验收生成，并非设计目标。

## 从哪里开始
| 使用者 | 文件或目录 | 用途 |
|---|---|---|
| B（DWS/ADS）| `sample/data/warehouse/dwd/dwd_order_detail/dt=2026-12-01/` | 直接读取样本；全量同结构位于 `data/warehouse/dwd` |
| C（核对）| `docs/清洗报告.md`、`evidence/` | 行数/金额、各原因、两次重跑与其他分区未受影响的证据 |
| 全体 | `docs/data_dictionary.md` | 4 ODS、2 DWD 的字段、类型、示例与分区 |
| 答辩 | `docs/答辩提纲.md`、`evidence/idempotency.png` | 演示“产生、分流、守恒、重跑” |

## 执行（项目根目录）
已验证 Python 3.12、PySpark 4.0.1、Java 21。先安装可用的 **Java 17/21** 并设置 JAVA_HOME；Python 虚拟环境中执行 `python -m pip install -r requirements.txt`。Windows 原生 Spark 写 Parquet 还依赖与所选 Hadoop 版本匹配的本地 Hadoop 组件；已有 WSL 的机器可直接在 WSL 使用同一份项目，避免 Windows winutils 兼容问题。本项目不下载不明来源的二进制文件。生产集群可显式设置 master、并行度与内存；本地开发建议 local[2] 至 local[4]。
```powershell
# 首次演示：项目命令行默认单日样本。准备好 Python 与 JVM 后：
.\run.cmd
# 全量重建；仅覆盖所列业务日期
.\run.cmd --start-dt 2026-12-01 --end-dt 2026-12-07 --rows-per-day 80000
# 单独按日重跑 DWD，无需重建 ODS
python ods_dwd/dwd_order_etl.py --dt 2026-12-03
```
在 Linux / WSL 运行同等全流程：`python run.py --start-dt 2026-12-01 --end-dt 2026-12-07 --rows-per-day 80000`。可选 `--root` 指向独立输出目录，默认 data；不要让样本与全量复用同一 root。保留默认 seed=81 可复现实例。
```sh
# 分步运行；生成器生成 raw/{orders,drivers,passengers,regions} 的原始 Parquet。
python data_gen/generate_data.py --dt 2026-12-01 --rows-per-day 10000 --root sample/data
python ods_dwd/ods_ingest.py --dt 2026-12-01 --root sample/data
python ods_dwd/dwd_order_etl.py --dt 2026-12-01 --root sample/data
```
## 独立验收（使用 DuckDB 读取实际落盘数据）
```sh
python -m pip install -r tests/requirements.txt
python tests/verify.py --output evidence/baseline.json
python ods_dwd/dwd_order_etl.py --dt 2026-12-03
python tests/verify.py --output evidence/rerun-1.json
python ods_dwd/dwd_order_etl.py --dt 2026-12-03
python tests/verify.py --output evidence/rerun-2.json
python tests/compare.py
```
取单日明细时，从表根按 dt 过滤以保留虚拟的分区列；Spark 读取 Parquet 通常会推断 dt 为 date，使用 `spark.sql.sources.partitionColumnTypeInference.enabled=false` 保持冻结的 string 类型。Spark 查询前设置 `spark.sql.session.timeZone=Asia/Shanghai`。目录中的原始 INT96 时间戳按 UTC 表示瞬时值；跨引擎读取时转换到业务时区再计算小时。

### 设计要点
- 数据规模指**物理源行**，包括人为复制的 1%；每天快照为 40 个区域、6,000 名司机、50,000 名乘客，不能跨日求和当唯一实体数。
- 订单 ID 自带业务日，跨日重复 ID 不属于此契约；批量发现则拒绝而非让单日与多日回刷不一致。重复时间相同用稳定整行键破平；本批重复记录晚 1 秒。稀疏/空日期不代表删除历史分区，缺源会显式报错。
- 冻结高峰小时为 [7,8,9,17,18,19]，即早 07:00–09:59、晚 17:00–19:59。指标用平均每高峰小时单量 / 平峰小时单量，不用高峰总量比平峰总量。
- 首先为全部订单识别重复、关键缺失、完单实付/里程、时间、区域等原因；优先级见字典。区域仅 40 行/天并先验证键唯一，两次广播左关联不扩大基数。
- 所有数据均为合成，不涉及真实行踪；没有公网服务、上传或外部数据依赖。局部任务失败可按同一 dt 重跑，本示例不提供跨表 ACID 或并发写保证。

