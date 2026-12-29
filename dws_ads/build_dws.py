"""成员 B · 第 4–7 课时：两张 DWS 轻度汇总表。

输入：成员 A 冻结的 dwd_order_detail（按 dt 分区）+ ods_driver 日快照维表。
输出：data/warehouse/dws/<table>/dt=.../*.parquet，以及 data/export/<table>/dt=.../*.csv。
全部计算使用 Spark 分布式算子；支持 --dt 幂等重跑，落盘前 coalesce 治理小文件。
"""
from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql import DataFrame, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dws_ads.common import (  # noqa: E402
    DWD_COLUMNS, DWS_SCHEMAS, configure, days, export_csv, freeze, load,
    parser, read_partitioned, save, session, table_path,
)


def build_region_hour(dwd: DataFrame) -> DataFrame:
    """粒度 dt × order_hour × pickup_region_id；区域名/类型已在 DWD 补齐，无需回扫维表。"""
    keys = ["dt", "order_hour", "pickup_region_id", "pickup_region_name", "pickup_region_type"]
    done = F.col("is_completed") == 1
    agg = (
        dwd.groupBy(*keys)
        .agg(
            F.count(F.lit(1)).alias("total_orders"),
            F.sum("is_completed").alias("completed_orders"),
            F.sum("is_cancelled").alias("cancelled_orders"),
            # 完单实付 / 里程：未完单按 0 计入，保证与 ADS 的 GMV 零误差
            F.sum(F.when(done, F.col("fare_amount")).otherwise(F.lit(0.0))).alias("total_gmv"),
            F.sum(F.when(done, F.col("distance_km")).otherwise(F.lit(0.0))).alias("total_distance_km"),
            F.avg("wait_sec").alias("avg_wait_sec"),  # 已接单订单的平均等待秒数
            F.avg(F.when(done, F.col("trip_sec"))).alias("avg_trip_sec"),
        )
    )
    return freeze(agg, DWS_SCHEMAS["dws_region_hour_stats"])


def build_driver_day(dwd: DataFrame, driver_dim: DataFrame) -> DataFrame:
    """粒度 dt × driver_id；仅已接单记录，广播关联 ods_driver 补齐司机等级。"""
    # driver_id 非空且 wait_sec 非空（= 已接单），与 A 的 wait_sec 口径一致
    accepted = dwd.where(F.col("driver_id").isNotNull() & F.col("wait_sec").isNotNull())
    dim = (
        driver_dim.select(
            "dt", "driver_id",
            F.col("vehicle_type").alias("dim_vehicle_type"),
            "driver_level",
        )
        .groupBy("dt", "driver_id")
        .agg(F.max("dim_vehicle_type").alias("dim_vehicle_type"),
             F.max("driver_level").alias("driver_level"))
    )
    done = F.col("is_completed") == 1
    agg = (
        accepted.groupBy("dt", "driver_id")
        .agg(
            F.count(F.lit(1)).alias("total_orders"),
            F.sum("is_completed").alias("completed_orders"),
            F.sum("is_cancelled").alias("cancelled_orders"),
            F.sum(F.when(done, F.col("fare_amount")).otherwise(F.lit(0.0))).alias("total_gmv"),
            F.sum(F.when(done, F.col("distance_km")).otherwise(F.lit(0.0))).alias("total_distance_km"),
            F.sum(F.when(done, F.col("trip_sec")).otherwise(F.lit(0))).alias("total_trip_sec"),
            F.max("vehicle_type").alias("order_vehicle_type"),
        )
        .join(F.broadcast(dim), ["dt", "driver_id"], "left")  # 调优实验 1 的广播点
        .withColumn("vehicle_type", F.coalesce("dim_vehicle_type", "order_vehicle_type"))
        .withColumn("avg_fare", F.when(F.col("completed_orders") > 0,
                                      F.col("total_gmv") / F.col("completed_orders")))
        .drop("dim_vehicle_type", "order_vehicle_type")
    )
    return freeze(agg, DWS_SCHEMAS["dws_driver_day_stats"])


def build(s, root, ds, parts: int = 4) -> dict:
    # 分区裁剪 + 列裁剪：只读请求日期与 DWS/ADS 真正需要的列
    dwd = read_partitioned(s, table_path(root, "dwd", "dwd_order_detail"), ds, DWD_COLUMNS)
    driver_dim = load(s, table_path(root, "ods", "ods_driver"), ds)
    from pyspark import StorageLevel
    out = {}
    frames = (
        ("dws_region_hour_stats", build_region_hour(dwd)),
        ("dws_driver_day_stats", build_driver_day(dwd, driver_dim)),
    )
    persisted = [(name, df.persist(StorageLevel.MEMORY_AND_DISK)) for name, df in frames]
    try:
        for table, df in persisted:
            dest = table_path(root, "dws", table)
            present = save(df, dest, ds, s, parts)
            files = export_csv(df, root, table, ds)
            out[table] = {"path": str(dest), "dates": present, "csv": files}
            for d in present:
                print(f"[DWS] {table} {d} 已落盘（coalesce={parts}）", flush=True)
    finally:
        for _, df in persisted:
            df.unpersist()
    return out


if __name__ == "__main__":
    a = parser().parse_args()
    configure(a.backend)
    s = session()
    try:
        build(s, a.root.resolve(), days(a), a.parts)
    finally:
        s.stop()
