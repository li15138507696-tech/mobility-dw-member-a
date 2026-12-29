"""成员 B · 第 8–10 课时：四张 ADS 主题表 + 面向前端的轻量 CSV。

依赖：先跑 build_dws.py 生成两张 DWS 汇总表；本脚本只读 DWS 与按 dt/列裁剪后的 DWD。
窗口函数 dense_rank / percent_rank、精确去重 countDistinct、等待时长分桶全部由 Spark 分布式算子完成。
"""
from __future__ import annotations

import sys
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import DataFrame, Window, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dws_ads.common import (  # noqa: E402
    ADS_SCHEMAS, DWD_COLUMNS, EVENING_PEAK, MORNING_PEAK, configure, days,
    export_csv, freeze, load, parser, read_partitioned, save, session, table_path,
)


def build_overview(region: DataFrame, dwd: DataFrame) -> DataFrame:
    """平台整体经营健康度：日单量/GMV 复用 DWS，精确去重与平均等待由 DWD 补算。"""
    reused = region.groupBy("dt").agg(
        F.sum("total_orders").alias("total_orders"),
        F.sum("completed_orders").alias("completed_orders"),
        F.sum("cancelled_orders").alias("cancelled_orders"),
        F.sum("total_gmv").alias("total_gmv"),
    )
    exact = dwd.groupBy("dt").agg(
        F.avg("wait_sec").alias("avg_wait_sec"),
        F.countDistinct("driver_id").alias("active_drivers"),
        F.countDistinct("passenger_id").alias("active_passengers"),
    )
    df = (
        reused.join(exact, "dt", "inner")
        .withColumn("completion_rate",
                    F.when(F.col("total_orders") > 0,
                           F.col("completed_orders") / F.col("total_orders")))
        .withColumn("cancel_rate",
                    F.when(F.col("total_orders") > 0,
                           F.col("cancelled_orders") / F.col("total_orders")))
        .withColumn("aov",  # 客单价 = 完单 GMV / 完单量
                    F.when(F.col("completed_orders") > 0,
                           F.col("total_gmv") / F.col("completed_orders")))
    )
    return freeze(df, ADS_SCHEMAS["ads_overview_daily"])


def build_peak_corridor(dwd: DataFrame) -> DataFrame:
    """早晚高峰通勤走廊：三种时段 × 起终点区域对，dense_rank 取各时段 Top 10。"""
    period = (
        F.when(F.col("order_hour").isin(*MORNING_PEAK), F.lit("MORNING_PEAK"))
         .when(F.col("order_hour").isin(*EVENING_PEAK), F.lit("EVENING_PEAK"))
         .otherwise(F.lit("OFF_PEAK"))
    )
    corridor_agg = (
        dwd.withColumn("period_type", period)
        .groupBy("dt", "period_type", "pickup_region_id", "pickup_region_name",
                 "dropoff_region_id", "dropoff_region_name")
        .agg(
            F.count(F.lit(1)).alias("trip_count"),
            F.avg(F.when(F.col("is_completed") == 1, F.col("fare_amount"))).alias("avg_fare"),
        )
    )
    w = Window.partitionBy("dt", "period_type").orderBy(F.col("trip_count").desc())
    df = (
        corridor_agg.withColumn("rank_in_period", F.dense_rank().over(w))
        .filter(F.col("rank_in_period") <= 10)
    )
    return freeze(df, ADS_SCHEMAS["ads_peak_corridor"])


def build_driver_tier(driver: DataFrame) -> DataFrame:
    """司机效率分层：按日 GMV 百分位划 S_HIGH(前20%) / A_MID(中60%) / B_LOW(后20%)。"""
    w = Window.partitionBy("dt").orderBy(F.col("total_gmv").desc())
    tiered = (
        driver.withColumn("pct_rank", F.percent_rank().over(w))
        .withColumn("efficiency_tier",
                    F.when(F.col("pct_rank") <= 0.2, "S_HIGH")
                     .when(F.col("pct_rank") <= 0.8, "A_MID")
                     .otherwise("B_LOW"))
    )
    df = tiered.groupBy("dt", "efficiency_tier").agg(
        F.count(F.lit(1)).alias("driver_count"),
        F.avg("total_orders").alias("avg_orders"),
        F.avg("completed_orders").alias("avg_completed_orders"),
        F.avg("total_gmv").alias("avg_gmv"),
        F.avg("avg_fare").alias("avg_fare"),
        F.sum("total_gmv").alias("total_gmv"),
    )
    return freeze(df, ADS_SCHEMAS["ads_driver_tier"])


def build_cancel_attribution(dwd: DataFrame) -> DataFrame:
    """取消归因下钻：小时 × 区域类型 × 车型 × 等待时长分桶。"""
    bucket = (
        F.when(F.col("wait_sec").isNull(), F.lit("NO_ACCEPT"))  # 未接单无等待时长
         .when(F.col("wait_sec") < 60, F.lit("<60s"))
         .when(F.col("wait_sec") < 180, F.lit("60-180s"))
         .when(F.col("wait_sec") < 300, F.lit("180-300s"))
         .otherwise(F.lit(">300s"))
    )
    df = (
        dwd.withColumn("wait_bucket", bucket)
        .groupBy("dt", "order_hour", "pickup_region_type", "vehicle_type", "wait_bucket")
        .agg(
            F.count(F.lit(1)).alias("total_orders"),
            F.sum("is_cancelled").alias("cancelled_orders"),
            F.avg("wait_sec").alias("avg_wait_sec"),
        )
        .withColumn("cancel_rate",
                    F.when(F.col("total_orders") > 0,
                           F.col("cancelled_orders") / F.col("total_orders")))
    )
    return freeze(df, ADS_SCHEMAS["ads_cancel_attribution"])


def build(s, root, ds, parts: int = 4) -> dict:
    dwd = read_partitioned(s, table_path(root, "dwd", "dwd_order_detail"), ds, DWD_COLUMNS)
    region = load(s, table_path(root, "dws", "dws_region_hour_stats"), ds)
    driver = load(s, table_path(root, "dws", "dws_driver_day_stats"), ds)
    frames = (
        ("ads_overview_daily", build_overview(region, dwd)),
        ("ads_peak_corridor", build_peak_corridor(dwd)),
        ("ads_driver_tier", build_driver_tier(driver)),
        ("ads_cancel_attribution", build_cancel_attribution(dwd)),
    )
    kept = [dwd.persist(StorageLevel.MEMORY_AND_DISK),
            region.persist(StorageLevel.MEMORY_AND_DISK),
            driver.persist(StorageLevel.MEMORY_AND_DISK)]
    out = {}
    try:
        for table, df in frames:
            p = df.persist(StorageLevel.MEMORY_AND_DISK)
            try:
                dest = table_path(root, "ads", table)
                present = save(p, dest, ds, s, parts)
                files = export_csv(p, root, table, ds)
                out[table] = {"path": str(dest), "dates": present, "csv": files}
                for d in present:
                    print(f"[ADS] {table} {d} 已落盘（coalesce={parts}）", flush=True)
            finally:
                p.unpersist()
    finally:
        for df in kept:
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
