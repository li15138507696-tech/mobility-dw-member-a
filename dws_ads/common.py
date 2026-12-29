"""成员 B 公共工具：SparkSession、参数、路径、双 IO 后端与冻结口径。

沿用成员 A 的冻结契约（Asia/Shanghai、string 类型 dt 虚拟分区、动态分区覆写、
本地 Windows 无 winutils 时用 Arrow 做小批量文件传输层）。本模块不修改 A 的任何代码，
只在其 common.py 之上补充 DWS/ADS 所需能力。
"""
from __future__ import annotations

import argparse
import os
import shutil
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ods_dwd.common import days as _days, path, cols  # noqa: E402

# ---------------------------------------------------------------- 冻结口径
PEAK_HOURS = (7, 8, 9, 17, 18, 19)
MORNING_PEAK = (7, 8, 9)
EVENING_PEAK = (17, 18, 19)
WAIT_BUCKETS = ("<60s", "60-180s", "180-300s", ">300s")

DWS_SCHEMAS = {
    "dws_region_hour_stats": (
        "dt string, order_hour int, pickup_region_id string, pickup_region_name string, "
        "pickup_region_type string, total_orders bigint, completed_orders bigint, "
        "cancelled_orders bigint, total_gmv double, total_distance_km double, "
        "avg_wait_sec double, avg_trip_sec double"
    ),
    "dws_driver_day_stats": (
        "dt string, driver_id string, vehicle_type string, driver_level string, "
        "total_orders bigint, completed_orders bigint, cancelled_orders bigint, "
        "total_gmv double, total_distance_km double, total_trip_sec bigint, avg_fare double"
    ),
}
ADS_SCHEMAS = {
    "ads_overview_daily": (
        "dt string, total_orders bigint, completed_orders bigint, cancelled_orders bigint, "
        "completion_rate double, cancel_rate double, total_gmv double, aov double, "
        "avg_wait_sec double, active_drivers bigint, active_passengers bigint"
    ),
    "ads_peak_corridor": (
        "dt string, period_type string, pickup_region_id string, pickup_region_name string, "
        "dropoff_region_id string, dropoff_region_name string, trip_count bigint, "
        "avg_fare double, rank_in_period int"
    ),
    "ads_driver_tier": (
        "dt string, efficiency_tier string, driver_count bigint, avg_orders double, "
        "avg_completed_orders double, avg_gmv double, avg_fare double, total_gmv double"
    ),
    "ads_cancel_attribution": (
        "dt string, order_hour int, pickup_region_type string, vehicle_type string, "
        "wait_bucket string, total_orders bigint, cancelled_orders bigint, "
        "cancel_rate double, avg_wait_sec double"
    ),
}
TABLES = {**DWS_SCHEMAS, **ADS_SCHEMAS}

# DWD 列裁剪白名单：只读计算真正需要的列，配合 PushedFilters 减少 IO。
DWD_COLUMNS = [
    "dt", "order_id", "passenger_id", "driver_id", "pickup_region_id",
    "dropoff_region_id", "order_hour", "vehicle_type", "pickup_region_name",
    "pickup_region_type", "dropoff_region_name", "dropoff_region_type",
    "fare_amount", "distance_km", "wait_sec", "trip_sec",
    "is_completed", "is_cancelled",
]


def session(app: str = "MobilityDW_DWS_ADS", **conf) -> SparkSession:
    """与成员 A 一致的配置；AQE 合并分区默认开启，UI 由环境变量按需打开。"""
    b = (
        SparkSession.builder.appName(app)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "Asia/Shanghai")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .config("spark.ui.enabled", os.environ.get("B_SPARK_UI", "false"))
    )
    for k, v in conf.items():
        b = b.config(k, str(v))
    return b.getOrCreate()


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="成员 B：DWS/ADS 建模与性能调优")
    p.add_argument("--dt", help="单日业务日期 yyyy-MM-dd（幂等重跑入口）")
    p.add_argument("--start-dt")
    p.add_argument("--end-dt")
    p.add_argument("--root", type=Path, default=ROOT / "data",
                   help="包含 raw/ 与 warehouse/ 的根；样本用 sample/data")
    p.add_argument("--backend", choices=("auto", "native", "windows"), default="auto",
                   help="native=Spark 原生 Parquet IO；windows=Arrow 本地文件后端")
    p.add_argument("--parts", type=int, default=4, help="落盘前 coalesce 的分区数（小文件合并）")
    return p


def days(a) -> list[str]:
    return _days(a)


def table_path(root, layer: str, table: str) -> Path:
    return path(root, layer, table)


def export_path(root, table: str, dt: str) -> Path:
    """面向前端的轻量 CSV：data/export/<table>/dt=<dt>/<table>.csv"""
    return Path(root).resolve() / "export" / table / ("dt=" + dt) / (table + ".csv")


# ---------------------------------------------------------------- IO 后端
_BACKEND: str | None = None


def configure(backend: str = "auto") -> str:
    global _BACKEND
    if backend == "auto":
        # Windows 上即使有 HADOOP_HOME，其 hadoop.dll 也可能与 Spark 自带 Hadoop 版本不匹配
        # （本机 C://winutils 即如此，会抛 UnsatisfiedLinkError）。默认总走项目自带 Arrow 后端，
        # 确有可用的原生 Hadoop 环境时显式传 --backend native。
        backend = "windows" if os.name == "nt" else "native"
    _BACKEND = backend
    return backend


def backend() -> str:
    return _BACKEND or configure("auto")


def _native_load(s: SparkSession, base, ds: list[str]) -> DataFrame:
    base = Path(base)
    for d in ds:
        if not (base / ("dt=" + d)).is_dir():
            raise ValueError("missing source partition: " + str(base / ("dt=" + d)))
    return s.read.option("basePath", str(base)).parquet(
        *[str(base / ("dt=" + d)) for d in ds]
    )


def read_partitioned(s: SparkSession, base, ds: list[str], columns=None) -> DataFrame:
    """分区裁剪 + 列裁剪读取入口。

    native：读表根后 .filter(dt in ds) 让 Spark 生成 PartitionFilters，
    再 .select(columns) 生成 ReadSchema / PushedFilters，供 explain 验证。
    windows：物理只读 ds 对应分区文件，select 仍由 Spark 执行。
    """
    if backend() == "native":
        df = s.read.option("basePath", str(base)).parquet(str(Path(base).resolve()))
    else:
        from . import windows_io
        df = windows_io.load(s, base, ds)
    df = df.filter(F.col("dt").isin(list(ds)))
    if columns:
        df = df.select(*columns)
    return df


def _native_put(df: DataFrame, base, n: int = 4) -> None:
    """动态分区覆写：只替换本次结果涉及的 dt 分区。"""
    df.coalesce(n).write.mode("overwrite").partitionBy("dt").parquet(str(Path(base).resolve()))


def _native_empty(s, df: DataFrame, base, ds: list[str], present: list[str]) -> None:
    """动态覆写不会删除结果为空的旧分区，按请求日期写带类型的空分区。"""
    base = Path(base)
    for d in sorted(set(ds) - set(present)):
        dest = base / ("dt=" + d)
        if dest.exists():
            shutil.rmtree(dest)
        df.drop("dt").limit(0).coalesce(1).write.mode("overwrite").parquet(str(dest))


def _native_csv(df: DataFrame, target: Path) -> None:
    target = Path(target).resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.parent / (".tmp-" + target.stem)
    if tmp.exists():
        shutil.rmtree(tmp)
    df.coalesce(1).write.mode("overwrite").option("header", "true").csv(str(tmp))
    parts = sorted(tmp.glob("part-*.csv"))
    if len(parts) != 1:
        raise RuntimeError("unexpected csv part count: %d" % len(parts))
    parts[0].replace(target)
    shutil.rmtree(tmp)


def load(s: SparkSession, base, ds: list[str]) -> DataFrame:
    return _native_load(s, base, ds) if backend() == "native" else _windows().load(s, base, ds)


def put(df: DataFrame, base, n: int = 4) -> None:
    (_native_put if backend() == "native" else _windows().put)(df, base, n)


def empty(s, df: DataFrame, base, ds: list[str], present: list[str]) -> None:
    (_native_empty if backend() == "native" else _windows().empty)(s, df, base, ds, present)


def write_csv(df: DataFrame, target: Path) -> None:
    (_native_csv if backend() == "native" else _windows().write_csv)(df, target)


def _windows():
    from . import windows_io
    return windows_io


def save(df: DataFrame, base, ds: list[str], s: SparkSession, n: int = 4) -> list[str]:
    """落盘 + 空分区补齐 + 返回本次实际有数据的 dt 列表。"""
    present = [r["dt"] for r in df.select("dt").distinct().toLocalIterator()]
    put(df, base, n)
    empty(s, df, base, ds, present)
    return present


def export_csv(df: DataFrame, root, table: str, ds: list[str]) -> list[str]:
    """按 dt 导出轻量 CSV，--dt 重跑时只覆盖该日文件，天然幂等。"""
    out = []
    for d in ds:
        target = export_path(root, table, d)
        write_csv(df.filter(F.col("dt") == d), target)
        out.append(str(target))
    return out


def round2(col):
    return F.round(F.col(col), 2)


def freeze(df: DataFrame, ddl: str) -> DataFrame:
    """按冻结 DDL 显式 cast 并排序列，保证 Parquet schema 与数据字典完全一致。"""
    from ods_dwd.common import spec
    return df.select(*[F.col(k).cast(v).alias(k) for k, v in spec(ddl).items()])
