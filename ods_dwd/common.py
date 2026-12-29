"""Local Spark project utilities. Business zone is Asia/Shanghai."""
from __future__ import annotations
import argparse
from datetime import date, timedelta
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

ROOT=Path(__file__).resolve().parents[1]
RAW={"order":"orders","driver":"drivers","passenger":"passengers","region":"regions"}
SCHEMAS={
 "order":"order_id string, passenger_id string, driver_id string, pickup_region_id string, dropoff_region_id string, order_status string, create_time timestamp, accept_time timestamp, start_time timestamp, end_time timestamp, distance_km double, fare_amount double, vehicle_type string, dt string",
 "driver":"driver_id string, driver_name string, city_id string, vehicle_type string, register_date string, driver_level string, dt string",
 "passenger":"passenger_id string, city_id string, register_date string, member_level string, dt string",
 "region":"region_id string, region_name string, district_name string, region_type string, dt string"}
DERIVED="pickup_region_name string, pickup_region_type string, dropoff_region_name string, dropoff_region_type string, order_hour int, is_peak_hour int, wait_sec long, trip_sec long, is_completed int, is_cancelled int"
DIRTY=["DUPLICATE_ORDER_ID","NULL_KEY_FIELD","INVALID_FARE_OR_DIST","TIME_INVERSION","UNKNOWN_REGION"]
def cols(ddl): return [p.strip().split()[0] for p in ddl.split(",")]
def spec(ddl): return dict(x.strip().split() for x in ddl.split(","))
def session():
    return (SparkSession.builder.appName("MobilityDW_ODS_DWD")
      .config("spark.sql.sources.partitionOverwriteMode","dynamic")
      .config("spark.sql.adaptive.enabled","true")
      .config("spark.sql.shuffle.partitions","8")
      .config("spark.sql.session.timeZone","Asia/Shanghai")
      .config("spark.sql.sources.partitionColumnTypeInference.enabled","false")
      .config("spark.ui.enabled","false").getOrCreate())
def parser():
    p=argparse.ArgumentParser()
    p.add_argument("--dt");p.add_argument("--start-dt");p.add_argument("--end-dt")
    p.add_argument("--root",type=Path,default=ROOT/"data",help="contains raw/ and warehouse/; sample uses sample/data")
    return p
def days(a):
    if bool(a.dt)==bool(a.start_dt or a.end_dt) or bool(a.start_dt)!=bool(a.end_dt):
        raise SystemExit("choose --dt OR both --start-dt and --end-dt")
    d=date.fromisoformat(a.dt or a.start_dt);e=date.fromisoformat(a.dt or a.end_dt)
    if e<d:raise SystemExit("end before start")
    return [(d+timedelta(days=i)).isoformat() for i in range((e-d).days+1)]
def path(root,layer,table):
    return Path(root).resolve()/"warehouse"/layer/table
def load(s,base,ds):
    for d in ds:
        if not (Path(base)/("dt="+d)).is_dir():raise ValueError("missing source partition: "+str(Path(base)/("dt="+d)))
    return s.read.option("basePath",str(base)).parquet(*[str(Path(base)/("dt="+d)) for d in ds])
def put(df,base,n=4):
    df.coalesce(n).write.mode("overwrite").partitionBy("dt").parquet(str(base))
def write_empty_for_missing(s,df,base,ds,present):
    # Dynamic overwrite does not remove an old partition when the result is empty.
    # Replace only explicitly requested empty dates, retaining a typed schema file.
    for d in sorted(set(ds)-set(present)):
        df.drop("dt").limit(0).coalesce(1).write.mode("overwrite").parquet(str(Path(base)/("dt="+d)))

