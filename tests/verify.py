"""Independent checks of physical Spark outputs with DuckDB (bounded aggregates only)."""
import argparse, hashlib, json
from datetime import timedelta
from pathlib import Path
import duckdb

def run(root):
    # Spark TIMESTAMP instants read by DuckDB are TIMESTAMPTZ on this build.
    con=duckdb.connect();con.execute("SET TimeZone='Asia/Shanghai'")
    for table in ("ods_order","ods_driver","ods_region","ods_passenger","dwd_order_detail","dwd_order_dirty"):
        layer=table.split("_")[0]
        pattern=(root/"warehouse"/layer/table/"dt=*"/"*.parquet").resolve().as_posix().replace("'","''")
        con.execute(f"CREATE VIEW {table} AS SELECT * FROM read_parquet('{pattern}',hive_partitioning=true,hive_types={{'dt': VARCHAR}})")
    q=lambda s: con.execute(s).fetchall()
    result={};checks={}
    for table in ["ods_order","dwd_order_detail","dwd_order_dirty"]:
        result[table]={dt:{"rows":n,"fare_cents":v,"row_xor":str(x),"row_hash_sum":str(sm)} for dt,n,v,x,sm in q(
          f"SELECT dt,count(*),coalesce(sum(round(fare_amount*100)::bigint),0),bit_xor(hash(t)),sum(hash(t)::hugeint) FROM {table} t GROUP BY dt ORDER BY dt")}
    dims={tab:{dt:n for dt,n in q(f"SELECT dt,count(*) FROM {tab} GROUP BY dt ORDER BY dt")} for tab in ["ods_driver","ods_passenger","ods_region"]}
    for tab,key in [("ods_driver","driver_id"),("ods_passenger","passenger_id"),("ods_region","region_id")]:
        checks[tab+"_unique"]=q(f"SELECT count(*)-count(distinct (dt,{key})) FROM {tab}")[0][0]==0
    stats={dt:{} for dt in result["ods_order"]}
    for day,reason,n in q("select dt,dirty_reason,count(*) from dwd_order_dirty group by all order by dt,dirty_reason"):
        stats[day][reason]=n
    checks["conservation"]=all(o["rows"]==result["dwd_order_detail"][d]["rows"]+result["dwd_order_dirty"].get(d,{}).get("rows",0)
       and o["fare_cents"]==result["dwd_order_detail"][d]["fare_cents"]+result["dwd_order_dirty"].get(d,{}).get("fare_cents",0) for d,o in result["ods_order"].items())
    checks["five_injections"]=all(x=={"DUPLICATE_ORDER_ID":n//100,"NULL_KEY_FIELD":int(n*.008),"INVALID_FARE_OR_DIST":int(n*.008),"TIME_INVERSION":int(n*.007),"UNKNOWN_REGION":int(n*.005)}
      for d,x in stats.items() for n in [result["ods_order"][d]["rows"]])
    checks["valid_ids"]=q("select count(*)=count(distinct order_id) and count(*)=count(passenger_id) and count(*)=count(pickup_region_id) from dwd_order_detail")[0][0]
    checks["latest_duplicate"]=q("select count(*) from dwd_order_dirty b join dwd_order_detail g using(dt,order_id) where b.dirty_reason='DUPLICATE_ORDER_ID' and g.create_time<=b.create_time")[0][0]==0
    checks["derived_fields"]=q("""select count(*) from dwd_order_detail where
      order_hour is distinct from hour(timezone('Asia/Shanghai',timezone('UTC',create_time::timestamp))) or
      is_peak_hour is distinct from (order_hour in (7,8,9,17,18,19))::int or
      is_completed is distinct from (order_status='COMPLETED')::int or
      is_cancelled is distinct from (order_status like 'CANCELLED%')::int or
      wait_sec is distinct from date_diff('second',create_time,accept_time) or
      trip_sec is distinct from date_diff('second',start_time,end_time)""")[0][0]==0
    checks["valid_fare_time"]=q("""select count(*) from dwd_order_detail where (is_completed=1 and
       (fare_amount<=0 or fare_amount is null or distance_km not between 0.0000001 and 300 or distance_km is null))
       or wait_sec<0 or trip_sec<0""")[0][0]==0
    checks["region_matches"]=q("""select count(*) from dwd_order_detail o left join ods_region p on
       o.dt=p.dt and o.pickup_region_id=p.region_id left join ods_region d on
       o.dt=d.dt and o.dropoff_region_id=d.region_id where p.region_id is null or d.region_id is null
       or o.pickup_region_name!=p.region_name or o.dropoff_region_name!=d.region_name
       or o.pickup_region_type!=p.region_type or o.dropoff_region_type!=d.region_type""")[0][0]==0
    peak,off=q("select sum(is_peak_hour),count(*)-sum(is_peak_hour) from dwd_order_detail")[0]
    tide=q("""select avg((pickup_region_type='RESIDENTIAL' and dropoff_region_type='CBD')::int) filter(where order_hour in(7,8,9)),
      avg((pickup_region_type='CBD' and dropoff_region_type='RESIDENTIAL')::int) filter(where order_hour in(17,18,19)) from dwd_order_detail""")[0]
    ratio=(peak/6)/(off/18); checks["peak_demand"]=2.5<=ratio<=3
    checks["tidal_routes"]=all(x>.7 for x in tide);checks["dimension_sizes"]=all(all(n==size for n in dims[t].values()) for t,size in [("ods_driver",6000),("ods_region",40),("ods_passenger",50000)])
    return dict(partitions=result,dimensions=dims,dirty_reasons=stats,peak_ratio=ratio,morning_tide=tide[0],evening_tide=tide[1],checks=checks)
def partition_bytes(root,excluded):
    out={}
    for p in sorted((root/"warehouse"/"dwd").rglob("*.parquet")):
        if p.parent.name!="dt="+excluded:out[str(p.relative_to(root)).replace(chr(92),"/")]=hashlib.sha256(p.read_bytes()).hexdigest()
    return out
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--root",type=Path,default=Path("data"));p.add_argument("--output",type=Path,required=True);p.add_argument("--exclude-dt",default="2026-12-03")
    a=p.parse_args();v=run(a.root.resolve());v["untouched_files"]=partition_bytes(a.root.resolve(),a.exclude_dt)
    a.output.parent.mkdir(parents=True,exist_ok=True);a.output.write_text(json.dumps(v,indent=2,ensure_ascii=False),"utf8")
    print(v["checks"]);assert all(v["checks"].values()),"quality checks failed"

