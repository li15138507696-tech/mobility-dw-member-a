"""Authoritative Member-A cleansing, only rewrites the requested dt partitions."""
from pathlib import Path
import json,sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from ods_dwd.common import *
from pyspark.sql import Window
from pyspark import StorageLevel

def classify(o,r):
    c=F.col; complete=c("order_status")=="COMPLETED"
    # Primary clock: latest create_time; reproducible tie-break over the full input.
    # NULL id has no identity, so NULLs must never be marked duplicate.
    signature=F.to_json(F.struct(*[c(x) for x in cols(SCHEMAS["order"])]),options={"ignoreNullFields":"false"})
    w=Window.partitionBy("order_id").orderBy(c("create_time").desc_nulls_last(),signature.desc())
    o=o.withColumn("_rank",F.row_number().over(w))
    for role in ("pickup","dropoff"):
        rk=role+"_region_id"
        dim=r.select("dt",c("region_id").alias(rk),c("region_name").alias(role+"_region_name"),c("region_type").alias(role+"_region_type"))
        o=o.join(F.broadcast(dim),["dt",rk],"left")
    def missing(k):return c(k).isNull()|(F.length(F.trim(c(k)))==0)
    invalid=complete & (c("fare_amount").isNull()|c("distance_km").isNull()|F.isnan("fare_amount")|F.isnan("distance_km")|(c("fare_amount")<=0)|(c("distance_km")<=0)|(c("distance_km")>300))
    badtime=(c("end_time")<c("start_time"))|(c("accept_time")<c("create_time"))|(c("start_time")<c("accept_time"))
    unknown=c("pickup_region_name").isNull()|c("dropoff_region_name").isNull()
    return o.withColumn("dirty_reason",F.when(~missing("order_id")&(c("_rank")>1),DIRTY[0])
        .when(missing("order_id")|missing("passenger_id")|missing("pickup_region_id"),DIRTY[1])
        .when(invalid,DIRTY[2]).when(badtime,DIRTY[3]).when(unknown,DIRTY[4])).drop("_rank")

def clean(s,root,ds):
    c=F.col
    o=load(s,path(root,"ods","ods_order"),ds);r=load(s,path(root,"ods","ods_region"),ds)
    if r.groupBy("dt","region_id").count().where("count != 1").limit(1).count():raise ValueError("nonunique region dimension key")
    # Input contract: business-date-encoded order IDs do not recur on different dates.
    if len(ds)>1 and o.where("order_id is not null").groupBy("order_id").agg(F.countDistinct("dt").alias("n")).where("n>1").limit(1).count():
        raise ValueError("cross-date order IDs violate frozen business partition contract")
    t=classify(o,r).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        good=(t.where(c("dirty_reason").isNull()).drop("dirty_reason")
          .withColumn("order_hour",F.hour("create_time"))
          .withColumn("is_peak_hour",F.col("order_hour").isin(7,8,9,17,18,19).cast("int"))
          .withColumn("wait_sec",c("accept_time").cast("long")-c("create_time").cast("long"))
          .withColumn("trip_sec",c("end_time").cast("long")-c("start_time").cast("long"))
          .withColumn("is_completed",(c("order_status")=="COMPLETED").cast("int"))
          .withColumn("is_cancelled",c("order_status").like("CANCELLED%").cast("int"))
          .select(*(cols(SCHEMAS["order"])+cols(DERIVED))))
        bad=t.where(c("dirty_reason").isNotNull()).select(*(cols(SCHEMAS["order"])+["dirty_reason"]))
        # Only day-level aggregates are streamed to the driver, never order-level records.
        counts={}
        for row in t.groupBy("dt","dirty_reason").count().toLocalIterator():
            counts.setdefault(row.dt,{})[row.dirty_reason or "VALID"]=row["count"]
        source={row.dt:row["count"] for row in o.groupBy("dt").count().toLocalIterator()}
        for d in ds:
            assert source.get(d,0)==sum(counts.get(d,{}).values()),"source conservation failed"
        for table,df,label in [("dwd_order_detail",good,True),("dwd_order_dirty",bad,False)]:
            dest=path(root,"dwd",table);put(df,dest)
            present=[d for d,x in counts.items() if any((k=="VALID")==label and v>0 for k,v in x.items())]
            write_empty_for_missing(s,df,dest,ds,present)
        for d in ds:
            rows=counts.get(d,{}); valid=rows.get("VALID",0);dirty=sum(v for k,v in rows.items() if k!="VALID")
            print(f'{d}: ODS {source.get(d,0)} = VALID {valid} + DIRTY {dirty}',flush=True)
    finally:t.unpersist()
if __name__=="__main__":
    a=parser().parse_args();s=session()
    try:clean(s,a.root.resolve(),days(a))
    finally:s.stop()

