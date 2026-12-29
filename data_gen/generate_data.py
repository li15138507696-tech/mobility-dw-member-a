"""Generate deterministic raw Parquet; no private data, Python UDFs or driver-sized order lists."""
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from ods_dwd.common import RAW,SCHEMAS,cols,days,parser,session,put
from pyspark.sql import functions as F

def idfmt(prefix,n):return F.concat(F.lit(prefix),F.lpad(n.cast("string"),7,"0"))
def pick(arr,n):return F.element_at(F.array(*[F.lit(x) for x in arr]),(n+1).cast("int"))
TYPES=["EXPRESS","COMFORT","PREMIER"]
RT=["CBD","RESIDENTIAL","HUB","SUBURB"]
def generate(s,root,ds,n=80000,seed=81):
    if not (100<=n<=10000000):raise ValueError("rows/day must be 100..10000000")
    dates=s.createDataFrame([(d,) for d in ds],"dt string")
    def h(key,*names):return F.xxhash64(F.lit(seed),F.lit(key),*[F.col(c) for c in names])
    def mod(key,k,*names):return F.pmod(h(key,*names),F.lit(k))
    def gen_dim(tab,size,expr):
        df=s.range(size).select(*[v.alias(k) for k,v in expr.items()]).crossJoin(F.broadcast(dates))
        put(df.select(*cols(SCHEMAS[tab])),root/"raw"/RAW[tab])
    i=F.col("id");veh=pick(TYPES,i%3)
    gen_dim("region",40,dict(region_id=idfmt("R",i),region_name=F.concat(pick(["商圈","社区","枢纽","郊区"],i%4),F.lpad(i.cast("string"),2,"0")),district_name=pick(["东区","南区","西区","北区","中区"],i%5),region_type=pick(RT,i%4)))
    reg=F.date_format(F.date_add(F.lit("2020-01-01").cast("date"),(i%1500).cast("int")),"yyyy-MM-dd")
    gen_dim("driver",6000,dict(driver_id=idfmt("D",i),driver_name=idfmt("司机",i),city_id=F.lit("C01"),vehicle_type=veh,register_date=reg,driver_level=pick(["BRONZE","SILVER","GOLD"],i%3)))
    gen_dim("passenger",50000,dict(passenger_id=idfmt("P",i),city_id=F.lit("C01"),register_date=reg,member_level=pick(["STANDARD","SILVER","GOLD","PLATINUM"],i%4)))
    # Mutually exclusive allocations. n denotes physical rows including duplicate extras.
    dup=n//100; unique=n-dup; null=int(n*0.008); inv=int(n*0.008); tim=int(n*0.007); unk=int(n*0.005)
    df=s.range(n).crossJoin(F.broadcast(dates)).withColumn("seq",F.when(i>=unique,i-unique).otherwise(i))
    def m(key,k):return mod(key,k,"seq","dt")
    seq=F.col("seq");rare=seq-dup
    nullp=(rare>=0)&(rare<null); invalid=(rare>=null)&(rare<null+inv)
    timebad=(rare>=null+inv)&(rare<null+inv+tim); unknown=(rare>=null+inv+tim)&(rare<null+inv+tim+unk)
    # Map 6 peak hours to 11 slots/hour; 18 other hours to 4 slots/hour = 2.75x.
    slot=m("slot",138);hour=F.when(slot<66,pick([7,8,9,17,18,19],F.floor(slot/11))).otherwise(pick([0,1,2,3,4,5,6,10,11,12,13,14,15,16,20,21,22,23],F.floor((slot-66)/4)))
    df=df.withColumn("hour",hour)
    tide=(m("flow",100)<78)&F.col("hour").isin(7,8,9,17,18,19);morning=F.col("hour").isin(7,8,9)
    p=F.when(tide,m("home_zone",10)*4+F.when(morning,1).otherwise(0)).otherwise(m("pzone",40))
    q=F.when(tide,m("work_zone",10)*4+F.when(morning,0).otherwise(1)).otherwise(m("qzone",40))
    status=F.when(invalid|timebad,"COMPLETED").when(m("status",100)<84,"COMPLETED").when(m("status",100)<92,"CANCELLED_PASSENGER").when(m("status",100)<97,"CANCELLED_DRIVER").otherwise("TIMEOUT")
    df=df.withColumn("order_status",status)
    complete=F.col("order_status")=="COMPLETED"
    accept=complete|(F.col("order_status")=="CANCELLED_DRIVER")|((F.col("order_status")=="CANCELLED_PASSENGER")&(m("has-driver",2)==1))
    # Use a +1 second update on the extra copy (seconds restricted to 0..58).
    t=F.unix_timestamp("dt","yyyy-MM-dd")+F.col("hour")*3600+m("minute",60)*60+m("second",59)+F.when(i>=unique,1).otherwise(0)
    a=t+30+m("wait",600);start=a+30+m("start",300);end=start+120+m("trip",4800)
    driver=m("driver",6000);v=pick(TYPES,driver%3);dist=F.round(0.5+m("dist",4900)/100,2)
    invalid_type=seq%3;null_type=seq%3
    ex=dict(order_id=F.when(~(nullp&(null_type==0)),F.concat(F.regexp_replace("dt","-",""),idfmt("O",seq))),
      passenger_id=F.when(~(nullp&(null_type==1)),idfmt("P",m("rider",50000))),driver_id=F.when(accept,idfmt("D",driver)),
      pickup_region_id=F.when(~(nullp&(null_type==2)),F.when(unknown,F.lit("R_UNKNOWN")).otherwise(idfmt("R",p))),
      dropoff_region_id=idfmt("R",q),order_status=F.col("order_status"),create_time=t.cast("timestamp"),
      accept_time=F.when(accept,F.when(timebad&(seq%2==0),t-1).otherwise(a).cast("timestamp")),
      start_time=F.when(complete,start.cast("timestamp")),end_time=F.when(complete,F.when(timebad&(seq%2==1),start-1).otherwise(end).cast("timestamp")),
      distance_km=F.when(complete,F.when(invalid&(invalid_type==1),0.).when(invalid&(invalid_type==2),301.).otherwise(dist)).cast("double"),
      fare_amount=F.when(complete,F.when(invalid&(invalid_type==0),-1.).otherwise(F.round(8.+dist*(2.+driver%3),2))).cast("double"),vehicle_type=v,dt=F.col("dt"))
    put(df.select(*[ex[k].alias(k) for k in cols(SCHEMAS["order"])]),root/"raw"/"orders")
if __name__=="__main__":
    p=parser();p.add_argument("--rows-per-day",type=int,default=80000);p.add_argument("--seed",type=int,default=81);a=p.parse_args()
    s=session()
    try:generate(s,a.root.resolve(),days(a),a.rows_per_day,a.seed)
    finally:s.stop()

