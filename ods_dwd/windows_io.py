"""Project-local option for Windows Spark without native Hadoop. DataFrame transforms unchanged.
Single-driver local mode only; Arrow reads/writes per task in bounded batches.
A temporary per-table staging dir allows partition replacement after job success.
"""
import os, shutil, tempfile, uuid
from datetime import timezone
from pathlib import Path
from pyspark.sql import types as T
from .common import SCHEMAS, RAW, DERIVED, spec

def load(s,base,ds):
    import pyarrow.parquet as pq
    base=Path(base);table=base.name
    k=next((k for k,v in RAW.items() if v==table or "ods_"+k==table),None)
    if k is None:raise ValueError("invalid portable input table: "+table)
    ddl=SCHEMAS[k];ks=list(spec(ddl));files=[]
    for d in ds:
        parts=sorted((base/("dt="+d)).glob("*.parquet"))
        if not parts:raise ValueError("missing partition: "+d)
        files.extend(str(p) for p in parts)
    def rows(fn):
        from pathlib import Path
        from datetime import timezone
        import pyarrow.parquet as pq
        keys=[k for k in ks if k!="dt"];day=Path(fn).parent.name[3:]
        for batch in pq.ParquetFile(fn,coerce_int96_timestamp_unit="us").iter_batches(batch_size=2048,columns=keys):
            for record in batch.to_pylist():
                for k in ("create_time","accept_time","start_time","end_time"):
                    v=record.get(k)
                    if v is not None and v.tzinfo is None:record[k]=v.replace(tzinfo=timezone.utc)
                record["dt"]=day;yield tuple(record[k] for k in ks)
    return s.createDataFrame(s.sparkContext.parallelize(files,min(4,len(files))).flatMap(rows),ddl)

def put(df,base,n=4):
    from pyspark import TaskContext
    if not df.sparkSession.sparkContext.master.startswith("local"):raise ValueError("Windows Arrow backend requires a local master")
    base=Path(base).resolve();base.mkdir(parents=True,exist_ok=True)
    stage=Path(tempfile.mkdtemp(prefix=".staging-",dir=base));tmp=str(stage)
    types=dict(df.dtypes);keys=[k for k in df.columns if k!="dt"]
    def write_partition(index,records):
        import uuid,datetime
        from pathlib import Path
        import pyarrow as pa,pyarrow.parquet as pq
        tm={"string":pa.string(),"double":pa.float64(),"timestamp":pa.timestamp("us"),"int":pa.int32(),"bigint":pa.int64()}
        sch=pa.schema([(k,tm[types[k]]) for k in keys])
        writers={};buffers={}
        def flush(day):
            if not buffers[day]:return
            writers[day].write_table(pa.Table.from_pylist(buffers[day],schema=sch));buffers[day].clear()
        try:
            for row in records:
                day=row.dt;assert datetime.date.fromisoformat(day).isoformat()==day
                if day not in writers:
                    p=Path(tmp)/("dt="+day);p.mkdir(exist_ok=True)
                    fn=p/("part-%04d-%s.parquet"%(index,uuid.uuid4().hex))
                    writers[day]=pq.ParquetWriter(str(fn),sch,compression="snappy",use_deprecated_int96_timestamps=True)
                    buffers[day]=[]
                r=row.asDict();r.pop("dt")
                for k in keys:
                    if types[k]=="timestamp" and r[k] is not None:r[k]=r[k].astimezone(datetime.timezone.utc).replace(tzinfo=None)
                buffers[day].append(r)
                if len(buffers[day])>=2048:flush(day)
            for d in writers:flush(d)
        finally:
            for f in writers.values():f.close()
        yield index
    try:
        df.coalesce(n).rdd.mapPartitionsWithIndex(write_partition).count()
        for d in sorted(stage.glob("dt=*")):
            dest=base/d.name;old=stage/("old-"+d.name)
            if dest.exists():dest.rename(old)
            try:d.rename(dest)
            except Exception:
                if old.exists():old.rename(dest)
                raise
    finally:shutil.rmtree(stage,ignore_errors=True)

def empty(s,df,base,ds,present):
    import pyarrow as pa,pyarrow.parquet as pq
    from datetime import date
    tm={"string":pa.string(),"double":pa.float64(),"timestamp":pa.timestamp("us"),"int":pa.int32(),"bigint":pa.int64()}
    sch=pa.schema([(k,tm[v]) for k,v in df.dtypes if k!="dt"])
    for day in set(ds)-set(present):
        assert date.fromisoformat(day).isoformat()==day
        dest=Path(base)/("dt="+day);dest.mkdir(parents=True,exist_ok=True)
        name="empty-"+uuid.uuid4().hex+".parquet";p=dest/name
        pq.write_table(pa.Table.from_batches([],schema=sch),p,compression="snappy")
        for old in dest.glob("*.parquet"):
            if old!=p:old.unlink()
