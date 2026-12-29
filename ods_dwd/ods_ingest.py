"""Raw Parquet -> unmodified, typed ODS partitions. Keep every dirty row."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from ods_dwd.common import *
def ingest(s,root,ds):
    for table,source in RAW.items():
        data=load(s,root/"raw"/source,ds)
        expected=spec(SCHEMAS[table])
        if dict(data.dtypes)!=expected:raise ValueError(f"{table} schema: expected {expected}, got {data.dtypes}")
        put(data.select(*expected),path(root,"ods","ods_"+table))
if __name__=="__main__":
    a=parser().parse_args();s=session()
    try: ingest(s,a.root.resolve(),days(a))
    finally:s.stop()

