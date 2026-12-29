"""Project entry point. Spark runs locally unless a master is provided."""
import argparse,sys
from pathlib import Path
from ods_dwd.common import *
from data_gen.generate_data import generate
from ods_dwd.ods_ingest import ingest
from ods_dwd.dwd_order_etl import clean
if __name__=="__main__":
    p=parser();p.add_argument("--rows-per-day",type=int,default=80000);p.add_argument("--seed",type=int,default=81)
    a=p.parse_args();s=session()
    try:
        root=a.root.resolve();ds=days(a)
        generate(s,root,ds,a.rows_per_day,a.seed);ingest(s,root,ds);clean(s,root,ds)
    finally:s.stop()

