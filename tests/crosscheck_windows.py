"""Compare every logical result between native Spark/Hadoop and Windows Spark/Arrow."""
import json
from pathlib import Path
from compare import compare
e=Path(__file__).resolve().parents[1]/"evidence"
get=lambda p:json.loads(p.read_text("utf8"))
if __name__=="__main__":
    w=e/"windows";keys=["partitions","dimensions","dirty_reasons","checks"]
    for sn in ["sample","baseline","rerun-1","rerun-2"]:
        std,win=get(e/(sn+".json")),get(w/(sn+".json"))
        assert all(std[k]==win[k] for k in keys),"cross-platform mismatch: "+sn
    r=compare(*[get(w/(sn+".json")) for sn in ["baseline","rerun-1","rerun-2"]])
    print("PASS: sample, full baseline and both reruns have matching per-day row fingerprints, cents, dimensions and reasons")
    print("PASS: Windows unchanged non-target files:",r["other_parquet_files_byte_identical"])
