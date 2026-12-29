"""Compare read-back snapshots after physically running the ETL twice."""
import argparse,json
from pathlib import Path
def compare(base,one,two):
    for name in ("partitions","dimensions","dirty_reasons","checks","untouched_files"):
        assert base[name]==one[name]==two[name],f"rerun mismatch: {name}"
    assert all(base["checks"].values())
    return {"result":"PASS","business_day":"2026-12-03","other_parquet_files_byte_identical":len(base["untouched_files"]),"snapshots":["baseline.json","rerun-1.json","rerun-2.json"]}
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--evidence",type=Path,default=Path("evidence"));a=p.parse_args()
    d=a.evidence
    report=compare(*[json.loads((d/f).read_text("utf8")) for f in ("baseline.json","rerun-1.json","rerun-2.json")])
    (d/"idempotency.json").write_text(json.dumps(report,indent=2),"utf8");print(report)

