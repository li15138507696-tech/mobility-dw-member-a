"""成员 B 提交前自检：跨层对账、分区覆盖、CSV 导出与 --dt 幂等重跑。

对应 b_dws_ads.md 自检清单：
  1. DWS 与 ADS 全部由 Spark 分布式算子产出（见 build_dws.py / build_ads.py）；
  2. dws_region_hour_stats.total_gmv 与 ads_overview_daily.total_gmv 误差为 0（保留 2 位小数）；
  3. 6 张表的 dt 分区与 CSV 齐全；
  4. --check-idempotent 时对同一 dt 重跑两次，比对落盘内容哈希。
"""
from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dws_ads.common import (  # noqa: E402
    ADS_SCHEMAS, DWS_SCHEMAS, ROOT, configure, days, export_path, load,
    parser, session, table_path,
)


def gmv_and_rows(s, root, ds) -> list[dict]:
    """按 dt 对账：GMV（2 位小数）、单量、完单量、取消量。"""
    region = load(s, table_path(root, "dws", "dws_region_hour_stats"), ds)
    overview = load(s, table_path(root, "ads", "ads_overview_daily"), ds)
    dws = region.groupBy("dt").agg(
        F.round(F.sum("total_gmv"), 2).alias("dws_total_gmv"),
        F.sum("total_orders").alias("dws_total_orders"),
        F.sum("completed_orders").alias("dws_completed_orders"),
        F.sum("cancelled_orders").alias("dws_cancelled_orders"),
    )
    ads = overview.select(
        "dt",
        F.round(F.col("total_gmv"), 2).alias("ads_total_gmv"),
        F.col("total_orders").alias("ads_total_orders"),
        F.col("completed_orders").alias("ads_completed_orders"),
        F.col("cancelled_orders").alias("ads_cancelled_orders"),
    )
    pairs = (
        ("total_gmv", "dws_total_gmv", "ads_total_gmv"),
        ("total_orders", "dws_total_orders", "ads_total_orders"),
        ("completed_orders", "dws_completed_orders", "ads_completed_orders"),
        ("cancelled_orders", "dws_cancelled_orders", "ads_cancelled_orders"),
    )
    j = dws.join(ads, "dt", "outer")
    checks = []
    for name, a, b in pairs:
        bad = j.where(F.col(a).isNull() | F.col(b).isNull() | (F.col(a) != F.col(b)))
        rows = [r.asDict() for r in bad.toLocalIterator()]
        checks.append({"name": "cross_layer_" + name, "passed": not rows, "diff": rows})
    return checks


def partitions_and_csv(root, ds) -> list[dict]:
    checks = []
    for layer, tables in (("dws", DWS_SCHEMAS), ("ads", ADS_SCHEMAS)):
        for t in tables:
            missing_parquet, missing_csv = [], []
            for d in ds:
                part = table_path(root, layer, t) / ("dt=" + d)
                if not list(part.glob("*.parquet")):
                    missing_parquet.append(str(part))
                if not export_path(root, t, d).is_file():
                    missing_csv.append(str(export_path(root, t, d)))
            checks.append({"name": t + "_parquet_partitions", "passed": not missing_parquet,
                           "missing": missing_parquet})
            checks.append({"name": t + "_export_csv", "passed": not missing_csv,
                           "missing": missing_csv})
    return checks


def content_hashes(root, ds) -> list[str]:
    """忽略随机文件名，只比对 Parquet 内容哈希的多重集合。"""
    h = []
    for layer, tables in (("dws", DWS_SCHEMAS), ("ads", ADS_SCHEMAS)):
        for t in tables:
            for d in ds:
                for p in (table_path(root, layer, t) / ("dt=" + d)).glob("*.parquet"):
                    h.append(hashlib.sha256(p.read_bytes()).hexdigest())
    return sorted(h)


def check_idempotency(s, root, ds, parts: int) -> dict:
    from dws_ads.build_ads import build as build_ads
    from dws_ads.build_dws import build as build_dws
    before = content_hashes(root, ds)
    build_dws(s, root, ds, parts)
    build_ads(s, root, ds, parts)
    after = content_hashes(root, ds)
    return {"name": "idempotent_rerun_by_dt", "passed": before == after,
            "files_before": len(before), "files_after": len(after)}


def run(s, root, ds, parts: int = 4, idempotent: bool = False) -> dict:
    checks = gmv_and_rows(s, root, ds) + partitions_and_csv(root, ds)
    if idempotent:
        checks.append(check_idempotency(s, root, ds, parts))
    out = {"root": str(root), "dates": ds,
           "passed": all(c["passed"] for c in checks), "checks": checks}
    p = ROOT / "evidence" / "b_crosscheck.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    for c in checks:
        print(("[PASS] " if c["passed"] else "[FAIL] ") + c["name"], flush=True)
    print("自检结果:", "全部通过" if out["passed"] else "存在失败项", "->", p, flush=True)
    return out


if __name__ == "__main__":
    p = parser()
    p.add_argument("--check-idempotent", action="store_true")
    a = p.parse_args()
    configure(a.backend)
    s = session()
    try:
        out = run(s, a.root.resolve(), days(a), a.parts, a.check_idempotent)
    finally:
        s.stop()
    sys.exit(0 if out["passed"] else 1)
