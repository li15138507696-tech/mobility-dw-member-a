"""成员 B · 脏数据清洗规则核对（对应老师《D2 生成出行订单》"注入约 3% 脏数据，用于验证清洗规则"）。

只读核对，不改动成员 A 的任何生成/清洗代码：
  1. 守恒：ODS = dwd_order_detail + dwd_order_dirty（逐 dt）
  2. 分类：dwd_order_dirty 按 dirty_reason 统计，验证 5 类规则全部命中
  3. 洁净：dwd_order_detail 中 11 项脏数据特征全部为 0（即"清洗掉他们"）
产物：evidence/dirty_data_check.json（答辩证据，可复跑）

用法：
  python dws_ads/check_dirty.py --start-dt 2026-12-01 --end-dt 2026-12-07
  python dws_ads/check_dirty.py --dt 2026-12-01 --root sample/data
"""
from __future__ import annotations

import json
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.dataset as pads

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dws_ads.common import ROOT, days, parser, table_path  # noqa: E402

# 老师 D2 生成器注入的 6 类脏数据 -> 成员 A DWD 清洗规则（DIRTY）的对应关系
TEACHER_D2_MAP = {
    "fare": {"rule": "INVALID_FARE_OR_DIST", "covered": True,
             "note": "老师把 fare 置负；本项目置 fare_amount=-1，由 fare_amount<=0 拦截"},
    "distance": {"rule": "INVALID_FARE_OR_DIST", "covered": True,
                 "note": "老师把 distance_km 置 0；本项目置 0 或 301，由 <=0 或 >300 拦截"},
    "dup": {"rule": "DUPLICATE_ORDER_ID", "covered": True,
            "note": "老师复用旧 order_id；本项目多写一份 +1 秒副本，由 row_number>1 拦截"},
    "time": {"rule": "TIME_INVERSION", "covered": True,
             "note": "老师把 pickup_time 改到 2025-12；本项目用 accept/start/end 时间倒置表达，口径等价但字段不同"},
    "duration": {"rule": None, "covered": False,
                 "note": "老师注入 300~900 分钟异常时长；本项目 SCHEMAS.order 无独立时长字段，trip_sec 由 end-start 派生，未设量级阈值规则"},
    "pax": {"rule": None, "covered": False,
            "note": "老师注入 passenger_cnt=0/9/208；本项目无 passenger_cnt 字段，以 passenger_id 空值（NULL_KEY_FIELD）替代"},
}
# 本项目额外覆盖、老师 D2 未列出的规则
EXTRA_RULES = {
    "NULL_KEY_FIELD": "order_id / passenger_id / pickup_region_id 为空",
    "UNKNOWN_REGION": "上车区域 R_UNKNOWN 无法关联区域维表",
}


def _or(*args):
    r = args[0]
    for x in args[1:]:
        r = pc.or_(r, x)
    return r


def _and(*args):
    r = args[0]
    for x in args[1:]:
        r = pc.and_(r, x)
    return r


def _count(expr) -> int:
    return pc.sum(pc.cast(expr, "int64")).as_py() or 0


def _table(base: Path, ds: list[str]):
    """只读指定 dt 分区；hive 分区目录下 dt 列由 partitioning 推断。"""
    d = pads.dataset(str(base), format="parquet", partitioning="hive")
    return d.to_table(filter=pc.field("dt").isin(ds))


def cleanliness_checks(t) -> dict[str, int]:
    """dwd_order_detail 中若仍存在脏特征，对应计数应 > 0；全 0 表示已清洗干净。"""
    c = t.column
    out = {}
    for k in ("order_id", "passenger_id", "pickup_region_id"):
        out["null_or_empty_" + k] = _count(
            _or(pc.is_null(c(k)), pc.equal(pc.utf8_trim_whitespace(c(k)), ""))
        )
    out["duplicate_order_id"] = t.num_rows - len(set(c("order_id").to_pylist()))
    comp = pc.equal(c("is_completed"), 1)
    out["invalid_fare"] = _count(_and(
        comp, _or(pc.is_null(c("fare_amount")), pc.less_equal(c("fare_amount"), 0))
    ))
    out["invalid_distance"] = _count(_and(
        comp, _or(pc.is_null(c("distance_km")), pc.less_equal(c("distance_km"), 0),
                  pc.greater(c("distance_km"), 300))
    ))
    for a, b in (("create_time", "accept_time"),
                 ("accept_time", "start_time"),
                 ("start_time", "end_time")):
        out[f"time_inversion_{a}_{b}"] = _count(_and(
            pc.is_valid(c(a)), pc.is_valid(c(b)), pc.less(c(b), c(a))
        ))
    for k in ("pickup_region_name", "dropoff_region_name"):
        out["unknown_" + k] = _count(pc.is_null(c(k)))
    return out


def main() -> int:
    a = parser().parse_args()
    ds = days(a)
    root = a.root.resolve()
    ods = _table(table_path(root, "ods", "ods_order"), ds)
    good = _table(table_path(root, "dwd", "dwd_order_detail"), ds)
    bad = _table(table_path(root, "dwd", "dwd_order_dirty"), ds)

    # 逐 dt 守恒
    by_day = {}
    for name, t in (("ods", ods), ("detail", good), ("dirty", bad)):
        for d, n in Counter(t.column("dt").to_pylist()).items():
            by_day.setdefault(d, {})[name] = n
    conservation = {
        d: {"ods": v.get("ods", 0), "detail": v.get("detail", 0),
            "dirty": v.get("dirty", 0),
            "ok": v.get("ods", 0) == v.get("detail", 0) + v.get("dirty", 0)}
        for d, v in sorted(by_day.items())
    }
    # 脏数据分类
    reasons = Counter(bad.column("dirty_reason").to_pylist())
    per_day = defaultdict(Counter)
    for d, r in zip(bad.column("dt").to_pylist(), bad.column("dirty_reason").to_pylist()):
        per_day[d][r] += 1
    # 明细洁净度
    clean = cleanliness_checks(good)

    checks = {
        "conservation_all_days": all(v["ok"] for v in conservation.values()) and len(conservation) == len(ds),
        "dirty_table_not_empty": bad.num_rows > 0,
        "all_5_rules_hit": set(reasons) == {
            "DUPLICATE_ORDER_ID", "NULL_KEY_FIELD", "INVALID_FARE_OR_DIST",
            "TIME_INVERSION", "UNKNOWN_REGION"},
        "detail_is_clean": all(v == 0 for v in clean.values()),
        "dirty_ratio_about_3pct": 0.0 < bad.num_rows / max(ods.num_rows, 1) < 0.06,
    }
    result = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "source": "老师《神都出行-D2生成出行订单》：注入约 3% 脏数据，用于验证清洗规则",
        "root": str(root), "dates": ds,
        "rows": {"ods": ods.num_rows, "dwd_order_detail": good.num_rows,
                 "dwd_order_dirty": bad.num_rows,
                 "dirty_pct": round(100 * bad.num_rows / max(ods.num_rows, 1), 3)},
        "conservation": conservation,
        "dirty_by_reason": dict(reasons.most_common()),
        "dirty_by_day": {d: dict(c) for d, c in sorted(per_day.items())},
        "detail_cleanliness_violations": clean,
        "teacher_d2_dirty_types": TEACHER_D2_MAP,
        "extra_rules_not_in_d2": EXTRA_RULES,
        "checks": checks,
        "passed": all(checks.values()),
    }
    out = ROOT / "evidence" / "dirty_data_check.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"[CHECK-DIRTY] ODS {ods.num_rows} = detail {good.num_rows} + dirty {bad.num_rows} "
          f"(脏数据占比 {result['rows']['dirty_pct']}%)", flush=True)
    for k, v in reasons.most_common():
        print(f"[CHECK-DIRTY]   {k}: {v}", flush=True)
    for k, v in checks.items():
        print(f"[{'PASS' if v else 'FAIL'}] {k}", flush=True)
    print(f"[CHECK-DIRTY] 证据 -> {out}", flush=True)
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
