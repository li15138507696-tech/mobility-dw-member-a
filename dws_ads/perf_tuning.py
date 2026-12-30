"""成员 B · 第 11–14 课时：三项可对比的 Spark 性能调优实验。

实验 1 广播 Join（SortMergeJoin -> BroadcastHashJoin）
实验 2 小文件合并治理（shuffle.partitions=200 -> AQE + coalesce(4)）
实验 3 分区裁剪与列裁剪（PartitionFilters / PushedFilters / ReadSchema）

实测结果写 evidence/perf/perf_metrics.json，执行计划写 evidence/perf/plans/*.txt，
再由 render_perf_report.py 渲染 docs/perf_tuning_report.md。所有数字均来自本机真实运行，
脚本不生成任何示例数值；UI 不可用时 shuffle 字节记为 null 并在报告注明。
"""
from __future__ import annotations

import contextlib
import io
import json
import sys
import time
import urllib.request
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dws_ads.common import (  # noqa: E402
    ROOT, backend, configure, days, load, parser, put, read_partitioned,
    session, table_path,
)

OUT = ROOT / "evidence" / "perf"
PLANS = OUT / "plans"


def explain(df: DataFrame, mode: str = "formatted") -> str:
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode)
    return buf.getvalue()


def timed(df: DataFrame) -> tuple[float, int]:
    t = time.perf_counter()
    n = df.count()
    return round(time.perf_counter() - t, 3), n


def save_plan(name: str, text: str) -> str:
    PLANS.mkdir(parents=True, exist_ok=True)
    p = PLANS / (name + ".txt")
    p.write_text(text, encoding="utf-8")
    return str(p.relative_to(ROOT)).replace("\\", "/")


def _as_bytes(value) -> int | None:
    """Spark UI 的 metric 值可能是整数字符串，也可能是 '1.2 KiB' 这类带单位字符串。"""
    import re
    text = str(value).replace(",", "").strip()
    # UI 的 total 型指标形如 'total (min, med, max ...)\n59.7 KiB (29.4 KiB, ...)'
    if "\n" in text:
        text = text.split("\n")[-1].strip()
    try:
        return int(text)
    except ValueError:
        pass
    m = re.match(r"^([\d.]+)\s*([KMGT]?i?B)", text, re.I)
    if not m:
        return None
    scale = {"b": 1, "kb": 1024, "kib": 1024, "mb": 1024 ** 2, "mib": 1024 ** 2,
             "gb": 1024 ** 3, "gib": 1024 ** 3, "tb": 1024 ** 4, "tib": 1024 ** 4}
    return int(float(m.group(1)) * scale[m.group(2).lower()])


def shuffle_metrics(s) -> dict | None:
    """尽力从 Spark UI REST 读取最近一次 SQL execution 的 shuffle 读写字节。"""
    if str(s.conf.get("spark.ui.enabled", "false")).lower() != "true":
        return None
    try:
        ui = s.sparkContext.uiWebUrl.rstrip("/")
        app = s.sparkContext.applicationId
        with urllib.request.urlopen(f"{ui}/api/v1/applications/{app}/sql", timeout=5) as r:
            runs = json.load(r)
        if not runs:
            return None
        # /sql 返回的是 id 升序，最新一次执行是最大 id，不是 runs[0]
        latest = max(runs, key=lambda x: x["id"])
        with urllib.request.urlopen(
            f"{ui}/api/v1/applications/{app}/sql/{latest['id']}", timeout=5
        ) as r:
            detail = json.load(r)
        # Spark 4.0 UI 的准确名称：写出 'shuffle bytes written'，
        # 读取侧拆成 'local bytes read' 与 'remote bytes read'。
        aliases = {
            "shuffle bytes written": "shuffle write bytes",
            "local bytes read": "shuffle read bytes",
            "remote bytes read": "shuffle read bytes",
        }
        got = {}
        for node in detail.get("nodes", []):
            for m in node.get("metrics", []):
                key = aliases.get(m.get("name", "").lower())
                if key:
                    n = _as_bytes(m.get("value"))
                    if n is not None:
                        got[key] = got.get(key, 0) + n
        return got or None
    except Exception:
        return None


def join_query(fact: DataFrame, dim: DataFrame) -> DataFrame:
    return fact.join(dim, ["dt", "driver_id"], "left").groupBy("dt").agg(
        F.count(F.lit(1)).alias("rows"), F.count("driver_level").alias("matched")
    )


def exp_broadcast(s, root, dt: str) -> dict:
    """对比 autoBroadcastJoinThreshold=-1 的 SMJ 与显式 F.broadcast 的 BHJ。"""
    dim = load(s, table_path(root, "ods", "ods_driver"), [dt]).select(
        "dt", "driver_id", "driver_level"
    )
    fact = read_partitioned(
        s, table_path(root, "dwd", "dwd_order_detail"), [dt],
        ["dt", "driver_id", "order_hour", "is_completed", "fare_amount"],
    )
    s.conf.set("spark.sql.adaptive.enabled", "false")  # 固定计划，避免 AQE 自动转 BHJ
    result = {}
    for tag, threshold, use_hint in (("smj", "-1", False), ("bhj", str(10 * 1024 * 1024), True)):
        s.conf.set("spark.sql.autoBroadcastJoinThreshold", threshold)
        q = join_query(fact, F.broadcast(dim) if use_hint else dim)
        plan = explain(q)
        elapsed, rows = timed(q)
        ops = [x for x in ("SortMergeJoin", "BroadcastHashJoin", "BroadcastExchange")
               if x in plan]
        result[tag] = {
            "autoBroadcastJoinThreshold": threshold,
            "explicit_broadcast_hint": use_hint,
            "join_operators": ops,
            # formatted 计划里 'Exchange (n)' 含 'BroadcastExchange (n)'，作差得到真正的 shuffle 算子数
            "shuffle_exchanges": plan.count("Exchange (") - plan.count("BroadcastExchange ("),
            "elapsed_seconds": elapsed,
            "rows": rows,
            "shuffle": shuffle_metrics(s),
            "plan_file": save_plan(f"broadcast_{tag}", plan),
        }
    s.conf.set("spark.sql.adaptive.enabled", "true")
    s.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
    return result


def file_stats(base: Path) -> dict:
    files = sorted(base.glob("dt=*/*.parquet"))
    total = sum(p.stat().st_size for p in files)
    return {
        "file_count": len(files), "total_bytes": total,
        "avg_bytes": round(total / len(files), 1) if files else 0,
    }


def exp_small_files(s, root, dt: str, work: Path) -> dict:
    """对比 200 个碎片小文件与 AQE + coalesce(4) 后的文件数、平均大小、下游读取耗时。"""
    base = table_path(root, "dwd", "dwd_order_detail")
    fact = read_partitioned(s, base, [dt],
                            ["dt", "order_hour", "pickup_region_id", "is_completed", "fare_amount"])
    agg = fact.groupBy("dt", "order_hour", "pickup_region_id").agg(
        F.count(F.lit(1)).alias("total_orders"), F.sum("fare_amount").alias("gmv")
    )
    result = {}
    for tag, partitions, aqe, n in (("before", "200", False, 200), ("after", "8", True, 4)):
        s.conf.set("spark.sql.shuffle.partitions", partitions)
        s.conf.set("spark.sql.adaptive.enabled", str(aqe).lower())
        s.conf.set("spark.sql.adaptive.coalescePartitions.enabled", str(aqe).lower())
        dest = work / tag
        put(agg, dest, n)
        st = file_stats(dest)
        t = time.perf_counter()
        load(s, dest, [dt]).count()  # 下游读取耗时
        st["downstream_read_seconds"] = round(time.perf_counter() - t, 3)
        st["shuffle_partitions"] = int(partitions)
        st["aqe_coalesce"] = aqe
        st["coalesce_n"] = n
        st["dir"] = str(dest.relative_to(ROOT)).replace("\\", "/")
        result[tag] = st
    s.conf.set("spark.sql.adaptive.enabled", "true")
    s.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    s.conf.set("spark.sql.shuffle.partitions", "8")
    return result


def exp_pruning(s, root, dt: str) -> dict:
    """验证单日指标计算时 PartitionFilters / PushedFilters / ReadSchema 生效。"""
    base = table_path(root, "dwd", "dwd_order_detail")
    df = read_partitioned(s, base, [dt],
                          ["dt", "order_hour", "fare_amount", "is_completed"])
    q = df.filter(F.col("dt") == dt).select("dt", "order_hour", "fare_amount", "is_completed") \
          .groupBy("dt").agg(F.sum("fare_amount").alias("gmv"))
    plan = explain(q)
    lines = [x.strip() for x in plan.splitlines()]
    partition_filters = [x for x in lines if "PartitionFilters" in x]
    pushed_filters = [x for x in lines if "PushedFilters" in x]
    read_schema = [x for x in lines if "ReadSchema" in x]
    # windows 后端是 ExistingRDD，等价证据是 Filter 的条件与 Project 的输出列
    filter_conditions = [x for x in lines if x.startswith("Condition :")]
    project_output = [x for x in lines if x.startswith("Output [")]
    return {
        "partition_filters": partition_filters,
        "pushed_filters": pushed_filters,
        "read_schema": read_schema,
        "filter_conditions": filter_conditions,
        "project_output": project_output[:2],
        "selected_columns": ["dt", "order_hour", "fare_amount", "is_completed"],
        "physical_partition_pruning": backend() == "windows",
        "plan_file": save_plan("pruning", plan),
        "note": ("windows 后端物理只读 dt=<dt> 分区文件（Arrow），执行计划显示 "
                 "`Filter (isnotnull(dt) AND dt = <dt>)` 与仅含所需列的 `Project`，"
                 "等价于 Parquet 的 PartitionFilters / 列裁剪 ReadSchema；"
                 "如需原生 PartitionFilters/PushedFilters 证据，在可用 Hadoop 环境用 --backend native 复跑。")
        if backend() == "windows" else
        "native 后端：Spark 对表根读取生成 PartitionFilters 与列裁剪 ReadSchema。",
    }


def run(s, root, ds, out: Path = OUT) -> dict:
    dt = ds[-1]
    out.mkdir(parents=True, exist_ok=True)
    work = out / "small_files"
    result = {
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "spark_version": s.version,
        "backend": backend(),
        "dt": dt,
        "experiments": {
            "broadcast_join": exp_broadcast(s, root, dt),
            "small_files": exp_small_files(s, root, dt, work),
            "pruning": exp_pruning(s, root, dt),
        },
    }
    p = out / "perf_metrics.json"
    p.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print("[PERF] 实测结果已写入", p, flush=True)
    return result


if __name__ == "__main__":
    a = parser().parse_args()
    configure(a.backend)
    s = session(app="MobilityDW_PerfTuning")
    try:
        run(s, a.root.resolve(), days(a))
    finally:
        s.stop()
