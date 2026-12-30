"""成员 B 成果看板：只读证据与导出 CSV，生成自包含 HTML 并自动打开浏览器。

纯标准库实现，不依赖 Spark / PyArrow，因此不受 Python worker 环境问题影响。
用法：python dws_ads/render_dashboard.py [--no-open]
"""
from __future__ import annotations

import argparse
import csv
import html
import json
import webbrowser
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EXPORT = ROOT / "data" / "export"
EVIDENCE = ROOT / "evidence"
OUT = ROOT / "docs" / "member_b_dashboard.html"

BLUE = "#2563eb"
TEAL = "#0d9488"
AMBER = "#f59e0b"
RED = "#dc2626"
SLATE = "#94a3b8"
SERIES = [BLUE, TEAL, AMBER, "#7c3aed", RED, "#0891b2"]


def load_json(name: str) -> dict:
    p = EVIDENCE / name
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}


def read_table(table: str, dt: str) -> list[dict]:
    p = EXPORT / table / ("dt=" + dt) / (table + ".csv")
    if not p.exists():
        return []
    with p.open("r", encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def num(v, default=0.0) -> float:
    try:
        return float(v)
    except (TypeError, ValueError):
        return default


def esc(s) -> str:
    return html.escape(str(s))


def fmt_int(n) -> str:
    return f"{int(round(num(n))):,}"


def fmt_money(n) -> str:
    return "¥" + f"{num(n):,.2f}"


def svg_open(w: int, h: int) -> str:
    return f'<svg viewBox="0 0 {w} {h}" width="100%" role="img" preserveAspectRatio="xMidYMid meet">'


def line_chart(labels: list[str], series: list[tuple[str, list[float], str]],
               w=620, h=250, fmt=lambda v: f"{v:,.0f}") -> str:
    """多序列折线图（首序列带面积），自动按各自量纲归一化。"""
    pl, pr, pt, pb = 58, 18, 18, 34
    cw, ch = w - pl - pr, h - pt - pb
    s = [svg_open(w, h)]
    for i in range(5):
        y = pt + ch * i / 4
        s.append(f'<line x1="{pl}" y1="{y:.1f}" x2="{w-pr}" y2="{y:.1f}" stroke="#e8edf5" stroke-width="1"/>')
    for i, lab in enumerate(labels):
        x = pl + (cw * i / max(1, len(labels) - 1))
        s.append(f'<text x="{x:.1f}" y="{h-10}" text-anchor="middle" font-size="11" fill="#64748b">{esc(lab[5:])}</text>')
    for si, (name, vals, color) in enumerate(series):
        if not vals:
            continue
        lo, hi = min(vals), max(vals)
        rng = hi - lo or 1
        pts = []
        for i, v in enumerate(vals):
            x = pl + cw * i / max(1, len(vals) - 1)
            y = pt + ch * (0.82 - 0.68 * (v - lo) / rng)
            pts.append((x, y))
        d = " ".join(f"{'M' if i == 0 else 'L'}{x:.1f},{y:.1f}" for i, (x, y) in enumerate(pts))
        if si == 0:
            area = d + f" L{pts[-1][0]:.1f},{pt+ch:.1f} L{pts[0][0]:.1f},{pt+ch:.1f} Z"
            s.append(f'<path d="{area}" fill="{color}" opacity="0.08"/>')
        s.append(f'<path d="{d}" fill="none" stroke="{color}" stroke-width="2.5" stroke-linejoin="round"/>')
        for x, y in pts:
            s.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="3.5" fill="white" stroke="{color}" stroke-width="2"/>')
        s.append(f'<text x="{pl}" y="{pt+10+si*16}" font-size="11" fill="{color}">{esc(name)}: {fmt(vals[-1])}</text>')
    s.append("</svg>")
    return "".join(s)


def stacked_bars(labels: list[str], good: list[float], bad: list[float], w=620, h=250) -> str:
    pl, pr, pt, pb = 58, 18, 22, 34
    cw, ch = w - pl - pr, h - pt - pb
    total = max(g + b for g, b in zip(good, bad)) or 1
    bw = cw / max(1, len(labels)) * 0.6
    s = [svg_open(w, h)]
    for i in range(5):
        y = pt + ch * i / 4
        s.append(f'<line x1="{pl}" y1="{y:.1f}" x2="{w-pr}" y2="{y:.1f}" stroke="#e8edf5" stroke-width="1"/>')
        s.append(f'<text x="{pl-8}" y="{y+4:.1f}" text-anchor="end" font-size="10" fill="#94a3b8">{int(total*(4-i)/4):,}</text>')
    for i, lab in enumerate(labels):
        cx = pl + cw * (i + 0.5) / len(labels)
        gh = ch * good[i] / total
        bh = ch * bad[i] / total
        s.append(f'<rect x="{cx-bw/2:.1f}" y="{pt+ch-gh:.1f}" width="{bw:.1f}" height="{gh:.1f}" fill="{BLUE}" rx="2"/>')
        s.append(f'<rect x="{cx-bw/2:.1f}" y="{pt+ch-gh-bh:.1f}" width="{bw:.1f}" height="{max(bh,2):.1f}" fill="{AMBER}" rx="2"/>')
        s.append(f'<text x="{cx:.1f}" y="{pt+ch-gh-bh-6:.1f}" text-anchor="middle" font-size="10" fill="#64748b">{fmt_int(bad[i])}</text>')
        s.append(f'<text x="{cx:.1f}" y="{h-10}" text-anchor="middle" font-size="11" fill="#64748b">{esc(lab[5:])}</text>')
    s.append("</svg>")
    return "".join(s)


def hbar(pairs: list[tuple[str, float]], color=BLUE, w=620, unit="", bar_h=26) -> str:
    h = len(pairs) * (bar_h + 8) + 12
    lw, valw = 168, 92
    cw = w - lw - valw
    mx = max([v for _, v in pairs] + [1])
    s = [svg_open(w, h)]
    for i, (name, v) in enumerate(pairs):
        y = 8 + i * (bar_h + 8)
        bw = cw * v / mx
        s.append(f'<text x="{lw-10}" y="{y+bar_h*0.68:.1f}" text-anchor="end" font-size="12" fill="#334155">{esc(name)}</text>')
        s.append(f'<rect x="{lw}" y="{y}" width="{cw}" height="{bar_h}" fill="#f1f5f9" rx="4"/>')
        s.append(f'<rect x="{lw}" y="{y}" width="{max(bw,2):.1f}" height="{bar_h}" fill="{color}" rx="4" opacity="{0.95-i*0.06:.2f}"/>')
        s.append(f'<text x="{lw+cw+10}" y="{y+bar_h*0.68:.1f}" font-size="12" fill="#0f172a">{fmt_int(v)}{unit}</text>')
    s.append("</svg>")
    return "".join(s)


def compare_bar(before: float, after: float, label_a: str, label_b: str, unit: str,
                color=TEAL, w=620) -> str:
    h = 108
    lw, valw = 130, 110
    cw = w - lw - valw
    mx = max(before, after) or 1
    s = [svg_open(w, h)]
    for i, (lab, v, c) in enumerate([(label_a, before, SLATE), (label_b, after, color)]):
        y = 16 + i * 44
        s.append(f'<text x="{lw-10}" y="{y+20}" text-anchor="end" font-size="12" fill="#334155">{esc(lab)}</text>')
        s.append(f'<rect x="{lw}" y="{y}" width="{cw}" height="26" fill="#f1f5f9" rx="4"/>')
        s.append(f'<rect x="{lw}" y="{y}" width="{max(cw*v/mx,3):.1f}" height="26" fill="{c}" rx="4"/>')
        s.append(f'<text x="{lw+cw+10}" y="{y+19}" font-size="12" fill="#0f172a">{v:,.3f} {unit}</text>')
    s.append("</svg>")
    return "".join(s)


def card(title: str, body: str, note: str = "") -> str:
    n = f'<div class="note">{note}</div>' if note else ""
    return f'<section class="card"><h2>{esc(title)}</h2>{body}{n}</section>'


def build_html() -> str:
    dirty = load_json("dirty_data_check.json")
    check = load_json("b_crosscheck.json")
    perf = load_json("perf/perf_metrics.json")
    dates = check.get("dates") or dirty.get("dates") or []
    rows = dirty.get("rows", {})
    conservation = dirty.get("conservation", {})
    reasons = dirty.get("dirty_by_reason", {})
    exp = perf.get("experiments", {})

    overview = []
    for d in dates:
        r = read_table("ads_overview_daily", d)
        if r:
            overview.append((d, r[0]))
    gmv = [num(o["total_gmv"]) for _, o in overview]
    orders = [num(o["total_orders"]) for _, o in overview]
    total_gmv = sum(gmv)
    total_orders = sum(orders)
    avg_completion = sum(num(o["completion_rate"]) for _, o in overview) / max(1, len(overview))
    avg_cancel = sum(num(o["cancel_rate"]) for _, o in overview) / max(1, len(overview))

    # 司机分层（首日）
    tiers = read_table("ads_driver_tier", dates[0]) if dates else []
    # 高峰走廊 Top 10（首日早高峰）
    corridors = [r for r in (read_table("ads_peak_corridor", dates[0]) if dates else [])
                 if r.get("period_type") == "MORNING_PEAK"][:10]
    # 6 张表 × 7 天 覆盖统计
    tables = ["dws_region_hour_stats", "dws_driver_day_stats", "ads_overview_daily",
              "ads_peak_corridor", "ads_driver_tier", "ads_cancel_attribution"]
    coverage = []
    for t in tables:
        csvs = sum(1 for d in dates if (EXPORT / t / ("dt=" + d) / (t + ".csv")).exists())
        parts = sum(1 for d in dates if list((ROOT / "data" / "warehouse" / ("dws" if t.startswith("dws") else "ads") / t / ("dt=" + d)).glob("*.parquet")))
        coverage.append((t, csvs, parts))

    kpis = [
        (f"{len(dates)} 天总订单", fmt_int(total_orders), "单"),
        (f"{len(dates)} 天总 GMV", fmt_money(total_gmv), ""),
        ("平均完成率", f"{avg_completion*100:.2f}", "%"),
        ("平均取消率", f"{avg_cancel*100:.2f}", "%"),
        ("脏数据占比", f"{num(rows.get('dirty_pct')):.1f}", "%"),
        ("自检通过", f"{sum(1 for c in check.get('checks', []) if c.get('passed'))}/{len(check.get('checks', []))}", "项"),
    ]
    kpi_html = "".join(
        f'<div class="kpi"><span class="kpi-label">{esc(k)}</span><span class="kpi-val">{esc(v)}<small>{esc(u)}</small></span></div>'
        for k, v, u in kpis)

    legend = (f'<span class="lg"><i style="background:{BLUE}"></i>有效明细</span>'
              f'<span class="lg"><i style="background:{AMBER}"></i>脏数据</span>')

    c1 = card("每日 GMV 与订单量趋势",
              line_chart(dates, [("GMV(元)", gmv, BLUE), ("订单量(单)", orders, TEAL)],
                         fmt=lambda v: f"{v:,.0f}"),
              f"数据来自 ads_overview_daily，{len(dates)} 个业务日；两条线各自归一化，仅看走势。")
    c2 = card("脏数据守恒：ODS = 有效 + 脏",
              legend + stacked_bars(dates,
                                    [num(conservation.get(d, {}).get("detail")) for d in dates],
                                    [num(conservation.get(d, {}).get("dirty")) for d in dates]),
              f"全量 {fmt_int(rows.get('ods'))} = 有效 {fmt_int(rows.get('dwd_order_detail'))} + 脏 {fmt_int(rows.get('dwd_order_dirty'))}；柱顶数字为当日脏行数。")
    c3 = card(f"{len(reasons)} 类脏数据规则命中数",
              hbar(list(reasons.items()), AMBER),
              "老师 D2 要求注入约 3% 脏数据验证清洗规则；本项目覆盖 fare / distance / dup / time 四类，另多出 NULL_KEY_FIELD、UNKNOWN_REGION。")
    c4 = card("司机效率分层（首日）",
              hbar([(r["efficiency_tier"], num(r["driver_count"])) for r in tiers], TEAL, unit=" 人")
              + '<div class="mini-table">' + "".join(
                  f'<div><b>{esc(r["efficiency_tier"])}</b><span>人均 {num(r["avg_orders"]):.2f} 单</span><span>人均 GMV {fmt_money(r["avg_gmv"])}</span></div>'
                  for r in tiers) + "</div>",
              "分层口径：percent_rank 按日总 GMV（total_gmv）降序划分 S_HIGH / A_MID / B_LOW。")
    corridor_rows = "".join(
        f'<tr><td>{esc(r["rank_in_period"])}</td><td>{esc(r["pickup_region_name"])} → {esc(r["dropoff_region_name"])}</td>'
        f'<td class="r">{fmt_int(r["trip_count"])}</td><td class="r">¥{num(r["avg_fare"]):.2f}</td></tr>'
        for r in corridors)
    c5 = card("早高峰热门走廊 Top 10（首日）",
              f'<table class="tbl"><thead><tr><th>#</th><th>起 → 终</th><th class="r">行程数</th><th class="r">均价</th></tr></thead><tbody>{corridor_rows}</tbody></table>',
              "dense_rank 按时段内行程数排名，早高峰为 07/08/09 点。")

    bj = exp.get("broadcast_join", {})
    sf = exp.get("small_files", {})
    perf_html = (
        '<h3>广播 Join：SortMergeJoin → BroadcastHashJoin</h3>'
        + compare_bar(num(bj.get("smj", {}).get("elapsed_seconds")), num(bj.get("bhj", {}).get("elapsed_seconds")),
                      "SMJ 耗时", "BHJ 耗时", "s")
        + f'<div class="fact">Shuffle Exchange <b>{bj.get("smj", {}).get("shuffle_exchanges", "?")} → {bj.get("bhj", {}).get("shuffle_exchanges", "?")}</b>'
          f'　·　join 算子 {esc(", ".join(bj.get("smj", {}).get("join_operators", [])))} → {esc(", ".join(bj.get("bhj", {}).get("join_operators", [])))}</div>'
        + '<h3>小文件合并：下游回读耗时</h3>'
        + compare_bar(num(sf.get("before", {}).get("downstream_read_seconds")), num(sf.get("after", {}).get("downstream_read_seconds")),
                      "合并前", "合并后", "s", BLUE)
        + f'<div class="fact">文件数 <b>{sf.get("before", {}).get("file_count", "?")} → {sf.get("after", {}).get("file_count", "?")}</b>'
          f'　·　均大小 <b>{sf.get("before", {}).get("avg_bytes", "?")} → {sf.get("after", {}).get("avg_bytes", "?")} B</b>'
          f'　·　AQE 合并分区 + coalesce(4)</div>'
        + '<h3>分区 / 列裁剪</h3>'
        + f'<div class="fact">物理只读 dt={esc(perf.get("dt", ""))} 分区；执行计划显示 <code>Filter (isnotnull(dt) AND dt = {esc(perf.get("dt", ""))})</code>'
          f' 与仅含 4 列的 <code>Project</code>；选中列 {esc(", ".join(exp.get("pruning", {}).get("selected_columns", [])))}。</div>')
    c6 = card("性能调优三项实验（实测）", perf_html,
              "Spark " + esc(perf.get("spark_version", "4.0.5")) + " · " + esc(perf.get("backend", "")) + " 后端 · 取自 evidence/perf/perf_metrics.json。")

    cov_rows = "".join(
        f'<tr><td><code>{esc(t)}</code></td><td class="r">{c}/{len(dates)}</td><td class="r">{p}/{len(dates)}</td>'
        f'<td><span class="{"ok" if c == len(dates) and p == len(dates) else "bad"}">'
        f'{"齐全" if c == len(dates) and p == len(dates) else "缺失"}</span></td></tr>'
        for t, c, p in coverage)
    c7 = card(f"{len(tables)} 张表 × {len(dates)} 天 产物覆盖",
              f'<table class="tbl"><thead><tr><th>表</th><th class="r">CSV</th><th class="r">Parquet 分区</th><th>状态</th></tr></thead><tbody>{cov_rows}</tbody></table>',
              "CSV 位于 data/export/，Parquet 位于 data/warehouse/，供成员 C 使用。")
    chk_rows = "".join(
        f'<tr><td><code>{esc(c["name"])}</code></td><td><span class="{"ok" if c.get("passed") else "bad"}">'
        f'{"PASS" if c.get("passed") else "FAIL"}</span></td></tr>'
        for c in check.get("checks", []))
    c8 = card("自检清单",
              f'<table class="tbl scroll"><thead><tr><th>检查项</th><th>结果</th></tr></thead><tbody>{chk_rows}</tbody></table>',
              "含 GMV 两位小数零误差、分区/CSV 齐全、--dt 幂等重跑哈希一致。")

    total_csvs = sum(c for _, c, _ in coverage)
    spark_badge = f"Spark {perf.get('spark_version', '-')} · PySpark"
    all_checks = len(check.get("checks", []))
    passed_checks = sum(1 for c in check.get("checks", []) if c.get("passed"))
    check_badge = (f"{all_checks} 项自检全通过" if all_checks and passed_checks == all_checks
                   else f"自检通过 {passed_checks}/{all_checks}")
    now = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %z")
    return TEMPLATE.replace("__TITLE__", "神都出行 · 成员 B 数据仓库成果看板") \
        .replace("__TIME__", now) \
        .replace("__DATES__", f"{dates[0]} ~ {dates[-1]}" if dates else "-") \
        .replace("__BADGE_SPARK__", spark_badge) \
        .replace("__BADGE_TABLES__", f"{len(tables)} 张表 × {len(dates)} 天") \
        .replace("__BADGE_CSV__", f"{total_csvs} 份 CSV") \
        .replace("__BADGE_CHECKS__", check_badge) \
        .replace("__KPI__", kpi_html) \
        .replace("__CARDS__", "".join([c1, c2, c3, c4, c5, c6, c7, c8]))


TEMPLATE = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>__TITLE__</title>
<style>
:root{--bg:#f5f7fb;--card:#fff;--ink:#0f172a;--sub:#64748b;--line:#e8edf5;--blue:#2563eb}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--ink);font-family:"Microsoft YaHei","PingFang SC",-apple-system,"Segoe UI",sans-serif;line-height:1.6}
.wrap{max-width:1280px;margin:0 auto;padding:28px 24px 60px}
header{background:linear-gradient(100deg,#1e3a8a,#0d9488);border-radius:16px;padding:28px 32px;color:#fff;box-shadow:0 6px 24px rgba(30,58,138,.16)}
header h1{margin:0 0 6px;font-size:25px;font-weight:600;letter-spacing:.5px}
header p{margin:0;opacity:.9;font-size:13px}
.badges{margin-top:16px;display:flex;gap:10px;flex-wrap:wrap}
.badge{background:rgba(255,255,255,.16);border:1px solid rgba(255,255,255,.28);border-radius:20px;padding:4px 13px;font-size:12px}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:14px;margin:20px 0 24px}
.kpi{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:16px 18px;box-shadow:0 2px 8px rgba(15,23,42,.04)}
.kpi-label{display:block;color:var(--sub);font-size:12px;margin-bottom:6px}
.kpi-val{font-size:25px;font-weight:600;letter-spacing:-.5px}
.kpi-val small{font-size:13px;font-weight:400;color:var(--sub);margin-left:4px}
.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:18px}
.card{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:20px 22px;box-shadow:0 2px 10px rgba(15,23,42,.04);min-width:0}
.card.wide{grid-column:1/-1}
.card h2{margin:0 0 14px;font-size:16px;font-weight:600;border-left:3px solid var(--blue);padding-left:10px}
.card h3{margin:18px 0 8px;font-size:13px;font-weight:600;color:#334155}
.note{margin-top:12px;font-size:12px;color:var(--sub);border-top:1px dashed var(--line);padding-top:10px}
.lg{display:inline-flex;align-items:center;gap:5px;font-size:12px;color:var(--sub);margin-right:14px}
.lg i{width:10px;height:10px;border-radius:2px;display:inline-block}
.tbl{width:100%;border-collapse:collapse;font-size:12.5px}
.tbl th{text-align:left;color:var(--sub);font-weight:500;border-bottom:1px solid var(--line);padding:7px 8px}
.tbl td{padding:7px 8px;border-bottom:1px solid #f1f5f9}
.tbl .r{text-align:right}
.tbl code,.fact code{background:#f1f5f9;padding:1px 6px;border-radius:4px;font-size:11.5px;color:#334155}
.ok{color:#0d9488;font-weight:600;font-size:12px}
.bad{color:#dc2626;font-weight:600;font-size:12px}
.fact{font-size:12.5px;color:#334155;background:#f8fafc;border-radius:8px;padding:9px 12px;margin-top:8px}
.mini-table{display:flex;gap:10px;margin-top:12px;flex-wrap:wrap}
.mini-table div{flex:1;min-width:150px;background:#f8fafc;border-radius:8px;padding:9px 11px;font-size:11.5px;color:var(--sub);display:flex;flex-direction:column}
.mini-table b{color:var(--ink);font-size:12.5px;margin-bottom:2px}
.scroll tbody{display:block;max-height:280px;overflow:auto}
.scroll thead,.scroll tbody tr{display:table;width:100%;table-layout:fixed}
footer{margin-top:28px;text-align:center;color:var(--sub);font-size:12px}
@media(max-width:900px){.grid{grid-template-columns:1fr}}
</style>
</head>
<body>
<div class="wrap">
<header>
  <h1>__TITLE__</h1>
  <p>DWS 汇总层 / ADS 应用层 · 脏数据清洗核验 · 性能调优实测　|　业务日期 __DATES__</p>
  <div class="badges">
    <span class="badge">__BADGE_SPARK__</span>
    <span class="badge">__BADGE_TABLES__</span>
    <span class="badge">__BADGE_CSV__</span>
    <span class="badge">__BADGE_CHECKS__</span>
    <span class="badge">生成于 __TIME__</span>
  </div>
</header>
<div class="kpis">__KPI__</div>
<div class="grid">__CARDS__</div>
<footer>数据源：data/export/、data/warehouse/、evidence/*.json　·　本页为自包含静态文件，离线可打开，无需服务器与 Spark</footer>
</div>
</body>
</html>
"""


def main() -> None:
    ap = argparse.ArgumentParser(description="生成并打开成员 B 成果看板")
    ap.add_argument("--no-open", action="store_true", help="只生成 HTML，不打开浏览器")
    a = ap.parse_args()
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(build_html(), encoding="utf-8")
    print(f"[DASHBOARD] 已生成 -> {OUT}")
    print(f"[DASHBOARD] 文件大小 {OUT.stat().st_size:,} 字节")
    if not a.no_open:
        webbrowser.open(OUT.resolve().as_uri())
        print("[DASHBOARD] 已调用默认浏览器打开；若未弹出，直接双击上面的 HTML 文件即可。")


if __name__ == "__main__":
    main()
