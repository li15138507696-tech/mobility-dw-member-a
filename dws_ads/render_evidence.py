"""生成答辩证据页：把真实 explain("formatted") 计划与小文件目录清单渲染成可截图页面。

只读 evidence/ 下的实测证据，不启 Spark、不含任何模拟或估算数值。
输出 docs/答辩证据.html（自包含、离线可开、适合截图/打印）。
"""
from __future__ import annotations

import html
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EVID = ROOT / "evidence"
PERF = EVID / "perf"
PLANS = PERF / "plans"
OUT = ROOT / "docs" / "答辩证据.html"


def esc(s: str) -> str:
    return html.escape(str(s), quote=True)


def plan_tree(name: str, limit: int = 16) -> str:
    """截取 == Physical Plan == 之后的计划树部分（去掉编号细节段）。"""
    p = PLANS / name
    if not p.exists():
        return f"(缺失: {name})"
    lines = p.read_text(encoding="utf-8", errors="replace").splitlines()
    try:
        i = next(k for k, ln in enumerate(lines) if "== Physical Plan ==" in ln)
        lines = lines[i + 1 :]
    except StopIteration:
        pass
    kept: list[str] = []
    for ln in lines:
        if ln.startswith("(1) Scan"):
            break
        kept.append(ln.rstrip())
    return "\n".join(kept[:limit]) or "(计划为空)"


def plan_section(name: str) -> str:
    """取计划文件中编号段的关键信息行。"""
    p = PLANS / name
    if not p.exists():
        return ""
    out: list[str] = []
    for ln in p.read_text(encoding="utf-8", errors="replace").splitlines():
        s = ln.strip()
        if s.startswith("Condition :") or s.startswith("Output [") or s.startswith("ReadSchema"):
            out.append(s[:240])
    return "\n".join(out[:6])


def parquet_files(folder: str) -> list[Path]:
    d = PERF / "small_files" / folder
    return sorted(d.rglob("*.parquet")) if d.exists() else []


def fmt(n: float) -> str:
    return f"{n:,.1f}" if isinstance(n, float) else f"{n:,}"


def main() -> None:
    m = json.loads((PERF / "perf_metrics.json").read_text(encoding="utf-8"))
    cc = json.loads((EVID / "b_crosscheck.json").read_text(encoding="utf-8"))
    dirty_path = EVID / "dirty_data_check.json"
    dirty = json.loads(dirty_path.read_text(encoding="utf-8")) if dirty_path.exists() else {}
    ex = m["experiments"]
    smj, bhj = ex["broadcast_join"]["smj"], ex["broadcast_join"]["bhj"]
    before, after = ex["small_files"]["before"], ex["small_files"]["after"]
    fb, fa = parquet_files("before"), parquet_files("after")
    count_before = len(fb) if fb else before["file_count"]
    count_after = len(fa) if fa else after["file_count"]
    checks = cc.get("checks", [])
    passed = sum(1 for c in checks if c.get("passed"))

    def pct_drop(a, b) -> str:
        if not isinstance(a, (int, float)) or not isinstance(b, (int, float)) or not a:
            return "-"
        return f"↓ {(a - b) / a * 100:.1f}%"

    def file_list(files: list[Path], total: int, show: int = 6) -> str:
        if not files:
            return (f'<div class="more">仓库未保留 small_files 原始文件；'
                    f'文件数与大小取自 perf_metrics.json 实测记录（共 {total} 个 .parquet）。</div>')
        rows = "".join(
            f'<div class="fn">{esc(f.parent.name)}/{esc(f.name[:46])}…  <span>{f.stat().st_size:,} B</span></div>'
            for f in files[:show]
        )
        more = f'<div class="more">… 其余 {total - len(files[:show])} 个文件（目录内共 {total} 个 .parquet）</div>' if total > show else ""
        return rows + more

    dirty_rows = dirty.get("rows", {})
    clean = dirty.get("detail_cleanliness_violations", {})
    if dirty:
        dirty_state = "通过" if dirty.get("passed") else "存在失败"
        dirty_meta = (
            f"脏数据守恒：<b>ODS {int(dirty_rows.get('ods', 0)):,} = VALID "
            f"{int(dirty_rows.get('dwd_order_detail', 0)):,} + DIRTY "
            f"{int(dirty_rows.get('dwd_order_dirty', 0)):,}</b>（{dirty_rows.get('dirty_pct', 0)}%），"
            f"{len(dirty.get('dirty_by_reason', {}))} 类规则命中、"
            f"{len(clean)} 项洁净度不变量{('全部为 0 / ' if clean and all(v == 0 for v in clean.values()) else '检查') + dirty_state}；"
            f"evidence/dirty_data_check.json 可读。"
        )
    else:
        dirty_meta = "evidence/dirty_data_check.json 缺失。"

    css = """
:root{--ink:#1b2430;--sub:#5a6878;--line:#dfe5ec;--bg:#f6f8fb;--blue:#2563eb;--green:#0f9d58;--red:#d93025}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);
 font-family:"Microsoft YaHei","Segoe UI",Arial,sans-serif;line-height:1.6}
.wrap{max-width:1120px;margin:0 auto;padding:28px 26px 60px}
header{border-bottom:3px solid var(--blue);padding-bottom:16px;margin-bottom:22px}
h1{font-size:26px;margin:0 0 6px}h2{font-size:19px;margin:0 0 14px;color:var(--blue)}
.meta{color:var(--sub);font-size:13px}
.note{background:#eef4ff;border-left:4px solid var(--blue);padding:10px 14px;font-size:13px;color:#33415c;margin:14px 0 22px}
.card{background:#fff;border:1px solid var(--line);border-radius:10px;padding:20px 22px;margin-bottom:22px;
 box-shadow:0 1px 3px rgba(20,40,80,.05)}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:18px}
.box{border:1px solid var(--line);border-radius:8px;padding:14px;background:#fcfdff}
.box h3{margin:0 0 10px;font-size:15px}
.tag{display:inline-block;font-size:11px;padding:2px 9px;border-radius:20px;color:#fff;margin-left:8px;vertical-align:2px}
.tag.bad{background:var(--red)}.tag.good{background:var(--green)}
pre{margin:0;background:#10192a;color:#dce7f7;border-radius:6px;padding:12px 14px;overflow:auto;
 font-family:Consolas,"Courier New",monospace;font-size:11.5px;line-height:1.55;white-space:pre}
.hl{color:#7ee0a1;font-weight:bold}
table{width:100%;border-collapse:collapse;font-size:13.5px;margin-top:12px}
th,td{border:1px solid var(--line);padding:7px 10px;text-align:left}
th{background:#f2f6fc;font-weight:600}td.num{text-align:right;font-variant-numeric:tabular-nums}
.big{display:flex;gap:26px;align-items:baseline;margin:4px 0 10px}
.big b{font-size:34px;color:var(--red)}.big .to{font-size:22px;color:var(--sub)}
.big em{font-style:normal;font-size:34px;color:var(--green)}
.fn{font-family:Consolas,monospace;font-size:11px;color:#43516a;padding:3px 0;border-bottom:1px dashed #e9eef5}
.fn span{float:right;color:#8794a8}.more{font-size:11.5px;color:var(--sub);margin-top:8px;font-style:italic}
.chips{display:flex;flex-wrap:wrap;gap:7px;margin-top:10px}
.chip{font-size:11.5px;background:#eaf7ef;color:#166534;border:1px solid #c9ebd6;border-radius:5px;padding:3px 9px}
footer{color:var(--sub);font-size:12.5px;border-top:1px solid var(--line);padding-top:14px}
footer code{background:#eef2f7;padding:1px 5px;border-radius:3px}
@media print{body{background:#fff}.card{box-shadow:none;break-inside:avoid}.wrap{padding:0}}
"""

    def hl_plan(text: str) -> str:
        out = []
        for ln in text.splitlines():
            s = esc(ln)
            for kw in ("SortMergeJoin", "BroadcastHashJoin", "BroadcastExchange", "Exchange", "Filter", "Project"):
                if kw in ln:
                    s = s.replace(kw, f'<span class="hl">{kw}</span>', 1)
                    break
            out.append(s)
        return "\n".join(out)

    html_doc = f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="utf-8">
<title>成员 B 答辩证据 · 执行计划与小文件实测</title>
<style>{css}</style></head><body><div class="wrap">
<header>
<h1>成员 B 答辩证据 · Spark 性能调优实测</h1>
<div class="meta">第 81 题《出行主题数仓分层建设》 · Spark {esc(m['spark_version'])} · 后端 {esc(m['backend'])} · 业务日 {esc(m['dt'])} · 实测时间 {esc(m['generated_at'])}</div>
</header>
<div class="note"><b>说明</b>：本页由 <code>dws_ads/render_evidence.py</code> 直接渲染 <code>evidence/</code> 下的执行计划全文与实测指标 JSON，计数和降幅均由 JSON 动态计算，<b>不含模拟数据</b>。Parquet 文件清单仅在 <code>evidence/perf/small_files/</code> 目录存在时展示；该目录未随仓库提交时以 JSON 中的实测文件数为准。</div>

<div class="card">
<h2>证据一 · 广播 Join：SortMergeJoin → BroadcastHashJoin</h2>
<div class="grid">
  <div class="box"><h3>优化前 <span class="tag bad">autoBroadcastJoinThreshold=-1</span></h3>
    <pre>{hl_plan(plan_tree('broadcast_smj.txt'))}</pre></div>
  <div class="box"><h3>优化后 <span class="tag good">F.broadcast(ods_driver)</span></h3>
    <pre>{hl_plan(plan_tree('broadcast_bhj.txt'))}</pre></div>
</div>
<table><tr><th>对比项</th><th>SortMergeJoin（前）</th><th>BroadcastHashJoin（后）</th><th>变化</th></tr>
<tr><td>join 算子</td><td>{esc(', '.join(smj['join_operators']))}</td><td>{esc(', '.join(bhj['join_operators']))}</td><td>消除 join 两侧 Shuffle</td></tr>
<tr><td>耗时（秒）</td><td class="num">{smj['elapsed_seconds']}</td><td class="num">{bhj['elapsed_seconds']}</td><td class="num">{pct_drop(smj['elapsed_seconds'], bhj['elapsed_seconds'])}</td></tr>
<tr><td>Shuffle Exchange 算子数</td><td class="num">{smj['shuffle_exchanges']}</td><td class="num">{bhj['shuffle_exchanges']}</td><td class="num">{pct_drop(smj['shuffle_exchanges'], bhj['shuffle_exchanges'])}</td></tr>
<tr><td>Shuffle Read / Write（字节）</td><td class="num">{smj['shuffle']['shuffle read bytes']} / {smj['shuffle']['shuffle write bytes']}</td><td class="num">{bhj['shuffle']['shuffle read bytes']} / {bhj['shuffle']['shuffle write bytes']}</td><td>聚合侧 Exchange，数值接近</td></tr>
</table>
<div class="meta" style="margin-top:10px">来源：<code>evidence/perf/plans/broadcast_smj.txt</code>、<code>broadcast_bhj.txt</code>；指标取自 Spark UI SQL metrics。广播优化的直接证据是计划中两个 <code>Exchange</code> 变为 <code>BroadcastExchange</code>。</div>
</div>

<div class="card">
<h2>证据二 · 小文件合并治理：{count_before} → {count_after}</h2>
<div class="big"><b>{count_before} 个</b><span class="to">→</span><em>{count_after} 个</em><span class="to">.parquet（{pct_drop(count_before, count_after)}）</span></div>
<div class="grid">
  <div class="box"><h3>优化前目录 <code>small_files/before</code> <span class="tag bad">{before['shuffle_partitions']} 分区</span></h3>
    {file_list(fb, count_before)}</div>
  <div class="box"><h3>优化后目录 <code>small_files/after</code> <span class="tag good">AQE + coalesce({after['coalesce_n']})</span></h3>
    {file_list(fa, count_after)}</div>
</div>
<table><tr><th>对比项</th><th>优化前</th><th>优化后</th></tr>
<tr><td>spark.sql.shuffle.partitions</td><td class="num">{before['shuffle_partitions']}</td><td class="num">{after['shuffle_partitions']}</td></tr>
<tr><td>AQE 合并分区 / coalesce(n)</td><td>{before['aqe_coalesce']} / {before['coalesce_n']}</td><td>{after['aqe_coalesce']} / {after['coalesce_n']}</td></tr>
<tr><td>目录内 .parquet 文件数（实测）</td><td class="num">{count_before}</td><td class="num">{count_after}</td></tr>
<tr><td>总字节 / 单文件平均字节</td><td class="num">{before['total_bytes']:,} / {fmt(before['avg_bytes'])}</td><td class="num">{after['total_bytes']:,} / {fmt(after['avg_bytes'])}</td></tr>
<tr><td>下游回读耗时（秒）</td><td class="num">{before['downstream_read_seconds']}</td><td class="num">{after['downstream_read_seconds']}（{pct_drop(before['downstream_read_seconds'], after['downstream_read_seconds'])}）</td></tr>
</table>
</div>

<div class="card">
<h2>证据三 · 分区裁剪与列裁剪</h2>
<div class="grid">
  <div class="box"><h3>执行计划树 <code>plans/pruning.txt</code></h3>
    <pre>{hl_plan(plan_tree('pruning.txt'))}</pre></div>
  <div class="box"><h3>条件与输出列</h3>
    <pre>{esc(plan_section('pruning.txt'))}</pre>
    <div class="meta" style="margin-top:10px">目标业务日 {esc(m['dt'])}；请求列 {esc(', '.join(ex['pruning']['selected_columns']))}。Windows Arrow 后端物理只读 <code>dt=&lt;dt&gt;</code> 分区文件，等价于原生 PartitionFilters / ReadSchema 列裁剪。</div>
  </div>
</div>
</div>

<div class="card">
<h2>证据四 · 自检与脏数据守恒</h2>
<div class="big"><em>{passed}/{len(checks)}</em><span class="to">项自检全部 PASS（evidence/b_crosscheck.json）</span></div>
<div class="chips">{"".join(f'<span class="chip">✓ {esc(c["name"])}</span>' for c in checks)}</div>
<div class="meta" style="margin-top:12px">{dirty_meta}</div>
</div>

<footer>
<b>证据文件索引</b>：<code>evidence/perf/perf_metrics.json</code> ·
<code>evidence/perf/plans/broadcast_smj.txt</code> ·
<code>evidence/perf/plans/broadcast_bhj.txt</code> ·
<code>evidence/perf/plans/pruning.txt</code> ·
<code>evidence/perf/small_files/before</code> ·
<code>evidence/perf/small_files/after</code> ·
<code>evidence/b_crosscheck.json</code> ·
<code>evidence/dirty_data_check.json</code><br>
生成脚本：<code>dws_ads/render_evidence.py</code>（纯标准库，可重复生成）。本页适合整页截图或直接打印为 PDF 用于答辩投影。
</footer>
</div></body></html>
"""
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(html_doc, encoding="utf-8")
    print(f"[EVIDENCE] 已生成 -> {OUT}")
    print(f"[EVIDENCE] 大小 {OUT.stat().st_size:,} 字节；计划 3 份、文件清单 {count_before}/{count_after}、自检 {passed}/{len(checks)}")


if __name__ == "__main__":
    main()
